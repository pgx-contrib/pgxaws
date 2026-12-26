// Package pgxaws provides AWS integrations for pgx v5, including IAM
// authentication for Amazon RDS and Aurora DSQL, and pgxcache backends for
// DynamoDB and S3.
package pgxaws

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/smithy-go/logging"
	"github.com/jackc/pgx/v5"
)

var _ io.Closer = (*Connector)(nil)

type tokenKey struct {
	host string
	port uint16
	user string
}

type tokenSession struct {
	token  atomic.Pointer[string]
	cancel context.CancelFunc
	done   chan struct{}
}

// Connector connects pgx to AWS RDS and Aurora DSQL using IAM authentication.
type Connector struct {
	mu       sync.RWMutex
	sessions map[tokenKey]*tokenSession
	config   aws.Config
	opts     *connectorConfig
}

// NewConnector creates a new [Connector] configured with opts.
func NewConnector(ctx context.Context, opts ...ConnectorOption) (*Connector, error) {
	c := newConnectorConfig(opts...)

	// Prepend a no-op logger as the default; caller-supplied options that set
	// a logger will override it because they are appended after.
	loadOpts := make([]func(*config.LoadOptions) error, 0, len(c.awsOptions)+2)
	loadOpts = append(loadOpts, func(opt *config.LoadOptions) error {
		opt.Logger = logging.Nop{}
		return nil
	})
	loadOpts = append(loadOpts, c.awsOptions...)
	if c.logger != nil {
		loadOpts = append(loadOpts, func(opt *config.LoadOptions) error {
			opt.Logger = c.logger
			return nil
		})
	}

	cfg, err := config.LoadDefaultConfig(ctx, loadOpts...)
	if err != nil {
		return nil, err
	}

	return &Connector{
		config: cfg,
		opts:   c,
	}, nil
}

func (x *Connector) connOpts() *connectorConfig {
	if x.opts != nil {
		return x.opts
	}
	return defaultConnectorConfig()
}

func (x *Connector) logf(classification logging.Classification, format string, args ...any) {
	if x.config.Logger != nil {
		x.config.Logger.Logf(classification, format, args...)
	}
}

// BeforeConnect is called before a new connection is made. It is passed a copy of the underlying pgx.ConnConfig and
// will not impact any existing open connections.
func (x *Connector) BeforeConnect(ctx context.Context, config *pgx.ConnConfig) error {
	if x == nil {
		return errors.New("pgxaws: connector is nil")
	}
	if config == nil {
		return errors.New("pgxaws: conn config is nil")
	}
	if config.User == "" {
		x.logf(logging.Debug, "no user set")
		return nil
	}
	if x.config.Region == "" && x.connOpts().authorizer == nil {
		x.logf(logging.Debug, "no region set")
		return nil
	}

	key := tokenKey{
		host: config.Host,
		port: config.Port,
		user: config.User,
	}

	// Fast path: a valid token is already cached for this endpoint/user.
	x.mu.RLock()
	if s := x.sessions[key]; s != nil {
		if token := s.token.Load(); token != nil {
			x.mu.RUnlock()
			config.Password = *token
			return nil
		}
	}
	x.mu.RUnlock()

	// Slow path: acquire the write lock and initialize a session for this key.
	x.mu.Lock()
	if s := x.sessions[key]; s != nil {
		if token := s.token.Load(); token != nil {
			x.mu.Unlock()
			config.Password = *token
			return nil
		}
	}

	// Snapshot immutable connection fields so the background refresh goroutine
	// never reads a caller-owned *pgx.ConnConfig.
	snap := &pgx.ConnConfig{}
	snap.Host = key.host
	snap.Port = key.port
	snap.User = key.user

	token, err := x.authorize(ctx, snap)
	if err != nil {
		x.mu.Unlock()
		x.logf(logging.Debug, "%v", err)
		return err
	}

	if x.sessions == nil {
		x.sessions = make(map[tokenKey]*tokenSession)
	}
	bgCtx, cancel := context.WithCancel(context.Background())
	s := &tokenSession{
		cancel: cancel,
		done:   make(chan struct{}),
	}
	s.token.Store(token)
	x.sessions[key] = s

	go x.session(bgCtx, snap, s)
	x.mu.Unlock()

	config.Password = *token
	return nil
}

// Close stops all background token refresh goroutines, waits for them to exit,
// and clears all cached tokens. After Close returns, the connector can be
// re-used; BeforeConnect will re-authorize and restart refresh goroutines.
func (x *Connector) Close() error {
	if x == nil {
		return nil
	}

	x.mu.Lock()
	var active []*tokenSession
	if len(x.sessions) > 0 {
		active = make([]*tokenSession, 0, len(x.sessions))
		for _, s := range x.sessions {
			if s.cancel != nil {
				s.cancel()
			}
			active = append(active, s)
		}
		x.sessions = nil
	}
	x.mu.Unlock()

	for _, s := range active {
		if s.done != nil {
			<-s.done
		}
	}

	return nil
}

// session refreshes the token at the configured interval until ctx is cancelled.
// Both RDS and DSQL tokens have a 15-minute validity window; refreshing at
// 10 minutes (the default) provides a 5-minute safety margin.
func (x *Connector) session(ctx context.Context, snap *pgx.ConnConfig, s *tokenSession) {
	defer close(s.done)

	interval := x.connOpts().refreshInterval
	if interval <= 0 {
		interval = defaultRefreshInterval
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			reqCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
			token, err := x.authorize(reqCtx, snap)
			cancel()
			if err != nil {
				// Keep the current token active; it remains valid for up to
				// 15 minutes from when it was issued.
				x.logf(logging.Warn, "%v", err)
				continue
			}
			if ctx.Err() == nil {
				s.token.Store(token)
			}
		case <-ctx.Done():
			return
		}
	}
}

// Authorizer is an interface that defines the authorization method for the connector.
type Authorizer interface {
	Authorize(ctx context.Context, config *pgx.ConnConfig) (*string, error)
}

func (x *Connector) authorize(ctx context.Context, config *pgx.ConnConfig) (*string, error) {
	if auth := x.connOpts().authorizer; auth != nil {
		return auth.Authorize(ctx, config)
	}

	var auth Authorizer

	switch {
	case strings.Contains(config.Host, ".rds."):
		auth = &RDSAuth{Config: &x.config}
	case strings.Contains(config.Host, ".dsql."):
		auth = &DSQLAuth{Config: &x.config}
	default:
		return nil, fmt.Errorf("unsupported host %q: must contain .rds. or .dsql.", config.Host)
	}

	return auth.Authorize(ctx, config)
}
