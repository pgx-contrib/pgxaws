package pgxaws

import (
	"time"

	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/smithy-go/logging"
)

const defaultRefreshInterval = 10 * time.Minute

// ConnectorOption configures a [Connector].
type ConnectorOption func(*connectorConfig)

type connectorConfig struct {
	awsOptions      []func(*config.LoadOptions) error
	authorizer      Authorizer
	refreshInterval time.Duration
	logger          logging.Logger
}

func defaultConnectorConfig() *connectorConfig {
	return &connectorConfig{
		refreshInterval: defaultRefreshInterval,
	}
}

func newConnectorConfig(opts ...ConnectorOption) *connectorConfig {
	cfg := defaultConnectorConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(cfg)
		}
	}
	return cfg
}

// WithAWSOptions appends AWS SDK v2 [config.LoadOptions] modifiers used when
// loading the AWS configuration in [NewConnector].
func WithAWSOptions(opts ...func(*config.LoadOptions) error) ConnectorOption {
	return func(c *connectorConfig) {
		for _, opt := range opts {
			if opt != nil {
				c.awsOptions = append(c.awsOptions, opt)
			}
		}
	}
}

// WithAuthorizer sets a custom [Authorizer], overriding automatic RDS/DSQL
// host detection. Nil values are ignored.
func WithAuthorizer(auth Authorizer) ConnectorOption {
	return func(c *connectorConfig) {
		if auth != nil {
			c.authorizer = auth
		}
	}
}

// WithRefreshInterval sets how often cached IAM auth tokens are refreshed in
// the background. Values <= 0 are ignored. Defaults to 10m.
func WithRefreshInterval(d time.Duration) ConnectorOption {
	return func(c *connectorConfig) {
		if d > 0 {
			c.refreshInterval = d
		}
	}
}

// WithLogger sets the Smithy logger used by [Connector]. Nil values are ignored.
func WithLogger(logger logging.Logger) ConnectorOption {
	return func(c *connectorConfig) {
		if logger != nil {
			c.logger = logger
		}
	}
}

// CacherOption configures an AWS [pgxcache.QueryCacher] implementation.
type CacherOption func(*cacherConfig)

type cacherConfig struct {
	awsOptions []func(*config.LoadOptions) error
}

func newCacherConfig(opts ...CacherOption) *cacherConfig {
	cfg := &cacherConfig{}
	for _, opt := range opts {
		if opt != nil {
			opt(cfg)
		}
	}
	return cfg
}

// WithCacherAWSOptions appends AWS SDK v2 [config.LoadOptions] modifiers used
// when a cacher constructor loads the default AWS configuration.
func WithCacherAWSOptions(opts ...func(*config.LoadOptions) error) CacherOption {
	return func(c *cacherConfig) {
		for _, opt := range opts {
			if opt != nil {
				c.awsOptions = append(c.awsOptions, opt)
			}
		}
	}
}
