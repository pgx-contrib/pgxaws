package pgxaws

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/smithy-go/logging"
	"github.com/jackc/pgx/v5"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

type staticAuthorizer string

func (s staticAuthorizer) Authorize(context.Context, *pgx.ConnConfig) (*string, error) {
	v := string(s)
	return &v, nil
}

type funcAuthorizer func(context.Context, *pgx.ConnConfig) (*string, error)

func (f funcAuthorizer) Authorize(ctx context.Context, cfg *pgx.ConnConfig) (*string, error) {
	return f(ctx, cfg)
}

// staticCredentials returns a CredentialsProvider backed by fixed dummy keys.
// This lets authorize() complete its SigV4 presigning without real AWS access.
func staticCredentials() aws.CredentialsProvider {
	return aws.CredentialsProviderFunc(func(ctx context.Context) (aws.Credentials, error) {
		return aws.Credentials{
			AccessKeyID:     "AKIAIOSFODNN7EXAMPLE",
			SecretAccessKey: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
		}, nil
	})
}

type captureLogger struct {
	mu   sync.Mutex
	logs []string
}

func (l *captureLogger) Logf(_ logging.Classification, format string, v ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.logs = append(l.logs, fmt.Sprintf(format, v...))
}

func (l *captureLogger) entries() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]string, len(l.logs))
	copy(out, l.logs)
	return out
}

// rdsConfig returns a ConnConfig pointing at a fake RDS host.
func rdsConfig() *pgx.ConnConfig {
	cfg := &pgx.ConnConfig{}
	cfg.Host = "mydb.cluster.us-east-1.rds.amazonaws.com"
	cfg.User = "testuser"
	cfg.Port = 5432
	return cfg
}

var _ = Describe("Connector", func() {
	var (
		connector *Connector
		ctx       context.Context
	)

	BeforeEach(func() {
		ctx = context.Background()
		connector = &Connector{
			config: aws.Config{
				Region:      "us-east-1",
				Credentials: staticCredentials(),
				Logger:      logging.Nop{},
			},
		}
	})

	AfterEach(func() {
		Expect(connector.Close()).To(Succeed())
	})

	// -------------------------------------------------------------------------
	Describe("BeforeConnect guard conditions", func() {
		It("returns an error when receiver is nil", func() {
			var nilConn *Connector
			Expect(nilConn.BeforeConnect(ctx, rdsConfig())).To(MatchError(ContainSubstring("connector is nil")))
		})

		It("returns an error when conn config is nil", func() {
			Expect(connector.BeforeConnect(ctx, nil)).To(MatchError(ContainSubstring("conn config is nil")))
		})

		It("returns nil and leaves password empty when user is not set", func() {
			cfg := rdsConfig()
			cfg.User = ""

			Expect(connector.BeforeConnect(ctx, cfg)).To(Succeed())
			Expect(cfg.Password).To(BeEmpty())
		})

		It("returns nil and leaves password empty when AWS region is not set", func() {
			connector.config.Region = ""
			cfg := rdsConfig()

			Expect(connector.BeforeConnect(ctx, cfg)).To(Succeed())
			Expect(cfg.Password).To(BeEmpty())
		})

		It("returns an error that includes the host name for unsupported hosts", func() {
			cfg := &pgx.ConnConfig{}
			cfg.Host = "db.example.com"
			cfg.User = "testuser"

			err := connector.BeforeConnect(ctx, cfg)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("db.example.com"))
		})

		It("safely logs error messages containing format verbs", func() {
			logger := &captureLogger{}
			connector.config.Logger = logger

			cfg := &pgx.ConnConfig{}
			cfg.Host = "bad%s%v.example.com"
			cfg.User = "testuser"

			err := connector.BeforeConnect(ctx, cfg)
			Expect(err).To(HaveOccurred())
			Expect(logger.entries()).To(HaveLen(1))
			Expect(logger.entries()[0]).To(ContainSubstring("bad%s%v.example.com"))
			Expect(logger.entries()[0]).NotTo(ContainSubstring("MISSING"))
		})
	})

	// -------------------------------------------------------------------------
	Describe("authorize", func() {
		DescribeTable("dispatches to the correct authorizer based on host",
			func(host, user string, expectUnsupported bool) {
				cfg := &pgx.ConnConfig{}
				cfg.Host = host
				cfg.User = user
				cfg.Port = 5432

				_, err := connector.authorize(ctx, cfg)
				if expectUnsupported {
					Expect(err).To(HaveOccurred())
					Expect(err.Error()).To(ContainSubstring("unsupported"))
				} else {
					Expect(err).NotTo(HaveOccurred())
				}
			},
			Entry("RDS host", "mydb.cluster.us-east-1.rds.amazonaws.com", "testuser", false),
			Entry("DSQL admin user", "abc123.dsql.us-east-1.on.aws", "admin", false),
			Entry("DSQL regular user", "abc123.dsql.us-east-1.on.aws", "app", false),
			Entry("unknown host", "db.example.com", "testuser", true),
		)

		It("includes the host in quotes in the unsupported-host error", func() {
			cfg := &pgx.ConnConfig{}
			cfg.Host = "postgres.internal"
			cfg.User = "testuser"

			_, err := connector.authorize(ctx, cfg)
			Expect(err).To(MatchError(ContainSubstring(`"postgres.internal"`)))
		})

		It("defaults port to 5432 in RDSAuth when port is 0", func() {
			auth := &RDSAuth{Config: &connector.config}
			cfg := rdsConfig()
			cfg.Port = 0

			token, err := auth.Authorize(ctx, cfg)
			Expect(err).NotTo(HaveOccurred())
			Expect(token).NotTo(BeNil())
			Expect(*token).To(ContainSubstring(":5432"))
		})

		It("returns errors on nil config in RDSAuth and DSQLAuth", func() {
			rds := &RDSAuth{}
			_, err := rds.Authorize(ctx, rdsConfig())
			Expect(err).To(HaveOccurred())
			rds.Config = &connector.config
			_, err = rds.Authorize(ctx, nil)
			Expect(err).To(HaveOccurred())

			dsql := &DSQLAuth{}
			_, err = dsql.Authorize(ctx, rdsConfig())
			Expect(err).To(HaveOccurred())
			dsql.Config = &connector.config
			_, err = dsql.Authorize(ctx, nil)
			Expect(err).To(HaveOccurred())
		})
	})

	// -------------------------------------------------------------------------
	Describe("BeforeConnect", func() {
		It("populates the password on the conn config after a successful authorization", func() {
			cfg := rdsConfig()

			Expect(connector.BeforeConnect(ctx, cfg)).To(Succeed())
			Expect(cfg.Password).NotTo(BeEmpty())
		})

		It("creates a session entry for the endpoint and starts refresh", func() {
			Expect(connector.BeforeConnect(ctx, rdsConfig())).To(Succeed())
			Expect(connector.sessions).To(HaveLen(1))
		})

		It("reuses the cached token on subsequent calls for the same host, port, and user", func() {
			cfg1 := rdsConfig()
			Expect(connector.BeforeConnect(ctx, cfg1)).To(Succeed())
			first := cfg1.Password

			cfg2 := rdsConfig()
			Expect(connector.BeforeConnect(ctx, cfg2)).To(Succeed())
			Expect(cfg2.Password).To(Equal(first))
		})

		It("isolates cached tokens by host, port, and user", func() {
			writer := rdsConfig()
			writer.Host = "writer.cluster.us-east-1.rds.amazonaws.com"
			Expect(connector.BeforeConnect(ctx, writer)).To(Succeed())

			reader := rdsConfig()
			reader.Host = "reader.cluster.us-east-1.rds.amazonaws.com"
			Expect(connector.BeforeConnect(ctx, reader)).To(Succeed())

			otherUser := rdsConfig()
			otherUser.Host = writer.Host
			otherUser.User = "readonly"
			Expect(connector.BeforeConnect(ctx, otherUser)).To(Succeed())

			Expect(writer.Password).To(ContainSubstring("writer.cluster.us-east-1.rds.amazonaws.com"))
			Expect(reader.Password).To(ContainSubstring("reader.cluster.us-east-1.rds.amazonaws.com"))
			Expect(otherUser.Password).To(ContainSubstring("DBUser=readonly"))
			Expect(connector.sessions).To(HaveLen(3))
		})

		It("does not race when caller mutates ConnConfig after BeforeConnect", func() {
			cfg := rdsConfig()
			Expect(connector.BeforeConnect(ctx, cfg)).To(Succeed())
			cfg.Host = "mutated.example.com"
			cfg.User = "mutated"
			cfg.Port = 9999
		})
	})

	// -------------------------------------------------------------------------
	Describe("Close", func() {
		It("does not panic on a nil receiver", func() {
			var nilConn *Connector
			Expect(nilConn.Close()).To(Succeed())
		})

		It("does not panic when called before any BeforeConnect", func() {
			Expect(connector.Close()).To(Succeed())
		})

		It("can be called multiple times without panic", func() {
			Expect(connector.Close()).To(Succeed())
			Expect(connector.Close()).To(Succeed())
		})

		It("clears all sessions and waits for refresh goroutines", func() {
			Expect(connector.BeforeConnect(ctx, rdsConfig())).To(Succeed())
			Expect(connector.sessions).To(HaveLen(1))

			Expect(connector.Close()).To(Succeed())

			Expect(connector.sessions).To(BeEmpty())
		})

		It("allows the connector to be re-initialized after Close", func() {
			Expect(connector.BeforeConnect(ctx, rdsConfig())).To(Succeed())
			Expect(connector.Close()).To(Succeed())

			cfg := rdsConfig()
			Expect(connector.BeforeConnect(ctx, cfg)).To(Succeed())
			Expect(cfg.Password).NotTo(BeEmpty())
			Expect(connector.sessions).To(HaveLen(1))
		})
	})

	// -------------------------------------------------------------------------
	Describe("Options", func() {
		It("creates a Connector via NewConnector with WithAWSOptions and WithLogger", func() {
			logger := &captureLogger{}
			c, err := NewConnector(
				ctx,
				nil,
				WithAWSOptions(
					nil,
					config.WithRegion("us-west-2"),
					config.WithCredentialsProvider(staticCredentials()),
				),
				WithLogger(logger),
				WithRefreshInterval(5*time.Minute),
			)
			Expect(err).NotTo(HaveOccurred())
			defer func() { Expect(c.Close()).To(Succeed()) }()

			Expect(c.config.Region).To(Equal("us-west-2"))
			Expect(c.connOpts().refreshInterval).To(Equal(5 * time.Minute))
		})

		It("applies WithAuthorizer, WithRefreshInterval, and WithLogger while skipping nils", func() {
			customAuth := staticAuthorizer("custom-token")
			logger := &captureLogger{}
			c := &Connector{
				opts: newConnectorConfig(
					nil,
					WithAuthorizer(customAuth),
					WithAuthorizer(nil),
					WithRefreshInterval(2*time.Minute),
					WithRefreshInterval(0),
					WithLogger(logger),
					WithLogger(nil),
				),
				config: aws.Config{Logger: logger},
			}
			defer func() { Expect(c.Close()).To(Succeed()) }()

			Expect(c.connOpts().refreshInterval).To(Equal(2 * time.Minute))

			cfg := &pgx.ConnConfig{}
			cfg.Host = "custom.internal"
			cfg.User = "app"
			Expect(c.BeforeConnect(ctx, cfg)).To(Succeed())
			Expect(cfg.Password).To(Equal("custom-token"))
		})

		It("refreshes tokens in background session and logs refresh errors without dropping cached token", func() {
			logger := &captureLogger{}
			var calls atomic.Int32
			auth := funcAuthorizer(func(context.Context, *pgx.ConnConfig) (*string, error) {
				n := calls.Add(1)
				if n == 2 {
					return nil, fmt.Errorf("transient%%error")
				}
				tok := fmt.Sprintf("tok-%d", n)
				return &tok, nil
			})

			c := &Connector{
				opts: newConnectorConfig(
					WithAuthorizer(auth),
					WithRefreshInterval(15*time.Millisecond),
					WithLogger(logger),
				),
				config: aws.Config{Logger: logger},
			}
			defer func() { Expect(c.Close()).To(Succeed()) }()

			cfg := rdsConfig()
			Expect(c.BeforeConnect(ctx, cfg)).To(Succeed())
			Expect(cfg.Password).To(Equal("tok-1"))

			Eventually(func() string {
				next := rdsConfig()
				_ = c.BeforeConnect(ctx, next)
				return next.Password
			}, "1s", "10ms").Should(Equal("tok-3"))

			Expect(logger.entries()).NotTo(BeEmpty())
		})
	})

	// -------------------------------------------------------------------------
	Describe("concurrent BeforeConnect and Close", func() {
		It("handles concurrent calls safely and spawns one session per key", func() {
			const goroutines = 20

			var (
				wg   sync.WaitGroup
				mu   sync.Mutex
				errs []error
			)

			wg.Add(goroutines)
			for i := 0; i < goroutines; i++ {
				go func() {
					defer wg.Done()
					err := connector.BeforeConnect(ctx, rdsConfig())
					if err != nil {
						mu.Lock()
						errs = append(errs, err)
						mu.Unlock()
					}
				}()
			}
			wg.Wait()

			Expect(errs).To(BeEmpty())
			Expect(connector.sessions).To(HaveLen(1))
		})

		It("handles concurrent BeforeConnect and Close without races", func() {
			var wg sync.WaitGroup
			for i := 0; i < 10; i++ {
				wg.Add(2)
				go func() {
					defer wg.Done()
					_ = connector.BeforeConnect(ctx, rdsConfig())
				}()
				go func() {
					defer wg.Done()
					connector.Close()
				}()
			}
			wg.Wait()
		})
	})
})
