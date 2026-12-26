package pgxaws

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/pgx-contrib/pgxcache"
)

func testAWSConfig() aws.Config {
	return aws.Config{
		Region:      "us-east-1",
		Credentials: staticCredentials(),
	}
}

var _ = Describe("DynamoQueryCacher", func() {
	// -------------------------------------------------------------------------
	Describe("Validation", func() {
		ctx := context.Background()
		key := &pgxcache.QueryKey{SQL: "SELECT 1"}
		item := &pgxcache.QueryItem{CommandTag: "SELECT"}

		It("returns errors on nil receiver, nil client, empty table, or nil key/item", func() {
			var nilCacher *DynamoQueryCacher
			_, err := nilCacher.Get(ctx, key)
			Expect(err).To(HaveOccurred())
			Expect(nilCacher.Set(ctx, key, item, time.Minute)).To(HaveOccurred())
			Expect(nilCacher.Reset(ctx)).To(HaveOccurred())

			empty := &DynamoQueryCacher{}
			_, err = empty.Get(ctx, key)
			Expect(err).To(HaveOccurred())
			Expect(empty.Set(ctx, key, item, time.Minute)).To(HaveOccurred())
			Expect(empty.Reset(ctx)).To(HaveOccurred())

			noTable := &DynamoQueryCacher{Client: dynamodb.NewFromConfig(testAWSConfig())}
			_, err = noTable.Get(ctx, key)
			Expect(err).To(HaveOccurred())
			Expect(noTable.Set(ctx, key, item, time.Minute)).To(HaveOccurred())
			Expect(noTable.Reset(ctx)).To(HaveOccurred())

			valid := &DynamoQueryCacher{Client: dynamodb.NewFromConfig(testAWSConfig()), Table: "queries"}
			_, err = valid.Get(ctx, nil)
			Expect(err).To(HaveOccurred())
			Expect(valid.Set(ctx, nil, item, time.Minute)).To(HaveOccurred())
			Expect(valid.Set(ctx, key, nil, time.Minute)).To(HaveOccurred())
			Expect(valid.Delete(ctx, nil)).To(HaveOccurred())
			Expect(nilCacher.Delete(ctx, key)).To(HaveOccurred())
			Expect(empty.Delete(ctx, key)).To(HaveOccurred())
			Expect(noTable.Delete(ctx, key)).To(HaveOccurred())
			Expect(valid.Close()).To(Succeed())
		})
	})

	// -------------------------------------------------------------------------
	Describe("Unit (HTTP stub)", func() {
		It("returns nil on Get when DynamoDB item is expired client-side", func() {
			item := &pgxcache.QueryItem{CommandTag: "SELECT"}
			raw, err := item.MarshalBinary()
			Expect(err).NotTo(HaveOccurred())

			expired := time.Now().UTC().Add(-time.Minute).Unix()
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/x-amz-json-1.0")
				_ = json.NewEncoder(w).Encode(map[string]any{
					"Item": map[string]any{
						"query_id":        map[string]string{"S": "k"},
						"query_data":      map[string]string{"B": base64.StdEncoding.EncodeToString(raw)},
						"query_expire_at": map[string]string{"N": strconv.FormatInt(expired, 10)},
					},
				})
			}))
			defer srv.Close()

			client := dynamodb.NewFromConfig(testAWSConfig(), func(o *dynamodb.Options) {
				o.BaseEndpoint = aws.String(srv.URL)
			})
			cacher := &DynamoQueryCacher{Client: client, Table: "queries"}

			got, err := cacher.Get(context.Background(), &pgxcache.QueryKey{SQL: "SELECT 1"})
			Expect(err).NotTo(HaveOccurred())
			Expect(got).To(BeNil())
		})

		It("returns item on Get when DynamoDB item has not expired", func() {
			item := &pgxcache.QueryItem{CommandTag: "SELECT"}
			raw, err := item.MarshalBinary()
			Expect(err).NotTo(HaveOccurred())

			future := time.Now().UTC().Add(time.Minute).Unix()
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/x-amz-json-1.0")
				_ = json.NewEncoder(w).Encode(map[string]any{
					"Item": map[string]any{
						"query_id":        map[string]string{"S": "k"},
						"query_data":      map[string]string{"B": base64.StdEncoding.EncodeToString(raw)},
						"query_expire_at": map[string]string{"N": strconv.FormatInt(future, 10)},
					},
				})
			}))
			defer srv.Close()

			client := dynamodb.NewFromConfig(testAWSConfig(), func(o *dynamodb.Options) {
				o.BaseEndpoint = aws.String(srv.URL)
			})
			cacher := &DynamoQueryCacher{Client: client, Table: "queries"}

			got, err := cacher.Get(context.Background(), &pgxcache.QueryKey{SQL: "SELECT 1"})
			Expect(err).NotTo(HaveOccurred())
			Expect(got).NotTo(BeNil())
			Expect(got.CommandTag).To(Equal("SELECT"))
		})

		It("bounds UnprocessedItems retries in Reset and respects context cancellation", func() {
			var batchCalls atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/x-amz-json-1.0")
				target := r.Header.Get("X-Amz-Target")
				if strings.HasSuffix(target, ".Scan") {
					_ = json.NewEncoder(w).Encode(map[string]any{
						"Items": []map[string]any{
							{"query_id": map[string]string{"S": "k1"}},
						},
					})
					return
				}
				batchCalls.Add(1)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"UnprocessedItems": map[string]any{
						"queries": []map[string]any{
							{"DeleteRequest": map[string]any{"Key": map[string]any{"query_id": map[string]string{"S": "k1"}}}},
						},
					},
				})
			}))
			defer srv.Close()

			client := dynamodb.NewFromConfig(testAWSConfig(), func(o *dynamodb.Options) {
				o.BaseEndpoint = aws.String(srv.URL)
			})
			cacher := &DynamoQueryCacher{Client: client, Table: "queries"}

			ctx, cancel := context.WithTimeout(context.Background(), 120*time.Millisecond)
			defer cancel()

			err := cacher.Reset(ctx)
			Expect(err).To(MatchError(context.DeadlineExceeded))
			Expect(batchCalls.Load()).To(BeNumerically(">=", 1))
		})
	})

	// -------------------------------------------------------------------------
	Describe("Integration", Ordered, func() {
		var (
			cacher *DynamoQueryCacher
			ctx    context.Context
			key    *pgxcache.QueryKey
		)

		BeforeAll(func() {
			table := os.Getenv("PGXAWS_DYNAMODB_TABLE")
			if table == "" {
				Skip("PGXAWS_DYNAMODB_TABLE not set")
			}

			var err error
			cacher, err = NewDynamoQueryCacher(context.Background(), table)
			Expect(err).NotTo(HaveOccurred())

			ctx = context.Background()
			key = &pgxcache.QueryKey{SQL: "SELECT 1"}

			// Start each integration run with a clean table.
			Expect(cacher.Reset(ctx)).To(Succeed())
		})

		It("returns nil for a missing key", func() {
			item, err := cacher.Get(ctx, key)
			Expect(err).NotTo(HaveOccurred())
			Expect(item).To(BeNil())
		})

		It("round-trips an item through Set and Get", func() {
			item := &pgxcache.QueryItem{CommandTag: "SELECT"}
			Expect(cacher.Set(ctx, key, item, time.Minute)).To(Succeed())

			got, err := cacher.Get(ctx, key)
			Expect(err).NotTo(HaveOccurred())
			Expect(got).NotTo(BeNil())
			Expect(got.CommandTag).To(Equal("SELECT"))
		})

		It("Reset removes all items so a subsequent Get returns nil", func() {
			Expect(cacher.Reset(ctx)).To(Succeed())

			got, err := cacher.Get(ctx, key)
			Expect(err).NotTo(HaveOccurred())
			Expect(got).To(BeNil())
		})
	})
})

var _ = Describe("S3QueryCacher", func() {
	// -------------------------------------------------------------------------
	Describe("Validation", func() {
		ctx := context.Background()
		key := &pgxcache.QueryKey{SQL: "SELECT 1"}
		item := &pgxcache.QueryItem{CommandTag: "SELECT"}

		It("returns errors on nil receiver, nil client, empty bucket, or nil key/item", func() {
			var nilCacher *S3QueryCacher
			_, err := nilCacher.Get(ctx, key)
			Expect(err).To(HaveOccurred())
			Expect(nilCacher.Set(ctx, key, item, time.Minute)).To(HaveOccurred())
			Expect(nilCacher.Reset(ctx)).To(HaveOccurred())

			empty := &S3QueryCacher{}
			_, err = empty.Get(ctx, key)
			Expect(err).To(HaveOccurred())
			Expect(empty.Set(ctx, key, item, time.Minute)).To(HaveOccurred())
			Expect(empty.Reset(ctx)).To(HaveOccurred())

			noBucket := &S3QueryCacher{Client: s3.NewFromConfig(testAWSConfig())}
			_, err = noBucket.Get(ctx, key)
			Expect(err).To(HaveOccurred())
			Expect(noBucket.Set(ctx, key, item, time.Minute)).To(HaveOccurred())
			Expect(noBucket.Reset(ctx)).To(HaveOccurred())

			valid := &S3QueryCacher{Client: s3.NewFromConfig(testAWSConfig()), Bucket: "queries"}
			_, err = valid.Get(ctx, nil)
			Expect(err).To(HaveOccurred())
			Expect(valid.Set(ctx, nil, item, time.Minute)).To(HaveOccurred())
			Expect(valid.Set(ctx, key, nil, time.Minute)).To(HaveOccurred())
			Expect(valid.Delete(ctx, nil)).To(HaveOccurred())
			Expect(nilCacher.Delete(ctx, key)).To(HaveOccurred())
			Expect(empty.Delete(ctx, key)).To(HaveOccurred())
			Expect(noBucket.Delete(ctx, key)).To(HaveOccurred())
			Expect(valid.Close()).To(Succeed())
		})
	})

	// -------------------------------------------------------------------------
	Describe("Unit (HTTP stub)", func() {
		It("returns an error when expires-at metadata is invalid", func() {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("x-amz-meta-expires-at", "not-a-timestamp")
				w.WriteHeader(http.StatusOK)
			}))
			defer srv.Close()

			client := s3.NewFromConfig(testAWSConfig(), func(o *s3.Options) {
				o.BaseEndpoint = aws.String(srv.URL)
				o.UsePathStyle = true
			})
			cacher := &S3QueryCacher{Client: client, Bucket: "queries"}

			_, err := cacher.Get(context.Background(), &pgxcache.QueryKey{SQL: "SELECT 1"})
			Expect(err).To(MatchError(ContainSubstring("invalid expires-at metadata")))
		})

		It("handles RFC3339Nano expiration metadata on Get", func() {
			item := &pgxcache.QueryItem{CommandTag: "SELECT"}
			raw, err := item.MarshalBinary()
			Expect(err).NotTo(HaveOccurred())

			future := time.Now().UTC().Add(time.Minute).Format(time.RFC3339Nano)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("x-amz-meta-expires-at", future)
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write(raw)
			}))
			defer srv.Close()

			client := s3.NewFromConfig(testAWSConfig(), func(o *s3.Options) {
				o.BaseEndpoint = aws.String(srv.URL)
				o.UsePathStyle = true
			})
			cacher := &S3QueryCacher{Client: client, Bucket: "queries"}

			got, err := cacher.Get(context.Background(), &pgxcache.QueryKey{SQL: "SELECT 1"})
			Expect(err).NotTo(HaveOccurred())
			Expect(got).NotTo(BeNil())
			Expect(got.CommandTag).To(Equal("SELECT"))
		})

		It("joins all DeleteObjects errors in Reset", func() {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/xml")
				if r.Method == http.MethodGet {
					_, _ = fmt.Fprint(w, `<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Name>queries</Name>
  <IsTruncated>false</IsTruncated>
  <Contents><Key>k1</Key></Contents>
  <Contents><Key>k2</Key></Contents>
</ListBucketResult>`)
					return
				}
				_, _ = fmt.Fprint(w, `<?xml version="1.0" encoding="UTF-8"?>
<DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Error><Key>k1</Key><Code>AccessDenied</Code><Message>denied1</Message></Error>
  <Error><Key>k2</Key><Code>InternalError</Code><Message>err2</Message></Error>
</DeleteResult>`)
			}))
			defer srv.Close()

			client := s3.NewFromConfig(testAWSConfig(), func(o *s3.Options) {
				o.BaseEndpoint = aws.String(srv.URL)
				o.UsePathStyle = true
			})
			cacher := &S3QueryCacher{Client: client, Bucket: "queries"}

			err := cacher.Reset(context.Background())
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("k1"))
			Expect(err.Error()).To(ContainSubstring("k2"))
		})
	})

	// -------------------------------------------------------------------------
	Describe("Integration", Ordered, func() {
		var (
			cacher *S3QueryCacher
			ctx    context.Context
			key    *pgxcache.QueryKey
		)

		BeforeAll(func() {
			bucket := os.Getenv("PGXAWS_S3_BUCKET")
			if bucket == "" {
				Skip("PGXAWS_S3_BUCKET not set")
			}

			var err error
			cacher, err = NewS3QueryCacher(context.Background(), bucket)
			Expect(err).NotTo(HaveOccurred())

			ctx = context.Background()
			key = &pgxcache.QueryKey{SQL: "SELECT 1"}

			// Start each integration run with a clean bucket.
			Expect(cacher.Reset(ctx)).To(Succeed())
		})

		It("returns nil for a missing key", func() {
			item, err := cacher.Get(ctx, key)
			Expect(err).NotTo(HaveOccurred())
			Expect(item).To(BeNil())
		})

		It("round-trips an item through Set and Get", func() {
			item := &pgxcache.QueryItem{CommandTag: "SELECT"}
			Expect(cacher.Set(ctx, key, item, time.Minute)).To(Succeed())

			got, err := cacher.Get(ctx, key)
			Expect(err).NotTo(HaveOccurred())
			Expect(got).NotTo(BeNil())
			Expect(got.CommandTag).To(Equal("SELECT"))
		})

		It("Get returns nil when the item TTL has already elapsed", func() {
			expiredKey := &pgxcache.QueryKey{SQL: "SELECT 'expired'"}
			item := &pgxcache.QueryItem{CommandTag: "SELECT"}
			// A negative TTL puts the expiry timestamp in the past.
			Expect(cacher.Set(ctx, expiredKey, item, -time.Second)).To(Succeed())

			got, err := cacher.Get(ctx, expiredKey)
			Expect(err).NotTo(HaveOccurred())
			Expect(got).To(BeNil())
		})

		It("Reset deletes all objects so a subsequent Get returns nil", func() {
			Expect(cacher.Reset(ctx)).To(Succeed())

			got, err := cacher.Get(ctx, key)
			Expect(err).NotTo(HaveOccurred())
			Expect(got).To(BeNil())
		})
	})
})
