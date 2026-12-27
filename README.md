# pgxaws

[![CI](https://github.com/pgx-contrib/pgxaws/actions/workflows/ci.yml/badge.svg)](https://github.com/pgx-contrib/pgxaws/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/pgx-contrib/pgxaws)](https://github.com/pgx-contrib/pgxaws/releases)
[![Go Reference](https://pkg.go.dev/badge/github.com/pgx-contrib/pgxaws.svg)](https://pkg.go.dev/github.com/pgx-contrib/pgxaws)
[![License](https://img.shields.io/github/license/pgx-contrib/pgxaws)](LICENSE)
[![Go](https://img.shields.io/badge/Go-1.26-00ADD8?logo=go&logoColor=white)](https://go.dev)
[![pgx](https://img.shields.io/badge/pgx-v5-blue)](https://github.com/jackc/pgx)
[![AWS](https://img.shields.io/badge/AWS-SDK_v2-orange)](https://github.com/aws/aws-sdk-go-v2)

AWS IAM authentication for [pgx v5](https://github.com/jackc/pgx), supporting Amazon RDS and Aurora DSQL connections.

> Looking for DynamoDB or S3 query caching? Those backends moved to [`github.com/pgx-contrib/pgxcache/pgxdynamo`](https://github.com/pgx-contrib/pgxcache/tree/main/pgxdynamo) and [`github.com/pgx-contrib/pgxcache/pgxs3`](https://github.com/pgx-contrib/pgxcache/tree/main/pgxs3).

## Features

- **IAM Authentication** for Amazon RDS and Aurora DSQL via `pgx.ConnConfig.BeforeConnect`
- **Automatic token refresh** — per-endpoint tokens are renewed every 10 minutes in the background (configurable via `WithRefreshInterval`)
- **Functional `Option` API** — `WithAWSOptions`, `WithAuthorizer`, `WithRefreshInterval`, `WithLogger`
- **Pluggable `Authorizer` interface** — includes built-in `RDSAuth` and `DSQLAuth` implementations

## Installation

```bash
go get github.com/pgx-contrib/pgxaws
```

## Usage

### Connector (RDS / DSQL)

The `Connector` automatically detects whether the host is an RDS or DSQL endpoint and issues the appropriate IAM auth token.

```go
config, err := pgxpool.ParseConfig(os.Getenv("PGX_DATABASE_URL"))
if err != nil {
    panic(err)
}

ctx := context.Background()
// Create a new pgxaws.Connector
connector, err := pgxaws.NewConnector(ctx)
if err != nil {
    panic(err)
}
// close the connector
defer connector.Close()

config.BeforeConnect = connector.BeforeConnect

// Create a new pgxpool with the config
pool, err := pgxpool.NewWithConfig(ctx, config)
if err != nil {
    panic(err)
}
defer pool.Close()

rows, err := pool.Query(ctx, "SELECT * from organization")
if err != nil {
    panic(err)
}
defer rows.Close()

type Organization struct {
    Name string `db:"name"`
}

for rows.Next() {
    organization, err := pgx.RowToStructByName[Organization](rows)
    if err != nil {
        panic(err)
    }
    fmt.Println(organization.Name)
}
```

## Development

### DevContainer

Open in VS Code with the Dev Containers extension. The environment provides Go
and Nix automatically.

### Nix

```bash
nix develop          # enter shell with Go
go tool ginkgo run -r
```

### Run tests

```bash
# All Ginkgo specs are unit tests (no database required)
go tool ginkgo run -r --race
```

`PGX_DATABASE_URL` is only read by `ExampleNewConnector` (not run as a Ginkgo spec).

## License

[MIT](LICENSE)
