package pgxaws_test

import (
	"context"
	"fmt"
	"os"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pgx-contrib/pgxaws"
)

func ExampleNewConnector() {
	dsn := os.Getenv("PGX_DATABASE_URL")
	if dsn == "" {
		return
	}

	config, err := pgxpool.ParseConfig(dsn)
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
	// close the pool
	defer pool.Close()

	rows, err := pool.Query(ctx, "SELECT * from organization")
	if err != nil {
		panic(err)
	}
	// close the rows
	defer rows.Close()

	// Organization struct must be defined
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
}
