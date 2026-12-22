// Package db opens connection pools, optionally pinned to one schema.
package db

import (
	"context"
	"fmt"
	"regexp"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Open returns a pool whose connections use schema as their search_path (empty
// keeps the server's default). It does not connect, so it succeeds while the
// database is down.
func Open(ctx context.Context, url, schema string, maxConns int) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, err
	}
	if schema != "" {
		cfg.ConnConfig.RuntimeParams["search_path"] = schema
	}
	if maxConns > 0 {
		cfg.MaxConns = int32(maxConns)
	}
	return pgxpool.NewWithConfig(ctx, cfg)
}

var schemaName = regexp.MustCompile(`^[a-z_][a-z0-9_]{0,62}$`)

// ResetSchema drops schema and everything in it, then creates it empty.
func ResetSchema(ctx context.Context, url, schema string) error {
	if err := checkDroppable(schema); err != nil {
		return err
	}
	return exec(ctx, url, "DROP SCHEMA IF EXISTS "+schema+" CASCADE; CREATE SCHEMA "+schema)
}

// DropSchema drops schema and everything in it.
func DropSchema(ctx context.Context, url, schema string) error {
	if err := checkDroppable(schema); err != nil {
		return err
	}
	return exec(ctx, url, "DROP SCHEMA IF EXISTS "+schema+" CASCADE")
}

func checkDroppable(schema string) error {
	if !schemaName.MatchString(schema) || schema == "public" || schema == "information_schema" ||
		len(schema) >= 3 && schema[:3] == "pg_" {
		return fmt.Errorf("refusing to drop schema %q: use a dedicated lower case name", schema)
	}
	return nil
}

func exec(ctx context.Context, url, sql string) error {
	conn, err := pgx.Connect(ctx, url)
	if err != nil {
		return err
	}
	defer conn.Close(context.WithoutCancel(ctx))
	_, err = conn.Exec(ctx, sql)
	return err
}
