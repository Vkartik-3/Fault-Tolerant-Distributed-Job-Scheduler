// Package db holds the PostgreSQL schema.
package db

import _ "embed"

// Schema is setup.sql, the same file the Postgres image runs on first start.
//
//go:embed setup.sql
var Schema string
