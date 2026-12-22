package common

import (
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
)

func TestConnectionStringEscapesCredentials(t *testing.T) {
	const password = "p@ss/w:rd?#%"
	t.Setenv("POSTGRES_USER", "user")
	t.Setenv("POSTGRES_PASSWORD", password)
	t.Setenv("POSTGRES_DB", "scheduler")
	t.Setenv("POSTGRES_HOST", "db.internal")

	cfg, err := pgxpool.ParseConfig(GetDBConnectionString())
	if err != nil {
		t.Fatalf("connection string does not parse: %v", err)
	}
	c := cfg.ConnConfig
	if c.Password != password || c.Host != "db.internal" || c.Database != "scheduler" || c.User != "user" {
		t.Errorf("got user=%q password=%q host=%q db=%q", c.User, c.Password, c.Host, c.Database)
	}
}
