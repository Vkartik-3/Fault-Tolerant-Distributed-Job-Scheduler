package common

import (
	"context"
	"fmt"
	"log"
	"net"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	DefaultHeartbeat = 5 * time.Second

	dbConnectAttempts   = 6
	dbConnectRetryDelay = 5 * time.Second
)

func GetDBConnectionString() string {
	var missingEnvVars []string

	checkEnvVar := func(envVar, envVarName string) {
		if envVar == "" {
			missingEnvVars = append(missingEnvVars, envVarName)
		}
	}

	dbUser := os.Getenv("POSTGRES_USER")
	checkEnvVar(dbUser, "POSTGRES_USER")

	dbPassword := os.Getenv("POSTGRES_PASSWORD")
	checkEnvVar(dbPassword, "POSTGRES_PASSWORD")

	dbName := os.Getenv("POSTGRES_DB")
	checkEnvVar(dbName, "POSTGRES_DB")

	dbHost := os.Getenv("POSTGRES_HOST")
	if dbHost == "" {
		dbHost = "localhost"
	}

	if len(missingEnvVars) > 0 {
		log.Fatalf("The following required environment variables are not set: %s",
			strings.Join(missingEnvVars, ", "))
	}

	// Built with net/url so credentials containing characters such as @ or /
	// are escaped rather than changing the meaning of the URL.
	dsn := url.URL{
		Scheme: "postgres",
		User:   url.UserPassword(dbUser, dbPassword),
		Host:   net.JoinHostPort(dbHost, "5432"),
		Path:   "/" + dbName,
	}
	return dsn.String()
}

// ConnectToDatabase opens a pool and verifies it with a ping, retrying while the
// database starts up. pgxpool.New connects lazily, so the ping is what proves
// the database is reachable.
func ConnectToDatabase(ctx context.Context, dbConnectionString string) (*pgxpool.Pool, error) {
	dbPool, err := pgxpool.New(ctx, dbConnectionString)
	if err != nil {
		return nil, err
	}

	for attempt := 1; attempt <= dbConnectAttempts; attempt++ {
		pingCtx, cancel := context.WithTimeout(ctx, dbConnectRetryDelay)
		err = dbPool.Ping(pingCtx)
		cancel()
		if err == nil {
			log.Printf("Connected to the database.")
			return dbPool, nil
		}
		if attempt == dbConnectAttempts {
			break
		}
		log.Printf("Failed to connect to the database (attempt %d/%d): %v", attempt, dbConnectAttempts, err)
		select {
		case <-time.After(dbConnectRetryDelay):
		case <-ctx.Done():
			dbPool.Close()
			return nil, ctx.Err()
		}
	}

	dbPool.Close()
	return nil, fmt.Errorf("database unreachable after %d attempts: %w", dbConnectAttempts, err)
}
