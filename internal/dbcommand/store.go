package dbcommand

import (
	"context"
	"errors"
	"os"
	"strconv"
	"strings"
	"time"

	"example.com/linkup/internal/postgres"
)

func OpenStore(ctx context.Context) (*postgres.Store, error) {
	dsn := env("DATABASE_URL", "postgres://linkup:linkup@localhost:5432/linkup?sslmode=disable")
	queryTimeout, err := positiveMillis("DB_QUERY_TIMEOUT_MS", 5000)
	if err != nil {
		return nil, err
	}
	lockTimeout, err := positiveMillis("DB_LOCK_TIMEOUT_MS", 4000)
	if err != nil {
		return nil, err
	}
	maxConnections, err := boundedInt("DB_MAX_OPEN_CONNS", 10, 2, 100)
	if err != nil {
		return nil, err
	}
	return postgres.Open(ctx, dsn, maxConnections, queryTimeout, lockTimeout)
}

func env(key, fallback string) string {
	if value := strings.TrimSpace(os.Getenv(key)); value != "" {
		return value
	}
	return fallback
}

func positiveMillis(name string, fallback int) (time.Duration, error) {
	value, err := strconv.Atoi(env(name, strconv.Itoa(fallback)))
	if err != nil || value <= 0 || value > 24*60*60*1000 {
		return 0, errors.New(name + " must be between 1 and 86400000")
	}
	return time.Duration(value) * time.Millisecond, nil
}

func boundedInt(name string, fallback, minimum, maximum int) (int, error) {
	value, err := strconv.Atoi(env(name, strconv.Itoa(fallback)))
	if err != nil || value < minimum || value > maximum {
		return 0, errors.New(name + " is outside its allowed range")
	}
	return value, nil
}
