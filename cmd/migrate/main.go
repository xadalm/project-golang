package main

import (
	"context"
	"errors"
	"log"
	"os"
	"time"

	"example.com/linkup/internal/dbcommand"
	"example.com/linkup/internal/postgres"
)

func main() {
	if err := run(); err != nil {
		if errors.Is(err, postgres.ErrDatabaseFailure) || errors.Is(err, postgres.ErrDatabaseTimeout) {
			log.Print("database migration failed (database details redacted)")
		} else {
			log.Printf("database migration failed: %v", err)
		}
		os.Exit(1)
	}
}

func run() (result error) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	store, err := dbcommand.OpenStore(ctx)
	if err != nil {
		return err
	}
	defer func() {
		if err := store.Close(); err != nil {
			result = errors.Join(result, err)
		}
	}()
	return store.Migrate(ctx)
}
