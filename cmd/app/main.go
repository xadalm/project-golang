package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"example.com/linkup/internal/httpapi"
	"example.com/linkup/internal/interaction"
	"example.com/linkup/internal/lifecycle"
	"example.com/linkup/internal/postgres"
	"example.com/linkup/internal/profileapi"
	"example.com/linkup/internal/ranking"
	"example.com/linkup/internal/readiness"
)

func main() {
	if err := run(); err != nil {
		if errors.Is(err, postgres.ErrDatabaseFailure) || errors.Is(err, postgres.ErrDatabaseTimeout) {
			log.Printf("application failed during database startup or cleanup (database details redacted)")
		} else {
			log.Printf("application failed: %v", err)
		}
		os.Exit(1)
	}
}

func run() error {
	appAddr := env("APP_ADDR", ":8080")
	profileURL := env("PROFILE_API_URL", "http://127.0.0.1:8081")
	rankerAddr := env("RANKER_ADDR", "dns:///127.0.0.1:9090")
	databaseURL := env("DATABASE_URL", "postgres://linkup:linkup@localhost:5432/linkup?sslmode=disable")
	commandBudget, err := positiveMillis("COMMAND_BUDGET_MS", "900")
	if err != nil {
		return err
	}
	clientTimeout, err := positiveMillis("PROFILE_HTTP_TIMEOUT_MS", "700")
	if err != nil {
		return err
	}
	shutdownGrace, err := positiveMillis("SHUTDOWN_GRACE_MS", "8000")
	if err != nil {
		return err
	}
	maxResponseBytes, err := boundedInt("PROFILE_RESPONSE_LIMIT_BYTES", "4096", 128, 1<<20)
	if err != nil {
		return err
	}
	databaseTimeout, err := positiveMillis("DB_QUERY_TIMEOUT_MS", "700")
	if err != nil {
		return err
	}
	lockTimeout, err := positiveMillis("DB_LOCK_TIMEOUT_MS", "400")
	if err != nil {
		return err
	}
	maxConnections, err := boundedInt("DB_MAX_OPEN_CONNS", "10", 2, 100)
	if err != nil {
		return err
	}
	maxActive, err := boundedInt("MAX_ACTIVE_REQUESTS", "64", 1, 10000)
	if err != nil {
		return err
	}
	maxQueued, err := boundedInt("MAX_QUEUED_REQUESTS", "128", 0, 10000)
	if err != nil {
		return err
	}
	readWorkers, err := boundedInt("DISCOVERY_READ_WORKERS", "2", 1, 2)
	if err != nil {
		return err
	}
	rankTimeout, err := positiveMillis("RANKING_RPC_TIMEOUT_MS", "600")
	if err != nil {
		return err
	}
	if rankTimeout > commandBudget {
		return errors.New("RANKING_RPC_TIMEOUT_MS cannot exceed COMMAND_BUDGET_MS")
	}
	probeInterval, err := positiveMillis("READINESS_PROBE_INTERVAL_MS", "1000")
	if err != nil {
		return err
	}
	probeTimeout, err := positiveMillis("READINESS_PROBE_TIMEOUT_MS", "500")
	if err != nil {
		return err
	}
	staleAfter, err := positiveMillis("READINESS_STALE_AFTER_MS", "5000")
	if err != nil {
		return err
	}
	recoveryCount, err := boundedInt("READINESS_RECOVERY_SUCCESSES", "2", 1, 100)
	if err != nil {
		return err
	}
	if staleAfter <= probeInterval || probeTimeout > probeInterval {
		return errors.New("readiness stale interval must exceed probe interval and probe timeout cannot exceed it")
	}

	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	startupContext, cancelStartup := context.WithTimeout(context.Background(), databaseTimeout)
	store, err := postgres.Open(startupContext, databaseURL, maxConnections, databaseTimeout, lockTimeout)
	cancelStartup()
	if err != nil {
		return err
	}
	profileTransport := &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   clientTimeout,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		MaxIdleConns: 100, MaxIdleConnsPerHost: 16,
		IdleConnTimeout: 90 * time.Second,
	}
	profileHTTPClient := &http.Client{Timeout: clientTimeout, Transport: profileTransport}
	profileClient, err := profileapi.NewClient(profileURL, profileHTTPClient, maxResponseBytes)
	if err != nil {
		profileTransport.CloseIdleConnections()
		return errors.Join(err, closeStore(store))
	}
	rankerClient, err := ranking.Dial(context.Background(), rankerAddr)
	if err != nil {
		profileTransport.CloseIdleConnections()
		return errors.Join(err, closeStore(store))
	}

	readinessMonitor, err := readiness.New(store.CheckReady, probeInterval, probeTimeout, staleAfter, recoveryCount)
	if err != nil {
		return closeDependencies(rankerClient, profileTransport, store, err)
	}
	interactions := interaction.NewService(store, profileClient)
	api, err := httpapi.NewWithOptions(store, interactions, commandBudget, logger, httpapi.Options{
		MaxActiveRequests: maxActive,
		MaxQueuedRequests: maxQueued,
		ReadWorkers:       readWorkers,
		RankTimeout:       rankTimeout,
		Ranker:            rankerClient,
		Readiness:         readinessMonitor.Snapshot,
	})
	if err != nil {
		return closeDependencies(rankerClient, profileTransport, store, err)
	}

	server := &http.Server{
		Addr: appAddr, Handler: api.Handler(),
		ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 5 * time.Second,
		WriteTimeout: commandBudget + 2*time.Second, IdleTimeout: 30 * time.Second,
		MaxHeaderBytes: 16 << 10,
	}
	listener, err := net.Listen("tcp", appAddr)
	if err != nil {
		return closeDependencies(rankerClient, profileTransport, store, fmt.Errorf("listen on %s: %w", appAddr, err))
	}

	monitorContext, stopMonitor := context.WithCancel(context.Background())
	monitorDone := make(chan struct{})
	go func() {
		defer close(monitorDone)
		readinessMonitor.Run(monitorContext)
	}()
	signalContext, stopSignals := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stopSignals()
	serveErrors := make(chan error, 1)
	go func() {
		logger.Info("application listening", "address", appAddr)
		serveErrors <- server.Serve(listener)
	}()

	var runErr error
	serveReturned := false
	select {
	case err := <-serveErrors:
		serveReturned = true
		if !errors.Is(err, http.ErrServerClosed) {
			runErr = fmt.Errorf("serve HTTP: %w", err)
		}
	case <-signalContext.Done():
	}

	api.Drain()
	readinessMonitor.Drain()
	shutdownContext, cancelShutdown := context.WithTimeout(context.Background(), shutdownGrace)
	shutdownErr := server.Shutdown(shutdownContext)
	if shutdownErr != nil {
		runErr = errors.Join(runErr, fmt.Errorf("gracefully shut down HTTP server: %w", shutdownErr))
		if closeErr := server.Close(); closeErr != nil {
			runErr = errors.Join(runErr, fmt.Errorf("force close HTTP server: %w", closeErr))
		}
	}
	cancelShutdown()

	cleanupContext, cancelCleanup := context.WithTimeout(context.Background(), 3*time.Second)
	idleErr := api.WaitIdle(cleanupContext)
	cancelCleanup()
	stopMonitor()
	<-monitorDone
	if idleErr != nil {
		return errors.Join(runErr, fmt.Errorf("wait for admitted HTTP handlers before closing dependencies: %w", idleErr))
	}
	if !serveReturned {
		if serveErr := <-serveErrors; serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			runErr = errors.Join(runErr, fmt.Errorf("serve HTTP: %w", serveErr))
		}
	}
	return closeDependencies(rankerClient, profileTransport, store, runErr)
}

func closeDependencies(ranker *ranking.Client, transport *http.Transport, store *postgres.Store, cause error) error {
	return lifecycle.CloseReverse(cause,
		lifecycle.Resource{Name: "PostgreSQL pool", Close: store.Close},
		lifecycle.Resource{Name: "Profile API transport", Close: func() error {
			transport.CloseIdleConnections()
			return nil
		}},
		lifecycle.Resource{Name: "ranking gRPC client", Close: ranker.Close},
	)
}

func closeStore(store *postgres.Store) error {
	if err := store.Close(); err != nil {
		return fmt.Errorf("close PostgreSQL pool: %w", err)
	}
	return nil
}

func positiveMillis(name, fallback string) (time.Duration, error) {
	value, err := strconv.Atoi(env(name, fallback))
	if err != nil || value <= 0 || value > 24*60*60*1000 {
		return 0, fmt.Errorf("%s must be between 1 and 86400000 milliseconds", name)
	}
	return time.Duration(value) * time.Millisecond, nil
}

func boundedInt(name, fallback string, minimum, maximum int) (int, error) {
	value, err := strconv.Atoi(env(name, fallback))
	if err != nil || value < minimum || value > maximum {
		return 0, fmt.Errorf("%s must be between %d and %d", name, minimum, maximum)
	}
	return value, nil
}

func env(key, fallback string) string {
	if value := strings.TrimSpace(os.Getenv(key)); value != "" {
		return value
	}
	return fallback
}
