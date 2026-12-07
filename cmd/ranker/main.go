package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"example.com/linkup/internal/ranking"
	pb "example.com/linkup/internal/ranking/pb"
	"google.golang.org/grpc"
)

func main() {
	if err := run(); err != nil {
		log.Printf("ranking service failed: %v", err)
		os.Exit(1)
	}
}

func run() error {
	address := env("RANKER_ADDR", ":9090")
	shutdownTimeout, err := positiveMillis("RANKER_SHUTDOWN_MS", "5000")
	if err != nil {
		return err
	}
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return fmt.Errorf("listen for gRPC on %s: %w", address, err)
	}
	server := grpc.NewServer(
		grpc.MaxRecvMsgSize(1<<20),
		grpc.MaxSendMsgSize(1<<20),
		grpc.UnaryInterceptor(logRPC),
	)
	pb.RegisterRankerServer(server, ranking.Server{})

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	serveErrors := make(chan error, 1)
	go func() { serveErrors <- server.Serve(listener) }()
	log.Printf("ranking service listening on %s", address)

	select {
	case err := <-serveErrors:
		if err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			return fmt.Errorf("serve gRPC: %w", err)
		}
		return nil
	case <-ctx.Done():
	}

	stopped := make(chan struct{})
	go func() {
		server.GracefulStop()
		close(stopped)
	}()
	wait := time.NewTimer(shutdownTimeout)
	defer wait.Stop()
	select {
	case <-stopped:
		if err := <-serveErrors; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			return fmt.Errorf("serve gRPC: %w", err)
		}
		return nil
	case <-wait.C:
		server.Stop()
		<-stopped
		if err := <-serveErrors; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			return fmt.Errorf("force stop gRPC: %w", err)
		}
		return nil
	}
}

func logRPC(ctx context.Context, request any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	started := time.Now()
	response, err := handler(ctx, request)
	if err != nil {
		slog.Warn("ranking RPC failed", "method", info.FullMethod, "duration", time.Since(started), "error", err)
		return nil, err
	}
	slog.Info("ranking RPC completed", "method", info.FullMethod, "duration", time.Since(started))
	return response, nil
}

func positiveMillis(name, fallback string) (time.Duration, error) {
	value, err := strconv.Atoi(env(name, fallback))
	if err != nil || value <= 0 || value > 24*60*60*1000 {
		return 0, fmt.Errorf("%s must be between 1 and 86400000", name)
	}
	return time.Duration(value) * time.Millisecond, nil
}

func env(key, fallback string) string {
	if value := strings.TrimSpace(os.Getenv(key)); value != "" {
		return value
	}
	return fallback
}
