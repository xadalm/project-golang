package httpapi

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"example.com/linkup/internal/demo"
	"example.com/linkup/internal/interaction"
	"example.com/linkup/internal/memory"
	"example.com/linkup/internal/ranking"
	pb "example.com/linkup/internal/ranking/pb"
	"google.golang.org/grpc"
)

type blockingRanker struct {
	pb.UnimplementedRankerServer
	started  chan struct{}
	release  chan struct{}
	canceled chan struct{}
}

func (s *blockingRanker) Rank(ctx context.Context, request *pb.RankRequest) (*pb.RankResponse, error) {
	close(s.started)
	select {
	case <-s.release:
		ids := make([]string, len(request.Candidates))
		for i, candidate := range request.Candidates {
			ids[i] = candidate.Id
		}
		return &pb.RankResponse{OrderedIds: ids}, nil
	case <-ctx.Done():
		close(s.canceled)
		return nil, ctx.Err()
	}
}

func TestDrainWaitsForRankerRPCAndCancelsOnClientAbort(t *testing.T) {
	t.Run("rpc completes inside drain", func(t *testing.T) {
		api, handler, rankServer, closeRanker := newBlockingRankAPI(t)
		defer closeRanker()
		recorder := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/v1/me/discovery?interest=go&rank=grpc", nil)
		req.Header.Set("X-Demo-User", "u1")
		done := make(chan struct{})
		go func() {
			handler.ServeHTTP(recorder, req)
			close(done)
		}()
		waitForRankRPC(t, rankServer.started)

		api.Drain()
		rejected := request(t, handler, http.MethodGet, "/v1/me/discovery?interest=go&rank=grpc", "u1")
		if rejected.Code != http.StatusServiceUnavailable {
			t.Fatalf("new operation after drain returned %d", rejected.Code)
		}
		close(rankServer.release)
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("admitted HTTP handler did not finish after RPC released")
		}
		if recorder.Code != http.StatusOK {
			t.Fatalf("admitted request did not return success: %d %s", recorder.Code, recorder.Body)
		}
		if err := api.WaitIdle(context.Background()); err != nil {
			t.Fatalf("wait for drained handler: %v", err)
		}
	})

	t.Run("client abort cancels rpc before dependencies close", func(t *testing.T) {
		api, handler, rankServer, closeRanker := newBlockingRankAPI(t)
		defer closeRanker()
		requestContext, cancelRequest := context.WithCancel(context.Background())
		recorder := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/v1/me/discovery?interest=go&rank=grpc", nil).WithContext(requestContext)
		req.Header.Set("X-Demo-User", "u1")
		done := make(chan struct{})
		go func() {
			handler.ServeHTTP(recorder, req)
			close(done)
		}()
		waitForRankRPC(t, rankServer.started)
		api.Drain()
		cancelRequest()
		waitForRankRPC(t, rankServer.canceled)
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("cancelled HTTP handler did not finish")
		}
		if err := api.WaitIdle(context.Background()); err != nil {
			t.Fatalf("wait for cancelled handler before closing dependencies: %v", err)
		}
	})
}

func newBlockingRankAPI(t *testing.T) (*Server, http.Handler, *blockingRanker, func()) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	rpcServer := grpc.NewServer()
	rankerService := &blockingRanker{
		started: make(chan struct{}), release: make(chan struct{}), canceled: make(chan struct{}),
	}
	pb.RegisterRankerServer(rpcServer, rankerService)
	go func() { _ = rpcServer.Serve(listener) }()

	client, err := ranking.Dial(context.Background(), listener.Addr().String())
	if err != nil {
		rpcServer.Stop()
		t.Fatal(err)
	}
	api, err := NewWithOptions(memory.NewProfiles(demo.Profiles()),
		interaction.NewService(memory.NewInteractions(), nil), 3*time.Second,
		slog.New(slog.NewTextHandler(io.Discard, nil)), Options{
			MaxActiveRequests: 1, MaxQueuedRequests: 1, ReadWorkers: 2,
			RankTimeout: 2 * time.Second, Ranker: client,
		})
	if err != nil {
		_ = client.Close()
		rpcServer.Stop()
		t.Fatal(err)
	}
	closeDependencies := func() {
		if err := client.Close(); err != nil {
			t.Errorf("close ranking client: %v", err)
		}
		rpcServer.Stop()
		_ = listener.Close()
	}
	return api, api.Handler(), rankerService, closeDependencies
}

func waitForRankRPC(t *testing.T, signal <-chan struct{}) {
	t.Helper()
	select {
	case <-signal:
	case <-time.After(time.Second):
		t.Fatal("ranker RPC did not reach expected lifecycle state")
	}
}
