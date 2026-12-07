package ranking

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	pb "example.com/linkup/internal/ranking/pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type fixedRanker struct {
	response *pb.RankResponse
	err      error
}

func (r fixedRanker) Rank(context.Context, *pb.RankRequest, ...grpc.CallOption) (*pb.RankResponse, error) {
	return r.response, r.err
}

func TestRankValidatesExactPermutation(t *testing.T) {
	candidates := []*pb.RankCandidate{{Id: "u2"}, {Id: "u1"}}
	tests := []struct {
		name string
		ids  []string
	}{
		{name: "unknown", ids: []string{"u3", "u1"}},
		{name: "duplicate", ids: []string{"u1", "u1"}},
		{name: "missing", ids: []string{"u1"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := Rank(context.Background(), fixedRanker{response: &pb.RankResponse{OrderedIds: test.ids}}, candidates)
			if !errors.Is(err, ErrInvalidResponse) {
				t.Fatalf("Rank error = %v, want ErrInvalidResponse", err)
			}
		})
	}
}

func TestFallbackUsesFeaturesAndStableIDTieBreak(t *testing.T) {
	candidates := []*pb.RankCandidate{
		{Id: "u5", SharedInterests: 1, InterestCount: 3},
		{Id: "u2", SharedInterests: 2, InterestCount: 7},
		{Id: "u4", SharedInterests: 1, InterestCount: 2},
		{Id: "u3", SharedInterests: 1, InterestCount: 2},
	}
	got := Fallback(candidates)
	want := []string{"u2", "u3", "u4", "u5"}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("fallback order = %v, want %v", got, want)
		}
	}
}

func TestRankerOverRealGRPCConnection(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	pb.RegisterRankerServer(server, Server{})
	go func() { _ = server.Serve(listener) }()
	defer server.Stop()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	connection, err := grpc.DialContext(ctx, listener.Addr().String(),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithBlock(),
	)
	if err != nil {
		t.Fatalf("dial test ranker: %v", err)
	}
	defer connection.Close()

	client := pb.NewRankerClient(connection)
	result, err := Rank(ctx, client, []*pb.RankCandidate{
		{Id: "u2", SharedInterests: 1, InterestCount: 2},
		{Id: "u1", SharedInterests: 2, InterestCount: 3},
	})
	if err != nil {
		t.Fatalf("rank over gRPC: %v", err)
	}
	if len(result) != 2 || result[0] != "u1" || result[1] != "u2" {
		t.Fatalf("unexpected remote order %v", result)
	}
}
