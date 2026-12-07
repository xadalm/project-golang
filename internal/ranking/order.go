package ranking

import (
	"context"
	"errors"
	"fmt"
	"sort"

	pb "example.com/linkup/internal/ranking/pb"
	"google.golang.org/grpc"
)

var ErrInvalidResponse = errors.New("ranker returned an invalid permutation")

type RPCClient interface {
	Rank(context.Context, *pb.RankRequest, ...grpc.CallOption) (*pb.RankResponse, error)
}

func Rank(ctx context.Context, client RPCClient, candidates []*pb.RankCandidate) ([]string, error) {
	if client == nil {
		return nil, errors.New("ranking client is not configured")
	}
	response, err := client.Rank(ctx, &pb.RankRequest{Candidates: candidates})
	if err != nil {
		return nil, fmt.Errorf("call ranking service: %w", err)
	}
	if response == nil {
		return nil, ErrInvalidResponse
	}
	if err := ValidatePermutation(candidates, response.OrderedIds); err != nil {
		return nil, err
	}
	return append([]string(nil), response.OrderedIds...), nil
}

func ValidatePermutation(candidates []*pb.RankCandidate, orderedIDs []string) error {
	expected := make(map[string]struct{}, len(candidates))
	for _, candidate := range candidates {
		if candidate == nil || candidate.Id == "" {
			return fmt.Errorf("%w: empty candidate ID", ErrInvalidResponse)
		}
		if _, exists := expected[candidate.Id]; exists {
			return fmt.Errorf("%w: duplicate candidate ID %q", ErrInvalidResponse, candidate.Id)
		}
		expected[candidate.Id] = struct{}{}
	}
	if len(orderedIDs) != len(expected) {
		return fmt.Errorf("%w: got %d IDs, want %d", ErrInvalidResponse, len(orderedIDs), len(expected))
	}
	seen := make(map[string]struct{}, len(orderedIDs))
	for _, id := range orderedIDs {
		if _, exists := expected[id]; !exists {
			return fmt.Errorf("%w: unknown ID %q", ErrInvalidResponse, id)
		}
		if _, exists := seen[id]; exists {
			return fmt.Errorf("%w: repeated ID %q", ErrInvalidResponse, id)
		}
		seen[id] = struct{}{}
	}
	return nil
}

func Fallback(candidates []*pb.RankCandidate) []string {
	ordered := append([]*pb.RankCandidate(nil), candidates...)
	sort.Slice(ordered, func(i, j int) bool {
		left, right := score(ordered[i]), score(ordered[j])
		if left != right {
			return left > right
		}
		return ordered[i].Id < ordered[j].Id
	})
	result := make([]string, len(ordered))
	for i, candidate := range ordered {
		result[i] = candidate.Id
	}
	return result
}

func score(candidate *pb.RankCandidate) int64 {
	return int64(candidate.SharedInterests)*100 - int64(candidate.InterestCount)
}
