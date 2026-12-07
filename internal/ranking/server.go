package ranking

import (
	"context"
	"errors"

	"example.com/linkup/internal/profiles"
	pb "example.com/linkup/internal/ranking/pb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type Server struct {
	pb.UnimplementedRankerServer
}

func (Server) Rank(ctx context.Context, request *pb.RankRequest) (*pb.RankResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	if request == nil || len(request.Candidates) > profiles.DiscoveryWindowLimit {
		return nil, status.Error(codes.InvalidArgument, "candidate window exceeds the configured limit")
	}
	if err := ValidateRequest(request.Candidates); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if err := ctx.Err(); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	return &pb.RankResponse{OrderedIds: Fallback(request.Candidates)}, nil
}

func ValidateRequest(candidates []*pb.RankCandidate) error {
	if len(candidates) > profiles.DiscoveryWindowLimit {
		return errors.New("too many candidate IDs")
	}
	seen := make(map[string]struct{}, len(candidates))
	for _, candidate := range candidates {
		if candidate == nil || candidate.Id == "" {
			return errors.New("candidate ID is required")
		}
		if candidate.InterestCount == 0 || candidate.InterestCount > 32 ||
			candidate.SharedInterests > candidate.InterestCount {
			return errors.New("candidate interest features are outside allowed bounds")
		}
		if _, exists := seen[candidate.Id]; exists {
			return errors.New("candidate IDs must be unique")
		}
		seen[candidate.Id] = struct{}{}
	}
	return nil
}
