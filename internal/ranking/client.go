package ranking

import (
	"context"
	"errors"
	"fmt"
	"strings"

	pb "example.com/linkup/internal/ranking/pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type Client struct {
	connection *grpc.ClientConn
	client     pb.RankerClient
}

func Dial(ctx context.Context, target string) (*Client, error) {
	if strings.TrimSpace(target) == "" {
		return nil, errors.New("ranking service address is required")
	}
	if !strings.Contains(target, "://") {
		target = "dns:///" + target
	}
	connection, err := grpc.NewClient(target, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, fmt.Errorf("create ranking client: %w", err)
	}
	return &Client{connection: connection, client: pb.NewRankerClient(connection)}, nil
}

func (c *Client) Rank(ctx context.Context, request *pb.RankRequest, options ...grpc.CallOption) (*pb.RankResponse, error) {
	return c.client.Rank(ctx, request, options...)
}

func (c *Client) Close() error {
	return c.connection.Close()
}
