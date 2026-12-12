package controlplane

import (
	"context"
	"fmt"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/TzimmesTeam/data-prep/internal/domain/models"
	pb "github.com/TzimmesTeam/data-prep/internal/snapshotv1"
)

type Config struct {
	GRPCAddress string
	Timeout     time.Duration
	MaxAttempts int
	RetryDelay  time.Duration
}

type Client struct {
	conn *grpc.ClientConn
	cfg  Config
}

func New(cfg Config) (*Client, error) {
	if strings.TrimSpace(cfg.GRPCAddress) == "" {
		return nil, fmt.Errorf("missing control plane gRPC address")
	}
	conn, err := grpc.NewClient(cfg.GRPCAddress, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	if err != nil {
		return nil, err
	}
	return &Client{cfg: cfg, conn: conn}, nil
}

func (c *Client) Close() error { return c.conn.Close() }

func (c *Client) Notify(ctx context.Context, callback *models.Callback) error {
	req := &pb.NotifyPreparedRequest{SnapshotId: callback.SnapshotID, PreparedUri: callback.PreparedURI,
		ReportDttm: callback.ReportDate, SourceVersionId: callback.SourceVersionID, SourceEtag: callback.SourceETag, EmptySnapshot: callback.Empty}
	rpc := pb.NewSnapshotServiceClient(c.conn)
	return c.retry(ctx, func(ctx context.Context) error {
		_, err := rpc.NotifyPrepared(ctx, req)
		return err
	})
}

func (c *Client) retry(ctx context.Context, send func(context.Context) error) error {
	var lastErr error
	for attempt := 1; attempt <= c.cfg.MaxAttempts; attempt++ {
		attemptCtx, cancel := context.WithTimeout(ctx, c.cfg.Timeout)
		lastErr = send(attemptCtx)
		cancel()
		if lastErr == nil {
			return nil
		}
		if attempt == c.cfg.MaxAttempts || !retryable(lastErr) {
			break
		}
		timer := time.NewTimer(time.Duration(attempt) * c.cfg.RetryDelay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
	return lastErr
}

func retryable(err error) bool {
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted, codes.Internal:
		return true
	default:
		return false
	}
}
