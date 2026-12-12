package controlplane

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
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
	URL         string
	Timeout     time.Duration
	MaxAttempts int
	RetryDelay  time.Duration
}

type Client struct {
	conn   *grpc.ClientConn
	cfg    Config
	client *http.Client
}

func New(cfg Config) (*Client, error) {
	c := &Client{cfg: cfg, client: &http.Client{Timeout: cfg.Timeout}}
	if cfg.GRPCAddress != "" {
		conn, err := grpc.NewClient(cfg.GRPCAddress, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
		if err != nil {
			return nil, err
		}
		c.conn = conn
	}
	return c, nil
}

func (c *Client) Close() error {
	if c.conn != nil {
		return c.conn.Close()
	}
	return nil
}

func (c *Client) Notify(ctx context.Context, callback *models.Callback) error {
	if c.conn != nil {
		req := &pb.NotifyPreparedRequest{SnapshotId: callback.SnapshotID, PreparedUri: callback.PreparedURI,
			ReportDttm: callback.ReportDate, SourceVersionId: callback.SourceVersionID, SourceEtag: callback.SourceETag, EmptySnapshot: callback.Empty}
		rpc := pb.NewSnapshotServiceClient(c.conn)
		return c.retry(ctx, func(ctx context.Context) error {
			_, err := rpc.NotifyPrepared(ctx, req)
			return err
		})
	}
	body, err := json.Marshal(callback)
	if err != nil {
		return fmt.Errorf("encode callback: %w", err)
	}
	return c.retry(ctx, func(ctx context.Context) error { return c.send(ctx, body) })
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

func (c *Client) send(ctx context.Context, body []byte) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.cfg.URL, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("create callback request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	response, err := c.client.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = response.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, 4096))
	if response.StatusCode >= 200 && response.StatusCode < 300 {
		return nil
	}
	return &statusError{status: response.StatusCode}
}

type statusError struct {
	status int
}

func (e *statusError) Error() string {
	return fmt.Sprintf("control plane returned HTTP %d", e.status)
}

func retryable(err error) bool {
	if st, ok := status.FromError(err); ok {
		switch st.Code() {
		case codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted, codes.Internal:
			return true
		default:
			return false
		}
	}
	var httpErr *statusError
	if errors.As(err, &httpErr) {
		return httpErr.status >= 500
	}
	return true
}
