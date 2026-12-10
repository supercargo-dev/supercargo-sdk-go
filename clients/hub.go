package clients

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	hubv1 "github.com/supercargo-dev/supercargo-sdk-go/gen/go/hub/v1"
)

var _ io.Closer = (*HubClient)(nil)

// HubClient provides an idiomatic Go client for the Supercargo Hub Service.
type HubClient struct {
	stub     hubv1.HubServiceClient
	conn     *grpc.ClientConn
	ownsConn bool
	opts     *clientOptions
}

// NewHubClient creates a new HubClient for the given target address.
func NewHubClient(target string, opts ...Option) (*HubClient, error) {
	options := defaultOptions()
	for _, opt := range opts {
		if opt != nil {
			opt(options)
		}
	}

	var conn *grpc.ClientConn
	var ownsConn bool

	if options.conn != nil {
		conn = options.conn
		ownsConn = false
	} else {
		dialOpts := options.dialOptions
		if options.insecure {
			dialOpts = append(dialOpts, grpc.WithTransportCredentials(insecure.NewCredentials()))
		} else if options.creds != nil {
			dialOpts = append(dialOpts, grpc.WithTransportCredentials(options.creds))
		} else {
			dialOpts = append(dialOpts, grpc.WithTransportCredentials(credentials.NewClientTLSFromCert(nil, "")))
		}

		c, err := grpc.NewClient(target, dialOpts...)
		if err != nil {
			safeTarget := redactCredentials(target, options.token)
			return nil, fmt.Errorf("failed to dial hub service at %s: %w", safeTarget, sanitizeError(err, options.token))
		}
		conn = c
		ownsConn = true
	}

	return &HubClient{
		stub:     hubv1.NewHubServiceClient(conn),
		conn:     conn,
		ownsConn: ownsConn,
		opts:     options,
	}, nil
}

// GetContract retrieves a DataContract by URN and optional version with automatic retry logic.
func (c *HubClient) GetContract(ctx context.Context, urn string, version string) (*hubv1.DataContract, error) {
	if c == nil || c.opts == nil || c.stub == nil {
		return nil, errors.New("hub client is not initialized")
	}
	if strings.TrimSpace(urn) == "" {
		return nil, fmt.Errorf("contract urn cannot be empty")
	}

	req := &hubv1.GetContractRequest{
		ContractUrn: urn,
		Version:     version,
	}

	resp, err := callHubWithRetry(
		ctx,
		c.opts,
		urn,
		"contract",
		"fetch contract",
		"fetching contract",
		func(callCtx context.Context) (*hubv1.GetContractResponse, error) {
			return c.stub.GetContract(callCtx, req)
		},
		func(r *hubv1.GetContractResponse) bool {
			return r == nil || r.Contract == nil
		},
	)
	if err != nil {
		return nil, err
	}
	return resp.Contract, nil
}

// ReportAnomaly reports a health degradation or recovery for a product or contract with automatic retry logic.
func (c *HubClient) ReportAnomaly(ctx context.Context, req *hubv1.ReportAnomalyRequest) (*hubv1.ReportAnomalyResponse, error) {
	if c == nil || c.opts == nil || c.stub == nil {
		return nil, errors.New("hub client is not initialized")
	}
	if req == nil {
		return nil, fmt.Errorf("report anomaly request cannot be nil")
	}
	if strings.TrimSpace(req.Urn) == "" {
		return nil, fmt.Errorf("urn cannot be empty")
	}

	return callHubWithRetry(
		ctx,
		c.opts,
		req.Urn,
		"anomaly report on",
		"report anomaly on",
		"reporting anomaly on",
		func(callCtx context.Context) (*hubv1.ReportAnomalyResponse, error) {
			return c.stub.ReportAnomaly(callCtx, req)
		},
		func(r *hubv1.ReportAnomalyResponse) bool {
			return r == nil
		},
	)
}

// GetBlastRadius analyzes downstream blast radius for a given URN and max depth with automatic retry logic.
func (c *HubClient) GetBlastRadius(ctx context.Context, urn string, maxDepth int32) (*hubv1.GetBlastRadiusResponse, error) {
	if c == nil || c.opts == nil || c.stub == nil {
		return nil, errors.New("hub client is not initialized")
	}
	if strings.TrimSpace(urn) == "" {
		return nil, fmt.Errorf("urn cannot be empty")
	}
	if maxDepth < 0 {
		return nil, fmt.Errorf("maxDepth cannot be negative")
	}
	return c.GetBlastRadiusRequest(ctx, &hubv1.GetBlastRadiusRequest{
		Urn:      urn,
		MaxDepth: maxDepth,
	})
}

// GetBlastRadiusRequest analyzes downstream blast radius using a proto request with automatic retry logic.
func (c *HubClient) GetBlastRadiusRequest(ctx context.Context, req *hubv1.GetBlastRadiusRequest) (*hubv1.GetBlastRadiusResponse, error) {
	if c == nil || c.opts == nil || c.stub == nil {
		return nil, errors.New("hub client is not initialized")
	}
	if req == nil {
		return nil, fmt.Errorf("get blast radius request cannot be nil")
	}
	if strings.TrimSpace(req.Urn) == "" {
		return nil, fmt.Errorf("urn cannot be empty")
	}
	if req.MaxDepth < 0 {
		return nil, fmt.Errorf("maxDepth cannot be negative")
	}

	return callHubWithRetry(
		ctx,
		c.opts,
		req.Urn,
		"blast radius on",
		"get blast radius for",
		"getting blast radius for",
		func(callCtx context.Context) (*hubv1.GetBlastRadiusResponse, error) {
			return c.stub.GetBlastRadius(callCtx, req)
		},
		func(r *hubv1.GetBlastRadiusResponse) bool {
			return r == nil
		},
	)
}

func callHubWithRetry[T any](
	ctx context.Context,
	opts *clientOptions,
	urn string,
	nilLabel string,
	failLabel string,
	exhaustedLabel string,
	invoke func(callCtx context.Context) (T, error),
	isNilResp func(T) bool,
) (T, error) {
	var zero T
	secrets := newSecretTracker(opts.token)
	maxRetries := opts.maxRetries
	if maxRetries < 1 {
		maxRetries = 1
	}

	var lastErr error
	for attempt := 1; attempt <= maxRetries; attempt++ {
		authCtx, resolvedToken, err := attachAuthMetadataWithToken(ctx, opts)
		secrets.add(resolvedToken)
		if err != nil {
			return zero, sanitizeError(err, secrets.values()...)
		}

		callCtx := authCtx
		var cancel context.CancelFunc
		if opts.timeout > 0 {
			callCtx, cancel = context.WithTimeout(authCtx, opts.timeout)
		}

		resp, err := invoke(callCtx)
		if cancel != nil {
			cancel()
		}

		if err == nil {
			if isNilResp(resp) {
				safeURN := redactCredentials(urn, secrets.values()...)
				return zero, fmt.Errorf("received nil response from hub service for %s %q", nilLabel, safeURN)
			}
			return resp, nil
		}

		st, ok := status.FromError(err)
		if ok && isRetryableStatusCode(st.Code()) {
			lastErr = err
			if attempt < maxRetries {
				if ctxErr := ctx.Err(); ctxErr != nil {
					return zero, sanitizeError(ctxErr, secrets.values()...)
				}
				delay := computeBackoff(opts.retryDelay, attempt)
				timer := time.NewTimer(delay)
				select {
				case <-ctx.Done():
					timer.Stop()
					return zero, sanitizeError(ctx.Err(), secrets.values()...)
				case <-timer.C:
				}
				continue
			}
			break
		}

		safeURN := redactCredentials(urn, secrets.values()...)
		return zero, fmt.Errorf("failed to %s %q: %w", failLabel, safeURN, sanitizeError(err, secrets.values()...))
	}

	safeURN := redactCredentials(urn, secrets.values()...)
	return zero, fmt.Errorf("exhausted retries %s %q: %w", exhaustedLabel, safeURN, sanitizeError(lastErr, secrets.values()...))
}

// Ping sends a ping message to verify Hub service health.
func (c *HubClient) Ping(ctx context.Context, message string) (*hubv1.PingResponse, error) {
	if c == nil || c.opts == nil || c.stub == nil {
		return nil, errors.New("hub client is not initialized")
	}
	secrets := newSecretTracker(c.opts.token)
	authCtx, resolvedToken, err := attachAuthMetadataWithToken(ctx, c.opts)
	secrets.add(resolvedToken)
	if err != nil {
		return nil, sanitizeError(err, secrets.values()...)
	}

	req := &hubv1.PingRequest{
		Message: message,
	}

	if c.opts.timeout > 0 {
		var cancel context.CancelFunc
		authCtx, cancel = context.WithTimeout(authCtx, c.opts.timeout)
		defer cancel()
	}

	resp, err := c.stub.Ping(authCtx, req)
	if err != nil {
		return nil, sanitizeError(err, secrets.values()...)
	}
	if resp == nil {
		return nil, fmt.Errorf("received nil ping response from hub service")
	}
	return resp, nil
}

// Close closes the underlying gRPC connection if owned by this client.
func (c *HubClient) Close() error {
	if c != nil && c.ownsConn && c.conn != nil {
		return c.conn.Close()
	}
	return nil
}
