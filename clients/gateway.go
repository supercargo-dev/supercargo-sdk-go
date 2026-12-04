package clients

import (
	"context"
	"errors"
	"fmt"
	"io"
	"regexp"
	"slices"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	gatewayv1 "github.com/supercargo-dev/supercargo-sdk-go/gen/go/gateway/v1"
)

const (
	// MaxBatchRecords is the maximum number of records allowed in a single BatchIngest RPC chunk.
	MaxBatchRecords = 1000
	// MaxBatchBytes is the maximum serialized protobuf payload size (9 MiB) per request or chunk.
	MaxBatchBytes = 9 * 1024 * 1024
	// MaxGRPCMessageSizeBytes is the gRPC client send/recv message ceiling (10 MiB).
	MaxGRPCMessageSizeBytes = 10 * 1024 * 1024
	// maxURNSegmentLen matches core/pkg/validation/urn.go per-segment limit.
	maxURNSegmentLen = 128
)

var (
	_ io.Closer = (*GatewayClient)(nil)

	gatewayURNPattern = regexp.MustCompile(`^urn:supercargo:[a-z0-9-]+:[a-z0-9_-]+:[a-z0-9.-]+(:[a-z0-9.-]+)*$`)
	gatewayCallOpts   = []grpc.CallOption{
		grpc.MaxCallSendMsgSize(MaxGRPCMessageSizeBytes),
		grpc.MaxCallRecvMsgSize(MaxGRPCMessageSizeBytes),
	}
)

// GatewayClient provides an idiomatic Go client for the Supercargo Gateway Service.
type GatewayClient struct {
	stub     gatewayv1.GatewayServiceClient
	conn     *grpc.ClientConn
	ownsConn bool
	opts     *clientOptions
}

// WithGatewayStub specifies a custom GatewayServiceClient stub, primarily for testing.
func WithGatewayStub(stub gatewayv1.GatewayServiceClient) Option {
	return func(o *clientOptions) {
		o.gatewayStub = stub
	}
}

// NewGatewayClient creates a new GatewayClient for the given target address.
func NewGatewayClient(target string, opts ...Option) (*GatewayClient, error) {
	options := defaultOptions()
	for _, opt := range opts {
		if opt != nil {
			opt(options)
		}
	}

	if options.chunkSize < 1 || options.chunkSize > MaxBatchRecords {
		return nil, fmt.Errorf(
			"invalid gateway chunk size %d: must be between 1 and %d (remediation: pass WithChunkSize(n) with 1 <= n <= %d or omit to use default 100)",
			options.chunkSize,
			MaxBatchRecords,
			MaxBatchRecords,
		)
	}

	if stub, ok := options.gatewayStub.(gatewayv1.GatewayServiceClient); ok && stub != nil {
		return &GatewayClient{
			stub:     stub,
			ownsConn: false,
			opts:     options,
		}, nil
	}

	if options.conn != nil {
		return &GatewayClient{
			stub:     gatewayv1.NewGatewayServiceClient(options.conn),
			conn:     options.conn,
			ownsConn: false,
			opts:     options,
		}, nil
	}

	if strings.TrimSpace(target) == "" {
		return nil, errors.New("gateway target address cannot be empty (remediation: pass a host:port target, WithGRPCConn, or WithGatewayStub)")
	}

	dialOpts := make([]grpc.DialOption, 0, len(options.dialOptions)+2)
	dialOpts = append(dialOpts, grpc.WithDefaultCallOptions(gatewayCallOpts...))
	dialOpts = append(dialOpts, slices.Clone(options.dialOptions)...)
	switch {
	case options.insecure:
		dialOpts = append(dialOpts, grpc.WithTransportCredentials(insecure.NewCredentials()))
	case options.creds != nil:
		dialOpts = append(dialOpts, grpc.WithTransportCredentials(options.creds))
	default:
		dialOpts = append(dialOpts, grpc.WithTransportCredentials(credentials.NewClientTLSFromCert(nil, "")))
	}

	conn, err := grpc.NewClient(target, dialOpts...)
	if err != nil {
		return nil, fmt.Errorf("failed to dial gateway service at %s: %w", target, sanitizeError(err, options.token))
	}

	return &GatewayClient{
		stub:     gatewayv1.NewGatewayServiceClient(conn),
		conn:     conn,
		ownsConn: true,
		opts:     options,
	}, nil
}

// Close closes the underlying gRPC connection if owned by this client.
func (c *GatewayClient) Close() error {
	if c != nil && c.ownsConn && c.conn != nil {
		return c.conn.Close()
	}
	return nil
}

// Ingest dispatches a single data record to GatewayService/Ingest with preflight validation,
// fail-closed auth injection, credential/payload scrubbing, and bounded transient retries.
func (c *GatewayClient) Ingest(ctx context.Context, req *gatewayv1.IngestRequest) (*gatewayv1.IngestResponse, error) {
	if c == nil || c.stub == nil {
		return nil, errors.New("gateway Ingest failed: client is not initialized (remediation: construct client with NewGatewayClient)")
	}
	if req == nil {
		return nil, errors.New("gateway Ingest validation failed: request cannot be nil (remediation: provide a non-nil *gatewayv1.IngestRequest)")
	}
	if err := validateGatewayURN(req.Urn, c.opts.token); err != nil {
		return nil, err
	}
	if req.Data == nil {
		return nil, errors.New("gateway validation failed: record at index 0 is missing required data payload (remediation: provide a non-nil *structpb.Struct payload)")
	}
	if size := proto.Size(req); size > MaxBatchBytes {
		return nil, fmt.Errorf(
			"gateway Ingest validation failed: serialized payload size %d bytes exceeds %d bytes (9 MiB) (remediation: reduce WithChunkSize or split records below 9 MiB)",
			size,
			MaxBatchBytes,
		)
	}

	authCtx, resolvedToken, err := attachAuthMetadataWithToken(ctx, c.opts)
	if err != nil {
		return nil, fmt.Errorf("gateway Ingest auth failed: %w", sanitizeError(err, c.opts.token, resolvedToken))
	}

	safeURN := redactCredentials(req.Urn, c.opts.token, resolvedToken)
	resp, err := retryGatewayRPC(ctx, c.opts, func() (*gatewayv1.IngestResponse, error) {
		callCtx := authCtx
		var cancel context.CancelFunc
		if c.opts.timeout > 0 {
			callCtx, cancel = context.WithTimeout(authCtx, c.opts.timeout)
			defer cancel()
		}
		return c.stub.Ingest(callCtx, req, gatewayCallOpts...)
	})
	if err != nil {
		return nil, fmt.Errorf("gateway Ingest failed for URN %q with payload [REDACTED_PAYLOAD]: %w", safeURN, sanitizeError(err, c.opts.token, resolvedToken))
	}
	if resp == nil {
		return nil, fmt.Errorf("gateway Ingest failed for URN %q with payload [REDACTED_PAYLOAD]: received nil response (remediation: verify Gateway service health and response integrity)", safeURN)
	}
	return resp, nil
}

func retryGatewayRPC[T any](ctx context.Context, opts *clientOptions, fn func() (T, error)) (T, error) {
	var zero T
	var lastErr error
	maxRetries := opts.maxRetries
	if maxRetries < 1 {
		maxRetries = 1
	}

	for attempt := 1; attempt <= maxRetries; attempt++ {
		resp, err := fn()
		if err == nil {
			return resp, nil
		}

		st, ok := status.FromError(err)
		if !ok || !isRetryableStatusCode(st.Code()) {
			return zero, err
		}

		lastErr = err
		if attempt < maxRetries {
			delay := computeBackoff(opts.retryDelay, attempt)
			timer := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return zero, ctx.Err()
			case <-timer.C:
			}
		}
	}
	return zero, lastErr
}

func validateGatewayURN(urn string, secrets ...string) error {
	safeURN := redactCredentials(urn, secrets...)
	if strings.TrimSpace(urn) == "" {
		return fmt.Errorf("gateway validation failed: invalid contract URN %q (remediation: use canonical 'urn:supercargo:<scope>:<type>:<path>(:<version>)?' format)", safeURN)
	}
	if strings.HasPrefix(strings.ToLower(urn), "urn:sc:") { // urn:sc:allow-legacy-test
		return fmt.Errorf("gateway validation failed: invalid contract URN %q: legacy 'urn:sc:' is rejected (remediation: use canonical 'urn:supercargo:<scope>:<type>:<path>(:<version>)?' format)", safeURN) // urn:sc:allow-legacy-test
	}
	if !gatewayURNPattern.MatchString(urn) {
		return fmt.Errorf("gateway validation failed: invalid contract URN %q (remediation: use canonical 'urn:supercargo:<scope>:<type>:<path>(:<version>)?' format)", safeURN)
	}
	parts := strings.Split(urn, ":")
	if len(parts) < 5 {
		return fmt.Errorf("gateway validation failed: invalid contract URN %q: expected at least 5 segments (remediation: use canonical 'urn:supercargo:<scope>:<type>:<path>(:<version>)?' format)", safeURN)
	}
	for _, part := range parts {
		if len(part) > maxURNSegmentLen {
			return fmt.Errorf("gateway validation failed: invalid contract URN %q: segment exceeds %d bytes (remediation: use canonical 'urn:supercargo:<scope>:<type>:<path>(:<version>)?' format)", safeURN, maxURNSegmentLen)
		}
	}
	return nil
}
