package clients

import (
	"context"
	"errors"
	"fmt"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
)

// Option configures client behavior.
type Option func(*clientOptions)

type clientOptions struct {
	token         string
	tokenProvider func(ctx context.Context) (string, error)
	timeout       time.Duration
	maxRetries    int
	retryDelay    time.Duration
	chunkSize     int
	insecure      bool
	creds         credentials.TransportCredentials
	conn          *grpc.ClientConn
	dialOptions   []grpc.DialOption
	vaultStub     any
	gatewayStub   any
}

func defaultOptions() *clientOptions {
	return &clientOptions{
		timeout:    10 * time.Second,
		maxRetries: 3,
		retryDelay: 500 * time.Millisecond,
		chunkSize:  100,
		insecure:   false,
	}
}

// WithToken sets the Bearer authorization token.
func WithToken(token string) Option {
	return func(o *clientOptions) {
		o.token = token
	}
}

// WithTokenProvider sets a dynamic token provider callback for auth metadata.
func WithTokenProvider(provider func(ctx context.Context) (string, error)) Option {
	return func(o *clientOptions) {
		o.tokenProvider = provider
	}
}

// WithTimeout sets the per-call RPC timeout.
func WithTimeout(d time.Duration) Option {
	return func(o *clientOptions) {
		o.timeout = d
	}
}

// WithMaxRetries sets the maximum number of retry attempts for transient errors.
func WithMaxRetries(n int) Option {
	return func(o *clientOptions) {
		if n < 1 {
			n = 1
		}
		o.maxRetries = n
	}
}

// WithRetryDelay sets the initial backoff delay for retries.
func WithRetryDelay(d time.Duration) Option {
	return func(o *clientOptions) {
		o.retryDelay = d
	}
}

// WithChunkSize sets the maximum number of items per batch RPC.
func WithChunkSize(size int) Option {
	return func(o *clientOptions) {
		o.chunkSize = size
	}
}

// WithInsecure specifies insecure gRPC transport credentials.
func WithInsecure() Option {
	return func(o *clientOptions) {
		o.insecure = true
	}
}

// WithTransportCredentials sets custom transport credentials.
func WithTransportCredentials(creds credentials.TransportCredentials) Option {
	return func(o *clientOptions) {
		o.creds = creds
	}
}

// WithGRPCConn provides an existing grpc.ClientConn to reuse.
func WithGRPCConn(conn *grpc.ClientConn) Option {
	return func(o *clientOptions) {
		o.conn = conn
	}
}

// WithGRPCDialOptions adds extra grpc.DialOption values.
func WithGRPCDialOptions(opts ...grpc.DialOption) Option {
	return func(o *clientOptions) {
		o.dialOptions = append(o.dialOptions, opts...)
	}
}

func withBearerAuthMetadata(ctx context.Context, token string) context.Context {
	md, ok := metadata.FromOutgoingContext(ctx)
	if !ok || md == nil {
		md = metadata.MD{}
	} else {
		md = md.Copy()
	}
	md.Set("authorization", fmt.Sprintf("Bearer %s", token))
	return metadata.NewOutgoingContext(ctx, md)
}

func attachAuthMetadataWithToken(ctx context.Context, opts *clientOptions) (context.Context, string, error) {
	if opts == nil {
		return ctx, "", nil
	}
	if opts.token != "" {
		token := stripBearerPrefix(opts.token)
		if token == "" {
			return nil, "", errors.New("configured bearer token cannot be empty")
		}
		return withBearerAuthMetadata(ctx, token), token, nil
	}
	if opts.tokenProvider != nil {
		rawToken, err := opts.tokenProvider(ctx)
		if err != nil {
			scrubbed := redactCredentials(err.Error(), opts.token, rawToken)
			msg := fmt.Sprintf("failed to acquire token from token provider: %s", scrubbed)
			if sentinel := sanitizedContextSentinel(err); sentinel != nil {
				return nil, "", &sanitizedContextError{msg: msg, cause: sentinel}
			}
			return nil, "", errors.New(msg)
		}
		token := stripBearerPrefix(rawToken)
		if token == "" {
			return nil, "", errors.New("token provider returned empty token")
		}
		return withBearerAuthMetadata(ctx, token), token, nil
	}
	return ctx, "", nil
}
