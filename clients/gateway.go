package clients

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"regexp"
	"slices"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"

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
		safeTarget := redactCredentials(target, options.token)
		return nil, fmt.Errorf("failed to dial gateway service at %s: %w", safeTarget, sanitizeError(err, options.token))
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
	if c == nil || c.opts == nil || c.stub == nil {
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

	secrets := newSecretTracker(c.opts.token)
	resp, err := retryGatewayRPC(ctx, c.opts, func() (*gatewayv1.IngestResponse, error) {
		authCtx, resolvedToken, authErr := attachAuthMetadataWithToken(ctx, c.opts)
		secrets.add(resolvedToken)
		if authErr != nil {
			return nil, &authFailureError{
				prefix: "gateway Ingest auth failed",
				err:    sanitizeError(authErr, secrets.values()...),
			}
		}

		callCtx := authCtx
		var cancel context.CancelFunc
		if c.opts.timeout > 0 {
			callCtx, cancel = context.WithTimeout(authCtx, c.opts.timeout)
			defer cancel()
		}
		return c.stub.Ingest(callCtx, req, gatewayCallOpts...)
	})
	if err != nil {
		var authErr *authFailureError
		if errors.As(err, &authErr) {
			return nil, sanitizeError(err, secrets.values()...)
		}
		safeURN := redactCredentials(req.Urn, secrets.values()...)
		return nil, fmt.Errorf("gateway Ingest failed for URN %q with payload [REDACTED_PAYLOAD]: %w", safeURN, sanitizeError(err, secrets.values()...))
	}
	if resp == nil {
		safeURN := redactCredentials(req.Urn, secrets.values()...)
		return nil, fmt.Errorf("gateway Ingest failed for URN %q with payload [REDACTED_PAYLOAD]: received nil response (remediation: verify Gateway service health and response integrity)", safeURN)
	}
	return resp, nil
}

// BatchRecord represents a single record in a GatewayClient.BatchIngest call.
type BatchRecord struct {
	Data       *structpb.Struct
	Attributes map[string]string
}

// NewBatchRecord constructs a BatchRecord from a Go map payload and optional attribute maps
// merged left-to-right into a cloned map. It fails closed when data is nil or cannot be
// converted to *structpb.Struct without echoing cleartext payload values.
func NewBatchRecord(data map[string]any, attrs ...map[string]string) (*BatchRecord, error) {
	if data == nil {
		return nil, errors.New("gateway validation failed: record data map cannot be nil (remediation: provide a non-nil map[string]any payload)")
	}
	s, err := structpb.NewStruct(data)
	if err != nil {
		return nil, errors.New("gateway validation failed: invalid record payload [REDACTED_PAYLOAD] (remediation: provide valid UTF-8 JSON-compatible map values)")
	}

	var merged map[string]string
	totalAttrLen := 0
	for _, m := range attrs {
		totalAttrLen += len(m)
	}
	if totalAttrLen > 0 {
		merged = make(map[string]string, totalAttrLen)
		for _, m := range attrs {
			maps.Copy(merged, m)
		}
	}

	return &BatchRecord{
		Data:       s,
		Attributes: merged,
	}, nil
}

type batchOptions struct {
	attributes map[string]string
}

// BatchOption configures optional parameters for BatchIngest.
type BatchOption func(*batchOptions)

// WithBatchAttributes sets batch-level metadata attributes applied to all chunks.
// Per-record BatchRecord.Attributes override matching batch-level keys.
func WithBatchAttributes(attrs map[string]string) BatchOption {
	return func(o *batchOptions) {
		if len(attrs) == 0 {
			return
		}
		if o.attributes == nil {
			o.attributes = maps.Clone(attrs)
			return
		}
		maps.Copy(o.attributes, attrs)
	}
}

// BatchIngestResult contains aggregated outcomes across all sub-batch chunks.
type BatchIngestResult struct {
	Success          bool
	AcceptedCount    int32
	QuarantinedCount int32
	RejectedCount    int32
	Results          []*gatewayv1.BatchRecordResult
	TraceID          string
	TraceIDs         []string
}

// BatchIngest validates all records and chunk byte budgets up front, partitions records
// into sub-batches <= chunkSize, dispatches them sequentially with retries, and aggregates
// counts and 0-based rebased BatchRecordResult entries.
func (c *GatewayClient) BatchIngest(ctx context.Context, urn string, records []*BatchRecord, opts ...BatchOption) (*BatchIngestResult, error) {
	if c == nil || c.opts == nil || c.stub == nil {
		return nil, errors.New("gateway BatchIngest failed: client is not initialized (remediation: construct client with NewGatewayClient)")
	}
	if err := validateGatewayURN(urn, c.opts.token); err != nil {
		return nil, err
	}
	if len(records) == 0 {
		return nil, errors.New("gateway BatchIngest validation failed: records slice must contain at least 1 record (remediation: supply 1 or more *BatchRecord entries)")
	}

	batchOpts := &batchOptions{}
	for _, opt := range opts {
		if opt != nil {
			opt(batchOpts)
		}
	}

	for i, rec := range records {
		if rec == nil || rec.Data == nil {
			return nil, fmt.Errorf("gateway validation failed: record at index %d is missing required data payload (remediation: provide a non-nil *structpb.Struct payload)", i)
		}
	}

	chunkSize := c.opts.chunkSize
	numChunks := (len(records) + chunkSize - 1) / chunkSize
	type batchChunk struct {
		offset int
		req    *gatewayv1.BatchIngestRequest
	}
	chunks := make([]batchChunk, 0, numChunks)

	for offset := 0; offset < len(records); offset += chunkSize {
		end := offset + chunkSize
		if end > len(records) {
			end = len(records)
		}
		slice := records[offset:end]
		protoRecords := make([]*gatewayv1.BatchIngestRecord, len(slice))
		for i, rec := range slice {
			protoRecords[i] = &gatewayv1.BatchIngestRecord{
				Data:       rec.Data,
				Attributes: maps.Clone(rec.Attributes),
			}
		}
		chunkReq := &gatewayv1.BatchIngestRequest{
			Urn:        urn,
			Records:    protoRecords,
			Attributes: maps.Clone(batchOpts.attributes),
		}
		if size := proto.Size(chunkReq); size > MaxBatchBytes {
			return nil, fmt.Errorf(
				"gateway BatchIngest validation failed: serialized payload size %d bytes exceeds %d bytes (9 MiB) (remediation: reduce WithChunkSize or split records below 9 MiB)",
				size,
				MaxBatchBytes,
			)
		}
		chunks = append(chunks, batchChunk{offset: offset, req: chunkReq})
	}

	secrets := newSecretTracker(c.opts.token)
	agg := &BatchIngestResult{
		Results:  make([]*gatewayv1.BatchRecordResult, 0, len(records)),
		TraceIDs: make([]string, 0, len(chunks)),
	}

	for _, chunk := range chunks {
		resp, err := retryGatewayRPC(ctx, c.opts, func() (*gatewayv1.BatchIngestResponse, error) {
			authCtx, resolvedToken, authErr := attachAuthMetadataWithToken(ctx, c.opts)
			secrets.add(resolvedToken)
			if authErr != nil {
				return nil, &authFailureError{
					prefix: "gateway BatchIngest auth failed",
					err:    sanitizeError(authErr, secrets.values()...),
				}
			}

			callCtx := authCtx
			var cancel context.CancelFunc
			if c.opts.timeout > 0 {
				callCtx, cancel = context.WithTimeout(authCtx, c.opts.timeout)
				defer cancel()
			}
			return c.stub.BatchIngest(callCtx, chunk.req, gatewayCallOpts...)
		})
		if err != nil {
			var authErr *authFailureError
			if errors.As(err, &authErr) {
				return nil, sanitizeError(err, secrets.values()...)
			}
			safeURN := redactCredentials(urn, secrets.values()...)
			return nil, fmt.Errorf("gateway BatchIngest failed for URN %q with payload [REDACTED_PAYLOAD]: %w", safeURN, sanitizeError(err, secrets.values()...))
		}

		safeURN := redactCredentials(urn, secrets.values()...)
		if err := appendValidatedChunkResult(agg, resp, chunk.offset, len(chunk.req.Records), safeURN); err != nil {
			return nil, err
		}
	}

	agg.Success = agg.RejectedCount == 0
	return agg, nil
}

func appendValidatedChunkResult(agg *BatchIngestResult, resp *gatewayv1.BatchIngestResponse, offset int, chunkLen int, safeURN string) error {
	if resp == nil {
		return fmt.Errorf("gateway BatchIngest failed for URN %q with payload [REDACTED_PAYLOAD]: received nil response (remediation: verify Gateway service health and response integrity)", safeURN)
	}
	if len(resp.Results) != chunkLen {
		return fmt.Errorf(
			"gateway BatchIngest failed for URN %q with payload [REDACTED_PAYLOAD]: result cardinality mismatch: expected %d, got %d (remediation: verify Gateway service health and response integrity)",
			safeURN,
			chunkLen,
			len(resp.Results),
		)
	}

	seen := make([]bool, chunkLen)
	var talliedAccepted, talliedQuarantined, talliedRejected int32

	for _, res := range resp.Results {
		if res == nil {
			return fmt.Errorf("gateway BatchIngest failed for URN %q with payload [REDACTED_PAYLOAD]: nil BatchRecordResult in response (remediation: verify Gateway service health and response integrity)", safeURN)
		}
		if res.Index < 0 || int(res.Index) >= chunkLen {
			return fmt.Errorf(
				"gateway BatchIngest failed for URN %q with payload [REDACTED_PAYLOAD]: out-of-bounds record index %d for chunk size %d (remediation: verify Gateway service health and response integrity)",
				safeURN,
				res.Index,
				chunkLen,
			)
		}
		if seen[res.Index] {
			return fmt.Errorf(
				"gateway BatchIngest failed for URN %q with payload [REDACTED_PAYLOAD]: duplicate record index %d in chunk response (remediation: verify Gateway service health and response integrity)",
				safeURN,
				res.Index,
			)
		}
		seen[res.Index] = true

		cloned, ok := proto.Clone(res).(*gatewayv1.BatchRecordResult)
		if !ok || cloned == nil {
			return fmt.Errorf("gateway BatchIngest failed for URN %q with payload [REDACTED_PAYLOAD]: failed to clone BatchRecordResult (remediation: verify Gateway service health and response integrity)", safeURN)
		}
		cloned.Index += int32(offset)
		agg.Results = append(agg.Results, cloned)

		switch cloned.Status {
		case gatewayv1.BatchRecordStatus_BATCH_RECORD_STATUS_ACCEPTED:
			talliedAccepted++
		case gatewayv1.BatchRecordStatus_BATCH_RECORD_STATUS_QUARANTINED:
			talliedQuarantined++
		case gatewayv1.BatchRecordStatus_BATCH_RECORD_STATUS_REJECTED:
			talliedRejected++
		default:
			return fmt.Errorf(
				"gateway BatchIngest failed for URN %q with payload [REDACTED_PAYLOAD]: unspecified status for record index %d (remediation: verify Gateway service health and response integrity)",
				safeURN,
				cloned.Index,
			)
		}
	}

	if resp.AcceptedCount != 0 || resp.QuarantinedCount != 0 || resp.RejectedCount != 0 {
		if resp.AcceptedCount != talliedAccepted || resp.QuarantinedCount != talliedQuarantined || resp.RejectedCount != talliedRejected {
			return fmt.Errorf(
				"gateway BatchIngest failed for URN %q with payload [REDACTED_PAYLOAD]: count mismatch between summary (%d/%d/%d) and per-record results (%d/%d/%d) (remediation: verify Gateway service health and response integrity)",
				safeURN,
				resp.AcceptedCount, resp.QuarantinedCount, resp.RejectedCount,
				talliedAccepted, talliedQuarantined, talliedRejected,
			)
		}
		agg.AcceptedCount += resp.AcceptedCount
		agg.QuarantinedCount += resp.QuarantinedCount
		agg.RejectedCount += resp.RejectedCount
	} else {
		agg.AcceptedCount += talliedAccepted
		agg.QuarantinedCount += talliedQuarantined
		agg.RejectedCount += talliedRejected
	}

	if tr := strings.TrimSpace(resp.TraceId); tr != "" {
		agg.TraceIDs = append(agg.TraceIDs, tr)
		if agg.TraceID == "" {
			agg.TraceID = tr
		}
	}
	return nil
}

type authFailureError struct {
	prefix string
	err    error
}

func (e *authFailureError) Error() string {
	return fmt.Sprintf("%s: %s", e.prefix, e.err.Error())
}

func (e *authFailureError) Unwrap() error {
	return e.err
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

		var authErr *authFailureError
		if errors.As(err, &authErr) {
			return zero, err
		}

		st, ok := status.FromError(err)
		if !ok || !isRetryableStatusCode(st.Code()) {
			return zero, err
		}

		lastErr = err
		if attempt < maxRetries {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return zero, ctxErr
			}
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
