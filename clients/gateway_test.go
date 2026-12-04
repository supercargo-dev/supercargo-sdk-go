package clients_test

import (
	"context"
	"errors"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/structpb"

	"github.com/supercargo-dev/supercargo-sdk-go/clients"
	gatewayv1 "github.com/supercargo-dev/supercargo-sdk-go/gen/go/gateway/v1"
)

type mockGatewayServer struct {
	gatewayv1.UnimplementedGatewayServiceServer
	mu               sync.Mutex
	ingestCalls      atomic.Int32
	batchIngestCalls atomic.Int32
	lastIngestReq    *gatewayv1.IngestRequest
	customIngest     func(ctx context.Context, req *gatewayv1.IngestRequest) (*gatewayv1.IngestResponse, error)
	customBatch      func(ctx context.Context, req *gatewayv1.BatchIngestRequest) (*gatewayv1.BatchIngestResponse, error)
}

func (m *mockGatewayServer) Ingest(ctx context.Context, req *gatewayv1.IngestRequest) (*gatewayv1.IngestResponse, error) {
	m.ingestCalls.Add(1)
	m.mu.Lock()
	m.lastIngestReq = req
	m.mu.Unlock()
	if m.customIngest != nil {
		return m.customIngest(ctx, req)
	}
	return &gatewayv1.IngestResponse{
		Success:   true,
		MessageId: "msg-tracer-1",
		TraceId:   "trace-tracer-1",
	}, nil
}

func (m *mockGatewayServer) BatchIngest(ctx context.Context, req *gatewayv1.BatchIngestRequest) (*gatewayv1.BatchIngestResponse, error) {
	m.batchIngestCalls.Add(1)
	if m.customBatch != nil {
		return m.customBatch(ctx, req)
	}
	results := make([]*gatewayv1.BatchRecordResult, len(req.Records))
	for i := range req.Records {
		results[i] = &gatewayv1.BatchRecordResult{
			Index:  int32(i),
			Status: gatewayv1.BatchRecordStatus_BATCH_RECORD_STATUS_ACCEPTED,
		}
	}
	return &gatewayv1.BatchIngestResponse{
		Success:       true,
		AcceptedCount: int32(len(req.Records)),
		Results:       results,
		TraceId:       "trace-batch-default",
	}, nil
}

func startSubcutaneousGatewayServer(t *testing.T, srv *mockGatewayServer, expectedToken string) (*grpc.ClientConn, func(context.Context, string) (net.Conn, error), *atomic.Int32) {
	t.Helper()
	const bufSize = 1024 * 1024
	lis := bufconn.Listen(bufSize)
	var interceptorCalls atomic.Int32

	authInterceptor := func(
		ctx context.Context,
		req any,
		info *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (any, error) {
		interceptorCalls.Add(1)
		md, ok := metadata.FromIncomingContext(ctx)
		if !ok {
			return nil, status.Error(codes.Unauthenticated, "missing authorization metadata")
		}
		vals := md.Get("authorization")
		if len(vals) == 0 {
			return nil, status.Error(codes.Unauthenticated, "missing authorization header")
		}
		if vals[0] != "Bearer "+expectedToken {
			return nil, status.Errorf(codes.Unauthenticated, "invalid authorization header: %s", vals[0])
		}
		return handler(ctx, req)
	}

	s := grpc.NewServer(
		grpc.UnaryInterceptor(authInterceptor),
		grpc.MaxRecvMsgSize(clients.MaxGRPCMessageSizeBytes),
		grpc.MaxSendMsgSize(clients.MaxGRPCMessageSizeBytes),
	)
	gatewayv1.RegisterGatewayServiceServer(s, srv)

	go func() {
		_ = s.Serve(lis)
	}()

	dialer := func(ctx context.Context, _ string) (net.Conn, error) {
		return lis.DialContext(ctx)
	}

	conn, err := grpc.NewClient(
		"passthrough://bufnet",
		grpc.WithContextDialer(dialer),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	require.NoError(t, err)

	t.Cleanup(func() {
		_ = conn.Close()
		s.Stop()
		_ = lis.Close()
	})

	return conn, dialer, &interceptorCalls
}

func TestGatewayClient_New_ChunkSizeValidationAndOwnership(t *testing.T) {
	t.Parallel()

	t.Run("rejects invalid chunk sizes fail-closed", func(t *testing.T) {
		t.Parallel()
		for _, badSize := range []int{0, -1, -5, 1001} {
			c, err := clients.NewGatewayClient("localhost:9090", clients.WithInsecure(), clients.WithChunkSize(badSize))
			require.Error(t, err)
			assert.Nil(t, c)
			assert.Contains(t, err.Error(), "invalid gateway chunk size")
			assert.Contains(t, err.Error(), "remediation:")
		}
	})

	t.Run("rejects empty target when neither WithGRPCConn nor WithGatewayStub is provided", func(t *testing.T) {
		t.Parallel()
		c, err := clients.NewGatewayClient("   ", clients.WithInsecure())
		require.Error(t, err)
		assert.Nil(t, c)
		assert.Contains(t, err.Error(), "gateway target address cannot be empty")
		assert.Contains(t, err.Error(), "remediation:")
	})

	t.Run("accepts boundary chunk sizes 1 and 1000", func(t *testing.T) {
		t.Parallel()
		mockSrv := &mockGatewayServer{}
		conn, _, _ := startSubcutaneousGatewayServer(t, mockSrv, "valid-tok")

		for _, size := range []int{1, 1000} {
			c, err := clients.NewGatewayClient("bufnet", clients.WithGRPCConn(conn), clients.WithChunkSize(size))
			require.NoError(t, err)
			require.NoError(t, c.Close())
		}
	})

	t.Run("Close does not close caller-provided WithGRPCConn", func(t *testing.T) {
		t.Parallel()
		mockSrv := &mockGatewayServer{}
		conn, _, _ := startSubcutaneousGatewayServer(t, mockSrv, "valid-tok")

		c, err := clients.NewGatewayClient("bufnet", clients.WithGRPCConn(conn), clients.WithToken("valid-tok"))
		require.NoError(t, err)
		require.NoError(t, c.Close())

		// Caller-owned conn must still be usable by a new client.
		c2, err := clients.NewGatewayClient("bufnet", clients.WithGRPCConn(conn), clients.WithToken("valid-tok"))
		require.NoError(t, err)
		t.Cleanup(func() { _ = c2.Close() })

		payload, err := structpb.NewStruct(map[string]any{"order_id": "ord-1"})
		require.NoError(t, err)
		resp, err := c2.Ingest(context.Background(), &gatewayv1.IngestRequest{
			Urn:  "urn:supercargo:hub:contract:orders",
			Data: payload,
		})
		require.NoError(t, err)
		assert.True(t, resp.Success)
	})

	t.Run("Close closes owned connection dialed via WithContextDialer", func(t *testing.T) {
		t.Parallel()
		mockSrv := &mockGatewayServer{}
		_, dialer, _ := startSubcutaneousGatewayServer(t, mockSrv, "valid-tok")

		c, err := clients.NewGatewayClient(
			"passthrough://bufnet",
			clients.WithInsecure(),
			clients.WithGRPCDialOptions(grpc.WithContextDialer(dialer)),
			clients.WithToken("valid-tok"),
		)
		require.NoError(t, err)
		require.NoError(t, c.Close())
	})
}

func TestGatewayClient_TracerBullet_IngestAndDualAuth(t *testing.T) {
	t.Parallel()
	const validToken = "super-valid-gateway-token-1473"
	const invalidToken = "bad-gateway-secret-token-1473"

	t.Run("authenticated Ingest succeeds over bufconn", func(t *testing.T) {
		t.Parallel()
		mockSrv := &mockGatewayServer{}
		conn, _, interceptorCalls := startSubcutaneousGatewayServer(t, mockSrv, validToken)

		client, err := clients.NewGatewayClient(
			"bufnet",
			clients.WithGRPCConn(conn),
			clients.WithToken(validToken),
		)
		require.NoError(t, err)
		t.Cleanup(func() { _ = client.Close() })

		payload, err := structpb.NewStruct(map[string]any{"email": "alice@example.com", "amount": 42.5})
		require.NoError(t, err)

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		resp, err := client.Ingest(ctx, &gatewayv1.IngestRequest{
			Urn:        "urn:supercargo:hub:contract:orders",
			Data:       payload,
			Attributes: map[string]string{"source": "checkout"},
		})
		require.NoError(t, err)
		require.NotNil(t, resp)
		assert.True(t, resp.Success)
		assert.Equal(t, "msg-tracer-1", resp.MessageId)
		assert.Equal(t, int32(1), interceptorCalls.Load())
		assert.Equal(t, int32(1), mockSrv.ingestCalls.Load())
	})

	t.Run("unauthenticated Ingest fails closed in 1 call with Bearer [REDACTED] and [REDACTED_PAYLOAD]", func(t *testing.T) {
		t.Parallel()
		mockSrv := &mockGatewayServer{}
		conn, _, interceptorCalls := startSubcutaneousGatewayServer(t, mockSrv, validToken)

		client, err := clients.NewGatewayClient(
			"bufnet",
			clients.WithGRPCConn(conn),
			clients.WithToken(invalidToken),
			clients.WithMaxRetries(3),
			clients.WithRetryDelay(5*time.Millisecond),
		)
		require.NoError(t, err)
		t.Cleanup(func() { _ = client.Close() })

		const sensitivePII = "sensitive-ssn-999-88-7777"
		payload, err := structpb.NewStruct(map[string]any{"ssn": sensitivePII})
		require.NoError(t, err)

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		_, err = client.Ingest(ctx, &gatewayv1.IngestRequest{
			Urn:  "urn:supercargo:hub:contract:orders",
			Data: payload,
		})
		require.Error(t, err)
		assert.Equal(t, codes.Unauthenticated, status.Code(err))
		assert.Equal(t, int32(1), interceptorCalls.Load(), "codes.Unauthenticated must not be retried")
		assert.Equal(t, int32(0), mockSrv.ingestCalls.Load())
		assert.Contains(t, err.Error(), "Bearer [REDACTED]")
		assert.Contains(t, err.Error(), "[REDACTED_PAYLOAD]")
		assert.NotContains(t, err.Error(), invalidToken)
		assert.NotContains(t, err.Error(), sensitivePII)
		for unwrapped := err; unwrapped != nil; unwrapped = errors.Unwrap(unwrapped) {
			assert.NotContains(t, unwrapped.Error(), invalidToken)
			assert.NotContains(t, unwrapped.Error(), sensitivePII)
		}
	})

	t.Run("server OK with Success=false returns response without error", func(t *testing.T) {
		t.Parallel()
		mockSrv := &mockGatewayServer{
			customIngest: func(ctx context.Context, req *gatewayv1.IngestRequest) (*gatewayv1.IngestResponse, error) {
				return &gatewayv1.IngestResponse{
					Success: false,
					TraceId: "trace-val-err",
					ValidationErrors: []*gatewayv1.ValidationError{
						{FieldPath: "email", FieldId: 2, ViolationType: "PATTERN_MISMATCH"},
					},
				}, nil
			},
		}
		conn, _, _ := startSubcutaneousGatewayServer(t, mockSrv, validToken)

		client, err := clients.NewGatewayClient("bufnet", clients.WithGRPCConn(conn), clients.WithToken(validToken))
		require.NoError(t, err)
		t.Cleanup(func() { _ = client.Close() })

		payload, err := structpb.NewStruct(map[string]any{"email": "bad"})
		require.NoError(t, err)

		resp, err := client.Ingest(context.Background(), &gatewayv1.IngestRequest{
			Urn:  "urn:supercargo:hub:contract:orders",
			Data: payload,
		})
		require.NoError(t, err)
		require.NotNil(t, resp)
		assert.False(t, resp.Success)
		assert.Equal(t, "trace-val-err", resp.TraceId)
		require.Len(t, resp.ValidationErrors, 1)
		assert.Equal(t, "email", resp.ValidationErrors[0].FieldPath)
	})

	t.Run("nil server response fails closed without retry", func(t *testing.T) {
		t.Parallel()
		stub := &stubGatewayClient{
			ingestFn: func(ctx context.Context, in *gatewayv1.IngestRequest, opts ...grpc.CallOption) (*gatewayv1.IngestResponse, error) {
				return nil, nil
			},
		}
		client, err := clients.NewGatewayClient("", clients.WithGatewayStub(stub), clients.WithMaxRetries(3))
		require.NoError(t, err)
		t.Cleanup(func() { _ = client.Close() })

		payload, err := structpb.NewStruct(map[string]any{"k": "v"})
		require.NoError(t, err)
		_, err = client.Ingest(context.Background(), &gatewayv1.IngestRequest{
			Urn:  "urn:supercargo:hub:contract:orders",
			Data: payload,
		})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "[REDACTED_PAYLOAD]")
		assert.Contains(t, err.Error(), "remediation:")
		assert.Equal(t, int32(1), stub.ingestCalls.Load())
	})

	t.Run("raw unprefixed token echoed by server is scrubbed across unwrap chain", func(t *testing.T) {
		t.Parallel()
		const secret = "raw-echoed-secret-token-xyz"
		stub := &stubGatewayClient{
			ingestFn: func(ctx context.Context, in *gatewayv1.IngestRequest, opts ...grpc.CallOption) (*gatewayv1.IngestResponse, error) {
				return nil, status.Errorf(codes.Internal, "upstream rejected token %s", secret)
			},
		}
		client, err := clients.NewGatewayClient("", clients.WithGatewayStub(stub), clients.WithToken(secret))
		require.NoError(t, err)
		t.Cleanup(func() { _ = client.Close() })

		payload, err := structpb.NewStruct(map[string]any{"k": strings.Repeat("x", 10)})
		require.NoError(t, err)
		_, err = client.Ingest(context.Background(), &gatewayv1.IngestRequest{
			Urn:  "urn:supercargo:hub:contract:orders",
			Data: payload,
		})
		require.Error(t, err)
		assert.Equal(t, codes.Internal, status.Code(err))
		assert.Contains(t, err.Error(), "[REDACTED]")
		assert.NotContains(t, err.Error(), secret)
		for unwrapped := err; unwrapped != nil; unwrapped = errors.Unwrap(unwrapped) {
			assert.NotContains(t, unwrapped.Error(), secret)
		}
	})
}

type stubGatewayClient struct {
	ingestCalls      atomic.Int32
	batchIngestCalls atomic.Int32
	ingestFn         func(ctx context.Context, in *gatewayv1.IngestRequest, opts ...grpc.CallOption) (*gatewayv1.IngestResponse, error)
	batchIngestFn    func(ctx context.Context, in *gatewayv1.BatchIngestRequest, opts ...grpc.CallOption) (*gatewayv1.BatchIngestResponse, error)
}

func (s *stubGatewayClient) Ingest(ctx context.Context, in *gatewayv1.IngestRequest, opts ...grpc.CallOption) (*gatewayv1.IngestResponse, error) {
	s.ingestCalls.Add(1)
	if s.ingestFn != nil {
		return s.ingestFn(ctx, in, opts...)
	}
	return &gatewayv1.IngestResponse{Success: true}, nil
}

func (s *stubGatewayClient) BatchIngest(ctx context.Context, in *gatewayv1.BatchIngestRequest, opts ...grpc.CallOption) (*gatewayv1.BatchIngestResponse, error) {
	s.batchIngestCalls.Add(1)
	if s.batchIngestFn != nil {
		return s.batchIngestFn(ctx, in, opts...)
	}
	return &gatewayv1.BatchIngestResponse{Success: true}, nil
}
