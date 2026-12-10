package clients_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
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

func TestGatewayClient_PreflightValidation_ZeroNetworkCalls(t *testing.T) {
	t.Parallel()
	const validToken = "valid-preflight-token-1473"

	validPayload, err := structpb.NewStruct(map[string]any{"event": "order_created", "amount": 10})
	require.NoError(t, err)
	validRec, err := clients.NewBatchRecord(map[string]any{"event": "order_created", "amount": 10})
	require.NoError(t, err)

	// Construct a ~5 MiB record so 2 of them in separate chunks or 1 oversized record > 9 MiB.
	largeStr := strings.Repeat("a", 5*1024*1024)
	largeRec, err := clients.NewBatchRecord(map[string]any{"blob": largeStr})
	require.NoError(t, err)

	oversizedStr := strings.Repeat("b", 9*1024*1024+1024)
	oversizedStruct, err := structpb.NewStruct(map[string]any{"blob": oversizedStr})
	require.NoError(t, err)
	oversizedRec, err := clients.NewBatchRecord(map[string]any{"blob": oversizedStr})
	require.NoError(t, err)

	t.Run("Ingest validation errors make 0 token-provider calls and 0 RPCs", func(t *testing.T) {
		t.Parallel()
		longSegmentURN := "urn:supercargo:hub:contract:" + strings.Repeat("x", 129)

		tests := []struct {
			name            string
			req             *gatewayv1.IngestRequest
			wantSubstr      []string
			forbiddenSubstr []string
		}{
			{
				name:       "nil request",
				req:        nil,
				wantSubstr: []string{"request cannot be nil", "remediation:"},
			},
			{
				name:       "empty URN",
				req:        &gatewayv1.IngestRequest{Urn: "   ", Data: validPayload},
				wantSubstr: []string{"invalid contract URN", "remediation:"},
			},
			{
				name:       "legacy urn:sc: URN rejected",
				req:        &gatewayv1.IngestRequest{Urn: "urn:sc:contract:orders", Data: validPayload}, // urn:sc:allow-legacy-test
				wantSubstr: []string{"legacy 'urn:sc:' is rejected", "remediation:"},                    // urn:sc:allow-legacy-test
			},
			{
				name:            "malformed URN containing Bearer token is scrubbed",
				req:             &gatewayv1.IngestRequest{Urn: "Bearer secret-urn-tok-999", Data: validPayload},
				wantSubstr:      []string{"Bearer [REDACTED]", "remediation:"},
				forbiddenSubstr: []string{"secret-urn-tok-999"},
			},
			{
				name:       "URN segment > 128 bytes rejected",
				req:        &gatewayv1.IngestRequest{Urn: longSegmentURN, Data: validPayload},
				wantSubstr: []string{"exceeds 128 bytes", "remediation:"},
			},
			{
				name:       "nil Data payload",
				req:        &gatewayv1.IngestRequest{Urn: "urn:supercargo:hub:contract:orders", Data: nil},
				wantSubstr: []string{"missing required data payload", "remediation:"},
			},
			{
				name:       "serialized payload > 9 MiB",
				req:        &gatewayv1.IngestRequest{Urn: "urn:supercargo:hub:contract:orders", Data: oversizedStruct},
				wantSubstr: []string{"exceeds", "9 MiB", "remediation:"},
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				var tokenCalls atomic.Int32
				mockSrv := &mockGatewayServer{}
				conn, _, interceptorCalls := startSubcutaneousGatewayServer(t, mockSrv, validToken)

				client, err := clients.NewGatewayClient(
					"bufnet",
					clients.WithGRPCConn(conn),
					clients.WithTokenProvider(func(ctx context.Context) (string, error) {
						tokenCalls.Add(1)
						return validToken, nil
					}),
				)
				require.NoError(t, err)
				t.Cleanup(func() { _ = client.Close() })

				_, err = client.Ingest(context.Background(), tc.req)
				require.Error(t, err)
				for _, want := range tc.wantSubstr {
					assert.Contains(t, err.Error(), want)
				}
				for _, forbidden := range tc.forbiddenSubstr {
					assert.NotContains(t, err.Error(), forbidden)
				}
				assert.Equal(t, int32(0), tokenCalls.Load())
				assert.Equal(t, int32(0), interceptorCalls.Load())
				assert.Equal(t, int32(0), mockSrv.ingestCalls.Load())
			})
		}
	})

	t.Run("BatchIngest validation and atomic 9 MiB chunk preflight make 0 token-provider calls and 0 RPCs", func(t *testing.T) {
		t.Parallel()

		tests := []struct {
			name       string
			chunkSize  int
			urn        string
			records    []*clients.BatchRecord
			wantSubstr []string
		}{
			{
				name:       "empty records slice",
				chunkSize:  10,
				urn:        "urn:supercargo:hub:contract:orders",
				records:    nil,
				wantSubstr: []string{"at least 1 record", "remediation:"},
			},
			{
				name:       "legacy urn:sc: URN",
				chunkSize:  10,
				urn:        "urn:sc:hub:contract:orders", // urn:sc:allow-legacy-test
				records:    []*clients.BatchRecord{validRec},
				wantSubstr: []string{"legacy 'urn:sc:' is rejected", "remediation:"}, // urn:sc:allow-legacy-test
			},
			{
				name:       "nil record entry",
				chunkSize:  10,
				urn:        "urn:supercargo:hub:contract:orders",
				records:    []*clients.BatchRecord{validRec, nil},
				wantSubstr: []string{"record at index 1 is missing required data payload", "remediation:"},
			},
			{
				name:       "record with nil Data",
				chunkSize:  10,
				urn:        "urn:supercargo:hub:contract:orders",
				records:    []*clients.BatchRecord{{Data: nil}},
				wantSubstr: []string{"record at index 0 is missing required data payload", "remediation:"},
			},
			{
				name:       "second chunk exceeds 9 MiB fails atomically before chunk 0",
				chunkSize:  2,
				urn:        "urn:supercargo:hub:contract:orders",
				records:    []*clients.BatchRecord{validRec, validRec, largeRec, largeRec},
				wantSubstr: []string{"exceeds", "9 MiB", "remediation:"},
			},
			{
				name:       "single record exceeds 9 MiB",
				chunkSize:  10,
				urn:        "urn:supercargo:hub:contract:orders",
				records:    []*clients.BatchRecord{oversizedRec},
				wantSubstr: []string{"exceeds", "9 MiB", "remediation:"},
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				var tokenCalls atomic.Int32
				mockSrv := &mockGatewayServer{}
				conn, _, interceptorCalls := startSubcutaneousGatewayServer(t, mockSrv, validToken)

				client, err := clients.NewGatewayClient(
					"bufnet",
					clients.WithGRPCConn(conn),
					clients.WithChunkSize(tc.chunkSize),
					clients.WithTokenProvider(func(ctx context.Context) (string, error) {
						tokenCalls.Add(1)
						return validToken, nil
					}),
				)
				require.NoError(t, err)
				t.Cleanup(func() { _ = client.Close() })

				_, err = client.BatchIngest(context.Background(), tc.urn, tc.records)
				require.Error(t, err)
				for _, want := range tc.wantSubstr {
					assert.Contains(t, err.Error(), want)
				}
				assert.Equal(t, int32(0), tokenCalls.Load())
				assert.Equal(t, int32(0), interceptorCalls.Load())
				assert.Equal(t, int32(0), mockSrv.batchIngestCalls.Load())
			})
		}

		t.Run("NewBatchRecord rejects nil data map fail-closed", func(t *testing.T) {
			t.Parallel()
			rec, err := clients.NewBatchRecord(nil)
			require.Error(t, err)
			assert.Nil(t, rec)
			assert.Contains(t, err.Error(), "cannot be nil")
		})

		t.Run("NewBatchRecord scrubs cleartext keys and values on structpb conversion error", func(t *testing.T) {
			t.Parallel()
			cases := []struct {
				name      string
				data      map[string]any
				forbidden []string
			}{
				{
					name:      "invalid UTF-8 string value",
					data:      map[string]any{"email": "secret-alice\xff@example.com"},
					forbidden: []string{"secret-alice", "@example.com"},
				},
				{
					name:      "invalid UTF-8 map key",
					data:      map[string]any{"secret_key_\xff": "secret_val_123"},
					forbidden: []string{"secret_key_", "secret_val_123"},
				},
				{
					name:      "invalid json.Number",
					data:      map[string]any{"ssn_num": json.Number("123-45-6789-secret")},
					forbidden: []string{"123-45-6789-secret", "ssn_num"},
				},
				{
					name:      "unsupported Go type",
					data:      map[string]any{"secret_channel": make(chan int)},
					forbidden: []string{"secret_channel"},
				},
			}

			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					t.Parallel()
					rec, err := clients.NewBatchRecord(tc.data)
					require.Error(t, err)
					assert.Nil(t, rec)
					assert.Contains(t, err.Error(), "[REDACTED_PAYLOAD]")
					for _, secret := range tc.forbidden {
						assert.NotContains(t, err.Error(), secret)
					}
				})
			}
		})
	})
}

func TestGatewayClient_LargePayloadTransport_Between4And9MiB(t *testing.T) {
	t.Parallel()
	const validToken = "large-payload-token-1473"

	// 5 MiB string > gRPC's 4 MiB default message limit and <= 9 MiB MaxBatchBytes.
	fiveMiB := strings.Repeat("z", 5*1024*1024)
	rec, err := clients.NewBatchRecord(map[string]any{"payload": fiveMiB})
	require.NoError(t, err)
	structPayload, err := structpb.NewStruct(map[string]any{"payload": fiveMiB})
	require.NoError(t, err)

	t.Run("succeeds via WithGRPCConn without caller MaxCallSendMsgSize dial option", func(t *testing.T) {
		t.Parallel()
		mockSrv := &mockGatewayServer{}
		conn, _, _ := startSubcutaneousGatewayServer(t, mockSrv, validToken)

		client, err := clients.NewGatewayClient("bufnet", clients.WithGRPCConn(conn), clients.WithToken(validToken))
		require.NoError(t, err)
		t.Cleanup(func() { _ = client.Close() })

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		resp, err := client.Ingest(ctx, &gatewayv1.IngestRequest{
			Urn:  "urn:supercargo:hub:contract:large-events",
			Data: structPayload,
		})
		require.NoError(t, err)
		assert.True(t, resp.Success)

		batchResp, err := client.BatchIngest(ctx, "urn:supercargo:hub:contract:large-events", []*clients.BatchRecord{rec})
		require.NoError(t, err)
		assert.True(t, batchResp.Success)
		assert.Equal(t, int32(1), batchResp.AcceptedCount)
	})

	t.Run("succeeds via owned dialer connection", func(t *testing.T) {
		t.Parallel()
		mockSrv := &mockGatewayServer{}
		_, dialer, _ := startSubcutaneousGatewayServer(t, mockSrv, validToken)

		client, err := clients.NewGatewayClient(
			"passthrough://bufnet",
			clients.WithInsecure(),
			clients.WithGRPCDialOptions(grpc.WithContextDialer(dialer)),
			clients.WithToken(validToken),
		)
		require.NoError(t, err)
		t.Cleanup(func() { _ = client.Close() })

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		batchResp, err := client.BatchIngest(ctx, "urn:supercargo:hub:contract:large-events", []*clients.BatchRecord{rec})
		require.NoError(t, err)
		assert.True(t, batchResp.Success)
		assert.Equal(t, int32(1), batchResp.AcceptedCount)
	})
}

func TestGatewayClient_BatchIngest_ChunkingAndIndexRebasing(t *testing.T) {
	t.Parallel()
	const validToken = "chunking-token-1473"

	var mu sync.Mutex
	var observedBatchAttrs []map[string]string
	var observedRecordAttrs [][]map[string]string
	var chunkSizes []int

	mockSrv := &mockGatewayServer{
		customBatch: func(ctx context.Context, req *gatewayv1.BatchIngestRequest) (*gatewayv1.BatchIngestResponse, error) {
			mu.Lock()
			chunkNum := len(chunkSizes) + 1
			chunkSizes = append(chunkSizes, len(req.Records))
			observedBatchAttrs = append(observedBatchAttrs, req.Attributes)
			recAttrs := make([]map[string]string, len(req.Records))
			for i, r := range req.Records {
				recAttrs[i] = r.Attributes
			}
			observedRecordAttrs = append(observedRecordAttrs, recAttrs)
			mu.Unlock()

			results := make([]*gatewayv1.BatchRecordResult, len(req.Records))
			for i := range req.Records {
				results[i] = &gatewayv1.BatchRecordResult{
					Index:     int32(i),
					Status:    gatewayv1.BatchRecordStatus_BATCH_RECORD_STATUS_ACCEPTED,
					MessageId: "msg-" + string(rune('a'+chunkNum)) + "-" + string(rune('0'+i)),
				}
			}
			return &gatewayv1.BatchIngestResponse{
				Success:       true,
				AcceptedCount: int32(len(req.Records)),
				Results:       results,
				TraceId:       "trace-chunk-" + string(rune('0'+chunkNum)),
			}, nil
		},
	}

	conn, _, _ := startSubcutaneousGatewayServer(t, mockSrv, validToken)
	client, err := clients.NewGatewayClient(
		"bufnet",
		clients.WithGRPCConn(conn),
		clients.WithChunkSize(2),
		clients.WithToken(validToken),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })

	records := make([]*clients.BatchRecord, 5)
	for i := range records {
		rec, err := clients.NewBatchRecord(
			map[string]any{"seq": i},
			map[string]string{"env": "prod"},
			map[string]string{"env": "override", "rec": string(rune('0' + i))},
		)
		require.NoError(t, err)
		records[i] = rec
	}

	batchAttrs := map[string]string{"source": "orders-svc", "env": "batch-default"}
	res, err := client.BatchIngest(
		context.Background(),
		"urn:supercargo:hub:contract:orders",
		records,
		clients.WithBatchAttributes(batchAttrs),
	)
	require.NoError(t, err)
	require.NotNil(t, res)
	assert.True(t, res.Success)
	assert.Equal(t, int32(5), res.AcceptedCount)
	assert.Equal(t, int32(0), res.QuarantinedCount)
	assert.Equal(t, int32(0), res.RejectedCount)
	assert.Equal(t, []int{2, 2, 1}, chunkSizes)
	assert.Equal(t, "trace-chunk-1", res.TraceID)
	assert.Equal(t, []string{"trace-chunk-1", "trace-chunk-2", "trace-chunk-3"}, res.TraceIDs)
	require.Len(t, res.Results, 5)
	for i, item := range res.Results {
		assert.Equal(t, int32(i), item.Index)
	}
	assert.Equal(t, "orders-svc", observedBatchAttrs[0]["source"])
	assert.Equal(t, "override", observedRecordAttrs[0][0]["env"])
	assert.Equal(t, "0", observedRecordAttrs[0][0]["rec"])
}

func TestGatewayClient_BatchIngest_PartialQuarantinedAndRejectedAggregation(t *testing.T) {
	t.Parallel()
	const validToken = "partial-agg-token-1473"

	makeRecords := func(n int) []*clients.BatchRecord {
		recs := make([]*clients.BatchRecord, n)
		for i := range recs {
			rec, err := clients.NewBatchRecord(map[string]any{"idx": i})
			require.NoError(t, err)
			recs[i] = rec
		}
		return recs
	}

	t.Run("ACCEPTED plus QUARANTINED across chunks sets Success=true", func(t *testing.T) {
		t.Parallel()
		var chunkIdx atomic.Int32
		mockSrv := &mockGatewayServer{
			customBatch: func(ctx context.Context, req *gatewayv1.BatchIngestRequest) (*gatewayv1.BatchIngestResponse, error) {
				if chunkIdx.Add(1) == 1 {
					return &gatewayv1.BatchIngestResponse{
						Success:       true,
						AcceptedCount: 2,
						Results: []*gatewayv1.BatchRecordResult{
							{Index: 0, Status: gatewayv1.BatchRecordStatus_BATCH_RECORD_STATUS_ACCEPTED, MessageId: "m0"},
							{Index: 1, Status: gatewayv1.BatchRecordStatus_BATCH_RECORD_STATUS_ACCEPTED, MessageId: "m1"},
						},
						TraceId: "tr-1",
					}, nil
				}
				return &gatewayv1.BatchIngestResponse{
					Success:          true,
					QuarantinedCount: 1,
					Results: []*gatewayv1.BatchRecordResult{
						{
							Index:     0,
							Status:    gatewayv1.BatchRecordStatus_BATCH_RECORD_STATUS_QUARANTINED,
							MessageId: "m2",
							ValidationErrors: []*gatewayv1.ValidationError{
								{FieldPath: "email", FieldId: 4, ViolationType: "SOFT_FORMAT"},
							},
						},
					},
					TraceId: "tr-2",
				}, nil
			},
		}

		conn, _, _ := startSubcutaneousGatewayServer(t, mockSrv, validToken)
		client, err := clients.NewGatewayClient("bufnet", clients.WithGRPCConn(conn), clients.WithChunkSize(2), clients.WithToken(validToken))
		require.NoError(t, err)
		t.Cleanup(func() { _ = client.Close() })

		res, err := client.BatchIngest(context.Background(), "urn:supercargo:hub:contract:orders", makeRecords(3))
		require.NoError(t, err)
		assert.True(t, res.Success)
		assert.Equal(t, int32(2), res.AcceptedCount)
		assert.Equal(t, int32(1), res.QuarantinedCount)
		assert.Equal(t, int32(0), res.RejectedCount)
		require.Len(t, res.Results, 3)
		assert.Equal(t, int32(2), res.Results[2].Index)
		require.Len(t, res.Results[2].ValidationErrors, 1)
		assert.Equal(t, "email", res.Results[2].ValidationErrors[0].FieldPath)
		assert.Equal(t, uint64(4), res.Results[2].ValidationErrors[0].FieldId)
		assert.Equal(t, "SOFT_FORMAT", res.Results[2].ValidationErrors[0].ViolationType)
	})

	t.Run("mixed with REJECTED sets Success=false", func(t *testing.T) {
		t.Parallel()
		var chunkIdx atomic.Int32
		mockSrv := &mockGatewayServer{
			customBatch: func(ctx context.Context, req *gatewayv1.BatchIngestRequest) (*gatewayv1.BatchIngestResponse, error) {
				if chunkIdx.Add(1) == 1 {
					return &gatewayv1.BatchIngestResponse{
						Success:          true,
						AcceptedCount:    1,
						QuarantinedCount: 1,
						Results: []*gatewayv1.BatchRecordResult{
							{Index: 0, Status: gatewayv1.BatchRecordStatus_BATCH_RECORD_STATUS_ACCEPTED, MessageId: "m0"},
							{Index: 1, Status: gatewayv1.BatchRecordStatus_BATCH_RECORD_STATUS_QUARANTINED, MessageId: "m1"},
						},
						TraceId: "tr-a",
					}, nil
				}
				return &gatewayv1.BatchIngestResponse{
					Success:       false,
					RejectedCount: 1,
					Results: []*gatewayv1.BatchRecordResult{
						{
							Index:  0,
							Status: gatewayv1.BatchRecordStatus_BATCH_RECORD_STATUS_REJECTED,
							ValidationErrors: []*gatewayv1.ValidationError{
								{FieldPath: "total", FieldId: 7, ViolationType: "NEGATIVE_AMOUNT"},
							},
						},
					},
					TraceId: "tr-b",
				}, nil
			},
		}

		conn, _, _ := startSubcutaneousGatewayServer(t, mockSrv, validToken)
		client, err := clients.NewGatewayClient("bufnet", clients.WithGRPCConn(conn), clients.WithChunkSize(2), clients.WithToken(validToken))
		require.NoError(t, err)
		t.Cleanup(func() { _ = client.Close() })

		res, err := client.BatchIngest(context.Background(), "urn:supercargo:hub:contract:orders", makeRecords(3))
		require.NoError(t, err)
		assert.False(t, res.Success)
		assert.Equal(t, int32(1), res.AcceptedCount)
		assert.Equal(t, int32(1), res.QuarantinedCount)
		assert.Equal(t, int32(1), res.RejectedCount)
		assert.Equal(t, "tr-a", res.TraceID)
		assert.Equal(t, []string{"tr-a", "tr-b"}, res.TraceIDs)
	})
}

func TestGatewayClient_BatchIngest_ResponseIntegrityFailClosed(t *testing.T) {
	t.Parallel()

	rec1, err := clients.NewBatchRecord(map[string]any{"id": 1})
	require.NoError(t, err)
	rec2, err := clients.NewBatchRecord(map[string]any{"id": 2})
	require.NoError(t, err)

	tests := []struct {
		name       string
		records    []*clients.BatchRecord
		resp       *gatewayv1.BatchIngestResponse
		wantSubstr string
	}{
		{
			name:       "nil response",
			records:    []*clients.BatchRecord{rec1},
			resp:       nil,
			wantSubstr: "received nil response",
		},
		{
			name:    "cardinality mismatch",
			records: []*clients.BatchRecord{rec1, rec2},
			resp: &gatewayv1.BatchIngestResponse{
				Results: []*gatewayv1.BatchRecordResult{
					{Index: 0, Status: gatewayv1.BatchRecordStatus_BATCH_RECORD_STATUS_ACCEPTED},
				},
			},
			wantSubstr: "cardinality mismatch",
		},
		{
			name:    "nil item in results",
			records: []*clients.BatchRecord{rec1},
			resp: &gatewayv1.BatchIngestResponse{
				Results: []*gatewayv1.BatchRecordResult{nil},
			},
			wantSubstr: "nil BatchRecordResult",
		},
		{
			name:    "negative index",
			records: []*clients.BatchRecord{rec1},
			resp: &gatewayv1.BatchIngestResponse{
				Results: []*gatewayv1.BatchRecordResult{{Index: -1}},
			},
			wantSubstr: "out-of-bounds record index",
		},
		{
			name:    "out-of-range index",
			records: []*clients.BatchRecord{rec1},
			resp: &gatewayv1.BatchIngestResponse{
				Results: []*gatewayv1.BatchRecordResult{{Index: 1}},
			},
			wantSubstr: "out-of-bounds record index",
		},
		{
			name:    "duplicate index",
			records: []*clients.BatchRecord{rec1, rec2},
			resp: &gatewayv1.BatchIngestResponse{
				Results: []*gatewayv1.BatchRecordResult{
					{Index: 0, Status: gatewayv1.BatchRecordStatus_BATCH_RECORD_STATUS_ACCEPTED},
					{Index: 0, Status: gatewayv1.BatchRecordStatus_BATCH_RECORD_STATUS_ACCEPTED},
				},
			},
			wantSubstr: "duplicate record index",
		},
		{
			name:    "unspecified record status fails closed",
			records: []*clients.BatchRecord{rec1},
			resp: &gatewayv1.BatchIngestResponse{
				Results: []*gatewayv1.BatchRecordResult{
					{Index: 0, Status: gatewayv1.BatchRecordStatus_BATCH_RECORD_STATUS_UNSPECIFIED},
				},
			},
			wantSubstr: "unspecified status",
		},
		{
			name:    "mismatched server counts fail closed",
			records: []*clients.BatchRecord{rec1, rec2},
			resp: &gatewayv1.BatchIngestResponse{
				AcceptedCount: 5,
				Results: []*gatewayv1.BatchRecordResult{
					{Index: 0, Status: gatewayv1.BatchRecordStatus_BATCH_RECORD_STATUS_ACCEPTED},
					{Index: 1, Status: gatewayv1.BatchRecordStatus_BATCH_RECORD_STATUS_ACCEPTED},
				},
			},
			wantSubstr: "count mismatch",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			stub := &stubGatewayClient{
				batchIngestFn: func(ctx context.Context, in *gatewayv1.BatchIngestRequest, opts ...grpc.CallOption) (*gatewayv1.BatchIngestResponse, error) {
					return tc.resp, nil
				},
			}
			client, err := clients.NewGatewayClient("", clients.WithGatewayStub(stub), clients.WithMaxRetries(3))
			require.NoError(t, err)
			t.Cleanup(func() { _ = client.Close() })

			_, err = client.BatchIngest(context.Background(), "urn:supercargo:hub:contract:orders", tc.records)
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.wantSubstr)
			assert.Contains(t, err.Error(), "[REDACTED_PAYLOAD]")
			assert.Contains(t, err.Error(), "remediation:")
			assert.Equal(t, int32(1), stub.batchIngestCalls.Load())
		})
	}
}

func TestGatewayClient_RetriesAndAuth(t *testing.T) {
	t.Parallel()
	const validToken = "retry-auth-token-1473"

	payload, err := structpb.NewStruct(map[string]any{"k": "v"})
	require.NoError(t, err)
	rec, err := clients.NewBatchRecord(map[string]any{"k": "v"})
	require.NoError(t, err)

	for _, retryCode := range []codes.Code{codes.Unavailable, codes.ResourceExhausted, codes.DeadlineExceeded} {
		t.Run("retries transient "+retryCode.String(), func(t *testing.T) {
			t.Parallel()
			var calls atomic.Int32
			mockSrv := &mockGatewayServer{
				customIngest: func(ctx context.Context, req *gatewayv1.IngestRequest) (*gatewayv1.IngestResponse, error) {
					if calls.Add(1) < 3 {
						return nil, status.Error(retryCode, "transient error")
					}
					return &gatewayv1.IngestResponse{Success: true, MessageId: "recovered"}, nil
				},
			}
			conn, _, _ := startSubcutaneousGatewayServer(t, mockSrv, validToken)
			client, err := clients.NewGatewayClient(
				"bufnet",
				clients.WithGRPCConn(conn),
				clients.WithToken(validToken),
				clients.WithMaxRetries(3),
				clients.WithRetryDelay(5*time.Millisecond),
			)
			require.NoError(t, err)
			t.Cleanup(func() { _ = client.Close() })

			resp, err := client.Ingest(context.Background(), &gatewayv1.IngestRequest{
				Urn:  "urn:supercargo:hub:contract:orders",
				Data: payload,
			})
			require.NoError(t, err)
			assert.Equal(t, "recovered", resp.MessageId)
			assert.Equal(t, int32(3), calls.Load())
		})
	}

	for _, nonRetryCode := range []codes.Code{codes.Unauthenticated, codes.PermissionDenied, codes.InvalidArgument, codes.FailedPrecondition} {
		t.Run("aborts retries on "+nonRetryCode.String(), func(t *testing.T) {
			t.Parallel()
			var calls atomic.Int32
			mockSrv := &mockGatewayServer{
				customBatch: func(ctx context.Context, req *gatewayv1.BatchIngestRequest) (*gatewayv1.BatchIngestResponse, error) {
					calls.Add(1)
					return nil, status.Error(nonRetryCode, "permanent error")
				},
			}
			conn, _, _ := startSubcutaneousGatewayServer(t, mockSrv, validToken)
			client, err := clients.NewGatewayClient(
				"bufnet",
				clients.WithGRPCConn(conn),
				clients.WithToken(validToken),
				clients.WithMaxRetries(3),
				clients.WithRetryDelay(5*time.Millisecond),
			)
			require.NoError(t, err)
			t.Cleanup(func() { _ = client.Close() })

			_, err = client.BatchIngest(context.Background(), "urn:supercargo:hub:contract:orders", []*clients.BatchRecord{rec})
			require.Error(t, err)
			assert.Equal(t, nonRetryCode, status.Code(err))
			assert.Equal(t, int32(1), calls.Load())
		})
	}

	t.Run("respects ctx.Done during retry backoff", func(t *testing.T) {
		t.Parallel()
		mockSrv := &mockGatewayServer{
			customBatch: func(ctx context.Context, req *gatewayv1.BatchIngestRequest) (*gatewayv1.BatchIngestResponse, error) {
				return nil, status.Error(codes.Unavailable, "down")
			},
		}
		conn, _, _ := startSubcutaneousGatewayServer(t, mockSrv, validToken)
		client, err := clients.NewGatewayClient(
			"bufnet",
			clients.WithGRPCConn(conn),
			clients.WithToken(validToken),
			clients.WithMaxRetries(5),
			clients.WithRetryDelay(5*time.Second),
		)
		require.NoError(t, err)
		t.Cleanup(func() { _ = client.Close() })

		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
		defer cancel()

		_, err = client.BatchIngest(ctx, "urn:supercargo:hub:contract:orders", []*clients.BatchRecord{rec})
		require.Error(t, err)
		assert.True(t, errors.Is(err, context.DeadlineExceeded))
	})
}

func TestGatewayClient_WithTokenProvider_DynamicAndErrorScrubbing(t *testing.T) {
	t.Parallel()
	const validToken = "dynamic-gateway-token-1473"

	t.Run("normalizes Bearer prefix from tokenProvider", func(t *testing.T) {
		t.Parallel()
		mockSrv := &mockGatewayServer{}
		conn, _, interceptorCalls := startSubcutaneousGatewayServer(t, mockSrv, validToken)

		client, err := clients.NewGatewayClient(
			"bufnet",
			clients.WithGRPCConn(conn),
			clients.WithTokenProvider(func(ctx context.Context) (string, error) {
				return "  Bearer   " + validToken + "  ", nil
			}),
		)
		require.NoError(t, err)
		t.Cleanup(func() { _ = client.Close() })

		rec, err := clients.NewBatchRecord(map[string]any{"id": 1})
		require.NoError(t, err)
		res, err := client.BatchIngest(context.Background(), "urn:supercargo:hub:contract:orders", []*clients.BatchRecord{rec})
		require.NoError(t, err)
		assert.True(t, res.Success)
		assert.Equal(t, int32(1), interceptorCalls.Load())
	})

	t.Run("scrubs tokenProvider error secrets across unwrap chain while preserving context sentinel", func(t *testing.T) {
		t.Parallel()
		const secret = "provider-leak-secret-1473"
		mockSrv := &mockGatewayServer{}
		conn, _, interceptorCalls := startSubcutaneousGatewayServer(t, mockSrv, validToken)

		client, err := clients.NewGatewayClient(
			"bufnet",
			clients.WithGRPCConn(conn),
			clients.WithTokenProvider(func(ctx context.Context) (string, error) {
				return "", fmt.Errorf("oidc exchange failed for Bearer %s: %w", secret, context.DeadlineExceeded)
			}),
		)
		require.NoError(t, err)
		t.Cleanup(func() { _ = client.Close() })

		rec, err := clients.NewBatchRecord(map[string]any{"id": 1})
		require.NoError(t, err)
		_, err = client.BatchIngest(context.Background(), "urn:supercargo:hub:contract:orders", []*clients.BatchRecord{rec})
		require.Error(t, err)
		assert.True(t, errors.Is(err, context.DeadlineExceeded))
		assert.Contains(t, err.Error(), "Bearer [REDACTED]")
		assert.NotContains(t, err.Error(), secret)
		for u := err; u != nil; u = errors.Unwrap(u) {
			assert.NotContains(t, u.Error(), secret)
		}
		assert.Equal(t, int32(0), interceptorCalls.Load())
	})

	t.Run("scrubs dynamic token >= 8 chars echoed by server on BatchIngest failure", func(t *testing.T) {
		t.Parallel()
		const dynSecret = "dynamic-secret-echo-1473"
		stub := &stubGatewayClient{
			batchIngestFn: func(ctx context.Context, in *gatewayv1.BatchIngestRequest, opts ...grpc.CallOption) (*gatewayv1.BatchIngestResponse, error) {
				return nil, status.Errorf(codes.PermissionDenied, "rejected raw token %s", dynSecret)
			},
		}
		client, err := clients.NewGatewayClient(
			"",
			clients.WithGatewayStub(stub),
			clients.WithTokenProvider(func(ctx context.Context) (string, error) {
				return dynSecret, nil
			}),
		)
		require.NoError(t, err)
		t.Cleanup(func() { _ = client.Close() })

		rec, err := clients.NewBatchRecord(map[string]any{"id": 1})
		require.NoError(t, err)
		_, err = client.BatchIngest(context.Background(), "urn:supercargo:hub:contract:orders", []*clients.BatchRecord{rec})
		require.Error(t, err)
		assert.Equal(t, codes.PermissionDenied, status.Code(err))
		assert.Contains(t, err.Error(), "[REDACTED]")
		assert.NotContains(t, err.Error(), dynSecret)
		for u := err; u != nil; u = errors.Unwrap(u) {
			assert.NotContains(t, u.Error(), dynSecret)
		}
	})
}

func TestGatewayClient_CanonicalTypeAndZeroValueMatrix(t *testing.T) {
	t.Parallel()
	const validToken = "matrix-token-1473"

	var capturedMu sync.Mutex
	var capturedPayloads []*structpb.Struct

	mockSrv := &mockGatewayServer{
		customBatch: func(ctx context.Context, req *gatewayv1.BatchIngestRequest) (*gatewayv1.BatchIngestResponse, error) {
			capturedMu.Lock()
			for _, r := range req.Records {
				capturedPayloads = append(capturedPayloads, r.Data)
			}
			capturedMu.Unlock()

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
				TraceId:       "trace-matrix",
			}, nil
		},
	}

	conn, _, _ := startSubcutaneousGatewayServer(t, mockSrv, validToken)
	client, err := clients.NewGatewayClient("bufnet", clients.WithGRPCConn(conn), clients.WithToken(validToken))
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })

	cases := []struct {
		name       string
		key        string
		val        any
		assertFunc func(t *testing.T, v *structpb.Value)
	}{
		{
			name: "zero string",
			key:  "s_empty",
			val:  "",
			assertFunc: func(t *testing.T, v *structpb.Value) {
				_, ok := v.Kind.(*structpb.Value_StringValue)
				assert.True(t, ok)
				assert.Equal(t, "", v.GetStringValue())
			},
		},
		{
			name: "zero int64",
			key:  "i_zero",
			val:  int64(0),
			assertFunc: func(t *testing.T, v *structpb.Value) {
				_, ok := v.Kind.(*structpb.Value_NumberValue)
				assert.True(t, ok)
				assert.Equal(t, float64(0), v.GetNumberValue())
			},
		},
		{
			name: "zero float64",
			key:  "f_zero",
			val:  float64(0.0),
			assertFunc: func(t *testing.T, v *structpb.Value) {
				_, ok := v.Kind.(*structpb.Value_NumberValue)
				assert.True(t, ok)
				assert.Equal(t, float64(0.0), v.GetNumberValue())
			},
		},
		{
			name: "zero bool false",
			key:  "b_false",
			val:  false,
			assertFunc: func(t *testing.T, v *structpb.Value) {
				_, ok := v.Kind.(*structpb.Value_BoolValue)
				assert.True(t, ok)
				assert.False(t, v.GetBoolValue())
			},
		},
		{
			name: "explicit nil field value",
			key:  "nullable",
			val:  nil,
			assertFunc: func(t *testing.T, v *structpb.Value) {
				_, ok := v.Kind.(*structpb.Value_NullValue)
				assert.True(t, ok)
			},
		},
		{
			name: "non-zero int64 and bool true",
			key:  "i_large",
			val:  int64(9007199254740991),
			assertFunc: func(t *testing.T, v *structpb.Value) {
				assert.Equal(t, float64(9007199254740991), v.GetNumberValue())
			},
		},
		{
			name: "base64 bytes",
			key:  "raw_bytes",
			val:  []byte{0x00, 0x01, 0xfe, 0xff},
			assertFunc: func(t *testing.T, v *structpb.Value) {
				assert.Equal(t, "AAH+/w==", v.GetStringValue())
			},
		},
		{
			name: "TIMESTAMP string",
			key:  "created_at",
			val:  "2026-12-04T15:30:00Z",
			assertFunc: func(t *testing.T, v *structpb.Value) {
				assert.Equal(t, "2026-12-04T15:30:00Z", v.GetStringValue())
			},
		},
		{
			name: "DECIMAL string",
			key:  "amount_dec",
			val:  "12345.6789",
			assertFunc: func(t *testing.T, v *structpb.Value) {
				assert.Equal(t, "12345.6789", v.GetStringValue())
			},
		},
		{
			name: "scalar list",
			key:  "tags",
			val:  []any{"alpha", "beta", float64(0), false},
			assertFunc: func(t *testing.T, v *structpb.Value) {
				lv := v.GetListValue()
				require.NotNil(t, lv)
				require.Len(t, lv.Values, 4)
				assert.Equal(t, "alpha", lv.Values[0].GetStringValue())
				assert.False(t, lv.Values[3].GetBoolValue())
			},
		},
		{
			name: "nested struct",
			key:  "nested",
			val:  map[string]any{"active": false, "count": 0, "city": "Stockholm"},
			assertFunc: func(t *testing.T, v *structpb.Value) {
				sv := v.GetStructValue()
				require.NotNil(t, sv)
				assert.Contains(t, sv.Fields, "active")
				assert.False(t, sv.Fields["active"].GetBoolValue())
				assert.Contains(t, sv.Fields, "count")
				assert.Equal(t, float64(0), sv.Fields["count"].GetNumberValue())
				assert.Equal(t, "Stockholm", sv.Fields["city"].GetStringValue())
			},
		},
	}

	records := make([]*clients.BatchRecord, 0, len(cases))
	for _, tc := range cases {
		rec, err := clients.NewBatchRecord(map[string]any{tc.key: tc.val})
		require.NoError(t, err, tc.name)
		records = append(records, rec)
	}

	res, err := client.BatchIngest(context.Background(), "urn:supercargo:hub:contract:orders", records)
	require.NoError(t, err)
	assert.True(t, res.Success)
	require.Len(t, capturedPayloads, len(cases))

	for i, tc := range cases {
		fieldVal, exists := capturedPayloads[i].Fields[tc.key]
		require.True(t, exists, "zero/nil field %q must not be dropped", tc.key)
		tc.assertFunc(t, fieldVal)
	}
}

type subcutaneousGatewayHarness struct {
	conn             *grpc.ClientConn
	interceptorCalls *atomic.Int32
	mu               sync.Mutex
	authHeaders      [][]string
	traceHeaders     [][]string
}

func (h *subcutaneousGatewayHarness) recordedAuthHeaders() [][]string {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([][]string, len(h.authHeaders))
	for i, vals := range h.authHeaders {
		out[i] = append([]string(nil), vals...)
	}
	return out
}

func (h *subcutaneousGatewayHarness) recordedTraceHeaders() [][]string {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([][]string, len(h.traceHeaders))
	for i, vals := range h.traceHeaders {
		out[i] = append([]string(nil), vals...)
	}
	return out
}

func startSubcutaneousGatewayHarness(t *testing.T, srv *mockGatewayServer, validateAuth func(attempt int32, authHeader string) bool) *subcutaneousGatewayHarness {
	t.Helper()
	lis := bufconn.Listen(1024 * 1024)
	h := &subcutaneousGatewayHarness{
		interceptorCalls: &atomic.Int32{},
	}

	authInterceptor := func(
		ctx context.Context,
		req any,
		info *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (any, error) {
		attempt := h.interceptorCalls.Add(1)
		md, ok := metadata.FromIncomingContext(ctx)
		if !ok {
			return nil, status.Error(codes.Unauthenticated, "missing authorization metadata")
		}
		vals := md.Get("authorization")
		h.mu.Lock()
		h.authHeaders = append(h.authHeaders, append([]string(nil), vals...))
		h.traceHeaders = append(h.traceHeaders, append([]string(nil), md.Get("x-trace-id")...))
		h.mu.Unlock()
		if len(vals) == 0 {
			return nil, status.Error(codes.Unauthenticated, "missing authorization header")
		}
		if len(vals) != 1 {
			return nil, status.Errorf(codes.Unauthenticated, "duplicate authorization headers: %v", vals)
		}
		if !validateAuth(attempt, vals[0]) {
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
	h.conn = conn

	t.Cleanup(func() {
		_ = conn.Close()
		s.Stop()
		_ = lis.Close()
	})

	return h
}

const acceptedStatus = gatewayv1.BatchRecordStatus(1)

func TestGatewayClient_NewDialErrorRedaction(t *testing.T) {
	t.Parallel()
	const dialCred = "gateway-dial-secret-token-1496"

	client, err := clients.NewGatewayClient(
		"localhost:9090/"+testBearer(dialCred),
		clients.WithInsecure(),
		clients.WithToken(dialCred),
		clients.WithGRPCDialOptions(grpc.WithDefaultServiceConfig(`{"bad": "`+testBearer(dialCred)+`"`)),
	)
	require.Error(t, err)
	assert.Nil(t, client)
	assert.Contains(t, err.Error(), "Bearer [REDACTED]")
	assert.NotContains(t, err.Error(), dialCred)
	for u := err; u != nil; u = errors.Unwrap(u) {
		assert.NotContains(t, u.Error(), dialCred)
	}
}

func TestGatewayClient_Subcutaneous_PerAttemptAuthRefreshAndRedaction(t *testing.T) {
	t.Parallel()

	makeRecords := func(n int) []*clients.BatchRecord {
		recs := make([]*clients.BatchRecord, n)
		for i := range recs {
			rec, err := clients.NewBatchRecord(map[string]any{"idx": i, "pii": "sensitive-ssn-123-45-6789"})
			require.NoError(t, err)
			recs[i] = rec
		}
		return recs
	}

	t.Run("rotating tokenProvider refreshes per attempt across UNAVAILABLE retries on Ingest", func(t *testing.T) {
		t.Parallel()
		var rpcCalls atomic.Int32
		mockSrv := &mockGatewayServer{
			customIngest: func(ctx context.Context, req *gatewayv1.IngestRequest) (*gatewayv1.IngestResponse, error) {
				if rpcCalls.Add(1) < 3 {
					return nil, status.Error(codes.Unavailable, "transient gateway error")
				}
				return &gatewayv1.IngestResponse{Success: true, MessageId: "msg-ok"}, nil
			},
		}
		h := startSubcutaneousGatewayHarness(t, mockSrv, func(attempt int32, authHeader string) bool {
			return authHeader == testBearer(fmt.Sprintf("rot-gw-tok-%d", attempt))
		})

		var providerCalls atomic.Int32
		client, err := clients.NewGatewayClient(
			"bufnet",
			clients.WithGRPCConn(h.conn),
			clients.WithMaxRetries(3),
			clients.WithRetryDelay(1*time.Millisecond),
			clients.WithTokenProvider(func(context.Context) (string, error) {
				n := providerCalls.Add(1)
				return fmt.Sprintf("rot-gw-tok-%d", n), nil
			}),
		)
		require.NoError(t, err)
		t.Cleanup(func() { _ = client.Close() })

		payload, err := structpb.NewStruct(map[string]any{"k": "v"})
		require.NoError(t, err)

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		resp, err := client.Ingest(ctx, &gatewayv1.IngestRequest{
			Urn:  "urn:supercargo:hub:contract:orders",
			Data: payload,
		})
		require.NoError(t, err)
		assert.True(t, resp.Success)
		assert.Equal(t, int32(3), providerCalls.Load())
		assert.Equal(t, int32(3), h.interceptorCalls.Load())
		assert.Equal(t, [][]string{
			{testBearer("rot-gw-tok-1")},
			{testBearer("rot-gw-tok-2")},
			{testBearer("rot-gw-tok-3")},
		}, h.recordedAuthHeaders())
	})

	t.Run("rotating tokenProvider refreshes across UNAVAILABLE retries and multi-chunk BatchIngest", func(t *testing.T) {
		t.Parallel()
		var rpcCalls atomic.Int32
		mockSrv := &mockGatewayServer{
			customBatch: func(ctx context.Context, req *gatewayv1.BatchIngestRequest) (*gatewayv1.BatchIngestResponse, error) {
				if rpcCalls.Add(1) == 1 {
					return nil, status.Error(codes.Unavailable, "transient batch error")
				}
				results := make([]*gatewayv1.BatchRecordResult, len(req.Records))
				for i := range req.Records {
					results[i] = &gatewayv1.BatchRecordResult{
						Index:  int32(i),
						Status: acceptedStatus,
					}
				}
				return &gatewayv1.BatchIngestResponse{
					Success:       true,
					AcceptedCount: int32(len(req.Records)),
					Results:       results,
					TraceId:       "trace-batch-rot",
				}, nil
			},
		}
		h := startSubcutaneousGatewayHarness(t, mockSrv, func(attempt int32, authHeader string) bool {
			return authHeader == testBearer(fmt.Sprintf("rot-gw-batch-%d", attempt))
		})

		var providerCalls atomic.Int32
		client, err := clients.NewGatewayClient(
			"bufnet",
			clients.WithGRPCConn(h.conn),
			clients.WithChunkSize(2),
			clients.WithMaxRetries(3),
			clients.WithRetryDelay(1*time.Millisecond),
			clients.WithTokenProvider(func(context.Context) (string, error) {
				n := providerCalls.Add(1)
				return fmt.Sprintf("rot-gw-batch-%d", n), nil
			}),
		)
		require.NoError(t, err)
		t.Cleanup(func() { _ = client.Close() })

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		res, err := client.BatchIngest(ctx, "urn:supercargo:hub:contract:orders", makeRecords(4))
		require.NoError(t, err)
		assert.True(t, res.Success)
		assert.Equal(t, int32(4), res.AcceptedCount)
		assert.Equal(t, int32(3), providerCalls.Load())
		assert.Equal(t, int32(3), h.interceptorCalls.Load())
		assert.Equal(t, [][]string{
			{testBearer("rot-gw-batch-1")},
			{testBearer("rot-gw-batch-2")},
			{testBearer("rot-gw-batch-3")},
		}, h.recordedAuthHeaders())
	})

	t.Run("replaces pre-populated outgoing authorization metadata while preserving unrelated headers on Ingest and BatchIngest", func(t *testing.T) {
		t.Parallel()
		const freshToken = "fresh-gateway-token-1496"
		mockSrv := &mockGatewayServer{}
		h := startSubcutaneousGatewayHarness(t, mockSrv, func(_ int32, authHeader string) bool {
			return authHeader == testBearer(freshToken)
		})

		client, err := clients.NewGatewayClient(
			"bufnet",
			clients.WithGRPCConn(h.conn),
			clients.WithTokenProvider(func(context.Context) (string, error) {
				return freshToken, nil
			}),
		)
		require.NoError(t, err)
		t.Cleanup(func() { _ = client.Close() })

		callerMD := metadata.Pairs(
			"authorization", testBearer("stale-gw-1"),
			"authorization", testBearer("stale-gw-2"),
			"x-trace-id", "trace-gw-1496",
		)
		ctx, cancel := context.WithTimeout(metadata.NewOutgoingContext(context.Background(), callerMD), 5*time.Second)
		defer cancel()

		payload, err := structpb.NewStruct(map[string]any{"k": "v"})
		require.NoError(t, err)
		_, err = client.Ingest(ctx, &gatewayv1.IngestRequest{
			Urn:  "urn:supercargo:hub:contract:orders",
			Data: payload,
		})
		require.NoError(t, err)

		_, err = client.BatchIngest(ctx, "urn:supercargo:hub:contract:orders", makeRecords(1))
		require.NoError(t, err)

		assert.Equal(t, [][]string{
			{testBearer(freshToken)},
			{testBearer(freshToken)},
		}, h.recordedAuthHeaders())
		assert.Equal(t, [][]string{
			{"trace-gw-1496"},
			{"trace-gw-1496"},
		}, h.recordedTraceHeaders())
		assert.Equal(t, []string{testBearer("stale-gw-1"), testBearer("stale-gw-2")}, callerMD.Get("authorization"))
	})

	t.Run("tokenProvider status.Unavailable or empty token on attempt 1 or retry attempt 2 fails closed without retryGatewayRPC retries", func(t *testing.T) {
		t.Parallel()

		t.Run("Ingest attempt 1 status.Unavailable fails closed in 1 call", func(t *testing.T) {
			t.Parallel()
			const testCred = "gw-ingest-attempt1-secret-1496"
			mockSrv := &mockGatewayServer{}
			h := startSubcutaneousGatewayHarness(t, mockSrv, func(_ int32, _ string) bool { return true })

			var providerCalls atomic.Int32
			client, err := clients.NewGatewayClient(
				"bufnet",
				clients.WithGRPCConn(h.conn),
				clients.WithMaxRetries(3),
				clients.WithRetryDelay(1*time.Millisecond),
				clients.WithTokenProvider(func(context.Context) (string, error) {
					providerCalls.Add(1)
					return "", status.Errorf(codes.Unavailable, "oidc down for %s", testBearer(testCred))
				}),
			)
			require.NoError(t, err)
			t.Cleanup(func() { _ = client.Close() })

			payload, err := structpb.NewStruct(map[string]any{"k": "v"})
			require.NoError(t, err)
			_, err = client.Ingest(context.Background(), &gatewayv1.IngestRequest{
				Urn:  "urn:supercargo:hub:contract:orders",
				Data: payload,
			})
			require.Error(t, err)
			assert.Contains(t, err.Error(), "gateway Ingest auth failed:")
			assert.Contains(t, err.Error(), "Bearer [REDACTED]")
			assert.NotContains(t, err.Error(), testCred)
			_, hasStatus := status.FromError(err)
			assert.False(t, hasStatus)
			assert.Equal(t, int32(1), providerCalls.Load())
			assert.Equal(t, int32(0), h.interceptorCalls.Load())
		})

		t.Run("Ingest retry attempt 2 status.Unavailable fails closed and scrubs attempt 1 token", func(t *testing.T) {
			t.Parallel()
			const tok1 = "rot-gw-ingest-100"
			const tok2 = "rot-gw-ingest-10"
			mockSrv := &mockGatewayServer{
				customIngest: func(ctx context.Context, req *gatewayv1.IngestRequest) (*gatewayv1.IngestResponse, error) {
					return nil, status.Error(codes.Unavailable, "transient error")
				},
			}
			h := startSubcutaneousGatewayHarness(t, mockSrv, func(_ int32, authHeader string) bool {
				return authHeader == "Bearer "+tok1
			})

			var providerCalls atomic.Int32
			client, err := clients.NewGatewayClient(
				"bufnet",
				clients.WithGRPCConn(h.conn),
				clients.WithMaxRetries(3),
				clients.WithRetryDelay(1*time.Millisecond),
				clients.WithTokenProvider(func(context.Context) (string, error) {
					if providerCalls.Add(1) == 1 {
						return tok1, nil
					}
					return tok2, status.Errorf(codes.Unavailable, "refresh failed citing %s and Bearer %s", tok1, tok2)
				}),
			)
			require.NoError(t, err)
			t.Cleanup(func() { _ = client.Close() })

			payload, err := structpb.NewStruct(map[string]any{"k": "v"})
			require.NoError(t, err)
			_, err = client.Ingest(context.Background(), &gatewayv1.IngestRequest{
				Urn:  "urn:supercargo:hub:contract:orders",
				Data: payload,
			})
			require.Error(t, err)
			assert.Contains(t, err.Error(), "gateway Ingest auth failed:")
			assert.Contains(t, err.Error(), "Bearer [REDACTED]")
			assert.NotContains(t, err.Error(), tok1)
			assert.NotContains(t, err.Error(), tok2)
			_, hasStatus := status.FromError(err)
			assert.False(t, hasStatus)
			assert.Equal(t, int32(2), providerCalls.Load())
			assert.Equal(t, int32(1), h.interceptorCalls.Load())
		})

		t.Run("BatchIngest chunk 2 empty token fails closed immediately", func(t *testing.T) {
			t.Parallel()
			const tok1 = "rot-gw-chunk1-tok"
			mockSrv := &mockGatewayServer{}
			h := startSubcutaneousGatewayHarness(t, mockSrv, func(_ int32, authHeader string) bool {
				return authHeader == "Bearer "+tok1
			})

			var providerCalls atomic.Int32
			client, err := clients.NewGatewayClient(
				"bufnet",
				clients.WithGRPCConn(h.conn),
				clients.WithChunkSize(2),
				clients.WithMaxRetries(3),
				clients.WithTokenProvider(func(context.Context) (string, error) {
					if providerCalls.Add(1) == 1 {
						return tok1, nil
					}
					return "", nil
				}),
			)
			require.NoError(t, err)
			t.Cleanup(func() { _ = client.Close() })

			_, err = client.BatchIngest(context.Background(), "urn:supercargo:hub:contract:orders", makeRecords(4))
			require.Error(t, err)
			assert.Contains(t, err.Error(), "gateway BatchIngest auth failed:")
			assert.Contains(t, err.Error(), "token provider returned empty token")
			assert.Equal(t, int32(2), providerCalls.Load())
			assert.Equal(t, int32(1), h.interceptorCalls.Load())
		})

		t.Run("BatchIngest retry attempt 2 status.Unavailable fails closed and scrubs chunk 1 token", func(t *testing.T) {
			t.Parallel()
			const tok1 = "rot-gw-batch-100"
			const tok2 = "rot-gw-batch-10"
			var rpcCalls atomic.Int32
			mockSrv := &mockGatewayServer{
				customBatch: func(ctx context.Context, req *gatewayv1.BatchIngestRequest) (*gatewayv1.BatchIngestResponse, error) {
					if rpcCalls.Add(1) == 1 {
						results := make([]*gatewayv1.BatchRecordResult, len(req.Records))
						for i := range req.Records {
							results[i] = &gatewayv1.BatchRecordResult{
								Index:  int32(i),
								Status: acceptedStatus,
							}
						}
						return &gatewayv1.BatchIngestResponse{
							Success:       true,
							AcceptedCount: int32(len(req.Records)),
							Results:       results,
						}, nil
					}
					return nil, status.Error(codes.Unavailable, "transient batch error")
				},
			}
			h := startSubcutaneousGatewayHarness(t, mockSrv, func(_ int32, authHeader string) bool {
				return authHeader == "Bearer "+tok1
			})

			var providerCalls atomic.Int32
			client, err := clients.NewGatewayClient(
				"bufnet",
				clients.WithGRPCConn(h.conn),
				clients.WithChunkSize(2),
				clients.WithMaxRetries(3),
				clients.WithRetryDelay(1*time.Millisecond),
				clients.WithTokenProvider(func(context.Context) (string, error) {
					n := providerCalls.Add(1)
					if n <= 2 {
						return tok1, nil
					}
					return tok2, status.Errorf(codes.Unavailable, "oidc down citing %s and Bearer %s", tok1, tok2)
				}),
			)
			require.NoError(t, err)
			t.Cleanup(func() { _ = client.Close() })

			_, err = client.BatchIngest(context.Background(), "urn:supercargo:hub:contract:orders", makeRecords(4))
			require.Error(t, err)
			assert.Contains(t, err.Error(), "gateway BatchIngest auth failed:")
			assert.Contains(t, err.Error(), "Bearer [REDACTED]")
			assert.NotContains(t, err.Error(), tok1)
			assert.NotContains(t, err.Error(), tok2)
			_, hasStatus := status.FromError(err)
			assert.False(t, hasStatus)
			assert.Equal(t, int32(3), providerCalls.Load())
			assert.Equal(t, int32(2), h.interceptorCalls.Load())
		})
	})

	t.Run("dual-assertion auth: BatchIngest with tokenProvider rejects codes.Unauthenticated in 1 call with Bearer [REDACTED] and [REDACTED_PAYLOAD]", func(t *testing.T) {
		t.Parallel()
		const validCred = "valid-batch-secret-1496"
		const badCred = "bad-batch-secret-1496"
		mockSrv := &mockGatewayServer{}
		h := startSubcutaneousGatewayHarness(t, mockSrv, func(_ int32, authHeader string) bool {
			return authHeader == testBearer(validCred)
		})

		client, err := clients.NewGatewayClient(
			"bufnet",
			clients.WithGRPCConn(h.conn),
			clients.WithMaxRetries(3),
			clients.WithRetryDelay(1*time.Millisecond),
			clients.WithTokenProvider(func(context.Context) (string, error) {
				return badCred, nil
			}),
		)
		require.NoError(t, err)
		t.Cleanup(func() { _ = client.Close() })

		_, err = client.BatchIngest(context.Background(), "urn:supercargo:hub:contract:orders", makeRecords(2))
		require.Error(t, err)
		assert.Equal(t, codes.Unauthenticated, status.Code(err))
		assert.Equal(t, int32(1), h.interceptorCalls.Load())
		assert.Equal(t, int32(0), mockSrv.batchIngestCalls.Load())
		assert.Contains(t, err.Error(), "Bearer [REDACTED]")
		assert.Contains(t, err.Error(), "[REDACTED_PAYLOAD]")
		assert.NotContains(t, err.Error(), badCred)
		assert.NotContains(t, err.Error(), "sensitive-ssn-123-45-6789")
		for u := err; u != nil; u = errors.Unwrap(u) {
			assert.NotContains(t, u.Error(), badCred)
		}
	})

	t.Run("BatchIngest exhausted retries scrub overlapping rotating tokens across attempts", func(t *testing.T) {
		t.Parallel()
		const tok1 = "rot-gw-1"
		const tok2 = "rot-gw-10"
		mockSrv := &mockGatewayServer{
			customBatch: func(ctx context.Context, req *gatewayv1.BatchIngestRequest) (*gatewayv1.BatchIngestResponse, error) {
				return nil, status.Errorf(codes.Unavailable, "gateway saw %s and %s and Bearer %s", tok1, tok2, tok2)
			},
		}
		h := startSubcutaneousGatewayHarness(t, mockSrv, func(_ int32, _ string) bool { return true })

		var providerCalls atomic.Int32
		client, err := clients.NewGatewayClient(
			"bufnet",
			clients.WithGRPCConn(h.conn),
			clients.WithMaxRetries(2),
			clients.WithRetryDelay(1*time.Millisecond),
			clients.WithTokenProvider(func(context.Context) (string, error) {
				if providerCalls.Add(1) == 1 {
					return tok1, nil
				}
				return tok2, nil
			}),
		)
		require.NoError(t, err)
		t.Cleanup(func() { _ = client.Close() })

		_, err = client.BatchIngest(context.Background(), "urn:supercargo:hub:contract:orders", makeRecords(1))
		require.Error(t, err)
		assert.Equal(t, codes.Unavailable, status.Code(err))
		assert.NotContains(t, err.Error(), tok1)
		assert.NotContains(t, err.Error(), tok2)
		assert.NotContains(t, err.Error(), "[REDACTED]0")
		assert.Contains(t, err.Error(), "Bearer [REDACTED]")
	})
}
