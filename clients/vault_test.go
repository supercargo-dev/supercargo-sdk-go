package clients_test

import (
	"context"
	"encoding/base64"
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

	"github.com/supercargo-dev/supercargo-sdk-go/clients"
	vaultv1 "github.com/supercargo-dev/supercargo-sdk-go/gen/go/vault/v1"
)

type mockVaultServer struct {
	vaultv1.UnimplementedVaultServiceServer
	mu                  sync.Mutex
	tokenizeCalls       atomic.Int32
	batchCalls          atomic.Int32
	failCount           int32
	chunkSizes          []int
	overrideResp        *vaultv1.BatchTokenizeResponse
	customTokenize      func(ctx context.Context, req *vaultv1.TokenizeRequest) (*vaultv1.TokenizeResponse, error)
	customBatchTokenize func(ctx context.Context, req *vaultv1.BatchTokenizeRequest) (*vaultv1.BatchTokenizeResponse, error)
}

func mockEncryptedValues(fields []*vaultv1.EncryptFieldInput) []*vaultv1.EncryptedFieldOutput {
	if len(fields) == 0 {
		return nil
	}
	out := make([]*vaultv1.EncryptedFieldOutput, 0, len(fields))
	for _, f := range fields {
		if f == nil {
			continue
		}
		payload := base64.StdEncoding.EncodeToString([]byte("cipher:" + f.Key + ":" + f.AadField))
		out = append(out, &vaultv1.EncryptedFieldOutput{
			Key:        f.Key,
			Ciphertext: "enc:v1:" + payload,
		})
	}
	return out
}

func (m *mockVaultServer) Tokenize(ctx context.Context, req *vaultv1.TokenizeRequest) (*vaultv1.TokenizeResponse, error) {
	call := m.tokenizeCalls.Add(1)
	if m.customTokenize != nil {
		return m.customTokenize(ctx, req)
	}
	if call <= m.failCount {
		return nil, status.Error(codes.ResourceExhausted, "quota exceeded temporarily")
	}

	tokens := make(map[string]string, len(req.Cascade)*2)
	for idx, ident := range req.Cascade {
		if ident == nil {
			continue
		}
		tok := fmt.Sprintf("tok-single-%d", idx)
		if ident.Urn != "" {
			tokens[ident.Urn+":"+ident.Value] = tok
		}
		if _, exists := tokens[ident.Value]; !exists {
			tokens[ident.Value] = tok
		}
	}

	return &vaultv1.TokenizeResponse{
		Tokens:          tokens,
		IdSearchHash:    "hash-single",
		EncryptedValues: mockEncryptedValues(req.EncryptFields),
	}, nil
}

func (m *mockVaultServer) BatchTokenize(ctx context.Context, req *vaultv1.BatchTokenizeRequest) (*vaultv1.BatchTokenizeResponse, error) {
	call := m.batchCalls.Add(1)
	if m.customBatchTokenize != nil {
		return m.customBatchTokenize(ctx, req)
	}
	if m.overrideResp != nil {
		return m.overrideResp, nil
	}
	if call <= m.failCount {
		return nil, status.Error(codes.ResourceExhausted, "quota exceeded temporarily")
	}

	m.mu.Lock()
	m.chunkSizes = append(m.chunkSizes, len(req.Cascades))
	m.mu.Unlock()

	results := make([]*vaultv1.EntityCascadeResult, 0, len(req.Cascades))
	for _, c := range req.Cascades {
		tokens := make(map[string]string, len(c.Identifiers)*2)
		for idx, ident := range c.Identifiers {
			if ident == nil {
				continue
			}
			tok := fmt.Sprintf("tok-%s-%d", c.ContextId, idx)
			if ident.Urn != "" {
				tokens[ident.Urn+":"+ident.Value] = tok
			}
			if _, exists := tokens[ident.Value]; !exists {
				tokens[ident.Value] = tok
			}
		}
		results = append(results, &vaultv1.EntityCascadeResult{
			ContextId:       c.ContextId,
			Tokens:          tokens,
			IdSearchHash:    "hash-" + c.ContextId,
			EncryptedValues: mockEncryptedValues(c.EncryptFields),
		})
	}

	return &vaultv1.BatchTokenizeResponse{
		Results: results,
	}, nil
}

func startMockVaultServer(t *testing.T, srv *mockVaultServer) (*grpc.ClientConn, func()) {
	lis := bufconn.Listen(1024 * 1024)
	s := grpc.NewServer()
	vaultv1.RegisterVaultServiceServer(s, srv)

	go func() {
		_ = s.Serve(lis)
	}()

	dialer := func(context.Context, string) (net.Conn, error) {
		return lis.Dial()
	}

	conn, err := grpc.NewClient("passthrough://bufnet",
		grpc.WithContextDialer(dialer),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	require.NoError(t, err)

	return conn, func() {
		_ = conn.Close()
		s.Stop()
	}
}

func TestVaultClient_BatchTokenize_Chunking(t *testing.T) {
	mockSrv := &mockVaultServer{}
	conn, stop := startMockVaultServer(t, mockSrv)
	defer stop()

	client, err := clients.NewVaultClient(
		"bufnet",
		clients.WithGRPCConn(conn),
		clients.WithChunkSize(500),
		clients.WithMaxRetries(3),
		clients.WithRetryDelay(10*time.Millisecond),
	)
	require.NoError(t, err)
	defer client.Close()

	total := 1250
	cascades := make([]*vaultv1.EntityCascade, total)
	for i := 0; i < total; i++ {
		cascades[i] = &vaultv1.EntityCascade{
			ContextId: fmt.Sprintf("user-%d", i),
			Identifiers: []*vaultv1.EntityIdentifier{
				{
					Urn:   "urn:supercargo:hub:entity:user",
					Value: fmt.Sprintf("user-%d@example.com", i),
				},
			},
		}
	}

	ctx := context.Background()
	results, err := client.BatchTokenize(ctx, "urn:supercargo:hub:identity_domain:default", cascades)
	require.NoError(t, err)
	assert.Len(t, results, total)

	// With total=1250 and chunkSize=500, we expect 3 chunks: 500, 500, 250
	assert.Equal(t, int32(3), mockSrv.batchCalls.Load())
	assert.Equal(t, []int{500, 500, 250}, mockSrv.chunkSizes)
}

func TestVaultClient_BatchTokenize_DefaultChunkSize_250Cascades(t *testing.T) {
	mockSrv := &mockVaultServer{}
	conn, stop := startMockVaultServer(t, mockSrv)
	defer stop()

	// Initialize VaultClient without WithChunkSize to verify default chunking (100).
	client, err := clients.NewVaultClient(
		"bufnet",
		clients.WithGRPCConn(conn),
		clients.WithMaxRetries(3),
		clients.WithRetryDelay(10*time.Millisecond),
	)
	require.NoError(t, err)
	defer client.Close()

	total := 250
	cascades := make([]*vaultv1.EntityCascade, total)
	for i := 0; i < total; i++ {
		cascades[i] = &vaultv1.EntityCascade{
			ContextId: fmt.Sprintf("user-%d", i),
			Identifiers: []*vaultv1.EntityIdentifier{
				{
					Urn:   "urn:supercargo:hub:entity:user",
					Value: fmt.Sprintf("user-%d@example.com", i),
				},
			},
		}
	}

	ctx := context.Background()
	results, err := client.BatchTokenize(ctx, "urn:supercargo:hub:identity_domain:default", cascades)
	require.NoError(t, err)
	assert.Len(t, results, total)

	// With total=250 and default chunkSize=100, we expect 3 chunks: 100, 100, 50
	assert.Equal(t, int32(3), mockSrv.batchCalls.Load())
	assert.Equal(t, []int{100, 100, 50}, mockSrv.chunkSizes)
}

func TestVaultClient_BatchTokenize_RetrySuccess(t *testing.T) {
	mockSrv := &mockVaultServer{failCount: 1}
	conn, stop := startMockVaultServer(t, mockSrv)
	defer stop()

	client, err := clients.NewVaultClient(
		"bufnet",
		clients.WithGRPCConn(conn),
		clients.WithMaxRetries(3),
		clients.WithRetryDelay(10*time.Millisecond),
		clients.WithToken("vault-secret-token"),
	)
	require.NoError(t, err)
	defer client.Close()

	cascades := []*vaultv1.EntityCascade{
		{
			ContextId: "user-1",
			Identifiers: []*vaultv1.EntityIdentifier{
				{
					Urn:   "urn:supercargo:hub:entity:user",
					Value: "user-1@example.com",
				},
			},
		},
	}

	ctx := context.Background()
	results, err := client.BatchTokenize(ctx, "urn:supercargo:hub:identity_domain:default", cascades)
	require.NoError(t, err)
	assert.Len(t, results, 1)
	assert.Equal(t, "tok-user-1-0", results[0].Tokens["user-1@example.com"])
	assert.Equal(t, "tok-user-1-0", results[0].Tokens["urn:supercargo:hub:entity:user:user-1@example.com"])
	assert.Equal(t, int32(2), mockSrv.batchCalls.Load())
}

func TestVaultClient_BatchTokenize_Empty(t *testing.T) {
	mockSrv := &mockVaultServer{}
	conn, stop := startMockVaultServer(t, mockSrv)
	defer stop()

	client, err := clients.NewVaultClient("bufnet", clients.WithGRPCConn(conn))
	require.NoError(t, err)
	defer client.Close()

	results, err := client.BatchTokenize(context.Background(), "urn:supercargo:hub:identity_domain:default", nil)
	require.NoError(t, err)
	assert.Empty(t, results)
	assert.Equal(t, int32(0), mockSrv.batchCalls.Load())
}

type mockVaultServiceClient struct {
	vaultv1.VaultServiceClient
	batchTokenizeFunc func(ctx context.Context, in *vaultv1.BatchTokenizeRequest, opts ...grpc.CallOption) (*vaultv1.BatchTokenizeResponse, error)
}

func (m *mockVaultServiceClient) BatchTokenize(ctx context.Context, in *vaultv1.BatchTokenizeRequest, opts ...grpc.CallOption) (*vaultv1.BatchTokenizeResponse, error) {
	if m.batchTokenizeFunc != nil {
		return m.batchTokenizeFunc(ctx, in, opts...)
	}
	return nil, nil
}

func TestVaultClient_BatchTokenize_FailClosedAndValidation(t *testing.T) {
	tests := []struct {
		name           string
		cascades       []*vaultv1.EntityCascade
		setupMock      func() *mockVaultServer
		customStub     vaultv1.VaultServiceClient
		expectErr      bool
		expectedErrMsg string
	}{
		{
			name: "cardinality mismatch: fewer results than chunk",
			cascades: []*vaultv1.EntityCascade{
				{
					ContextId: "ctx-1",
					Identifiers: []*vaultv1.EntityIdentifier{
						{Urn: "urn:supercargo:hub:entity:email", Value: "a@example.com"},
					},
				},
				{
					ContextId: "ctx-2",
					Identifiers: []*vaultv1.EntityIdentifier{
						{Urn: "urn:supercargo:hub:entity:email", Value: "b@example.com"},
					},
				},
			},
			setupMock: func() *mockVaultServer {
				return &mockVaultServer{
					overrideResp: &vaultv1.BatchTokenizeResponse{
						Results: []*vaultv1.EntityCascadeResult{
							{
								ContextId: "ctx-1",
								Tokens:    map[string]string{"val": "tok-1"},
							},
						},
					},
				}
			},
			expectErr:      true,
			expectedErrMsg: "vault response cardinality mismatch: expected 2 results, received 1",
		},
		{
			name: "cardinality mismatch: more results than chunk",
			cascades: []*vaultv1.EntityCascade{
				{
					ContextId: "ctx-1",
					Identifiers: []*vaultv1.EntityIdentifier{
						{Urn: "urn:supercargo:hub:entity:email", Value: "a@example.com"},
					},
				},
			},
			setupMock: func() *mockVaultServer {
				return &mockVaultServer{
					overrideResp: &vaultv1.BatchTokenizeResponse{
						Results: []*vaultv1.EntityCascadeResult{
							{
								ContextId: "ctx-1",
								Tokens:    map[string]string{"val": "tok-1"},
							},
							{
								ContextId: "ctx-extra",
								Tokens:    map[string]string{"val": "tok-2"},
							},
						},
					},
				}
			},
			expectErr:      true,
			expectedErrMsg: "vault response cardinality mismatch: expected 1 results, received 2",
		},
		{
			name: "context_id mismatch between cascade and result",
			cascades: []*vaultv1.EntityCascade{
				{
					ContextId: "expected-ctx-id",
					Identifiers: []*vaultv1.EntityIdentifier{
						{Urn: "urn:supercargo:hub:entity:email", Value: "a@example.com"},
					},
				},
			},
			setupMock: func() *mockVaultServer {
				return &mockVaultServer{
					overrideResp: &vaultv1.BatchTokenizeResponse{
						Results: []*vaultv1.EntityCascadeResult{
							{
								ContextId: "mismatched-ctx-id",
								Tokens:    map[string]string{"val": "tok-1"},
							},
						},
					},
				}
			},
			expectErr:      true,
			expectedErrMsg: "vault response context_id mismatch: expected 'expected-ctx-id', got 'mismatched-ctx-id'",
		},
		{
			name: "fail-closed: cascade has identifiers but result has empty tokens map",
			cascades: []*vaultv1.EntityCascade{
				{
					ContextId: "ctx-1",
					Identifiers: []*vaultv1.EntityIdentifier{
						{Urn: "urn:supercargo:hub:entity:email", Value: "a@example.com"},
					},
				},
			},
			setupMock: func() *mockVaultServer {
				return &mockVaultServer{
					overrideResp: &vaultv1.BatchTokenizeResponse{
						Results: []*vaultv1.EntityCascadeResult{
							{
								ContextId: "ctx-1",
								Tokens:    map[string]string{},
							},
						},
					},
				}
			},
			expectErr:      true,
			expectedErrMsg: "fail-closed: vault returned empty token mapping for cascade context_id 'ctx-1'",
		},
		{
			name: "fail-closed: cascade has identifiers but result has nil tokens map",
			cascades: []*vaultv1.EntityCascade{
				{
					ContextId: "ctx-nil-tokens",
					Identifiers: []*vaultv1.EntityIdentifier{
						{Urn: "urn:supercargo:hub:entity:email", Value: "a@example.com"},
					},
				},
			},
			setupMock: func() *mockVaultServer {
				return &mockVaultServer{
					overrideResp: &vaultv1.BatchTokenizeResponse{
						Results: []*vaultv1.EntityCascadeResult{
							{
								ContextId: "ctx-nil-tokens",
								Tokens:    nil,
							},
						},
					},
				}
			},
			expectErr:      true,
			expectedErrMsg: "fail-closed: vault returned empty token mapping for cascade context_id 'ctx-nil-tokens'",
		},
		{
			name: "nil input cascade in request",
			cascades: []*vaultv1.EntityCascade{
				nil,
			},
			setupMock: func() *mockVaultServer {
				return &mockVaultServer{
					overrideResp: &vaultv1.BatchTokenizeResponse{
						Results: []*vaultv1.EntityCascadeResult{
							{
								ContextId: "ctx-any",
								Tokens:    map[string]string{"key": "tok"},
							},
						},
					},
				}
			},
			expectErr:      true,
			expectedErrMsg: "nil input cascade at index 0",
		},
		{
			name: "valid: cascade has no identifiers and result has empty tokens map",
			cascades: []*vaultv1.EntityCascade{
				{
					ContextId:   "ctx-empty-identifiers",
					Identifiers: []*vaultv1.EntityIdentifier{},
				},
			},
			setupMock: func() *mockVaultServer {
				return &mockVaultServer{
					overrideResp: &vaultv1.BatchTokenizeResponse{
						Results: []*vaultv1.EntityCascadeResult{
							{
								ContextId: "ctx-empty-identifiers",
								Tokens:    map[string]string{},
							},
						},
					},
				}
			},
			expectErr: false,
		},
		{
			name: "nil response from server",
			cascades: []*vaultv1.EntityCascade{
				{
					ContextId: "ctx-1",
					Identifiers: []*vaultv1.EntityIdentifier{
						{Urn: "urn:supercargo:hub:entity:email", Value: "a@example.com"},
					},
				},
			},
			customStub: &mockVaultServiceClient{
				batchTokenizeFunc: func(ctx context.Context, in *vaultv1.BatchTokenizeRequest, opts ...grpc.CallOption) (*vaultv1.BatchTokenizeResponse, error) {
					return nil, nil
				},
			},
			expectErr:      true,
			expectedErrMsg: "received nil response from vault service",
		},
		{
			name: "nil cascade result item in results slice",
			cascades: []*vaultv1.EntityCascade{
				{
					ContextId: "ctx-1",
					Identifiers: []*vaultv1.EntityIdentifier{
						{Urn: "urn:supercargo:hub:entity:email", Value: "a@example.com"},
					},
				},
			},
			customStub: &mockVaultServiceClient{
				batchTokenizeFunc: func(ctx context.Context, in *vaultv1.BatchTokenizeRequest, opts ...grpc.CallOption) (*vaultv1.BatchTokenizeResponse, error) {
					return &vaultv1.BatchTokenizeResponse{
						Results: []*vaultv1.EntityCascadeResult{nil},
					}, nil
				},
			},
			expectErr:      true,
			expectedErrMsg: "nil cascade result at index 0",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var client *clients.VaultClient
			var mockSrv *mockVaultServer
			var stop func()
			if tt.customStub != nil {
				c, err := clients.NewVaultClient(
					"stub",
					clients.WithVaultStub(tt.customStub),
					clients.WithMaxRetries(3),
					clients.WithRetryDelay(5*time.Millisecond),
				)
				require.NoError(t, err)
				client = c
				stop = func() {}
			} else {
				mockSrv = tt.setupMock()
				conn, s := startMockVaultServer(t, mockSrv)
				stop = s
				c, err := clients.NewVaultClient(
					"bufnet",
					clients.WithGRPCConn(conn),
					clients.WithMaxRetries(3),
					clients.WithRetryDelay(5*time.Millisecond),
				)
				require.NoError(t, err)
				client = c
			}
			defer stop()
			defer client.Close()

			results, err := client.BatchTokenize(context.Background(), "urn:supercargo:hub:identity_domain:default", tt.cascades)
			if tt.expectErr {
				require.Error(t, err)
				assert.True(t, errors.Is(err, clients.ErrSystemUnavailable), "expected error to wrap ErrSystemUnavailable, got: %v", err)
				assert.Contains(t, err.Error(), tt.expectedErrMsg)
				assert.Nil(t, results)
				if mockSrv != nil {
					assert.Equal(t, int32(1), mockSrv.batchCalls.Load())
				}
			} else {
				require.NoError(t, err)
				assert.Len(t, results, len(tt.cascades))
			}
		})
	}
}

func startSubcutaneousVaultServer(t *testing.T, srv *mockVaultServer, expectedToken string) (*grpc.ClientConn, *atomic.Int32) {
	t.Helper()
	lis := bufconn.Listen(1024 * 1024)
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

	s := grpc.NewServer(grpc.UnaryInterceptor(authInterceptor))
	vaultv1.RegisterVaultServiceServer(s, srv)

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

	return conn, &interceptorCalls
}

func TestVaultClient_Subcutaneous_DualAuthAndRedaction(t *testing.T) {
	t.Parallel()
	const validAuthFixture = "super-valid-vault-token-905"
	const invalidAuthFixture = "bad-vault-token-905"

	t.Run("authenticated multi-identifier cascade with canonical 64-char hex HMAC tokens succeeds", func(t *testing.T) {
		t.Parallel()
		hexTok1 := strings.Repeat("a1", 32)
		hexTok2 := strings.Repeat("b2", 32)
		hexTok3 := strings.Repeat("c3", 32)
		mockSrv := &mockVaultServer{
			overrideResp: &vaultv1.BatchTokenizeResponse{
				Results: []*vaultv1.EntityCascadeResult{
					{
						ContextId: "ctx-hex-1",
						Tokens: map[string]string{
							"urn:supercargo:hub:entity:email:alice@example.com": hexTok1,
							"alice@example.com":                         hexTok1,
							"urn:supercargo:hub:entity:ssn:123-45-6789": hexTok2,
							"123-45-6789":                               hexTok2,
							"urn:supercargo:hub:entity:phone:+15550199": hexTok3,
							"+15550199":                                 hexTok3,
						},
					},
				},
			},
		}
		conn, interceptorCalls := startSubcutaneousVaultServer(t, mockSrv, validAuthFixture)

		client, err := clients.NewVaultClient(
			"bufnet",
			clients.WithGRPCConn(conn),
			clients.WithToken(validAuthFixture),
			clients.WithMaxRetries(3),
			clients.WithRetryDelay(5*time.Millisecond),
		)
		require.NoError(t, err)
		t.Cleanup(func() { _ = client.Close() })

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		results, err := client.BatchTokenize(ctx, "urn:supercargo:hub:identity_domain:default", []*vaultv1.EntityCascade{
			{
				ContextId: "ctx-hex-1",
				Identifiers: []*vaultv1.EntityIdentifier{
					{Urn: "urn:supercargo:hub:entity:email", Value: "alice@example.com"},
					{Urn: "urn:supercargo:hub:entity:ssn", Value: "123-45-6789"},
					{Urn: "urn:supercargo:hub:entity:phone", Value: "+15550199"},
				},
			},
		})
		require.NoError(t, err)
		require.Len(t, results, 1)
		assert.Equal(t, int32(1), interceptorCalls.Load())
		assert.Equal(t, int32(1), mockSrv.batchCalls.Load())
		assert.Equal(t, hexTok1, results[0].Tokens["urn:supercargo:hub:entity:email:alice@example.com"])
	})

	t.Run("unauthenticated request fails closed in 1 call and redacts Bearer secret", func(t *testing.T) {
		t.Parallel()
		mockSrv := &mockVaultServer{}
		conn, interceptorCalls := startSubcutaneousVaultServer(t, mockSrv, validAuthFixture)

		client, err := clients.NewVaultClient(
			"bufnet",
			clients.WithGRPCConn(conn),
			clients.WithToken(invalidAuthFixture),
			clients.WithMaxRetries(3),
			clients.WithRetryDelay(5*time.Millisecond),
		)
		require.NoError(t, err)
		t.Cleanup(func() { _ = client.Close() })

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		_, err = client.BatchTokenize(ctx, "urn:supercargo:hub:identity_domain:default", []*vaultv1.EntityCascade{
			{
				ContextId: "ctx-unauth",
				Identifiers: []*vaultv1.EntityIdentifier{
					{Urn: "urn:supercargo:hub:entity:email", Value: "alice@example.com"},
				},
			},
		})
		require.Error(t, err)
		st, ok := status.FromError(err)
		require.True(t, ok, "expected gRPC status error, got: %v", err)
		assert.Equal(t, codes.Unauthenticated, st.Code())
		assert.Equal(t, int32(1), interceptorCalls.Load(), "codes.Unauthenticated must not be retried")
		assert.Equal(t, int32(0), mockSrv.batchCalls.Load())
		assert.Contains(t, err.Error(), "Bearer [REDACTED]")
		assert.NotContains(t, err.Error(), invalidAuthFixture)
		for unwrapped := err; unwrapped != nil; unwrapped = errors.Unwrap(unwrapped) {
			assert.NotContains(t, unwrapped.Error(), invalidAuthFixture)
		}
	})

	t.Run("missing auth metadata fails closed with codes.Unauthenticated in 1 call", func(t *testing.T) {
		t.Parallel()
		mockSrv := &mockVaultServer{}
		conn, interceptorCalls := startSubcutaneousVaultServer(t, mockSrv, validAuthFixture)

		client, err := clients.NewVaultClient(
			"bufnet",
			clients.WithGRPCConn(conn),
			clients.WithMaxRetries(3),
			clients.WithRetryDelay(5*time.Millisecond),
		)
		require.NoError(t, err)
		t.Cleanup(func() { _ = client.Close() })

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		_, err = client.BatchTokenize(ctx, "urn:supercargo:hub:identity_domain:default", []*vaultv1.EntityCascade{
			{
				ContextId: "ctx-no-auth",
				Identifiers: []*vaultv1.EntityIdentifier{
					{Urn: "urn:supercargo:hub:entity:email", Value: "alice@example.com"},
				},
			},
		})
		require.Error(t, err)
		st, ok := status.FromError(err)
		require.True(t, ok)
		assert.Equal(t, codes.Unauthenticated, st.Code())
		assert.Equal(t, int32(1), interceptorCalls.Load())
	})

	t.Run("tokenProvider error redacts Bearer secret and preserves context sentinel without leaking secret in %w chain", func(t *testing.T) {
		t.Parallel()
		const providerAuthFixture = "provider-leak-fixture-905"
		mockSrv := &mockVaultServer{}
		conn, interceptorCalls := startSubcutaneousVaultServer(t, mockSrv, validAuthFixture)

		client, err := clients.NewVaultClient(
			"bufnet",
			clients.WithGRPCConn(conn),
			clients.WithTokenProvider(func(ctx context.Context) (string, error) {
				return "", fmt.Errorf("oauth refresh failed for Bearer %s: %w", providerAuthFixture, context.DeadlineExceeded)
			}),
		)
		require.NoError(t, err)
		t.Cleanup(func() { _ = client.Close() })

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		_, err = client.BatchTokenize(ctx, "urn:supercargo:hub:identity_domain:default", []*vaultv1.EntityCascade{
			{
				ContextId: "ctx-provider-err",
				Identifiers: []*vaultv1.EntityIdentifier{
					{Urn: "urn:supercargo:hub:entity:email", Value: "alice@example.com"},
				},
			},
		})
		require.Error(t, err)
		assert.Equal(t, int32(0), interceptorCalls.Load())
		assert.True(t, errors.Is(err, context.DeadlineExceeded), "expected context.DeadlineExceeded to be preserved")
		assert.Contains(t, err.Error(), "Bearer [REDACTED]")
		assert.NotContains(t, err.Error(), providerAuthFixture)
		for unwrapped := err; unwrapped != nil; unwrapped = errors.Unwrap(unwrapped) {
			assert.NotContains(t, unwrapped.Error(), providerAuthFixture)
		}
	})
}

func TestVaultClient_Subcutaneous_PerIdentifierFailClosed(t *testing.T) {
	t.Parallel()
	const validAuthFixture = "valid-vault-token-905"

	tests := []struct {
		name           string
		cascades       []*vaultv1.EntityCascade
		tokens         map[string]string
		expectErr      bool
		expectedSubstr string
		forbiddenPII   []string
	}{
		{
			name: "partial token map: 2 identifiers requested and 1 omitted fails closed without retry",
			cascades: []*vaultv1.EntityCascade{
				{
					ContextId: "ctx-partial",
					Identifiers: []*vaultv1.EntityIdentifier{
						{Urn: "urn:supercargo:hub:entity:email", Value: "alice@example.com"},
						{Urn: "urn:supercargo:hub:entity:ssn", Value: "123-45-6789"},
					},
				},
			},
			tokens: map[string]string{
				"urn:supercargo:hub:entity:email:alice@example.com": "tok-email-1",
				"alice@example.com": "tok-email-1",
			},
			expectErr:      true,
			expectedSubstr: "[MASKED]",
			forbiddenPII:   []string{"alice@example.com", "123-45-6789"},
		},
		{
			name: "empty string token fails closed",
			cascades: []*vaultv1.EntityCascade{
				{
					ContextId: "ctx-empty-tok",
					Identifiers: []*vaultv1.EntityIdentifier{
						{Urn: "urn:supercargo:hub:entity:email", Value: "secret-alice@example.com"},
					},
				},
			},
			tokens: map[string]string{
				"urn:supercargo:hub:entity:email:secret-alice@example.com": "",
			},
			expectErr:      true,
			expectedSubstr: "[MASKED]",
			forbiddenPII:   []string{"secret-alice@example.com"},
		},
		{
			name: "whitespace-only token fails closed",
			cascades: []*vaultv1.EntityCascade{
				{
					ContextId: "ctx-ws-tok",
					Identifiers: []*vaultv1.EntityIdentifier{
						{Urn: "urn:supercargo:hub:entity:email", Value: "secret-bob@example.com"},
					},
				},
			},
			tokens: map[string]string{
				"urn:supercargo:hub:entity:email:secret-bob@example.com": "   \t",
			},
			expectErr:      true,
			expectedSubstr: "[MASKED]",
			forbiddenPII:   []string{"secret-bob@example.com"},
		},
		{
			name: "control-char NUL token fails closed",
			cascades: []*vaultv1.EntityCascade{
				{
					ContextId: "ctx-ctrl-nul",
					Identifiers: []*vaultv1.EntityIdentifier{
						{Urn: "urn:supercargo:hub:entity:email", Value: "secret-carol@example.com"},
					},
				},
			},
			tokens: map[string]string{
				"urn:supercargo:hub:entity:email:secret-carol@example.com": "tok\x00bad",
			},
			expectErr:      true,
			expectedSubstr: "[MASKED]",
			forbiddenPII:   []string{"secret-carol@example.com"},
		},
		{
			name: "control-char DEL token fails closed",
			cascades: []*vaultv1.EntityCascade{
				{
					ContextId: "ctx-ctrl-del",
					Identifiers: []*vaultv1.EntityIdentifier{
						{Urn: "urn:supercargo:hub:entity:email", Value: "secret-dave@example.com"},
					},
				},
			},
			tokens: map[string]string{
				"urn:supercargo:hub:entity:email:secret-dave@example.com": "tok\x7fbad",
			},
			expectErr:      true,
			expectedSubstr: "[MASKED]",
			forbiddenPII:   []string{"secret-dave@example.com"},
		},
		{
			name: "multi-URN same-cleartext partial omission fails closed instead of falling back to bare value",
			cascades: []*vaultv1.EntityCascade{
				{
					ContextId: "ctx-multi-urn",
					Identifiers: []*vaultv1.EntityIdentifier{
						{Urn: "urn:supercargo:hub:entity:primary", Value: "pii-100-secret"},
						{Urn: "urn:supercargo:hub:entity:secondary", Value: "pii-100-secret"},
					},
				},
			},
			tokens: map[string]string{
				"urn:supercargo:hub:entity:primary:pii-100-secret": "tok-primary",
				"pii-100-secret": "tok-primary",
			},
			expectErr:      true,
			expectedSubstr: "[MASKED]",
			forbiddenPII:   []string{"pii-100-secret"},
		},
		{
			name: "empty composite shadows bare value and fails closed",
			cascades: []*vaultv1.EntityCascade{
				{
					ContextId: "ctx-shadow",
					Identifiers: []*vaultv1.EntityIdentifier{
						{Urn: "urn:supercargo:hub:entity:primary", Value: "pii-200-secret"},
					},
				},
			},
			tokens: map[string]string{
				"urn:supercargo:hub:entity:primary:pii-200-secret": "",
				"pii-200-secret": "tok-bare",
			},
			expectErr:      true,
			expectedSubstr: "[MASKED]",
			forbiddenPII:   []string{"pii-200-secret"},
		},
		{
			name: "nil identifier in cascade fails closed without panic",
			cascades: []*vaultv1.EntityCascade{
				{
					ContextId: "ctx-nil-ident",
					Identifiers: []*vaultv1.EntityIdentifier{
						{Urn: "urn:supercargo:hub:entity:email", Value: "valid@example.com"},
						nil,
					},
				},
			},
			tokens: map[string]string{
				"urn:supercargo:hub:entity:email:valid@example.com": "tok-valid",
				"valid@example.com": "tok-valid",
			},
			expectErr:      true,
			expectedSubstr: "[MASKED]",
			forbiddenPII:   []string{"valid@example.com"},
		},
		{
			name: "blank identifier value fails closed without echoing PII",
			cascades: []*vaultv1.EntityCascade{
				{
					ContextId: "ctx-blank-val",
					Identifiers: []*vaultv1.EntityIdentifier{
						{Urn: "urn:supercargo:hub:entity:email", Value: "valid@example.com"},
						{Urn: "urn:supercargo:hub:entity:ssn", Value: "   \t"},
					},
				},
			},
			tokens: map[string]string{
				"urn:supercargo:hub:entity:email:valid@example.com": "tok-valid",
				"valid@example.com": "tok-valid",
			},
			expectErr:      true,
			expectedSubstr: "[MASKED]",
			forbiddenPII:   []string{"valid@example.com"},
		},
		{
			name: "valid: bare-keyed mock response with colon in another bare value does not false-positive",
			cascades: []*vaultv1.EntityCascade{
				{
					ContextId: "ctx-bare-colon",
					Identifiers: []*vaultv1.EntityIdentifier{
						{Urn: "urn:supercargo:hub:entity:primary", Value: "100"},
						{Urn: "", Value: "foo:100"},
					},
				},
			},
			tokens: map[string]string{
				"100":     "tok_bare_1",
				"foo:100": "hmac_bare_2",
			},
			expectErr: false,
		},
		{
			name: "valid: duplicate identifiers in cascade succeed",
			cascades: []*vaultv1.EntityCascade{
				{
					ContextId: "ctx-dup",
					Identifiers: []*vaultv1.EntityIdentifier{
						{Urn: "urn:supercargo:hub:entity:email", Value: "dup@example.com"},
						{Urn: "urn:supercargo:hub:entity:email", Value: "dup@example.com"},
					},
				},
			},
			tokens: map[string]string{
				"urn:supercargo:hub:entity:email:dup@example.com": "tok_dup_1",
				"dup@example.com": "tok_dup_1",
			},
			expectErr: false,
		},
		{
			name: "valid: empty cascade.Identifiers remains valid with empty token map",
			cascades: []*vaultv1.EntityCascade{
				{
					ContextId:   "ctx-zero-idents",
					Identifiers: []*vaultv1.EntityIdentifier{},
				},
			},
			tokens:    map[string]string{},
			expectErr: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			mockSrv := &mockVaultServer{
				overrideResp: &vaultv1.BatchTokenizeResponse{
					Results: []*vaultv1.EntityCascadeResult{
						{
							ContextId: tt.cascades[0].ContextId,
							Tokens:    tt.tokens,
						},
					},
				},
			}
			conn, interceptorCalls := startSubcutaneousVaultServer(t, mockSrv, validAuthFixture)

			client, err := clients.NewVaultClient(
				"bufnet",
				clients.WithGRPCConn(conn),
				clients.WithToken(validAuthFixture),
				clients.WithMaxRetries(3),
				clients.WithRetryDelay(5*time.Millisecond),
			)
			require.NoError(t, err)
			t.Cleanup(func() { _ = client.Close() })

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			results, err := client.BatchTokenize(ctx, "urn:supercargo:hub:identity_domain:default", tt.cascades)
			if tt.expectErr {
				require.Error(t, err)
				assert.True(t, errors.Is(err, clients.ErrSystemUnavailable), "expected ErrSystemUnavailable, got: %v", err)
				assert.Contains(t, err.Error(), tt.expectedSubstr)
				assert.Contains(t, err.Error(), "remediation:")
				for _, pii := range tt.forbiddenPII {
					assert.NotContains(t, err.Error(), pii, "raw PII must never appear in error messages")
				}
				assert.Nil(t, results)
				assert.Equal(t, int32(1), interceptorCalls.Load(), "fail-closed validation error must not retry")
				assert.Equal(t, int32(1), mockSrv.batchCalls.Load(), "fail-closed validation error must not retry")
			} else {
				require.NoError(t, err)
				assert.Len(t, results, len(tt.cascades))
				assert.Equal(t, int32(1), interceptorCalls.Load())
			}
		})
	}
}

type subcutaneousVaultHarness struct {
	conn             *grpc.ClientConn
	interceptorCalls *atomic.Int32
	mu               sync.Mutex
	authHeaders      [][]string
	traceHeaders     [][]string
}

func (h *subcutaneousVaultHarness) recordedAuthHeaders() [][]string {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([][]string, len(h.authHeaders))
	for i, vals := range h.authHeaders {
		out[i] = append([]string(nil), vals...)
	}
	return out
}

func (h *subcutaneousVaultHarness) recordedTraceHeaders() [][]string {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([][]string, len(h.traceHeaders))
	for i, vals := range h.traceHeaders {
		out[i] = append([]string(nil), vals...)
	}
	return out
}

func startSubcutaneousVaultHarness(t *testing.T, srv *mockVaultServer, validateAuth func(attempt int32, authHeader string) bool) *subcutaneousVaultHarness {
	t.Helper()
	lis := bufconn.Listen(1024 * 1024)
	h := &subcutaneousVaultHarness{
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

	s := grpc.NewServer(grpc.UnaryInterceptor(authInterceptor))
	vaultv1.RegisterVaultServiceServer(s, srv)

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

func TestVaultClient_NewDialErrorRedaction(t *testing.T) {
	t.Parallel()
	const dialCred = "vault-dial-secret-token-1496"

	client, err := clients.NewVaultClient(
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

func TestVaultClient_Subcutaneous_PerAttemptAuthRefreshAndRedaction(t *testing.T) {
	t.Parallel()

	makeCascades := func(n int) []*vaultv1.EntityCascade {
		cascades := make([]*vaultv1.EntityCascade, n)
		for i := range cascades {
			cascades[i] = &vaultv1.EntityCascade{
				ContextId: fmt.Sprintf("ctx-%d", i),
				Identifiers: []*vaultv1.EntityIdentifier{
					{Urn: "urn:supercargo:hub:entity:email", Value: fmt.Sprintf("u%d@example.com", i)},
				},
			}
		}
		return cascades
	}

	t.Run("rotating tokenProvider refreshes across UNAVAILABLE retries and multi-chunk BatchTokenize", func(t *testing.T) {
		t.Parallel()
		var rpcCalls atomic.Int32
		mockSrv := &mockVaultServer{
			customBatchTokenize: func(ctx context.Context, req *vaultv1.BatchTokenizeRequest) (*vaultv1.BatchTokenizeResponse, error) {
				if rpcCalls.Add(1) == 1 {
					return nil, status.Error(codes.Unavailable, "vault temporarily unavailable")
				}
				results := make([]*vaultv1.EntityCascadeResult, len(req.Cascades))
				for i, c := range req.Cascades {
					results[i] = &vaultv1.EntityCascadeResult{
						ContextId: c.ContextId,
						Tokens: map[string]string{
							c.Identifiers[0].Urn + ":" + c.Identifiers[0].Value: "tok-" + c.ContextId,
						},
					}
				}
				return &vaultv1.BatchTokenizeResponse{Results: results}, nil
			},
		}

		h := startSubcutaneousVaultHarness(t, mockSrv, func(attempt int32, authHeader string) bool {
			return authHeader == testBearer(fmt.Sprintf("rot-vault-tok-%d", attempt))
		})

		var tokenCalls atomic.Int32
		client, err := clients.NewVaultClient(
			"bufnet",
			clients.WithGRPCConn(h.conn),
			clients.WithChunkSize(2),
			clients.WithMaxRetries(3),
			clients.WithRetryDelay(1*time.Millisecond),
			clients.WithTokenProvider(func(context.Context) (string, error) {
				n := tokenCalls.Add(1)
				return fmt.Sprintf("rot-vault-tok-%d", n), nil
			}),
		)
		require.NoError(t, err)
		t.Cleanup(func() { _ = client.Close() })

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		results, err := client.BatchTokenize(ctx, "urn:supercargo:hub:identity_domain:default", makeCascades(4))
		require.NoError(t, err)
		assert.Len(t, results, 4)
		assert.Equal(t, int32(3), tokenCalls.Load())
		assert.Equal(t, int32(3), h.interceptorCalls.Load())
		assert.Equal(t, [][]string{
			{testBearer("rot-vault-tok-1")},
			{testBearer("rot-vault-tok-2")},
			{testBearer("rot-vault-tok-3")},
		}, h.recordedAuthHeaders())
	})

	t.Run("replaces pre-populated outgoing authorization metadata while preserving unrelated headers", func(t *testing.T) {
		t.Parallel()
		const freshToken = "fresh-vault-token-1496"
		mockSrv := &mockVaultServer{}
		h := startSubcutaneousVaultHarness(t, mockSrv, func(_ int32, authHeader string) bool {
			return authHeader == testBearer(freshToken)
		})

		client, err := clients.NewVaultClient(
			"bufnet",
			clients.WithGRPCConn(h.conn),
			clients.WithTokenProvider(func(context.Context) (string, error) {
				return freshToken, nil
			}),
		)
		require.NoError(t, err)
		t.Cleanup(func() { _ = client.Close() })

		callerMD := metadata.Pairs(
			"authorization", testBearer("stale-vault-1"),
			"authorization", testBearer("stale-vault-2"),
			"x-trace-id", "trace-vault-1496",
		)
		ctx, cancel := context.WithTimeout(metadata.NewOutgoingContext(context.Background(), callerMD), 5*time.Second)
		defer cancel()

		results, err := client.BatchTokenize(ctx, "urn:supercargo:hub:identity_domain:default", makeCascades(1))
		require.NoError(t, err)
		require.Len(t, results, 1)
		assert.Equal(t, [][]string{{testBearer(freshToken)}}, h.recordedAuthHeaders())
		assert.Equal(t, [][]string{{"trace-vault-1496"}}, h.recordedTraceHeaders())
		assert.Equal(t, []string{testBearer("stale-vault-1"), testBearer("stale-vault-2")}, callerMD.Get("authorization"))
	})

	t.Run("tokenProvider status.Unavailable or empty token on retry or chunk 2 fails closed without retrying and scrubs prior tokens", func(t *testing.T) {
		t.Parallel()

		t.Run("status.Unavailable on retry attempt 2 fails closed and scrubs attempt 1 token", func(t *testing.T) {
			t.Parallel()
			const tok1 = "rot-vault-100"
			const tok2 = "rot-vault-10"
			mockSrv := &mockVaultServer{
				customBatchTokenize: func(ctx context.Context, req *vaultv1.BatchTokenizeRequest) (*vaultv1.BatchTokenizeResponse, error) {
					return nil, status.Error(codes.Unavailable, "transient vault error")
				},
			}
			h := startSubcutaneousVaultHarness(t, mockSrv, func(_ int32, authHeader string) bool {
				return authHeader == "Bearer "+tok1
			})

			var providerCalls atomic.Int32
			client, err := clients.NewVaultClient(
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

			_, err = client.BatchTokenize(context.Background(), "urn:supercargo:hub:identity_domain:default", makeCascades(1))
			require.Error(t, err)
			assert.Equal(t, int32(2), providerCalls.Load())
			assert.Equal(t, int32(1), h.interceptorCalls.Load())
			_, hasStatus := status.FromError(err)
			assert.False(t, hasStatus)
			assert.Contains(t, err.Error(), "Bearer [REDACTED]")
			assert.NotContains(t, err.Error(), tok1)
			assert.NotContains(t, err.Error(), tok2)
		})

		t.Run("empty token on chunk 2 fails closed immediately", func(t *testing.T) {
			t.Parallel()
			const tok1 = "rot-vault-chunk1-tok"
			mockSrv := &mockVaultServer{}
			h := startSubcutaneousVaultHarness(t, mockSrv, func(_ int32, authHeader string) bool {
				return authHeader == "Bearer "+tok1
			})

			var providerCalls atomic.Int32
			client, err := clients.NewVaultClient(
				"bufnet",
				clients.WithGRPCConn(h.conn),
				clients.WithChunkSize(2),
				clients.WithMaxRetries(3),
				clients.WithTokenProvider(func(context.Context) (string, error) {
					if providerCalls.Add(1) == 1 {
						return tok1, nil
					}
					return "   ", nil
				}),
			)
			require.NoError(t, err)
			t.Cleanup(func() { _ = client.Close() })

			_, err = client.BatchTokenize(context.Background(), "urn:supercargo:hub:identity_domain:default", makeCascades(4))
			require.Error(t, err)
			assert.Contains(t, err.Error(), "token provider returned empty token")
			assert.Equal(t, int32(2), providerCalls.Load())
			assert.Equal(t, int32(1), h.interceptorCalls.Load())
		})

		t.Run("exhausted retries scrub overlapping rotating tokens and preserve status code", func(t *testing.T) {
			t.Parallel()
			const tok1 = "rot-vault-1"
			const tok2 = "rot-vault-10"
			mockSrv := &mockVaultServer{
				customBatchTokenize: func(ctx context.Context, req *vaultv1.BatchTokenizeRequest) (*vaultv1.BatchTokenizeResponse, error) {
					return nil, status.Errorf(codes.Unavailable, "vault saw %s and %s and Bearer %s", tok1, tok2, tok2)
				},
			}
			h := startSubcutaneousVaultHarness(t, mockSrv, func(_ int32, _ string) bool { return true })

			var providerCalls atomic.Int32
			client, err := clients.NewVaultClient(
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

			_, err = client.BatchTokenize(context.Background(), "urn:supercargo:hub:identity_domain:default", makeCascades(1))
			require.Error(t, err)
			assert.Equal(t, codes.Unavailable, status.Code(err))
			assert.NotContains(t, err.Error(), tok1)
			assert.NotContains(t, err.Error(), tok2)
			assert.NotContains(t, err.Error(), "[REDACTED]0")
			assert.Contains(t, err.Error(), "Bearer [REDACTED]")
		})

		t.Run("context deadline during retry backoff preserves context.DeadlineExceeded and scrubs token", func(t *testing.T) {
			t.Parallel()
			const rotTok = "vault-backoff-secret-1496"
			mockSrv := &mockVaultServer{
				customBatchTokenize: func(ctx context.Context, req *vaultv1.BatchTokenizeRequest) (*vaultv1.BatchTokenizeResponse, error) {
					return nil, status.Error(codes.Unavailable, "transient")
				},
			}
			h := startSubcutaneousVaultHarness(t, mockSrv, func(_ int32, authHeader string) bool {
				return authHeader == "Bearer "+rotTok
			})

			client, err := clients.NewVaultClient(
				"bufnet",
				clients.WithGRPCConn(h.conn),
				clients.WithMaxRetries(3),
				clients.WithRetryDelay(5*time.Second),
				clients.WithTimeout(5*time.Second),
				clients.WithTokenProvider(func(context.Context) (string, error) {
					return rotTok, nil
				}),
			)
			require.NoError(t, err)
			t.Cleanup(func() { _ = client.Close() })

			ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
			defer cancel()

			_, err = client.BatchTokenize(ctx, "urn:supercargo:hub:identity_domain:default", makeCascades(1))
			require.Error(t, err)
			assert.True(t, errors.Is(err, context.DeadlineExceeded))
			assert.NotContains(t, err.Error(), rotTok)
		})

		t.Run("ErrSystemUnavailable from validation scrubs rotating tokens and Bearer values in identityDomainURN and ContextId", func(t *testing.T) {
			t.Parallel()
			const tok1 = "rot-vault-val-1"
			const tok2 = "rot-vault-val-10"
			var rpcCalls atomic.Int32
			mockSrv := &mockVaultServer{
				customBatchTokenize: func(ctx context.Context, req *vaultv1.BatchTokenizeRequest) (*vaultv1.BatchTokenizeResponse, error) {
					if rpcCalls.Add(1) == 1 {
						return nil, status.Error(codes.Unavailable, "transient vault error")
					}
					return &vaultv1.BatchTokenizeResponse{
						Results: []*vaultv1.EntityCascadeResult{
							{
								ContextId: req.Cascades[0].ContextId,
								Tokens: map[string]string{
									"other:key": "tok-unrelated",
								},
							},
						},
					}, nil
				},
			}
			h := startSubcutaneousVaultHarness(t, mockSrv, func(attempt int32, authHeader string) bool {
				if attempt == 1 {
					return authHeader == testBearer(tok1)
				}
				return authHeader == testBearer(tok2)
			})

			var providerCalls atomic.Int32
			client, err := clients.NewVaultClient(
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

			cascades := []*vaultv1.EntityCascade{
				{
					ContextId: "ctx-" + tok1 + "-" + testBearer(tok2),
					Identifiers: []*vaultv1.EntityIdentifier{
						{Urn: "urn:supercargo:hub:entity:email", Value: "u0@example.com"},
					},
				},
			}
			domainURN := "urn:supercargo:hub:identity_domain:" + testBearer(tok2)
			_, err = client.BatchTokenize(context.Background(), domainURN, cascades)
			require.Error(t, err)
			assert.True(t, errors.Is(err, clients.ErrSystemUnavailable))
			assert.Contains(t, err.Error(), "Bearer [REDACTED]")
			assert.NotContains(t, err.Error(), tok1)
			assert.NotContains(t, err.Error(), tok2)
			assert.NotContains(t, err.Error(), "[REDACTED]0")
		})
	})
}

func TestVaultClient_Subcutaneous_TokenizeAndBatchEncryptFields(t *testing.T) {
	t.Parallel()
	const validAuthFixture = "valid-vault-token-1640"
	const invalidAuthFixture = "bad-vault-token-1640"
	const domainURN = "urn:supercargo:hub:identity_domain:default"

	t.Run("Tokenize with EncryptFields succeeds and maps EncryptedValues by Key", func(t *testing.T) {
		t.Parallel()
		mockSrv := &mockVaultServer{}
		conn, interceptorCalls := startSubcutaneousVaultServer(t, mockSrv, validAuthFixture)

		client, err := clients.NewVaultClient(
			"bufnet",
			clients.WithGRPCConn(conn),
			clients.WithToken(validAuthFixture),
			clients.WithMaxRetries(3),
			clients.WithRetryDelay(5*time.Millisecond),
		)
		require.NoError(t, err)
		t.Cleanup(func() { _ = client.Close() })

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		res, err := client.Tokenize(
			ctx,
			domainURN,
			[]*vaultv1.EntityIdentifier{
				{Urn: "urn:supercargo:hub:entity:email", Value: "alice@example.com"},
			},
			clients.EncryptFieldInput{
				Key:       "full_name",
				AADField:  "full_name",
				Plaintext: "Alice Example",
			},
			clients.EncryptFieldInput{
				Key:       "notes",
				AADField:  "notes",
				Plaintext: "VIP customer",
			},
		)
		require.NoError(t, err)
		require.NotNil(t, res)
		assert.Equal(t, int32(1), interceptorCalls.Load())
		assert.Equal(t, int32(1), mockSrv.tokenizeCalls.Load())
		assert.Equal(t, "tok-single-0", res.Tokens["urn:supercargo:hub:entity:email:alice@example.com"])
		assert.Equal(t, "hash-single", res.IDSearchHash)
		require.Len(t, res.EncryptedValues, 2)
		assert.Equal(t, "enc:v1:"+base64.StdEncoding.EncodeToString([]byte("cipher:full_name:full_name")), res.EncryptedValues["full_name"])
		assert.Equal(t, "enc:v1:"+base64.StdEncoding.EncodeToString([]byte("cipher:notes:notes")), res.EncryptedValues["notes"])
	})

	t.Run("BatchTokenize with EncryptFields returns validated EncryptedValues via EncryptedValuesMap", func(t *testing.T) {
		t.Parallel()
		mockSrv := &mockVaultServer{}
		conn, interceptorCalls := startSubcutaneousVaultServer(t, mockSrv, validAuthFixture)

		client, err := clients.NewVaultClient(
			"bufnet",
			clients.WithGRPCConn(conn),
			clients.WithToken(validAuthFixture),
			clients.WithMaxRetries(3),
			clients.WithRetryDelay(5*time.Millisecond),
		)
		require.NoError(t, err)
		t.Cleanup(func() { _ = client.Close() })

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		results, err := client.BatchTokenize(ctx, domainURN, []*vaultv1.EntityCascade{
			{
				ContextId: "ctx-enc-1",
				Identifiers: []*vaultv1.EntityIdentifier{
					{Urn: "urn:supercargo:hub:entity:email", Value: "bob@example.com"},
				},
				EncryptFields: []*vaultv1.EncryptFieldInput{
					{Key: "address", AadField: "street_address", Plaintext: "123 Main St"},
				},
			},
		})
		require.NoError(t, err)
		require.Len(t, results, 1)
		assert.Equal(t, int32(1), interceptorCalls.Load())
		assert.Equal(t, int32(1), mockSrv.batchCalls.Load())

		encMap, err := clients.EncryptedValuesMap(results[0].EncryptedValues)
		require.NoError(t, err)
		assert.Equal(t, map[string]string{
			"address": "enc:v1:" + base64.StdEncoding.EncodeToString([]byte("cipher:address:street_address")),
		}, encMap)
	})

	t.Run("backwards compatible empty EncryptFields for Tokenize and BatchTokenize", func(t *testing.T) {
		t.Parallel()
		mockSrv := &mockVaultServer{}
		conn, interceptorCalls := startSubcutaneousVaultServer(t, mockSrv, validAuthFixture)

		client, err := clients.NewVaultClient(
			"bufnet",
			clients.WithGRPCConn(conn),
			clients.WithToken(validAuthFixture),
		)
		require.NoError(t, err)
		t.Cleanup(func() { _ = client.Close() })

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		tokRes, err := client.Tokenize(ctx, domainURN, []*vaultv1.EntityIdentifier{
			{Urn: "urn:supercargo:hub:entity:email", Value: "carol@example.com"},
		})
		require.NoError(t, err)
		require.NotNil(t, tokRes)
		assert.NotNil(t, tokRes.EncryptedValues)
		assert.Empty(t, tokRes.EncryptedValues)

		batchRes, err := client.BatchTokenize(ctx, domainURN, []*vaultv1.EntityCascade{
			{
				ContextId: "ctx-legacy",
				Identifiers: []*vaultv1.EntityIdentifier{
					{Urn: "urn:supercargo:hub:entity:email", Value: "carol@example.com"},
				},
			},
		})
		require.NoError(t, err)
		require.Len(t, batchRes, 1)
		assert.Empty(t, batchRes[0].EncryptedValues)
		assert.Equal(t, int32(2), interceptorCalls.Load())
	})

	t.Run("Tokenize dual-assertion auth fails closed in 1 interceptor call with Bearer redacted", func(t *testing.T) {
		t.Parallel()
		mockSrv := &mockVaultServer{}
		conn, interceptorCalls := startSubcutaneousVaultServer(t, mockSrv, validAuthFixture)

		client, err := clients.NewVaultClient(
			"bufnet",
			clients.WithGRPCConn(conn),
			clients.WithToken(invalidAuthFixture),
			clients.WithMaxRetries(3),
			clients.WithRetryDelay(5*time.Millisecond),
		)
		require.NoError(t, err)
		t.Cleanup(func() { _ = client.Close() })

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		_, err = client.Tokenize(ctx, domainURN, []*vaultv1.EntityIdentifier{
			{Urn: "urn:supercargo:hub:entity:email", Value: "alice@example.com"},
		}, clients.EncryptFieldInput{
			Key:       "full_name",
			AADField:  "full_name",
			Plaintext: "Alice Secret",
		})
		require.Error(t, err)
		st, ok := status.FromError(err)
		require.True(t, ok, "expected gRPC status error, got: %v", err)
		assert.Equal(t, codes.Unauthenticated, st.Code())
		assert.Equal(t, int32(1), interceptorCalls.Load())
		assert.Equal(t, int32(0), mockSrv.tokenizeCalls.Load())
		assert.Contains(t, err.Error(), "Bearer [REDACTED]")
		assert.NotContains(t, err.Error(), invalidAuthFixture)
		assert.NotContains(t, err.Error(), "Alice Secret")
	})

	t.Run("Tokenize missing auth metadata fails closed with codes.Unauthenticated in 1 call", func(t *testing.T) {
		t.Parallel()
		mockSrv := &mockVaultServer{}
		conn, interceptorCalls := startSubcutaneousVaultServer(t, mockSrv, validAuthFixture)

		client, err := clients.NewVaultClient(
			"bufnet",
			clients.WithGRPCConn(conn),
			clients.WithMaxRetries(3),
			clients.WithRetryDelay(5*time.Millisecond),
		)
		require.NoError(t, err)
		t.Cleanup(func() { _ = client.Close() })

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		_, err = client.Tokenize(ctx, domainURN, []*vaultv1.EntityIdentifier{
			{Urn: "urn:supercargo:hub:entity:email", Value: "alice@example.com"},
		})
		require.Error(t, err)
		st, ok := status.FromError(err)
		require.True(t, ok)
		assert.Equal(t, codes.Unauthenticated, st.Code())
		assert.Equal(t, int32(1), interceptorCalls.Load())
		assert.Equal(t, int32(0), mockSrv.tokenizeCalls.Load())
	})
}

func TestVaultClient_Subcutaneous_EncryptedValuesFailClosed(t *testing.T) {
	t.Parallel()
	const validAuthFixture = "valid-vault-token-1640-s2"
	const domainURN = "urn:supercargo:hub:identity_domain:default"
	validCipher := "enc:v1:" + base64.StdEncoding.EncodeToString([]byte("tink-aead-ciphertext-bytes"))

	t.Run("scalar repeated canonical zero-value and UTF-8 strings succeed", func(t *testing.T) {
		t.Parallel()
		mockSrv := &mockVaultServer{}
		conn, interceptorCalls := startSubcutaneousVaultServer(t, mockSrv, validAuthFixture)

		client, err := clients.NewVaultClient(
			"bufnet",
			clients.WithGRPCConn(conn),
			clients.WithToken(validAuthFixture),
			clients.WithChunkSize(2),
			clients.WithMaxRetries(3),
			clients.WithRetryDelay(5*time.Millisecond),
		)
		require.NoError(t, err)
		t.Cleanup(func() { _ = client.Close() })

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		// Scalar + canonical zero-value strings + UTF-8 on Tokenize
		fields := []clients.EncryptFieldInput{
			{Key: "empty_pt", AADField: "", Plaintext: ""},
			{Key: "bool_false", AADField: "is_active", Plaintext: "false"},
			{Key: "int_zero", AADField: "count", Plaintext: "0"},
			{Key: "float_zero", AADField: "amount", Plaintext: "0.0"},
			{Key: "utf8_text", AADField: "bio", Plaintext: "ÅÄÖ-日本語-text"},
		}
		tokRes, err := client.Tokenize(ctx, domainURN, []*vaultv1.EntityIdentifier{
			{Urn: "urn:supercargo:hub:entity:email", Value: "canonical@example.com"},
		}, fields...)
		require.NoError(t, err)
		require.Len(t, tokRes.EncryptedValues, len(fields))
		for _, f := range fields {
			assert.Contains(t, tokRes.EncryptedValues[f.Key], "enc:v1:")
		}

		// Multi-chunk BatchTokenize with repeated EncryptFields (3 cascades, chunkSize=2)
		cascades := []*vaultv1.EntityCascade{
			{
				ContextId: "c1",
				Identifiers: []*vaultv1.EntityIdentifier{
					{Urn: "urn:supercargo:hub:entity:email", Value: "c1@example.com"},
				},
				EncryptFields: []*vaultv1.EncryptFieldInput{
					{Key: "f1", AadField: "f1", Plaintext: "false"},
					{Key: "f2", AadField: "f2", Plaintext: "0"},
				},
			},
			{
				ContextId: "c2",
				Identifiers: []*vaultv1.EntityIdentifier{
					{Urn: "urn:supercargo:hub:entity:email", Value: "c2@example.com"},
				},
				EncryptFields: []*vaultv1.EncryptFieldInput{
					{Key: "f1", AadField: "f1", Plaintext: ""},
				},
			},
			{
				ContextId: "c3",
				Identifiers: []*vaultv1.EntityIdentifier{
					{Urn: "urn:supercargo:hub:entity:email", Value: "c3@example.com"},
				},
				EncryptFields: []*vaultv1.EncryptFieldInput{
					{Key: "f1", AadField: "f1", Plaintext: "0.0"},
				},
			},
		}
		batchRes, err := client.BatchTokenize(ctx, domainURN, cascades)
		require.NoError(t, err)
		require.Len(t, batchRes, 3)
		assert.Equal(t, int32(3), interceptorCalls.Load())
		assert.Equal(t, int32(2), mockSrv.batchCalls.Load())
		m0, err := clients.EncryptedValuesMap(batchRes[0].EncryptedValues)
		require.NoError(t, err)
		assert.Len(t, m0, 2)
	})

	t.Run("preflight invalid EncryptFields fails closed with 0 RPC calls", func(t *testing.T) {
		t.Parallel()
		tests := []struct {
			name         string
			tokenFields  []clients.EncryptFieldInput
			batchCascade []*vaultv1.EntityCascade
			forbiddenRaw string
		}{
			{
				name: "blank key in Tokenize",
				tokenFields: []clients.EncryptFieldInput{
					{Key: "   \t", AADField: "col", Plaintext: "secret-pt-never-echo"},
				},
				forbiddenRaw: "secret-pt-never-echo",
			},
			{
				name: "control char newline key in Tokenize",
				tokenFields: []clients.EncryptFieldInput{
					{Key: "bad\nkey", AADField: "col", Plaintext: "secret-pt-never-echo"},
				},
				forbiddenRaw: "bad\nkey",
			},
			{
				name: "control char NUL key in Tokenize",
				tokenFields: []clients.EncryptFieldInput{
					{Key: "bad\x00key", AADField: "col", Plaintext: "secret-pt-never-echo"},
				},
				forbiddenRaw: "bad\x00key",
			},
			{
				name: "duplicate request key in Tokenize",
				tokenFields: []clients.EncryptFieldInput{
					{Key: "dup_key", AADField: "a", Plaintext: "val1"},
					{Key: "dup_key", AADField: "b", Plaintext: "val2"},
				},
			},
			{
				name: "nil EncryptFieldInput element in BatchTokenize",
				batchCascade: []*vaultv1.EntityCascade{
					{
						ContextId:     "c-nil-ef",
						EncryptFields: []*vaultv1.EncryptFieldInput{nil},
					},
				},
			},
			{
				name: "duplicate request key in second BatchTokenize cascade aborts before chunk 1",
				batchCascade: []*vaultv1.EntityCascade{
					{
						ContextId: "c-ok",
						EncryptFields: []*vaultv1.EncryptFieldInput{
							{Key: "ok", AadField: "ok", Plaintext: "v"},
						},
					},
					{
						ContextId: "c-dup",
						EncryptFields: []*vaultv1.EncryptFieldInput{
							{Key: "dup", AadField: "a", Plaintext: "v1"},
							{Key: "dup", AadField: "b", Plaintext: "v2"},
						},
					},
				},
			},
			{
				name: "control char DEL key in BatchTokenize",
				batchCascade: []*vaultv1.EntityCascade{
					{
						ContextId: "c-del",
						EncryptFields: []*vaultv1.EncryptFieldInput{
							{Key: "bad\x7fkey", AadField: "a", Plaintext: "secret-batch-pt"},
						},
					},
				},
				forbiddenRaw: "bad\x7fkey",
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				mockSrv := &mockVaultServer{}
				conn, interceptorCalls := startSubcutaneousVaultServer(t, mockSrv, validAuthFixture)

				client, err := clients.NewVaultClient(
					"bufnet",
					clients.WithGRPCConn(conn),
					clients.WithToken(validAuthFixture),
					clients.WithChunkSize(1),
					clients.WithMaxRetries(3),
				)
				require.NoError(t, err)
				t.Cleanup(func() { _ = client.Close() })

				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()

				var callErr error
				if tc.batchCascade != nil {
					var res []*vaultv1.EntityCascadeResult
					res, callErr = client.BatchTokenize(ctx, domainURN, tc.batchCascade)
					require.Error(t, callErr)
					assert.Nil(t, res)
				} else {
					var res *clients.TokenizeResult
					res, callErr = client.Tokenize(ctx, domainURN, nil, tc.tokenFields...)
					require.Error(t, callErr)
					assert.Nil(t, res)
				}
				assert.True(t, errors.Is(callErr, clients.ErrSystemUnavailable), "got: %v", callErr)
				assert.Contains(t, callErr.Error(), "remediation:")
				assert.Equal(t, int32(0), interceptorCalls.Load())
				assert.Equal(t, int32(0), mockSrv.tokenizeCalls.Load())
				assert.Equal(t, int32(0), mockSrv.batchCalls.Load())
				if tc.forbiddenRaw != "" {
					assert.NotContains(t, callErr.Error(), tc.forbiddenRaw)
				}
			})
		}
	})

	t.Run("post-RPC EncryptedValues faults fail closed in 1 call with zero retries", func(t *testing.T) {
		t.Parallel()
		tests := []struct {
			name        string
			reqFields   []clients.EncryptFieldInput
			identifiers []*vaultv1.EntityIdentifier
			respOutputs []*vaultv1.EncryptedFieldOutput
		}{
			{
				name: "dropped ciphertext",
				reqFields: []clients.EncryptFieldInput{
					{Key: "k1", AADField: "k1", Plaintext: "v1"},
					{Key: "k2", AADField: "k2", Plaintext: "v2"},
				},
				respOutputs: []*vaultv1.EncryptedFieldOutput{
					{Key: "k1", Ciphertext: validCipher},
				},
			},
			{
				name:      "unexpected output when request EncryptFields is empty",
				reqFields: nil,
				respOutputs: []*vaultv1.EncryptedFieldOutput{
					{Key: "unexpected", Ciphertext: validCipher},
				},
			},
			{
				name: "extra output",
				reqFields: []clients.EncryptFieldInput{
					{Key: "k1", AADField: "k1", Plaintext: "v1"},
				},
				respOutputs: []*vaultv1.EncryptedFieldOutput{
					{Key: "k1", Ciphertext: validCipher},
					{Key: "k2", Ciphertext: validCipher},
				},
			},
			{
				name: "swapped key mismatch",
				reqFields: []clients.EncryptFieldInput{
					{Key: "expected_key", AADField: "k1", Plaintext: "v1"},
				},
				respOutputs: []*vaultv1.EncryptedFieldOutput{
					{Key: "wrong_key", Ciphertext: validCipher},
				},
			},
			{
				name: "duplicate response key",
				reqFields: []clients.EncryptFieldInput{
					{Key: "k1", AADField: "k1", Plaintext: "v1"},
					{Key: "k2", AADField: "k2", Plaintext: "v2"},
				},
				respOutputs: []*vaultv1.EncryptedFieldOutput{
					{Key: "k1", Ciphertext: validCipher},
					{Key: "k1", Ciphertext: validCipher},
				},
			},
			{
				name: "blank response key",
				reqFields: []clients.EncryptFieldInput{
					{Key: "k1", AADField: "k1", Plaintext: "v1"},
				},
				respOutputs: []*vaultv1.EncryptedFieldOutput{
					{Key: "  ", Ciphertext: validCipher},
				},
			},
			{
				name: "control char in response key",
				reqFields: []clients.EncryptFieldInput{
					{Key: "k1", AADField: "k1", Plaintext: "v1"},
				},
				respOutputs: []*vaultv1.EncryptedFieldOutput{
					{Key: "k1\n", Ciphertext: validCipher},
				},
			},
			{
				name: "nil EncryptedFieldOutput",
				reqFields: []clients.EncryptFieldInput{
					{Key: "k1", AADField: "k1", Plaintext: "v1"},
				},
				respOutputs: []*vaultv1.EncryptedFieldOutput{nil},
			},
			{
				name: "missing enc:v1 prefix",
				reqFields: []clients.EncryptFieldInput{
					{Key: "k1", AADField: "k1", Plaintext: "v1"},
				},
				respOutputs: []*vaultv1.EncryptedFieldOutput{
					{Key: "k1", Ciphertext: "YWJjZGVm"},
				},
			},
			{
				name: "enc:v1 with empty payload",
				reqFields: []clients.EncryptFieldInput{
					{Key: "k1", AADField: "k1", Plaintext: "v1"},
				},
				respOutputs: []*vaultv1.EncryptedFieldOutput{
					{Key: "k1", Ciphertext: "enc:v1:"},
				},
			},
			{
				name: "invalid base64 payload",
				reqFields: []clients.EncryptFieldInput{
					{Key: "k1", AADField: "k1", Plaintext: "v1"},
				},
				respOutputs: []*vaultv1.EncryptedFieldOutput{
					{Key: "k1", Ciphertext: "enc:v1:not!valid!b64"},
				},
			},
			{
				name: "non-canonical base64 padding bits",
				reqFields: []clients.EncryptFieldInput{
					{Key: "k1", AADField: "k1", Plaintext: "v1"},
				},
				respOutputs: []*vaultv1.EncryptedFieldOutput{
					{Key: "k1", Ciphertext: "enc:v1:YR=="},
				},
			},
			{
				name: "unpadded base64 payload",
				reqFields: []clients.EncryptFieldInput{
					{Key: "k1", AADField: "k1", Plaintext: "v1"},
				},
				respOutputs: []*vaultv1.EncryptedFieldOutput{
					{Key: "k1", Ciphertext: "enc:v1:YQ"},
				},
			},
			{
				name: "control char newline in ciphertext",
				reqFields: []clients.EncryptFieldInput{
					{Key: "k1", AADField: "k1", Plaintext: "v1"},
				},
				respOutputs: []*vaultv1.EncryptedFieldOutput{
					{Key: "k1", Ciphertext: validCipher + "\n"},
				},
			},
			{
				name: "control char carriage return in ciphertext",
				reqFields: []clients.EncryptFieldInput{
					{Key: "k1", AADField: "k1", Plaintext: "v1"},
				},
				respOutputs: []*vaultv1.EncryptedFieldOutput{
					{Key: "k1", Ciphertext: validCipher + "\r"},
				},
			},
			{
				name: "control char NUL in ciphertext",
				reqFields: []clients.EncryptFieldInput{
					{Key: "k1", AADField: "k1", Plaintext: "v1"},
				},
				respOutputs: []*vaultv1.EncryptedFieldOutput{
					{Key: "k1", Ciphertext: "enc:v1:\x00YWJj"},
				},
			},
			{
				name: "control char DEL in ciphertext",
				reqFields: []clients.EncryptFieldInput{
					{Key: "k1", AADField: "k1", Plaintext: "v1"},
				},
				respOutputs: []*vaultv1.EncryptedFieldOutput{
					{Key: "k1", Ciphertext: validCipher + "\x7f"},
				},
			},
			{
				name: "zero identifiers with non-empty EncryptFields still validates outputs",
				reqFields: []clients.EncryptFieldInput{
					{Key: "k1", AADField: "k1", Plaintext: "v1"},
				},
				identifiers: nil,
				respOutputs: []*vaultv1.EncryptedFieldOutput{
					{Key: "k1", Ciphertext: "bad-prefix"},
				},
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				mockSrv := &mockVaultServer{
					customTokenize: func(ctx context.Context, req *vaultv1.TokenizeRequest) (*vaultv1.TokenizeResponse, error) {
						return &vaultv1.TokenizeResponse{
							Tokens:          map[string]string{"urn:supercargo:hub:entity:email:a@example.com": "tok-1"},
							IdSearchHash:    "hash-1",
							EncryptedValues: tc.respOutputs,
						}, nil
					},
					customBatchTokenize: func(ctx context.Context, req *vaultv1.BatchTokenizeRequest) (*vaultv1.BatchTokenizeResponse, error) {
						return &vaultv1.BatchTokenizeResponse{
							Results: []*vaultv1.EntityCascadeResult{
								{
									ContextId:       req.Cascades[0].ContextId,
									Tokens:          map[string]string{"urn:supercargo:hub:entity:email:a@example.com": "tok-1"},
									IdSearchHash:    "hash-1",
									EncryptedValues: tc.respOutputs,
								},
							},
						}, nil
					},
				}
				conn, interceptorCalls := startSubcutaneousVaultServer(t, mockSrv, validAuthFixture)

				client, err := clients.NewVaultClient(
					"bufnet",
					clients.WithGRPCConn(conn),
					clients.WithToken(validAuthFixture),
					clients.WithMaxRetries(3),
					clients.WithRetryDelay(5*time.Millisecond),
				)
				require.NoError(t, err)
				t.Cleanup(func() { _ = client.Close() })

				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()

				idents := tc.identifiers
				if idents == nil && tc.name != "zero identifiers with non-empty EncryptFields still validates outputs" {
					idents = []*vaultv1.EntityIdentifier{
						{Urn: "urn:supercargo:hub:entity:email", Value: "a@example.com"},
					}
				}

				// Verify Tokenize
				tokRes, err := client.Tokenize(ctx, domainURN, idents, tc.reqFields...)
				require.Error(t, err)
				assert.Nil(t, tokRes)
				assert.True(t, errors.Is(err, clients.ErrSystemUnavailable), "Tokenize err: %v", err)
				assert.Contains(t, err.Error(), "remediation:")
				assert.Equal(t, int32(1), mockSrv.tokenizeCalls.Load())

				// Verify BatchTokenize
				protoFields := make([]*vaultv1.EncryptFieldInput, 0, len(tc.reqFields))
				for _, rf := range tc.reqFields {
					protoFields = append(protoFields, &vaultv1.EncryptFieldInput{
						Key:       rf.Key,
						AadField:  rf.AADField,
						Plaintext: rf.Plaintext,
					})
				}
				batchRes, err := client.BatchTokenize(ctx, domainURN, []*vaultv1.EntityCascade{
					{
						ContextId:     "ctx-fault",
						Identifiers:   idents,
						EncryptFields: protoFields,
					},
				})
				require.Error(t, err)
				assert.Nil(t, batchRes)
				assert.True(t, errors.Is(err, clients.ErrSystemUnavailable), "BatchTokenize err: %v", err)
				assert.Contains(t, err.Error(), "remediation:")
				assert.Equal(t, int32(1), mockSrv.batchCalls.Load())
				assert.Equal(t, int32(2), interceptorCalls.Load())
			})
		}
	})

	t.Run("multi-chunk BatchTokenize aborts on chunk 2 validation failure without partial results", func(t *testing.T) {
		t.Parallel()
		mockSrv := &mockVaultServer{
			customBatchTokenize: func(ctx context.Context, req *vaultv1.BatchTokenizeRequest) (*vaultv1.BatchTokenizeResponse, error) {
				c := req.Cascades[0]
				if c.ContextId == "chunk-2" {
					return &vaultv1.BatchTokenizeResponse{
						Results: []*vaultv1.EntityCascadeResult{
							{
								ContextId:       c.ContextId,
								Tokens:          map[string]string{},
								EncryptedValues: []*vaultv1.EncryptedFieldOutput{{Key: "k1", Ciphertext: "corrupt"}},
							},
						},
					}, nil
				}
				return &vaultv1.BatchTokenizeResponse{
					Results: []*vaultv1.EntityCascadeResult{
						{
							ContextId:       c.ContextId,
							Tokens:          map[string]string{},
							EncryptedValues: []*vaultv1.EncryptedFieldOutput{{Key: "k1", Ciphertext: validCipher}},
						},
					},
				}, nil
			},
		}
		conn, interceptorCalls := startSubcutaneousVaultServer(t, mockSrv, validAuthFixture)

		client, err := clients.NewVaultClient(
			"bufnet",
			clients.WithGRPCConn(conn),
			clients.WithToken(validAuthFixture),
			clients.WithChunkSize(1),
			clients.WithMaxRetries(3),
			clients.WithRetryDelay(5*time.Millisecond),
		)
		require.NoError(t, err)
		t.Cleanup(func() { _ = client.Close() })

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		res, err := client.BatchTokenize(ctx, domainURN, []*vaultv1.EntityCascade{
			{ContextId: "chunk-1", EncryptFields: []*vaultv1.EncryptFieldInput{{Key: "k1", AadField: "k1", Plaintext: "v1"}}},
			{ContextId: "chunk-2", EncryptFields: []*vaultv1.EncryptFieldInput{{Key: "k1", AadField: "k1", Plaintext: "v2"}}},
			{ContextId: "chunk-3", EncryptFields: []*vaultv1.EncryptFieldInput{{Key: "k1", AadField: "k1", Plaintext: "v3"}}},
		})
		require.Error(t, err)
		assert.Nil(t, res)
		assert.True(t, errors.Is(err, clients.ErrSystemUnavailable))
		assert.Equal(t, int32(2), mockSrv.batchCalls.Load(), "must abort after chunk 2 without dispatching chunk 3 or retrying chunk 2")
		assert.Equal(t, int32(2), interceptorCalls.Load())
	})
}

func TestVaultClient_Subcutaneous_EncryptScrubbing(t *testing.T) {
	t.Parallel()
	const validAuthFixture = "valid-vault-token-scrub-1640"
	const sensitivePlaintext = "SuperSecretPlaintext-1640"
	const sensitiveIdent = "pii-alice-1640@example.com"
	syntheticJWT := "eyJ" + "hbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9" + "." + "eyJzdWIiOiJ1c2VyLTE2NDAifQ" + "." + "sig1234567890abcdef"

	assertCleanErrorChain := func(t *testing.T, err error, forbidden ...string) {
		t.Helper()
		require.Error(t, err)
		for _, f := range forbidden {
			assert.NotContains(t, err.Error(), f)
			for u := err; u != nil; u = errors.Unwrap(u) {
				assert.NotContains(t, u.Error(), f)
			}
		}
		if st, ok := status.FromError(err); ok {
			for _, f := range forbidden {
				assert.NotContains(t, st.Message(), f)
			}
		}
	}

	t.Run("gRPC status errors scrub plaintext identifier value raw JWT and Bearer secret while preserving status code", func(t *testing.T) {
		t.Parallel()
		mockSrv := &mockVaultServer{
			customTokenize: func(ctx context.Context, req *vaultv1.TokenizeRequest) (*vaultv1.TokenizeResponse, error) {
				return nil, status.Errorf(
					codes.Unavailable,
					"vault failed for plaintext=%s ident=%s jwt=%s %s",
					sensitivePlaintext,
					sensitiveIdent,
					syntheticJWT,
					testBearer(validAuthFixture),
				)
			},
			customBatchTokenize: func(ctx context.Context, req *vaultv1.BatchTokenizeRequest) (*vaultv1.BatchTokenizeResponse, error) {
				return nil, status.Errorf(
					codes.InvalidArgument,
					"bad payload plaintext=%s ident=%s jwt=%s %s",
					sensitivePlaintext,
					sensitiveIdent,
					syntheticJWT,
					testBearer(validAuthFixture),
				)
			},
		}
		conn, _ := startSubcutaneousVaultServer(t, mockSrv, validAuthFixture)

		client, err := clients.NewVaultClient(
			"bufnet",
			clients.WithGRPCConn(conn),
			clients.WithToken(validAuthFixture),
			clients.WithMaxRetries(2),
			clients.WithRetryDelay(1*time.Millisecond),
		)
		require.NoError(t, err)
		t.Cleanup(func() { _ = client.Close() })

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		_, err = client.Tokenize(ctx, "urn:supercargo:hub:identity_domain:default",
			[]*vaultv1.EntityIdentifier{{Urn: "urn:supercargo:hub:entity:email", Value: sensitiveIdent}},
			clients.EncryptFieldInput{Key: "notes", AADField: "notes", Plaintext: sensitivePlaintext},
		)
		assertCleanErrorChain(t, err, sensitivePlaintext, sensitiveIdent, syntheticJWT, validAuthFixture)
		assert.Equal(t, codes.Unavailable, status.Code(err))
		assert.Contains(t, err.Error(), "Bearer [REDACTED]")

		_, err = client.BatchTokenize(ctx, "urn:supercargo:hub:identity_domain:default", []*vaultv1.EntityCascade{
			{
				ContextId:     "ctx-scrub",
				Identifiers:   []*vaultv1.EntityIdentifier{{Urn: "urn:supercargo:hub:entity:email", Value: sensitiveIdent}},
				EncryptFields: []*vaultv1.EncryptFieldInput{{Key: "notes", AadField: "notes", Plaintext: sensitivePlaintext}},
			},
		})
		assertCleanErrorChain(t, err, sensitivePlaintext, sensitiveIdent, syntheticJWT, validAuthFixture)
		assert.Equal(t, codes.InvalidArgument, status.Code(err))
		assert.Contains(t, err.Error(), "Bearer [REDACTED]")
	})

	t.Run("tokenProvider error scrubs raw JWT Bearer and cleartext while preserving context.DeadlineExceeded", func(t *testing.T) {
		t.Parallel()
		const providerLeak = "provider-leak-secret-1640"
		mockSrv := &mockVaultServer{}
		conn, interceptorCalls := startSubcutaneousVaultServer(t, mockSrv, validAuthFixture)

		client, err := clients.NewVaultClient(
			"bufnet",
			clients.WithGRPCConn(conn),
			clients.WithTokenProvider(func(context.Context) (string, error) {
				return "", fmt.Errorf(
					"oauth failed for %s jwt=%s pt=%s id=%s: %w",
					testBearer(providerLeak),
					syntheticJWT,
					sensitivePlaintext,
					sensitiveIdent,
					context.DeadlineExceeded,
				)
			}),
		)
		require.NoError(t, err)
		t.Cleanup(func() { _ = client.Close() })

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		_, err = client.Tokenize(ctx, "urn:supercargo:hub:identity_domain:default",
			[]*vaultv1.EntityIdentifier{{Urn: "urn:supercargo:hub:entity:email", Value: sensitiveIdent}},
			clients.EncryptFieldInput{Key: "notes", AADField: "notes", Plaintext: sensitivePlaintext},
		)
		assertCleanErrorChain(t, err, providerLeak, syntheticJWT, sensitivePlaintext, sensitiveIdent)
		assert.True(t, errors.Is(err, context.DeadlineExceeded))
		assert.Contains(t, err.Error(), "Bearer [REDACTED]")
		assert.Equal(t, int32(0), interceptorCalls.Load())
	})

	t.Run("preflight and post-RPC validation errors never emit short or long Plaintext or JWTs", func(t *testing.T) {
		t.Parallel()
		mockSrv := &mockVaultServer{
			customTokenize: func(ctx context.Context, req *vaultv1.TokenizeRequest) (*vaultv1.TokenizeResponse, error) {
				return &vaultv1.TokenizeResponse{
					Tokens: map[string]string{"urn:supercargo:hub:entity:email:" + sensitiveIdent: "tok-1"},
					EncryptedValues: []*vaultv1.EncryptedFieldOutput{
						{Key: "key-" + syntheticJWT, Ciphertext: "invalid"},
					},
				}, nil
			},
		}
		conn, _ := startSubcutaneousVaultServer(t, mockSrv, validAuthFixture)

		client, err := clients.NewVaultClient(
			"bufnet",
			clients.WithGRPCConn(conn),
			clients.WithToken(validAuthFixture),
		)
		require.NoError(t, err)
		t.Cleanup(func() { _ = client.Close() })

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		// Short 3-char plaintext in preflight validation error must never be emitted
		_, err = client.Tokenize(ctx, "urn:supercargo:hub:identity_domain:default", nil,
			clients.EncryptFieldInput{Key: "   ", AADField: "col", Plaintext: "xyz"},
		)
		assertCleanErrorChain(t, err, "xyz")
		assert.True(t, errors.Is(err, clients.ErrSystemUnavailable))

		// Post-RPC validation error containing raw JWT in key must scrub JWT while preserving ErrSystemUnavailable
		_, err = client.Tokenize(ctx, "urn:supercargo:hub:identity_domain:default",
			[]*vaultv1.EntityIdentifier{{Urn: "urn:supercargo:hub:entity:email", Value: sensitiveIdent}},
			clients.EncryptFieldInput{Key: "notes", AADField: "notes", Plaintext: "xyz"},
		)
		assertCleanErrorChain(t, err, "xyz", sensitiveIdent, syntheticJWT, validAuthFixture)
		assert.True(t, errors.Is(err, clients.ErrSystemUnavailable))
	})
}

func FuzzValidateEncryptedValues(f *testing.F) {
	validB64 := base64.StdEncoding.EncodeToString([]byte("valid-aead-bytes"))
	f.Add("full_name", "enc:v1:"+validB64)
	f.Add("", "enc:v1:"+validB64)
	f.Add("bad\nkey", "enc:v1:"+validB64)
	f.Add("full_name", "enc:v1:")
	f.Add("full_name", "missing-prefix:"+validB64)
	f.Add("full_name", "enc:v1:not!valid!b64")
	f.Add("full_name", "enc:v1:YR==")
	f.Add("full_name", "enc:v1:"+validB64+"\n")
	f.Add("full_name", "enc:v1:"+validB64+"\x00")
	f.Add("full_name", "enc:v1:"+validB64+"\x7f")

	f.Fuzz(func(t *testing.T, key, ciphertext string) {
		outputs := []*vaultv1.EncryptedFieldOutput{
			{Key: key, Ciphertext: ciphertext},
		}
		res, err := clients.EncryptedValuesMap(outputs)

		hasCtrl := func(s string) bool {
			for i := 0; i < len(s); i++ {
				if s[i] < 0x20 || s[i] == 0x7f {
					return true
				}
			}
			return false
		}

		validKey := strings.TrimSpace(key) != "" && !hasCtrl(key)
		validCipher := false
		if strings.HasPrefix(ciphertext, "enc:v1:") && !hasCtrl(ciphertext) {
			payload := strings.TrimPrefix(ciphertext, "enc:v1:")
			if payload != "" {
				if decoded, decErr := base64.StdEncoding.Strict().DecodeString(payload); decErr == nil && len(decoded) > 0 {
					validCipher = true
				}
			}
		}

		if validKey && validCipher {
			if err != nil {
				t.Fatalf("expected valid key=%q ciphertext=%q to pass, got err: %v", key, ciphertext, err)
			}
			if res[key] != ciphertext {
				t.Fatalf("round-trip mismatch for key=%q", key)
			}
		} else {
			if err == nil {
				t.Fatalf("expected invalid key=%q ciphertext=%q to fail closed", key, ciphertext)
			}
			if !errors.Is(err, clients.ErrSystemUnavailable) {
				t.Fatalf("expected ErrSystemUnavailable, got: %v", err)
			}
		}

		// Duplicate key check must always fail closed
		dupRes, dupErr := clients.EncryptedValuesMap([]*vaultv1.EncryptedFieldOutput{
			{Key: key, Ciphertext: "enc:v1:" + validB64},
			{Key: key, Ciphertext: "enc:v1:" + validB64},
		})
		if dupErr == nil || dupRes != nil {
			t.Fatalf("expected duplicate key=%q to fail closed", key)
		}
	})
}
