package clients_test

import (
	"context"
	"errors"
	"fmt"
	"net"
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
	hubv1 "github.com/supercargo-dev/supercargo-sdk-go/gen/go/hub/v1"
)

type mockHubServer struct {
	hubv1.UnimplementedHubServiceServer
	getContractCalls    atomic.Int32
	reportAnomalyCalls  atomic.Int32
	getBlastRadiusCalls atomic.Int32
	pingCalls           atomic.Int32
	failCount           int32
	failCode            codes.Code
	receivedAuthTokens  sync.Map
	customGetContract   func(ctx context.Context, req *hubv1.GetContractRequest) (*hubv1.GetContractResponse, error)
	customReportAnomaly func(ctx context.Context, req *hubv1.ReportAnomalyRequest) (*hubv1.ReportAnomalyResponse, error)
	customGetBlast      func(ctx context.Context, req *hubv1.GetBlastRadiusRequest) (*hubv1.GetBlastRadiusResponse, error)
	customPing          func(ctx context.Context, req *hubv1.PingRequest) (*hubv1.PingResponse, error)
}

func (m *mockHubServer) recordAuth(ctx context.Context) {
	md, ok := metadata.FromIncomingContext(ctx)
	if ok {
		vals := md.Get("authorization")
		for _, v := range vals {
			m.receivedAuthTokens.Store(v, true)
		}
	}
}

func (m *mockHubServer) GetContract(ctx context.Context, req *hubv1.GetContractRequest) (*hubv1.GetContractResponse, error) {
	m.recordAuth(ctx)
	call := m.getContractCalls.Add(1)
	if m.customGetContract != nil {
		return m.customGetContract(ctx, req)
	}
	if call <= m.failCount {
		code := codes.Unavailable
		if m.failCode != codes.OK {
			code = m.failCode
		}
		return nil, status.Error(code, "transient network failure")
	}
	if req.ContractUrn == "urn:supercargo:hub:contract:notfound" {
		return nil, status.Error(codes.NotFound, "contract not found")
	}
	if req.ContractUrn == "urn:supercargo:hub:contract:nilpayload" {
		return &hubv1.GetContractResponse{Contract: nil}, nil
	}
	return &hubv1.GetContractResponse{

		Contract: &hubv1.DataContract{
			Meta: &hubv1.Meta{
				Urn:     req.ContractUrn,
				Version: req.Version,
			},
		},
	}, nil
}

func (m *mockHubServer) ReportAnomaly(ctx context.Context, req *hubv1.ReportAnomalyRequest) (*hubv1.ReportAnomalyResponse, error) {
	m.recordAuth(ctx)
	call := m.reportAnomalyCalls.Add(1)
	if m.customReportAnomaly != nil {
		return m.customReportAnomaly(ctx, req)
	}
	if call <= m.failCount {
		code := codes.Unavailable
		if m.failCode != codes.OK {
			code = m.failCode
		}
		return nil, status.Error(code, "transient error")
	}
	return &hubv1.ReportAnomalyResponse{
		TransitionId: "trans-12345",
	}, nil
}

func (m *mockHubServer) GetBlastRadius(ctx context.Context, req *hubv1.GetBlastRadiusRequest) (*hubv1.GetBlastRadiusResponse, error) {
	m.recordAuth(ctx)
	call := m.getBlastRadiusCalls.Add(1)
	if m.customGetBlast != nil {
		return m.customGetBlast(ctx, req)
	}
	if call <= m.failCount {
		code := codes.Unavailable
		if m.failCode != codes.OK {
			code = m.failCode
		}
		return nil, status.Error(code, "transient error")
	}
	return &hubv1.GetBlastRadiusResponse{
		RootUrn:         req.Urn,
		TotalDownstream: 2,
		AffectedTeams:   []string{"crm-team", "analytics-team"},
	}, nil
}

func (m *mockHubServer) Ping(ctx context.Context, req *hubv1.PingRequest) (*hubv1.PingResponse, error) {
	m.recordAuth(ctx)
	m.pingCalls.Add(1)
	if m.customPing != nil {
		return m.customPing(ctx, req)
	}
	return &hubv1.PingResponse{
		Message: "pong:" + req.Message,
	}, nil
}

func startMockHubServer(t *testing.T, srv *mockHubServer) (*grpc.ClientConn, func()) {
	lis := bufconn.Listen(1024 * 1024)
	s := grpc.NewServer()
	hubv1.RegisterHubServiceServer(s, srv)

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

func TestHubClient_GetContract_RetrySuccess(t *testing.T) {
	mockSrv := &mockHubServer{failCount: 2} // fail first 2, succeed on 3rd
	conn, stop := startMockHubServer(t, mockSrv)
	defer stop()

	client, err := clients.NewHubClient(
		"bufnet",
		clients.WithGRPCConn(conn),
		clients.WithMaxRetries(3),
		clients.WithRetryDelay(10*time.Millisecond),
		clients.WithToken("test-bearer-token"),
	)
	require.NoError(t, err)
	defer client.Close()

	ctx := context.Background()
	contract, err := client.GetContract(ctx, "urn:supercargo:hub:contract:test", "v1.0.0")
	require.NoError(t, err)
	require.NotNil(t, contract)
	assert.Equal(t, "urn:supercargo:hub:contract:test", contract.Meta.Urn)
	assert.Equal(t, int32(3), mockSrv.getContractCalls.Load())
}

func TestHubClient_GetContract_NonRetryableError(t *testing.T) {
	mockSrv := &mockHubServer{failCount: 0}
	conn, stop := startMockHubServer(t, mockSrv)
	defer stop()

	client, err := clients.NewHubClient(
		"bufnet",
		clients.WithGRPCConn(conn),
		clients.WithMaxRetries(3),
		clients.WithRetryDelay(10*time.Millisecond),
	)
	require.NoError(t, err)
	defer client.Close()

	ctx := context.Background()
	_, err = client.GetContract(ctx, "urn:supercargo:hub:contract:notfound", "v1.0.0")
	require.Error(t, err)
	assert.Equal(t, int32(1), mockSrv.getContractCalls.Load(), "non-retryable error should not be retried")
}

func TestHubClient_Ping(t *testing.T) {
	mockSrv := &mockHubServer{}
	conn, stop := startMockHubServer(t, mockSrv)
	defer stop()

	client, err := clients.NewHubClient("bufnet", clients.WithGRPCConn(conn))
	require.NoError(t, err)
	defer client.Close()

	resp, err := client.Ping(context.Background(), "hello")
	require.NoError(t, err)
	assert.Equal(t, "pong:hello", resp.Message)
	assert.Equal(t, int32(1), mockSrv.pingCalls.Load())
}

func TestHubClient_ReportAnomaly_SuccessAndRetry(t *testing.T) {
	mockSrv := &mockHubServer{failCount: 2} // fail first 2, succeed on 3rd
	conn, stop := startMockHubServer(t, mockSrv)
	defer stop()

	client, err := clients.NewHubClient(
		"bufnet",
		clients.WithGRPCConn(conn),
		clients.WithMaxRetries(3),
		clients.WithRetryDelay(10*time.Millisecond),
		clients.WithToken("test-bearer-token"),
	)
	require.NoError(t, err)
	defer client.Close()

	ctx := context.Background()
	req := &hubv1.ReportAnomalyRequest{
		Urn:          "urn:supercargo:hub:product:orders",
		State:        hubv1.HealthState_HEALTH_STATE_DEGRADED,
		Reason:       "High p99 latency detected",
		IncidentType: "latency",
		Reporter:     "datadog-monitor",
	}

	resp, err := client.ReportAnomaly(ctx, req)
	require.NoError(t, err)
	require.NotNil(t, resp)
	assert.Equal(t, "trans-12345", resp.TransitionId)
	assert.Equal(t, int32(3), mockSrv.reportAnomalyCalls.Load())
}

func TestHubClient_ReportAnomaly_NonRetryableError(t *testing.T) {
	mockSrv := &mockHubServer{failCount: 1, failCode: codes.InvalidArgument}
	conn, stop := startMockHubServer(t, mockSrv)
	defer stop()

	client, err := clients.NewHubClient(
		"bufnet",
		clients.WithGRPCConn(conn),
		clients.WithMaxRetries(3),
		clients.WithRetryDelay(10*time.Millisecond),
	)
	require.NoError(t, err)
	defer client.Close()

	ctx := context.Background()
	req := &hubv1.ReportAnomalyRequest{
		Urn: "urn:supercargo:hub:product:orders",
	}

	_, err = client.ReportAnomaly(ctx, req)
	require.Error(t, err)
	assert.Equal(t, int32(1), mockSrv.reportAnomalyCalls.Load(), "non-retryable error should not be retried")
}

func TestHubClient_ReportAnomaly_NilRequest(t *testing.T) {
	mockSrv := &mockHubServer{}
	conn, stop := startMockHubServer(t, mockSrv)
	defer stop()

	client, err := clients.NewHubClient("bufnet", clients.WithGRPCConn(conn))
	require.NoError(t, err)
	defer client.Close()

	_, err = client.ReportAnomaly(context.Background(), nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "report anomaly request cannot be nil")
}

func TestHubClient_GetBlastRadius_SuccessAndRetry(t *testing.T) {
	mockSrv := &mockHubServer{failCount: 1} // fail first, succeed on 2nd
	conn, stop := startMockHubServer(t, mockSrv)
	defer stop()

	client, err := clients.NewHubClient(
		"bufnet",
		clients.WithGRPCConn(conn),
		clients.WithMaxRetries(3),
		clients.WithRetryDelay(10*time.Millisecond),
	)
	require.NoError(t, err)
	defer client.Close()

	ctx := context.Background()
	resp, err := client.GetBlastRadius(ctx, "urn:supercargo:hub:contract:crm-orders", 3)
	require.NoError(t, err)
	require.NotNil(t, resp)
	assert.Equal(t, "urn:supercargo:hub:contract:crm-orders", resp.RootUrn)
	assert.Equal(t, int32(2), resp.TotalDownstream)
	assert.Equal(t, []string{"crm-team", "analytics-team"}, resp.AffectedTeams)
	assert.Equal(t, int32(2), mockSrv.getBlastRadiusCalls.Load())
}

func TestHubClient_GetBlastRadius_NonRetryableError(t *testing.T) {
	mockSrv := &mockHubServer{failCount: 1, failCode: codes.NotFound}
	conn, stop := startMockHubServer(t, mockSrv)
	defer stop()

	client, err := clients.NewHubClient(
		"bufnet",
		clients.WithGRPCConn(conn),
		clients.WithMaxRetries(3),
		clients.WithRetryDelay(10*time.Millisecond),
	)
	require.NoError(t, err)
	defer client.Close()

	ctx := context.Background()
	_, err = client.GetBlastRadius(ctx, "urn:supercargo:hub:contract:notfound", 1)
	require.Error(t, err)
	assert.Equal(t, int32(1), mockSrv.getBlastRadiusCalls.Load(), "non-retryable error should not be retried")
}

func TestHubClient_WithTokenProvider_DynamicTokenInjection(t *testing.T) {
	mockSrv := &mockHubServer{}
	conn, stop := startMockHubServer(t, mockSrv)
	defer stop()

	providerCalled := false
	tokenProvider := func(ctx context.Context) (string, error) {
		providerCalled = true
		return "dynamic-jwt-access-token", nil
	}

	client, err := clients.NewHubClient(
		"bufnet",
		clients.WithGRPCConn(conn),
		clients.WithTokenProvider(tokenProvider),
	)
	require.NoError(t, err)
	defer client.Close()

	resp, err := client.Ping(context.Background(), "auth-test")
	require.NoError(t, err)
	assert.Equal(t, "pong:auth-test", resp.Message)
	assert.True(t, providerCalled)

	_, found := mockSrv.receivedAuthTokens.Load("Bearer dynamic-jwt-access-token")
	assert.True(t, found, "server should have received dynamically injected Bearer token")
}

func TestHubClient_WithTokenProvider_ErrorFailFast(t *testing.T) {
	mockSrv := &mockHubServer{}
	conn, stop := startMockHubServer(t, mockSrv)
	defer stop()

	tokenProvider := func(ctx context.Context) (string, error) {
		return "", errors.New("vault service unreachable")
	}

	client, err := clients.NewHubClient(
		"bufnet",
		clients.WithGRPCConn(conn),
		clients.WithTokenProvider(tokenProvider),
	)
	require.NoError(t, err)
	defer client.Close()

	_, err = client.Ping(context.Background(), "auth-failure-test")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "failed to acquire token from token provider: vault service unreachable")
	assert.Equal(t, int32(0), mockSrv.pingCalls.Load(), "RPC must fail fast without dialing server when token provider errors")
}

func TestHubClient_WithTokenProvider_OverriddenByStaticToken(t *testing.T) {
	mockSrv := &mockHubServer{}
	conn, stop := startMockHubServer(t, mockSrv)
	defer stop()

	providerCalled := false
	tokenProvider := func(ctx context.Context) (string, error) {
		providerCalled = true
		return "should-be-ignored-token", nil
	}

	client, err := clients.NewHubClient(
		"bufnet",
		clients.WithGRPCConn(conn),
		clients.WithToken("static-priority-token"),
		clients.WithTokenProvider(tokenProvider),
	)
	require.NoError(t, err)
	defer client.Close()

	resp, err := client.Ping(context.Background(), "static-precedence-test")
	require.NoError(t, err)
	assert.Equal(t, "pong:static-precedence-test", resp.Message)
	assert.False(t, providerCalled, "static token must take precedence over dynamic token provider")

	_, found := mockSrv.receivedAuthTokens.Load("Bearer static-priority-token")
	assert.True(t, found, "server should have received static token")
}

func TestHubClient_ReportAnomaly_EmptyUrn(t *testing.T) {
	mockSrv := &mockHubServer{}
	conn, stop := startMockHubServer(t, mockSrv)
	defer stop()

	client, err := clients.NewHubClient("bufnet", clients.WithGRPCConn(conn))
	require.NoError(t, err)
	defer client.Close()

	_, err = client.ReportAnomaly(context.Background(), &hubv1.ReportAnomalyRequest{Urn: "  "})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "urn cannot be empty")
}

func TestHubClient_GetBlastRadius_Validation(t *testing.T) {
	mockSrv := &mockHubServer{}
	conn, stop := startMockHubServer(t, mockSrv)
	defer stop()

	client, err := clients.NewHubClient("bufnet", clients.WithGRPCConn(conn))
	require.NoError(t, err)
	defer client.Close()

	_, err = client.GetBlastRadius(context.Background(), "", 3)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "urn cannot be empty")

	_, err = client.GetBlastRadius(context.Background(), "urn:supercargo:hub:contract:test-anomaly", -1)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "maxDepth cannot be negative")
}

func TestHubClient_GetContract_NilContractPayload(t *testing.T) {
	mockSrv := &mockHubServer{}
	conn, stop := startMockHubServer(t, mockSrv)
	defer stop()

	client, err := clients.NewHubClient("bufnet", clients.WithGRPCConn(conn))
	require.NoError(t, err)
	defer client.Close()

	_, err = client.GetContract(context.Background(), "urn:supercargo:hub:contract:nilpayload", "v1.0.0")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "received nil response from hub service for contract")
}

func TestHubClient_WithTokenProvider_EmptyTokenFailClosed(t *testing.T) {
	mockSrv := &mockHubServer{}
	conn, stop := startMockHubServer(t, mockSrv)
	defer stop()

	tokenProvider := func(ctx context.Context) (string, error) {
		return "", nil // empty token without error
	}

	client, err := clients.NewHubClient(
		"bufnet",
		clients.WithGRPCConn(conn),
		clients.WithTokenProvider(tokenProvider),
	)
	require.NoError(t, err)
	defer client.Close()

	_, err = client.Ping(context.Background(), "fail-closed-test")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "token provider returned empty token")
	assert.Equal(t, int32(0), mockSrv.pingCalls.Load(), "must fail closed before network call")
}

func TestHubClient_WithTokenProvider_BearerPrefixTrimming(t *testing.T) {
	mockSrv := &mockHubServer{}
	conn, stop := startMockHubServer(t, mockSrv)
	defer stop()

	tokenProvider := func(ctx context.Context) (string, error) {
		return "Bearer prefixed-token", nil
	}

	client, err := clients.NewHubClient(
		"bufnet",
		clients.WithGRPCConn(conn),
		clients.WithTokenProvider(tokenProvider),
	)
	require.NoError(t, err)
	defer client.Close()

	_, err = client.Ping(context.Background(), "prefix-trim-test")
	require.NoError(t, err)

	_, found := mockSrv.receivedAuthTokens.Load("Bearer prefixed-token")
	assert.True(t, found, "server should have received normalized token without double Bearer")
}

func TestHubClient_ReportAnomaly_ExhaustedRetries(t *testing.T) {
	mockSrv := &mockHubServer{failCount: 5} // always fail
	conn, stop := startMockHubServer(t, mockSrv)
	defer stop()

	secretToken := "secret-anomaly-token-abc"
	client, err := clients.NewHubClient(
		"bufnet",
		clients.WithGRPCConn(conn),
		clients.WithMaxRetries(3),
		clients.WithRetryDelay(1*time.Millisecond),
		clients.WithToken(secretToken),
	)
	require.NoError(t, err)
	defer client.Close()

	_, err = client.ReportAnomaly(context.Background(), &hubv1.ReportAnomalyRequest{Urn: "urn:supercargo:hub:contract:test-anomaly"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "exhausted retries reporting anomaly on \"urn:supercargo:hub:contract:test-anomaly\"")
	assert.Equal(t, codes.Unavailable, status.Code(err), "exhausted retries must preserve wrapped gRPC status code")
	assert.NotContains(t, err.Error(), secretToken, "exhausted retry error must not leak bearer token")
	assert.Equal(t, int32(3), mockSrv.reportAnomalyCalls.Load())
}

func TestHubClient_GetContract_ExhaustedRetries(t *testing.T) {
	mockSrv := &mockHubServer{failCount: 5} // always fail
	conn, stop := startMockHubServer(t, mockSrv)
	defer stop()

	secretToken := "secret-contract-token-xyz"
	client, err := clients.NewHubClient(
		"bufnet",
		clients.WithGRPCConn(conn),
		clients.WithMaxRetries(3),
		clients.WithRetryDelay(1*time.Millisecond),
		clients.WithToken(secretToken),
	)
	require.NoError(t, err)
	defer client.Close()

	_, err = client.GetContract(context.Background(), "urn:supercargo:hub:contract:test", "v1.0.0")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "exhausted retries fetching contract \"urn:supercargo:hub:contract:test\"")
	assert.Equal(t, codes.Unavailable, status.Code(err), "exhausted retries must preserve wrapped gRPC status code")
	assert.NotContains(t, err.Error(), secretToken, "exhausted retry error must not leak bearer token")
	assert.Equal(t, int32(3), mockSrv.getContractCalls.Load())
}

func TestHubClient_GetBlastRadius_ExhaustedRetries(t *testing.T) {
	mockSrv := &mockHubServer{failCount: 5} // always fail
	conn, stop := startMockHubServer(t, mockSrv)
	defer stop()

	secretToken := "secret-blast-radius-token"
	client, err := clients.NewHubClient(
		"bufnet",
		clients.WithGRPCConn(conn),
		clients.WithMaxRetries(3),
		clients.WithRetryDelay(1*time.Millisecond),
		clients.WithToken(secretToken),
		clients.WithTimeout(5*time.Second),
	)
	require.NoError(t, err)
	defer client.Close()

	_, err = client.GetBlastRadius(context.Background(), "urn:supercargo:hub:contract:test", 2)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "exhausted retries getting blast radius for \"urn:supercargo:hub:contract:test\"")
	assert.Equal(t, codes.Unavailable, status.Code(err), "exhausted retries must preserve wrapped gRPC status code")
	assert.NotContains(t, err.Error(), secretToken, "exhausted retry error must not leak bearer token")
	assert.Equal(t, int32(3), mockSrv.getBlastRadiusCalls.Load())
}

func TestHubClient_OptionsClamping(t *testing.T) {
	mockSrv := &mockHubServer{failCount: 2}
	conn, stop := startMockHubServer(t, mockSrv)
	defer stop()

	// WithMaxRetries(0) should clamp to 1 attempt
	client, err := clients.NewHubClient(
		"bufnet",
		clients.WithGRPCConn(conn),
		clients.WithMaxRetries(0),
		clients.WithRetryDelay(1*time.Millisecond),
	)
	require.NoError(t, err)
	defer client.Close()

	_, err = client.GetContract(context.Background(), "urn:supercargo:hub:contract:test", "v1.0.0")
	require.Error(t, err)
	assert.Equal(t, int32(1), mockSrv.getContractCalls.Load(), "WithMaxRetries(0) must clamp to 1 attempt")
}

type subcutaneousHubHarness struct {
	conn             *grpc.ClientConn
	interceptorCalls *atomic.Int32
	mu               sync.Mutex
	authHeaders      [][]string
	traceHeaders     [][]string
}

func (h *subcutaneousHubHarness) recordedAuthHeaders() [][]string {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([][]string, len(h.authHeaders))
	for i, vals := range h.authHeaders {
		out[i] = append([]string(nil), vals...)
	}
	return out
}

func (h *subcutaneousHubHarness) recordedTraceHeaders() [][]string {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([][]string, len(h.traceHeaders))
	for i, vals := range h.traceHeaders {
		out[i] = append([]string(nil), vals...)
	}
	return out
}

func startSubcutaneousHubServer(t *testing.T, srv *mockHubServer, validateAuth func(attempt int32, authHeader string) bool) *subcutaneousHubHarness {
	t.Helper()
	lis := bufconn.Listen(1024 * 1024)
	h := &subcutaneousHubHarness{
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
	hubv1.RegisterHubServiceServer(s, srv)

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

func testBearer(tok string) string {
	return testAuthScheme + " " + tok
}

const testAuthScheme = "Bearer"

func TestHubClient_NewDialErrorRedaction(t *testing.T) {
	t.Parallel()
	const dialCred = "hub-dial-secret-token-1496"

	client, err := clients.NewHubClient(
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

func TestHubClient_Subcutaneous_AuthRefreshAndRedaction(t *testing.T) {
	t.Parallel()

	t.Run("rotating tokenProvider refreshes per attempt across UNAVAILABLE retries on GetContract, ReportAnomaly, and GetBlastRadius", func(t *testing.T) {
		t.Parallel()

		methods := []struct {
			name string
			call func(ctx context.Context, c *clients.HubClient) error
		}{
			{
				name: "GetContract",
				call: func(ctx context.Context, c *clients.HubClient) error {
					resp, err := c.GetContract(ctx, "urn:supercargo:hub:contract:orders", "v1.0.0")
					if err == nil && resp == nil {
						return errors.New("unexpected nil contract")
					}
					return err
				},
			},
			{
				name: "ReportAnomaly",
				call: func(ctx context.Context, c *clients.HubClient) error {
					_, err := c.ReportAnomaly(ctx, &hubv1.ReportAnomalyRequest{Urn: "urn:supercargo:hub:product:orders"})
					return err
				},
			},
			{
				name: "GetBlastRadius",
				call: func(ctx context.Context, c *clients.HubClient) error {
					_, err := c.GetBlastRadius(ctx, "urn:supercargo:hub:contract:orders", 2)
					return err
				},
			},
		}

		for _, m := range methods {
			t.Run(m.name, func(t *testing.T) {
				t.Parallel()
				mockSrv := &mockHubServer{failCount: 2, failCode: codes.Unavailable}
				h := startSubcutaneousHubServer(t, mockSrv, func(attempt int32, authHeader string) bool {
					return authHeader == testBearer(fmt.Sprintf("rot-hub-tok-%d", attempt))
				})

				var tokenCalls atomic.Int32
				client, err := clients.NewHubClient(
					"bufnet",
					clients.WithGRPCConn(h.conn),
					clients.WithMaxRetries(3),
					clients.WithRetryDelay(1*time.Millisecond),
					clients.WithTimeout(5*time.Second),
					clients.WithTokenProvider(func(ctx context.Context) (string, error) {
						n := tokenCalls.Add(1)
						return fmt.Sprintf("rot-hub-tok-%d", n), nil
					}),
				)
				require.NoError(t, err)
				t.Cleanup(func() { _ = client.Close() })

				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()

				err = m.call(ctx, client)
				require.NoError(t, err)
				assert.Equal(t, int32(3), tokenCalls.Load())
				assert.Equal(t, int32(3), h.interceptorCalls.Load())
				assert.Equal(t, [][]string{
					{testBearer("rot-hub-tok-1")},
					{testBearer("rot-hub-tok-2")},
					{testBearer("rot-hub-tok-3")},
				}, h.recordedAuthHeaders())
			})
		}
	})

	t.Run("replaces pre-populated outgoing authorization metadata while preserving unrelated headers", func(t *testing.T) {
		t.Parallel()

		methods := []struct {
			name string
			call func(ctx context.Context, c *clients.HubClient) error
		}{
			{
				name: "GetContract",
				call: func(ctx context.Context, c *clients.HubClient) error {
					_, err := c.GetContract(ctx, "urn:supercargo:hub:contract:orders", "v1.0.0")
					return err
				},
			},
			{
				name: "ReportAnomaly",
				call: func(ctx context.Context, c *clients.HubClient) error {
					_, err := c.ReportAnomaly(ctx, &hubv1.ReportAnomalyRequest{Urn: "urn:supercargo:hub:product:orders"})
					return err
				},
			},
			{
				name: "GetBlastRadius",
				call: func(ctx context.Context, c *clients.HubClient) error {
					_, err := c.GetBlastRadius(ctx, "urn:supercargo:hub:contract:orders", 1)
					return err
				},
			},
			{
				name: "Ping",
				call: func(ctx context.Context, c *clients.HubClient) error {
					_, err := c.Ping(ctx, "hello")
					return err
				},
			},
		}

		for _, m := range methods {
			t.Run(m.name, func(t *testing.T) {
				t.Parallel()
				const freshToken = "fresh-hub-token-1496"
				mockSrv := &mockHubServer{}
				h := startSubcutaneousHubServer(t, mockSrv, func(_ int32, authHeader string) bool {
					return authHeader == "Bearer "+freshToken
				})

				client, err := clients.NewHubClient(
					"bufnet",
					clients.WithGRPCConn(h.conn),
					clients.WithTokenProvider(func(context.Context) (string, error) {
						return freshToken, nil
					}),
				)
				require.NoError(t, err)
				t.Cleanup(func() { _ = client.Close() })

				callerMD := metadata.Pairs(
					"authorization", testBearer("stale-tok-1"),
					"authorization", testBearer("stale-tok-2"),
					"x-trace-id", "trace-hub-1496",
				)
				ctx, cancel := context.WithTimeout(metadata.NewOutgoingContext(context.Background(), callerMD), 5*time.Second)
				defer cancel()

				err = m.call(ctx, client)
				require.NoError(t, err)
				assert.Equal(t, [][]string{{testBearer(freshToken)}}, h.recordedAuthHeaders())
				assert.Equal(t, [][]string{{"trace-hub-1496"}}, h.recordedTraceHeaders())
				assert.Equal(t, []string{testBearer("stale-tok-1"), testBearer("stale-tok-2")}, callerMD.Get("authorization"))
			})
		}
	})

	t.Run("dual-assertion auth: codes.Unauthenticated fails in 1 call and scrubs secret across all 4 RPCs", func(t *testing.T) {
		t.Parallel()
		const validCred = "valid-hub-secret-1496"
		const badCred = "bad-hub-secret-1496"

		methods := []struct {
			name string
			call func(ctx context.Context, c *clients.HubClient) error
		}{
			{
				name: "GetContract",
				call: func(ctx context.Context, c *clients.HubClient) error {
					_, err := c.GetContract(ctx, "urn:supercargo:hub:contract:orders", "v1.0.0")
					return err
				},
			},
			{
				name: "ReportAnomaly",
				call: func(ctx context.Context, c *clients.HubClient) error {
					_, err := c.ReportAnomaly(ctx, &hubv1.ReportAnomalyRequest{Urn: "urn:supercargo:hub:product:orders"})
					return err
				},
			},
			{
				name: "GetBlastRadius",
				call: func(ctx context.Context, c *clients.HubClient) error {
					_, err := c.GetBlastRadius(ctx, "urn:supercargo:hub:contract:orders", 1)
					return err
				},
			},
			{
				name: "Ping",
				call: func(ctx context.Context, c *clients.HubClient) error {
					_, err := c.Ping(ctx, "hello")
					return err
				},
			},
		}

		for _, m := range methods {
			t.Run(m.name, func(t *testing.T) {
				t.Parallel()
				mockSrv := &mockHubServer{}
				h := startSubcutaneousHubServer(t, mockSrv, func(_ int32, authHeader string) bool {
					return authHeader == testBearer(validCred)
				})

				client, err := clients.NewHubClient(
					"bufnet",
					clients.WithGRPCConn(h.conn),
					clients.WithToken(badCred),
					clients.WithMaxRetries(3),
					clients.WithRetryDelay(1*time.Millisecond),
				)
				require.NoError(t, err)
				t.Cleanup(func() { _ = client.Close() })

				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()

				err = m.call(ctx, client)
				require.Error(t, err)
				assert.Equal(t, codes.Unauthenticated, status.Code(err))
				assert.Equal(t, int32(1), h.interceptorCalls.Load())
				assert.Contains(t, err.Error(), "Bearer [REDACTED]")
				assert.NotContains(t, err.Error(), badCred)
				for u := err; u != nil; u = errors.Unwrap(u) {
					assert.NotContains(t, u.Error(), badCred)
				}
			})
		}
	})

	t.Run("tokenProvider gRPC Unavailable error or empty token on retry fails closed without retrying and scrubs prior tokens", func(t *testing.T) {
		t.Parallel()

		t.Run("status.Unavailable from tokenProvider on attempt 1 does not retry", func(t *testing.T) {
			t.Parallel()
			const testCred = "provider-attempt1-secret-1496"
			mockSrv := &mockHubServer{}
			h := startSubcutaneousHubServer(t, mockSrv, func(_ int32, _ string) bool { return true })

			var providerCalls atomic.Int32
			client, err := clients.NewHubClient(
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

			_, err = client.GetContract(context.Background(), "urn:supercargo:hub:contract:orders", "v1.0.0")
			require.Error(t, err)
			assert.Equal(t, int32(1), providerCalls.Load())
			assert.Equal(t, int32(0), h.interceptorCalls.Load())
			_, hasStatus := status.FromError(err)
			assert.False(t, hasStatus)
			assert.Contains(t, err.Error(), "Bearer [REDACTED]")
			assert.NotContains(t, err.Error(), testCred)
		})

		t.Run("status.Unavailable from tokenProvider on attempt 2 fails closed and scrubs attempt 1 token", func(t *testing.T) {
			t.Parallel()
			const tok1 = "rot-hub-tok-100"
			const tok2 = "rot-hub-tok-10"
			mockSrv := &mockHubServer{failCount: 5, failCode: codes.Unavailable}
			h := startSubcutaneousHubServer(t, mockSrv, func(_ int32, authHeader string) bool {
				return authHeader == "Bearer "+tok1
			})

			var providerCalls atomic.Int32
			client, err := clients.NewHubClient(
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

			_, err = client.GetContract(context.Background(), "urn:supercargo:hub:contract:orders", "v1.0.0")
			require.Error(t, err)
			assert.Equal(t, int32(2), providerCalls.Load())
			assert.Equal(t, int32(1), h.interceptorCalls.Load())
			_, hasStatus := status.FromError(err)
			assert.False(t, hasStatus)
			assert.Contains(t, err.Error(), "Bearer [REDACTED]")
			assert.NotContains(t, err.Error(), tok1)
			assert.NotContains(t, err.Error(), tok2)
		})

		t.Run("empty token from tokenProvider on attempt 2 fails closed immediately", func(t *testing.T) {
			t.Parallel()
			const tok1 = "rot-hub-valid-1"
			mockSrv := &mockHubServer{failCount: 5, failCode: codes.Unavailable}
			h := startSubcutaneousHubServer(t, mockSrv, func(_ int32, authHeader string) bool {
				return authHeader == "Bearer "+tok1
			})

			var providerCalls atomic.Int32
			client, err := clients.NewHubClient(
				"bufnet",
				clients.WithGRPCConn(h.conn),
				clients.WithMaxRetries(3),
				clients.WithRetryDelay(1*time.Millisecond),
				clients.WithTokenProvider(func(context.Context) (string, error) {
					if providerCalls.Add(1) == 1 {
						return tok1, nil
					}
					return "", nil
				}),
			)
			require.NoError(t, err)
			t.Cleanup(func() { _ = client.Close() })

			_, err = client.ReportAnomaly(context.Background(), &hubv1.ReportAnomalyRequest{Urn: "urn:supercargo:hub:product:orders"})
			require.Error(t, err)
			assert.Contains(t, err.Error(), "token provider returned empty token")
			assert.Equal(t, int32(2), providerCalls.Load())
			assert.Equal(t, int32(1), h.interceptorCalls.Load())
		})
	})

	t.Run("exhausted retries, Ping, URN, and context errors scrub all rotating tokens and preserve codes/sentinels", func(t *testing.T) {
		t.Parallel()

		t.Run("exhausted retries scrub overlapping rotating tokens and urn secrets", func(t *testing.T) {
			t.Parallel()
			const tok1 = "rot-token-1"
			const tok2 = "rot-token-10"
			const urnCred = "urn-secret-1496"
			mockSrv := &mockHubServer{
				customGetContract: func(ctx context.Context, req *hubv1.GetContractRequest) (*hubv1.GetContractResponse, error) {
					return nil, status.Errorf(codes.Unavailable, "server saw %s and %s and %s", tok1, tok2, testBearer(tok2))
				},
			}
			h := startSubcutaneousHubServer(t, mockSrv, func(_ int32, _ string) bool { return true })

			var calls atomic.Int32
			client, err := clients.NewHubClient(
				"bufnet",
				clients.WithGRPCConn(h.conn),
				clients.WithMaxRetries(2),
				clients.WithRetryDelay(1*time.Millisecond),
				clients.WithTokenProvider(func(context.Context) (string, error) {
					if calls.Add(1) == 1 {
						return tok1, nil
					}
					return tok2, nil
				}),
			)
			require.NoError(t, err)
			t.Cleanup(func() { _ = client.Close() })

			_, err = client.GetContract(context.Background(), "urn:supercargo:hub:contract:"+testBearer(urnCred), "v1.0.0")
			require.Error(t, err)
			assert.Equal(t, codes.Unavailable, status.Code(err))
			assert.NotContains(t, err.Error(), tok1)
			assert.NotContains(t, err.Error(), tok2)
			assert.NotContains(t, err.Error(), urnCred)
			assert.Contains(t, err.Error(), "Bearer [REDACTED]")
			assert.NotContains(t, err.Error(), "[REDACTED]0")
		})

		t.Run("Ping scrubs dynamic token from gRPC error and preserves status code", func(t *testing.T) {
			t.Parallel()
			const dynTok = "ping-dynamic-secret-1496"
			mockSrv := &mockHubServer{
				customPing: func(ctx context.Context, req *hubv1.PingRequest) (*hubv1.PingResponse, error) {
					return nil, status.Errorf(codes.Internal, "ping failed for %s and Bearer %s", dynTok, dynTok)
				},
			}
			h := startSubcutaneousHubServer(t, mockSrv, func(_ int32, authHeader string) bool {
				return authHeader == "Bearer "+dynTok
			})

			client, err := clients.NewHubClient(
				"bufnet",
				clients.WithGRPCConn(h.conn),
				clients.WithTokenProvider(func(context.Context) (string, error) {
					return dynTok, nil
				}),
			)
			require.NoError(t, err)
			t.Cleanup(func() { _ = client.Close() })

			_, err = client.Ping(context.Background(), "health")
			require.Error(t, err)
			assert.Equal(t, codes.Internal, status.Code(err))
			assert.Contains(t, err.Error(), "Bearer [REDACTED]")
			assert.NotContains(t, err.Error(), dynTok)
		})

		t.Run("context deadline during retry backoff preserves context.DeadlineExceeded", func(t *testing.T) {
			t.Parallel()
			const rotTok = "backoff-cancel-secret-1496"
			ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
			defer cancel()

			mockSrv := &mockHubServer{
				customGetBlast: func(ctx context.Context, req *hubv1.GetBlastRadiusRequest) (*hubv1.GetBlastRadiusResponse, error) {
					return nil, status.Error(codes.Unavailable, "transient")
				},
			}
			h := startSubcutaneousHubServer(t, mockSrv, func(_ int32, authHeader string) bool {
				return authHeader == "Bearer "+rotTok
			})

			client, err := clients.NewHubClient(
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

			_, err = client.GetBlastRadius(ctx, "urn:supercargo:hub:contract:orders", 1)
			require.Error(t, err)
			assert.True(t, errors.Is(err, context.DeadlineExceeded))
			assert.NotContains(t, err.Error(), rotTok)
		})
	})
}
