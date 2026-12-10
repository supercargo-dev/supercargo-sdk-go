package clients

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const internalTestAuthScheme = "Bearer"

func internalTestBearer(tok string) string {
	return internalTestAuthScheme + " " + tok
}

func TestSanitizeError_UnwrapAndTokenScrubbing(t *testing.T) {
	t.Parallel()

	t.Run("nil error returns nil", func(t *testing.T) {
		t.Parallel()
		assert.NoError(t, sanitizeError(nil, "secret-token-12345"))
	})

	t.Run("direct status error preserves gRPC code and scrubs Bearer and raw secrets", func(t *testing.T) {
		t.Parallel()
		const secret = "my-secret-token-999"
		raw := status.Errorf(codes.Unauthenticated, "bad header Bearer %s and raw %s", secret, secret)
		sanitized := sanitizeError(raw, secret)
		require.Error(t, sanitized)
		assert.Equal(t, codes.Unauthenticated, status.Code(sanitized))
		assert.Contains(t, sanitized.Error(), "Bearer [REDACTED]")
		assert.NotContains(t, sanitized.Error(), secret)
		for u := sanitized; u != nil; u = errors.Unwrap(u) {
			assert.NotContains(t, u.Error(), secret)
		}
	})

	t.Run("wrapped status error with context sentinel preserves both code and sentinel without secret leak", func(t *testing.T) {
		t.Parallel()
		const secret = "wrapped-secret-token-888"
		inner := status.Errorf(codes.DeadlineExceeded, "upstream timeout for Bearer %s", secret)
		wrapped := fmt.Errorf("outer call %s failed: %w", secret, inner)
		sanitized := sanitizeError(wrapped, secret)
		require.Error(t, sanitized)
		assert.Equal(t, codes.DeadlineExceeded, status.Code(sanitized))
		assert.NotContains(t, sanitized.Error(), secret)
		for u := sanitized; u != nil; u = errors.Unwrap(u) {
			assert.NotContains(t, u.Error(), secret)
		}
	})

	t.Run("wrapped context.DeadlineExceeded preserves sentinel and scrubs secret from unwrap chain", func(t *testing.T) {
		t.Parallel()
		const secret = "provider-secret-token-777"
		wrapped := fmt.Errorf("oauth refresh failed for Bearer %s and %s: %w", secret, secret, context.DeadlineExceeded)
		sanitized := sanitizeError(wrapped, secret)
		require.Error(t, sanitized)
		assert.True(t, errors.Is(sanitized, context.DeadlineExceeded))
		assert.Contains(t, sanitized.Error(), "Bearer [REDACTED]")
		assert.NotContains(t, sanitized.Error(), secret)
		for u := sanitized; u != nil; u = errors.Unwrap(u) {
			assert.NotContains(t, u.Error(), secret)
		}
	})

	t.Run("short secrets < 8 chars do not corrupt English words while nested Bearer is scrubbed", func(t *testing.T) {
		t.Parallel()
		msg := "gateway error failed on Bearer Bearer tok1 and short"
		redacted := redactCredentials(msg, "error", "short", "Bearer tok1")
		assert.Equal(t, "gateway error failed on Bearer [REDACTED] and short", redacted)
	})

	t.Run("space-containing secret inside Bearer prefix is scrubbed completely", func(t *testing.T) {
		t.Parallel()
		const secret = "my secret token-1234"
		msg := "auth failed: Bearer " + secret
		redacted := redactCredentials(msg, secret)
		assert.Equal(t, "auth failed: Bearer [REDACTED]", redacted)
		assert.NotContains(t, redacted, secret)
		assert.NotContains(t, redacted, "secret token")
	})

	t.Run("sentinel-overlapping secrets do not corrupt Bearer [REDACTED]", func(t *testing.T) {
		t.Parallel()
		msg := "auth failed: Bearer secret-12345678"
		for _, overlap := range []string{"REDACTED", "[REDACTE", "EDACTED]", "Bearer ["} {
			redacted := redactCredentials(msg, overlap)
			assert.Equal(t, "auth failed: Bearer [REDACTED]", redacted, "overlap secret %q", overlap)
			assert.NotContains(t, redacted, "[[REDACTED]]")
		}
	})

	t.Run("unclosed quotes after Bearer are scrubbed", func(t *testing.T) {
		t.Parallel()
		assert.Equal(t, "auth failed: Bearer [REDACTED]", redactCredentials(`auth failed: Bearer "secret-123`, "secret-123"))
		assert.Equal(t, "auth failed: Bearer [REDACTED]", redactCredentials(`auth failed: Bearer 'secret-123`, "secret-123"))
		assert.Equal(t, "auth failed: Bearer [REDACTED]", redactCredentials(`auth failed: Bearer "secret-123`))
		assert.Equal(t, "auth failed: Bearer [REDACTED]", redactCredentials(`auth failed: Bearer 'secret-123`))
	})

	t.Run("caller-bracketed secret is redacted cleanly", func(t *testing.T) {
		t.Parallel()
		out := redactCredentials("[secret-1234]", "secret-1234")
		assert.Equal(t, "[[REDACTED]]", out)
		assert.NotContains(t, out, "secret-1234")
	})

	t.Run("partial sentinel boundary overlap preserves existing [REDACTED] marker", func(t *testing.T) {
		t.Parallel()
		out := redactCredentials("[REDACTED]x]", "REDACTED]x")
		assert.Equal(t, "[REDACTED]x]", out)
		assert.NotContains(t, out, "[[REDACTED]]")
	})
}

func TestSecretTracker_AndLongestFirstRedaction(t *testing.T) {
	t.Parallel()

	t.Run("longest-first scrubbing prevents partial suffix fragments and does not mutate caller slice", func(t *testing.T) {
		t.Parallel()
		secrets := []string{"rot-token-1", "rot-token-10", "rot-token-100"}
		original := append([]string(nil), secrets...)
		msg := "failed tokens: rot-token-100, rot-token-10, rot-token-1"

		redacted := redactCredentials(msg, secrets...)
		assert.Equal(t, "failed tokens: [REDACTED], [REDACTED], [REDACTED]", redacted)
		assert.Equal(t, original, secrets, "caller slice must not be mutated")
	})

	t.Run("secretTracker deduplicates, normalizes Bearer prefix, and ignores short or sentinel-overlapping tokens", func(t *testing.T) {
		t.Parallel()
		var nilTracker *secretTracker
		assert.Nil(t, nilTracker.values())

		tracker := newSecretTracker("  "+internalTestBearer("static-secret-1234")+"  ", "short", "REDACTED")
		assert.Equal(t, []string{"static-secret-1234"}, tracker.values())

		tracker.add("static-secret-1234", internalTestBearer("rot-token-1"), "rot-token-10", "  ")
		vals := tracker.values()
		assert.Len(t, vals, 3)
		assert.Contains(t, vals, "static-secret-1234")
		assert.Contains(t, vals, "rot-token-1")
		assert.Contains(t, vals, "rot-token-10")
	})
}

func TestAttachAuthMetadata_ReplacementAndNilGuard(t *testing.T) {
	t.Parallel()

	t.Run("replaces single and multi-value authorization headers without mutating caller map or dropping unrelated headers", func(t *testing.T) {
		t.Parallel()
		callerMD := metadata.Pairs(
			"authorization", internalTestBearer("stale-tok-1"),
			"authorization", internalTestBearer("stale-tok-2"),
			"x-trace-id", "trace-abc-123",
		)
		ctx := metadata.NewOutgoingContext(context.Background(), callerMD)
		opts := &clientOptions{token: internalTestBearer("fresh-token-999")}

		authCtx, resolved, err := attachAuthMetadataWithToken(ctx, opts)
		require.NoError(t, err)
		assert.Equal(t, "fresh-token-999", resolved)

		outMD, ok := metadata.FromOutgoingContext(authCtx)
		require.True(t, ok)
		assert.Equal(t, []string{internalTestBearer("fresh-token-999")}, outMD.Get("authorization"))
		assert.Equal(t, []string{"trace-abc-123"}, outMD.Get("x-trace-id"))

		assert.Equal(t, []string{internalTestBearer("stale-tok-1"), internalTestBearer("stale-tok-2")}, callerMD.Get("authorization"), "caller MD map must not be mutated")
	})

	t.Run("handles metadata.NewOutgoingContext(ctx, nil) without panicking", func(t *testing.T) {
		t.Parallel()
		ctx := metadata.NewOutgoingContext(context.Background(), nil)
		opts := &clientOptions{
			tokenProvider: func(context.Context) (string, error) {
				return "provider-fresh-token-123", nil
			},
		}

		authCtx, resolved, err := attachAuthMetadataWithToken(ctx, opts)
		require.NoError(t, err)
		assert.Equal(t, "provider-fresh-token-123", resolved)

		outMD, ok := metadata.FromOutgoingContext(authCtx)
		require.True(t, ok)
		assert.Equal(t, []string{internalTestBearer("provider-fresh-token-123")}, outMD.Get("authorization"))
	})

	t.Run("no auth configured passes context through untouched", func(t *testing.T) {
		t.Parallel()
		ctx := metadata.Pairs("x-trace-id", "trace-pass-through")
		outCtx := metadata.NewOutgoingContext(context.Background(), ctx)

		gotCtx, resolved, err := attachAuthMetadataWithToken(outCtx, &clientOptions{})
		require.NoError(t, err)
		assert.Empty(t, resolved)
		md, ok := metadata.FromOutgoingContext(gotCtx)
		require.True(t, ok)
		assert.Empty(t, md.Get("authorization"))
		assert.Equal(t, []string{"trace-pass-through"}, md.Get("x-trace-id"))
	})

	t.Run("whitespace-only static token fails closed", func(t *testing.T) {
		t.Parallel()
		_, _, err := attachAuthMetadataWithToken(context.Background(), &clientOptions{token: "Bearer   "})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "configured bearer token cannot be empty")
	})
}

func TestAttachAuthMetadata_ProviderErrorsNoGRPCStatusWrap(t *testing.T) {
	t.Parallel()

	t.Run("gRPC status error from tokenProvider is scrubbed and does not expose GRPCStatus()", func(t *testing.T) {
		t.Parallel()
		const providerCred = "provider-secret-999"
		opts := &clientOptions{
			tokenProvider: func(context.Context) (string, error) {
				return "", status.Errorf(codes.Unavailable, "oidc down for %s %s", internalTestAuthScheme, providerCred)
			},
		}

		_, _, err := attachAuthMetadataWithToken(context.Background(), opts)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "failed to acquire token from token provider:")
		assert.Contains(t, err.Error(), "Bearer [REDACTED]")
		assert.NotContains(t, err.Error(), providerCred)
		_, hasStatus := status.FromError(err)
		assert.False(t, hasStatus, "provider error must not wrap or expose GRPCStatus()")
		for u := err; u != nil; u = errors.Unwrap(u) {
			assert.NotContains(t, u.Error(), providerCred)
		}
	})

	t.Run("partial token plus wrapped context.DeadlineExceeded scrubs rawToken and preserves sentinel", func(t *testing.T) {
		t.Parallel()
		const partialCred = "partial-provider-secret-888"
		opts := &clientOptions{
			tokenProvider: func(context.Context) (string, error) {
				return partialCred, fmt.Errorf("refresh timed out for %s: %w", partialCred, context.DeadlineExceeded)
			},
		}

		_, _, err := attachAuthMetadataWithToken(context.Background(), opts)
		require.Error(t, err)
		assert.True(t, errors.Is(err, context.DeadlineExceeded))
		assert.NotContains(t, err.Error(), partialCred)
		_, hasStatus := status.FromError(err)
		assert.False(t, hasStatus)
		for u := err; u != nil; u = errors.Unwrap(u) {
			assert.NotContains(t, u.Error(), partialCred)
		}
	})

	t.Run("Bearer-only token from provider fails closed", func(t *testing.T) {
		t.Parallel()
		opts := &clientOptions{
			tokenProvider: func(context.Context) (string, error) {
				return "Bearer   ", nil
			},
		}

		_, _, err := attachAuthMetadataWithToken(context.Background(), opts)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "token provider returned empty token")
	})
}
