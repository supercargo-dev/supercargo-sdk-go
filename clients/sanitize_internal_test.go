package clients

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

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
