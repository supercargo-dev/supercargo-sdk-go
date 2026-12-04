package clients

import (
	"math/rand"
	"time"

	"google.golang.org/grpc/codes"
)

const maxBackoffDelay = 5 * time.Second

// isRetryableStatusCode checks if a gRPC status code is transient and retryable.
func isRetryableStatusCode(code codes.Code) bool {
	return code == codes.Unavailable || code == codes.ResourceExhausted || code == codes.DeadlineExceeded
}

// computeBackoff calculates jittered exponential backoff: capped * (0.5 + 0.5 * rand.Float64())
// where capped = min(baseDelay * 2^(attempt-1), maxBackoffDelay).
func computeBackoff(baseDelay time.Duration, attempt int) time.Duration {
	if baseDelay <= 0 {
		return 0
	}
	if attempt <= 0 {
		attempt = 1
	}

	var capped time.Duration
	if baseDelay >= maxBackoffDelay {
		capped = maxBackoffDelay
	} else {
		shift := attempt - 1
		if shift > 30 {
			shift = 30
		}
		capped = baseDelay * (1 << shift)
		if capped > maxBackoffDelay || capped <= 0 {
			capped = maxBackoffDelay
		}
	}

	jitter := 0.5 + 0.5*rand.Float64()
	delay := time.Duration(float64(capped) * jitter)
	if delay > capped {
		delay = capped
	}
	return delay
}
