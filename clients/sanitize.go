package clients

import (
	"cmp"
	"context"
	"errors"
	"regexp"
	"slices"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var bearerTokenPattern = regexp.MustCompile(`(?i)\bBearer\s+(?:Bearer\s+)*(?:\[REDACTED\]|"[^"]*"|'[^']*'|["'](?:\[REDACTED\]|[^\s"',;\)\]]+)|[^\s"',;\)\]]+)`)

func redactBearer(msg string) string {
	return bearerTokenPattern.ReplaceAllString(msg, "Bearer [REDACTED]")
}

func stripBearerPrefix(token string) string {
	cleaned := strings.TrimSpace(token)
	for {
		if strings.EqualFold(cleaned, "Bearer") {
			return ""
		}
		if len(cleaned) >= 7 && strings.EqualFold(cleaned[:7], "Bearer ") {
			cleaned = strings.TrimSpace(cleaned[7:])
			continue
		}
		return cleaned
	}
}

func isSentinelOverlap(candidate string) bool {
	return strings.Contains("bearer [redacted]", strings.ToLower(candidate))
}

type secretTracker struct {
	seen   map[string]struct{}
	tokens []string
}

func newSecretTracker(initial ...string) *secretTracker {
	t := &secretTracker{}
	t.add(initial...)
	return t
}

func (t *secretTracker) add(secrets ...string) {
	if t == nil {
		return
	}
	for _, secret := range secrets {
		candidate := stripBearerPrefix(secret)
		if len(candidate) < 8 || isSentinelOverlap(candidate) {
			continue
		}
		if t.seen == nil {
			t.seen = make(map[string]struct{})
		}
		if _, exists := t.seen[candidate]; !exists {
			t.seen[candidate] = struct{}{}
			t.tokens = append(t.tokens, candidate)
		}
	}
}

func (t *secretTracker) values() []string {
	if t == nil {
		return nil
	}
	return t.tokens
}

func redactCredentials(msg string, secrets ...string) string {
	var candidates []string
	for _, secret := range secrets {
		candidate := stripBearerPrefix(secret)
		if len(candidate) < 8 || isSentinelOverlap(candidate) {
			continue
		}
		candidates = append(candidates, candidate)
	}
	if len(candidates) > 1 {
		slices.SortFunc(candidates, func(a, b string) int {
			if len(a) != len(b) {
				return cmp.Compare(len(b), len(a))
			}
			return cmp.Compare(a, b)
		})
	}
	redacted := msg
	for _, candidate := range candidates {
		parts := strings.Split(redacted, "[REDACTED]")
		for i, part := range parts {
			parts[i] = strings.ReplaceAll(part, candidate, "[REDACTED]")
		}
		redacted = strings.Join(parts, "[REDACTED]")
	}
	return redactBearer(redacted)
}

type sanitizedContextError struct {
	msg   string
	cause error
}

func (e *sanitizedContextError) Error() string { return e.msg }
func (e *sanitizedContextError) Unwrap() error { return e.cause }

type sanitizedStatusError struct {
	code  codes.Code
	msg   string
	stMsg string
	cause error
}

func (e *sanitizedStatusError) Error() string { return e.msg }
func (e *sanitizedStatusError) Unwrap() error { return e.cause }
func (e *sanitizedStatusError) GRPCStatus() *status.Status {
	return status.New(e.code, e.stMsg)
}

func sanitizedContextSentinel(err error) error {
	switch {
	case errors.Is(err, context.Canceled):
		return context.Canceled
	case errors.Is(err, context.DeadlineExceeded):
		return context.DeadlineExceeded
	default:
		return nil
	}
}

func sanitizeError(err error, secrets ...string) error {
	if err == nil {
		return nil
	}
	if _, direct := err.(interface{ GRPCStatus() *status.Status }); direct {
		if st, ok := status.FromError(err); ok {
			return status.Error(st.Code(), redactCredentials(st.Message(), secrets...))
		}
	}
	if st, ok := status.FromError(err); ok {
		return &sanitizedStatusError{
			code:  st.Code(),
			msg:   redactCredentials(err.Error(), secrets...),
			stMsg: redactCredentials(st.Message(), secrets...),
			cause: sanitizedContextSentinel(err),
		}
	}

	msg := redactCredentials(err.Error(), secrets...)
	switch {
	case errors.Is(err, context.Canceled):
		if err == context.Canceled {
			return context.Canceled
		}
		return &sanitizedContextError{msg: msg, cause: context.Canceled}
	case errors.Is(err, context.DeadlineExceeded):
		if err == context.DeadlineExceeded {
			return context.DeadlineExceeded
		}
		return &sanitizedContextError{msg: msg, cause: context.DeadlineExceeded}
	default:
		return errors.New(msg)
	}
}
