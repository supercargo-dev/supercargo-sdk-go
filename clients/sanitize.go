package clients

import (
	"context"
	"errors"
	"regexp"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var bearerTokenPattern = regexp.MustCompile(`(?i)\bBearer\s+(?:Bearer\s+)*(?:\[REDACTED\]|"[^"]*"|'[^']*'|[^\s"',;\)\]]+)`)

func redactBearer(msg string) string {
	return bearerTokenPattern.ReplaceAllString(msg, "Bearer [REDACTED]")
}

func stripBearerPrefix(token string) string {
	cleaned := strings.TrimSpace(token)
	for len(cleaned) >= 7 && strings.EqualFold(cleaned[:7], "Bearer ") {
		cleaned = strings.TrimSpace(cleaned[7:])
	}
	return cleaned
}

func extractSecretCandidates(secret string) []string {
	trimmed := strings.TrimSpace(secret)
	if trimmed == "" {
		return nil
	}
	stripped := stripBearerPrefix(trimmed)
	if stripped == "" || stripped == trimmed {
		return []string{trimmed}
	}
	return []string{trimmed, stripped}
}

func redactCredentials(msg string, secrets ...string) string {
	redacted := redactBearer(msg)
	for _, secret := range secrets {
		for _, candidate := range extractSecretCandidates(secret) {
			if len(candidate) < 8 || strings.EqualFold(candidate, "bearer") || strings.EqualFold(candidate, "[redacted]") {
				continue
			}
			redacted = strings.ReplaceAll(redacted, candidate, "[REDACTED]")
		}
	}
	return redacted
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
