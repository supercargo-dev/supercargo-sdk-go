package clients

import (
	"strings"
	"testing"
)

func FuzzRedactCredentials(f *testing.F) {
	f.Add("auth failed for Bearer secret-token-1234", "secret-token-1234")
	f.Add("Bearer Bearer nested-secret-xyz", "nested-secret-xyz")
	f.Add("gateway error with raw_secret_987654", "Bearer raw_secret_987654")
	f.Add("short word error failed gateway", "error")
	f.Add("", "")

	f.Fuzz(func(t *testing.T, msg string, secret string) {
		out := redactCredentials(msg, secret)
		if strings.TrimSpace(secret) != "" {
			clean := stripBearerPrefix(secret)
			if len(clean) >= 8 && !isSentinelOverlap(clean) {
				if strings.Contains(out, clean) {
					t.Fatalf("redacted output still contains raw secret %q: %q", clean, out)
				}
			}
		}
		if !strings.Contains(msg, "[[REDACTED]]") && strings.Contains(out, "[[REDACTED]]") {
			t.Fatalf("redacted output corrupted sentinel with double brackets: %q", out)
		}
		// Any unredacted Bearer <token> substring must be scrubbed.
		strippedOut := strings.ReplaceAll(out, "Bearer [REDACTED]", "")
		if bearerTokenPattern.MatchString(strippedOut) {
			t.Fatalf("redacted output still matches bearerTokenPattern: %q", out)
		}
	})
}

func FuzzValidateGatewayURN(f *testing.F) {
	f.Add("urn:supercargo:hub:contract:orders")
	f.Add("urn:supercargo:hub:contract:orders:1.0.0")
	f.Add("urn:sc:hub:contract:orders") // urn:sc:allow-legacy-test
	f.Add("Bearer leaked-token-in-urn-12345")
	f.Add("")
	f.Add("urn:supercargo:hub:contract:" + strings.Repeat("a", 129))

	f.Fuzz(func(t *testing.T, urn string) {
		err := validateGatewayURN(urn)
		if err == nil {
			if !gatewayURNPattern.MatchString(urn) {
				t.Fatalf("accepted URN %q that does not match canonical regex", urn)
			}
			parts := strings.Split(urn, ":")
			if len(parts) < 5 {
				t.Fatalf("accepted URN %q with < 5 segments", urn)
			}
			for _, p := range parts {
				if len(p) > maxURNSegmentLen {
					t.Fatalf("accepted URN %q with segment > %d bytes", urn, maxURNSegmentLen)
				}
			}
		} else {
			if strings.Contains(urn, "Bearer ") {
				// Ensure Bearer tokens embedded in malformed URNs never pass through unscrubbed.
				if bearerTokenPattern.MatchString(err.Error()) && !strings.Contains(err.Error(), "Bearer [REDACTED]") {
					t.Fatalf("URN error leaked Bearer credential: %v", err)
				}
			}
		}
	})
}
