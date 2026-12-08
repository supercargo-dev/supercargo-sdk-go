package sc_test

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/supercargo-dev/supercargo-sdk-go/sc"
)

func FuzzValidateOutboxEnvelope(f *testing.F) {
	f.Add(
		"evt-fuzz-1",
		"urn:supercargo:hub:contract:outbox-order:1.0.0",
		"c",
		int64(0),
		"2026-12-08T05:00:00Z",
		`{"order_id":"ord-1","amount_cents":10}`,
		"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
	)
	f.Add(
		"evt-fuzz-2",
		"urn:sc:hub:contract:legacy:1.0.0",
		"d",
		int64(-1),
		"2026-12-08T05:00:00+02:00",
		`[]`,
		"00-00000000000000000000000000000000-00f067aa0ba902b7-01",
	)
	f.Add(
		"evt-fuzz-3",
		"urn:supercargo:hub:contract:outbox-order:1.0.0",
		"u",
		int64(5),
		"2026-12-08T05:00:00.123456Z",
		`{"order_id":"ord-2"} trailing`,
		"",
	)

	const fuzzAuthMarker = "fuzzcred987654"
	const rawPayloadMarker = "RAW_PAYLOAD_MARKER"
	const authPrefix = "Bearer "

	f.Fuzz(func(t *testing.T, eventID, urn, op string, seq int64, occurredAt, rawPayload, traceparent string) {
		env := &sc.OutboxEnvelope{
			EventID:     eventID,
			ContractURN: urn,
			Op:          sc.OutboxOp(op),
			Sequence:    seq,
			OccurredAt:  occurredAt,
			Payload:     json.RawMessage(rawPayload),
			Traceparent: traceparent,
		}
		err := sc.ValidateOutboxEnvelope(env)
		if err == nil {
			if !env.Op.IsValid() || env.Sequence < 0 {
				t.Fatalf("accepted invalid envelope: op=%q seq=%d", env.Op, env.Sequence)
			}
		}

		// Verify auth-header token redaction on header error paths
		bearerEnv := &sc.OutboxEnvelope{
			EventID:     "evt-bearer",
			ContractURN: authPrefix + fuzzAuthMarker + " " + urn,
			Op:          sc.OutboxOp(authPrefix + fuzzAuthMarker),
			Sequence:    0,
			OccurredAt:  occurredAt,
			Payload:     json.RawMessage(`{"data":"` + rawPayloadMarker + `"}` + rawPayload),
			Traceparent: authPrefix + fuzzAuthMarker,
		}
		if bErr := sc.ValidateOutboxEnvelope(bearerEnv); bErr != nil {
			msg := bErr.Error()
			if strings.Contains(msg, fuzzAuthMarker) {
				t.Fatalf("auth-header token leaked in error: %s", msg)
			}
			if strings.Contains(msg, rawPayloadMarker) {
				t.Fatalf("raw payload marker leaked in error: %s", msg)
			}
		}
	})
}

func FuzzMarshalOutboxRecord(f *testing.F) {
	f.Add(
		"evt-1",
		"urn:supercargo:hub:contract:outbox-order:1.0.0",
		"c",
		int64(0),
		"2026-12-08T05:00:00Z",
		"ord-1",
		"buyer@example.com",
		int64(100),
		"notes",
		"",
	)
	f.Add(
		"evt-2",
		"urn:supercargo:hub:contract:outbox-order:1.0.0",
		"d",
		int64(42),
		"2026-12-08T05:00:00+00:00",
		"ord-2",
		"",
		int64(0),
		"",
		"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
	)

	f.Fuzz(func(t *testing.T, eventID, urn, op string, seq int64, occurredAt, orderID, email string, amount int64, notes, tp string) {
		env := &sc.OutboxEnvelope{
			EventID:     eventID,
			ContractURN: urn,
			Op:          sc.OutboxOp(op),
			Sequence:    seq,
			OccurredAt:  occurredAt,
			Traceparent: tp,
			Payload: outboxOrderPayload{
				OrderID:       orderID,
				CustomerEmail: email,
				AmountCents:   amount,
				Notes:         notes,
			},
		}

		// 1. Strict mode: fail closed on invalid input, round-trip valid input
		recBytes, err := sc.MarshalOutboxRecord(env, sc.WithValidationMode(sc.OutboxValidationStrict))
		if err != nil {
			const piiSentinel = "pii-sentinel-987654-not-an-email"
			const authPrefix = "Bearer "
			const authMarker = "fuzz-tok-987654"
			piiEnv := &sc.OutboxEnvelope{
				EventID:     "evt-pii",
				ContractURN: "urn:supercargo:hub:contract:outbox-order:1.0.0",
				Op:          sc.OutboxOpCreate,
				Sequence:    0,
				OccurredAt:  "2026-12-08T05:00:00Z",
				Payload: outboxOrderPayload{
					OrderID:       "ord-1",
					CustomerEmail: piiSentinel + strings.ReplaceAll(email, "@", "_"),
				},
			}
			if _, piiErr := sc.MarshalOutboxRecord(piiEnv, sc.WithValidationMode(sc.OutboxValidationStrict)); piiErr == nil {
				t.Fatalf("expected strict MarshalOutboxRecord error for invalid PII")
			} else if strings.Contains(piiErr.Error(), piiSentinel) {
				t.Fatalf("PII sentinel leaked in strict MarshalOutboxRecord error: %s", piiErr.Error())
			}

			bearerNotesEnv := &sc.OutboxEnvelope{
				EventID:     "evt-notes-bearer",
				ContractURN: "urn:supercargo:hub:contract:outbox-order:1.0.0",
				Op:          sc.OutboxOpCreate,
				Sequence:    0,
				OccurredAt:  "2026-12-08T05:00:00Z",
				Payload: outboxOrderPayload{
					OrderID:       "ord-1",
					CustomerEmail: "buyer@example.com",
					Notes:         authPrefix + authMarker + "-overflow",
				},
			}
			if _, nErr := sc.MarshalOutboxRecord(bearerNotesEnv, sc.WithValidationMode(sc.OutboxValidationStrict)); nErr == nil {
				t.Fatalf("expected strict MarshalOutboxRecord error for Notes overflow")
			} else if strings.Contains(nErr.Error(), authMarker) {
				t.Fatalf("auth token leaked in strict MarshalOutboxRecord error: %s", nErr.Error())
			}
		} else {
			if !json.Valid(recBytes) {
				t.Fatalf("strict MarshalOutboxRecord produced invalid JSON")
			}

			payloadBytes, pErr := env.MarshalPayload(sc.WithValidationMode(sc.OutboxValidationStrict))
			if pErr != nil {
				t.Fatalf("strict MarshalPayload failed after MarshalOutboxRecord succeeded: %v", pErr)
			}
			if !json.Valid(payloadBytes) {
				t.Fatalf("strict MarshalPayload produced invalid JSON")
			}

			var wire struct {
				EventID     string          `json:"event_id"`
				ContractURN string          `json:"contract_urn"`
				Op          sc.OutboxOp     `json:"op"`
				Sequence    int64           `json:"sequence"`
				OccurredAt  string          `json:"occurred_at"`
				Payload     json.RawMessage `json:"payload"`
				Traceparent string          `json:"traceparent"`
			}
			if uErr := json.Unmarshal(recBytes, &wire); uErr != nil {
				t.Fatalf("round-trip unmarshal failed: %v", uErr)
			}
			reconstructed := &sc.OutboxEnvelope{
				EventID:     wire.EventID,
				ContractURN: wire.ContractURN,
				Op:          wire.Op,
				Sequence:    wire.Sequence,
				OccurredAt:  wire.OccurredAt,
				Payload:     wire.Payload,
				Traceparent: wire.Traceparent,
			}
			if vErr := sc.ValidateOutboxEnvelope(reconstructed, sc.WithContractModel((*outboxOrderPayload)(nil))); vErr != nil {
				t.Fatalf("round-trip ValidateOutboxEnvelope failed: %v", vErr)
			}
		}

		// 2. Observe mode: succeeds with valid JSON and invokes redacted callback on errors
		var obsErr error
		obsBytes, obsMarshalErr := sc.MarshalOutboxRecord(
			env,
			sc.WithValidationMode(sc.OutboxValidationObserve),
			sc.WithOnValidationError(func(e error) { obsErr = e }),
		)
		if obsMarshalErr != nil {
			t.Fatalf("observe MarshalOutboxRecord failed unexpectedly: %v", obsMarshalErr)
		}
		if !json.Valid(obsBytes) {
			t.Fatalf("observe MarshalOutboxRecord produced invalid JSON")
		}
		if err != nil && obsErr == nil {
			t.Fatalf("observe mode failed to invoke OnValidationError when strict mode failed")
		}
		obsPayloadBytes, obsPayloadErr := env.MarshalPayload(
			sc.WithValidationMode(sc.OutboxValidationObserve),
			sc.WithOnValidationError(func(e error) {}),
		)
		if obsPayloadErr != nil || !json.Valid(obsPayloadBytes) {
			t.Fatalf("observe MarshalPayload failed or produced invalid JSON: %v", obsPayloadErr)
		}

		// Observe mode redaction invariant on callback errors (PII, auth marker, payload key/value)
		const obsPIISentinel = "obs-pii-sentinel-112233"
		const obsAuthPrefix = "Bearer "
		const obsAuthMarker = "obs-tok-445566"
		const obsPayloadKey = "raw_tok_key"
		const obsPayloadVal = "raw_tok_val_778899"
		obsRedactEnv := &sc.OutboxEnvelope{
			EventID:     "evt-obs-redact",
			ContractURN: obsAuthPrefix + obsAuthMarker + " " + urn,
			Op:          sc.OutboxOpCreate,
			Sequence:    0,
			OccurredAt:  "2026-12-08T05:00:00Z",
			Payload: outboxOrderPayload{
				OrderID:       "ord-1",
				CustomerEmail: obsPIISentinel + email,
			},
		}
		var obsCallbackErr error
		if _, rMarshalErr := sc.MarshalOutboxRecord(
			obsRedactEnv,
			sc.WithValidationMode(sc.OutboxValidationObserve),
			sc.WithOnValidationError(func(e error) { obsCallbackErr = e }),
		); rMarshalErr != nil {
			t.Fatalf("observe MarshalOutboxRecord failed on redact env: %v", rMarshalErr)
		}
		if obsCallbackErr != nil {
			msg := obsCallbackErr.Error()
			if strings.Contains(msg, obsAuthMarker) || strings.Contains(msg, obsPIISentinel) {
				t.Fatalf("observe callback leaked sensitive data: %s", msg)
			}
		}

		var obsPIIErr error
		obsPIIOnlyEnv := &sc.OutboxEnvelope{
			EventID:     "evt-obs-pii-only",
			ContractURN: "urn:supercargo:hub:contract:outbox-order:1.0.0",
			Op:          sc.OutboxOpCreate,
			Sequence:    0,
			OccurredAt:  "2026-12-08T05:00:00Z",
			Payload: outboxOrderPayload{
				OrderID:       "ord-1",
				CustomerEmail: obsPIISentinel + strings.ReplaceAll(email, "@", "_"),
			},
		}
		if _, pErr := sc.MarshalOutboxRecord(
			obsPIIOnlyEnv,
			sc.WithValidationMode(sc.OutboxValidationObserve),
			sc.WithOnValidationError(func(e error) { obsPIIErr = e }),
		); pErr != nil {
			t.Fatalf("observe MarshalOutboxRecord failed on PII env: %v", pErr)
		}
		if obsPIIErr == nil || strings.Contains(obsPIIErr.Error(), obsPIISentinel) {
			t.Fatalf("observe callback failed or leaked PII sentinel: %v", obsPIIErr)
		}

		var obsRawErr error
		obsRawEnv := &sc.OutboxEnvelope{
			EventID:     "evt-obs-raw",
			ContractURN: "urn:supercargo:hub:contract:outbox-order:1.0.0",
			Op:          sc.OutboxOpCreate,
			Sequence:    0,
			OccurredAt:  "2026-12-08T05:00:00Z",
			Payload:     json.RawMessage(`{"order_id":123,"` + obsPayloadKey + `":"` + obsPayloadVal + `"}`),
		}
		obsRawBytes, obsRawMarshalErr := sc.MarshalOutboxRecord(
			obsRawEnv,
			sc.WithValidationMode(sc.OutboxValidationObserve),
			sc.WithContractModel((*outboxOrderPayload)(nil)),
			sc.WithOnValidationError(func(e error) { obsRawErr = e }),
		)
		if obsRawMarshalErr != nil || !json.Valid(obsRawBytes) {
			t.Fatalf("observe MarshalOutboxRecord failed on raw payload: %v", obsRawMarshalErr)
		}
		if obsRawErr == nil {
			t.Fatalf("expected observe callback error on contract type mismatch")
		}
		msg := obsRawErr.Error()
		if strings.Contains(msg, obsPayloadKey) || strings.Contains(msg, obsPayloadVal) {
			t.Fatalf("observe callback leaked raw payload: %s", msg)
		}

		// 3. Off mode: zero panics and valid JSON when err == nil
		offBytes, offErr := sc.MarshalOutboxRecord(env, sc.WithValidationMode(sc.OutboxValidationOff))
		if offErr == nil && !json.Valid(offBytes) {
			t.Fatalf("off MarshalOutboxRecord produced invalid JSON")
		}
		offPayloadBytes, offPayloadErr := env.MarshalPayload(sc.WithValidationMode(sc.OutboxValidationOff))
		if offPayloadErr == nil && !json.Valid(offPayloadBytes) {
			t.Fatalf("off MarshalPayload produced invalid JSON")
		}
	})
}
