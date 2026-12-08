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

		recBytes, err := sc.MarshalOutboxRecord(env)
		if err != nil {
			const piiSentinel = "pii-sentinel-987654-not-an-email"
			piiEnv := &sc.OutboxEnvelope{
				EventID:     "evt-pii",
				ContractURN: "urn:supercargo:hub:contract:outbox-order:1.0.0",
				Op:          sc.OutboxOpCreate,
				Sequence:    0,
				OccurredAt:  "2026-12-08T05:00:00Z",
				Payload: outboxOrderPayload{
					OrderID:       "ord-1",
					CustomerEmail: piiSentinel + email,
				},
			}
			if piiErr := sc.ValidateOutboxEnvelope(piiEnv); piiErr != nil && strings.Contains(piiErr.Error(), piiSentinel) {
				t.Fatalf("PII sentinel leaked in ValidateOutboxEnvelope error: %s", piiErr.Error())
			}
			return
		}

		if !json.Valid(recBytes) {
			t.Fatalf("MarshalOutboxRecord produced invalid JSON")
		}

		payloadBytes, pErr := env.MarshalPayload()
		if pErr != nil {
			t.Fatalf("MarshalPayload failed after MarshalOutboxRecord succeeded: %v", pErr)
		}
		if !json.Valid(payloadBytes) {
			t.Fatalf("MarshalPayload produced invalid JSON")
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
	})
}
