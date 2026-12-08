package sc_test

import (
	"encoding/json"
	"errors"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/supercargo-dev/supercargo-sdk-go/sc"
)

var pinnedOutboxTime = time.Date(2026, 12, 8, 5, 0, 0, 123456000, time.UTC)

type outboxOrderPayload struct {
	_             struct{} `supercargo.contract:"urn=urn:supercargo:hub:contract:outbox-order,version=1.0.0"`
	OrderID       string   `json:"order_id" supercargo.field:"primary_key,not_empty"`
	CustomerEmail string   `json:"customer_email" supercargo.field:"pii=true,not_empty,pattern=^[^@]+@[^@]+\\.[^@]+$"`
	AmountCents   int64    `json:"amount_cents" supercargo.field:"gte=0"`
	Notes         string   `json:"notes" supercargo.field:"max_length=20"`
}

func TestOutboxEnvelope_Subcutaneous_HappyPath(t *testing.T) {
	t.Parallel()

	assert.Equal(t, sc.OutboxOp("c"), sc.OutboxOpCreate)
	assert.Equal(t, sc.OutboxOp("u"), sc.OutboxOpUpdate)
	assert.Equal(t, sc.OutboxOp("d"), sc.OutboxOpDelete)
	assert.True(t, sc.OutboxOpCreate.IsValid())
	assert.True(t, sc.OutboxOpUpdate.IsValid())
	assert.True(t, sc.OutboxOpDelete.IsValid())
	assert.False(t, sc.OutboxOp("").IsValid())
	assert.False(t, sc.OutboxOp("x").IsValid())
	assert.Equal(t, "c", sc.OutboxOpCreate.String())

	const validTP = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	payload := outboxOrderPayload{
		OrderID:       "ord-1001",
		CustomerEmail: "buyer@example.com",
		AmountCents:   2500,
		Notes:         "priority",
	}

	cet := time.FixedZone("CET", 3600)
	env, err := sc.NewOutboxEnvelope(
		"0193a2b0-0000-7000-8000-000000000001",
		"urn:supercargo:hub:contract:outbox-order:1.0.0",
		sc.OutboxOpCreate,
		0,
		pinnedOutboxTime.In(cet),
		payload,
		sc.WithTraceparent(validTP),
	)
	require.NoError(t, err)
	require.NotNil(t, env)
	assert.Equal(t, "2026-12-08T05:00:00.123456Z", env.OccurredAt)
	assert.Equal(t, validTP, env.Traceparent)
	assert.NoError(t, sc.ValidateOutboxEnvelope(env))

	// Pointer payload + OutboxOpUpdate + omitted traceparent
	envUpdate, err := sc.NewOutboxEnvelope(
		"evt-update-1",
		"urn:supercargo:hub:contract:outbox-order",
		sc.OutboxOpUpdate,
		42,
		pinnedOutboxTime,
		&payload,
	)
	require.NoError(t, err)
	assert.Empty(t, envUpdate.Traceparent)

	rawWire, err := json.Marshal(envUpdate)
	require.NoError(t, err)
	var wireMap map[string]any
	require.NoError(t, json.Unmarshal(rawWire, &wireMap))
	assert.Contains(t, wireMap, "event_id")
	assert.Contains(t, wireMap, "contract_urn")
	assert.Contains(t, wireMap, "op")
	assert.Contains(t, wireMap, "sequence")
	assert.Contains(t, wireMap, "occurred_at")
	assert.Contains(t, wireMap, "payload")
	assert.NotContains(t, wireMap, "traceparent")

	// Zero occurredAt fails closed in NewOutboxEnvelope
	_, err = sc.NewOutboxEnvelope(
		"evt-zero-time",
		"urn:supercargo:hub:contract:outbox-order",
		sc.OutboxOpCreate,
		1,
		time.Time{},
		payload,
	)
	require.Error(t, err)
	var valErr *sc.ValidationError
	require.ErrorAs(t, err, &valErr)
	assert.Equal(t, "occurred_at", valErr.Field)
}

func TestValidateOutboxEnvelope_HeaderMatrix(t *testing.T) {
	t.Parallel()

	baseEnv := func() *sc.OutboxEnvelope {
		return &sc.OutboxEnvelope{
			EventID:     "evt-001",
			ContractURN: "urn:supercargo:hub:contract:outbox-order:1.0.0",
			Op:          sc.OutboxOpCreate,
			Sequence:    0,
			OccurredAt:  "2026-12-08T05:00:00Z",
			Payload:     json.RawMessage(`{"order_id":"ord-1"}`),
		}
	}

	t.Run("nil_envelope", func(t *testing.T) {
		t.Parallel()
		err := sc.ValidateOutboxEnvelope(nil)
		require.Error(t, err)
		var valErr *sc.ValidationError
		require.ErrorAs(t, err, &valErr)
		assert.Equal(t, "envelope", valErr.Field)
		assert.Equal(t, "notNull", valErr.Constraint)
	})

	longSeg := strings.Repeat("a", 129)
	cases := []struct {
		name       string
		mutate     func(*sc.OutboxEnvelope)
		wantErr    bool
		wantField  string
		wantConstr string
	}{
		{
			name:    "valid_rfc3339_nano_and_plus_zero",
			mutate:  func(e *sc.OutboxEnvelope) { e.OccurredAt = "2026-12-08T05:00:00.123456789+00:00" },
			wantErr: false,
		},
		{
			name:       "empty_event_id",
			mutate:     func(e *sc.OutboxEnvelope) { e.EventID = "" },
			wantErr:    true,
			wantField:  "event_id",
			wantConstr: "notNull",
		},
		{
			name:       "whitespace_only_event_id",
			mutate:     func(e *sc.OutboxEnvelope) { e.EventID = "   \t  " },
			wantErr:    true,
			wantField:  "event_id",
			wantConstr: "notNull",
		},
		{
			name:       "leading_space_event_id",
			mutate:     func(e *sc.OutboxEnvelope) { e.EventID = " evt-1" },
			wantErr:    true,
			wantField:  "event_id",
			wantConstr: "format",
		},
		{
			name:       "control_char_event_id",
			mutate:     func(e *sc.OutboxEnvelope) { e.EventID = "evt\n1" },
			wantErr:    true,
			wantField:  "event_id",
			wantConstr: "format",
		},
		{
			name:       "del_char_event_id",
			mutate:     func(e *sc.OutboxEnvelope) { e.EventID = "evt\x7f1" },
			wantErr:    true,
			wantField:  "event_id",
			wantConstr: "format",
		},
		{
			name:       "legacy_urn_sc_rejected",
			mutate:     func(e *sc.OutboxEnvelope) { e.ContractURN = "urn:sc:hub:contract:order:v1" },
			wantErr:    true,
			wantField:  "contract_urn",
			wantConstr: "urn",
		},
		{
			name:       "urn_too_few_segments",
			mutate:     func(e *sc.OutboxEnvelope) { e.ContractURN = "urn:supercargo:hub:contract" },
			wantErr:    true,
			wantField:  "contract_urn",
			wantConstr: "urn",
		},
		{
			name:       "urn_uppercase_rejected",
			mutate:     func(e *sc.OutboxEnvelope) { e.ContractURN = "urn:supercargo:Hub:contract:order" },
			wantErr:    true,
			wantField:  "contract_urn",
			wantConstr: "urn",
		},
		{
			name:       "urn_segment_over_128_bytes",
			mutate:     func(e *sc.OutboxEnvelope) { e.ContractURN = "urn:supercargo:hub:contract:" + longSeg },
			wantErr:    true,
			wantField:  "contract_urn",
			wantConstr: "urn",
		},
		{
			name:       "invalid_op_empty",
			mutate:     func(e *sc.OutboxEnvelope) { e.Op = "" },
			wantErr:    true,
			wantField:  "op",
			wantConstr: "oneof",
		},
		{
			name:       "invalid_op_uppercase",
			mutate:     func(e *sc.OutboxEnvelope) { e.Op = "C" },
			wantErr:    true,
			wantField:  "op",
			wantConstr: "oneof",
		},
		{
			name:       "negative_sequence",
			mutate:     func(e *sc.OutboxEnvelope) { e.Sequence = -1 },
			wantErr:    true,
			wantField:  "sequence",
			wantConstr: "gte",
		},
		{
			name:       "occurred_at_non_utc_offset",
			mutate:     func(e *sc.OutboxEnvelope) { e.OccurredAt = "2026-12-08T05:00:00+02:00" },
			wantErr:    true,
			wantField:  "occurred_at",
			wantConstr: "timestamp",
		},
		{
			name:       "occurred_at_negative_zero_offset",
			mutate:     func(e *sc.OutboxEnvelope) { e.OccurredAt = "2026-12-08T05:00:00-00:00" },
			wantErr:    true,
			wantField:  "occurred_at",
			wantConstr: "timestamp",
		},
		{
			name:       "occurred_at_zero_time",
			mutate:     func(e *sc.OutboxEnvelope) { e.OccurredAt = "0001-01-01T00:00:00Z" },
			wantErr:    true,
			wantField:  "occurred_at",
			wantConstr: "timestamp",
		},
		{
			name:       "occurred_at_lowercase_z",
			mutate:     func(e *sc.OutboxEnvelope) { e.OccurredAt = "2026-12-08T05:00:00z" },
			wantErr:    true,
			wantField:  "occurred_at",
			wantConstr: "timestamp",
		},
		{
			name:       "occurred_at_with_spaces",
			mutate:     func(e *sc.OutboxEnvelope) { e.OccurredAt = " 2026-12-08T05:00:00Z" },
			wantErr:    true,
			wantField:  "occurred_at",
			wantConstr: "timestamp",
		},
		{
			name:    "valid_traceparent",
			mutate:  func(e *sc.OutboxEnvelope) { e.Traceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01" },
			wantErr: false,
		},
		{
			name:       "traceparent_wrong_version",
			mutate:     func(e *sc.OutboxEnvelope) { e.Traceparent = "01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01" },
			wantErr:    true,
			wantField:  "traceparent",
			wantConstr: "traceparent",
		},
		{
			name:       "traceparent_all_zero_trace_id",
			mutate:     func(e *sc.OutboxEnvelope) { e.Traceparent = "00-00000000000000000000000000000000-00f067aa0ba902b7-01" },
			wantErr:    true,
			wantField:  "traceparent",
			wantConstr: "traceparent",
		},
		{
			name:       "traceparent_all_zero_parent_id",
			mutate:     func(e *sc.OutboxEnvelope) { e.Traceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01" },
			wantErr:    true,
			wantField:  "traceparent",
			wantConstr: "traceparent",
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			env := baseEnv()
			tc.mutate(env)
			err := sc.ValidateOutboxEnvelope(env)
			if !tc.wantErr {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
			var valErr *sc.ValidationError
			require.ErrorAs(t, err, &valErr)
			assert.Equal(t, tc.wantField, valErr.Field)
			assert.Equal(t, tc.wantConstr, valErr.Constraint)
		})
	}
}

func TestValidateOutboxEnvelope_PayloadShapesAndContract(t *testing.T) {
	t.Parallel()

	newEnv := func(op sc.OutboxOp, urn string, payload any) *sc.OutboxEnvelope {
		return &sc.OutboxEnvelope{
			EventID:     "evt-payload-1",
			ContractURN: urn,
			Op:          op,
			Sequence:    1,
			OccurredAt:  "2026-12-08T05:00:00Z",
			Payload:     payload,
		}
	}

	var nilOrderPtr *outboxOrderPayload
	var nilMap map[string]any

	rejectCases := []struct {
		name       string
		env        *sc.OutboxEnvelope
		wantField  string
		wantConstr string
	}{
		{
			name:       "nil_payload",
			env:        newEnv(sc.OutboxOpCreate, "urn:supercargo:hub:contract:outbox-order:1.0.0", nil),
			wantField:  "payload",
			wantConstr: "notNull",
		},
		{
			name:       "typed_nil_struct_ptr",
			env:        newEnv(sc.OutboxOpCreate, "urn:supercargo:hub:contract:outbox-order:1.0.0", nilOrderPtr),
			wantField:  "payload",
			wantConstr: "notNull",
		},
		{
			name:       "typed_nil_map",
			env:        newEnv(sc.OutboxOpCreate, "urn:supercargo:hub:contract:outbox-order:1.0.0", nilMap),
			wantField:  "payload",
			wantConstr: "notNull",
		},
		{
			name:       "plain_byte_slice_rejected",
			env:        newEnv(sc.OutboxOpCreate, "urn:supercargo:hub:contract:outbox-order:1.0.0", []byte(`{"order_id":"1"}`)),
			wantField:  "payload",
			wantConstr: "jsonObject",
		},
		{
			name:       "time_time_struct_rejected",
			env:        newEnv(sc.OutboxOpCreate, "urn:supercargo:hub:contract:outbox-order:1.0.0", pinnedOutboxTime),
			wantField:  "payload",
			wantConstr: "jsonObject",
		},
		{
			name:       "slice_rejected",
			env:        newEnv(sc.OutboxOpCreate, "urn:supercargo:hub:contract:outbox-order:1.0.0", []string{"a"}),
			wantField:  "payload",
			wantConstr: "jsonObject",
		},
		{
			name:       "primitive_string_rejected",
			env:        newEnv(sc.OutboxOpCreate, "urn:supercargo:hub:contract:outbox-order:1.0.0", "hello"),
			wantField:  "payload",
			wantConstr: "jsonObject",
		},
		{
			name:       "json_null_rejected",
			env:        newEnv(sc.OutboxOpCreate, "urn:supercargo:hub:contract:outbox-order:1.0.0", json.RawMessage(`null`)),
			wantField:  "payload",
			wantConstr: "jsonObject",
		},
		{
			name:       "json_array_rejected",
			env:        newEnv(sc.OutboxOpCreate, "urn:supercargo:hub:contract:outbox-order:1.0.0", json.RawMessage(`[1,2,3]`)),
			wantField:  "payload",
			wantConstr: "jsonObject",
		},
		{
			name:       "json_trailing_tokens_rejected",
			env:        newEnv(sc.OutboxOpCreate, "urn:supercargo:hub:contract:outbox-order:1.0.0", json.RawMessage(`{"a":1}{"b":2}`)),
			wantField:  "payload",
			wantConstr: "jsonObject",
		},
		{
			name:       "json_invalid_utf8_rejected",
			env:        newEnv(sc.OutboxOpCreate, "urn:supercargo:hub:contract:outbox-order:1.0.0", json.RawMessage("{\"a\":\"\xff\"}")),
			wantField:  "payload",
			wantConstr: "jsonObject",
		},
		{
			name:       "map_with_nan_rejected",
			env:        newEnv(sc.OutboxOpCreate, "urn:supercargo:hub:contract:outbox-order:1.0.0", map[string]any{"bad": math.NaN()}),
			wantField:  "payload",
			wantConstr: "jsonObject",
		},
		{
			name: "contract_urn_mismatch_prefix_boundary",
			env: newEnv(sc.OutboxOpCreate, "urn:supercargo:hub:contract:outbox-orders:1.0.0", outboxOrderPayload{
				OrderID:       "ord-1",
				CustomerEmail: "a@b.com",
			}),
			wantField:  "contract_urn",
			wantConstr: "urn",
		},
		{
			name: "struct_validation_delegated_on_create",
			env: newEnv(sc.OutboxOpCreate, "urn:supercargo:hub:contract:outbox-order:1.0.0", outboxOrderPayload{
				OrderID:       "",
				CustomerEmail: "a@b.com",
			}),
			wantField: "OrderID",
		},
	}

	for _, tc := range rejectCases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := sc.ValidateOutboxEnvelope(tc.env)
			require.Error(t, err)
			var valErr *sc.ValidationError
			require.ErrorAs(t, err, &valErr)
			assert.Equal(t, tc.wantField, valErr.Field)
			if tc.wantConstr != "" {
				assert.Equal(t, tc.wantConstr, valErr.Constraint)
			}
		})
	}

	// Valid map[string]any and json.RawMessage
	require.NoError(t, sc.ValidateOutboxEnvelope(newEnv(
		sc.OutboxOpCreate,
		"urn:supercargo:hub:contract:outbox-order:1.0.0",
		map[string]any{"order_id": "ord-1", "amount_cents": 10},
	)))
	require.NoError(t, sc.ValidateOutboxEnvelope(newEnv(
		sc.OutboxOpUpdate,
		"urn:supercargo:hub:contract:outbox-order:1.0.0",
		json.RawMessage(`{"order_id":"ord-1"}`),
	)))
}

func TestOutbox_Redaction_PIIAndBearerChain(t *testing.T) {
	t.Parallel()

	secretTok := "tok-secret-" + "998877"
	bearerVal := "Bearer " + secretTok

	t.Run("header_bearer_scrubbed", func(t *testing.T) {
		t.Parallel()
		cases := []*sc.OutboxEnvelope{
			{
				EventID:     "evt-1",
				ContractURN: bearerVal,
				Op:          sc.OutboxOpCreate,
				Sequence:    1,
				OccurredAt:  "2026-12-08T05:00:00Z",
				Payload:     json.RawMessage(`{"a":1}`),
			},
			{
				EventID:     "evt-1",
				ContractURN: "urn:supercargo:hub:contract:outbox-order:1.0.0",
				Op:          sc.OutboxOp(bearerVal),
				Sequence:    1,
				OccurredAt:  "2026-12-08T05:00:00Z",
				Payload:     json.RawMessage(`{"a":1}`),
			},
			{
				EventID:     "evt-1",
				ContractURN: "urn:supercargo:hub:contract:outbox-order:1.0.0",
				Op:          sc.OutboxOpCreate,
				Sequence:    1,
				OccurredAt:  bearerVal,
				Payload:     json.RawMessage(`{"a":1}`),
			},
			{
				EventID:     "evt-1",
				ContractURN: "urn:supercargo:hub:contract:outbox-order:1.0.0",
				Op:          sc.OutboxOpCreate,
				Sequence:    1,
				OccurredAt:  "2026-12-08T05:00:00Z",
				Traceparent: bearerVal,
				Payload:     json.RawMessage(`{"a":1}`),
			},
		}
		for _, env := range cases {
			err := sc.ValidateOutboxEnvelope(env)
			require.Error(t, err)
			assert.Contains(t, err.Error(), "Bearer [REDACTED]")
			assert.NotContains(t, err.Error(), secretTok)
		}
	})

	t.Run("struct_non_pii_bearer_scrubbed", func(t *testing.T) {
		t.Parallel()
		env := &sc.OutboxEnvelope{
			EventID:     "evt-1",
			ContractURN: "urn:supercargo:hub:contract:outbox-order:1.0.0",
			Op:          sc.OutboxOpCreate,
			Sequence:    1,
			OccurredAt:  "2026-12-08T05:00:00Z",
			Payload: outboxOrderPayload{
				OrderID:       "ord-1",
				CustomerEmail: "user@example.com",
				Notes:         "auth=" + bearerVal + "-overflow-length",
			},
		}
		err := sc.ValidateOutboxEnvelope(env)
		require.Error(t, err)
		var valErr *sc.ValidationError
		require.ErrorAs(t, err, &valErr)
		assert.Equal(t, "Notes", valErr.Field)
		assert.Contains(t, err.Error(), "Bearer [REDACTED]")
		assert.NotContains(t, err.Error(), secretTok)
	})

	t.Run("pii_field_redacted", func(t *testing.T) {
		t.Parallel()
		secretEmail := "sensitive-person@secret-domain.test"
		env := &sc.OutboxEnvelope{
			EventID:     "evt-1",
			ContractURN: "urn:supercargo:hub:contract:outbox-order:1.0.0",
			Op:          sc.OutboxOpCreate,
			Sequence:    1,
			OccurredAt:  "2026-12-08T05:00:00Z",
			Payload: outboxOrderPayload{
				OrderID:       "ord-1",
				CustomerEmail: secretEmail + "-invalid-no-dot",
			},
		}
		// Force pattern failure without dot
		env.Payload = outboxOrderPayload{
			OrderID:       "ord-1",
			CustomerEmail: "sensitive-person-at-secret-domain",
		}
		err := sc.ValidateOutboxEnvelope(env)
		require.Error(t, err)
		var valErr *sc.ValidationError
		require.ErrorAs(t, err, &valErr)
		assert.True(t, valErr.IsPII)
		assert.Contains(t, err.Error(), "[REDACTED PII]")
		assert.NotContains(t, err.Error(), "sensitive-person")
		if uw := errors.Unwrap(valErr); uw != nil {
			assert.NotContains(t, uw.Error(), "sensitive-person")
		}
	})

	t.Run("raw_payload_secrets_redacted", func(t *testing.T) {
		t.Parallel()
		env := &sc.OutboxEnvelope{
			EventID:     "evt-1",
			ContractURN: "urn:supercargo:hub:contract:outbox-order:1.0.0",
			Op:          sc.OutboxOpCreate,
			Sequence:    1,
			OccurredAt:  "2026-12-08T05:00:00Z",
			Payload:     json.RawMessage(`{"secret_key":"` + secretTok + `"} trailing`),
		}
		err := sc.ValidateOutboxEnvelope(env)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "[REDACTED PAYLOAD]")
		assert.NotContains(t, err.Error(), secretTok)
		assert.NotContains(t, err.Error(), "secret_key")

		envMap := &sc.OutboxEnvelope{
			EventID:     "evt-2",
			ContractURN: "urn:supercargo:hub:contract:outbox-order:1.0.0",
			Op:          sc.OutboxOpCreate,
			Sequence:    1,
			OccurredAt:  "2026-12-08T05:00:00Z",
			Payload:     map[string]any{"secret_key": secretTok, "nan": math.NaN()},
		}
		errMap := sc.ValidateOutboxEnvelope(envMap)
		require.Error(t, errMap)
		assert.Contains(t, errMap.Error(), "[REDACTED PAYLOAD]")
		assert.NotContains(t, errMap.Error(), secretTok)
		assert.NotContains(t, errMap.Error(), "secret_key")
	})
}
