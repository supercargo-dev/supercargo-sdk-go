package sc_test

import (
	"encoding/json"
	"errors"
	"math"
	"reflect"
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
		opts       []sc.OutboxOption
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
			name:       "json_scalar_string_rejected",
			env:        newEnv(sc.OutboxOpCreate, "urn:supercargo:hub:contract:outbox-order:1.0.0", json.RawMessage(`"str"`)),
			wantField:  "payload",
			wantConstr: "jsonObject",
		},
		{
			name:       "json_scalar_number_rejected",
			env:        newEnv(sc.OutboxOpCreate, "urn:supercargo:hub:contract:outbox-order:1.0.0", json.RawMessage(`123`)),
			wantField:  "payload",
			wantConstr: "jsonObject",
		},
		{
			name:       "json_scalar_bool_rejected",
			env:        newEnv(sc.OutboxOpCreate, "urn:supercargo:hub:contract:outbox-order:1.0.0", json.RawMessage(`true`)),
			wantField:  "payload",
			wantConstr: "jsonObject",
		},
		{
			name:       "with_contract_model_urn_mismatch",
			env:        newEnv(sc.OutboxOpCreate, "urn:supercargo:hub:contract:other-order:1.0.0", json.RawMessage(`{"order_id":"ord-1"}`)),
			opts:       []sc.OutboxOption{sc.WithContractModel((*outboxOrderPayload)(nil))},
			wantField:  "contract_urn",
			wantConstr: "urn",
		},
		{
			name:       "with_contract_model_time_time_rejected",
			env:        newEnv(sc.OutboxOpCreate, "urn:supercargo:hub:contract:outbox-order:1.0.0", json.RawMessage(`{"order_id":"ord-1"}`)),
			opts:       []sc.OutboxOption{sc.WithContractModel((*time.Time)(nil))},
			wantField:  "payload",
			wantConstr: "contract",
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
			err := sc.ValidateOutboxEnvelope(tc.env, tc.opts...)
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
		secretEmail := "sensitive-person-at-secret-domain"
		env := &sc.OutboxEnvelope{
			EventID:     "evt-1",
			ContractURN: "urn:supercargo:hub:contract:outbox-order:1.0.0",
			Op:          sc.OutboxOpCreate,
			Sequence:    1,
			OccurredAt:  "2026-12-08T05:00:00Z",
			Payload: outboxOrderPayload{
				OrderID:       "ord-1",
				CustomerEmail: secretEmail,
			},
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

type embeddedPKBase struct {
	TenantID string `json:"tenant_id,omitempty" supercargo.field:"primary_key,not_empty"`
}

type compositeDeleteOrder struct {
	_ struct{} `supercargo.contract:"urn=urn:supercargo:hub:contract:composite-order,version=1.0.0"`
	embeddedPKBase
	OrderID       string `json:"order_id,omitempty" supercargo.field:"primary_key,min_length=3"`
	CustomerEmail string `json:"customer_email" supercargo.field:"pii=true,not_empty"`
	TotalCents    int64  `json:"total_cents" supercargo.field:"gt=0"`
	IgnoredTag    string `json:"-" supercargo.field:"max_length=10"`
}

type intPKZeroAllowed struct {
	_    struct{} `supercargo.contract:"urn=urn:supercargo:hub:contract:int-pk,version=1.0.0"`
	ID   int64    `json:"id" supercargo.field:"primary_key"`
	Name string   `json:"name" supercargo.field:"not_empty"`
}

type intPKPositiveRequired struct {
	_    struct{} `supercargo.contract:"urn=urn:supercargo:hub:contract:int-pk-pos,version=1.0.0"`
	ID   int64    `json:"id" supercargo.field:"primary_key,gt=0"`
	Name string   `json:"name" supercargo.field:"not_empty"`
}

type timePKModel struct {
	_         struct{}  `supercargo.contract:"urn=urn:supercargo:hub:contract:time-pk,version=1.0.0"`
	BucketAt  time.Time `json:"bucket_at" supercargo.field:"primary_key"`
	PayloadID string    `json:"payload_id" supercargo.field:"not_empty"`
}

type ptrAndSlicePKModel struct {
	_    struct{} `supercargo.contract:"urn=urn:supercargo:hub:contract:ptr-pk,version=1.0.0"`
	Key  *string  `json:"key" supercargo.field:"primary_key"`
	Tags []string `json:"tags" supercargo.field:"primary_key"`
}

type interfacePKModel struct {
	_   struct{} `supercargo.contract:"urn=urn:supercargo:hub:contract:iface-pk,version=1.0.0"`
	Key any      `json:"key" supercargo.field:"primary_key"`
}

type noPKModel struct {
	_    struct{} `supercargo.contract:"urn=urn:supercargo:hub:contract:no-pk,version=1.0.0"`
	Name string   `json:"name" supercargo.field:"not_empty"`
}

type piiPKModel struct {
	_        struct{} `supercargo.contract:"urn=urn:supercargo:hub:contract:pii-pk,version=1.0.0"`
	SecretID string   `json:"secret_id" supercargo.field:"primary_key,pii=true,min_length=4"`
	Label    string   `json:"label" supercargo.field:"not_empty"`
}

type nestedOrderLine struct {
	LineID    string `json:"line_id" supercargo.field:"not_empty"`
	Note      string `json:"note" supercargo.field:"max_length=5"`
	AgentMail string `json:"agent_mail" supercargo.field:"pii=true,pattern=^[^@]+@[^@]+\\.[^@]+$"`
}

type nestedOrderBatch struct {
	_     struct{}          `supercargo.contract:"urn=urn:supercargo:hub:contract:order-batch,version=1.0.0"`
	ID    string            `json:"id" supercargo.field:"primary_key,not_empty"`
	Lines []nestedOrderLine `json:"lines"`
}

type nestedMapOrderBatch struct {
	_        struct{}                   `supercargo.contract:"urn=urn:supercargo:hub:contract:order-map-batch,version=1.0.0"`
	ID       string                     `json:"id" supercargo.field:"primary_key,not_empty"`
	LineByID map[string]nestedOrderLine `json:"line_by_id"`
}

type canonicalTypesStruct struct {
	_         struct{}  `supercargo.contract:"urn=urn:supercargo:hub:contract:canonical-types,version=1.0.0"`
	ID        string    `json:"id" supercargo.field:"primary_key,not_empty"`
	Flag      bool      `json:"flag"`
	ZeroInt   int64     `json:"zero_int"`
	ZeroFloat float64   `json:"zero_float"`
	MaxInt    int64     `json:"max_int"`
	RawBytes  []byte    `json:"raw_bytes"`
	CreatedAt time.Time `json:"created_at"`
	Labels    []string  `json:"labels"`
}

func TestValidateOutboxEnvelope_DeletePrimaryKeys(t *testing.T) {
	t.Parallel()

	newDeleteEnv := func(urn string, payload any) *sc.OutboxEnvelope {
		return &sc.OutboxEnvelope{
			EventID:     "evt-del-1",
			ContractURN: urn,
			Op:          sc.OutboxOpDelete,
			Sequence:    7,
			OccurredAt:  "2026-12-08T05:00:00Z",
			Payload:     payload,
		}
	}

	t.Run("composite_and_embedded_pk_succeeds_with_zero_non_pk_fields", func(t *testing.T) {
		t.Parallel()
		env := newDeleteEnv("urn:supercargo:hub:contract:composite-order:1.0.0", compositeDeleteOrder{
			embeddedPKBase: embeddedPKBase{TenantID: "ten-1"},
			OrderID:        "ord-99",
			// CustomerEmail and TotalCents intentionally zero-valued on delete
		})
		require.NoError(t, sc.ValidateOutboxEnvelope(env))
	})

	t.Run("composite_pk_missing_embedded_pk_fails", func(t *testing.T) {
		t.Parallel()
		env := newDeleteEnv("urn:supercargo:hub:contract:composite-order:1.0.0", compositeDeleteOrder{
			OrderID: "ord-99",
		})
		err := sc.ValidateOutboxEnvelope(env)
		require.Error(t, err)
		var valErr *sc.ValidationError
		require.ErrorAs(t, err, &valErr)
		assert.Equal(t, "TenantID", valErr.Field)
	})

	t.Run("composite_pk_violating_pk_rule_fails", func(t *testing.T) {
		t.Parallel()
		env := newDeleteEnv("urn:supercargo:hub:contract:composite-order:1.0.0", compositeDeleteOrder{
			embeddedPKBase: embeddedPKBase{TenantID: "ten-1"},
			OrderID:        "ab", // violates min_length=3
		})
		err := sc.ValidateOutboxEnvelope(env)
		require.Error(t, err)
		var valErr *sc.ValidationError
		require.ErrorAs(t, err, &valErr)
		assert.Equal(t, "OrderID", valErr.Field)
	})

	t.Run("integer_zero_pk_allowed_without_gt_rule_and_rejected_with_gt_rule", func(t *testing.T) {
		t.Parallel()
		require.NoError(t, sc.ValidateOutboxEnvelope(newDeleteEnv(
			"urn:supercargo:hub:contract:int-pk:1.0.0",
			intPKZeroAllowed{ID: 0},
		)))

		err := sc.ValidateOutboxEnvelope(newDeleteEnv(
			"urn:supercargo:hub:contract:int-pk-pos:1.0.0",
			intPKPositiveRequired{ID: 0},
		))
		require.Error(t, err)
		var valErr *sc.ValidationError
		require.ErrorAs(t, err, &valErr)
		assert.Equal(t, "ID", valErr.Field)
	})

	t.Run("zero_time_pk_rejected", func(t *testing.T) {
		t.Parallel()
		err := sc.ValidateOutboxEnvelope(newDeleteEnv(
			"urn:supercargo:hub:contract:time-pk:1.0.0",
			timePKModel{},
		))
		require.Error(t, err)
		var valErr *sc.ValidationError
		require.ErrorAs(t, err, &valErr)
		assert.Equal(t, "BucketAt", valErr.Field)
		assert.Equal(t, "primaryKey", valErr.Constraint)

		require.NoError(t, sc.ValidateOutboxEnvelope(newDeleteEnv(
			"urn:supercargo:hub:contract:time-pk:1.0.0",
			timePKModel{BucketAt: pinnedOutboxTime},
		)))
	})

	t.Run("pointer_and_slice_pk_rejected_when_nil_or_empty", func(t *testing.T) {
		t.Parallel()
		errNil := sc.ValidateOutboxEnvelope(newDeleteEnv(
			"urn:supercargo:hub:contract:ptr-pk:1.0.0",
			ptrAndSlicePKModel{Tags: []string{"a"}},
		))
		require.Error(t, errNil)
		var valErr *sc.ValidationError
		require.ErrorAs(t, errNil, &valErr)
		assert.Equal(t, "Key", valErr.Field)
		assert.Equal(t, "primaryKey", valErr.Constraint)

		emptyStr := ""
		errEmptyPtr := sc.ValidateOutboxEnvelope(newDeleteEnv(
			"urn:supercargo:hub:contract:ptr-pk:1.0.0",
			ptrAndSlicePKModel{Key: &emptyStr, Tags: []string{"a"}},
		))
		require.Error(t, errEmptyPtr)

		key := "k-1"
		errEmptySlice := sc.ValidateOutboxEnvelope(newDeleteEnv(
			"urn:supercargo:hub:contract:ptr-pk:1.0.0",
			ptrAndSlicePKModel{Key: &key},
		))
		require.Error(t, errEmptySlice)
		require.ErrorAs(t, errEmptySlice, &valErr)
		assert.Equal(t, "Tags", valErr.Field)

		require.NoError(t, sc.ValidateOutboxEnvelope(newDeleteEnv(
			"urn:supercargo:hub:contract:ptr-pk:1.0.0",
			ptrAndSlicePKModel{Key: &key, Tags: []string{"a"}},
		)))
	})

	t.Run("interface_wrapped_nil_or_empty_pointer_pk_rejected", func(t *testing.T) {
		t.Parallel()
		errNilIface := sc.ValidateOutboxEnvelope(newDeleteEnv(
			"urn:supercargo:hub:contract:iface-pk:1.0.0",
			interfacePKModel{Key: nil},
		))
		require.Error(t, errNilIface)
		var valErr *sc.ValidationError
		require.ErrorAs(t, errNilIface, &valErr)
		assert.Equal(t, "Key", valErr.Field)
		assert.Equal(t, "primaryKey", valErr.Constraint)

		var typedNil *string
		errTypedNil := sc.ValidateOutboxEnvelope(newDeleteEnv(
			"urn:supercargo:hub:contract:iface-pk:1.0.0",
			interfacePKModel{Key: typedNil},
		))
		require.Error(t, errTypedNil)
		require.ErrorAs(t, errTypedNil, &valErr)
		assert.Equal(t, "Key", valErr.Field)
		assert.Equal(t, "primaryKey", valErr.Constraint)

		emptyStr := ""
		errEmptyPtr := sc.ValidateOutboxEnvelope(newDeleteEnv(
			"urn:supercargo:hub:contract:iface-pk:1.0.0",
			interfacePKModel{Key: &emptyStr},
		))
		require.Error(t, errEmptyPtr)
		require.ErrorAs(t, errEmptyPtr, &valErr)
		assert.Equal(t, "Key", valErr.Field)
		assert.Equal(t, "primaryKey", valErr.Constraint)

		validKey := "iface-pk-1"
		require.NoError(t, sc.ValidateOutboxEnvelope(newDeleteEnv(
			"urn:supercargo:hub:contract:iface-pk:1.0.0",
			interfacePKModel{Key: &validKey},
		)))
	})

	t.Run("contract_without_primary_key_fails_closed_on_delete", func(t *testing.T) {
		t.Parallel()
		err := sc.ValidateOutboxEnvelope(newDeleteEnv(
			"urn:supercargo:hub:contract:no-pk:1.0.0",
			noPKModel{Name: "present"},
		))
		require.Error(t, err)
		var valErr *sc.ValidationError
		require.ErrorAs(t, err, &valErr)
		assert.Equal(t, "payload", valErr.Field)
		assert.Equal(t, "primaryKey", valErr.Constraint)
	})

	t.Run("pii_pk_failure_redacts_pii", func(t *testing.T) {
		t.Parallel()
		secretPK := "s" + "9"
		err := sc.ValidateOutboxEnvelope(newDeleteEnv(
			"urn:supercargo:hub:contract:pii-pk:1.0.0",
			piiPKModel{SecretID: secretPK},
		))
		require.Error(t, err)
		var valErr *sc.ValidationError
		require.ErrorAs(t, err, &valErr)
		assert.Equal(t, "SecretID", valErr.Field)
		assert.True(t, valErr.IsPII)
		assert.Contains(t, err.Error(), "[REDACTED PII]")
		assert.NotContains(t, err.Error(), secretPK)
	})

	t.Run("dynamic_json_and_map_with_and_without_contract_model", func(t *testing.T) {
		t.Parallel()
		// Empty JSON object fails closed on delete even without model
		errEmpty := sc.ValidateOutboxEnvelope(newDeleteEnv(
			"urn:supercargo:hub:contract:composite-order:1.0.0",
			json.RawMessage(`{}`),
		))
		require.Error(t, errEmpty)
		var valErr *sc.ValidationError
		require.ErrorAs(t, errEmpty, &valErr)
		assert.Equal(t, "payload", valErr.Field)
		assert.Equal(t, "primaryKey", valErr.Constraint)

		// Non-empty JSON without model succeeds
		require.NoError(t, sc.ValidateOutboxEnvelope(newDeleteEnv(
			"urn:supercargo:hub:contract:composite-order:1.0.0",
			map[string]any{"order_id": "ord-1"},
		)))

		// WithContractModel supports struct value, typed nil ptr, and reflect.Type
		models := []any{
			compositeDeleteOrder{},
			(*compositeDeleteOrder)(nil),
			reflect.TypeOf(compositeDeleteOrder{}),
		}
		for _, m := range models {
			// Missing order_id fails closed
			errMissing := sc.ValidateOutboxEnvelope(
				newDeleteEnv("urn:supercargo:hub:contract:composite-order:1.0.0", json.RawMessage(`{"tenant_id":"t-1"}`)),
				sc.WithContractModel(m),
			)
			require.Error(t, errMissing)
			require.ErrorAs(t, errMissing, &valErr)
			assert.Equal(t, "OrderID", valErr.Field)
			assert.Equal(t, "primaryKey", valErr.Constraint)

			// Null order_id fails closed
			errNull := sc.ValidateOutboxEnvelope(
				newDeleteEnv("urn:supercargo:hub:contract:composite-order:1.0.0", map[string]any{"tenant_id": "t-1", "order_id": nil}),
				sc.WithContractModel(m),
			)
			require.Error(t, errNull)

			// Valid composite PKs via json tag names succeed with non-PK fields omitted
			require.NoError(t, sc.ValidateOutboxEnvelope(
				newDeleteEnv("urn:supercargo:hub:contract:composite-order:1.0.0", json.RawMessage(`{"tenant_id":"t-1","order_id":"ord-100"}`)),
				sc.WithContractModel(m),
			))
		}

		// WithContractModel on create runs full struct rules on JSON/map payloads
		errCreateFail := sc.ValidateOutboxEnvelope(&sc.OutboxEnvelope{
			EventID:     "evt-c-model",
			ContractURN: "urn:supercargo:hub:contract:composite-order:1.0.0",
			Op:          sc.OutboxOpCreate,
			Sequence:    1,
			OccurredAt:  "2026-12-08T05:00:00Z",
			Payload:     json.RawMessage(`{"tenant_id":"t-1","order_id":"ord-100","customer_email":"","total_cents":0}`),
		}, sc.WithContractModel((*compositeDeleteOrder)(nil)))
		require.Error(t, errCreateFail)

		require.NoError(t, sc.ValidateOutboxEnvelope(&sc.OutboxEnvelope{
			EventID:     "evt-c-model-ok",
			ContractURN: "urn:supercargo:hub:contract:composite-order:1.0.0",
			Op:          sc.OutboxOpCreate,
			Sequence:    1,
			OccurredAt:  "2026-12-08T05:00:00Z",
			Payload:     map[string]any{"tenant_id": "t-1", "order_id": "ord-100", "customer_email": "a@b.com", "total_cents": 10},
		}, sc.WithContractModel((*compositeDeleteOrder)(nil))))

		// Fail closed on untyped nil or non-struct model
		require.Error(t, sc.ValidateOutboxEnvelope(
			newDeleteEnv("urn:supercargo:hub:contract:composite-order:1.0.0", json.RawMessage(`{"tenant_id":"t-1","order_id":"ord-100"}`)),
			sc.WithContractModel(nil),
		))
		require.Error(t, sc.ValidateOutboxEnvelope(
			newDeleteEnv("urn:supercargo:hub:contract:composite-order:1.0.0", json.RawMessage(`{"tenant_id":"t-1","order_id":"ord-100"}`)),
			sc.WithContractModel("not-a-struct"),
		))
	})
}

func TestMarshalOutboxRecord_RoundTripAndSQLPayload(t *testing.T) {
	t.Parallel()

	const tp = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	payload := outboxOrderPayload{
		OrderID:       "ord-777",
		CustomerEmail: "sql@example.com",
		AmountCents:   5000,
		Notes:         "ok",
	}

	env, err := sc.NewOutboxEnvelope(
		"evt-sql-1",
		"urn:supercargo:hub:contract:outbox-order:1.0.0",
		sc.OutboxOpCreate,
		9,
		pinnedOutboxTime,
		payload,
		sc.WithTraceparent(tp),
	)
	require.NoError(t, err)

	recordBytes, err := sc.MarshalOutboxRecord(env)
	require.NoError(t, err)
	assert.True(t, json.Valid(recordBytes))

	var decoded struct {
		EventID     string          `json:"event_id"`
		ContractURN string          `json:"contract_urn"`
		Op          sc.OutboxOp     `json:"op"`
		Sequence    int64           `json:"sequence"`
		OccurredAt  string          `json:"occurred_at"`
		Payload     json.RawMessage `json:"payload"`
		Traceparent string          `json:"traceparent"`
	}
	require.NoError(t, json.Unmarshal(recordBytes, &decoded))
	assert.Equal(t, env.EventID, decoded.EventID)
	assert.Equal(t, env.ContractURN, decoded.ContractURN)
	assert.Equal(t, env.Op, decoded.Op)
	assert.Equal(t, env.Sequence, decoded.Sequence)
	assert.Equal(t, env.OccurredAt, decoded.OccurredAt)
	assert.Equal(t, env.Traceparent, decoded.Traceparent)

	reconstructed := &sc.OutboxEnvelope{
		EventID:     decoded.EventID,
		ContractURN: decoded.ContractURN,
		Op:          decoded.Op,
		Sequence:    decoded.Sequence,
		OccurredAt:  decoded.OccurredAt,
		Payload:     decoded.Payload,
		Traceparent: decoded.Traceparent,
	}
	require.NoError(t, sc.ValidateOutboxEnvelope(reconstructed, sc.WithContractModel((*outboxOrderPayload)(nil))))

	// MarshalPayload compacts whitespace for json.RawMessage and matches deterministic JSON
	rawEnv := &sc.OutboxEnvelope{
		EventID:     "evt-sql-raw",
		ContractURN: "urn:supercargo:hub:contract:outbox-order:1.0.0",
		Op:          sc.OutboxOpDelete,
		Sequence:    10,
		OccurredAt:  "2026-12-08T05:00:00Z",
		Payload:     json.RawMessage("{\n  \"order_id\" : \"ord-777\"\n}"),
	}
	payloadJSON, err := rawEnv.MarshalPayload(sc.WithContractModel(outboxOrderPayload{}))
	require.NoError(t, err)
	assert.Equal(t, `{"order_id":"ord-777"}`, string(payloadJSON))

	// Nil receiver / nil envelope / invalid envelope fail closed
	var nilEnv *sc.OutboxEnvelope
	_, err = nilEnv.MarshalPayload()
	require.Error(t, err)
	_, err = sc.MarshalOutboxRecord(nil)
	require.Error(t, err)
}

func TestOutbox_Redaction_WrappedChainAndDirectValidatePreserved(t *testing.T) {
	t.Parallel()

	secretTok := "chain-secret-" + "445566"
	bearerVal := "Bearer " + secretTok
	batch := nestedOrderBatch{
		ID: "batch-1",
		Lines: []nestedOrderLine{
			{
				LineID:    "line-1",
				Note:      bearerVal + "-too-long",
				AgentMail: "valid@example.com",
			},
		},
	}

	env := &sc.OutboxEnvelope{
		EventID:     "evt-chain-1",
		ContractURN: "urn:supercargo:hub:contract:order-batch:1.0.0",
		Op:          sc.OutboxOpCreate,
		Sequence:    1,
		OccurredAt:  "2026-12-08T05:00:00Z",
		Payload:     batch,
	}
	err := sc.ValidateOutboxEnvelope(env)
	require.Error(t, err)
	var valErr *sc.ValidationError
	require.ErrorAs(t, err, &valErr)
	assert.Equal(t, "[0]", valErr.Field)
	assert.Contains(t, err.Error(), "Bearer [REDACTED]")
	assert.NotContains(t, err.Error(), secretTok)

	// Unwrap still reaches inner ValidationError and is also scrubbed
	inner := errors.Unwrap(valErr)
	require.NotNil(t, inner)
	assert.Contains(t, inner.Error(), "Bearer [REDACTED]")
	assert.NotContains(t, inner.Error(), secretTok)

	// Existing sc.Validate behavior remains unchanged
	directErr := sc.Validate(batch)
	require.Error(t, directErr)
	assert.Contains(t, directErr.Error(), secretTok)

	t.Run("map_key_bearer_scrubbed_for_pii_and_non_pii_inner_failures", func(t *testing.T) {
		t.Parallel()
		mapKeyMarker := "map-cred-" + "key-999"
		mapKey := "Bearer " + mapKeyMarker

		cases := []struct {
			name    string
			line    nestedOrderLine
			wantPII bool
		}{
			{
				name: "non_pii_inner_failure",
				line: nestedOrderLine{
					LineID:    "", // violates not_empty
					Note:      "ok",
					AgentMail: "valid@example.com",
				},
				wantPII: false,
			},
			{
				name: "pii_inner_failure",
				line: nestedOrderLine{
					LineID:    "line-1",
					Note:      "ok",
					AgentMail: "invalid-email-no-at-or-dot",
				},
				wantPII: true,
			},
		}

		for _, tc := range cases {
			tc := tc
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				env := &sc.OutboxEnvelope{
					EventID:     "evt-map-key",
					ContractURN: "urn:supercargo:hub:contract:order-map-batch:1.0.0",
					Op:          sc.OutboxOpCreate,
					Sequence:    1,
					OccurredAt:  "2026-12-08T05:00:00Z",
					Payload: nestedMapOrderBatch{
						ID:       "batch-map-1",
						LineByID: map[string]nestedOrderLine{mapKey: tc.line},
					},
				}
				err := sc.ValidateOutboxEnvelope(env)
				require.Error(t, err)
				var outerErr *sc.ValidationError
				require.ErrorAs(t, err, &outerErr)
				assert.Contains(t, outerErr.Field, "Bearer [REDACTED]")
				assert.NotContains(t, outerErr.Field, mapKeyMarker)
				assert.Contains(t, err.Error(), "Bearer [REDACTED]")
				assert.NotContains(t, err.Error(), mapKeyMarker)

				var innerErr *sc.ValidationError
				require.ErrorAs(t, errors.Unwrap(outerErr), &innerErr)
				assert.Equal(t, tc.wantPII, innerErr.IsPII)
			})
		}
	})
}

func TestOutbox_CanonicalTypeMatrix(t *testing.T) {
	t.Parallel()

	matrixCases := []struct {
		name    string
		payload any
		wantErr bool
	}{
		{
			name: "zero_values_and_non_strings_in_struct",
			payload: canonicalTypesStruct{
				ID:        "ct-1",
				Flag:      false,
				ZeroInt:   0,
				ZeroFloat: 0.0,
				MaxInt:    math.MaxInt64,
				RawBytes:  []byte("hello"),
				CreatedAt: pinnedOutboxTime,
				Labels:    []string{"alpha", "beta"},
			},
			wantErr: false,
		},
		{
			name: "map_with_zero_values_and_json_number",
			payload: map[string]any{
				"flag":       false,
				"zero_int":   int64(0),
				"zero_float": float64(0.0),
				"empty_str":  "",
				"nullable":   nil,
				"max_int":    int64(9223372036854775807),
				"json_num":   json.Number("42.5"),
				"list":       []string{"x"},
			},
			wantErr: false,
		},
		{name: "nil_payload", payload: nil, wantErr: true},
		{name: "bool_false_root", payload: false, wantErr: true},
		{name: "int64_zero_root", payload: int64(0), wantErr: true},
		{name: "float64_zero_root", payload: float64(0.0), wantErr: true},
		{name: "empty_string_root", payload: "", wantErr: true},
		{name: "plain_bytes_root", payload: []byte("abc"), wantErr: true},
		{name: "time_time_root", payload: pinnedOutboxTime, wantErr: true},
		{name: "string_slice_root", payload: []string{"a"}, wantErr: true},
		{name: "nan_in_map", payload: map[string]any{"x": math.NaN()}, wantErr: true},
		{name: "inf_in_map", payload: map[string]any{"x": math.Inf(1)}, wantErr: true},
		{name: "invalid_json_number_in_map", payload: map[string]any{"x": json.Number("not-a-num")}, wantErr: true},
	}

	for _, tc := range matrixCases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			env := &sc.OutboxEnvelope{
				EventID:     "evt-matrix-1",
				ContractURN: "urn:supercargo:hub:contract:canonical-types:1.0.0",
				Op:          sc.OutboxOpCreate,
				Sequence:    0,
				OccurredAt:  "2026-12-08T05:00:00Z",
				Payload:     tc.payload,
			}
			err := sc.ValidateOutboxEnvelope(env)
			if tc.wantErr {
				require.Error(t, err)
				assert.NotContains(t, err.Error(), "not-a-num")
			} else {
				require.NoError(t, err)
				_, mErr := sc.MarshalOutboxRecord(env)
				require.NoError(t, mErr)
			}
		})
	}
}
