package sc

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"
)

// OutboxOp represents the canonical transactional outbox CDC operation code.
type OutboxOp string

const (
	// OutboxOpCreate represents an entity creation event ("c").
	OutboxOpCreate OutboxOp = "c"
	// OutboxOpUpdate represents an entity update event ("u").
	OutboxOpUpdate OutboxOp = "u"
	// OutboxOpDelete represents an entity delete tombstone event ("d").
	OutboxOpDelete OutboxOp = "d"
)

// IsValid reports whether op is one of the closed canonical values ("c", "u", "d").
func (op OutboxOp) IsValid() bool {
	return op == OutboxOpCreate || op == OutboxOpUpdate || op == OutboxOpDelete
}

// String returns the canonical wire string for op.
func (op OutboxOp) String() string {
	return string(op)
}

// OutboxEnvelope represents the canonical transactional outbox event envelope
// serialized prior to relational outbox table insertion.
type OutboxEnvelope struct {
	EventID     string   `json:"event_id"`
	ContractURN string   `json:"contract_urn"`
	Op          OutboxOp `json:"op"`
	Sequence    int64    `json:"sequence"`
	OccurredAt  string   `json:"occurred_at"`
	Payload     any      `json:"payload"`
	Traceparent string   `json:"traceparent,omitempty"`
}

type outboxConfig struct {
	traceparent   string
	contractModel any
	hasModel      bool
}

// OutboxOption configures optional outbox envelope construction or validation behavior.
type OutboxOption func(*outboxConfig)

// WithTraceparent attaches an optional W3C traceparent header to a newly constructed OutboxEnvelope.
func WithTraceparent(traceparent string) OutboxOption {
	return func(c *outboxConfig) {
		c.traceparent = traceparent
	}
}

// WithContractModel associates a Supercargo struct contract model with dynamic
// json.RawMessage or map[string]any payloads during validation and marshaling.
func WithContractModel(model any) OutboxOption {
	return func(c *outboxConfig) {
		c.contractModel = model
		c.hasModel = true
	}
}

var (
	outboxURNRegex         = regexp.MustCompile(`^urn:supercargo:[a-z0-9-]+:[a-z0-9_-]+:[a-z0-9.-]+(:[a-z0-9.-]+)*$`)
	outboxTraceparentRegex = regexp.MustCompile(`^00-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}$`)
	outboxBearerPattern    = regexp.MustCompile(`(?i)\bBearer\s+(?:Bearer\s+)*(?:\[REDACTED\]|"[^"]*"|'[^']*'|["'](?:\[REDACTED\]|[^\s"',;\)\]]+)|[^\s"',;\)\]]+)`)
)

const (
	outboxMaxURNSegmentBytes = 128
	outboxAllZeroTraceID     = "00000000000000000000000000000000"
	outboxAllZeroParentID    = "0000000000000000"
)

// NewOutboxEnvelope constructs and validates a canonical OutboxEnvelope.
// occurredAt must be non-zero and is normalized to UTC RFC3339Nano.
func NewOutboxEnvelope(
	eventID string,
	contractURN string,
	op OutboxOp,
	sequence int64,
	occurredAt time.Time,
	payload any,
	opts ...OutboxOption,
) (*OutboxEnvelope, error) {
	var cfg outboxConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	if occurredAt.IsZero() {
		return nil, &ValidationError{
			Field:      "occurred_at",
			Constraint: "timestamp",
			Reason:     "occurred_at cannot be zero",
		}
	}

	env := &OutboxEnvelope{
		EventID:     eventID,
		ContractURN: contractURN,
		Op:          op,
		Sequence:    sequence,
		OccurredAt:  occurredAt.UTC().Format(time.RFC3339Nano),
		Payload:     payload,
		Traceparent: cfg.traceparent,
	}

	if err := ValidateOutboxEnvelope(env, opts...); err != nil {
		return nil, err
	}
	return env, nil
}

// ValidateOutboxEnvelope validates envelope headers, payload JSON object structure,
// contract URN compatibility, and payload constraints.
func ValidateOutboxEnvelope(env *OutboxEnvelope, opts ...OutboxOption) error {
	if env == nil {
		return &ValidationError{
			Field:      "envelope",
			Constraint: "notNull",
			Reason:     "outbox envelope cannot be nil",
		}
	}

	var cfg outboxConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	if err := validateOutboxHeaders(env); err != nil {
		return err
	}

	return validateOutboxPayload(env, cfg)
}

func validateOutboxHeaders(env *OutboxEnvelope) error {
	trimmedID := strings.TrimSpace(env.EventID)
	if trimmedID == "" {
		return &ValidationError{
			Field:      "event_id",
			Constraint: "notNull",
			Reason:     "event_id cannot be empty",
		}
	}
	if trimmedID != env.EventID || !utf8.ValidString(env.EventID) || hasASCIIControlChar(env.EventID) {
		return &ValidationError{
			Field:      "event_id",
			Constraint: "format",
			Reason:     "event_id must be valid UTF-8 without leading/trailing whitespace or control characters",
			Value:      scrubOutboxBearer(env.EventID),
		}
	}

	if err := validateOutboxContractURN(env.ContractURN); err != nil {
		return err
	}

	if !env.Op.IsValid() {
		return &ValidationError{
			Field:      "op",
			Constraint: "oneof",
			Reason:     "op must be one of [c, u, d]",
			Value:      scrubOutboxBearer(string(env.Op)),
		}
	}

	if env.Sequence < 0 {
		return &ValidationError{
			Field:      "sequence",
			Constraint: "gte",
			Reason:     "sequence must be greater than or equal to 0",
			Value:      env.Sequence,
		}
	}

	if err := validateOutboxOccurredAt(env.OccurredAt); err != nil {
		return err
	}

	if env.Traceparent != "" {
		if err := validateOutboxTraceparent(env.Traceparent); err != nil {
			return err
		}
	}

	return nil
}

func hasASCIIControlChar(s string) bool {
	for i := 0; i < len(s); i++ {
		b := s[i]
		if b < 0x20 || b == 0x7f {
			return true
		}
	}
	return false
}

func validateOutboxContractURN(urn string) error {
	if strings.HasPrefix(urn, "urn:sc:") {
		return &ValidationError{
			Field:      "contract_urn",
			Constraint: "urn",
			Reason:     "legacy urn:sc: format is not permitted; use urn:supercargo:<org>:<domain>:<name>[:<version>]",
			Value:      scrubOutboxBearer(urn),
		}
	}
	if !outboxURNRegex.MatchString(urn) {
		return &ValidationError{
			Field:      "contract_urn",
			Constraint: "urn",
			Reason:     "contract_urn must match canonical urn:supercargo:<org>:<domain>:<name>[:<version>] format",
			Value:      scrubOutboxBearer(urn),
		}
	}
	segments := strings.Split(urn, ":")
	if len(segments) < 5 {
		return &ValidationError{
			Field:      "contract_urn",
			Constraint: "urn",
			Reason:     "contract_urn must contain at least 5 colon-separated segments",
			Value:      scrubOutboxBearer(urn),
		}
	}
	for _, seg := range segments {
		if len(seg) > outboxMaxURNSegmentBytes {
			return &ValidationError{
				Field:      "contract_urn",
				Constraint: "urn",
				Reason:     fmt.Sprintf("contract_urn segment exceeds maximum of %d bytes", outboxMaxURNSegmentBytes),
				Value:      scrubOutboxBearer(urn),
			}
		}
	}
	return nil
}

func isOutboxURNCompatible(envelopeURN, tagURN string) bool {
	if tagURN == "" {
		return true
	}
	return envelopeURN == tagURN || strings.HasPrefix(envelopeURN, tagURN+":")
}

func validateOutboxOccurredAt(ts string) error {
	if ts == "" || strings.TrimSpace(ts) != ts {
		return &ValidationError{
			Field:      "occurred_at",
			Constraint: "timestamp",
			Reason:     "occurred_at must be a non-zero UTC RFC3339 or RFC3339Nano timestamp ending in Z or +00:00",
			Value:      scrubOutboxBearer(ts),
		}
	}
	if !strings.HasSuffix(ts, "Z") && !strings.HasSuffix(ts, "+00:00") {
		return &ValidationError{
			Field:      "occurred_at",
			Constraint: "timestamp",
			Reason:     "occurred_at must use UTC suffix Z or +00:00",
			Value:      scrubOutboxBearer(ts),
		}
	}
	parsed, err := time.Parse(time.RFC3339Nano, ts)
	if err != nil || parsed.IsZero() {
		return &ValidationError{
			Field:      "occurred_at",
			Constraint: "timestamp",
			Reason:     "occurred_at must be a valid non-zero UTC RFC3339 or RFC3339Nano timestamp",
			Value:      scrubOutboxBearer(ts),
		}
	}
	_, offset := parsed.Zone()
	if offset != 0 {
		return &ValidationError{
			Field:      "occurred_at",
			Constraint: "timestamp",
			Reason:     "occurred_at must have zero UTC offset",
			Value:      scrubOutboxBearer(ts),
		}
	}
	return nil
}

func validateOutboxTraceparent(tp string) error {
	if !outboxTraceparentRegex.MatchString(tp) {
		return &ValidationError{
			Field:      "traceparent",
			Constraint: "traceparent",
			Reason:     "traceparent must match W3C traceparent version 00 format",
			Value:      scrubOutboxBearer(tp),
		}
	}
	// Format is guaranteed to be: 00-<32 hex>-<16 hex>-<2 hex>
	traceID := tp[3:35]
	parentID := tp[36:52]
	if traceID == outboxAllZeroTraceID || parentID == outboxAllZeroParentID {
		return &ValidationError{
			Field:      "traceparent",
			Constraint: "traceparent",
			Reason:     "traceparent trace-id and parent-id must not be all zeros",
			Value:      scrubOutboxBearer(tp),
		}
	}
	return nil
}

func validateOutboxPayload(env *OutboxEnvelope, cfg outboxConfig) error {
	if env.Payload == nil {
		return &ValidationError{
			Field:      "payload",
			Constraint: "notNull",
			Reason:     "payload cannot be nil",
		}
	}

	switch p := env.Payload.(type) {
	case json.RawMessage:
		_, err := parseJSONObjectBytes(p)
		if err != nil {
			return err
		}
		return nil

	case map[string]any:
		if p == nil {
			return &ValidationError{
				Field:      "payload",
				Constraint: "notNull",
				Reason:     "payload map cannot be nil",
			}
		}
		raw, err := marshalRedactedJSON(p)
		if err != nil {
			return err
		}
		_, err = parseJSONObjectBytes(raw)
		return err
	}

	// Struct or pointer to struct
	val, isNil, err := derefOutboxPayload(env.Payload)
	if err != nil {
		return err
	}
	if isNil {
		return &ValidationError{
			Field:      "payload",
			Constraint: "notNull",
			Reason:     "payload cannot be nil",
		}
	}
	if val.Type() == reflect.TypeOf(time.Time{}) || val.Kind() != reflect.Struct {
		return &ValidationError{
			Field:      "payload",
			Constraint: "jsonObject",
			Reason:     fmt.Sprintf("payload must be a struct, map[string]any, or json.RawMessage JSON object, got %T: [REDACTED PAYLOAD]", env.Payload),
		}
	}

	raw, err := marshalRedactedJSON(env.Payload)
	if err != nil {
		return err
	}
	if _, err := parseJSONObjectBytes(raw); err != nil {
		return err
	}

	v, err := Compile(val.Type())
	if err != nil {
		return sanitizeValidationError(err)
	}
	if !isOutboxURNCompatible(env.ContractURN, v.Contract().URN) {
		return &ValidationError{
			Field:      "contract_urn",
			Constraint: "urn",
			Reason:     fmt.Sprintf("contract_urn is incompatible with payload contract URN %q", v.Contract().URN),
			Value:      scrubOutboxBearer(env.ContractURN),
		}
	}

	if env.Op == OutboxOpCreate || env.Op == OutboxOpUpdate {
		if err := Validate(env.Payload); err != nil {
			return sanitizeValidationError(err)
		}
	}

	return nil
}

func derefOutboxPayload(payload any) (reflect.Value, bool, error) {
	const maxDerefDepth = 32
	val := reflect.ValueOf(payload)
	for depth := 0; val.Kind() == reflect.Pointer || val.Kind() == reflect.Interface; depth++ {
		if val.IsNil() {
			return reflect.Value{}, true, nil
		}
		if depth >= maxDerefDepth {
			return reflect.Value{}, false, &ValidationError{
				Field:      "payload",
				Constraint: "depth",
				Reason:     "pointer dereference depth limit exceeded",
			}
		}
		val = val.Elem()
	}
	if !val.IsValid() {
		return reflect.Value{}, true, nil
	}
	return val, false, nil
}

func marshalRedactedJSON(v any) ([]byte, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, &ValidationError{
			Field:      "payload",
			Constraint: "jsonObject",
			Reason:     "payload failed JSON serialization: [REDACTED PAYLOAD]",
		}
	}
	return raw, nil
}

func parseJSONObjectBytes(raw []byte) (map[string]any, error) {
	if !utf8.Valid(raw) {
		return nil, &ValidationError{
			Field:      "payload",
			Constraint: "jsonObject",
			Reason:     "payload must be valid UTF-8 JSON object: [REDACTED PAYLOAD]",
		}
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return nil, &ValidationError{
			Field:      "payload",
			Constraint: "jsonObject",
			Reason:     "payload must be a single JSON object: [REDACTED PAYLOAD]",
		}
	}

	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()

	var obj map[string]any
	if err := dec.Decode(&obj); err != nil || obj == nil {
		return nil, &ValidationError{
			Field:      "payload",
			Constraint: "jsonObject",
			Reason:     "payload must decode as a valid JSON object: [REDACTED PAYLOAD]",
		}
	}

	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return nil, &ValidationError{
			Field:      "payload",
			Constraint: "jsonObject",
			Reason:     "payload must contain a single JSON object without trailing tokens: [REDACTED PAYLOAD]",
		}
	}

	return obj, nil
}

func scrubOutboxBearer(s string) string {
	return outboxBearerPattern.ReplaceAllString(s, "Bearer [REDACTED]")
}

func sanitizeValidationError(err error) error {
	if err == nil {
		return nil
	}
	var valErr *ValidationError
	if errors.As(err, &valErr) {
		return sanitizeSingleValidationError(valErr)
	}
	return errors.New(scrubOutboxBearer(err.Error()))
}

func sanitizeSingleValidationError(v *ValidationError) *ValidationError {
	if v == nil {
		return nil
	}
	if v.IsPII {
		return &ValidationError{
			Field:      v.Field,
			Constraint: v.Constraint,
			Reason:     scrubOutboxBearer(v.Reason),
			Value:      nil,
			Err:        v.Err,
			IsPII:      true,
		}
	}

	var cleanVal any
	if v.Value != nil {
		switch tv := v.Value.(type) {
		case string:
			cleanVal = scrubOutboxBearer(tv)
		default:
			formatted := fmt.Sprint(tv)
			scrubbed := scrubOutboxBearer(formatted)
			if scrubbed != formatted {
				cleanVal = scrubbed
			} else {
				cleanVal = tv
			}
		}
	}

	var cleanErr error
	if v.Err != nil {
		cleanErr = sanitizeValidationError(v.Err)
	}

	return &ValidationError{
		Field:      v.Field,
		Constraint: v.Constraint,
		Reason:     scrubOutboxBearer(v.Reason),
		Value:      cleanVal,
		Err:        cleanErr,
		IsPII:      false,
	}
}
