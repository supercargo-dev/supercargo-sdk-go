package sc

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"reflect"
	"regexp"
	"sort"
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

// OutboxValidationMode controls runtime validation behavior for outbox constructors and marshalers.
type OutboxValidationMode string

const (
	// OutboxValidationOff skips runtime envelope and payload validation (default for production hot paths).
	OutboxValidationOff OutboxValidationMode = "off"
	// OutboxValidationObserve runs full validation, invokes the OnValidationError callback with redacted errors,
	// and still emits the envelope/JSON bytes without failing the operational write.
	OutboxValidationObserve OutboxValidationMode = "observe"
	// OutboxValidationStrict runs full validation and fails closed before SQL INSERT (ideal for CI/tests).
	OutboxValidationStrict OutboxValidationMode = "strict"
)

// OutboxValidationEnvVar is the environment variable that configures default outbox validation mode
// ("off", "observe", or "strict") when no explicit WithValidationMode option is supplied.
const OutboxValidationEnvVar = "SUPERCARGO_OUTBOX_VALIDATION"

// IsValid reports whether m is one of the closed canonical values ("off", "observe", "strict").
func (m OutboxValidationMode) IsValid() bool {
	return m == OutboxValidationOff || m == OutboxValidationObserve || m == OutboxValidationStrict
}

// String returns the canonical string representation for m.
func (m OutboxValidationMode) String() string {
	return string(m)
}

type outboxConfig struct {
	traceparent       string
	contractModel     any
	hasModel          bool
	validationMode    OutboxValidationMode
	hasValidationMode bool
	onValidationError func(error)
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

// WithValidationMode explicitly sets the outbox validation mode, taking precedence over SUPERCARGO_OUTBOX_VALIDATION.
func WithValidationMode(mode OutboxValidationMode) OutboxOption {
	return func(c *outboxConfig) {
		c.validationMode = mode
		c.hasValidationMode = true
	}
}

// WithOnValidationError registers a callback invoked with redacted validation errors in OutboxValidationObserve mode.
func WithOnValidationError(fn func(error)) OutboxOption {
	return func(c *outboxConfig) {
		c.onValidationError = fn
	}
}

func applyOutboxOptions(opts ...OutboxOption) outboxConfig {
	var cfg outboxConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return cfg
}

func parseOutboxValidationMode(raw string) OutboxValidationMode {
	normalized := OutboxValidationMode(strings.ToLower(strings.TrimSpace(raw)))
	if normalized.IsValid() {
		return normalized
	}
	return OutboxValidationOff
}

func resolveOutboxValidationMode(cfg *outboxConfig) OutboxValidationMode {
	if cfg != nil && cfg.hasValidationMode {
		return parseOutboxValidationMode(string(cfg.validationMode))
	}
	return parseOutboxValidationMode(os.Getenv(OutboxValidationEnvVar))
}

func applyOutboxValidationMode(env *OutboxEnvelope, cfg *outboxConfig) error {
	switch resolveOutboxValidationMode(cfg) {
	case OutboxValidationStrict:
		return validateOutboxEnvelopeWithConfig(env, cfg)
	case OutboxValidationObserve:
		if err := validateOutboxEnvelopeWithConfig(env, cfg); err != nil && cfg.onValidationError != nil {
			cfg.onValidationError(err)
		}
		return nil
	default:
		return nil
	}
}

var (
	outboxURNRegex         = regexp.MustCompile(`^urn:supercargo:[a-z0-9-]+:[a-z0-9_-]+:[a-z0-9.-]+(:[a-z0-9.-]+)*$`)
	outboxTraceparentRegex = regexp.MustCompile(`^00-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}$`)
	outboxBearerPattern    = regexp.MustCompile(`(?i)\bBearer\s+(?:Bearer\s+)*(?:\[REDACTED\]|"[^"]*"|'[^']*'|["'](?:\[REDACTED\]|[^\s"',;\)\]]+)|[^\s"',;\)\]]+)`)
)

const (
	outboxMaxURNSegmentBytes = 128
	outboxMaxDerefDepth      = 32
	outboxAllZeroTraceID     = "00000000000000000000000000000000"
	outboxAllZeroParentID    = "0000000000000000"
)

// NewOutboxEnvelope constructs a canonical OutboxEnvelope and applies the configured
// validation mode (defaulting to OutboxValidationOff unless overridden by
// SUPERCARGO_OUTBOX_VALIDATION or WithValidationMode).
// Non-zero occurredAt values are normalized to UTC RFC3339Nano.
func NewOutboxEnvelope(
	eventID string,
	contractURN string,
	op OutboxOp,
	sequence int64,
	occurredAt time.Time,
	payload any,
	opts ...OutboxOption,
) (*OutboxEnvelope, error) {
	cfg := applyOutboxOptions(opts...)

	var formattedTime string
	if !occurredAt.IsZero() {
		formattedTime = occurredAt.UTC().Format(time.RFC3339Nano)
	}

	env := &OutboxEnvelope{
		EventID:     eventID,
		ContractURN: contractURN,
		Op:          op,
		Sequence:    sequence,
		OccurredAt:  formattedTime,
		Payload:     payload,
		Traceparent: cfg.traceparent,
	}

	if err := applyOutboxValidationMode(env, &cfg); err != nil {
		return nil, err
	}
	return env, nil
}

// ValidateOutboxEnvelope unconditionally validates envelope headers, payload JSON object structure,
// contract URN compatibility, and payload constraints (full schema for "c"/"u",
// primary-key enforcement for "d"), ignoring OutboxValidationMode and SUPERCARGO_OUTBOX_VALIDATION.
func ValidateOutboxEnvelope(env *OutboxEnvelope, opts ...OutboxOption) error {
	cfg := applyOutboxOptions(opts...)
	return validateOutboxEnvelopeWithConfig(env, &cfg)
}

func validateOutboxEnvelopeWithConfig(env *OutboxEnvelope, cfg *outboxConfig) error {
	if env == nil {
		return &ValidationError{
			Field:      "envelope",
			Constraint: "notNull",
			Reason:     "outbox envelope cannot be nil",
		}
	}

	if err := validateOutboxHeaders(env); err != nil {
		return err
	}

	var modelV *Validator
	if cfg != nil && cfg.hasModel {
		var err error
		modelV, err = resolveOutboxContractModel(cfg.contractModel, env.ContractURN)
		if err != nil {
			return err
		}
	}

	return validateOutboxPayload(env, modelV)
}

// MarshalOutboxRecord applies the configured validation mode and serializes the complete
// envelope to deterministic UTF-8 JSON bytes ready for database/sql or pgx insertion.
func MarshalOutboxRecord(env *OutboxEnvelope, opts ...OutboxOption) ([]byte, error) {
	if env == nil {
		return nil, &ValidationError{
			Field:      "envelope",
			Constraint: "notNull",
			Reason:     "outbox envelope cannot be nil",
		}
	}
	cfg := applyOutboxOptions(opts...)
	if err := applyOutboxValidationMode(env, &cfg); err != nil {
		return nil, err
	}
	return marshalRedactedJSON(env)
}

// MarshalPayload applies the configured validation mode and serializes only Payload as a
// deterministic UTF-8 JSON object ready for relational JSONB column insertion.
func (e *OutboxEnvelope) MarshalPayload(opts ...OutboxOption) (json.RawMessage, error) {
	if e == nil {
		return nil, &ValidationError{
			Field:      "envelope",
			Constraint: "notNull",
			Reason:     "outbox envelope cannot be nil",
		}
	}
	cfg := applyOutboxOptions(opts...)
	if err := applyOutboxValidationMode(e, &cfg); err != nil {
		return nil, err
	}
	raw, err := marshalRedactedJSON(e.Payload)
	if err != nil {
		return nil, err
	}
	return json.RawMessage(raw), nil
}

func resolveOutboxContractModel(model any, envelopeURN string) (*Validator, error) {
	if model == nil {
		return nil, &ValidationError{
			Field:      "payload",
			Constraint: "contract",
			Reason:     "contract model cannot be nil",
		}
	}
	v, err := Compile(model)
	if err != nil {
		return nil, &ValidationError{
			Field:      "payload",
			Constraint: "contract",
			Reason:     "invalid contract model",
			Err:        sanitizeValidationError(err),
		}
	}
	if v.typ == reflect.TypeOf(time.Time{}) {
		return nil, &ValidationError{
			Field:      "payload",
			Constraint: "contract",
			Reason:     "contract model cannot be time.Time",
		}
	}
	if !isOutboxURNCompatible(envelopeURN, v.Contract().URN) {
		return nil, &ValidationError{
			Field:      "contract_urn",
			Constraint: "urn",
			Reason:     fmt.Sprintf("contract_urn is incompatible with contract model URN %q", v.Contract().URN),
			Value:      scrubOutboxBearer(envelopeURN),
		}
	}
	return v, nil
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

func validateOutboxPayload(env *OutboxEnvelope, modelV *Validator) error {
	if env.Payload == nil {
		return &ValidationError{
			Field:      "payload",
			Constraint: "notNull",
			Reason:     "payload cannot be nil",
		}
	}

	switch p := env.Payload.(type) {
	case json.RawMessage:
		obj, err := parseJSONObjectBytes(p)
		if err != nil {
			return err
		}
		return validateDynamicJSONPayload(env.Op, p, obj, modelV)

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
		obj, err := parseJSONObjectBytes(raw)
		if err != nil {
			return err
		}
		return validateDynamicJSONPayload(env.Op, raw, obj, modelV)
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
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return &ValidationError{
			Field:      "payload",
			Constraint: "jsonObject",
			Reason:     "payload must be a single JSON object: [REDACTED PAYLOAD]",
		}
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

	if env.Op == OutboxOpDelete {
		return validateStructPrimaryKeys(val, v)
	}

	if err := Validate(env.Payload); err != nil {
		return sanitizeValidationError(err)
	}
	return nil
}

func validateDynamicJSONPayload(op OutboxOp, raw []byte, obj map[string]any, modelV *Validator) error {
	if op == OutboxOpDelete && len(obj) == 0 {
		return &ValidationError{
			Field:      "payload",
			Constraint: "primaryKey",
			Reason:     "delete payload JSON object cannot be empty",
		}
	}
	if modelV == nil {
		return nil
	}

	if op == OutboxOpDelete {
		pkFields := sortedPrimaryKeyFields(modelV)
		if len(pkFields) == 0 {
			return &ValidationError{
				Field:      "payload",
				Constraint: "primaryKey",
				Reason:     "delete operation requires contract schema with at least one primary_key field",
			}
		}
		for _, pkField := range pkFields {
			meta := modelV.metadata[pkField]
			isPII := meta.IsPII != nil && *meta.IsPII
			jsonKey := modelV.jsonNames[pkField]
			if jsonKey == "" {
				jsonKey = pkField
			}
			val, exists := obj[jsonKey]
			if !exists || isJSONPrimaryKeyEmpty(val) {
				return &ValidationError{
					Field:      pkField,
					Constraint: "primaryKey",
					Reason:     fmt.Sprintf("primary key field %q (json %q) must be present and non-empty on delete", pkField, jsonKey),
					IsPII:      isPII,
				}
			}
		}

		instancePtr := reflect.New(modelV.typ)
		if err := json.Unmarshal(raw, instancePtr.Interface()); err != nil {
			return &ValidationError{
				Field:      "payload",
				Constraint: "contract",
				Reason:     "delete payload does not match contract model: [REDACTED PAYLOAD]",
			}
		}
		return validateStructPrimaryKeys(instancePtr.Elem(), modelV)
	}

	// Create / Update with contract model: unmarshal and run full Validate
	instancePtr := reflect.New(modelV.typ)
	if err := json.Unmarshal(raw, instancePtr.Interface()); err != nil {
		return &ValidationError{
			Field:      "payload",
			Constraint: "contract",
			Reason:     "payload does not match contract model: [REDACTED PAYLOAD]",
		}
	}
	if err := Validate(instancePtr.Interface()); err != nil {
		return sanitizeValidationError(err)
	}
	return nil
}

func isJSONPrimaryKeyEmpty(val any) bool {
	if val == nil {
		return true
	}
	switch v := val.(type) {
	case string:
		return v == ""
	case []any:
		return len(v) == 0
	case map[string]any:
		return len(v) == 0
	default:
		return false
	}
}

func sortedPrimaryKeyFields(v *Validator) []string {
	pkFields := make([]string, 0, len(v.metadata))
	for name, meta := range v.metadata {
		if meta.IsPrimaryKey != nil && *meta.IsPrimaryKey {
			pkFields = append(pkFields, name)
		}
	}
	sort.Strings(pkFields)
	return pkFields
}

func validateStructPrimaryKeys(val reflect.Value, v *Validator) error {
	pkFields := sortedPrimaryKeyFields(v)
	if len(pkFields) == 0 {
		return &ValidationError{
			Field:      "payload",
			Constraint: "primaryKey",
			Reason:     "delete operation requires contract schema with at least one primary_key field",
		}
	}

	for _, fieldName := range pkFields {
		meta := v.metadata[fieldName]
		isPII := meta.IsPII != nil && *meta.IsPII
		idx, ok := v.fieldIndices[fieldName]
		if !ok {
			return &ValidationError{
				Field:      fieldName,
				Constraint: "primaryKey",
				Reason:     fmt.Sprintf("primary key field %q index not found", fieldName),
				IsPII:      isPII,
			}
		}
		if err := validatePrimaryKeyFieldPresent(val, idx, fieldName, isPII); err != nil {
			return err
		}
	}

	for _, chk := range v.pkChecks {
		if err := chk(val, nil); err != nil {
			return sanitizeValidationError(err)
		}
	}
	return nil
}

func validatePrimaryKeyFieldPresent(val reflect.Value, idx []int, fieldName string, isPII bool) error {
	curr := val
	var visited *ptrStack
	for _, i := range idx {
		var isCycle bool
		curr, visited, isCycle = derefAndCheckCycle(curr, visited)
		if isCycle || (curr.Kind() == reflect.Pointer && curr.IsNil()) || curr.Kind() != reflect.Struct {
			return &ValidationError{
				Field:      fieldName,
				Constraint: "primaryKey",
				Reason:     fmt.Sprintf("primary key field %q cannot be nil on delete", fieldName),
				IsPII:      isPII,
			}
		}
		curr = curr.Field(i)
	}

	for depth := 0; curr.Kind() == reflect.Pointer || curr.Kind() == reflect.Interface; depth++ {
		if depth >= outboxMaxDerefDepth {
			return &ValidationError{
				Field:      fieldName,
				Constraint: "primaryKey",
				Reason:     fmt.Sprintf("primary key field %q dereference depth limit exceeded", fieldName),
				IsPII:      isPII,
			}
		}
		if curr.Kind() == reflect.Pointer {
			var isCycle bool
			curr, visited, isCycle = derefAndCheckCycle(curr, visited)
			if isCycle || !curr.IsValid() || (curr.Kind() == reflect.Pointer && curr.IsNil()) {
				return &ValidationError{
					Field:      fieldName,
					Constraint: "primaryKey",
					Reason:     fmt.Sprintf("primary key field %q cannot be nil on delete", fieldName),
					IsPII:      isPII,
				}
			}
			continue
		}
		if curr.IsNil() {
			return &ValidationError{
				Field:      fieldName,
				Constraint: "primaryKey",
				Reason:     fmt.Sprintf("primary key field %q cannot be nil on delete", fieldName),
				IsPII:      isPII,
			}
		}
		curr = curr.Elem()
	}
	if !curr.IsValid() {
		return &ValidationError{
			Field:      fieldName,
			Constraint: "primaryKey",
			Reason:     fmt.Sprintf("primary key field %q cannot be nil on delete", fieldName),
			IsPII:      isPII,
		}
	}

	switch curr.Kind() {
	case reflect.String:
		if curr.String() == "" {
			return &ValidationError{
				Field:      fieldName,
				Constraint: "primaryKey",
				Reason:     fmt.Sprintf("primary key field %q cannot be empty on delete", fieldName),
				IsPII:      isPII,
			}
		}
	case reflect.Slice, reflect.Array, reflect.Map:
		if curr.Len() == 0 {
			return &ValidationError{
				Field:      fieldName,
				Constraint: "primaryKey",
				Reason:     fmt.Sprintf("primary key field %q cannot be empty on delete", fieldName),
				IsPII:      isPII,
			}
		}
	case reflect.Struct:
		if curr.Type() == reflect.TypeOf(time.Time{}) {
			var isZeroTime bool
			if curr.CanInterface() {
				isZeroTime = curr.Interface().(time.Time).IsZero()
			} else {
				isZeroTime = curr.IsZero()
			}
			if isZeroTime {
				return &ValidationError{
					Field:      fieldName,
					Constraint: "primaryKey",
					Reason:     fmt.Sprintf("primary key field %q cannot be zero time on delete", fieldName),
					IsPII:      isPII,
				}
			}
		}
	}

	return nil
}

func derefOutboxPayload(payload any) (reflect.Value, bool, error) {
	val := reflect.ValueOf(payload)
	for depth := 0; val.Kind() == reflect.Pointer || val.Kind() == reflect.Interface; depth++ {
		if val.IsNil() {
			return reflect.Value{}, true, nil
		}
		if depth >= outboxMaxDerefDepth {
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

type sanitizedWrappedError struct {
	msg string
	err error
}

func (e *sanitizedWrappedError) Error() string { return e.msg }
func (e *sanitizedWrappedError) Unwrap() error { return e.err }

func sanitizeValidationError(err error) error {
	if err == nil {
		return nil
	}
	if valErr, ok := err.(*ValidationError); ok {
		return sanitizeSingleValidationError(valErr)
	}
	if unwrapped := errors.Unwrap(err); unwrapped != nil {
		return &sanitizedWrappedError{
			msg: scrubOutboxBearer(err.Error()),
			err: sanitizeValidationError(unwrapped),
		}
	}
	return errors.New(scrubOutboxBearer(err.Error()))
}

func sanitizeSingleValidationError(v *ValidationError) *ValidationError {
	if v == nil {
		return nil
	}
	if v.IsPII {
		var cleanErr error
		if v.Err != nil {
			cleanErr = sanitizeValidationError(v.Err)
		}
		return &ValidationError{
			Field:      scrubOutboxBearer(v.Field),
			Constraint: v.Constraint,
			Reason:     scrubOutboxBearer(v.Reason),
			Value:      nil,
			Err:        cleanErr,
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
		Field:      scrubOutboxBearer(v.Field),
		Constraint: v.Constraint,
		Reason:     scrubOutboxBearer(v.Reason),
		Value:      cleanVal,
		Err:        cleanErr,
		IsPII:      false,
	}
}
