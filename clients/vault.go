package clients

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	vaultv1 "github.com/supercargo-dev/supercargo-sdk-go/gen/go/vault/v1"
)

var _ io.Closer = (*VaultClient)(nil)

// VaultClient provides an idiomatic Go client for the Supercargo Vault Service.
type VaultClient struct {
	stub     vaultv1.VaultServiceClient
	conn     *grpc.ClientConn
	ownsConn bool
	opts     *clientOptions
}

// WithVaultStub specifies a custom VaultServiceClient stub, primarily for testing mock behaviors.
func WithVaultStub(stub vaultv1.VaultServiceClient) Option {
	return func(o *clientOptions) {
		o.vaultStub = stub
	}
}

// NewVaultClient creates a new VaultClient for the given target address.
func NewVaultClient(target string, opts ...Option) (*VaultClient, error) {
	options := defaultOptions()
	for _, opt := range opts {
		if opt != nil {
			opt(options)
		}
	}

	if stub, ok := options.vaultStub.(vaultv1.VaultServiceClient); ok && stub != nil {
		return &VaultClient{
			stub:     stub,
			conn:     nil,
			ownsConn: false,
			opts:     options,
		}, nil
	}

	var conn *grpc.ClientConn
	var ownsConn bool

	if options.conn != nil {
		conn = options.conn
		ownsConn = false
	} else {
		dialOpts := options.dialOptions
		if options.insecure {
			dialOpts = append(dialOpts, grpc.WithTransportCredentials(insecure.NewCredentials()))
		} else if options.creds != nil {
			dialOpts = append(dialOpts, grpc.WithTransportCredentials(options.creds))
		} else {
			dialOpts = append(dialOpts, grpc.WithTransportCredentials(credentials.NewClientTLSFromCert(nil, "")))
		}

		c, err := grpc.NewClient(target, dialOpts...)
		if err != nil {
			safeTarget := redactCredentials(target, options.token)
			return nil, fmt.Errorf("failed to dial vault service at %s: %w", safeTarget, sanitizeError(err, options.token))
		}
		conn = c
		ownsConn = true
	}

	return &VaultClient{
		stub:     vaultv1.NewVaultServiceClient(conn),
		conn:     conn,
		ownsConn: ownsConn,
		opts:     options,
	}, nil
}

// EncryptFieldInput defines a single field to encrypt inline under the resolved entity DEK.
type EncryptFieldInput struct {
	Key       string
	AADField  string
	Plaintext string
}

// TokenizeResult contains the pseudonymized identifier tokens, blind search hash,
// and validated AEAD ciphertexts keyed by EncryptFieldInput.Key.
type TokenizeResult struct {
	Tokens          map[string]string
	IDSearchHash    string
	EncryptedValues map[string]string
}

// EncryptedValuesMap converts validated EncryptedFieldOutput entries into a map keyed by Key.
func EncryptedValuesMap(outputs []*vaultv1.EncryptedFieldOutput) (map[string]string, error) {
	result := make(map[string]string, len(outputs))
	for i, item := range outputs {
		if item == nil {
			return nil, fmt.Errorf("%w: fail-closed: nil encrypted field output at index %d (remediation: verify Vault service health and response integrity)", ErrSystemUnavailable, i)
		}
		if strings.TrimSpace(item.Key) == "" {
			return nil, fmt.Errorf("%w: fail-closed: blank encrypted field key at index %d (remediation: verify Vault service health and response integrity)", ErrSystemUnavailable, i)
		}
		if _, dup := result[item.Key]; dup {
			return nil, fmt.Errorf("%w: fail-closed: duplicate encrypted field key %q (remediation: verify Vault service health and response integrity)", ErrSystemUnavailable, item.Key)
		}
		result[item.Key] = item.Ciphertext
	}
	return result, nil
}

// Tokenize executes single-entity pseudonymization and optional inline field encryption with retry and auth refresh.
func (c *VaultClient) Tokenize(ctx context.Context, identityDomainURN string, cascade []*vaultv1.EntityIdentifier, encryptFields ...EncryptFieldInput) (*TokenizeResult, error) {
	if c == nil || c.opts == nil || c.stub == nil {
		return nil, errors.New("vault Tokenize failed: client is not initialized")
	}

	protoEncryptFields := make([]*vaultv1.EncryptFieldInput, 0, len(encryptFields))
	for _, f := range encryptFields {
		protoEncryptFields = append(protoEncryptFields, &vaultv1.EncryptFieldInput{
			Key:       f.Key,
			AadField:  f.AADField,
			Plaintext: f.Plaintext,
		})
	}

	req := &vaultv1.TokenizeRequest{
		IdentityDomainUrn: identityDomainURN,
		Cascade:           cascade,
		EncryptFields:     protoEncryptFields,
	}

	secrets := newSecretTracker(c.opts.token)
	var out *TokenizeResult
	err := executeVaultRPC(ctx, c, "Tokenize", secrets,
		func(callCtx context.Context) (*vaultv1.TokenizeResponse, error) {
			return c.stub.Tokenize(callCtx, req)
		},
		func(resp *vaultv1.TokenizeResponse, secretVals []string) error {
			if resp == nil {
				return fmt.Errorf("%w: received nil response from vault service", ErrSystemUnavailable)
			}
			encMap, err := validateEncryptedFieldOutputs(protoEncryptFields, resp.EncryptedValues, secretVals...)
			if err != nil {
				return err
			}
			if len(cascade) > 0 {
				if err := validateIdentifierTokens(identityDomainURN, "", cascade, resp.Tokens, secretVals...); err != nil {
					return err
				}
			}
			tokens := make(map[string]string, len(resp.Tokens))
			for k, v := range resp.Tokens {
				tokens[k] = v
			}
			out = &TokenizeResult{
				Tokens:          tokens,
				IDSearchHash:    resp.IdSearchHash,
				EncryptedValues: encMap,
			}
			return nil
		},
	)
	if err != nil {
		return nil, err
	}
	return out, nil
}

// BatchTokenize executes batch pseudonymization across entity cascades with automatic sub-batch chunking.
func (c *VaultClient) BatchTokenize(ctx context.Context, identityDomainURN string, cascades []*vaultv1.EntityCascade) ([]*vaultv1.EntityCascadeResult, error) {
	if c == nil || c.opts == nil || c.stub == nil {
		return nil, errors.New("vault BatchTokenize failed: client is not initialized")
	}
	if len(cascades) == 0 {
		return []*vaultv1.EntityCascadeResult{}, nil
	}

	secrets := newSecretTracker(c.opts.token)
	chunkSize := c.opts.chunkSize
	if chunkSize <= 0 {
		chunkSize = 100
	}

	allResults := make([]*vaultv1.EntityCascadeResult, 0, len(cascades))

	for offset := 0; offset < len(cascades); offset += chunkSize {
		end := offset + chunkSize
		if end > len(cascades) {
			end = len(cascades)
		}
		chunk := cascades[offset:end]

		req := &vaultv1.BatchTokenizeRequest{
			IdentityDomainUrn: identityDomainURN,
			Cascades:          chunk,
		}

		var chunkResults []*vaultv1.EntityCascadeResult
		err := executeVaultRPC(ctx, c, "BatchTokenize", secrets,
			func(callCtx context.Context) (*vaultv1.BatchTokenizeResponse, error) {
				return c.stub.BatchTokenize(callCtx, req)
			},
			func(resp *vaultv1.BatchTokenizeResponse, secretVals []string) error {
				if resp == nil {
					return fmt.Errorf("%w: received nil response from vault service", ErrSystemUnavailable)
				}
				if len(resp.Results) != len(chunk) {
					return fmt.Errorf("%w: vault response cardinality mismatch: expected %d results, received %d", ErrSystemUnavailable, len(chunk), len(resp.Results))
				}
				for i, cascade := range chunk {
					if err := validateCascadeResult(identityDomainURN, offset+i, cascade, resp.Results[i], secretVals...); err != nil {
						return err
					}
				}
				chunkResults = resp.Results
				return nil
			},
		)
		if err != nil {
			return nil, err
		}

		allResults = append(allResults, chunkResults...)
	}

	return allResults, nil
}

func executeVaultRPC[Resp any](
	ctx context.Context,
	c *VaultClient,
	opName string,
	secrets *secretTracker,
	call func(context.Context) (Resp, error),
	validate func(Resp, []string) error,
) error {
	maxRetries := c.opts.maxRetries
	if maxRetries < 1 {
		maxRetries = 1
	}

	var lastErr error
	for attempt := 1; attempt <= maxRetries; attempt++ {
		authCtx, resolvedToken, err := attachAuthMetadataWithToken(ctx, c.opts)
		secrets.add(resolvedToken)
		if err != nil {
			return sanitizeError(err, secrets.values()...)
		}

		callCtx := authCtx
		var cancel context.CancelFunc
		if c.opts.timeout > 0 {
			callCtx, cancel = context.WithTimeout(authCtx, c.opts.timeout)
		}

		resp, err := call(callCtx)
		if cancel != nil {
			cancel()
		}

		if err == nil {
			return validate(resp, secrets.values())
		}

		st, ok := status.FromError(err)
		if ok && isRetryableStatusCode(st.Code()) {
			lastErr = err
			if attempt < maxRetries {
				if ctxErr := ctx.Err(); ctxErr != nil {
					return sanitizeError(ctxErr, secrets.values()...)
				}
				delay := computeBackoff(c.opts.retryDelay, attempt)
				timer := time.NewTimer(delay)
				select {
				case <-ctx.Done():
					timer.Stop()
					return sanitizeError(ctx.Err(), secrets.values()...)
				case <-timer.C:
				}
				continue
			}
			break
		}
		return fmt.Errorf("vault %s failed: %w", opName, sanitizeError(err, secrets.values()...))
	}

	return fmt.Errorf("exhausted retries in vault %s: %w", opName, sanitizeError(lastErr, secrets.values()...))
}

// Close closes the underlying gRPC connection if owned by this client.
func (c *VaultClient) Close() error {
	if c != nil && c.ownsConn && c.conn != nil {
		return c.conn.Close()
	}
	return nil
}

func validateEncryptedFieldOutputs(reqFields []*vaultv1.EncryptFieldInput, respOutputs []*vaultv1.EncryptedFieldOutput, _ ...string) (map[string]string, error) {
	if len(respOutputs) != len(reqFields) {
		return nil, fmt.Errorf("%w: fail-closed: encrypted field cardinality mismatch: expected %d, received %d (remediation: verify Vault service health and encryption response integrity)", ErrSystemUnavailable, len(reqFields), len(respOutputs))
	}
	return EncryptedValuesMap(respOutputs)
}

func validateCascadeResult(identityDomainURN string, idx int, cascade *vaultv1.EntityCascade, result *vaultv1.EntityCascadeResult, secrets ...string) error {
	if cascade == nil {
		return fmt.Errorf("%w: nil input cascade at index %d", ErrSystemUnavailable, idx)
	}
	if result == nil {
		return fmt.Errorf("%w: nil cascade result at index %d", ErrSystemUnavailable, idx)
	}
	if result.ContextId != cascade.ContextId {
		return fmt.Errorf(
			"%w: vault response context_id mismatch: expected '%s', got '%s'",
			ErrSystemUnavailable,
			redactCredentials(cascade.ContextId, secrets...),
			redactCredentials(result.ContextId, secrets...),
		)
	}
	if _, err := validateEncryptedFieldOutputs(cascade.EncryptFields, result.EncryptedValues, secrets...); err != nil {
		return err
	}
	if len(cascade.Identifiers) == 0 {
		return nil
	}
	return validateIdentifierTokens(identityDomainURN, cascade.ContextId, cascade.Identifiers, result.Tokens, secrets...)
}

func validateIdentifierTokens(identityDomainURN, contextID string, identifiers []*vaultv1.EntityIdentifier, tokens map[string]string, secrets ...string) error {
	if len(tokens) == 0 {
		return fmt.Errorf(
			"%w: fail-closed: vault returned empty token mapping for cascade context_id '%s' (remediation: verify Vault service health and identity domain salt configuration)",
			ErrSystemUnavailable,
			redactCredentials(contextID, secrets...),
		)
	}

	for _, ident := range identifiers {
		if ident == nil || strings.TrimSpace(ident.Value) == "" {
			return fmt.Errorf(
				"%w: fail-closed: invalid or empty identifier '%s' [MASKED] in cascade context_id '%s' (remediation: provide non-empty entity URN and identifier value)",
				ErrSystemUnavailable,
				redactIdentifierURN(ident, secrets...),
				redactCredentials(contextID, secrets...),
			)
		}

		tok, ok := resolveIdentifierToken(tokens, ident, identifiers)
		if !ok || !isValidToken(tok) {
			return fmt.Errorf(
				"%w: fail-closed: vault returned missing or invalid token for cascade context_id '%s', identifier '%s' [MASKED] in domain '%s' (remediation: verify Vault service health, identity domain salt configuration, and BatchTokenize response integrity)",
				ErrSystemUnavailable,
				redactCredentials(contextID, secrets...),
				redactIdentifierURN(ident, secrets...),
				redactCredentials(identityDomainURN, secrets...),
			)
		}
	}
	return nil
}

func redactIdentifierURN(ident *vaultv1.EntityIdentifier, secrets ...string) string {
	if ident == nil || strings.TrimSpace(ident.Urn) == "" {
		return "unknown"
	}
	return redactCredentials(ident.Urn, secrets...)
}

func resolveIdentifierToken(tokens map[string]string, ident *vaultv1.EntityIdentifier, allIdentifiers []*vaultv1.EntityIdentifier) (string, bool) {
	if ident.Urn != "" {
		compositeKey := ident.Urn + ":" + ident.Value
		if tok, ok := tokens[compositeKey]; ok {
			return tok, true
		}
		for _, otherIdent := range allIdentifiers {
			if otherIdent == nil || otherIdent.Urn == "" {
				continue
			}
			if _, ok := tokens[otherIdent.Urn+":"+ident.Value]; ok {
				return "", false
			}
		}
	}
	tok, ok := tokens[ident.Value]
	return tok, ok
}

func isValidToken(tok string) bool {
	if strings.TrimSpace(tok) == "" {
		return false
	}
	for i := 0; i < len(tok); i++ {
		b := tok[i]
		if b < 0x20 || b == 0x7f {
			return false
		}
	}
	return true
}
