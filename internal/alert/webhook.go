package alert

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"
)

const (
	signatureHeader     = "X-Chronicle-Signature"
	defaultWebhookWait  = 10 * time.Second
	defaultMaxAttempts  = 3
	defaultRetryBackoff = 200 * time.Millisecond
	maxWebhookBody      = 1 << 20
)

// Payload is the structured JSON body delivered to a rule webhook.
type Payload struct {
	EventID     string            `json:"event_id"`
	RuleID      string            `json:"rule_id"`
	RuleName    string            `json:"rule_name"`
	State       string            `json:"state"`
	Severity    string            `json:"severity"`
	Value       float64           `json:"value"`
	Threshold   float64           `json:"threshold"`
	Condition   string            `json:"condition"`
	GroupKey    string            `json:"group_key"`
	Labels      map[string]string `json:"labels"`
	StartedAt   time.Time         `json:"started_at"`
	EvaluatedAt time.Time         `json:"evaluated_at"`
	ResolvedAt  *time.Time        `json:"resolved_at,omitempty"`
	Summary     string            `json:"summary"`
}

// Notifier delivers alert payloads for a rule.
type Notifier interface {
	Notify(ctx context.Context, rule Rule, payload Payload) error
}

// Dispatcher posts alert payloads with optional HMAC signatures and retries.
type Dispatcher struct {
	client      *http.Client
	timeout     time.Duration
	maxAttempts int
	backoff     time.Duration
}

// DispatcherOptions configures webhook delivery.
type DispatcherOptions struct {
	Client      *http.Client
	Timeout     time.Duration
	MaxAttempts int
	Backoff     time.Duration
}

// NewDispatcher constructs a webhook dispatcher.
func NewDispatcher(opts DispatcherOptions) *Dispatcher {
	timeout := opts.Timeout
	if timeout <= 0 {
		timeout = defaultWebhookWait
	}
	attempts := opts.MaxAttempts
	if attempts <= 0 {
		attempts = defaultMaxAttempts
	}
	backoff := opts.Backoff
	if backoff <= 0 {
		backoff = defaultRetryBackoff
	}
	client := opts.Client
	if client == nil {
		client = &http.Client{Timeout: timeout}
	}
	return &Dispatcher{
		client:      client,
		timeout:     timeout,
		maxAttempts: attempts,
		backoff:     backoff,
	}
}

// Notify delivers payload to rule.WebhookURL. Empty URLs are a no-op.
func (d *Dispatcher) Notify(ctx context.Context, rule Rule, payload Payload) error {
	if d == nil {
		d = NewDispatcher(DispatcherOptions{})
	}
	if rule.WebhookURL == "" {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if payload.Labels == nil {
		payload.Labels = map[string]string{}
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("%w: encode payload: %w", ErrWebhookFailed, err)
	}

	var lastErr error
	for attempt := 1; attempt <= d.maxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		retry, err := d.post(ctx, rule, body)
		if err == nil {
			return nil
		}
		lastErr = err
		if !retry || attempt == d.maxAttempts {
			break
		}
		if waitErr := sleepBackoff(ctx, d.backoff<<(attempt-1)); waitErr != nil {
			return waitErr
		}
	}
	if lastErr == nil {
		lastErr = ErrWebhookFailed
	}
	return lastErr
}

func (d *Dispatcher) post(ctx context.Context, rule Rule, body []byte) (bool, error) {
	reqCtx := ctx
	var cancel context.CancelFunc
	if _, hasDeadline := ctx.Deadline(); !hasDeadline && d.timeout > 0 {
		reqCtx, cancel = context.WithTimeout(ctx, d.timeout)
		defer cancel()
	}
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, rule.WebhookURL, bytes.NewReader(body))
	if err != nil {
		return false, fmt.Errorf("%w: %w", ErrWebhookFailed, err)
	}
	req.Header.Set("Content-Type", "application/json")
	if rule.WebhookSecret != "" {
		req.Header.Set(signatureHeader, signPayload(rule.WebhookSecret, body))
	}

	resp, err := d.client.Do(req)
	if err != nil {
		return true, fmt.Errorf("%w: %w", ErrWebhookFailed, err)
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxWebhookBody))

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return false, nil
	}
	err = fmt.Errorf("%w: status %d", ErrWebhookFailed, resp.StatusCode)
	if resp.StatusCode >= 500 {
		return true, err
	}
	return false, err
}

func signPayload(secret string, body []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write(body)
	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}

func sleepBackoff(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// VerifySignature reports whether header matches the HMAC-SHA256 of body.
func VerifySignature(secret, header string, body []byte) bool {
	if secret == "" || header == "" {
		return false
	}
	expected := signPayload(secret, body)
	return hmac.Equal([]byte(expected), []byte(header))
}
