package alert

import (
	"encoding/json"
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/suhr25/chronicle/internal/cql"
)

const (
	// TargetLogs evaluates a rule against log records.
	TargetLogs = "logs"
	// TargetSpans evaluates a rule against span records.
	TargetSpans = "spans"

	// ConditionGT fires when the value is greater than the threshold.
	ConditionGT = ">"
	// ConditionGTE fires when the value is greater than or equal to the threshold.
	ConditionGTE = ">="
	// ConditionLT fires when the value is less than the threshold.
	ConditionLT = "<"
	// ConditionLTE fires when the value is less than or equal to the threshold.
	ConditionLTE = "<="
	// ConditionEQ fires when the value equals the threshold.
	ConditionEQ = "=="
	// ConditionNE fires when the value does not equal the threshold.
	ConditionNE = "!="

	// SeverityInfo is the lowest alert severity.
	SeverityInfo = "info"
	// SeverityWarning is the default alert severity.
	SeverityWarning = "warning"
	// SeverityCritical is the highest alert severity.
	SeverityCritical = "critical"

	// StateOK means the rule is not currently alerting.
	StateOK = "ok"
	// StatePending means the threshold is breached but For has not elapsed.
	StatePending = "pending"
	// StateFiring means the alert is active.
	StateFiring = "firing"
	// StateResolved means a firing alert has cleared.
	StateResolved = "resolved"

	defaultWindow   = 5 * time.Minute
	defaultInterval = 30 * time.Second
	defaultCooldown = 15 * time.Minute
	defaultFor      = time.Duration(0)
)

// Rule is a CQL-backed alerting rule.
type Rule struct {
	ID            string            `json:"id"`
	Name          string            `json:"name"`
	Description   string            `json:"description,omitempty"`
	Query         string            `json:"query"`
	Target        string            `json:"target"`
	Window        time.Duration     `json:"-"`
	Interval      time.Duration     `json:"-"`
	Condition     string            `json:"condition"`
	Threshold     float64           `json:"threshold"`
	For           time.Duration     `json:"-"`
	Cooldown      time.Duration     `json:"-"`
	Severity      string            `json:"severity"`
	WebhookURL    string            `json:"webhook_url,omitempty"`
	WebhookSecret string            `json:"webhook_secret,omitempty"`
	Labels        map[string]string `json:"labels,omitempty"`
	Enabled       bool              `json:"enabled"`
	CreatedAt     time.Time         `json:"created_at"`
	UpdatedAt     time.Time         `json:"updated_at"`
}

type ruleJSON struct {
	ID            string            `json:"id,omitempty"`
	Name          string            `json:"name"`
	Description   string            `json:"description,omitempty"`
	Query         string            `json:"query"`
	Target        string            `json:"target,omitempty"`
	Window        string            `json:"window,omitempty"`
	Interval      string            `json:"interval,omitempty"`
	Condition     string            `json:"condition"`
	Threshold     float64           `json:"threshold"`
	For           string            `json:"for,omitempty"`
	Cooldown      string            `json:"cooldown,omitempty"`
	Severity      string            `json:"severity,omitempty"`
	WebhookURL    string            `json:"webhook_url,omitempty"`
	WebhookSecret string            `json:"webhook_secret,omitempty"`
	Labels        map[string]string `json:"labels,omitempty"`
	Enabled       *bool             `json:"enabled,omitempty"`
	CreatedAt     time.Time         `json:"created_at,omitempty"`
	UpdatedAt     time.Time         `json:"updated_at,omitempty"`
}

// Clone returns a deep copy of r.
func (r Rule) Clone() Rule {
	out := r
	out.Labels = cloneLabels(r.Labels)
	return out
}

// Redacted returns a copy of r with the webhook secret cleared.
func (r Rule) Redacted() Rule {
	out := r.Clone()
	out.WebhookSecret = ""
	return out
}

// MarshalJSON encodes durations as strings and includes the webhook secret.
// Persistence uses this form. HTTP handlers must call Redacted first.
func (r Rule) MarshalJSON() ([]byte, error) {
	enabled := r.Enabled
	payload := ruleJSON{
		ID:            r.ID,
		Name:          r.Name,
		Description:   r.Description,
		Query:         r.Query,
		Target:        r.Target,
		Window:        formatDuration(r.Window),
		Interval:      formatDuration(r.Interval),
		Condition:     r.Condition,
		Threshold:     r.Threshold,
		For:           formatDuration(r.For),
		Cooldown:      formatDuration(r.Cooldown),
		Severity:      r.Severity,
		WebhookURL:    r.WebhookURL,
		WebhookSecret: r.WebhookSecret,
		Labels:        cloneLabels(r.Labels),
		Enabled:       &enabled,
		CreatedAt:     r.CreatedAt,
		UpdatedAt:     r.UpdatedAt,
	}
	return json.Marshal(payload)
}

// UnmarshalJSON decodes a rule, accepting duration strings such as "5m".
func (r *Rule) UnmarshalJSON(data []byte) error {
	var payload ruleJSON
	if err := json.Unmarshal(data, &payload); err != nil {
		return err
	}
	window, err := parseOptionalDuration(payload.Window)
	if err != nil {
		return fmt.Errorf("%w: window: %w", ErrInvalidRule, err)
	}
	interval, err := parseOptionalDuration(payload.Interval)
	if err != nil {
		return fmt.Errorf("%w: interval: %w", ErrInvalidRule, err)
	}
	hold, err := parseOptionalDuration(payload.For)
	if err != nil {
		return fmt.Errorf("%w: for: %w", ErrInvalidRule, err)
	}
	cooldown, err := parseOptionalDuration(payload.Cooldown)
	if err != nil {
		return fmt.Errorf("%w: cooldown: %w", ErrInvalidRule, err)
	}
	enabled := true
	if payload.Enabled != nil {
		enabled = *payload.Enabled
	}
	*r = Rule{
		ID:            payload.ID,
		Name:          payload.Name,
		Description:   payload.Description,
		Query:         payload.Query,
		Target:        payload.Target,
		Window:        window,
		Interval:      interval,
		Condition:     payload.Condition,
		Threshold:     payload.Threshold,
		For:           hold,
		Cooldown:      cooldown,
		Severity:      payload.Severity,
		WebhookURL:    payload.WebhookURL,
		WebhookSecret: payload.WebhookSecret,
		Labels:        cloneLabels(payload.Labels),
		Enabled:       enabled,
		CreatedAt:     payload.CreatedAt,
		UpdatedAt:     payload.UpdatedAt,
	}
	return nil
}

// Normalize fills defaults for omitted rule fields.
func (r *Rule) Normalize() {
	if r == nil {
		return
	}
	r.Name = strings.TrimSpace(r.Name)
	r.Description = strings.TrimSpace(r.Description)
	r.Query = strings.TrimSpace(r.Query)
	r.Target = strings.ToLower(strings.TrimSpace(r.Target))
	r.Condition = strings.TrimSpace(r.Condition)
	r.Severity = strings.ToLower(strings.TrimSpace(r.Severity))
	r.WebhookURL = strings.TrimSpace(r.WebhookURL)
	if r.Target == "" {
		r.Target = TargetLogs
	}
	if r.Window <= 0 {
		r.Window = defaultWindow
	}
	if r.Interval <= 0 {
		r.Interval = defaultInterval
	}
	if r.For < 0 {
		r.For = defaultFor
	}
	if r.Cooldown < 0 {
		r.Cooldown = defaultCooldown
	}
	if r.Severity == "" {
		r.Severity = SeverityWarning
	}
	if r.Labels == nil {
		r.Labels = map[string]string{}
	}
}

// Validate checks that r is complete and that Query parses as CQL.
func (r Rule) Validate() error {
	if strings.TrimSpace(r.Name) == "" {
		return fmt.Errorf("%w: name is required", ErrInvalidRule)
	}
	if strings.TrimSpace(r.Query) == "" {
		return fmt.Errorf("%w: query is required", ErrInvalidRule)
	}
	parsed, err := cql.Parse(r.Query)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidQuery, err)
	}
	switch r.Target {
	case TargetLogs, TargetSpans:
	default:
		return fmt.Errorf("%w: target must be logs or spans", ErrInvalidRule)
	}
	if parsed.Target == cql.TargetLogs && r.Target != TargetLogs {
		return fmt.Errorf("%w: query target logs does not match rule target %s", ErrInvalidRule, r.Target)
	}
	if parsed.Target == cql.TargetSpans && r.Target != TargetSpans {
		return fmt.Errorf("%w: query target spans does not match rule target %s", ErrInvalidRule, r.Target)
	}
	if r.Window <= 0 {
		return fmt.Errorf("%w: window must be positive", ErrInvalidRule)
	}
	if r.Interval <= 0 {
		return fmt.Errorf("%w: interval must be positive", ErrInvalidRule)
	}
	if !validCondition(r.Condition) {
		return fmt.Errorf("%w: condition must be one of >, >=, <, <=, ==, !=", ErrInvalidRule)
	}
	if r.For < 0 {
		return fmt.Errorf("%w: for must be zero or positive", ErrInvalidRule)
	}
	if r.Cooldown < 0 {
		return fmt.Errorf("%w: cooldown must be zero or positive", ErrInvalidRule)
	}
	switch r.Severity {
	case SeverityInfo, SeverityWarning, SeverityCritical:
	default:
		return fmt.Errorf("%w: severity must be info, warning, or critical", ErrInvalidRule)
	}
	if r.WebhookURL != "" {
		if err := validateWebhookURL(r.WebhookURL); err != nil {
			return err
		}
	}
	return nil
}

func validCondition(cond string) bool {
	switch cond {
	case ConditionGT, ConditionGTE, ConditionLT, ConditionLTE, ConditionEQ, ConditionNE:
		return true
	default:
		return false
	}
}

func compare(value float64, cond string, threshold float64) bool {
	switch cond {
	case ConditionGT:
		return value > threshold
	case ConditionGTE:
		return value >= threshold
	case ConditionLT:
		return value < threshold
	case ConditionLTE:
		return value <= threshold
	case ConditionEQ:
		return value == threshold
	case ConditionNE:
		return value != threshold
	default:
		return false
	}
}

func validateWebhookURL(raw string) error {
	parsed, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("%w: webhook_url: %w", ErrInvalidRule, err)
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return fmt.Errorf("%w: webhook_url must be an http or https URL", ErrInvalidRule)
	}
	if parsed.Host == "" {
		return fmt.Errorf("%w: webhook_url must include a host", ErrInvalidRule)
	}
	return nil
}

func parseOptionalDuration(raw string) (time.Duration, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0, nil
	}
	return parseDuration(raw)
}

func parseDuration(raw string) (time.Duration, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0, fmt.Errorf("empty duration")
	}
	if raw == "0" {
		return 0, nil
	}
	if d, err := cql.ParseDuration(raw); err == nil {
		return d, nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil {
		return 0, fmt.Errorf("invalid duration %q", raw)
	}
	if d < 0 {
		return 0, fmt.Errorf("duration must be zero or positive")
	}
	return d, nil
}

func formatDuration(d time.Duration) string {
	if d == 0 {
		return "0s"
	}
	if d < 0 {
		d = -d
	}
	switch {
	case d%time.Hour == 0:
		return fmt.Sprintf("%dh", d/time.Hour)
	case d%time.Minute == 0:
		return fmt.Sprintf("%dm", d/time.Minute)
	case d%time.Second == 0:
		return fmt.Sprintf("%ds", d/time.Second)
	case d%time.Millisecond == 0:
		return fmt.Sprintf("%dms", d/time.Millisecond)
	default:
		return d.String()
	}
}

func cloneLabels(in map[string]string) map[string]string {
	if len(in) == 0 {
		return map[string]string{}
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func mergeLabels(base, extra map[string]string) map[string]string {
	out := cloneLabels(base)
	for k, v := range extra {
		out[k] = v
	}
	return out
}

func queryTarget(target string) cql.Target {
	if target == TargetSpans {
		return cql.TargetSpans
	}
	return cql.TargetLogs
}
