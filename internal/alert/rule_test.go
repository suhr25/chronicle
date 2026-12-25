package alert

import (
	"encoding/json"
	"testing"
	"time"
)

func TestRuleNormalizeValidateAndRedact(t *testing.T) {
	t.Parallel()

	rule := Rule{
		Name:          "errors",
		Query:         `logs severity>=error | count`,
		Condition:     ConditionGT,
		Threshold:     5,
		WebhookSecret: "hidden",
	}
	rule.Normalize()
	if err := rule.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	if rule.Target != TargetLogs || rule.Window != 5*time.Minute || rule.Interval != 30*time.Second {
		t.Fatalf("defaults = %+v", rule)
	}
	if rule.Severity != SeverityWarning {
		t.Fatalf("severity = %s", rule.Severity)
	}
	redacted := rule.Redacted()
	if redacted.WebhookSecret != "" {
		t.Fatal("Redacted kept the secret")
	}

	data, err := json.Marshal(rule)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var decoded Rule
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if decoded.Window != 5*time.Minute || decoded.Query != rule.Query {
		t.Fatalf("decoded = %+v", decoded)
	}
}

func TestRuleRejectsInvalidFields(t *testing.T) {
	t.Parallel()

	rule := Rule{Name: "x", Query: "logs", Condition: "~~", Threshold: 1, Target: TargetLogs, Window: time.Minute, Interval: time.Second, Severity: SeverityInfo}
	if err := rule.Validate(); err == nil {
		t.Fatal("expected invalid condition")
	}
	rule.Condition = ConditionGT
	rule.WebhookURL = "not-a-url"
	if err := rule.Validate(); err == nil {
		t.Fatal("expected invalid url")
	}
}
