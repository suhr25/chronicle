// Package alert evaluates CQL-backed alerting rules and delivers webhook
// notifications when those rules change state.
//
// A Rule names a CQL query, a lookback window, a comparison against a
// threshold, and optional pending, cooldown, and webhook settings. Store
// keeps rules in memory and, when a data directory is configured, persists
// them atomically to rules.json. Engine runs a background scheduler with an
// injectable clock, evaluates each enabled rule against the query engine,
// and tracks a per-(rule, group) state machine: ok, pending, firing, and
// resolved. Grouped aggregations produce one series per group key; plain
// filter queries use the matched-row count.
//
// Dispatcher POSTs structured JSON payloads and, when a secret is set, signs
// the body with HMAC-SHA256 in the X-Chronicle-Signature header. Delivery
// retries 5xx and network failures with exponential backoff and stops on
// 4xx responses or context cancellation. Handler mounts CRUD, on-demand
// evaluation, active-alert, and history routes under /v1/alerts. JSON API
// responses omit webhook secrets.
package alert
