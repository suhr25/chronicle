package api

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/suhr25/chronicle/internal/cql"
)

func resolveWindow(startRaw, endRaw string, now time.Time) (time.Time, time.Time, error) {
	return resolveWindowValues(rawString(startRaw), rawString(endRaw), now)
}

func resolveWindowJSON(startRaw, endRaw json.RawMessage, now time.Time) (time.Time, time.Time, error) {
	return resolveWindowValues(startRaw, endRaw, now)
}

func resolveWindowValues(startRaw, endRaw json.RawMessage, now time.Time) (time.Time, time.Time, error) {
	if now.IsZero() {
		now = time.Now()
	}
	start, startSet, err := parseBound(startRaw, now)
	if err != nil {
		return time.Time{}, time.Time{}, fmt.Errorf("invalid start: %w", err)
	}
	end, endSet, err := parseBound(endRaw, now)
	if err != nil {
		return time.Time{}, time.Time{}, fmt.Errorf("invalid end: %w", err)
	}

	switch {
	case !startSet && !endSet:
		end = now
		start = now.Add(-defaultLookback)
	case startSet && !endSet:
		end = now
	case !startSet && endSet:
		start = end.Add(-defaultLookback)
	}
	if end.Before(start) {
		return time.Time{}, time.Time{}, fmt.Errorf("invalid time range: end is before start")
	}
	return start, end, nil
}

func parseBound(raw json.RawMessage, now time.Time) (time.Time, bool, error) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return time.Time{}, false, nil
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal([]byte(trimmed), &s); err != nil {
			return time.Time{}, false, fmt.Errorf("invalid timestamp")
		}
		ts, err := parseTimeString(s, now)
		return ts, true, err
	}
	if trimmed[0] == '{' || trimmed[0] == '[' {
		return time.Time{}, false, fmt.Errorf("invalid timestamp")
	}
	if n, err := strconv.ParseInt(trimmed, 10, 64); err == nil {
		ts, convErr := unixNumberToTime(n)
		return ts, true, convErr
	}
	if f, err := strconv.ParseFloat(trimmed, 64); err == nil {
		ts, convErr := unixNumberToTime(int64(f))
		return ts, true, convErr
	}
	ts, err := parseTimeString(trimmed, now)
	return ts, true, err
}

func parseTimeString(value string, now time.Time) (time.Time, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return time.Time{}, fmt.Errorf("empty timestamp")
	}
	if ts, err := time.Parse(time.RFC3339Nano, value); err == nil {
		return ts, nil
	}
	if ts, err := time.Parse(time.RFC3339, value); err == nil {
		return ts, nil
	}
	if n, err := strconv.ParseInt(value, 10, 64); err == nil {
		return unixNumberToTime(n)
	}
	if lookback, err := parseLookback(value); err == nil {
		if now.IsZero() {
			now = time.Now()
		}
		return now.Add(-lookback), nil
	}
	return time.Time{}, fmt.Errorf("invalid timestamp %q", value)
}

func parseLookback(value string) (time.Duration, error) {
	if d, err := cql.ParseDuration(value); err == nil && d > 0 {
		return d, nil
	}
	d, err := time.ParseDuration(value)
	if err != nil {
		return 0, err
	}
	if d <= 0 {
		return 0, fmt.Errorf("lookback must be positive")
	}
	return d, nil
}

func unixNumberToTime(n int64) (time.Time, error) {
	if n <= 0 {
		return time.Time{}, fmt.Errorf("timestamp must be positive")
	}
	switch {
	case n < 1e11:
		return time.Unix(n, 0).UTC(), nil
	case n < 1e14:
		return time.UnixMilli(n).UTC(), nil
	case n < 1e17:
		return time.UnixMicro(n).UTC(), nil
	default:
		return time.Unix(0, n).UTC(), nil
	}
}

func rawString(value string) json.RawMessage {
	value = strings.TrimSpace(value)
	if value == "" {
		return nil
	}
	return json.RawMessage(strconv.Quote(value))
}

func formatTime(nanos int64) string {
	if nanos <= 0 {
		return ""
	}
	return time.Unix(0, nanos).UTC().Format(time.RFC3339Nano)
}

func nanosToMillis(nanos int64) float64 {
	return float64(nanos) / float64(time.Millisecond)
}

func durationToMillis(d time.Duration) float64 {
	return float64(d) / float64(time.Millisecond)
}
