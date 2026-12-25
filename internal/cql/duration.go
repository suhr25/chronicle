package cql

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

const day = 24 * time.Hour

// ParseDuration parses a CQL duration literal such as "200ms", "5s", or "7d".
func ParseDuration(s string) (time.Duration, error) {
	d, _, err := splitDuration(s)
	return d, err
}

func splitDuration(s string) (time.Duration, string, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, "", fmt.Errorf("empty duration")
	}

	i := 0
	if s[0] == '+' {
		i++
	}
	start := i
	seenDot := false
	seenDigit := false
	for i < len(s) {
		c := s[i]
		if c >= '0' && c <= '9' {
			seenDigit = true
			i++
			continue
		}
		if c == '.' && !seenDot {
			seenDot = true
			i++
			continue
		}
		break
	}
	if !seenDigit || i == start {
		return 0, "", fmt.Errorf("invalid duration %q", s)
	}
	num := s[start:i]
	unit := asciiLower(s[i:])
	if unit == "" {
		return 0, "", fmt.Errorf("invalid duration %q", s)
	}

	mult, ok := durationUnit(unit)
	if !ok {
		return 0, "", fmt.Errorf("invalid duration unit %q", unit)
	}

	if seenDot {
		f, err := strconv.ParseFloat(num, 64)
		if err != nil {
			return 0, "", fmt.Errorf("invalid duration %q", s)
		}
		if f < 0 {
			return 0, "", fmt.Errorf("invalid duration %q", s)
		}
		return time.Duration(f * float64(mult)), unit, nil
	}

	n, err := strconv.ParseInt(num, 10, 64)
	if err != nil {
		return 0, "", fmt.Errorf("invalid duration %q", s)
	}
	if n < 0 {
		return 0, "", fmt.Errorf("invalid duration %q", s)
	}
	return time.Duration(n) * mult, unit, nil
}

func durationUnit(unit string) (time.Duration, bool) {
	switch unit {
	case "ns":
		return time.Nanosecond, true
	case "us":
		return time.Microsecond, true
	case "ms":
		return time.Millisecond, true
	case "s":
		return time.Second, true
	case "m":
		return time.Minute, true
	case "h":
		return time.Hour, true
	case "d":
		return day, true
	default:
		return 0, false
	}
}

func isDurationUnit(unit string) bool {
	_, ok := durationUnit(asciiLower(unit))
	return ok
}

func formatDuration(d time.Duration) string {
	if d == 0 {
		return "0s"
	}
	sign := ""
	if d < 0 {
		sign = "-"
		d = -d
	}
	switch {
	case d%day == 0:
		return fmt.Sprintf("%s%dd", sign, d/day)
	case d%time.Hour == 0:
		return fmt.Sprintf("%s%dh", sign, d/time.Hour)
	case d%time.Minute == 0:
		return fmt.Sprintf("%s%dm", sign, d/time.Minute)
	case d%time.Second == 0:
		return fmt.Sprintf("%s%ds", sign, d/time.Second)
	case d%time.Millisecond == 0:
		return fmt.Sprintf("%s%dms", sign, d/time.Millisecond)
	case d%time.Microsecond == 0:
		return fmt.Sprintf("%s%dus", sign, d/time.Microsecond)
	default:
		return fmt.Sprintf("%s%dns", sign, d/time.Nanosecond)
	}
}
