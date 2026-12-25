package config

import (
	"fmt"
	"strconv"
	"strings"

	"gopkg.in/yaml.v3"
)

// ByteSize is a byte count that unmarshals from integers or size strings.
type ByteSize int64

const (
	kib = 1024
	mib = 1024 * kib
	gib = 1024 * mib
	kb  = 1000
	mb  = 1000 * kb
	gb  = 1000 * mb
)

// UnmarshalYAML implements yaml.Unmarshaler.
func (b *ByteSize) UnmarshalYAML(value *yaml.Node) error {
	if value == nil {
		return fmt.Errorf("memtable size is empty")
	}

	switch value.Kind {
	case yaml.ScalarNode:
		parsed, err := ParseByteSize(value.Value)
		if err != nil {
			return err
		}
		*b = parsed
		return nil
	default:
		return fmt.Errorf("memtable size must be a string or integer, got YAML kind %d", value.Kind)
	}
}

// MarshalYAML implements yaml.Marshaler.
func (b ByteSize) MarshalYAML() (any, error) {
	return int64(b), nil
}

// ParseByteSize parses a byte size such as "64MiB", "64MB", or "65536".
func ParseByteSize(raw string) (ByteSize, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0, fmt.Errorf("byte size is empty")
	}

	upper := strings.ToUpper(s)
	multiplier := int64(1)
	number := upper

	switch {
	case strings.HasSuffix(upper, "KIB"):
		multiplier = kib
		number = strings.TrimSuffix(upper, "KIB")
	case strings.HasSuffix(upper, "MIB"):
		multiplier = mib
		number = strings.TrimSuffix(upper, "MIB")
	case strings.HasSuffix(upper, "GIB"):
		multiplier = gib
		number = strings.TrimSuffix(upper, "GIB")
	case strings.HasSuffix(upper, "KB"):
		multiplier = kb
		number = strings.TrimSuffix(upper, "KB")
	case strings.HasSuffix(upper, "MB"):
		multiplier = mb
		number = strings.TrimSuffix(upper, "MB")
	case strings.HasSuffix(upper, "GB"):
		multiplier = gb
		number = strings.TrimSuffix(upper, "GB")
	case strings.HasSuffix(upper, "K"):
		multiplier = kib
		number = strings.TrimSuffix(upper, "K")
	case strings.HasSuffix(upper, "M"):
		multiplier = mib
		number = strings.TrimSuffix(upper, "M")
	case strings.HasSuffix(upper, "G"):
		multiplier = gib
		number = strings.TrimSuffix(upper, "G")
	case strings.HasSuffix(upper, "B"):
		number = strings.TrimSuffix(upper, "B")
	}

	number = strings.TrimSpace(number)
	if number == "" {
		return 0, fmt.Errorf("invalid byte size %q", raw)
	}

	if strings.Contains(number, ".") {
		f, err := strconv.ParseFloat(number, 64)
		if err != nil {
			return 0, fmt.Errorf("invalid byte size %q: %w", raw, err)
		}
		if f < 0 {
			return 0, fmt.Errorf("byte size %q must be non-negative", raw)
		}
		return ByteSize(f * float64(multiplier)), nil
	}

	n, err := strconv.ParseInt(number, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid byte size %q: %w", raw, err)
	}
	if n < 0 {
		return 0, fmt.Errorf("byte size %q must be non-negative", raw)
	}
	return ByteSize(n * multiplier), nil
}

func (b ByteSize) String() string {
	return strconv.FormatInt(int64(b), 10)
}
