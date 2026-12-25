package codec

import "errors"

// Sentinel errors returned by frame and record codecs.
var (
	// ErrCorruptFrame is returned when a frame or record is structurally invalid.
	ErrCorruptFrame = errors.New("corrupt frame")
	// ErrChecksumMismatch is returned when a frame CRC32C checksum does not match.
	ErrChecksumMismatch = errors.New("checksum mismatch")
	// ErrUnsupportedVersion is returned when a frame or record version is unknown.
	ErrUnsupportedVersion = errors.New("unsupported version")
	// ErrTruncated is returned when input ends before a complete value is available.
	ErrTruncated = errors.New("truncated input")
)
