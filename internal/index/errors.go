package index

import "errors"

// Sentinel errors returned by index readers and posting codecs.
var (
	// ErrCorruptIndex is returned when an index file or buffer fails magic,
	// version, structural, or CRC32C checks, including truncation and bit-flips.
	ErrCorruptIndex = errors.New("corrupt index")
	// ErrCorruptPostings is returned when a posting list is truncated or is not
	// a strictly increasing sequence of document IDs.
	ErrCorruptPostings = errors.New("corrupt postings")
)
