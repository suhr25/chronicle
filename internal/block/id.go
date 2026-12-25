package block

import (
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"strings"
)

func generateBlockID(minTime int64) (string, error) {
	var rnd [8]byte
	if _, err := rand.Read(rnd[:]); err != nil {
		return "", fmt.Errorf("block: generate id: %w", err)
	}
	return formatBlockID(minTime, binary.BigEndian.Uint64(rnd[:])), nil
}

func formatBlockID(minTime int64, suffix uint64) string {
	return fmt.Sprintf("%016x-%016x", uint64(minTime), suffix)
}

func validateBlockID(id string) error {
	if id == "" {
		return fmt.Errorf("%w: empty id", ErrInvalidBlock)
	}
	if strings.Contains(id, "/") || strings.Contains(id, "\\") || strings.Contains(id, "..") {
		return fmt.Errorf("%w: illegal id %q", ErrInvalidBlock, id)
	}
	if strings.HasSuffix(id, tmpSuffix) {
		return fmt.Errorf("%w: temporary id %q", ErrInvalidBlock, id)
	}
	return nil
}
