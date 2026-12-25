package compaction

import "time"

// PlanExpired returns committed blocks whose MaxTime is older than
// now-RetentionTTL. A non-positive ttl disables expiration.
func PlanExpired(blocks []Info, now time.Time, ttl time.Duration) []Info {
	if ttl <= 0 || len(blocks) == 0 {
		return nil
	}
	cutoff := now.Add(-ttl).UnixNano()
	var expired []Info
	for _, blk := range blocks {
		if blk.MaxTime < cutoff {
			expired = append(expired, blk)
		}
	}
	return expired
}

// MaxLSN returns the highest MaxLSN across blocks. The value is used to keep
// WAL recovery from replaying records that belonged to expired blocks.
func MaxLSN(blocks []Info) uint64 {
	var highest uint64
	for _, blk := range blocks {
		if blk.MaxLSN > highest {
			highest = blk.MaxLSN
		}
	}
	return highest
}
