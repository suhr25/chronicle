package compaction

import "sort"

// Plan selects groups of small or time-overlapping blocks to compact.
// Already-optimal blocks are left untouched: a block whose size is at least
// TargetBlockBytes and that does not overlap any other block is skipped.
func Plan(blocks []Info, cfg Config) ([]Group, error) {
	normalized, err := cfg.withDefaults()
	if err != nil {
		return nil, err
	}
	if len(blocks) < normalized.MinBlocks {
		return nil, nil
	}

	ordered := cloneInfos(blocks)
	sort.Slice(ordered, func(i, j int) bool {
		if ordered[i].MinTime != ordered[j].MinTime {
			return ordered[i].MinTime < ordered[j].MinTime
		}
		if ordered[i].MaxTime != ordered[j].MaxTime {
			return ordered[i].MaxTime < ordered[j].MaxTime
		}
		return ordered[i].ID < ordered[j].ID
	})

	overlap := overlappingSet(ordered)
	candidates := make([]Info, 0, len(ordered))
	for _, blk := range ordered {
		if isOptimal(blk, overlap[blk.ID], normalized.TargetBlockBytes) {
			continue
		}
		candidates = append(candidates, blk)
	}
	if len(candidates) < normalized.MinBlocks {
		return nil, nil
	}

	var groups []Group
	i := 0
	for i < len(candidates) {
		group, next := takeGroup(candidates, i, normalized)
		if len(group) >= normalized.MinBlocks {
			groups = append(groups, Group{Blocks: group})
			i = next
			continue
		}
		i++
	}
	return groups, nil
}

func takeGroup(candidates []Info, start int, cfg Config) ([]Info, int) {
	group := []Info{candidates[start]}
	minTime, maxTime := candidates[start].MinTime, candidates[start].MaxTime
	size := candidates[start].Bytes
	j := start + 1
	for j < len(candidates) && len(group) < cfg.MaxBlocks {
		next := candidates[j]
		newMin, newMax := minTime, maxTime
		if next.MinTime < newMin {
			newMin = next.MinTime
		}
		if next.MaxTime > newMax {
			newMax = next.MaxTime
		}
		if cfg.MaxBlockSpan > 0 && newMax-newMin > cfg.MaxBlockSpan.Nanoseconds() {
			break
		}
		group = append(group, next)
		minTime, maxTime = newMin, newMax
		size += next.Bytes
		j++
		if size >= cfg.TargetBlockBytes && len(group) >= cfg.MinBlocks {
			break
		}
	}
	return group, j
}

func isOptimal(blk Info, overlaps bool, target int64) bool {
	if overlaps {
		return false
	}
	return target > 0 && blk.Bytes >= target
}

func overlappingSet(blocks []Info) map[string]bool {
	out := make(map[string]bool, len(blocks))
	for i := 0; i < len(blocks); i++ {
		for j := i + 1; j < len(blocks); j++ {
			if timeOverlaps(blocks[i], blocks[j]) {
				out[blocks[i].ID] = true
				out[blocks[j].ID] = true
			}
		}
	}
	return out
}

func timeOverlaps(a, b Info) bool {
	return a.MinTime <= b.MaxTime && b.MinTime <= a.MaxTime
}

func cloneInfos(in []Info) []Info {
	if len(in) == 0 {
		return nil
	}
	out := make([]Info, len(in))
	copy(out, in)
	return out
}
