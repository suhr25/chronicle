package index

import "sort"

const gallopMinSkip = 8

// Intersect returns the sorted intersection of two posting lists.
// Both inputs must be sorted and de-duplicated. The result is a newly
// allocated slice and does not alias a or b.
func Intersect(a, b []uint32) []uint32 {
	if len(a) == 0 || len(b) == 0 {
		return nil
	}
	if len(a) > len(b) {
		a, b = b, a
	}

	out := make([]uint32, 0, len(a))
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		av, bv := a[i], b[j]
		switch {
		case av == bv:
			out = append(out, av)
			i++
			j++
		case av < bv:
			i = advance(a, i, bv)
		default:
			j = advance(b, j, av)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// IntersectAll returns the sorted intersection of every posting list.
// Lists are intersected smallest-first so the working set shrinks quickly.
// A nil or empty input, or any empty list, yields a nil result.
func IntersectAll(lists ...[]uint32) []uint32 {
	if len(lists) == 0 {
		return nil
	}
	ordered := make([][]uint32, 0, len(lists))
	for _, list := range lists {
		if len(list) == 0 {
			return nil
		}
		ordered = append(ordered, list)
	}
	sort.Slice(ordered, func(i, j int) bool {
		return len(ordered[i]) < len(ordered[j])
	})

	acc := clonePostings(ordered[0])
	for _, list := range ordered[1:] {
		acc = Intersect(acc, list)
		if len(acc) == 0 {
			return nil
		}
	}
	return acc
}

// Union returns the sorted union of two posting lists.
// Both inputs must be sorted and de-duplicated.
func Union(a, b []uint32) []uint32 {
	if len(a) == 0 {
		return clonePostings(b)
	}
	if len(b) == 0 {
		return clonePostings(a)
	}

	out := make([]uint32, 0, len(a)+len(b))
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		switch {
		case a[i] == b[j]:
			out = append(out, a[i])
			i++
			j++
		case a[i] < b[j]:
			out = append(out, a[i])
			i++
		default:
			out = append(out, b[j])
			j++
		}
	}
	out = append(out, a[i:]...)
	out = append(out, b[j:]...)
	return out
}

// Difference returns the sorted set of document IDs that appear in a but not in b.
// Both inputs must be sorted and de-duplicated.
func Difference(a, b []uint32) []uint32 {
	if len(a) == 0 {
		return nil
	}
	if len(b) == 0 {
		return clonePostings(a)
	}

	out := make([]uint32, 0, len(a))
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		switch {
		case a[i] == b[j]:
			i++
			j++
		case a[i] < b[j]:
			out = append(out, a[i])
			i++
		default:
			j++
		}
	}
	out = append(out, a[i:]...)
	if len(out) == 0 {
		return nil
	}
	return out
}

func advance(list []uint32, i int, target uint32) int {
	if i >= len(list) {
		return i
	}
	if list[i] >= target {
		return i
	}
	remain := len(list) - i
	if remain < gallopMinSkip {
		for i < len(list) && list[i] < target {
			i++
		}
		return i
	}
	return gallop(list, i, target)
}

// gallop finds the first index in list[start:] whose value is >= target.
func gallop(list []uint32, start int, target uint32) int {
	if start >= len(list) || list[start] >= target {
		return start
	}
	step := 1
	prev := start
	next := start + step
	for next < len(list) && list[next] < target {
		prev = next
		step *= 2
		next = start + step
	}
	if next > len(list) {
		next = len(list)
	}
	// Binary search in (prev, next].
	lo, hi := prev+1, next
	for lo < hi {
		mid := lo + (hi-lo)/2
		if list[mid] < target {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

func clonePostings(src []uint32) []uint32 {
	if len(src) == 0 {
		return nil
	}
	out := make([]uint32, len(src))
	copy(out, src)
	return out
}

func sortUnique(ids []uint32) []uint32 {
	if len(ids) == 0 {
		return nil
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	w := 0
	for r := 1; r < len(ids); r++ {
		if ids[r] == ids[w] {
			continue
		}
		w++
		ids[w] = ids[r]
	}
	return ids[:w+1]
}

func appendDocID(ids []uint32, id uint32) []uint32 {
	n := len(ids)
	if n == 0 {
		return append(ids, id)
	}
	last := ids[n-1]
	if id == last {
		return ids
	}
	if id > last {
		return append(ids, id)
	}
	ids = append(ids, id)
	return sortUnique(ids)
}
