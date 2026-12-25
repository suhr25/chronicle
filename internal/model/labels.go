package model

import (
	"fmt"
	"sort"
	"strings"
)

const (
	fnvOffset64 = 14695981039346656037
	fnvPrime64  = 1099511628211
)

// Label is a single key/value pair used for indexing and routing.
type Label struct {
	Key   string
	Value string
}

// Labels is a slice of labels. Canonical form is sorted by key then value
// with at most one entry per key.
type Labels []Label

// NewLabels builds a canonical label set from alternating key/value arguments.
// It panics if the argument count is odd.
func NewLabels(kv ...string) Labels {
	if len(kv)%2 != 0 {
		panic("model: NewLabels requires an even number of arguments")
	}
	labels := make(Labels, 0, len(kv)/2)
	for i := 0; i < len(kv); i += 2 {
		labels = append(labels, Label{Key: kv[i], Value: kv[i+1]})
	}
	return labels.Canonical()
}

// Sort orders labels by key, then by value.
func (ls Labels) Sort() {
	sort.Slice(ls, func(i, j int) bool {
		if ls[i].Key == ls[j].Key {
			return ls[i].Value < ls[j].Value
		}
		return ls[i].Key < ls[j].Key
	})
}

// Dedup collapses consecutive labels that share a key, keeping the last value.
// Callers should Sort first so that Dedup produces a canonical set.
func (ls *Labels) Dedup() {
	s := *ls
	if len(s) == 0 {
		return
	}
	w := 0
	for r := 1; r < len(s); r++ {
		if s[r].Key == s[w].Key {
			s[w] = s[r]
			continue
		}
		w++
		s[w] = s[r]
	}
	*ls = s[:w+1]
}

// Canonical returns a sorted, de-duplicated copy of ls.
// When a key appears more than once, the last occurrence is kept.
func (ls Labels) Canonical() Labels {
	if len(ls) == 0 {
		if ls == nil {
			return nil
		}
		return Labels{}
	}
	index := make(map[string]int, len(ls))
	out := make(Labels, 0, len(ls))
	for _, lab := range ls {
		if i, ok := index[lab.Key]; ok {
			out[i] = lab
			continue
		}
		index[lab.Key] = len(out)
		out = append(out, lab)
	}
	out.Sort()
	return out
}

// Fingerprint returns a deterministic FNV-1a 64-bit hash of the canonical
// label set. The hash is computed over sorted "key\x00value\x00" pairs.
func (ls Labels) Fingerprint() uint64 {
	canonical := ls.Canonical()
	h := uint64(fnvOffset64)
	for _, lab := range canonical {
		h = fnvWriteString(h, lab.Key)
		h = fnvWriteByte(h, 0)
		h = fnvWriteString(h, lab.Value)
		h = fnvWriteByte(h, 0)
	}
	return h
}

// Get returns the value for key and whether it was present.
func (ls Labels) Get(key string) (string, bool) {
	for _, lab := range ls {
		if lab.Key == key {
			return lab.Value, true
		}
	}
	return "", false
}

// Has reports whether key is present.
func (ls Labels) Has(key string) bool {
	_, ok := ls.Get(key)
	return ok
}

// Clone returns a shallow copy of ls.
func (ls Labels) Clone() Labels {
	if ls == nil {
		return nil
	}
	out := make(Labels, len(ls))
	copy(out, ls)
	return out
}

// Equal reports whether ls and other contain the same canonical labels.
func (ls Labels) Equal(other Labels) bool {
	a := ls.Canonical()
	b := other.Canonical()
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// String returns a deterministic "{k=v,...}" rendering of the canonical set.
func (ls Labels) String() string {
	canonical := ls.Canonical()
	if len(canonical) == 0 {
		return "{}"
	}
	var b strings.Builder
	b.WriteByte('{')
	for i, lab := range canonical {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(lab.Key)
		b.WriteByte('=')
		b.WriteString(lab.Value)
	}
	b.WriteByte('}')
	return b.String()
}

// Validate reports whether every label has a non-empty key.
func (ls Labels) Validate() error {
	for _, lab := range ls {
		if lab.Key == "" {
			return fmt.Errorf("%w: empty key", ErrInvalidLabel)
		}
	}
	return nil
}

func fnvWriteByte(h uint64, b byte) uint64 {
	h ^= uint64(b)
	h *= fnvPrime64
	return h
}

func fnvWriteString(h uint64, s string) uint64 {
	for i := 0; i < len(s); i++ {
		h = fnvWriteByte(h, s[i])
	}
	return h
}

func fnvWriteUint64(h, v uint64) uint64 {
	for i := 0; i < 8; i++ {
		h = fnvWriteByte(h, byte(v>>(8*i)))
	}
	return h
}

func fnvWriteBytes(h uint64, b []byte) uint64 {
	for i := 0; i < len(b); i++ {
		h = fnvWriteByte(h, b[i])
	}
	return h
}

func sortedMapKeys(m map[string]string) []string {
	if len(m) == 0 {
		return nil
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func cloneStringMap(m map[string]string) map[string]string {
	if m == nil {
		return nil
	}
	out := make(map[string]string, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}
