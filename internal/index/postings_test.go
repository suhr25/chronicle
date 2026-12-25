package index

import (
	"bytes"
	"encoding/binary"
	"errors"
	"reflect"
	"testing"
)

func TestIntersect(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		a, b []uint32
		want []uint32
	}{
		{name: "empty", a: nil, b: []uint32{1}, want: nil},
		{name: "disjoint", a: []uint32{1, 3, 5}, b: []uint32{2, 4, 6}, want: nil},
		{name: "overlap", a: []uint32{1, 2, 3, 8, 9}, b: []uint32{2, 3, 4, 9, 10}, want: []uint32{2, 3, 9}},
		{name: "identical", a: []uint32{4, 5, 6}, b: []uint32{4, 5, 6}, want: []uint32{4, 5, 6}},
		{name: "subset", a: []uint32{1, 2, 3, 4, 5}, b: []uint32{2, 4}, want: []uint32{2, 4}},
		{name: "gallop", a: seq(0, 20, 1), b: []uint32{3, 17, 19, 40}, want: []uint32{3, 17, 19}},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := Intersect(tc.a, tc.b)
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("Intersect = %v, want %v", got, tc.want)
			}
			got = Intersect(tc.b, tc.a)
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("Intersect swapped = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestIntersectAll(t *testing.T) {
	t.Parallel()

	if got := IntersectAll(); got != nil {
		t.Fatalf("empty IntersectAll = %v", got)
	}
	if got := IntersectAll([]uint32{1, 2}, nil); got != nil {
		t.Fatalf("nil list IntersectAll = %v", got)
	}

	got := IntersectAll(
		[]uint32{1, 2, 3, 4, 5, 6},
		[]uint32{2, 4, 6, 8},
		[]uint32{0, 2, 6, 9},
	)
	want := []uint32{2, 6}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("IntersectAll = %v, want %v", got, want)
	}

	single := IntersectAll([]uint32{7, 8})
	if !reflect.DeepEqual(single, []uint32{7, 8}) {
		t.Fatalf("single IntersectAll = %v", single)
	}
}

func TestUnionAndDifference(t *testing.T) {
	t.Parallel()

	a := []uint32{1, 3, 5, 7}
	b := []uint32{3, 4, 5, 8}
	if got, want := Union(a, b), []uint32{1, 3, 4, 5, 7, 8}; !reflect.DeepEqual(got, want) {
		t.Fatalf("Union = %v, want %v", got, want)
	}
	if got := Union(nil, b); !reflect.DeepEqual(got, b) {
		t.Fatalf("Union empty left = %v", got)
	}
	if got := Union(a, nil); !reflect.DeepEqual(got, a) {
		t.Fatalf("Union empty right = %v", got)
	}

	if got, want := Difference(a, b), []uint32{1, 7}; !reflect.DeepEqual(got, want) {
		t.Fatalf("Difference = %v, want %v", got, want)
	}
	if got := Difference(nil, b); got != nil {
		t.Fatalf("Difference empty left = %v", got)
	}
	if got := Difference(a, nil); !reflect.DeepEqual(got, a) {
		t.Fatalf("Difference empty right = %v", got)
	}
	if got := Difference(a, a); got != nil {
		t.Fatalf("Difference equal = %v", got)
	}
}

func TestPostingsRoundTrip(t *testing.T) {
	t.Parallel()

	cases := [][]uint32{
		nil,
		{},
		{0},
		{0, 1, 2, 3},
		{1, 100, 1000, 1 << 20, ^uint32(0)},
		{5, 5, 6, 6, 9},
		{9, 1, 4, 4, 2},
	}
	for _, in := range cases {
		encoded := EncodePostings(nil, in)
		got, err := DecodePostings(encoded)
		if err != nil {
			t.Fatalf("DecodePostings(%v): %v", in, err)
		}
		want := sortUnique(clonePostings(in))
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("round trip %v = %v, want %v", in, got, want)
		}
	}
}

func TestDecodePostingsCorrupt(t *testing.T) {
	t.Parallel()

	if _, err := DecodePostings(nil); !errors.Is(err, ErrCorruptPostings) {
		t.Fatalf("empty decode error = %v", err)
	}
	if _, err := DecodePostings([]byte{0x80}); !errors.Is(err, ErrCorruptPostings) {
		t.Fatalf("truncated varint error = %v", err)
	}

	encoded := EncodePostings(nil, []uint32{1, 2, 3})
	if _, err := DecodePostings(append(encoded, 0x00)); !errors.Is(err, ErrCorruptPostings) {
		t.Fatalf("trailing bytes error = %v", err)
	}

	// count=2, first id=5, delta=0 (duplicate)
	dup := []byte{0x02, 0x05, 0x00}
	if _, err := DecodePostings(dup); !errors.Is(err, ErrCorruptPostings) {
		t.Fatalf("duplicate delta error = %v", err)
	}

	var overflow bytes.Buffer
	overflow.WriteByte(0x02)
	overflow.WriteByte(0x01)
	overflow.Write(binaryUvarint(^uint64(0)))
	if _, err := DecodePostings(overflow.Bytes()); !errors.Is(err, ErrCorruptPostings) {
		t.Fatalf("overflow error = %v", err)
	}
}

func seq(start, n, step uint32) []uint32 {
	out := make([]uint32, n)
	for i := 0; i < int(n); i++ {
		out[i] = start + uint32(i)*step
	}
	return out
}

func binaryUvarint(v uint64) []byte {
	var buf [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(buf[:], v)
	return buf[:n]
}
