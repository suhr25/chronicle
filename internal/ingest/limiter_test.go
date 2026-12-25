package ingest

import (
	"testing"
	"time"
)

func TestTokenBucketBurstAndRefill(t *testing.T) {
	t.Parallel()

	b := newTokenBucket(1, 1)
	now := time.Unix(100, 0)
	b.now = func() time.Time { return now }
	b.last = now
	b.tokens = 1

	ok, _ := b.Allow(1)
	if !ok {
		t.Fatal("first token should be allowed")
	}
	ok, wait := b.Allow(1)
	if ok {
		t.Fatal("second token should be denied")
	}
	if wait < time.Second {
		t.Fatalf("retry wait = %s, want >= 1s", wait)
	}

	now = now.Add(time.Second)
	ok, _ = b.Allow(1)
	if !ok {
		t.Fatal("token should refill after one second")
	}
}

func TestDisabledLimiterAllowsAll(t *testing.T) {
	t.Parallel()

	if b := newTokenBucket(0, 0); b != nil {
		t.Fatal("zero rate should disable the limiter")
	}
	var b *tokenBucket
	ok, wait := b.Allow(100)
	if !ok || wait != 0 {
		t.Fatalf("disabled limiter Allow = %v %s", ok, wait)
	}
}
