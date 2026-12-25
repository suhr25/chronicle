package ingest

import (
	"sync"
	"time"
)

// tokenBucket is a concurrent token bucket used for record-rate admission.
type tokenBucket struct {
	mu     sync.Mutex
	rate   float64
	burst  float64
	tokens float64
	last   time.Time
	now    func() time.Time
}

func newTokenBucket(ratePerSec, burst int) *tokenBucket {
	if ratePerSec <= 0 {
		return nil
	}
	if burst <= 0 {
		burst = ratePerSec
	}
	now := time.Now
	return &tokenBucket{
		rate:   float64(ratePerSec),
		burst:  float64(burst),
		tokens: float64(burst),
		last:   now(),
		now:    now,
	}
}

// Allow reports whether n tokens can be consumed immediately. When denied it
// also returns how long the caller should wait before retrying.
func (b *tokenBucket) Allow(n int) (bool, time.Duration) {
	if b == nil || n <= 0 {
		return true, 0
	}
	need := float64(n)

	b.mu.Lock()
	defer b.mu.Unlock()

	now := b.now()
	elapsed := now.Sub(b.last).Seconds()
	if elapsed > 0 {
		b.tokens += elapsed * b.rate
		if b.tokens > b.burst {
			b.tokens = b.burst
		}
		b.last = now
	}
	if b.tokens >= need {
		b.tokens -= need
		return true, 0
	}

	missing := need - b.tokens
	wait := time.Duration(missing / b.rate * float64(time.Second))
	if wait < time.Second {
		wait = time.Second
	}
	return false, wait
}
