package ratelimit

import (
	"sync"
	"time"
)

// keyed is a set of token buckets, one per key, in bounded memory.
//
// It is its own token bucket rather than a map of x/time/rate limiters because
// the failed-authentication limit has to give a token back: a request takes
// one before its credential is checked, and returns it when the credential
// turns out good. rate.Reservation.Cancel restores nothing once the time the
// reservation was for has passed, which is always the case after a check.
type keyed struct {
	rate  float64 // tokens per second
	burst float64
	max   int // most keys held before new ones share the overflow bucket

	mu        sync.Mutex
	buckets   map[string]*bucket
	overflow  bucket
	lastSweep time.Time
}

type bucket struct {
	tokens float64
	last   time.Time
}

// newKeyed returns nil when rps <= 0: that limit is off.
func newKeyed(rps float64, burst, maxKeys int) *keyed {
	if rps <= 0 {
		return nil
	}
	if burst <= 0 {
		burst = max(1, int(rps))
	}
	return &keyed{
		rate:     rps,
		burst:    float64(burst),
		max:      maxKeys,
		buckets:  make(map[string]*bucket),
		overflow: bucket{tokens: float64(burst)},
	}
}

// refill brings b up to now. A bucket seen for the first time is full.
func (k *keyed) refill(b *bucket, now time.Time) {
	if !b.last.IsZero() {
		if dt := now.Sub(b.last).Seconds(); dt > 0 {
			b.tokens = min(k.burst, b.tokens+dt*k.rate)
		}
	}
	b.last = now
}

// get returns key's bucket, creating a full one. Callers hold k.mu.
//
// Past k.max keys it first drops every full bucket — one that has been idle
// long enough to refill is indistinguishable from a new one, so forgetting it
// changes nothing — at most once a second. If that does not make room, the
// new key shares the overflow bucket: memory stays bounded however many
// principals appear, at the price of one shared budget for the keys that did
// not fit.
func (k *keyed) get(key string, now time.Time) *bucket {
	if b, ok := k.buckets[key]; ok {
		return b
	}
	if len(k.buckets) >= k.max && now.Sub(k.lastSweep) >= time.Second {
		k.lastSweep = now
		for key, b := range k.buckets {
			k.refill(b, now)
			if b.tokens >= k.burst {
				delete(k.buckets, key)
			}
		}
	}
	if len(k.buckets) >= k.max {
		return &k.overflow
	}
	b := &bucket{tokens: k.burst, last: now}
	k.buckets[key] = b
	return b
}

// take removes one token from key's bucket and reports whether there was one.
func (k *keyed) take(key string, now time.Time) bool {
	k.mu.Lock()
	defer k.mu.Unlock()
	b := k.get(key, now)
	k.refill(b, now)
	if b.tokens < 1 {
		return false
	}
	b.tokens--
	return true
}

// refund gives back a token taken from key's bucket.
func (k *keyed) refund(key string, now time.Time) {
	k.mu.Lock()
	defer k.mu.Unlock()
	b := k.get(key, now)
	k.refill(b, now)
	b.tokens = min(k.burst, b.tokens+1)
}

// size is the number of keys held, for tests.
func (k *keyed) size() int {
	k.mu.Lock()
	defer k.mu.Unlock()
	return len(k.buckets)
}
