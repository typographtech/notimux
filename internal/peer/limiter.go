package peer

import (
	"sort"
	"sync"
	"time"

	"golang.org/x/time/rate"
)

// MaxLimiterKeys is the shared cap on distinct limiter keys. Every
// per-key limiter — source IPs, stream IDs, account IDs, destination
// hosts — refuses a new key at this bound rather than track it.
const MaxLimiterKeys = 100_000

// StaleAfter is when an idle limiter entry becomes prunable. A bucket
// forgotten this late has fully refilled while untracked, so an honest
// key returning later is indistinguishable from a fresh one.
const StaleAfter = time.Hour

// Limiter is a bounded map of per-key token buckets (source IPs,
// stream IDs, account IDs). The bound is the defense against key spray:
// a flood of distinct keys cannot grow the map past its cap, and
// entries idle past StaleAfter are forgotten to make room for new ones.
//
// Process-local — every process enforces its own buckets; the
// store-backed limiter lands before multi-replica SaaS (#1).
type Limiter struct {
	mu    sync.Mutex
	m     map[string]*limiterEntry
	rl    rate.Limit
	burst int
	// max, when set, overrides the production key cap. Tests use it.
	max int
}

type limiterEntry struct {
	lim  *rate.Limiter
	last time.Time
}

// NewLimiter builds a per-key token-bucket limiter — rl events per
// second sustained, burst at once — capped at MaxLimiterKeys keys.
func NewLimiter(rl rate.Limit, burst int) *Limiter {
	return &Limiter{m: make(map[string]*limiterEntry), rl: rl, burst: burst}
}

// NewLimiterWithCap is NewLimiter with an explicit key cap. Production
// code takes NewLimiter; tests take small caps so the bound is
// reachable without a hundred-thousand-key spray.
func NewLimiterWithCap(rl rate.Limit, burst, max int) *Limiter {
	l := NewLimiter(rl, burst)
	l.max = max
	return l
}

// Allow consumes one slot for key. A new key arriving at the cap with
// no idle room is refused (false) rather than tracked.
func (l *Limiter) Allow(key string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()

	// Opportunistic sweep past half the cap instead of a wholesale
	// reset: a wholesale reset (the first draft) could be *sprayed* —
	// an attacker sending 100k requests from distinct sources would
	// wipe every honest key's limit in one shot. This sweep only
	// forgets entries idle long enough for their buckets to have fully
	// refilled anyway, and only once the map is halfway full, so a
	// small map never pays for one.
	if len(l.m) >= l.maxKeys()/2 {
		l.pruneIdle()
	}

	e, ok := l.m[key]
	if !ok {
		if len(l.m) >= l.maxKeys() {
			l.pruneIdle()
		}
		if len(l.m) >= l.maxKeys() {
			return false
		}
		e = &limiterEntry{lim: rate.NewLimiter(l.rl, l.burst)}
		l.m[key] = e
	}
	e.last = time.Now()
	return e.lim.Allow()
}

// Len reports how many keys are currently tracked.
func (l *Limiter) Len() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.m)
}

// Has reports whether key is currently tracked.
func (l *Limiter) Has(key string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	_, ok := l.m[key]
	return ok
}

// Keys returns the tracked keys, sorted, for diagnostics.
func (l *Limiter) Keys() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]string, 0, len(l.m))
	for k := range l.m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// AgeKey backdates key's last-use stamp by age, making the entry look
// idle. Tests use it instead of sleeping past StaleAfter.
func (l *Limiter) AgeKey(key string, age time.Duration) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if e, ok := l.m[key]; ok {
		e.last = time.Now().Add(-age)
	}
}

func (l *Limiter) maxKeys() int {
	if l.max > 0 {
		return l.max
	}
	return MaxLimiterKeys
}

func (l *Limiter) pruneIdle() {
	for k, e := range l.m {
		if time.Since(e.last) > StaleAfter {
			delete(l.m, k)
		}
	}
}
