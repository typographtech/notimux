package peer

import (
	"testing"
	"time"
)

// A zero rate with burst 1 makes debt observable: once the burst is
// spent, the key is refused forever, so a sweep that wrongly dropped or
// reset the entry cannot hide behind a refill. This is the property the
// pre-merge tests pinned with a *rate.Limiter pointer comparison.
func TestLimiterSweepKeepsRecentDebt(t *testing.T) {
	l := NewLimiterWithCap(0, 1, 2)
	if !l.Allow("recent") {
		t.Fatal("seed the drained key")
	}
	if l.Allow("recent") {
		t.Fatal("the burst is spent; the key should be drained")
	}
	if !l.Allow("idle") {
		t.Fatal("seed the idle key")
	}
	l.m["idle"].last = time.Now().Add(-2 * StaleAfter)

	// The idle key is forgotten to make room; the recent drained key
	// survives the sweep with its debt — neither dropped nor reset.
	if !l.Allow("fresh") {
		t.Fatal("idle entry should be forgotten to make room")
	}
	if l.Has("idle") {
		t.Fatal("idle entry was not forgotten")
	}
	if l.Allow("recent") {
		t.Fatal("the sweep reset or dropped the recent drained key")
	}
	if !l.Has("recent") {
		t.Fatal("the sweep dropped the recent key entirely")
	}
}

// The sweep is thresholded: below half the cap no scan runs, so an
// entry past the idle age survives until the map crosses the
// threshold.
func TestLimiterSweepThreshold(t *testing.T) {
	l := NewLimiterWithCap(0, 1, 4)
	if !l.Allow("idle") {
		t.Fatal("seed the idle key")
	}
	l.m["idle"].last = time.Now().Add(-2 * StaleAfter)
	if !l.Allow("other") {
		t.Fatal("seed a second key below the threshold")
	}
	if !l.Has("idle") {
		t.Fatal("idle entry swept below the threshold")
	}
}
