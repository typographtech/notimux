package rss

import (
	"os/exec"
	"strings"
	"testing"
)

// TestModularityGate enforces the M7 seam proof (ROADMAP §11): this
// consumer may depend on the spine (internal/core) and itself —
// nothing else in the tree. The gate is mechanical so it cannot rot
// into convention: it lists every dependency of the package (test
// dependencies included) and fails on the first violation.
func TestModularityGate(t *testing.T) {
	out, err := exec.Command("go", "list", "-deps", "-test", ".").Output()
	if err != nil {
		t.Fatalf("go list: %v", err)
	}
	const (
		internalPrefix = "github.com/typograph/notimux/internal/"
		corePrefix     = "github.com/typograph/notimux/internal/core"
		selfPrefix     = "github.com/typograph/notimux/internal/consumers/rss"
	)
	for _, dep := range strings.Fields(string(out)) {
		if !strings.HasPrefix(dep, internalPrefix) {
			continue // stdlib and external deps are out of scope
		}
		if !strings.HasPrefix(dep, corePrefix) && !strings.HasPrefix(dep, selfPrefix) {
			t.Fatalf("modularity gate: internal/consumers/rss depends on %q — imports are limited to internal/core and this package", dep)
		}
	}
}
