package lifecycle

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/typograph/notimux/internal/core"
	"github.com/typograph/notimux/internal/core/logtest"
	"github.com/typograph/notimux/internal/store"
)

func appendEnv(t *testing.T, log *logtest.Mem, streamID string) {
	t.Helper()
	env := &core.Envelope{StreamID: streamID, EventID: "evt_sweep", Blob: []byte("x")}
	if err := log.Append(context.Background(), env); err != nil {
		t.Fatalf("append: %v", err)
	}
}

func TestSweepOnce(t *testing.T) {
	ctx := context.Background()
	st, err := store.OpenSQLite(ctx, t.TempDir()+"/test.db")
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	if err := st.Migrate(ctx); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	acct, err := st.CreateAccount(ctx, "sweeper")
	if err != nil {
		t.Fatalf("account: %v", err)
	}
	live, err := st.CreateStream(ctx, acct.ID, "live", "generic")
	if err != nil {
		t.Fatalf("stream: %v", err)
	}

	log := logtest.NewMem()
	// Simulate crash windows: one stream provisioned with no SQL row at
	// all, and one whose SQL row was deleted but whose log delete never
	// ran (ROADMAP.md §4).
	appendEnv(t, log, "strm_orphan")
	appendEnv(t, log, live.ID)
	if err := st.DeleteStream(ctx, acct.ID, live.ID); err != nil {
		t.Fatalf("delete SQL row: %v", err)
	}

	removed, err := SweepOnce(ctx, st, log)
	if err != nil {
		t.Fatalf("sweep: %v", err)
	}
	if removed != 2 {
		t.Fatalf("removed %d orphans, want 2", removed)
	}

	ids, err := log.Streams(ctx)
	if err != nil || len(ids) != 0 {
		t.Fatalf("orphan storage survived: %v, %v", ids, err)
	}

	// A second sweep is a no-op.
	if removed, err := SweepOnce(ctx, st, log); err != nil || removed != 0 {
		t.Fatalf("second sweep: %d, %v", removed, err)
	}
}

func TestRunExitsWithCtx(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	st, err := store.OpenSQLite(ctx, t.TempDir()+"/test.db")
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	if err := st.Migrate(ctx); err != nil {
		t.Fatalf("migrate: %v", err)
	}

	done := make(chan struct{})
	go func() {
		Run(ctx, st, logtest.NewMem(), slog.New(slog.DiscardHandler), time.Hour)
		close(done)
	}()
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not exit after ctx cancellation")
	}
}
