// Package lifecycle reconciles the two stores after crash windows
// (ROADMAP.md §4). DeleteStream removes the SQL row first, then the
// log storage; a crash in between leaves an orphan JetStream stream.
// The sweeper deletes log storage that has no SQL row.
package lifecycle

import (
	"context"
	"log/slog"
	"time"

	"github.com/typograph/notimux/internal/core"
	"github.com/typograph/notimux/internal/store"
)

// SweepOnce removes orphaned log storage: streams present in the log but
// absent from SQL. It returns the number of orphans removed.
func SweepOnce(ctx context.Context, st *store.Store, log core.Log) (int, error) {
	known := make(map[string]bool)
	ids, err := st.ListStreamIDs(ctx)
	if err != nil {
		return 0, err
	}
	for _, id := range ids {
		known[id] = true
	}

	provisioned, err := log.Streams(ctx)
	if err != nil {
		return 0, err
	}

	removed := 0
	for _, id := range provisioned {
		if known[id] {
			continue
		}
		if err := log.DeleteStream(ctx, id); err != nil {
			return removed, err
		}
		removed++
	}
	return removed, nil
}

// Run sweeps once at startup and then on every tick until ctx is done.
func Run(ctx context.Context, st *store.Store, log core.Log, logger *slog.Logger, every time.Duration) {
	sweep := func() {
		ctx, cancel := context.WithTimeout(ctx, time.Minute)
		defer cancel()
		removed, err := SweepOnce(ctx, st, log)
		if err != nil {
			logger.Warn("orphan sweep failed", "err", err)
		} else if removed > 0 {
			logger.Info("orphan streams removed", "count", removed)
		}
	}
	sweep()
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-t.C:
			sweep()
		case <-ctx.Done():
			return
		}
	}
}
