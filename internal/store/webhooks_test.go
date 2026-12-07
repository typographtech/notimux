package store

import (
	"context"
	"testing"
	"time"
)

// The M6 review batch regression tests for the webhook registry. The
// sweep race was the production defect: a live re-subscribe of an old
// grant reads as a crashed handshake if the sweep filters on created_at
// (the upsert keeps it) — it must filter on updated_at (the upsert
// refreshes it).

func newWebhookRow(owner, id string, status string, created, updated time.Time) WebhookSubscription {
	return WebhookSubscription{
		ID:           id,
		OwnerAccount: owner,
		StreamID:     "strm_ws_" + id,
		URL:          "https://cb.example.com/" + id,
		EventName:    "github.webhook",
		Arguments:    `{"stream":"strm_ws_` + id + `"}`,
		Secret:       "whsec_registrytest",
		Status:       status,
		ExpiresAt:    updated.Add(24 * time.Hour),
		CreatedAt:    created,
		UpdatedAt:    updated,
	}
}

func TestStalePendingSweepUsesUpdatedNotCreated(t *testing.T) {
	ctx := context.Background()
	st := testStore(t)
	acct, err := st.CreateAccount(ctx, "sweep-probe")
	if err != nil {
		t.Fatalf("account: %v", err)
	}

	old := time.Now().Add(-48 * time.Hour)
	fresh := time.Now()

	// The original subscribe, two days ago (pending — its handshake
	// crashed then, or it is simply the row a renewal will land on).
	original := newWebhookRow(acct.ID, "sub_orig", WebhookSubPending, old, old)
	if err := st.UpsertWebhookSubscription(ctx, &original, time.Hour); err != nil {
		t.Fatalf("upsert original: %v", err)
	}

	// The renewal, now: same identity key, fresh secret/TTL, pending
	// while its handshake runs. The upsert keeps the row's original
	// created_at and refreshes updated_at — exactly the shape a
	// created_at filter would wrongly sweep mid-handshake.
	renewal := original
	renewal.ID = "sub_renew" // discarded: the conflict keeps the row's id
	renewal.Secret = "whsec_renewed"
	renewal.Status = WebhookSubPending
	renewal.UpdatedAt = fresh
	if err := st.UpsertWebhookSubscription(ctx, &renewal, time.Hour); err != nil {
		t.Fatalf("upsert renewal: %v", err)
	}
	if renewal.ID != original.ID {
		t.Fatalf("renewal minted a new id: %q vs %q", renewal.ID, original.ID)
	}

	// A genuinely crashed handshake on another key: stale everywhere.
	crashed := newWebhookRow(acct.ID, "sub_dead", WebhookSubPending, old, old)
	if err := st.UpsertWebhookSubscription(ctx, &crashed, time.Hour); err != nil {
		t.Fatalf("upsert crashed: %v", err)
	}

	swept, err := st.ListStalePendingWebhookSubscriptions(ctx, fresh.Add(-15*time.Minute))
	if err != nil {
		t.Fatalf("list stale: %v", err)
	}
	for _, sub := range swept {
		if sub.ID == original.ID {
			t.Fatalf("live renewal (stale created_at, fresh updated_at) was swept: %+v", sub)
		}
	}
	foundDead := false
	for _, sub := range swept {
		if sub.ID == crashed.ID {
			foundDead = true
		}
	}
	if !foundDead {
		t.Fatalf("crashed handshake (stale updated_at) was not swept: %+v", swept)
	}
}
