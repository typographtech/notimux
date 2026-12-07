-- Webhook-out rotation grace (M7 conformance alignment, 2026-12-08):
-- SEP-3415 says a refresh's new delivery.secret keeps the previous one
-- valid for a short window so in-flight deliveries verify under either.
-- prev_secret holds the replaced secret (sealed like secret); rows written
-- before this migration have NULL — no grace, which is the old behavior.
ALTER TABLE webhook_subscriptions ADD COLUMN prev_secret TEXT;
ALTER TABLE webhook_subscriptions ADD COLUMN prev_secret_expires TEXT;
