package store

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// openEncrypted opens a store with the given key, migrating (sealing) any
// existing rows.
func openEncrypted(t *testing.T, path, keyPath string, key []byte) *Store {
	t.Helper()
	ctx := context.Background()
	var opts []Option
	if key != nil {
		opts = append(opts, WithSecretKey(key))
	} else {
		opts = append(opts, WithSecretKeyFile(keyPath))
	}
	st, err := OpenSQLite(ctx, path, opts...)
	if err != nil {
		t.Fatalf("open encrypted store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	if err := st.Migrate(ctx); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	return st
}

func TestIngestConfigEncryptionRoundtrip(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	st := openEncrypted(t, dir+"/n.db", dir+"/n.db.key", nil)

	acct, _ := st.CreateAccount(ctx, "enc")
	strm, _ := st.CreateStream(ctx, acct.ID, "hooks", "github")

	secret := `{"secret":"s3cr3t-hmac-key-material"}`
	if err := st.SetIngestConfig(ctx, strm.ID, json.RawMessage(secret)); err != nil {
		t.Fatalf("set: %v", err)
	}

	// The stored row is ciphertext: no plaintext secret on disk.
	var stored string
	if err := st.db.QueryRow(
		`SELECT data FROM ingest_configs WHERE stream_id = ?`, strm.ID,
	).Scan(&stored); err != nil {
		t.Fatalf("raw read: %v", err)
	}
	if !strings.HasPrefix(stored, "enc1:") {
		t.Fatalf("stored config not sealed: %q", stored)
	}
	if strings.Contains(stored, "s3cr3t") {
		t.Fatal("plaintext secret leaked into storage")
	}

	// Decryption is transparent to callers.
	got, err := st.GetIngestConfig(ctx, strm.ID)
	if err != nil || string(got) != secret {
		t.Fatalf("roundtrip: %q, %v", got, err)
	}
}

func TestIngestConfigLegacyPlaintextTolerated(t *testing.T) {
	// Rows written before encryption was enabled must keep working.
	ctx := context.Background()
	dir := t.TempDir()

	st, err := OpenSQLite(ctx, dir+"/n.db")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if err := st.Migrate(ctx); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	acct, _ := st.CreateAccount(ctx, "legacy")
	strm, _ := st.CreateStream(ctx, acct.ID, "hooks", "github")
	legacy := `{"secret":"plaintext-old"}`
	if err := st.SetIngestConfig(ctx, strm.ID, json.RawMessage(legacy)); err != nil {
		t.Fatalf("set plaintext: %v", err)
	}
	_ = st.Close()

	// Reopen WITH encryption: the legacy row reads through unchanged, and
	// new writes seal.
	key := make([]byte, 32)
	st = openEncrypted(t, dir+"/n.db", "", key)
	got, err := st.GetIngestConfig(ctx, strm.ID)
	if err != nil || string(got) != legacy {
		t.Fatalf("legacy row should read through: %q, %v", got, err)
	}
	if err := st.SetIngestConfig(ctx, strm.ID, json.RawMessage(`{"secret":"new"}`)); err != nil {
		t.Fatalf("re-seal: %v", err)
	}
	got, err = st.GetIngestConfig(ctx, strm.ID)
	if err != nil || string(got) != `{"secret":"new"}` {
		t.Fatalf("sealed roundtrip: %q, %v", got, err)
	}
}

func TestWrongKeyRefusesToDecrypt(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	good := make([]byte, 32)
	st := openEncrypted(t, dir+"/n.db", "", good)
	acct, _ := st.CreateAccount(ctx, "a")
	strm, _ := st.CreateStream(ctx, acct.ID, "hooks", "github")
	_ = st.SetIngestConfig(ctx, strm.ID, json.RawMessage(`{"secret":"x"}`))
	_ = st.Close()

	bad := make([]byte, 32)
	bad[0] ^= 0xff
	st = openEncrypted(t, dir+"/n.db", "", bad)
	if _, err := st.GetIngestConfig(ctx, strm.ID); err == nil {
		t.Fatal("wrong key should refuse to decrypt")
	}
}

func TestKeyFileLifecycle(t *testing.T) {
	dir := t.TempDir()
	keyPath := filepath.Join(dir, "n.key")

	// First use creates the file.
	loadOrCreateKey(keyPath)
	info, err := os.Stat(keyPath)
	if err != nil {
		t.Fatalf("key file: %v", err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("key file perms = %v, want 0600", info.Mode().Perm())
	}

	// Reload returns the same key.
	k1, err := loadOrCreateKey(keyPath)
	if err != nil {
		t.Fatalf("reload: %v", err)
	}
	k2, err := loadOrCreateKey(keyPath)
	if err != nil || string(k1) != string(k2) {
		t.Fatalf("reload mismatch: %v", err)
	}

	// A garbage key file errors instead of silently replacing secrets.
	if err := os.WriteFile(keyPath, []byte("garbage"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := loadOrCreateKey(keyPath); err == nil {
		t.Fatal("garbage key file should error")
	}
}

func TestWithSecretKeyValidation(t *testing.T) {
	if _, err := OpenSQLite(context.Background(), t.TempDir()+"/n.db", WithSecretKey([]byte("short"))); err == nil {
		t.Fatal("short key should be rejected")
	}
}
