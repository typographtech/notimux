package core

import (
	"encoding/json"
	"testing"
	"time"
)

func TestEnvelopeJSONRoundtrip(t *testing.T) {
	env := Envelope{
		StreamID:   "strm_test",
		Seq:        7,
		EventID:    "d1234567-89ab-cdef-0123-456789abcdef",
		ReceivedAt: time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC),
		Blob:       []byte{0xde, 0xad, 0xbe, 0xef},
		Meta:       map[string]string{"x-github-event": "push"},
	}

	data, err := json.Marshal(env)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	var got Envelope
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if got.StreamID != env.StreamID || got.Seq != env.Seq || got.EventID != env.EventID {
		t.Fatalf("routing fields did not roundtrip: %+v", got)
	}
	if !got.ReceivedAt.Equal(env.ReceivedAt) {
		t.Fatalf("ReceivedAt did not roundtrip: %v != %v", got.ReceivedAt, env.ReceivedAt)
	}
	if len(got.Blob) != len(env.Blob) {
		t.Fatalf("Blob did not roundtrip: %v", got.Blob)
	}
	for i := range env.Blob {
		if got.Blob[i] != env.Blob[i] {
			t.Fatalf("Blob bytes differ at %d", i)
		}
	}
	if got.Meta["x-github-event"] != "push" {
		t.Fatalf("Meta did not roundtrip: %v", got.Meta)
	}
}

func TestEnvelopeNilMetaOmitted(t *testing.T) {
	data, err := json.Marshal(Envelope{StreamID: "strm_x", Blob: []byte{1}})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if string(data) == "" {
		t.Fatal("empty marshal")
	}
	var env Envelope
	if err := json.Unmarshal(data, &env); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if env.Meta != nil {
		t.Fatalf("nil Meta should stay nil, got %v", env.Meta)
	}
}

func TestEnvelopeNilBlobRoundtrips(t *testing.T) {
	// An encrypted-forwarder adapter may someday store ciphertext; a
	// zero-value Blob must survive the codec either way.
	data, err := json.Marshal(Envelope{StreamID: "strm_x"})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var env Envelope
	if err := json.Unmarshal(data, &env); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if env.Blob != nil {
		t.Fatalf("nil Blob should stay nil, got %v", env.Blob)
	}
}
