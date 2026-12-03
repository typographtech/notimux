// Package logtest provides an in-memory core.Log for tests.
package logtest

import (
	"context"
	"sync"

	"github.com/typograph/notimux/internal/core"
)

// Mem is a minimal in-memory core.Log. Append does not dedup (tests
// wanting dedup semantics use the real bus); positions are per stream.
type Mem struct {
	mu      sync.Mutex
	streams map[string][]core.Envelope
}

// NewMem returns an empty in-memory log.
func NewMem() *Mem {
	return &Mem{streams: make(map[string][]core.Envelope)}
}

func (m *Mem) EnsureStream(_ context.Context, streamID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.streams[streamID]; !ok {
		m.streams[streamID] = nil
	}
	return nil
}

func (m *Mem) Append(_ context.Context, env *core.Envelope) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	env.Seq = int64(len(m.streams[env.StreamID]) + 1)
	envs := make([]core.Envelope, len(m.streams[env.StreamID])+1)
	copy(envs, m.streams[env.StreamID])
	envs[len(envs)-1] = *env
	m.streams[env.StreamID] = envs
	return nil
}

func (m *Mem) Read(_ context.Context, streamID string, afterSeq int64, limit int) ([]core.Envelope, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	envs := m.streams[streamID]
	out := []core.Envelope{}
	for _, env := range envs {
		if env.Seq > afterSeq && len(out) < limit {
			out = append(out, env)
		}
	}
	return out, nil
}

func (m *Mem) OldestSeq(_ context.Context, streamID string) (int64, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	envs := m.streams[streamID]
	if len(envs) == 0 {
		return 0, false, nil
	}
	return envs[0].Seq, true, nil
}

func (m *Mem) Tail(_ context.Context, streamID string) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	envs := m.streams[streamID]
	if len(envs) == 0 {
		return 0, nil
	}
	return envs[len(envs)-1].Seq, nil
}

func (m *Mem) DeleteStream(_ context.Context, streamID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.streams, streamID)
	return nil
}

func (m *Mem) Streams(context.Context) ([]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	ids := make([]string, 0, len(m.streams))
	for id := range m.streams {
		ids = append(ids, id)
	}
	return ids, nil
}
