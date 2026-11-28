package host

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestFileEpochStore(t *testing.T) {
	path := filepath.Join(t.TempDir(), "epoch")
	store := &FileEpochStore{Path: path}

	first := newTestHost(t, &fakeBackend{}, func(c *Config) { c.EpochStore = store })
	a := dial(t, first, "a")
	a.initialize(RootURI)
	createSession(t, first, a, "s", nil)
	before := first.ServerSeq()
	last := a.lastSeen
	first.Close()

	// A restarted host continues above every serverSeq of the last run.
	second := newTestHost(t, &fakeBackend{}, func(c *Config) { c.EpochStore = store })
	if got := second.ServerSeq(); got <= before {
		t.Fatalf("serverSeq after restart %d, before %d", got, before)
	}
	if got := second.ServerSeq() >> 32; got != 2 {
		t.Fatalf("epoch %d, want 2", got)
	}
	// The new process does not know the client, so it gets snapshots.
	b := dial(t, second, "a")
	if kind := b.reconnect(last, []string{RootURI}); kind != "snapshot" {
		t.Fatalf("reconnect after restart: %s", kind)
	}

	if err := os.WriteFile(path, []byte("2097151\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := store.NextEpoch(); !errors.Is(err, ErrEpochExhausted) {
		t.Fatalf("exhausted store: %v", err)
	}
	if err := os.WriteFile(path, []byte("garbage"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := store.NextEpoch(); err == nil {
		t.Fatal("corrupt epoch file was accepted")
	}
}

func TestMemoryEpochStore(t *testing.T) {
	s := &MemoryEpochStore{}
	for want := uint32(1); want <= 3; want++ {
		if got, err := s.NextEpoch(); err != nil || got != want {
			t.Fatalf("epoch %d, %v; want %d", got, err, want)
		}
	}
	s.last = MaxEpoch
	if _, err := s.NextEpoch(); !errors.Is(err, ErrEpochExhausted) {
		t.Fatalf("exhausted store: %v", err)
	}
}
