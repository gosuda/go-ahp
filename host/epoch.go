package host

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
)

// MaxEpoch is the largest epoch a host accepts. serverSeq is
// epoch<<32 + n, so this bound keeps every serverSeq at or below 2^53-1,
// the largest integer that JavaScript clients represent exactly.
const MaxEpoch = 1<<21 - 1

// ErrEpochExhausted is returned when an [EpochStore] has no epochs left.
var ErrEpochExhausted = errors.New("host: epoch space exhausted")

// EpochStore hands out host epochs. The host takes one epoch when it starts
// and another one in the rare case that 2^32 actions exhaust the current
// epoch. Every serverSeq that a host sends has the form epoch<<32 + n, so a
// store that never returns the same epoch twice makes serverSeq strictly
// increasing across restarts.
type EpochStore interface {
	// NextEpoch returns an epoch in [1, MaxEpoch] that is greater than every
	// epoch it returned before.
	NextEpoch() (uint32, error)
}

// MemoryEpochStore is an [EpochStore] that lives only in memory. A new store
// starts again at epoch 1, so serverSeq values repeat after a restart. The
// host stays correct because it never replays to a client that it does not
// know from the current process, but clients that compare serverSeq across
// restarts see the counter go back. Use [FileEpochStore] to avoid that.
type MemoryEpochStore struct {
	mu   sync.Mutex
	last uint32
}

// NextEpoch implements [EpochStore].
func (s *MemoryEpochStore) NextEpoch() (uint32, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.last >= MaxEpoch {
		return 0, ErrEpochExhausted
	}
	s.last++
	return s.last, nil
}

// FileEpochStore keeps the last epoch in a small text file. Each call to
// NextEpoch reads the file, increments the value, and replaces the file
// atomically before it returns the new epoch.
type FileEpochStore struct {
	// Path is the file that holds the last epoch. Its directory must exist.
	Path string

	mu sync.Mutex
}

// NextEpoch implements [EpochStore].
func (s *FileEpochStore) NextEpoch() (uint32, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var last uint64
	data, err := os.ReadFile(s.Path)
	switch {
	case err == nil:
		last, err = strconv.ParseUint(strings.TrimSpace(string(data)), 10, 32)
		if err != nil {
			return 0, fmt.Errorf("host: read epoch file %s: %w", s.Path, err)
		}
	case errors.Is(err, os.ErrNotExist):
	default:
		return 0, fmt.Errorf("host: read epoch file: %w", err)
	}
	if last >= MaxEpoch {
		return 0, ErrEpochExhausted
	}
	next := uint32(last + 1)
	if err := writeFileAtomic(s.Path, []byte(strconv.FormatUint(uint64(next), 10)+"\n")); err != nil {
		return 0, fmt.Errorf("host: write epoch file: %w", err)
	}
	return next, nil
}

func writeFileAtomic(path string, data []byte) error {
	dir := filepath.Dir(path)
	f, err := os.CreateTemp(dir, "."+filepath.Base(path)+".tmp*")
	if err != nil {
		return err
	}
	tmp := f.Name()
	defer os.Remove(tmp)
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	if d, err := os.Open(dir); err == nil {
		_ = d.Sync()
		d.Close()
	}
	return nil
}
