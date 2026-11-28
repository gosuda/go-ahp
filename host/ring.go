package host

// replayRing keeps the most recent accepted action envelopes, encoded, for
// reconnect replay. It is bounded both by entry count and by total encoded
// bytes. It records floor, the serverSeq at or below which it no longer holds
// every accepted action, so a reconnect can tell whether replay is complete.
type replayRing struct {
	maxCount int
	maxBytes int

	entries []ringEntry
	head    int // index of the oldest live entry
	bytes   int
	floor   int64
}

type ringEntry struct {
	seq     int64
	channel string
	data    []byte // encoded ActionEnvelope
}

func newReplayRing(maxCount, maxBytes int, floor int64) *replayRing {
	return &replayRing{maxCount: maxCount, maxBytes: maxBytes, floor: floor}
}

func (r *replayRing) len() int { return len(r.entries) - r.head }

func (r *replayRing) push(e ringEntry) {
	r.entries = append(r.entries, e)
	r.bytes += len(e.data)
	for r.len() > 0 && (r.len() > r.maxCount || r.bytes > r.maxBytes) {
		old := r.entries[r.head]
		r.entries[r.head] = ringEntry{}
		r.head++
		r.bytes -= len(old.data)
		r.floor = old.seq
	}
	if r.head > 64 && r.head*2 >= len(r.entries) {
		n := copy(r.entries, r.entries[r.head:])
		clear(r.entries[n:])
		r.entries = r.entries[:n]
		r.head = 0
	}
}

// covers reports whether the ring holds every accepted action with a
// serverSeq greater than seq.
func (r *replayRing) covers(seq int64) bool { return seq >= r.floor }

// since returns, in order, the encoded envelopes for the channels in floors
// whose serverSeq is greater than that channel's floor.
func (r *replayRing) since(floors map[string]int64) [][]byte {
	out := [][]byte{}
	for _, e := range r.entries[r.head:] {
		if f, ok := floors[e.channel]; ok && e.seq > f {
			out = append(out, e.data)
		}
	}
	return out
}
