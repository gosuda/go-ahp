package host

import (
	"crypto/sha256"
	"time"

	"github.com/gosuda/go-ahp/internal/reducer"
	"github.com/microsoft/agent-host-protocol/clients/go/ahptypes"
)

// clientRecord is what the host remembers about a clientId across
// connections: its subscriptions for replay, recent accepted clientSeq values
// for deduplication, and pending activeClients removals.
type clientRecord struct {
	id      string
	conn    *conn
	subs    map[string]subInfo
	dedupe  dedupeWindow
	grace   map[string]*time.Timer // session URI to removal timer
	lastUse uint64
}

// subInfo is the client's view of one subscribed channel.
type subInfo struct {
	// inc is the channel incarnation the client subscribed to. Replay is
	// only valid for the same incarnation.
	inc uint64
	// floor is the fromSeq of the last snapshot the client received for the
	// channel. Replay sends only actions after it.
	floor int64
	// window is the id of the oldest turn the client holds for a chat that
	// it subscribed to with view.turns, or "" when it holds every turn.
	window string
}

type dedupeWindow struct {
	limit   int
	order   []int64
	entries map[int64]dedupeEntry
}

type dedupeEntry struct {
	hash [32]byte
	seq  int64
}

func actionHash(channel string, canon []byte) [32]byte {
	h := sha256.New()
	h.Write([]byte(channel))
	h.Write([]byte{0})
	h.Write(canon)
	var out [32]byte
	h.Sum(out[:0])
	return out
}

// lookup returns the serverSeq of an accepted action with the same clientSeq
// and the same content.
func (d *dedupeWindow) lookup(clientSeq int64, hash [32]byte) (int64, bool) {
	e, ok := d.entries[clientSeq]
	if !ok || e.hash != hash {
		return 0, false
	}
	return e.seq, true
}

func (d *dedupeWindow) add(clientSeq int64, hash [32]byte, seq int64) {
	if d.entries == nil {
		d.entries = map[int64]dedupeEntry{}
	}
	if _, ok := d.entries[clientSeq]; !ok {
		d.order = append(d.order, clientSeq)
	}
	d.entries[clientSeq] = dedupeEntry{hash: hash, seq: seq}
	for len(d.order) > d.limit {
		delete(d.entries, d.order[0])
		d.order = d.order[1:]
	}
}

// clientRecord returns the record for id, creating it and evicting the least
// recently used disconnected record when the table is full.
func (h *Host) clientRecord(id string) *clientRecord {
	h.touch++
	if rec, ok := h.clients[id]; ok {
		rec.lastUse = h.touch
		return rec
	}
	if len(h.clients) >= h.cfg.ClientRecordLimit {
		var victim *clientRecord
		for _, r := range h.clients {
			if r.conn == nil && len(r.grace) == 0 && (victim == nil || r.lastUse < victim.lastUse) {
				victim = r
			}
		}
		if victim != nil {
			delete(h.clients, victim.id)
		}
	}
	rec := &clientRecord{
		id:      id,
		subs:    map[string]subInfo{},
		dedupe:  dedupeWindow{limit: h.cfg.DedupeWindow},
		grace:   map[string]*time.Timer{},
		lastUse: h.touch,
	}
	h.clients[id] = rec
	return rec
}

func (rec *clientRecord) stopGrace() {
	for uri, t := range rec.grace {
		t.Stop()
		delete(rec.grace, uri)
	}
}

func (rec *clientRecord) cancelGrace(session string) {
	if t, ok := rec.grace[session]; ok {
		t.Stop()
		delete(rec.grace, session)
	}
}

func isActiveClient(s *ahptypes.SessionState, clientID string) bool {
	for _, ac := range s.ActiveClients {
		if ac.ClientId == clientID {
			return true
		}
	}
	return false
}

// startGrace schedules removal of a disconnected client from every session
// where it is an active client. The caller holds h.mu.
func (h *Host) startGrace(rec *clientRecord) {
	for uri, se := range h.sessions {
		if !isActiveClient(se.state, rec.id) {
			continue
		}
		if h.cfg.ActiveClientGrace < 0 {
			h.removeActiveClient(se, rec.id)
			continue
		}
		rec.cancelGrace(uri)
		var timer *time.Timer
		timer = time.AfterFunc(h.cfg.ActiveClientGrace, func() {
			h.mu.Lock()
			defer h.mu.Unlock()
			if rec.grace[uri] != timer || h.closed {
				return
			}
			delete(rec.grace, uri)
			if se, ok := h.sessions[uri]; ok && rec.conn == nil {
				h.removeActiveClient(se, rec.id)
			}
		})
		rec.grace[uri] = timer
	}
}

// removeActiveClient removes a client from a session's activeClients. Tool
// calls that the client was executing fail first, because nobody is left to
// complete them. The caller holds h.mu.
func (h *Host) removeActiveClient(se *sessionEntry, clientID string) {
	if !isActiveClient(se.state, clientID) {
		return
	}
	for _, chatURI := range sessionChats(se) {
		ce, ok := h.chats[chatURI]
		if !ok || ce.state.ActiveTurn == nil {
			continue
		}
		turnID := ce.state.ActiveTurn.Id
		for _, id := range clientToolCalls(ce.state, clientID) {
			msg := "The client that provided this tool disconnected."
			h.commitInternal(chatURI, ahptypes.StateAction{Value: &ahptypes.ChatToolCallCompleteAction{
				TurnId:     turnID,
				ToolCallId: id,
				Result: ahptypes.ToolCallResult{
					Success:          false,
					PastTenseMessage: ahptypes.StringOrMarkdown{Plain: &msg},
				},
			}})
		}
	}
	h.commitInternal(se.uri, ahptypes.StateAction{Value: &ahptypes.SessionActiveClientRemovedAction{ClientId: clientID}})
}

// clientToolCalls lists running tool calls in the active turn that the
// client provides.
func clientToolCalls(c *ahptypes.ChatState, clientID string) []string {
	var ids []string
	for _, p := range c.ActiveTurn.ResponseParts {
		tc, ok := p.Value.(*ahptypes.ToolCallResponsePart)
		if !ok {
			continue
		}
		running, ok := tc.ToolCall.Value.(*ahptypes.ToolCallRunningState)
		if !ok {
			continue
		}
		if owner, ok := reducer.ClientOwner(running.Contributor); ok && owner == clientID {
			ids = append(ids, running.ToolCallId)
		}
	}
	return ids
}

func sessionChats(se *sessionEntry) []string {
	out := make([]string, 0, len(se.state.Chats))
	for _, c := range se.state.Chats {
		out = append(out, c.Resource)
	}
	return out
}
