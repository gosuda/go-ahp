package host

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"slices"
	"strings"
	"time"

	"github.com/gosuda/go-ahp/internal/reducer"
	"github.com/microsoft/agent-host-protocol/clients/go/ahptypes"
)

// enqueue schedules a backend call. The caller holds h.mu.
func (h *Host) enqueue(q *serialQueue, f func()) {
	if h.closed {
		return
	}
	q.push(f)
}

// afterCommit runs the host's reactions to an accepted action: backend
// calls, queue consumption, and the session and root projections that the
// specification asks the host to keep in sync. The caller holds h.mu.
func (h *Host) afterCommit(channel string, kind reducer.Kind, a ahptypes.StateAction, seq int64, o commitOpts) {
	switch kind {
	case reducer.KindRoot:
		h.observe(h.rootQ, h.ctx, channel, seq, o)
	case reducer.KindSession:
		se := h.sessions[channel]
		h.observe(se.queue, se.ctx, channel, seq, o)
		if _, ok := a.Value.(*ahptypes.SessionReadyAction); ok {
			for _, uri := range sessionChats(se) {
				if ce, ok := h.chats[uri]; ok {
					h.consumeQueued(ce)
				}
			}
		}
		h.publishSummary(se)
	case reducer.KindChat:
		ce := h.chats[channel]
		h.chatEffects(ce, a, o)
		h.observe(ce.session.queue, ce.session.ctx, channel, seq, o)
		h.syncChat(ce)
	}
}

func (h *Host) observe(q *serialQueue, ctx context.Context, channel string, seq int64, o commitOpts) {
	obs, ok := h.backend.(ActionObserver)
	if !ok || o.src != srcClient {
		return
	}
	ev := ActionEvent{Channel: channel, ServerSeq: seq, Origin: *o.origin, Action: o.clientAction}
	h.enqueue(q, func() { obs.ObserveAction(ctx, ev) })
}

func (h *Host) chatEffects(ce *chatEntry, a ahptypes.StateAction, o commitOpts) {
	se := ce.session
	ended := h.trackTurn(ce, o.src)
	h.pruneDelivered(ce)
	if o.src == srcClient {
		switch v := o.clientAction.Value.(type) {
		case *ahptypes.ChatTurnCancelledAction, *ahptypes.ChatTruncatedAction:
			if ended != nil {
				t := ended
				h.enqueue(se.queue, func() { h.backend.CancelTurn(se.ctx, t) })
			}
		case *ahptypes.ChatToolCallConfirmedAction:
			if t := ce.turn; t != nil {
				h.enqueue(se.queue, func() { h.backend.ConfirmToolCall(se.ctx, t, v) })
			}
		case *ahptypes.ChatInputCompletedAction:
			if t := ce.turn; t != nil {
				h.enqueue(se.queue, func() { h.backend.AnswerInput(se.ctx, t, v) })
			}
		case *ahptypes.ChatPendingMessageSetAction:
			if v.Kind == ahptypes.PendingMessageKindSteering {
				h.deliverSteering(ce)
			} else {
				h.consumeQueued(ce)
			}
		}
	}
	if _, ok := a.Value.(*ahptypes.ChatTurnCompleteAction); ok {
		h.consumeQueued(ce)
	}
}

// trackTurn keeps ce.turn in step with the chat's active turn and returns
// the turn that just ended, if any.
func (h *Host) trackTurn(ce *chatEntry, src source) *Turn {
	active := ce.state.ActiveTurn
	var ended *Turn
	if ce.turn != nil && (active == nil || active.Id != ce.turn.ID) {
		ended = ce.turn
		ce.turnCancel()
		ce.turn, ce.turnCancel = nil, nil
	}
	if active != nil && ce.turn == nil {
		h.beginTurn(ce, src)
	}
	return ended
}

func (h *Host) beginTurn(ce *chatEntry, src source) {
	at := ce.state.ActiveTurn
	startedAt, _ := time.Parse(time.RFC3339Nano, at.StartedAt)
	msg, _ := copyJSON(at.Message)
	t := &Turn{Session: ce.session.uri, Chat: ce.uri, ID: at.Id, StartedAt: startedAt, Message: msg, h: h}
	ctx, cancel := context.WithCancel(ce.session.ctx)
	ce.turn, ce.turnCancel = t, cancel
	if src == srcBackend {
		// The backend started this turn itself.
		return
	}
	h.enqueue(ce.session.queue, func() {
		if err := h.backend.StartTurn(ctx, t); err != nil {
			h.failTurn(ce, t, err)
		}
	})
	h.deliverSteering(ce)
}

func (h *Host) failTurn(ce *chatEntry, t *Turn, err error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed || ce.turn != t || h.chats[ce.uri] != ce {
		return
	}
	h.log.Warn("backend failed to start turn", "chat", ce.uri, "turn", t.ID, "err", err)
	h.commitInternal(ce.uri, ahptypes.StateAction{Value: &ahptypes.ChatErrorAction{
		TurnId:   t.ID,
		Duration: t.elapsed(),
		Part: ahptypes.ErrorResponsePart{
			Kind:  ahptypes.ResponsePartKindError,
			Error: ahptypes.ErrorInfo{ErrorType: "backendError", Message: err.Error()},
		},
	}})
}

// deliverSteering hands pending steering messages to the backend once each,
// while a turn is active.
func (h *Host) deliverSteering(ce *chatEntry) {
	t := ce.turn
	if t == nil {
		return
	}
	for _, m := range ce.state.QueuedMessages {
		if reducer.EffectiveKind(m) != ahptypes.PendingMessageKindSteering {
			continue
		}
		if _, sent := ce.delivered[m.Id]; sent {
			continue
		}
		encoded, _ := json.Marshal(m.Message)
		ce.delivered[m.Id] = encoded
		msg, _ := copyJSON(m)
		se := ce.session
		h.enqueue(se.queue, func() { h.backend.Steer(se.ctx, t, msg) })
	}
}

// pruneDelivered forgets handed-off steering messages that left the queue.
func (h *Host) pruneDelivered(ce *chatEntry) {
	for id := range ce.delivered {
		if !slices.ContainsFunc(ce.state.QueuedMessages, func(m ahptypes.PendingMessage) bool { return m.Id == id }) {
			delete(ce.delivered, id)
		}
	}
}

// consumeQueued starts a turn for the first queued message when the chat is
// idle, as the chat specification describes for turn completion and for
// messages queued while idle.
func (h *Host) consumeQueued(ce *chatEntry) {
	if ce.state.ActiveTurn != nil || ce.session.state.Lifecycle != ahptypes.SessionLifecycleReady {
		return
	}
	i := slices.IndexFunc(ce.state.QueuedMessages, func(m ahptypes.PendingMessage) bool {
		return reducer.EffectiveKind(m) == ahptypes.PendingMessageKindQueued
	})
	if i < 0 {
		return
	}
	m, err := copyJSON(ce.state.QueuedMessages[i])
	if err != nil {
		return
	}
	h.commitInternal(ce.uri, ahptypes.StateAction{Value: &ahptypes.ChatPendingMessageRemovedAction{
		Kind: ahptypes.PendingMessageKindQueued,
		Id:   m.Id,
	}})
	if h.chats[ce.uri] != ce || ce.state.ActiveTurn != nil {
		return
	}
	id := m.Id
	h.commitInternal(ce.uri, ahptypes.StateAction{Value: &ahptypes.ChatTurnStartedAction{
		TurnId:          h.cfg.NewID(),
		StartedAt:       timestamp(h.now()),
		Message:         m.Message,
		QueuedMessageId: &id,
	}})
}

const turnCursorPrefix = "before:"

func encodeTurnCursor(turnID string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(turnCursorPrefix + turnID))
}

func decodeTurnCursor(cursor string) (string, bool) {
	b, err := base64.RawURLEncoding.DecodeString(cursor)
	if err != nil {
		return "", false
	}
	id, ok := strings.CutPrefix(string(b), turnCursorPrefix)
	return id, ok && id != ""
}

func turnIndex(c *ahptypes.ChatState, id string) int {
	return slices.IndexFunc(c.Turns, func(t ahptypes.Turn) bool { return t.Id == id })
}

// sendTurnsLoaded sends chat/turnsLoaded to one connection. Turn windows
// are per connection: the host keeps every turn, and the action only
// changes how much of that history the connection holds, so it is neither
// applied to host state nor stored for replay.
func (h *Host) sendTurnsLoaded(c *conn, ce *chatEntry, start, end int) {
	page, _ := copyJSON(ce.state.Turns[start:end])
	act := &ahptypes.ChatTurnsLoadedAction{Type: ahptypes.ActionTypeChatTurnsLoaded, Turns: page}
	if start > 0 {
		cur := encodeTurnCursor(ce.state.Turns[start].Id)
		act.TurnsNextCursor = &cur
	}
	a := ahptypes.StateAction{Value: act}
	reducer.NormalizeAction(a)
	canon, err := json.Marshal(a)
	if err != nil {
		return
	}
	c.send(actionNotification(encodeEnvelope(ce.uri, canon, h.nextSeq(), nil, nil)))
	info := c.rec.subs[ce.uri]
	info.window = ""
	if start > 0 {
		info.window = ce.state.Turns[start].Id
	}
	c.rec.subs[ce.uri] = info
}

// loadTurnsBefore makes sure every subscriber of ce holds turnID before a
// truncation at that turn is applied, as the chat specification requires.
// Disconnected clients whose window misses the turn lose their replay
// eligibility for the chat and get a snapshot when they reconnect.
func (h *Host) loadTurnsBefore(ce *chatEntry, turnID string) {
	target := turnIndex(ce.state, turnID)
	if target < 0 {
		return
	}
	for _, rec := range h.clients {
		info, ok := rec.subs[ce.uri]
		if !ok || info.window == "" {
			continue
		}
		w := turnIndex(ce.state, info.window)
		if w >= 0 && w <= target {
			continue
		}
		c := rec.conn
		if c == nil || w < 0 {
			info.inc = 0
			rec.subs[ce.uri] = info
			continue
		}
		if _, subscribed := ce.subs[c]; !subscribed {
			info.inc = 0
			rec.subs[ce.uri] = info
			continue
		}
		h.sendTurnsLoaded(c, ce, target, w)
	}
}
