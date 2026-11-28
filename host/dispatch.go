package host

import (
	"encoding/json"
	"errors"
	"fmt"

	"github.com/gosuda/go-ahp/internal/reducer"
	"github.com/gosuda/go-ahp/jsonrpc"
	"github.com/microsoft/agent-host-protocol/clients/go/ahptypes"
)

// source says who produced an action.
type source int

const (
	srcClient  source = iota // dispatchAction from a client
	srcHost                  // the host itself, for example queue consumption
	srcBackend               // the backend, through Host.Dispatch
)

type commitOpts struct {
	src    source
	origin *ahptypes.ActionOrigin
	// from is the dispatching connection. It receives the echo even when it
	// is not subscribed to the channel.
	from *conn
	// clientAction is the client's action decoded separately from the copy
	// applied to state, so backend calls can read it without the host lock.
	clientAction ahptypes.StateAction
}

var errUnknownChannel = errors.New("host: unknown channel")

// wireEnvelope is ahptypes.ActionEnvelope with the action kept encoded.
type wireEnvelope struct {
	Channel         string                 `json:"channel"`
	Action          json.RawMessage        `json:"action"`
	ServerSeq       int64                  `json:"serverSeq"`
	Origin          *ahptypes.ActionOrigin `json:"origin,omitempty"`
	RejectionReason *string                `json:"rejectionReason,omitempty"`
}

func encodeEnvelope(channel string, action []byte, seq int64, origin *ahptypes.ActionOrigin, rejection *string) []byte {
	data, err := json.Marshal(wireEnvelope{Channel: channel, Action: action, ServerSeq: seq, Origin: origin, RejectionReason: rejection})
	if err != nil {
		// action is always valid JSON here, so this cannot fail.
		panic(fmt.Sprintf("host: encode envelope: %v", err))
	}
	return data
}

func actionNotification(envelope []byte) []byte {
	msg, err := jsonrpc.EncodeNotification("action", json.RawMessage(envelope))
	if err != nil {
		panic(fmt.Sprintf("host: encode action notification: %v", err))
	}
	return msg
}

// commit applies an encoded action to a channel, assigns it a serverSeq,
// stores it for replay, and sends it to subscribers. It then runs the
// host's reactions to the action. The caller holds h.mu.
func (h *Host) commit(channel string, canon []byte, o commitOpts) (int64, ahptypes.StateAction, error) {
	var a ahptypes.StateAction
	if err := json.Unmarshal(canon, &a); err != nil {
		return 0, a, fmt.Errorf("host: decode action: %w", err)
	}
	t := reducer.TypeOf(a)
	if _, unknown := a.Value.(*ahptypes.StateActionUnknown); unknown {
		return 0, a, fmt.Errorf("host: unknown action type %q", t)
	}
	kind := reducer.KindOf(channel)
	if reducer.ScopeOf(t) != kind {
		return 0, a, fmt.Errorf("host: %s does not apply to %s channels", t, kind)
	}
	if err := reducer.CheckSafe(a); err != nil {
		return 0, a, fmt.Errorf("host: %w", err)
	}
	// Normalize before applying so the broadcast bytes match the state.
	reducer.NormalizeAction(a)
	canon, err := json.Marshal(a)
	if err != nil {
		return 0, a, fmt.Errorf("host: encode action: %w", err)
	}
	var out reducer.Outcome
	switch kind {
	case reducer.KindRoot:
		out, err = reducer.ApplyRoot(&h.root, a)
	case reducer.KindSession:
		se, ok := h.sessions[channel]
		if !ok {
			return 0, a, errUnknownChannel
		}
		out, err = reducer.ApplySession(se.state, a)
	case reducer.KindChat:
		ce, ok := h.chats[channel]
		if !ok {
			return 0, a, errUnknownChannel
		}
		out, err = reducer.ApplyChat(ce.state, a)
	default:
		return 0, a, errUnknownChannel
	}
	if err != nil {
		h.log.Error("reducer failed", "channel", channel, "type", t, "err", err)
		return 0, a, err
	}
	if out == reducer.OutOfScope {
		return 0, a, fmt.Errorf("host: %s is not handled by the %s reducer", t, kind)
	}
	if out == reducer.NoOp && o.src != srcClient {
		return 0, a, ErrNoEffect
	}
	seq := h.nextSeq()
	env := encodeEnvelope(channel, canon, seq, o.origin, nil)
	h.ring.push(ringEntry{seq: seq, channel: channel, data: env})
	msg := actionNotification(env)
	subs := h.subscribers(channel)
	for c := range subs {
		c.send(msg)
	}
	if o.from != nil {
		if _, ok := subs[o.from]; !ok {
			o.from.send(msg)
		}
	}
	h.afterCommit(channel, kind, a, seq, o)
	return seq, a, nil
}

// commitInternal commits an action that the host produces itself. The
// caller holds h.mu.
func (h *Host) commitInternal(channel string, a ahptypes.StateAction) {
	if err := reducer.FillType(a); err != nil {
		h.log.Error("internal action", "err", err)
		return
	}
	canon, err := json.Marshal(a)
	if err != nil {
		h.log.Error("internal action", "err", err)
		return
	}
	if _, _, err := h.commit(channel, canon, commitOpts{src: srcHost}); err != nil && !errors.Is(err, ErrNoEffect) {
		h.log.Error("internal action", "channel", channel, "type", reducer.TypeOf(a), "err", err)
	}
}

// reject sends a rejection envelope to the dispatching client only. It
// takes a serverSeq so clients can order it with other actions, but it is
// not stored for replay because it does not change state.
func (h *Host) reject(c *conn, channel string, action []byte, origin *ahptypes.ActionOrigin, reason string) {
	if len(action) == 0 {
		action = []byte("null")
	}
	seq := h.nextSeq()
	c.send(actionNotification(encodeEnvelope(channel, action, seq, origin, &reason)))
}

type dispatchParams struct {
	Channel   string          `json:"channel"`
	ClientSeq int64           `json:"clientSeq"`
	Action    json.RawMessage `json:"action"`
}

func (h *Host) handleDispatch(c *conn, raw json.RawMessage) {
	var p dispatchParams
	if err := json.Unmarshal(raw, &p); err != nil {
		h.log.Debug("ignoring malformed dispatchAction", "err", err)
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed || !c.ready || c.gone {
		return
	}
	kind := reducer.KindOf(p.Channel)
	if _, exists := h.channelInc(p.Channel); !exists {
		// The session and chat specifications require silently ignoring
		// actions for channels that do not exist.
		h.log.Debug("ignoring action for unknown channel", "channel", p.Channel)
		return
	}
	origin := &ahptypes.ActionOrigin{ClientId: c.clientID, ClientSeq: p.ClientSeq}
	var a ahptypes.StateAction
	if err := json.Unmarshal(p.Action, &a); err != nil || a.Value == nil {
		reason := "malformed action"
		if err != nil {
			reason = fmt.Sprintf("malformed action: %v", err)
		}
		h.reject(c, p.Channel, p.Action, origin, reason)
		return
	}
	reducer.NormalizeAction(a)
	canon, err := json.Marshal(a)
	if err != nil {
		h.reject(c, p.Channel, p.Action, origin, "malformed action")
		return
	}
	hash := actionHash(p.Channel, canon)
	if seq, dup := c.rec.dedupe.lookup(p.ClientSeq, hash); dup {
		h.reject(c, p.Channel, canon, origin, fmt.Sprintf("duplicate of the action accepted at serverSeq %d", seq))
		return
	}
	env := reducer.Env{ClientID: c.clientID, Root: &h.root}
	switch kind {
	case reducer.KindSession:
		env.Session = h.sessions[p.Channel].state
	case reducer.KindChat:
		ce := h.chats[p.Channel]
		env.Chat, env.Session, env.Delivered = ce.state, ce.session.state, ce.delivered
	}
	if reason := reducer.Validate(kind, env, a); reason != "" {
		h.reject(c, p.Channel, canon, origin, reason)
		return
	}
	if tr, ok := a.Value.(*ahptypes.ChatTruncatedAction); ok && tr.TurnId != nil {
		h.loadTurnsBefore(h.chats[p.Channel], *tr.TurnId)
	}
	seq, _, err := h.commit(p.Channel, canon, commitOpts{src: srcClient, origin: origin, from: c, clientAction: a})
	if err != nil {
		h.reject(c, p.Channel, canon, origin, err.Error())
		return
	}
	c.rec.dedupe.add(p.ClientSeq, hash, seq)
}
