package host

import (
	"cmp"
	"context"
	"encoding/base64"
	"encoding/json"
	"slices"
	"strings"
	"time"

	"github.com/gosuda/go-ahp/internal/reducer"
	"github.com/gosuda/go-ahp/jsonrpc"
	"github.com/microsoft/agent-host-protocol/clients/go/ahptypes"
)

// wireSnapshot is ahptypes.Snapshot with the state kept encoded.
type wireSnapshot struct {
	Resource string          `json:"resource"`
	State    json.RawMessage `json:"state"`
	FromSeq  int64           `json:"fromSeq"`
}

type initializeResult struct {
	ProtocolVersion string                   `json:"protocolVersion"`
	ServerSeq       int64                    `json:"serverSeq"`
	ServerInfo      *ahptypes.Implementation `json:"serverInfo,omitempty"`
	Snapshots       []wireSnapshot           `json:"snapshots"`
}

type replayResult struct {
	Type    string                                `json:"type"`
	Actions []json.RawMessage                     `json:"actions"`
	Missing []string                              `json:"missing"`
	Windows *ahptypes.ChannelDeliveryResumeResult `json:"windows,omitempty"`
}

type snapshotResult struct {
	Type      string                                `json:"type"`
	Snapshots []wireSnapshot                        `json:"snapshots"`
	Windows   *ahptypes.ChannelDeliveryResumeResult `json:"windows,omitempty"`
}

type subscribeResult struct {
	Snapshot *wireSnapshot `json:"snapshot,omitempty"`
}

type listSessionsResult struct {
	Items      []ahptypes.SessionSummary `json:"items"`
	NextCursor *string                   `json:"nextCursor,omitempty"`
}

func (h *Host) handleInitialize(c *conn, p *ahptypes.InitializeParams, reply jsonrpc.Replier) {
	version, err := ahptypes.NegotiateProtocolVersion(p.ProtocolVersions)
	if err != nil {
		reply(nil, rpcError(ahptypes.ErrorCodeInvalidParams, "%v", err))
		return
	}
	if version == "" {
		// The lifecycle specification asks the host to report the versions
		// it supports and close the connection.
		reply(nil, rpcError(ahptypes.ErrorCodeUnsupportedProtocolVersion, "none of the offered protocol versions is supported").
			WithData(map[string][]string{"supportedVersions": ahptypes.SupportedProtocolVersions()}))
		c.rpc.CloseAfterFlush()
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		reply(nil, rpcError(ahptypes.ErrorCodeInternalError, "host is shutting down"))
		return
	}
	if c.ready {
		reply(nil, rpcError(ahptypes.ErrorCodeInvalidRequest, "connection is already initialized"))
		return
	}
	if p.ClientId == "" {
		reply(nil, rpcError(ahptypes.ErrorCodeInvalidParams, "clientId is required"))
		return
	}
	rec := h.bindClient(c, p.ClientId)
	// A client that initializes starts over: it holds no state from earlier
	// connections and has no unconfirmed actions to resend.
	clear(rec.subs)
	rec.dedupe = dedupeWindow{limit: h.cfg.DedupeWindow}
	snaps := []wireSnapshot{}
	for _, uri := range uniq(p.InitialSubscriptions) {
		if snap, ok := h.subscribe(c, uri, nil); ok {
			snaps = append(snaps, snap)
		}
	}
	reply(initializeResult{ProtocolVersion: version, ServerSeq: h.currentSeq(), ServerInfo: h.cfg.ServerInfo, Snapshots: snaps}, nil)
}

func (h *Host) handleReconnect(c *conn, p *ahptypes.ReconnectParams, reply jsonrpc.Replier) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		reply(nil, rpcError(ahptypes.ErrorCodeInternalError, "host is shutting down"))
		return
	}
	if c.ready {
		reply(nil, rpcError(ahptypes.ErrorCodeInvalidRequest, "connection is already initialized"))
		return
	}
	if p.ClientId == "" {
		reply(nil, rpcError(ahptypes.ErrorCodeInvalidParams, "clientId is required"))
		return
	}
	_, known := h.clients[p.ClientId]
	rec := h.bindClient(c, p.ClientId)
	subs := uniq(p.Subscriptions)

	// Replay is only safe when this process knows the client and its
	// subscriptions, the client's position is one this process issued, and
	// the replay buffer still holds every action after each channel's floor.
	last := p.LastSeenServerSeq
	replay := known && last <= h.currentSeq()
	floors := map[string]int64{}
	missing := []string{}
	for _, uri := range subs {
		inc, exists := h.channelInc(uri)
		if !exists {
			missing = append(missing, uri)
			continue
		}
		info, ok := rec.subs[uri]
		if !ok || info.inc != inc {
			replay = false
			continue
		}
		floor := max(last, info.floor)
		if !h.ring.covers(floor) {
			replay = false
		}
		floors[uri] = floor
	}
	old := rec.subs
	rec.subs = map[string]subInfo{}
	var windows *ahptypes.ChannelDeliveryResumeResult
	if p.Windows != nil {
		// This host never grants windowed delivery, so there is nothing to
		// resume.
		windows = &ahptypes.ChannelDeliveryResumeResult{Items: []ahptypes.ResumedChannelSubscription{}}
	}
	if replay {
		for uri := range floors {
			h.addSubscriber(c, uri)
			rec.subs[uri] = old[uri]
		}
		actions := h.ring.since(floors)
		raws := make([]json.RawMessage, len(actions))
		for i, a := range actions {
			raws[i] = a
		}
		reply(replayResult{Type: "replay", Actions: raws, Missing: missing, Windows: windows}, nil)
	} else {
		snaps := []wireSnapshot{}
		for _, uri := range subs {
			if snap, ok := h.subscribe(c, uri, nil); ok {
				snaps = append(snaps, snap)
			}
		}
		reply(snapshotResult{Type: "snapshot", Snapshots: snaps, Windows: windows}, nil)
	}

	// A reconnect that omits a session ends the client's presence there.
	listed := map[string]bool{}
	for _, uri := range subs {
		listed[uri] = true
	}
	for uri, se := range h.sessions {
		if !isActiveClient(se.state, rec.id) {
			continue
		}
		rec.cancelGrace(uri)
		if !listed[uri] {
			h.removeActiveClient(se, rec.id)
		}
	}
}

func uniq(in []string) []string {
	seen := map[string]bool{}
	out := make([]string, 0, len(in))
	for _, s := range in {
		if !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	return out
}

// addSubscriber registers c as a subscriber of an existing channel.
func (h *Host) addSubscriber(c *conn, uri string) {
	subs := h.subscribers(uri)
	if subs == nil {
		return
	}
	subs[c] = struct{}{}
	c.subs[uri] = struct{}{}
	if _, ok := h.sessions[uri]; ok {
		c.rec.cancelGrace(uri)
	}
}

// subscribe subscribes c to uri and returns the snapshot. turns is the
// requested view.turns for a chat, or nil for the full state.
func (h *Host) subscribe(c *conn, uri string, turns *int64) (wireSnapshot, bool) {
	inc, ok := h.channelInc(uri)
	if !ok {
		return wireSnapshot{}, false
	}
	h.addSubscriber(c, uri)
	var state any
	window := ""
	switch {
	case uri == RootURI:
		state = h.root
	case h.sessions[uri] != nil:
		state = h.sessions[uri].state
	default:
		cs := *h.chats[uri].state
		if turns != nil {
			n := int(max(1, min(*turns, 1<<30)))
			if len(cs.Turns) > n {
				cs.Turns = cs.Turns[len(cs.Turns)-n:]
				cur := encodeTurnCursor(cs.Turns[0].Id)
				cs.TurnsNextCursor = &cur
				window = cs.Turns[0].Id
			}
		}
		state = &cs
	}
	data, err := json.Marshal(state)
	if err != nil {
		h.log.Error("encode snapshot", "channel", uri, "err", err)
		data = []byte("{}")
	}
	seq := h.currentSeq()
	c.rec.subs[uri] = subInfo{inc: inc, floor: seq, window: window}
	return wireSnapshot{Resource: uri, State: data, FromSeq: seq}, true
}

func notFound(uri string) error {
	switch reducer.KindOf(uri) {
	case reducer.KindSession:
		return rpcError(ahptypes.ErrorCodeSessionNotFound, "session not found: %s", uri)
	case reducer.KindChat:
		return rpcError(ahptypes.ErrorCodeNotFound, "chat not found: %s", uri)
	}
	return rpcError(ahptypes.ErrorCodeNotFound, "channel not found: %s", uri)
}

func (h *Host) cmdSubscribe(c *conn, raw json.RawMessage) (any, error) {
	var p ahptypes.SubscribeParams
	if err := decodeParams(raw, &p); err != nil {
		return nil, err
	}
	var turns *int64
	if p.View != nil {
		turns = p.View.Turns
	}
	snap, ok := h.subscribe(c, p.Channel, turns)
	if !ok {
		return nil, notFound(p.Channel)
	}
	return subscribeResult{Snapshot: &snap}, nil
}

func (h *Host) handleUnsubscribe(c *conn, uri string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if !c.ready || c.gone {
		return
	}
	if _, ok := c.subs[uri]; !ok {
		return
	}
	delete(c.subs, uri)
	if subs := h.subscribers(uri); subs != nil {
		delete(subs, c)
	}
	delete(c.rec.subs, uri)
	if se, ok := h.sessions[uri]; ok {
		c.rec.cancelGrace(uri)
		h.removeActiveClient(se, c.clientID)
	}
}

func (h *Host) cmdCreateSession(c *conn, raw json.RawMessage) (any, error) {
	var p ahptypes.CreateSessionParams
	if err := decodeParams(raw, &p); err != nil {
		return nil, err
	}
	uri := p.Channel
	if reducer.KindOf(uri) != reducer.KindSession {
		return nil, rpcError(ahptypes.ErrorCodeInvalidParams, "channel must be an ahp-session URI")
	}
	if _, ok := h.sessions[uri]; ok {
		return nil, rpcError(ahptypes.ErrorCodeSessionAlreadyExists, "session already exists: %s", uri)
	}
	provider := ""
	if p.Provider != nil {
		provider = *p.Provider
	} else if len(h.root.Agents) > 0 {
		provider = h.root.Agents[0].Provider
	}
	agent, ok := h.agent(provider)
	if !ok {
		return nil, rpcError(ahptypes.ErrorCodeProviderNotFound, "unknown provider %q", provider)
	}
	if len(p.WorkingDirectories) > 1 && (agent.Capabilities == nil || agent.Capabilities.MultipleWorkingDirectories == nil) {
		return nil, rpcError(ahptypes.ErrorCodeInvalidParams, "provider %q accepts at most one working directory", provider)
	}
	active := []ahptypes.SessionActiveClient{}
	if p.ActiveClient != nil {
		if p.ActiveClient.ClientId != c.clientID {
			return nil, rpcError(ahptypes.ErrorCodeInvalidParams, "activeClient.clientId must be the caller's clientId")
		}
		ac, err := copyJSON(*p.ActiveClient)
		if err != nil {
			return nil, rpcError(ahptypes.ErrorCodeInvalidParams, "invalid activeClient")
		}
		active = append(active, ac)
	}
	chatURI := "ahp-chat:/" + h.cfg.NewID()
	if _, taken := h.chats[chatURI]; taken || reducer.KindOf(chatURI) != reducer.KindChat {
		return nil, rpcError(ahptypes.ErrorCodeInternalError, "could not allocate a chat id")
	}
	now := timestamp(h.now())
	ctx, cancel := context.WithCancel(h.ctx)
	dirs := slices.Clone(p.WorkingDirectories)
	chat := &ahptypes.ChatState{Resource: chatURI, Status: ahptypes.SessionStatusIdle, ModifiedAt: now, Turns: []ahptypes.Turn{}}
	se := &sessionEntry{
		uri: uri,
		inc: h.nextInc(),
		state: &ahptypes.SessionState{
			Provider:           provider,
			Status:             ahptypes.SessionStatusIdle,
			Lifecycle:          ahptypes.SessionLifecycleCreating,
			WorkingDirectories: dirs,
			ActiveClients:      active,
			Chats:              []ahptypes.ChatSummary{chatSummaryOf(chat)},
			DefaultChat:        &chatURI,
		},
		createdAt: now,
		subs:      map[*conn]struct{}{},
		ctx:       ctx,
		cancel:    cancel,
		queue:     newSerialQueue(h),
	}
	reducer.NormalizeSession(se.state)
	h.sessions[uri] = se
	h.chats[chatURI] = &chatEntry{uri: chatURI, inc: h.nextInc(), session: se, state: chat, subs: map[*conn]struct{}{}, delivered: map[string][]byte{}}

	sum := h.sessionSummary(se)
	se.published, _ = copyJSON(sum)
	h.notifyRoot("root/sessionAdded", ahptypes.SessionAddedParams{Channel: RootURI, Summary: sum})
	h.commitInternal(RootURI, ahptypes.StateAction{Value: &ahptypes.RootActiveSessionsChangedAction{ActiveSessions: int64(len(h.sessions))}})

	info := SessionInfo{Session: uri, Provider: provider, WorkingDirectories: slices.Clone(dirs), ClientID: c.clientID}
	if p.Config != nil {
		info.Config, _ = copyJSON(p.Config)
	}
	h.enqueue(se.queue, func() {
		err := h.backend.CreateSession(ctx, info)
		h.finishCreate(se, err)
	})
	return nil, nil
}

func (h *Host) finishCreate(se *sessionEntry, err error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed || h.sessions[se.uri] != se {
		return
	}
	if err != nil {
		h.commitInternal(se.uri, ahptypes.StateAction{Value: &ahptypes.SessionCreationFailedAction{
			Error: ahptypes.ErrorInfo{ErrorType: "creationFailed", Message: err.Error()},
		}})
		return
	}
	h.commitInternal(se.uri, ahptypes.StateAction{Value: &ahptypes.SessionReadyAction{}})
}

func (h *Host) cmdDisposeSession(c *conn, raw json.RawMessage) (any, error) {
	var p ahptypes.DisposeSessionParams
	if err := decodeParams(raw, &p); err != nil {
		return nil, err
	}
	se, ok := h.sessions[p.Channel]
	if !ok {
		return nil, notFound(p.Channel)
	}
	for _, uri := range sessionChats(se) {
		if ce, ok := h.chats[uri]; ok {
			h.dropChat(ce)
		}
	}
	delete(h.sessions, se.uri)
	for sub := range se.subs {
		delete(sub.subs, se.uri)
	}
	for _, rec := range h.clients {
		rec.cancelGrace(se.uri)
	}
	h.notifyRoot("root/sessionRemoved", ahptypes.SessionRemovedParams{Channel: RootURI, Session: se.uri})
	h.commitInternal(RootURI, ahptypes.StateAction{Value: &ahptypes.RootActiveSessionsChangedAction{ActiveSessions: int64(len(h.sessions))}})
	h.enqueue(se.queue, func() { h.backend.DisposeSession(context.WithoutCancel(se.ctx), se.uri) })
	se.cancel()
	return nil, nil
}

// dropChat removes a chat channel and stops its turn. The caller holds h.mu.
func (h *Host) dropChat(ce *chatEntry) {
	if ce.turnCancel != nil {
		ce.turnCancel()
		ce.turn, ce.turnCancel = nil, nil
	}
	delete(h.chats, ce.uri)
	for sub := range ce.subs {
		delete(sub.subs, ce.uri)
	}
}

func (h *Host) cmdCreateChat(c *conn, raw json.RawMessage) (any, error) {
	var p ahptypes.CreateChatParams
	if err := decodeParams(raw, &p); err != nil {
		return nil, err
	}
	se, ok := h.sessions[p.Channel]
	if !ok {
		return nil, notFound(p.Channel)
	}
	if se.state.Lifecycle != ahptypes.SessionLifecycleReady {
		return nil, rpcError(ahptypes.ErrorCodeInvalidRequest, "session is %s, not ready", se.state.Lifecycle)
	}
	agent, _ := h.agent(se.state.Provider)
	if agent.Capabilities == nil || agent.Capabilities.MultipleChats == nil {
		return nil, rpcError(ahptypes.ErrorCodeInvalidRequest, "provider %q does not support multiple chats", se.state.Provider)
	}
	if reducer.KindOf(p.Chat) != reducer.KindChat {
		return nil, rpcError(ahptypes.ErrorCodeInvalidParams, "chat must be an ahp-chat URI")
	}
	if _, exists := h.chats[p.Chat]; exists {
		return nil, rpcError(ahptypes.ErrorCodeAlreadyExists, "chat already exists: %s", p.Chat)
	}
	if p.Source != nil {
		return nil, rpcError(ahptypes.ErrorCodeInvalidParams, "this host does not support forks or side chats")
	}
	if p.Provider != nil && *p.Provider != se.state.Provider {
		return nil, rpcError(ahptypes.ErrorCodeInvalidParams, "this host does not support multiple chat providers")
	}
	for _, d := range p.WorkingDirectories {
		if !slices.Contains(se.state.WorkingDirectories, d) {
			return nil, rpcError(ahptypes.ErrorCodeInvalidParams, "working directory %s is not part of the session", d)
		}
	}
	now := timestamp(h.now())
	chat := &ahptypes.ChatState{
		Resource:           p.Chat,
		Status:             ahptypes.SessionStatusIdle,
		ModifiedAt:         now,
		Turns:              []ahptypes.Turn{},
		WorkingDirectories: slices.Clone(p.WorkingDirectories),
	}
	if p.Title != nil {
		chat.Title = *p.Title
	}
	ce := &chatEntry{uri: p.Chat, inc: h.nextInc(), session: se, state: chat, subs: map[*conn]struct{}{}, delivered: map[string][]byte{}}
	h.chats[p.Chat] = ce
	h.commitInternal(se.uri, ahptypes.StateAction{Value: &ahptypes.SessionChatAddedAction{Summary: chatSummaryOf(chat)}})
	if p.InitialMessage != nil {
		h.commitInternal(ce.uri, ahptypes.StateAction{Value: &ahptypes.ChatTurnStartedAction{
			TurnId:    h.cfg.NewID(),
			StartedAt: now,
			Message:   *p.InitialMessage,
		}})
	}
	return nil, nil
}

func (h *Host) cmdDisposeChat(c *conn, raw json.RawMessage) (any, error) {
	var p ahptypes.DisposeChatParams
	if err := decodeParams(raw, &p); err != nil {
		return nil, err
	}
	ce, ok := h.chats[p.Channel]
	if !ok {
		return nil, notFound(p.Channel)
	}
	se := ce.session
	if t := ce.turn; t != nil {
		h.enqueue(se.queue, func() { h.backend.CancelTurn(se.ctx, t) })
	}
	h.dropChat(ce)
	h.syncInputNeeded(se, ce.uri, nil)
	h.commitInternal(se.uri, ahptypes.StateAction{Value: &ahptypes.SessionChatRemovedAction{Chat: ce.uri}})
	return nil, nil
}

type sessionKey struct {
	t   time.Time
	uri string
}

// before orders sessions newest first, then by URI.
func (a sessionKey) before(b sessionKey) int {
	if c := b.t.Compare(a.t); c != 0 {
		return c
	}
	return cmp.Compare(a.uri, b.uri)
}

func encodeSessionCursor(modifiedAt, uri string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(modifiedAt + "|" + uri))
}

func decodeSessionCursor(s string) (sessionKey, bool) {
	b, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil {
		return sessionKey{}, false
	}
	modifiedAt, uri, ok := strings.Cut(string(b), "|")
	if !ok {
		return sessionKey{}, false
	}
	return sessionKey{t: parseTime(modifiedAt), uri: uri}, true
}

func (h *Host) cmdListSessions(c *conn, raw json.RawMessage) (any, error) {
	var p ahptypes.ListSessionsParams
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &p); err != nil {
			return nil, rpcError(ahptypes.ErrorCodeInvalidParams, "invalid params: %v", err)
		}
	}
	limit := h.cfg.ListSessionsLimit
	if p.Limit != nil {
		if *p.Limit < 1 {
			return nil, rpcError(ahptypes.ErrorCodeInvalidParams, "limit must be at least 1")
		}
		limit = int(min(*p.Limit, int64(limit)))
	}
	type item struct {
		key sessionKey
		sum ahptypes.SessionSummary
	}
	items := make([]item, 0, len(h.sessions))
	for _, se := range h.sessions {
		sum := h.sessionSummary(se)
		items = append(items, item{key: sessionKey{t: parseTime(sum.ModifiedAt), uri: se.uri}, sum: sum})
	}
	slices.SortFunc(items, func(a, b item) int { return a.key.before(b.key) })
	start := 0
	if p.Cursor != nil {
		after, ok := decodeSessionCursor(*p.Cursor)
		if !ok {
			return nil, rpcError(ahptypes.ErrorCodeInvalidParams, "invalid cursor")
		}
		start = len(items)
		for i, it := range items {
			if after.before(it.key) < 0 {
				start = i
				break
			}
		}
	}
	end := min(start+limit, len(items))
	out := listSessionsResult{Items: make([]ahptypes.SessionSummary, 0, end-start)}
	for _, it := range items[start:end] {
		out.Items = append(out.Items, it.sum)
	}
	if end < len(items) {
		last := items[end-1]
		cur := encodeSessionCursor(last.sum.ModifiedAt, last.key.uri)
		out.NextCursor = &cur
	}
	return out, nil
}

func (h *Host) cmdFetchTurns(c *conn, raw json.RawMessage) (any, error) {
	var p ahptypes.FetchTurnsParams
	if err := decodeParams(raw, &p); err != nil {
		return nil, err
	}
	ce, ok := h.chats[p.Channel]
	if !ok {
		return nil, notFound(p.Channel)
	}
	if p.Cursor == nil {
		return struct{}{}, nil
	}
	if _, subscribed := ce.subs[c]; !subscribed {
		return nil, rpcError(ahptypes.ErrorCodeInvalidRequest, "subscribe to %s before fetching turns", ce.uri)
	}
	before, ok := decodeTurnCursor(*p.Cursor)
	if !ok {
		return nil, rpcError(ahptypes.ErrorCodeInvalidParams, "invalid cursor")
	}
	idx := turnIndex(ce.state, before)
	if idx < 0 {
		return nil, rpcError(ahptypes.ErrorCodeInvalidParams, "cursor refers to a turn that no longer exists")
	}
	h.sendTurnsLoaded(c, ce, max(0, idx-h.cfg.TurnsPageSize), idx)
	return struct{}{}, nil
}
