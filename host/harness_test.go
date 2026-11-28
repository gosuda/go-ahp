package host

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/gosuda/go-ahp/internal/reducer"
	"github.com/gosuda/go-ahp/jsonrpc"
	"github.com/microsoft/agent-host-protocol/clients/go/ahp"
	"github.com/microsoft/agent-host-protocol/clients/go/ahptypes"
)

const testProvider = "test"

func testAgent() ahptypes.AgentInfo {
	return ahptypes.AgentInfo{
		Provider:     testProvider,
		DisplayName:  "Test",
		Models:       []ahptypes.SessionModelInfo{},
		Capabilities: &ahptypes.AgentCapabilities{MultipleChats: &ahptypes.MultipleChatsCapability{}},
	}
}

// fakeBackend records calls and runs optional hooks.
type fakeBackend struct {
	BaseBackend
	mu         sync.Mutex
	starts     []*Turn
	cancels    []string
	confirms   []*ahptypes.ChatToolCallConfirmedAction
	answers    []*ahptypes.ChatInputCompletedAction
	steers     []ahptypes.PendingMessage
	observed   []ActionEvent
	createErr  error
	onStart    func(ctx context.Context, t *Turn) error
	onSteer    func(t *Turn, m ahptypes.PendingMessage)
	onCreate   func(s SessionInfo)
	disposed   []string
	createWait chan struct{}
}

func (b *fakeBackend) CreateSession(_ context.Context, s SessionInfo) error {
	if b.createWait != nil {
		<-b.createWait
	}
	b.mu.Lock()
	hook := b.onCreate
	err := b.createErr
	b.mu.Unlock()
	if hook != nil {
		hook(s)
	}
	return err
}

func (b *fakeBackend) DisposeSession(_ context.Context, s string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.disposed = append(b.disposed, s)
}

func (b *fakeBackend) StartTurn(ctx context.Context, t *Turn) error {
	b.mu.Lock()
	b.starts = append(b.starts, t)
	hook := b.onStart
	b.mu.Unlock()
	if hook != nil {
		return hook(ctx, t)
	}
	return nil
}

func (b *fakeBackend) CancelTurn(_ context.Context, t *Turn) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.cancels = append(b.cancels, t.ID)
}

func (b *fakeBackend) ConfirmToolCall(_ context.Context, _ *Turn, c *ahptypes.ChatToolCallConfirmedAction) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.confirms = append(b.confirms, c)
}

func (b *fakeBackend) AnswerInput(_ context.Context, _ *Turn, a *ahptypes.ChatInputCompletedAction) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.answers = append(b.answers, a)
}

func (b *fakeBackend) Steer(_ context.Context, t *Turn, m ahptypes.PendingMessage) {
	b.mu.Lock()
	b.steers = append(b.steers, m)
	hook := b.onSteer
	b.mu.Unlock()
	if hook != nil {
		hook(t, m)
	}
}

func (b *fakeBackend) ObserveAction(_ context.Context, e ActionEvent) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.observed = append(b.observed, e)
}

func (b *fakeBackend) snapshot() fakeBackend {
	b.mu.Lock()
	defer b.mu.Unlock()
	return fakeBackend{
		starts:   append([]*Turn(nil), b.starts...),
		cancels:  append([]string(nil), b.cancels...),
		confirms: append([]*ahptypes.ChatToolCallConfirmedAction(nil), b.confirms...),
		answers:  append([]*ahptypes.ChatInputCompletedAction(nil), b.answers...),
		steers:   append([]ahptypes.PendingMessage(nil), b.steers...),
		observed: append([]ActionEvent(nil), b.observed...),
		disposed: append([]string(nil), b.disposed...),
	}
}

func newTestHost(t *testing.T, b Backend, mutate func(*Config)) *Host {
	t.Helper()
	cfg := Config{Backend: b, Agents: []ahptypes.AgentInfo{testAgent()}}
	if mutate != nil {
		mutate(&cfg)
	}
	h, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = h.Close() })
	return h
}

// mirror is a client's copy of one channel's state.
type mirror struct {
	fromSeq int64
	root    *ahptypes.RootState
	session *ahptypes.SessionState
	chat    *ahptypes.ChatState
}

type note struct {
	method string
	params json.RawMessage
}

// testClient is a minimal AHP client that keeps state mirrors with the
// official reducers, the same way a conforming client does.
type testClient struct {
	t      testing.TB
	id     string
	rpc    *jsonrpc.Conn
	done   chan struct{}
	nextCS int64

	mu        sync.Mutex
	hold      bool
	held      []note
	lastSeen  int64
	envelopes []ahptypes.ActionEnvelope
	notes     []note
	mirrors   map[string]*mirror
	changed   chan struct{}
}

func dial(t testing.TB, h *Host, id string) *testClient {
	t.Helper()
	serverEnd, clientEnd := jsonrpc.Pipe()
	c := &testClient{t: t, id: id, done: make(chan struct{}), mirrors: map[string]*mirror{}, changed: make(chan struct{}, 1)}
	c.rpc = jsonrpc.NewConn(clientEnd, jsonrpc.Options{Handler: jsonrpc.HandlerFunc(c.handle)})
	go func() { _ = h.ServeConn(context.Background(), serverEnd) }()
	go func() { defer close(c.done); _ = c.rpc.Run(context.Background()) }()
	t.Cleanup(c.close)
	return c
}

func (c *testClient) close() {
	_ = c.rpc.Close()
	<-c.done
}

func (c *testClient) handle(_ context.Context, req *jsonrpc.Request, reply jsonrpc.Replier) {
	if !req.IsNotification() {
		reply(nil, jsonrpc.Errorf(jsonrpc.CodeMethodNotFound, "client handles no requests"))
		return
	}
	n := note{method: req.Method, params: append(json.RawMessage(nil), req.Params...)}
	c.mu.Lock()
	if c.hold {
		c.held = append(c.held, n)
	} else {
		c.process(n)
	}
	c.mu.Unlock()
	select {
	case c.changed <- struct{}{}:
	default:
	}
}

// process handles one notification. The caller holds c.mu.
func (c *testClient) process(n note) {
	c.notes = append(c.notes, n)
	if n.method != "action" {
		return
	}
	var env ahptypes.ActionEnvelope
	if err := json.Unmarshal(n.params, &env); err != nil {
		c.t.Errorf("%s: decode envelope: %v", c.id, err)
		return
	}
	c.applyEnvelope(env)
}

func (c *testClient) applyEnvelope(env ahptypes.ActionEnvelope) {
	c.envelopes = append(c.envelopes, env)
	c.lastSeen = max(c.lastSeen, env.ServerSeq)
	if env.RejectionReason != nil {
		return
	}
	m := c.mirrors[env.Channel]
	if m == nil || env.ServerSeq <= m.fromSeq {
		return
	}
	switch {
	case m.root != nil:
		ahp.ApplyActionToRoot(m.root, env.Action)
		reducer.NormalizeRoot(m.root)
	case m.session != nil:
		ahp.ApplyActionToSession(m.session, env.Action)
		reducer.NormalizeSession(m.session)
	case m.chat != nil:
		ahp.ApplyActionToChat(m.chat, env.Action)
		reducer.NormalizeChat(m.chat)
	}
}

func (c *testClient) installSnapshot(s wireSnapshot) {
	m := &mirror{fromSeq: s.FromSeq}
	var err error
	switch reducer.KindOf(s.Resource) {
	case reducer.KindRoot:
		m.root = new(ahptypes.RootState)
		err = json.Unmarshal(s.State, m.root)
	case reducer.KindSession:
		m.session = new(ahptypes.SessionState)
		err = json.Unmarshal(s.State, m.session)
	case reducer.KindChat:
		m.chat = new(ahptypes.ChatState)
		err = json.Unmarshal(s.State, m.chat)
	}
	if err != nil {
		c.t.Errorf("%s: decode snapshot %s: %v", c.id, s.Resource, err)
	}
	c.mirrors[s.Resource] = m
	c.lastSeen = max(c.lastSeen, s.FromSeq)
}

// withHold runs a request whose result installs state, holding back
// notifications that arrive meanwhile so they apply after the result.
func (c *testClient) withHold(f func() error) error {
	c.mu.Lock()
	c.hold = true
	c.mu.Unlock()
	err := f()
	c.mu.Lock()
	defer c.mu.Unlock()
	c.hold = false
	for _, n := range c.held {
		c.process(n)
	}
	c.held = nil
	return err
}

func testCtx(t testing.TB) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func (c *testClient) call(method string, params, out any) error {
	return c.rpc.Call(testCtx(c.t), method, params, out)
}

func (c *testClient) initialize(subs ...string) initializeResult {
	c.t.Helper()
	var res initializeResult
	err := c.withHold(func() error {
		err := c.call("initialize", ahptypes.InitializeParams{
			Channel: RootURI, ClientId: c.id, ProtocolVersions: []string{"1.1.0"}, InitialSubscriptions: subs,
		}, &res)
		if err == nil {
			c.mu.Lock()
			c.lastSeen = max(c.lastSeen, res.ServerSeq)
			for _, s := range res.Snapshots {
				c.installSnapshot(s)
			}
			c.mu.Unlock()
		}
		return err
	})
	if err != nil {
		c.t.Fatalf("%s: initialize: %v", c.id, err)
	}
	return res
}

// reconnect sends reconnect and installs the result. It returns "replay" or
// "snapshot".
func (c *testClient) reconnect(lastSeen int64, subs []string) string {
	c.t.Helper()
	var kind string
	err := c.withHold(func() error {
		var raw json.RawMessage
		err := c.call("reconnect", ahptypes.ReconnectParams{Channel: RootURI, ClientId: c.id, LastSeenServerSeq: lastSeen, Subscriptions: subs}, &raw)
		if err != nil {
			return err
		}
		var res struct {
			Type      string                    `json:"type"`
			Actions   []ahptypes.ActionEnvelope `json:"actions"`
			Missing   []string                  `json:"missing"`
			Snapshots []wireSnapshot            `json:"snapshots"`
		}
		if err := json.Unmarshal(raw, &res); err != nil {
			return err
		}
		// The official client types must decode the result too.
		var typed ahptypes.ReconnectResult
		if err := json.Unmarshal(raw, &typed); err != nil {
			return fmt.Errorf("decode with ahptypes: %w", err)
		}
		kind = res.Type
		c.mu.Lock()
		defer c.mu.Unlock()
		switch res.Type {
		case "replay":
			if res.Missing == nil || res.Actions == nil {
				return errors.New("replay result has null arrays")
			}
			for _, env := range res.Actions {
				c.applyEnvelope(env)
			}
			for _, uri := range res.Missing {
				delete(c.mirrors, uri)
			}
		case "snapshot":
			listed := map[string]bool{}
			for _, s := range res.Snapshots {
				c.installSnapshot(s)
				listed[s.Resource] = true
			}
			for uri := range c.mirrors {
				if !listed[uri] {
					delete(c.mirrors, uri)
				}
			}
		default:
			return fmt.Errorf("unknown reconnect type %q", res.Type)
		}
		return nil
	})
	if err != nil {
		c.t.Fatalf("%s: reconnect: %v", c.id, err)
	}
	return kind
}

func (c *testClient) subscribe(uri string) {
	c.t.Helper()
	err := c.withHold(func() error {
		var res subscribeResult
		if err := c.call("subscribe", ahptypes.SubscribeParams{Channel: uri}, &res); err != nil {
			return err
		}
		c.mu.Lock()
		defer c.mu.Unlock()
		c.installSnapshot(*res.Snapshot)
		return nil
	})
	if err != nil {
		c.t.Fatalf("%s: subscribe %s: %v", c.id, uri, err)
	}
}

// dispatch sends a client action with the next clientSeq and returns it.
func (c *testClient) dispatch(channel string, v any) int64 {
	c.t.Helper()
	c.mu.Lock()
	c.nextCS++
	seq := c.nextCS
	c.mu.Unlock()
	c.dispatchSeq(channel, seq, v)
	return seq
}

func (c *testClient) dispatchSeq(channel string, clientSeq int64, v any) {
	c.t.Helper()
	a := toAction(c.t, v)
	if err := c.rpc.Notify("dispatchAction", ahptypes.DispatchActionParams{Channel: channel, ClientSeq: clientSeq, Action: a}); err != nil {
		c.t.Fatalf("%s: dispatch: %v", c.id, err)
	}
}

func toAction(t testing.TB, v any) ahptypes.StateAction {
	t.Helper()
	if a, ok := v.(ahptypes.StateAction); ok {
		return a
	}
	a, err := reducer.ActionOf(v)
	if err != nil {
		t.Fatal(err)
	}
	return a
}

// sync waits until every message the host sent before now was processed.
func (c *testClient) sync() {
	c.t.Helper()
	if err := c.call("ping", map[string]string{"channel": RootURI}, nil); err != nil {
		c.t.Fatalf("%s: ping: %v", c.id, err)
	}
}

// outcome finds the envelope for one of this client's actions.
func (c *testClient) outcome(clientSeq int64) (ahptypes.ActionEnvelope, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, env := range c.envelopes {
		if env.Origin != nil && env.Origin.ClientId == c.id && env.Origin.ClientSeq == clientSeq {
			return env, true
		}
	}
	return ahptypes.ActionEnvelope{}, false
}

func (c *testClient) mustAccept(clientSeq int64) {
	c.t.Helper()
	c.sync()
	env, ok := c.outcome(clientSeq)
	if !ok {
		c.t.Fatalf("%s: no echo for clientSeq %d", c.id, clientSeq)
	}
	if env.RejectionReason != nil {
		c.t.Fatalf("%s: clientSeq %d rejected: %s", c.id, clientSeq, *env.RejectionReason)
	}
}

func (c *testClient) mustReject(clientSeq int64) string {
	c.t.Helper()
	c.sync()
	env, ok := c.outcome(clientSeq)
	if !ok {
		c.t.Fatalf("%s: no echo for clientSeq %d", c.id, clientSeq)
	}
	if env.RejectionReason == nil {
		c.t.Fatalf("%s: clientSeq %d was accepted, want rejection", c.id, clientSeq)
	}
	return *env.RejectionReason
}

func (c *testClient) notesFor(method string) []note {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []note
	for _, n := range c.notes {
		if n.method == method {
			out = append(out, n)
		}
	}
	return out
}

func (c *testClient) mirrorJSON(uri string) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	m := c.mirrors[uri]
	if m == nil {
		return "<missing>"
	}
	switch {
	case m.root != nil:
		return mustJSON(c.t, m.root)
	case m.session != nil:
		return mustJSON(c.t, m.session)
	default:
		return mustJSON(c.t, m.chat)
	}
}

func (c *testClient) chatMirror(uri string) *ahptypes.ChatState {
	c.mu.Lock()
	defer c.mu.Unlock()
	if m := c.mirrors[uri]; m != nil && m.chat != nil {
		cp, _ := copyJSON(*m.chat)
		return &cp
	}
	return nil
}

func mustJSON(t testing.TB, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// hostJSON returns the host's state of a channel in the same encoding.
func hostJSON(t testing.TB, h *Host, uri string) string {
	t.Helper()
	switch reducer.KindOf(uri) {
	case reducer.KindRoot:
		s := h.RootState()
		return mustJSON(t, &s)
	case reducer.KindSession:
		s, ok := h.SessionState(uri)
		if !ok {
			return "<missing>"
		}
		return mustJSON(t, &s)
	default:
		s, ok := h.ChatState(uri)
		if !ok {
			return "<missing>"
		}
		return mustJSON(t, &s)
	}
}

// waitFor polls cond until it holds.
func waitFor(t testing.TB, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// createSession creates a session and waits until it is ready. It returns
// the session URI and its default chat URI.
func createSession(t testing.TB, h *Host, c *testClient, id string, activeClient *ahptypes.SessionActiveClient) (string, string) {
	t.Helper()
	uri := "ahp-session:/" + id
	if err := c.call("createSession", ahptypes.CreateSessionParams{Channel: uri, ActiveClient: activeClient}, nil); err != nil {
		t.Fatalf("createSession: %v", err)
	}
	waitFor(t, "session ready", func() bool {
		s, ok := h.SessionState(uri)
		return ok && s.Lifecycle == ahptypes.SessionLifecycleReady
	})
	s, _ := h.SessionState(uri)
	return uri, *s.DefaultChat
}

func userMessage(text string) ahptypes.Message {
	return ahptypes.Message{Text: text, Origin: ahptypes.MessageOrigin{Kind: ahptypes.MessageKindUser}}
}

func nowStamp() string { return timestamp(time.Now()) }

func rpcCode(err error) int64 {
	var e *jsonrpc.Error
	if errors.As(err, &e) {
		return e.Code
	}
	return 0
}
