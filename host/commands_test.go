package host

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/microsoft/agent-host-protocol/clients/go/ahptypes"
)

func steppingClock() func() time.Time {
	var mu sync.Mutex
	t := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	return func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		t = t.Add(time.Second)
		return t
	}
}

func TestListSessionsPagination(t *testing.T) {
	h := newTestHost(t, &fakeBackend{}, func(c *Config) { c.Now = steppingClock() })
	a := dial(t, h, "a")
	a.initialize()
	for i := 1; i <= 5; i++ {
		createSession(t, h, a, fmt.Sprintf("s%d", i), nil)
	}
	var got []string
	var cursor *string
	for page := 0; ; page++ {
		var res listSessionsResult
		if err := a.call("listSessions", ahptypes.ListSessionsParams{Channel: RootURI, Limit: ptr(int64(2)), Cursor: cursor}, &res); err != nil {
			t.Fatal(err)
		}
		if len(res.Items) > 2 {
			t.Fatalf("page %d has %d items", page, len(res.Items))
		}
		for _, it := range res.Items {
			got = append(got, it.Resource)
		}
		if res.NextCursor == nil {
			break
		}
		cursor = res.NextCursor
	}
	want := []string{"ahp-session:/s5", "ahp-session:/s4", "ahp-session:/s3", "ahp-session:/s2", "ahp-session:/s1"}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("pages %v, want %v", got, want)
	}
	err := a.call("listSessions", ahptypes.ListSessionsParams{Channel: RootURI, Cursor: ptr("not a cursor")}, nil)
	if rpcCode(err) != int64(ahptypes.ErrorCodeInvalidParams) {
		t.Fatalf("bad cursor: %v", err)
	}
	err = a.call("listSessions", ahptypes.ListSessionsParams{Channel: RootURI, Limit: ptr(int64(0))}, nil)
	if rpcCode(err) != int64(ahptypes.ErrorCodeInvalidParams) {
		t.Fatalf("zero limit: %v", err)
	}
}

// runTurns runs n turns to completion on chat.
func runTurns(t *testing.T, h *Host, c *testClient, chat string, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		c.mustAccept(c.dispatch(chat, &ahptypes.ChatTurnStartedAction{TurnId: fmt.Sprintf("turn%d", i), StartedAt: nowStamp(), Message: userMessage(fmt.Sprint(i))}))
		waitFor(t, "turn complete", func() bool {
			s, _ := h.ChatState(chat)
			return s.ActiveTurn == nil && len(s.Turns) == i+1
		})
	}
}

func (c *testClient) subscribeView(uri string, turns int64) *ahptypes.ChatState {
	c.t.Helper()
	err := c.withHold(func() error {
		var res subscribeResult
		if err := c.call("subscribe", ahptypes.SubscribeParams{Channel: uri, View: &ahptypes.SubscribeView{Turns: &turns}}, &res); err != nil {
			return err
		}
		c.mu.Lock()
		defer c.mu.Unlock()
		c.installSnapshot(*res.Snapshot)
		return nil
	})
	if err != nil {
		c.t.Fatal(err)
	}
	return c.chatMirror(uri)
}

func TestFetchTurns(t *testing.T) {
	h := newTestHost(t, &fakeBackend{onStart: completeAtOnce}, func(c *Config) { c.TurnsPageSize = 2 })
	a := dial(t, h, "a")
	a.initialize()
	_, chat := createSession(t, h, a, "s", nil)
	a.subscribe(chat)
	runTurns(t, h, a, chat, 5)

	w := dial(t, h, "windowed")
	w.initialize()
	snap := w.subscribeView(chat, 2)
	if len(snap.Turns) != 2 || snap.TurnsNextCursor == nil || snap.Turns[0].Id != "turn3" {
		t.Fatalf("windowed snapshot: %d turns, cursor %v", len(snap.Turns), snap.TurnsNextCursor)
	}
	cursor := snap.TurnsNextCursor
	for cursor != nil {
		if err := w.call("fetchTurns", ahptypes.FetchTurnsParams{Channel: chat, Cursor: cursor}, nil); err != nil {
			t.Fatal(err)
		}
		w.sync()
		cursor = w.chatMirror(chat).TurnsNextCursor
	}
	if got, want := w.mirrorJSON(chat), hostJSON(t, h, chat); got != want {
		t.Fatalf("after loading every page\nclient: %s\nhost:   %s", got, want)
	}
	a.sync()
	for _, env := range a.envelopes {
		if env.Action.Value != nil {
			if _, ok := env.Action.Value.(*ahptypes.ChatTurnsLoadedAction); ok {
				t.Fatal("chat/turnsLoaded reached a client that did not ask for it")
			}
		}
	}
	err := w.call("fetchTurns", ahptypes.FetchTurnsParams{Channel: chat, Cursor: ptr("garbage")}, nil)
	if rpcCode(err) != int64(ahptypes.ErrorCodeInvalidParams) {
		t.Fatalf("bad cursor: %v", err)
	}

	// Truncating at a turn older than a subscriber's window loads that turn
	// into the subscriber first, so the truncation applies the same way.
	w2 := dial(t, h, "windowed2")
	w2.initialize()
	w2.subscribeView(chat, 1)
	a.mustAccept(a.dispatch(chat, &ahptypes.ChatTruncatedAction{TurnId: ptr("turn1")}))
	w2.sync()
	m := w2.chatMirror(chat)
	if len(m.Turns) != 1 || m.Turns[0].Id != "turn1" || m.TurnsNextCursor == nil {
		t.Fatalf("windowed client after truncation: %s", w2.mirrorJSON(chat))
	}
	if err := w2.call("fetchTurns", ahptypes.FetchTurnsParams{Channel: chat, Cursor: m.TurnsNextCursor}, nil); err != nil {
		t.Fatal(err)
	}
	w2.sync()
	if got, want := w2.mirrorJSON(chat), hostJSON(t, h, chat); got != want {
		t.Fatalf("after truncation\nclient: %s\nhost:   %s", got, want)
	}
}

func TestCreateAndDisposeChat(t *testing.T) {
	b := &fakeBackend{}
	h := newTestHost(t, b, nil)
	a := dial(t, h, "a")
	a.initialize()
	session, _ := createSession(t, h, a, "s", nil)
	a.subscribe(session)

	msg := userMessage("start here")
	if err := a.call("createChat", ahptypes.CreateChatParams{Channel: session, Chat: "ahp-chat:/c2", InitialMessage: &msg}, nil); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "initial turn", func() bool { return len(b.snapshot().starts) == 1 })
	if got := b.snapshot().starts[0].Message.Text; got != "start here" {
		t.Fatalf("initial message %q", got)
	}
	err := a.call("createChat", ahptypes.CreateChatParams{Channel: session, Chat: "ahp-chat:/c2"}, nil)
	if rpcCode(err) != int64(ahptypes.ErrorCodeAlreadyExists) {
		t.Fatalf("duplicate chat: %v", err)
	}
	src := &ahptypes.ChatSource{Value: &ahptypes.ForkChatSource{Kind: "fork", Chat: "ahp-chat:/c2", TurnId: "t"}}
	err = a.call("createChat", ahptypes.CreateChatParams{Channel: session, Chat: "ahp-chat:/c3", Source: src}, nil)
	if rpcCode(err) != int64(ahptypes.ErrorCodeInvalidParams) {
		t.Fatalf("fork: %v", err)
	}
	if err := a.call("disposeChat", ahptypes.DisposeChatParams{Channel: "ahp-chat:/c2"}, nil); err != nil {
		t.Fatal(err)
	}
	a.sync()
	s, _ := h.SessionState(session)
	if len(s.Chats) != 1 {
		t.Fatalf("catalog after dispose: %+v", s.Chats)
	}
	if a.mirrorJSON(session) != hostJSON(t, h, session) {
		t.Fatal("session mirror differs")
	}
	waitFor(t, "cancel", func() bool { return len(b.snapshot().cancels) == 1 })
}

func TestBackendErrors(t *testing.T) {
	b := &fakeBackend{createErr: fmt.Errorf("no capacity"), onStart: func(_ context.Context, _ *Turn) error { return fmt.Errorf("agent crashed") }}
	h := newTestHost(t, b, nil)
	a := dial(t, h, "a")
	a.initialize()
	uri := "ahp-session:/broken"
	if err := a.call("createSession", ahptypes.CreateSessionParams{Channel: uri}, nil); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "creation failure", func() bool {
		s, _ := h.SessionState(uri)
		return s.Lifecycle == ahptypes.SessionLifecycleFailed
	})
	s, _ := h.SessionState(uri)
	if s.CreationError == nil || s.CreationError.Message != "no capacity" {
		t.Fatalf("creation error: %+v", s.CreationError)
	}
	chat := *s.DefaultChat
	if r := a.mustReject(a.dispatch(chat, &ahptypes.ChatTurnStartedAction{TurnId: "t", StartedAt: nowStamp(), Message: userMessage("x")})); r == "" {
		t.Fatal("turn on a failed session was accepted")
	}

	b.mu.Lock()
	b.createErr = nil
	b.mu.Unlock()
	session, chat := createSession(t, h, a, "ok", nil)
	_ = session
	a.subscribe(chat)
	a.mustAccept(a.dispatch(chat, &ahptypes.ChatTurnStartedAction{TurnId: "t", StartedAt: nowStamp(), Message: userMessage("x")}))
	waitFor(t, "turn error", func() bool {
		c, _ := h.ChatState(chat)
		return c.ActiveTurn == nil && len(c.Turns) == 1 && c.Turns[0].State == ahptypes.TurnStateError
	})
}
