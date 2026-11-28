package host

import (
	"testing"

	"github.com/microsoft/agent-host-protocol/clients/go/ahptypes"
)

// A session the backend adds is listed and ready at once, its turns are the
// backend's to start, a client's turn on it goes to the backend, and
// removing it tells clients without a DisposeSession call.
func TestOwnedSession(t *testing.T) {
	created := 0
	b := &fakeBackend{onStart: completeAtOnce, onCreate: func(SessionInfo) { created++ }}
	h := newTestHost(t, b, nil)
	a := dial(t, h, "client-a")
	a.initialize(RootURI)

	const session = "ahp-session:/owned"
	chat, err := h.AddSession(OwnedSession{Session: session, Chat: "ahp-chat:/owned", Title: "Owned", WorkingDirectories: []string{"file:///tmp/p"}})
	if err != nil || chat != "ahp-chat:/owned" {
		t.Fatalf("AddSession = %q, %v", chat, err)
	}
	if _, err := h.AddSession(OwnedSession{Session: session}); err == nil {
		t.Fatal("a session added twice")
	}
	if _, err := h.AddSession(OwnedSession{Session: "ahp-session:/other", Provider: "nobody"}); err == nil {
		t.Fatal("a session of an unknown provider")
	}
	a.sync()
	if n := len(a.notesFor("root/sessionAdded")); n != 1 {
		t.Fatalf("root/sessionAdded notifications: %d", n)
	}
	s, ok := h.SessionState(session)
	if !ok || s.Lifecycle != ahptypes.SessionLifecycleReady || s.Title != "Owned" || s.DefaultChat == nil || *s.DefaultChat != chat {
		t.Fatalf("session state: %+v", s)
	}
	if created != 0 {
		t.Fatal("CreateSession was called for an owned session")
	}

	// The backend reports a turn it started itself.
	a.subscribe(session)
	a.subscribe(chat)
	if _, err := h.Dispatch(chat, ahptypes.StateAction{Value: &ahptypes.ChatTurnStartedAction{TurnId: "own", StartedAt: nowStamp(), Message: userMessage("typed in the terminal")}}); err != nil {
		t.Fatal(err)
	}
	if _, err := h.Dispatch(chat, ahptypes.StateAction{Value: &ahptypes.ChatTurnCompleteAction{TurnId: "own"}}); err != nil {
		t.Fatal(err)
	}
	if len(b.snapshot().starts) != 0 {
		t.Fatal("StartTurn was called for the backend's own turn")
	}
	// A client's turn goes to the backend.
	seq := a.dispatch(chat, &ahptypes.ChatTurnStartedAction{TurnId: "t1", StartedAt: nowStamp(), Message: userMessage("hello")})
	a.mustAccept(seq)
	waitFor(t, "the client's turn", func() bool { return len(b.snapshot().starts) == 1 })

	if err := h.RemoveSession(session); err != nil {
		t.Fatal(err)
	}
	if err := h.RemoveSession(session); err == nil {
		t.Fatal("a session removed twice")
	}
	a.sync()
	if n := len(a.notesFor("root/sessionRemoved")); n != 1 {
		t.Fatalf("root/sessionRemoved notifications: %d", n)
	}
	if len(b.snapshot().disposed) != 0 {
		t.Fatal("DisposeSession was called for a removed owned session")
	}
}
