package host

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/gosuda/go-ahp/jsonrpc"
	"github.com/microsoft/agent-host-protocol/clients/go/ahptypes"
)

// completeAtOnce is a StartTurn hook that answers and completes each turn.
func completeAtOnce(_ context.Context, t *Turn) error {
	go func() {
		id, err := t.StartMarkdown("echo: " + t.Message.Text)
		if err != nil {
			return
		}
		_ = t.AppendMarkdown(id, "!")
		_ = t.Complete()
	}()
	return nil
}

func TestSessionLifecycle(t *testing.T) {
	b := &fakeBackend{onStart: completeAtOnce}
	h := newTestHost(t, b, nil)
	a := dial(t, h, "client-a")
	res := a.initialize(RootURI)
	if len(res.Snapshots) != 1 || res.Snapshots[0].Resource != RootURI {
		t.Fatalf("initialize snapshots: %+v", res.Snapshots)
	}

	session, chat := createSession(t, h, a, "s1", nil)
	a.sync()
	if n := len(a.notesFor("root/sessionAdded")); n != 1 {
		t.Fatalf("root/sessionAdded notifications: %d", n)
	}
	a.subscribe(session)
	a.subscribe(chat)

	seq := a.dispatch(chat, &ahptypes.ChatTurnStartedAction{TurnId: "t1", StartedAt: nowStamp(), Message: userMessage("hello")})
	a.mustAccept(seq)
	waitFor(t, "turn complete", func() bool {
		c, _ := h.ChatState(chat)
		return c.ActiveTurn == nil && len(c.Turns) == 1
	})
	a.sync()

	c, _ := h.ChatState(chat)
	if c.Turns[0].State != ahptypes.TurnStateComplete {
		t.Fatalf("turn state %q", c.Turns[0].State)
	}
	md, ok := c.Turns[0].ResponseParts[0].Value.(*ahptypes.MarkdownResponsePart)
	if !ok || md.Content != "echo: hello!" {
		t.Fatalf("response part: %+v", c.Turns[0].ResponseParts)
	}
	for _, uri := range []string{RootURI, session, chat} {
		if got, want := a.mirrorJSON(uri), hostJSON(t, h, uri); got != want {
			t.Fatalf("mirror of %s differs\nclient: %s\nhost:   %s", uri, got, want)
		}
	}
	// The catalog entry follows the chat, and the root catalog follows the
	// session.
	s, _ := h.SessionState(session)
	if s.Chats[0].ModifiedAt != c.ModifiedAt || s.Chats[0].Status != c.Status {
		t.Fatalf("catalog %+v does not match chat status %d modifiedAt %s", s.Chats[0], c.Status, c.ModifiedAt)
	}
	if len(a.notesFor("root/sessionSummaryChanged")) == 0 {
		t.Fatal("no root/sessionSummaryChanged")
	}
	if len(b.snapshot().starts) != 1 {
		t.Fatalf("StartTurn calls: %d", len(b.snapshot().starts))
	}

	if err := a.call("disposeSession", ahptypes.DisposeSessionParams{Channel: session}, nil); err != nil {
		t.Fatal(err)
	}
	a.sync()
	if _, ok := h.SessionState(session); ok {
		t.Fatal("session still exists")
	}
	if n := len(a.notesFor("root/sessionRemoved")); n != 1 {
		t.Fatalf("root/sessionRemoved notifications: %d", n)
	}
	waitFor(t, "DisposeSession", func() bool { return len(b.snapshot().disposed) == 1 })
}

func TestVersionNegotiation(t *testing.T) {
	h := newTestHost(t, &fakeBackend{}, nil)
	cases := []struct {
		offered []string
		want    string
		code    int64
	}{
		{offered: []string{"1.0.0"}, want: "1.0.0"},
		{offered: []string{"1.1.0", "1.0.0"}, want: "1.1.0"},
		{offered: []string{"0.9.0"}, want: "0.9.0"},
		{offered: []string{"2.0.0"}, code: int64(ahptypes.ErrorCodeUnsupportedProtocolVersion)},
		{offered: []string{"one"}, code: int64(ahptypes.ErrorCodeInvalidParams)},
	}
	for _, tc := range cases {
		t.Run(strings.Join(tc.offered, ","), func(t *testing.T) {
			c := dial(t, h, "v-"+tc.offered[0])
			var res initializeResult
			err := c.call("initialize", ahptypes.InitializeParams{Channel: RootURI, ClientId: "v", ProtocolVersions: tc.offered}, &res)
			if tc.code != 0 {
				if rpcCode(err) != tc.code {
					t.Fatalf("got %v, want code %d", err, tc.code)
				}
				if tc.code == int64(ahptypes.ErrorCodeUnsupportedProtocolVersion) {
					var e *jsonrpc.Error
					_ = errors.As(err, &e)
					var data struct {
						SupportedVersions []string `json:"supportedVersions"`
					}
					if json.Unmarshal(e.Data, &data) != nil || len(data.SupportedVersions) == 0 {
						t.Fatalf("missing supportedVersions in %s", e.Data)
					}
					select {
					case <-c.rpc.Done():
					case <-testCtx(t).Done():
						t.Fatal("host did not close the connection")
					}
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if res.ProtocolVersion != tc.want {
				t.Fatalf("negotiated %q, want %q", res.ProtocolVersion, tc.want)
			}
		})
	}
}

func TestConnectionRules(t *testing.T) {
	h := newTestHost(t, &fakeBackend{}, nil)
	c := dial(t, h, "rules")
	if err := c.call("ping", map[string]string{"channel": RootURI}, nil); err != nil {
		t.Fatalf("ping before initialize: %v", err)
	}
	err := c.call("subscribe", ahptypes.SubscribeParams{Channel: RootURI}, nil)
	if rpcCode(err) != int64(ahptypes.ErrorCodeInvalidRequest) {
		t.Fatalf("subscribe before initialize: %v", err)
	}
	c.initialize()
	err = c.call("initialize", ahptypes.InitializeParams{Channel: RootURI, ClientId: "rules", ProtocolVersions: []string{"1.0.0"}}, nil)
	if rpcCode(err) != int64(ahptypes.ErrorCodeInvalidRequest) {
		t.Fatalf("second initialize: %v", err)
	}
	err = c.call("subscribe", ahptypes.SubscribeParams{Channel: "ahp-session:/missing"}, nil)
	if rpcCode(err) != int64(ahptypes.ErrorCodeSessionNotFound) {
		t.Fatalf("subscribe to a missing session: %v", err)
	}
	err = c.call("resourceRead", map[string]string{"channel": RootURI}, nil)
	if rpcCode(err) != int64(ahptypes.ErrorCodeMethodNotFound) {
		t.Fatalf("unsupported method: %v", err)
	}
	err = c.call("createSession", ahptypes.CreateSessionParams{Channel: "ahp-session:/p", Provider: ptr("nope")}, nil)
	if rpcCode(err) != int64(ahptypes.ErrorCodeProviderNotFound) {
		t.Fatalf("unknown provider: %v", err)
	}
	createSession(t, h, c, "dup", nil)
	err = c.call("createSession", ahptypes.CreateSessionParams{Channel: "ahp-session:/dup"}, nil)
	if rpcCode(err) != int64(ahptypes.ErrorCodeSessionAlreadyExists) {
		t.Fatalf("duplicate session: %v", err)
	}
}

func ptr[T any](v T) *T { return &v }
