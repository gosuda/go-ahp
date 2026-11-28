package host_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/microsoft/agent-host-protocol/clients/go/ahp"
	"github.com/microsoft/agent-host-protocol/clients/go/ahptypes"
	"github.com/microsoft/agent-host-protocol/clients/go/ahpws"

	"github.com/gosuda/go-ahp/echo"
	"github.com/gosuda/go-ahp/host"
	"github.com/gosuda/go-ahp/wstransport"
)

// officialClient wraps the official Go client and keeps chat and session
// mirrors with the official reducers.
type officialClient struct {
	t        *testing.T
	c        *ahp.Client
	lastSeen int64
	session  ahptypes.SessionState
	chat     ahptypes.ChatState
	sessSub  *ahp.Subscription
	chatSub  *ahp.Subscription
}

func connectOfficial(t *testing.T, ctx context.Context, url string) *ahp.Client {
	t.Helper()
	tr, err := ahpws.Connect(ctx, url, ahpws.DialOptions{HTTPHeader: http.Header{"Authorization": {"Bearer secret"}}})
	if err != nil {
		t.Fatal(err)
	}
	c, err := ahp.Connect(ctx, tr, ahp.DefaultConfig())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Shutdown(context.Background()) })
	return c
}

// pump applies subscription events until cond holds.
func (o *officialClient) pump(ctx context.Context, what string, cond func() bool) {
	o.t.Helper()
	for !cond() {
		var ev ahp.SubscriptionEvent
		select {
		case ev = <-o.sessSub.Events():
		case ev = <-o.chatSub.Events():
		case <-ctx.Done():
			o.t.Fatalf("timed out waiting for %s", what)
		}
		a, ok := ev.(ahp.SubscriptionEventAction)
		if !ok {
			continue
		}
		env := a.Envelope
		o.lastSeen = max(o.lastSeen, env.ServerSeq)
		if env.RejectionReason != nil {
			o.t.Fatalf("action %s rejected: %s", env.Channel, *env.RejectionReason)
		}
		if env.Channel == o.chat.Resource {
			ahp.ApplyActionToChat(&o.chat, env.Action)
		} else {
			ahp.ApplyActionToSession(&o.session, env.Action)
		}
	}
}

func lastTurnText(c *ahptypes.ChatState) string {
	if len(c.Turns) == 0 {
		return ""
	}
	var b strings.Builder
	for _, p := range c.Turns[len(c.Turns)-1].ResponseParts {
		if md, ok := p.Value.(*ahptypes.MarkdownResponsePart); ok {
			b.WriteString(md.Content)
		}
	}
	return b.String()
}

func pendingToolCall(c *ahptypes.ChatState) string {
	if c.ActiveTurn == nil {
		return ""
	}
	for _, p := range c.ActiveTurn.ResponseParts {
		if tc, ok := p.Value.(*ahptypes.ToolCallResponsePart); ok {
			if pc, ok := tc.ToolCall.Value.(*ahptypes.ToolCallPendingConfirmationState); ok {
				return pc.ToolCallId
			}
		}
	}
	return ""
}

func openInput(c *ahptypes.ChatState) string {
	if c.ActiveTurn == nil {
		return ""
	}
	for _, p := range c.ActiveTurn.ResponseParts {
		if in, ok := p.Value.(*ahptypes.InputRequestResponsePart); ok && in.Response == nil {
			return in.Request.Id
		}
	}
	return ""
}

func normalized(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	// The official reducers leave some required arrays nil, which encode as
	// null; the host normalizes them to []. Compare through a generic
	// decoding that drops that difference.
	var x any
	if err := json.Unmarshal(b, &x); err != nil {
		t.Fatal(err)
	}
	b, _ = json.Marshal(dropNulls(x))
	return string(b)
}

func dropNulls(v any) any {
	switch x := v.(type) {
	case map[string]any:
		out := map[string]any{}
		for k, e := range x {
			if e == nil {
				continue
			}
			if arr, ok := e.([]any); ok && len(arr) == 0 {
				continue
			}
			out[k] = dropNulls(e)
		}
		return out
	case []any:
		for i := range x {
			x[i] = dropNulls(x[i])
		}
	}
	return v
}

func TestOfficialClientInterop(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	backend := echo.New()
	backend.Delay = 0
	h, err := host.New(host.Config{Backend: backend, Agents: []ahptypes.AgentInfo{echo.Agent()}})
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	ws, err := wstransport.NewHandler(h.ServeConn, wstransport.Options{Token: "secret"})
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(ws)
	defer srv.Close()
	url := "ws" + strings.TrimPrefix(srv.URL, "http")

	o := &officialClient{t: t, c: connectOfficial(t, ctx, url)}
	init, err := o.c.Initialize(ctx, "official", []string{ahptypes.ProtocolVersion}, []string{host.RootURI})
	if err != nil {
		t.Fatal(err)
	}
	if init.ProtocolVersion != ahptypes.ProtocolVersion || len(init.Snapshots) != 1 || init.Snapshots[0].State.Root == nil {
		t.Fatalf("initialize result: %+v", init)
	}
	o.lastSeen = init.ServerSeq
	rootSub := o.c.AttachSubscription(host.RootURI)

	session := "ahp-session:/interop"
	if err := o.c.Request(ctx, "createSession", ahptypes.CreateSessionParams{Channel: session, Provider: ptr(echo.Provider)}, nil); err != nil {
		t.Fatal(err)
	}
	select {
	case ev := <-rootSub.Events():
		if added, ok := ev.(ahp.SubscriptionEventSessionAdded); !ok || added.Params.Summary.Resource != session {
			t.Fatalf("first root event: %#v", ev)
		}
	case <-ctx.Done():
		t.Fatal("no root/sessionAdded")
	}

	res, sub, err := o.c.Subscribe(ctx, session)
	if err != nil {
		t.Fatal(err)
	}
	o.sessSub = sub
	o.session = *res.Snapshot.State.Session
	o.chatSub = o.c.AttachSubscription("unused")
	o.pump(ctx, "session ready", func() bool { return o.session.Lifecycle == ahptypes.SessionLifecycleReady })

	chat := *o.session.DefaultChat
	o.chatSub.Close()
	res, sub, err = o.c.Subscribe(ctx, chat)
	if err != nil {
		t.Fatal(err)
	}
	o.chatSub = sub
	o.chat = *res.Snapshot.State.Chat

	startTurn := func(id, text string) {
		t.Helper()
		_, err := o.c.Dispatch(ctx, chat, ahptypes.StateAction{Value: &ahptypes.ChatTurnStartedAction{
			Type: ahptypes.ActionTypeChatTurnStarted, TurnId: id, StartedAt: time.Now().UTC().Format(time.RFC3339Nano),
			Message: ahptypes.Message{Text: text, Origin: ahptypes.MessageOrigin{Kind: ahptypes.MessageKindUser}},
		}})
		if err != nil {
			t.Fatal(err)
		}
	}
	turnsDone := func(n int) func() bool {
		return func() bool { return o.chat.ActiveTurn == nil && len(o.chat.Turns) == n }
	}

	// A plain turn streams the message back.
	startTurn("t1", "hello world")
	o.pump(ctx, "first turn", turnsDone(1))
	if got := lastTurnText(&o.chat); got != "You said: hello world" {
		t.Fatalf("echo reply %q", got)
	}

	// A tool call waits for confirmation from the client.
	startTurn("t2", "/tool ping")
	o.pump(ctx, "tool confirmation", func() bool { return pendingToolCall(&o.chat) != "" })
	_, err = o.c.Dispatch(ctx, chat, ahptypes.StateAction{Value: &ahptypes.ChatToolCallConfirmedAction{
		Type: ahptypes.ActionTypeChatToolCallConfirmed, TurnId: "t2", ToolCallId: pendingToolCall(&o.chat), Approved: true,
	}})
	if err != nil {
		t.Fatal(err)
	}
	o.pump(ctx, "tool turn", turnsDone(2))
	if got := lastTurnText(&o.chat); got != "The tool returned: ping" {
		t.Fatalf("tool reply %q", got)
	}

	// An input request waits for the client's answer.
	startTurn("t3", "/ask")
	o.pump(ctx, "input request", func() bool { return openInput(&o.chat) != "" })
	_, err = o.c.Dispatch(ctx, chat, ahptypes.StateAction{Value: &ahptypes.ChatInputCompletedAction{
		Type: ahptypes.ActionTypeChatInputCompleted, RequestId: openInput(&o.chat), Response: ahptypes.ChatInputResponseKindAccept,
		Answers: map[string]ahptypes.ChatInputAnswer{"text": {Value: &ahptypes.ChatInputAnswered{
			State: ahptypes.ChatInputAnswerStateSubmitted,
			Value: ahptypes.ChatInputAnswerValue{Value: &ahptypes.ChatInputTextAnswerValue{Kind: ahptypes.ChatInputAnswerValueKindText, Value: "pong"}},
		}}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	o.pump(ctx, "input turn", turnsDone(3))
	if got := lastTurnText(&o.chat); got != "You answered: pong" {
		t.Fatalf("input reply %q", got)
	}

	hostChat, _ := h.ChatState(chat)
	if got, want := normalized(t, o.chat), normalized(t, hostChat); got != want {
		t.Fatalf("official mirror differs from host\nclient: %s\nhost:   %s", got, want)
	}

	// A new connection resumes with replay from the last seen serverSeq.
	last := o.lastSeen
	_ = o.c.Shutdown(ctx)
	startedBy := connectOfficial(t, ctx, url)
	if _, err := startedBy.Initialize(ctx, "other", []string{ahptypes.ProtocolVersion}, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := startedBy.Dispatch(ctx, chat, ahptypes.StateAction{Value: &ahptypes.ChatTurnStartedAction{
		Type: ahptypes.ActionTypeChatTurnStarted, TurnId: "t4", StartedAt: time.Now().UTC().Format(time.RFC3339Nano),
		Message: ahptypes.Message{Text: "while you were away", Origin: ahptypes.MessageOrigin{Kind: ahptypes.MessageKindUser}},
	}}); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		c, _ := h.ChatState(chat)
		if c.ActiveTurn == nil && len(c.Turns) == 4 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("turn t4 did not finish")
		}
		time.Sleep(5 * time.Millisecond)
	}

	o.c = connectOfficial(t, ctx, url)
	rr, err := o.c.Reconnect(ctx, "official", last, []string{chat})
	if err != nil {
		t.Fatal(err)
	}
	replay, ok := rr.Value.(*ahptypes.ReconnectReplayResult)
	if !ok {
		t.Fatalf("reconnect returned %T, want replay", rr.Value)
	}
	for _, env := range replay.Actions {
		ahp.ApplyActionToChat(&o.chat, env.Action)
	}
	hostChat, _ = h.ChatState(chat)
	if got, want := normalized(t, o.chat), normalized(t, hostChat); got != want {
		t.Fatalf("mirror after replay differs from host\nclient: %s\nhost:   %s", got, want)
	}
	if err := o.c.Ping(ctx); err != nil {
		t.Fatal(err)
	}
}

func ptr[T any](v T) *T { return &v }
