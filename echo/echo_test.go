package echo

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/microsoft/agent-host-protocol/clients/go/ahp"
	"github.com/microsoft/agent-host-protocol/clients/go/ahptypes"
	"github.com/microsoft/agent-host-protocol/clients/go/ahpws"

	"github.com/gosuda/go-ahp/host"
	"github.com/gosuda/go-ahp/internal/reducer"
	"github.com/gosuda/go-ahp/wstransport"
)

// chatClient drives one chat of an echo host through the official client
// and keeps a mirror of the chat state with the official reducer.
type chatClient struct {
	t     *testing.T
	ctx   context.Context
	b     *Backend
	c     *ahp.Client
	chat  string
	sub   *ahp.Subscription
	state ahptypes.ChatState
	n     int
}

func newChatClient(t *testing.T, delay time.Duration) *chatClient {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	b := New()
	b.Delay = delay
	h, err := host.New(host.Config{Backend: b, Agents: []ahptypes.AgentInfo{Agent()}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { h.Close() })
	ws, err := wstransport.NewHandler(h.ServeConn, wstransport.Options{Token: "secret"})
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(ws)
	t.Cleanup(srv.Close)

	tr, err := ahpws.Connect(ctx, "ws"+strings.TrimPrefix(srv.URL, "http"), ahpws.DialOptions{
		HTTPHeader: http.Header{"Authorization": {"Bearer secret"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	c, err := ahp.Connect(ctx, tr, ahp.DefaultConfig())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Shutdown(context.Background()) })
	if _, err := c.Initialize(ctx, "echo-test", []string{ahptypes.ProtocolVersion}, nil); err != nil {
		t.Fatal(err)
	}
	session := "ahp-session:/echo"
	provider := Provider
	if err := c.Request(ctx, "createSession", ahptypes.CreateSessionParams{Channel: session, Provider: &provider}, nil); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		s, ok := h.SessionState(session)
		if ok && s.Lifecycle == ahptypes.SessionLifecycleReady {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("session did not become ready")
		}
		time.Sleep(2 * time.Millisecond)
	}
	s, _ := h.SessionState(session)
	res, sub, err := c.Subscribe(ctx, *s.DefaultChat)
	if err != nil {
		t.Fatal(err)
	}
	return &chatClient{t: t, ctx: ctx, b: b, c: c, chat: *s.DefaultChat, sub: sub, state: *res.Snapshot.State.Chat}
}

func (cc *chatClient) dispatch(v any) {
	cc.t.Helper()
	a, err := reducer.ActionOf(v)
	if err != nil {
		cc.t.Fatal(err)
	}
	if _, err := cc.c.Dispatch(cc.ctx, cc.chat, a); err != nil {
		cc.t.Fatal(err)
	}
}

// start begins a turn with text and returns its id.
func (cc *chatClient) start(text string) string {
	cc.t.Helper()
	cc.n++
	id := fmt.Sprintf("turn%d", cc.n)
	cc.dispatch(&ahptypes.ChatTurnStartedAction{
		TurnId: id, StartedAt: time.Now().UTC().Format(time.RFC3339Nano),
		Message: ahptypes.Message{Text: text, Origin: ahptypes.MessageOrigin{Kind: ahptypes.MessageKindUser}},
	})
	return id
}

// until applies actions to the mirror until cond holds.
func (cc *chatClient) until(what string, cond func(*ahptypes.ChatState) bool) {
	cc.t.Helper()
	for !cond(&cc.state) {
		select {
		case ev := <-cc.sub.Events():
			if a, ok := ev.(ahp.SubscriptionEventAction); ok {
				if a.Envelope.RejectionReason != nil {
					cc.t.Fatalf("action rejected: %s", *a.Envelope.RejectionReason)
				}
				ahp.ApplyActionToChat(&cc.state, a.Envelope.Action)
			}
		case <-cc.ctx.Done():
			cc.t.Fatalf("timed out waiting for %s", what)
		}
	}
}

// finished waits for the turn to end and returns it.
func (cc *chatClient) finished(id string) ahptypes.Turn {
	cc.t.Helper()
	cc.until("turn "+id+" to end", func(c *ahptypes.ChatState) bool {
		return c.ActiveTurn == nil && len(c.Turns) > 0 && c.Turns[len(c.Turns)-1].Id == id
	})
	return cc.state.Turns[len(cc.state.Turns)-1]
}

func markdown(parts []ahptypes.ResponsePart) string {
	var b strings.Builder
	for _, p := range parts {
		if md, ok := p.Value.(*ahptypes.MarkdownResponsePart); ok {
			b.WriteString(md.Content)
		}
	}
	return b.String()
}

func activePart[T any](c *ahptypes.ChatState) (T, bool) {
	var zero T
	if c.ActiveTurn == nil {
		return zero, false
	}
	for _, p := range c.ActiveTurn.ResponseParts {
		if v, ok := p.Value.(T); ok {
			return v, true
		}
	}
	return zero, false
}

func pendingTool(c *ahptypes.ChatState) string {
	tc, ok := activePart[*ahptypes.ToolCallResponsePart](c)
	if !ok {
		return ""
	}
	if pc, ok := tc.ToolCall.Value.(*ahptypes.ToolCallPendingConfirmationState); ok {
		return pc.ToolCallId
	}
	return ""
}

func TestAgent(t *testing.T) {
	a := Agent()
	if a.Provider != Provider || a.Models == nil || a.Capabilities == nil || a.Capabilities.MultipleChats == nil {
		t.Fatalf("agent: %+v", a)
	}
}

func TestPlainMessage(t *testing.T) {
	cc := newChatClient(t, time.Millisecond)
	turn := cc.finished(cc.start("  hello   echo world  "))
	if turn.State != ahptypes.TurnStateComplete {
		t.Fatalf("turn state %s", turn.State)
	}
	if got := markdown(turn.ResponseParts); got != "You said: hello echo world" {
		t.Fatalf("reply %q", got)
	}
}

func TestFail(t *testing.T) {
	cc := newChatClient(t, 0)
	turn := cc.finished(cc.start("/fail"))
	if turn.State != ahptypes.TurnStateError {
		t.Fatalf("turn state %s", turn.State)
	}
	e, ok := turn.ResponseParts[len(turn.ResponseParts)-1].Value.(*ahptypes.ErrorResponsePart)
	if !ok || e.Error.ErrorType != "echoError" || e.Resumable == nil || !*e.Resumable {
		t.Fatalf("error part: %+v", turn.ResponseParts)
	}
}

func TestToolDenied(t *testing.T) {
	cc := newChatClient(t, 0)
	id := cc.start("/tool ping")
	cc.until("tool confirmation", func(c *ahptypes.ChatState) bool { return pendingTool(c) != "" })
	cc.dispatch(&ahptypes.ChatToolCallConfirmedAction{TurnId: id, ToolCallId: pendingTool(&cc.state), Approved: false})
	turn := cc.finished(id)
	if got := markdown(turn.ResponseParts); got != "The tool call was denied." {
		t.Fatalf("reply %q", got)
	}
}

func TestToolApproved(t *testing.T) {
	cc := newChatClient(t, 0)
	id := cc.start("/tool ping")
	cc.until("tool confirmation", func(c *ahptypes.ChatState) bool { return pendingTool(c) != "" })
	cc.dispatch(&ahptypes.ChatToolCallConfirmedAction{TurnId: id, ToolCallId: pendingTool(&cc.state), Approved: true})
	turn := cc.finished(id)
	var done *ahptypes.ToolCallCompletedState
	for _, p := range turn.ResponseParts {
		if tc, ok := p.Value.(*ahptypes.ToolCallResponsePart); ok {
			done, _ = tc.ToolCall.Value.(*ahptypes.ToolCallCompletedState)
		}
	}
	if done == nil || !done.Success || done.PastTenseMessage.Plain == nil || *done.PastTenseMessage.Plain != `Echoed "ping"` {
		t.Fatalf("tool result: %+v", done)
	}
	if got := markdown(turn.ResponseParts); got != "The tool returned: ping" {
		t.Fatalf("reply %q", got)
	}
}

func TestAskDeclined(t *testing.T) {
	cc := newChatClient(t, 0)
	id := cc.start("/ask")
	cc.until("input request", func(c *ahptypes.ChatState) bool {
		_, ok := activePart[*ahptypes.InputRequestResponsePart](c)
		return ok
	})
	req, _ := activePart[*ahptypes.InputRequestResponsePart](&cc.state)
	if req.Request.Message == nil || *req.Request.Message != "What should I echo?" || len(req.Request.Questions) != 1 {
		t.Fatalf("input request: %+v", req.Request)
	}
	cc.dispatch(&ahptypes.ChatInputCompletedAction{RequestId: req.Request.Id, Response: ahptypes.ChatInputResponseKindDecline})
	turn := cc.finished(id)
	if got := markdown(turn.ResponseParts); got != "You did not answer." {
		t.Fatalf("reply %q", got)
	}
}

func TestSteering(t *testing.T) {
	cc := newChatClient(t, 5*time.Millisecond)
	id := cc.start(strings.Repeat("word ", 40))
	cc.until("first words", func(c *ahptypes.ChatState) bool {
		return c.ActiveTurn != nil && markdown(c.ActiveTurn.ResponseParts) != ""
	})
	cc.dispatch(&ahptypes.ChatPendingMessageSetAction{
		Kind: ahptypes.PendingMessageKindSteering, Id: "s1",
		Message: ahptypes.Message{Text: "faster", Origin: ahptypes.MessageOrigin{Kind: ahptypes.MessageKindUser}},
	})
	turn := cc.finished(id)
	if got := markdown(turn.ResponseParts); !strings.Contains(got, "(steering received: faster) ") {
		t.Fatalf("reply %q has no steering note", got)
	}
	if len(cc.state.QueuedMessages) != 0 {
		t.Fatalf("steering message left in the queue: %+v", cc.state.QueuedMessages)
	}
}

func TestCancel(t *testing.T) {
	cc := newChatClient(t, 20*time.Millisecond)
	id := cc.start(strings.Repeat("word ", 200))
	cc.until("first words", func(c *ahptypes.ChatState) bool {
		return c.ActiveTurn != nil && markdown(c.ActiveTurn.ResponseParts) != ""
	})
	cc.dispatch(&ahptypes.ChatTurnCancelledAction{TurnId: id})
	turn := cc.finished(id)
	if turn.State != ahptypes.TurnStateCancelled {
		t.Fatalf("turn state %s", turn.State)
	}
	if got := markdown(turn.ResponseParts); strings.Count(got, "word") >= 200 {
		t.Fatal("the agent kept streaming after the cancel")
	}
	// The turn's goroutine ends and forgets the turn.
	deadline := time.Now().Add(5 * time.Second)
	for {
		cc.b.mu.Lock()
		n := len(cc.b.turns)
		cc.b.mu.Unlock()
		if n == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d turns still running", n)
		}
		time.Sleep(2 * time.Millisecond)
	}
}
