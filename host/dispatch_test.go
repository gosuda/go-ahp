package host

import (
	"context"
	"strings"
	"sync"
	"testing"

	"github.com/microsoft/agent-host-protocol/clients/go/ahptypes"
)

func (c *testClient) outcomes(clientSeq int64) []ahptypes.ActionEnvelope {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []ahptypes.ActionEnvelope
	for _, env := range c.envelopes {
		if env.Origin != nil && env.Origin.ClientId == c.id && env.Origin.ClientSeq == clientSeq {
			out = append(out, env)
		}
	}
	return out
}

// pendingTool makes each turn start one tool call that waits for
// confirmation.
func pendingTool(toolCallID string, contributor *ahptypes.ToolCallContributor) func(context.Context, *Turn) error {
	return func(_ context.Context, t *Turn) error {
		go func() {
			_ = t.Dispatch(ahptypes.StateAction{Value: &ahptypes.ChatToolCallStartAction{
				TurnId: t.ID, ToolCallId: toolCallID, ToolName: "run", DisplayName: "Run", Contributor: contributor,
			}})
			msg := "run it"
			ready := &ahptypes.ChatToolCallReadyAction{
				TurnId: t.ID, ToolCallId: toolCallID, InvocationMessage: ahptypes.StringOrMarkdown{Plain: &msg}, Contributor: contributor,
			}
			if contributor != nil {
				// Client tools skip confirmation and run on the client.
				ready.Confirmed = ptr(ahptypes.ToolCallConfirmationReasonNotNeeded)
			}
			_ = t.Dispatch(ahptypes.StateAction{Value: ready})
		}()
		return nil
	}
}

func toolStatus(h *Host, chat, toolCallID string) ahptypes.ToolCallStatus {
	c, ok := h.ChatState(chat)
	if !ok || c.ActiveTurn == nil {
		return ""
	}
	for _, p := range c.ActiveTurn.ResponseParts {
		if tc, ok := p.Value.(*ahptypes.ToolCallResponsePart); ok {
			switch v := tc.ToolCall.Value.(type) {
			case *ahptypes.ToolCallPendingConfirmationState:
				if v.ToolCallId == toolCallID {
					return v.Status
				}
			case *ahptypes.ToolCallRunningState:
				if v.ToolCallId == toolCallID {
					return v.Status
				}
			case *ahptypes.ToolCallCompletedState:
				if v.ToolCallId == toolCallID {
					return v.Status
				}
			case *ahptypes.ToolCallCancelledState:
				if v.ToolCallId == toolCallID {
					return v.Status
				}
			}
		}
	}
	return ""
}

func TestDedupe(t *testing.T) {
	h := newTestHost(t, &fakeBackend{}, nil)
	a := dial(t, h, "dedupe")
	a.initialize()
	session, chat := createSession(t, h, a, "s", nil)
	a.subscribe(chat)

	draft := func(text string) *ahptypes.ChatDraftChangedAction {
		m := userMessage(text)
		return &ahptypes.ChatDraftChangedAction{Draft: &m}
	}
	a.dispatchSeq(chat, 5, draft("x"))
	a.dispatchSeq(chat, 5, draft("x"))
	a.sync()
	got := a.outcomes(5)
	if len(got) != 2 || got[0].RejectionReason != nil || got[1].RejectionReason == nil {
		t.Fatalf("want accept then reject, got %+v", got)
	}
	if !strings.Contains(*got[1].RejectionReason, "duplicate") {
		t.Fatalf("reason: %s", *got[1].RejectionReason)
	}
	if got[1].ServerSeq <= got[0].ServerSeq {
		t.Fatalf("rejection serverSeq %d not after %d", got[1].ServerSeq, got[0].ServerSeq)
	}

	// The same clientSeq with different content is a new action: clients
	// such as the official Go client restart clientSeq on each connection.
	a.dispatchSeq(chat, 5, draft("y"))
	a.sync()
	if got := a.outcomes(5); len(got) != 3 || got[2].RejectionReason != nil {
		t.Fatalf("different content was not accepted: %+v", got)
	}

	// A retransmission after reconnect is applied once.
	observer := dial(t, h, "observer")
	observer.initialize(session)
	a.dispatchSeq(session, 9, &ahptypes.SessionTitleChangedAction{Title: "renamed"})
	a.sync()
	last := a.lastSeen
	a.close()
	a2 := dial(t, h, "dedupe")
	a2.mirrors = a.mirrors
	if kind := a2.reconnect(last, []string{chat}); kind != "replay" {
		t.Fatalf("reconnect kind %s", kind)
	}
	a2.dispatchSeq(session, 9, &ahptypes.SessionTitleChangedAction{Title: "renamed"})
	a2.sync()
	if got := a2.outcomes(9); len(got) != 1 || got[0].RejectionReason == nil {
		t.Fatalf("retransmission: %+v", got)
	}
	observer.sync()
	if n := len(observer.outcomesFrom("dedupe", 9)); n != 1 {
		t.Fatalf("observer saw the action %d times", n)
	}

	// initialize starts over and clears the window.
	a3 := dial(t, h, "dedupe")
	a3.initialize()
	a3.dispatchSeq(session, 9, &ahptypes.SessionTitleChangedAction{Title: "renamed"})
	a3.sync()
	if got := a3.outcomes(9); len(got) != 1 || got[0].RejectionReason != nil {
		t.Fatalf("after initialize: %+v", got)
	}
}

func (c *testClient) outcomesFrom(clientID string, clientSeq int64) []ahptypes.ActionEnvelope {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []ahptypes.ActionEnvelope
	for _, env := range c.envelopes {
		if env.Origin != nil && env.Origin.ClientId == clientID && env.Origin.ClientSeq == clientSeq && env.RejectionReason == nil {
			out = append(out, env)
		}
	}
	return out
}

func TestFirstToolConfirmationWins(t *testing.T) {
	b := &fakeBackend{onStart: pendingTool("tc1", nil)}
	h := newTestHost(t, b, nil)
	a := dial(t, h, "a")
	bb := dial(t, h, "b")
	a.initialize()
	bb.initialize()
	_, chat := createSession(t, h, a, "s", nil)
	a.subscribe(chat)
	bb.subscribe(chat)
	a.mustAccept(a.dispatch(chat, &ahptypes.ChatTurnStartedAction{TurnId: "t1", StartedAt: nowStamp(), Message: userMessage("go")}))
	waitFor(t, "pending confirmation", func() bool {
		return toolStatus(h, chat, "tc1") == ahptypes.ToolCallStatusPendingConfirmation
	})

	var wg sync.WaitGroup
	var seqA, seqB int64
	wg.Add(2)
	go func() {
		defer wg.Done()
		seqA = a.dispatch(chat, &ahptypes.ChatToolCallConfirmedAction{TurnId: "t1", ToolCallId: "tc1", Approved: true})
	}()
	go func() {
		defer wg.Done()
		seqB = bb.dispatch(chat, &ahptypes.ChatToolCallConfirmedAction{TurnId: "t1", ToolCallId: "tc1", Approved: false})
	}()
	wg.Wait()
	a.sync()
	bb.sync()
	envA, _ := a.outcome(seqA)
	envB, _ := bb.outcome(seqB)
	acceptedA := envA.RejectionReason == nil
	acceptedB := envB.RejectionReason == nil
	if acceptedA == acceptedB {
		t.Fatalf("want exactly one acceptance, got a=%v b=%v", acceptedA, acceptedB)
	}
	loser := envA
	if acceptedA {
		loser = envB
	}
	if !strings.Contains(*loser.RejectionReason, "not pending confirmation") {
		t.Fatalf("loser reason: %s", *loser.RejectionReason)
	}
	waitFor(t, "backend confirmation", func() bool { return len(b.snapshot().confirms) == 1 })
	if got := b.snapshot().confirms[0].Approved; got != acceptedA {
		t.Fatalf("backend got approved=%v, want %v", got, acceptedA)
	}
	want := ahptypes.ToolCallStatusCancelled
	if acceptedA {
		want = ahptypes.ToolCallStatusRunning
	}
	if got := toolStatus(h, chat, "tc1"); got != want {
		t.Fatalf("tool status %s, want %s", got, want)
	}
	if a.mirrorJSON(chat) != hostJSON(t, h, chat) || bb.mirrorJSON(chat) != hostJSON(t, h, chat) {
		t.Fatal("mirrors differ from host state")
	}
}

func TestClientActionValidation(t *testing.T) {
	h := newTestHost(t, &fakeBackend{}, nil)
	a := dial(t, h, "a")
	a.initialize()
	session, chat := createSession(t, h, a, "s", nil)
	a.subscribe(chat)

	reject := []struct {
		name    string
		channel string
		action  any
		reason  string
	}{
		{"server-only action", chat, &ahptypes.ChatDeltaAction{TurnId: "t", PartId: "p", Content: "x"}, "not client-dispatchable"},
		{"wrong channel kind", session, &ahptypes.ChatIsReadChangedAction{IsRead: true}, "does not apply"},
		{"cancel without a turn", chat, &ahptypes.ChatTurnCancelledAction{TurnId: "t"}, "no active turn"},
		{"bad startedAt", chat, &ahptypes.ChatTurnStartedAction{TurnId: "t", StartedAt: "yesterday", Message: userMessage("x")}, "startedAt"},
		{"another client's entry", session, &ahptypes.SessionActiveClientSetAction{ActiveClient: ahptypes.SessionActiveClient{ClientId: "other"}}, "its own"},
		{"directory outside the session", chat, &ahptypes.ChatWorkingDirectorySetAction{Directory: "file:///elsewhere"}, "session's working directories"},
		{"unknown queued id", chat, &ahptypes.ChatTurnStartedAction{TurnId: "t", StartedAt: nowStamp(), Message: userMessage("x"), QueuedMessageId: ptr("nope")}, "no pending message"},
	}
	for _, tc := range reject {
		seq := a.dispatch(tc.channel, tc.action)
		if reason := a.mustReject(seq); !strings.Contains(reason, tc.reason) {
			t.Errorf("%s: reason %q does not mention %q", tc.name, reason, tc.reason)
		}
	}

	// Unknown action types are rejected with the client's own payload.
	unknown := ahptypes.StateAction{Value: &ahptypes.StateActionUnknown{Raw: []byte(`{"type":"chat/fromTheFuture","x":1}`)}}
	seq := a.dispatch(chat, unknown)
	if reason := a.mustReject(seq); !strings.Contains(reason, "unknown action type") {
		t.Errorf("unknown type: %s", reason)
	}

	// Actions for channels that do not exist are ignored without an echo.
	seq = a.dispatch("ahp-chat:/missing", &ahptypes.ChatIsReadChangedAction{IsRead: true})
	a.sync()
	if _, ok := a.outcome(seq); ok {
		t.Fatal("action for a missing channel was echoed")
	}

	// The origin gets its echo even without a subscription to the channel.
	seq = a.dispatch(session, &ahptypes.SessionTitleChangedAction{Title: "t"})
	a.mustAccept(seq)

	if a.mirrorJSON(chat) != hostJSON(t, h, chat) {
		t.Fatal("rejected actions changed state")
	}
}

func TestQueuedMessagesStartTurns(t *testing.T) {
	b := &fakeBackend{}
	h := newTestHost(t, b, nil)
	a := dial(t, h, "a")
	a.initialize()
	_, chat := createSession(t, h, a, "s", nil)
	a.subscribe(chat)

	// Queued while idle: consumed at once.
	a.mustAccept(a.dispatch(chat, &ahptypes.ChatPendingMessageSetAction{Kind: ahptypes.PendingMessageKindQueued, Id: "q0", Message: userMessage("first")}))
	waitFor(t, "first turn", func() bool { return len(b.snapshot().starts) == 1 })
	first := b.snapshot().starts[0]
	if first.Message.Text != "first" {
		t.Fatalf("turn message %q", first.Message.Text)
	}

	// Queued during a turn: consumed when the turn completes.
	a.mustAccept(a.dispatch(chat, &ahptypes.ChatPendingMessageSetAction{Kind: ahptypes.PendingMessageKindQueued, Id: "q1", Message: userMessage("second")}))
	if c, _ := h.ChatState(chat); len(c.QueuedMessages) != 1 {
		t.Fatalf("queue: %+v", c.QueuedMessages)
	}
	if err := first.Complete(); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "second turn", func() bool { return len(b.snapshot().starts) == 2 })
	if got := b.snapshot().starts[1].Message.Text; got != "second" {
		t.Fatalf("second turn message %q", got)
	}
	a.sync()
	c, _ := h.ChatState(chat)
	if len(c.QueuedMessages) != 0 || c.ActiveTurn == nil {
		t.Fatalf("queue %+v, active %v", c.QueuedMessages, c.ActiveTurn)
	}
	if a.mirrorJSON(chat) != hostJSON(t, h, chat) {
		t.Fatal("mirror differs from host")
	}
}

func TestSteeringHandoff(t *testing.T) {
	b := &fakeBackend{}
	h := newTestHost(t, b, nil)
	a := dial(t, h, "a")
	a.initialize()
	_, chat := createSession(t, h, a, "s", nil)
	a.subscribe(chat)
	a.mustAccept(a.dispatch(chat, &ahptypes.ChatTurnStartedAction{TurnId: "t1", StartedAt: nowStamp(), Message: userMessage("go")}))

	steer := &ahptypes.ChatPendingMessageSetAction{Kind: ahptypes.PendingMessageKindSteering, Id: "s1", Message: userMessage("faster")}
	a.mustAccept(a.dispatch(chat, steer))
	waitFor(t, "steer", func() bool { return len(b.snapshot().steers) == 1 })

	// An identical upsert is accepted but not delivered again.
	a.mustAccept(a.dispatch(chat, steer))
	// Edits and removals after handoff are rejected.
	edited := &ahptypes.ChatPendingMessageSetAction{Kind: ahptypes.PendingMessageKindSteering, Id: "s1", Message: userMessage("slower")}
	if r := a.mustReject(a.dispatch(chat, edited)); !strings.Contains(r, "already delivered") {
		t.Fatalf("edit: %s", r)
	}
	if r := a.mustReject(a.dispatch(chat, &ahptypes.ChatPendingMessageRemovedAction{Kind: ahptypes.PendingMessageKindSteering, Id: "s1"})); !strings.Contains(r, "already delivered") {
		t.Fatalf("remove: %s", r)
	}
	if n := len(b.snapshot().steers); n != 1 {
		t.Fatalf("steering delivered %d times", n)
	}

	// The backend reports consumption; the entry leaves the queue.
	turn := b.snapshot().starts[0]
	if err := turn.Dispatch(ahptypes.StateAction{Value: &ahptypes.ChatPendingMessageRemovedAction{Kind: ahptypes.PendingMessageKindSteering, Id: "s1"}}); err != nil {
		t.Fatal(err)
	}
	a.sync()
	if c, _ := h.ChatState(chat); len(c.QueuedMessages) != 0 || c.SteeringMessage != nil {
		t.Fatalf("queue %+v steering %+v", c.QueuedMessages, c.SteeringMessage)
	}
	if a.mirrorJSON(chat) != hostJSON(t, h, chat) {
		t.Fatal("mirror differs from host")
	}
}

func TestInputNeededAggregate(t *testing.T) {
	b := &fakeBackend{onStart: pendingTool("tc1", nil)}
	h := newTestHost(t, b, nil)
	a := dial(t, h, "a")
	a.initialize()
	session, chat := createSession(t, h, a, "s", nil)
	a.subscribe(session)
	a.subscribe(chat)
	a.mustAccept(a.dispatch(chat, &ahptypes.ChatTurnStartedAction{TurnId: "t1", StartedAt: nowStamp(), Message: userMessage("go")}))
	waitFor(t, "inputNeeded entry", func() bool {
		s, _ := h.SessionState(session)
		return len(s.InputNeeded) == 1
	})
	s, _ := h.SessionState(session)
	if _, ok := s.InputNeeded[0].Value.(*ahptypes.SessionToolConfirmationRequest); !ok {
		t.Fatalf("entry %T", s.InputNeeded[0].Value)
	}
	a.mustAccept(a.dispatch(chat, &ahptypes.ChatToolCallConfirmedAction{TurnId: "t1", ToolCallId: "tc1", Approved: true}))
	s, _ = h.SessionState(session)
	if len(s.InputNeeded) != 0 {
		t.Fatalf("entry not removed: %+v", s.InputNeeded)
	}
	a.sync()
	if a.mirrorJSON(session) != hostJSON(t, h, session) {
		t.Fatal("session mirror differs")
	}
}
