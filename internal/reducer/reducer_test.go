package reducer

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/microsoft/agent-host-protocol/clients/go/ahptypes"
)

func must(t *testing.T, v any) ahptypes.StateAction {
	t.Helper()
	a, err := ActionOf(v)
	if err != nil {
		t.Fatal(err)
	}
	return a
}

func ptr[T any](v T) *T { return &v }

func stamp() string { return time.Now().UTC().Format(time.RFC3339Nano) }

func userMessage(text string) ahptypes.Message {
	return ahptypes.Message{Text: text, Origin: ahptypes.MessageOrigin{Kind: ahptypes.MessageKindUser}}
}

func TestActionTable(t *testing.T) {
	if len(typeByGo) != len(allActionTypes) {
		t.Fatalf("%d Go types for %d action types", len(typeByGo), len(allActionTypes))
	}
	if n := len(clientDispatchable); n != 48 {
		t.Fatalf("%d client-dispatchable types, want 48", n)
	}
	// Client actions of channel families the host does not serve yet
	// (terminals, changesets, annotations, automations) are rejected on
	// every channel the host does serve.
	for at := range clientDispatchable {
		if ScopeOf(at) != KindUnknown {
			continue
		}
		family, _, _ := strings.Cut(string(at), "/")
		switch family {
		case "terminal", "changeset", "annotations", "automation", "automationRun":
		default:
			t.Errorf("client-dispatchable %s has no known channel family", at)
		}
		var a ahptypes.StateAction
		if err := json.Unmarshal([]byte(`{"type":"`+string(at)+`"}`), &a); err != nil {
			t.Fatal(err)
		}
		for _, k := range []Kind{KindRoot, KindSession, KindChat} {
			if Validate(k, Env{}, a) == "" {
				t.Errorf("%s accepted on a %s channel", at, k)
			}
		}
	}
	for _, at := range []ahptypes.ActionType{
		ahptypes.ActionTypeChatDelta, ahptypes.ActionTypeChatTurnComplete, ahptypes.ActionTypeChatToolCallStart,
		ahptypes.ActionTypeSessionReady, ahptypes.ActionTypeRootAgentsChanged, ahptypes.ActionTypeChatTurnsLoaded,
	} {
		if IsClientDispatchable(at) {
			t.Errorf("%s must be server-only", at)
		}
	}
	for _, at := range []ahptypes.ActionType{
		ahptypes.ActionTypeChatTurnStarted, ahptypes.ActionTypeChatToolCallConfirmed, ahptypes.ActionTypeSessionTitleChanged,
	} {
		if !IsClientDispatchable(at) {
			t.Errorf("%s must be client-dispatchable", at)
		}
	}
}

func TestTypeHelpers(t *testing.T) {
	a := ahptypes.StateAction{Value: &ahptypes.ChatDeltaAction{TurnId: "t", PartId: "p", Content: "x"}}
	if err := FillType(a); err != nil {
		t.Fatal(err)
	}
	if got := a.Value.(*ahptypes.ChatDeltaAction).Type; got != ahptypes.ActionTypeChatDelta {
		t.Fatalf("FillType set %q", got)
	}
	if TypeOf(a) != ahptypes.ActionTypeChatDelta || ScopeOf(TypeOf(a)) != KindChat {
		t.Fatal("TypeOf or ScopeOf is wrong")
	}
	wrong := ahptypes.StateAction{Value: &ahptypes.ChatDeltaAction{Type: ahptypes.ActionTypeChatTurnComplete}}
	if err := FillType(wrong); err == nil {
		t.Fatal("FillType accepted a mismatched Type")
	}
	if err := FillType(ahptypes.StateAction{}); err == nil {
		t.Fatal("FillType accepted an empty action")
	}

	var unknown ahptypes.StateAction
	if err := json.Unmarshal([]byte(`{"type":"chat/fromTheFuture"}`), &unknown); err != nil {
		t.Fatal(err)
	}
	if got := TypeOf(unknown); got != "chat/fromTheFuture" {
		t.Fatalf("TypeOf unknown = %q", got)
	}
	if err := FillType(unknown); err == nil {
		t.Fatal("FillType accepted an unknown action")
	}

	got := must(t, &ahptypes.SessionTitleChangedAction{Title: "x"})
	if v, ok := got.Value.(*ahptypes.SessionTitleChangedAction); !ok || v.Type != ahptypes.ActionTypeSessionTitleChanged || v.Title != "x" {
		t.Fatalf("ActionOf = %#v", got.Value)
	}
	if _, err := ActionOf(struct{}{}); err == nil {
		t.Fatal("ActionOf accepted a non-action")
	}
}

func TestKindOf(t *testing.T) {
	cases := map[string]Kind{
		ahptypes.RootResourceURI:                KindRoot,
		"ahp-session:/abc":                      KindSession,
		"ahp-chat:/abc":                         KindChat,
		"ahp-session:/":                         KindUnknown,
		"ahp-chat:/with space":                  KindUnknown,
		"ahp-chat:/" + strings.Repeat("x", 600): KindUnknown,
		"file:///tmp":                           KindUnknown,
		"":                                      KindUnknown,
	}
	for uri, want := range cases {
		if got := KindOf(uri); got != want {
			t.Errorf("KindOf(%q) = %s, want %s", uri, got, want)
		}
	}
}

func TestCheckSafe(t *testing.T) {
	bad := []any{
		&ahptypes.ChatTurnStartedAction{TurnId: "t", StartedAt: "not a time", Message: userMessage("x")},
		&ahptypes.ChatTurnCompleteAction{TurnId: "t", Duration: 1 << 62},
		&ahptypes.ChatTurnCancelledAction{TurnId: "t", Duration: 1 << 62},
		&ahptypes.ChatErrorAction{TurnId: "t", Duration: 1 << 62},
		&ahptypes.ChatTurnsLoadedAction{Turns: []ahptypes.Turn{{Id: "t", StartedAt: ptr("yesterday")}}},
	}
	for _, v := range bad {
		if err := CheckSafe(must(t, v)); err == nil {
			t.Errorf("CheckSafe accepted %T", v)
		}
	}
	if err := CheckSafe(ahptypes.StateAction{}); err == nil {
		t.Error("CheckSafe accepted an empty action")
	}
	good := must(t, &ahptypes.ChatTurnStartedAction{TurnId: "t", StartedAt: stamp(), Message: userMessage("x")})
	if err := CheckSafe(good); err != nil {
		t.Errorf("CheckSafe rejected a valid action: %v", err)
	}
}

func TestApplyChatTurnLifecycle(t *testing.T) {
	c := &ahptypes.ChatState{Resource: "ahp-chat:/c"}
	steps := []struct {
		action any
		want   Outcome
	}{
		{&ahptypes.ChatTurnStartedAction{TurnId: "t1", StartedAt: stamp(), Message: userMessage("hi")}, Applied},
		{&ahptypes.ChatResponsePartAction{TurnId: "t1", Part: ahptypes.ResponsePart{Value: &ahptypes.MarkdownResponsePart{
			Kind: ahptypes.ResponsePartKindMarkdown, Id: "p1", Content: "hel",
		}}}, Applied},
		{&ahptypes.ChatDeltaAction{TurnId: "t1", PartId: "p1", Content: "lo"}, Applied},
		{&ahptypes.ChatDeltaAction{TurnId: "other", PartId: "p1", Content: "!"}, NoOp},
		{&ahptypes.ChatTurnCompleteAction{TurnId: "t1", Duration: 5}, Applied},
		{&ahptypes.SessionTitleChangedAction{Title: "x"}, OutOfScope},
	}
	for i, s := range steps {
		got, err := ApplyChat(c, must(t, s.action))
		if err != nil {
			t.Fatalf("step %d: %v", i, err)
		}
		if got != s.want {
			t.Fatalf("step %d (%T): outcome %v, want %v", i, s.action, got, s.want)
		}
	}
	if c.ActiveTurn != nil || len(c.Turns) != 1 || c.Turns[0].State != ahptypes.TurnStateComplete {
		t.Fatalf("final state: %+v", c)
	}
	md := c.Turns[0].ResponseParts[0].Value.(*ahptypes.MarkdownResponsePart)
	if md.Content != "hello" {
		t.Fatalf("markdown %q", md.Content)
	}
}

func TestApplyRecoversPanics(t *testing.T) {
	_, err := ApplyChat(nil, must(t, &ahptypes.ChatIsReadChangedAction{IsRead: true}))
	if err == nil || !strings.Contains(err.Error(), "panic") {
		t.Fatalf("want a recovered panic, got %v", err)
	}
}

func TestNormalization(t *testing.T) {
	c := &ahptypes.ChatState{Resource: "ahp-chat:/c"}
	if _, err := ApplyChat(c, must(t, &ahptypes.ChatIsReadChangedAction{IsRead: true})); err != nil {
		t.Fatal(err)
	}
	s := &ahptypes.SessionState{}
	if _, err := ApplySession(s, must(t, &ahptypes.SessionTitleChangedAction{Title: "x"})); err != nil {
		t.Fatal(err)
	}
	r := &ahptypes.RootState{}
	if _, err := ApplyRoot(r, must(t, &ahptypes.RootAgentsChangedAction{Agents: []ahptypes.AgentInfo{{Provider: "p"}}})); err != nil {
		t.Fatal(err)
	}
	for name, v := range map[string]any{"chat": c, "session": s, "root": r} {
		b, _ := json.Marshal(v)
		if strings.Contains(string(b), "null") {
			t.Errorf("%s state encodes null: %s", name, b)
		}
	}
	a := must(t, &ahptypes.SessionActiveClientSetAction{ActiveClient: ahptypes.SessionActiveClient{ClientId: "c"}})
	NormalizeAction(a)
	if a.Value.(*ahptypes.SessionActiveClientSetAction).ActiveClient.Tools == nil {
		t.Fatal("NormalizeAction left tools nil")
	}
}

func TestValidate(t *testing.T) {
	mutable := ahptypes.SessionConfigSchema{Type: "object", Properties: map[string]ahptypes.SessionConfigPropertySchema{
		"mode":   {Type: "string", Title: "Mode", SessionMutable: ptr(true), ChatMutable: ptr(true)},
		"region": {Type: "string", Title: "Region"},
	}}
	pending := &ahptypes.ToolCallPendingConfirmationState{Status: ahptypes.ToolCallStatusPendingConfirmation, ToolCallId: "tc1"}
	chat := func() *ahptypes.ChatState {
		return &ahptypes.ChatState{
			Resource: "ahp-chat:/c",
			ActiveTurn: &ahptypes.ActiveTurn{Id: "t1", ResponseParts: []ahptypes.ResponsePart{{Value: &ahptypes.ToolCallResponsePart{
				Kind: ahptypes.ResponsePartKindToolCall, ToolCall: ahptypes.ToolCallState{Value: pending},
			}}}},
			Turns: []ahptypes.Turn{{Id: "t0", State: ahptypes.TurnStateComplete}},
		}
	}
	env := func() Env {
		return Env{
			ClientID: "me",
			Session: &ahptypes.SessionState{
				Lifecycle:          ahptypes.SessionLifecycleReady,
				WorkingDirectories: []string{"file:///work"},
				Config:             &ahptypes.SessionConfigState{Schema: mutable},
			},
			Chat: chat(),
		}
	}
	cases := []struct {
		name   string
		kind   Kind
		env    func(*Env)
		action any
		reason string // "" means accepted
	}{
		{"server-only", KindChat, nil, &ahptypes.ChatDeltaAction{TurnId: "t1", PartId: "p", Content: "x"}, "not client-dispatchable"},
		{"scope mismatch", KindSession, nil, &ahptypes.ChatIsReadChangedAction{IsRead: true}, "does not apply"},
		{"second turn", KindChat, nil, &ahptypes.ChatTurnStartedAction{TurnId: "t2", StartedAt: stamp(), Message: userMessage("x")}, "already in progress"},
		{"session not ready", KindChat, func(e *Env) { e.Chat.ActiveTurn = nil; e.Session.Lifecycle = ahptypes.SessionLifecycleCreating }, &ahptypes.ChatTurnStartedAction{TurnId: "t2", StartedAt: stamp(), Message: userMessage("x")}, "not ready"},
		{"reused turn id", KindChat, func(e *Env) { e.Chat.ActiveTurn = nil }, &ahptypes.ChatTurnStartedAction{TurnId: "t0", StartedAt: stamp(), Message: userMessage("x")}, "already exists"},
		{"new turn", KindChat, func(e *Env) { e.Chat.ActiveTurn = nil }, &ahptypes.ChatTurnStartedAction{TurnId: "t2", StartedAt: stamp(), Message: userMessage("x")}, ""},
		{"cancel other turn", KindChat, nil, &ahptypes.ChatTurnCancelledAction{TurnId: "t0"}, "no active turn"},
		{"resume completed turn", KindChat, func(e *Env) { e.Chat.ActiveTurn = nil }, &ahptypes.ChatTurnResumeAction{TurnId: "t0"}, "not the latest errored turn"},
		{"confirm pending", KindChat, nil, &ahptypes.ChatToolCallConfirmedAction{TurnId: "t1", ToolCallId: "tc1", Approved: true}, ""},
		{"confirm unknown", KindChat, nil, &ahptypes.ChatToolCallConfirmedAction{TurnId: "t1", ToolCallId: "nope", Approved: true}, "not found"},
		{"complete pending tool", KindChat, nil, &ahptypes.ChatToolCallCompleteAction{TurnId: "t1", ToolCallId: "tc1"}, "not running"},
		{"complete own client tool", KindChat, func(e *Env) { setRunning(e.Chat, "me") }, &ahptypes.ChatToolCallCompleteAction{TurnId: "t1", ToolCallId: "tc1"}, ""},
		{"complete another client's tool", KindChat, func(e *Env) { setRunning(e.Chat, "you") }, &ahptypes.ChatToolCallCompleteAction{TurnId: "t1", ToolCallId: "tc1"}, "not provided by this client"},
		{"complete server tool", KindChat, func(e *Env) { setRunning(e.Chat, "") }, &ahptypes.ChatToolCallCompleteAction{TurnId: "t1", ToolCallId: "tc1"}, "not provided by this client"},
		{"own active client", KindSession, nil, &ahptypes.SessionActiveClientSetAction{ActiveClient: ahptypes.SessionActiveClient{ClientId: "me"}}, ""},
		{"other active client", KindSession, nil, &ahptypes.SessionActiveClientSetAction{ActiveClient: ahptypes.SessionActiveClient{ClientId: "you"}}, "its own"},
		{"remove other client", KindSession, nil, &ahptypes.SessionActiveClientRemovedAction{ClientId: "you"}, "its own"},
		{"mutable session config", KindSession, nil, &ahptypes.SessionConfigChangedAction{Config: map[string]json.RawMessage{"mode": json.RawMessage(`"fast"`)}}, ""},
		{"fixed session config", KindSession, nil, &ahptypes.SessionConfigChangedAction{Config: map[string]json.RawMessage{"region": json.RawMessage(`"eu"`)}}, "not sessionMutable"},
		{"unknown session config", KindSession, nil, &ahptypes.SessionConfigChangedAction{Config: map[string]json.RawMessage{"x": json.RawMessage(`1`)}}, "unknown"},
		{"chat config falls back to session schema", KindChat, nil, &ahptypes.ChatConfigChangedAction{Config: map[string]json.RawMessage{"mode": json.RawMessage(`"fast"`)}}, ""},
		{"working directory inside", KindChat, nil, &ahptypes.ChatWorkingDirectorySetAction{Directory: "file:///work"}, ""},
		{"working directory outside", KindChat, nil, &ahptypes.ChatWorkingDirectorySetAction{Directory: "file:///etc"}, "session's working directories"},
		{"pending without id", KindChat, nil, &ahptypes.ChatPendingMessageSetAction{Kind: ahptypes.PendingMessageKindQueued, Message: userMessage("x")}, "id is required"},
		{"pending bad kind", KindChat, nil, &ahptypes.ChatPendingMessageSetAction{Kind: "later", Id: "p", Message: userMessage("x")}, "unknown pending message kind"},
		{"remove missing pending", KindChat, nil, &ahptypes.ChatPendingMessageRemovedAction{Kind: ahptypes.PendingMessageKindQueued, Id: "p"}, "no queued pending message"},
		{"delivered steering edit", KindChat, func(e *Env) { e.Delivered = map[string][]byte{"s": []byte(`{}`)} }, &ahptypes.ChatPendingMessageSetAction{Kind: ahptypes.PendingMessageKindSteering, Id: "s", Message: userMessage("x")}, "already delivered"},
		{"answer without request", KindChat, nil, &ahptypes.ChatInputCompletedAction{RequestId: "r", Response: ahptypes.ChatInputResponseKindCancel}, "no open input request"},
		{"truncate unknown turn", KindChat, nil, &ahptypes.ChatTruncatedAction{TurnId: ptr("t9")}, "not found"},
		{"truncate all", KindChat, nil, &ahptypes.ChatTruncatedAction{}, ""},
		{"root config without schema", KindRoot, func(e *Env) { e.Root = &ahptypes.RootState{} }, &ahptypes.RootConfigChangedAction{Config: map[string]json.RawMessage{"x": json.RawMessage(`1`)}}, "no root configuration"},
	}
	for _, tc := range cases {
		e := env()
		if tc.env != nil {
			tc.env(&e)
		}
		got := Validate(tc.kind, e, must(t, tc.action))
		switch {
		case tc.reason == "" && got != "":
			t.Errorf("%s: rejected with %q", tc.name, got)
		case tc.reason != "" && !strings.Contains(got, tc.reason):
			t.Errorf("%s: reason %q does not mention %q", tc.name, got, tc.reason)
		}
	}
}

// setRunning moves tool call tc1 of the active turn to running. A non-empty
// clientID makes that client the tool's contributor.
func setRunning(c *ahptypes.ChatState, clientID string) {
	running := &ahptypes.ToolCallRunningState{Status: ahptypes.ToolCallStatusRunning, ToolCallId: "tc1"}
	if clientID != "" {
		running.Contributor = &ahptypes.ToolCallContributor{Value: &ahptypes.ToolCallClientContributor{
			Kind: ahptypes.ToolCallContributorKindClient, ClientId: clientID,
		}}
	}
	c.ActiveTurn.ResponseParts[0].Value.(*ahptypes.ToolCallResponsePart).ToolCall = ahptypes.ToolCallState{Value: running}
}
