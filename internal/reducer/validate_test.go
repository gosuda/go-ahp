package reducer

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/microsoft/agent-host-protocol/clients/go/ahptypes"
)

func check(t *testing.T, name string, got, want string) {
	t.Helper()
	switch {
	case want == "" && got != "":
		t.Errorf("%s: rejected with %q", name, got)
	case want != "" && !strings.Contains(got, want):
		t.Errorf("%s: reason %q does not mention %q", name, got, want)
	}
}

func toolPart(state ahptypes.ToolCallState) ahptypes.ResponsePart {
	return ahptypes.ResponsePart{Value: &ahptypes.ToolCallResponsePart{
		Kind: ahptypes.ResponsePartKindToolCall, ToolCall: state,
	}}
}

func TestValidateResume(t *testing.T) {
	errored := func(resumable *bool) *ahptypes.ChatState {
		return &ahptypes.ChatState{Turns: []ahptypes.Turn{
			{Id: "t0", State: ahptypes.TurnStateComplete},
			{Id: "t1", State: ahptypes.TurnStateError, ResponseParts: []ahptypes.ResponsePart{{Value: &ahptypes.ErrorResponsePart{
				Kind: ahptypes.ResponsePartKindError, Resumable: resumable,
			}}}},
		}}
	}
	resume := func(id string) ahptypes.StateAction { return must(t, &ahptypes.ChatTurnResumeAction{TurnId: id}) }
	check(t, "resumable", Validate(KindChat, Env{Chat: errored(ptr(true))}, resume("t1")), "")
	check(t, "not resumable", Validate(KindChat, Env{Chat: errored(ptr(false))}, resume("t1")), "not resumable")
	check(t, "resumable unset", Validate(KindChat, Env{Chat: errored(nil)}, resume("t1")), "not resumable")
	check(t, "older turn", Validate(KindChat, Env{Chat: errored(ptr(true))}, resume("t0")), "not the latest errored turn")
	check(t, "no turns", Validate(KindChat, Env{Chat: &ahptypes.ChatState{}}, resume("t1")), "no errored turn")
	active := errored(ptr(true))
	active.ActiveTurn = &ahptypes.ActiveTurn{Id: "t2"}
	check(t, "during a turn", Validate(KindChat, Env{Chat: active}, resume("t1")), "already in progress")
	empty := &ahptypes.ChatState{Turns: []ahptypes.Turn{{Id: "t1", State: ahptypes.TurnStateError}}}
	check(t, "no parts", Validate(KindChat, Env{Chat: empty}, resume("t1")), "not resumable")
}

func TestValidateToolCalls(t *testing.T) {
	chat := &ahptypes.ChatState{ActiveTurn: &ahptypes.ActiveTurn{Id: "t1", ResponseParts: []ahptypes.ResponsePart{
		toolPart(ahptypes.ToolCallState{Value: &ahptypes.ToolCallStreamingState{Status: ahptypes.ToolCallStatusStreaming, ToolCallId: "streaming"}}),
		toolPart(ahptypes.ToolCallState{Value: &ahptypes.ToolCallAuthRequiredState{Status: ahptypes.ToolCallStatusAuthRequired, ToolCallId: "auth"}}),
		toolPart(ahptypes.ToolCallState{Value: &ahptypes.ToolCallPendingResultConfirmationState{Status: ahptypes.ToolCallStatusPendingResultConfirmation, ToolCallId: "result"}}),
		toolPart(ahptypes.ToolCallState{Value: &ahptypes.ToolCallCompletedState{Status: ahptypes.ToolCallStatusCompleted, ToolCallId: "done"}}),
		toolPart(ahptypes.ToolCallState{Value: &ahptypes.ToolCallCancelledState{Status: ahptypes.ToolCallStatusCancelled, ToolCallId: "cancelled"}}),
	}}}
	for _, id := range []string{"streaming", "auth", "result", "done", "cancelled"} {
		if _, ok := FindToolCall(chat, "t1", id); !ok {
			t.Errorf("FindToolCall did not find %s", id)
		}
	}
	if _, ok := FindToolCall(chat, "other", "done"); ok {
		t.Error("FindToolCall matched a tool call of another turn")
	}
	if ToolCallID(ahptypes.ToolCallState{}) != "" {
		t.Error("ToolCallID of an empty state is not empty")
	}
	env := Env{ClientID: "me", Chat: chat}
	result := func(id string) ahptypes.StateAction {
		return must(t, &ahptypes.ChatToolCallResultConfirmedAction{TurnId: "t1", ToolCallId: id, Approved: true})
	}
	check(t, "result pending", Validate(KindChat, env, result("result")), "")
	check(t, "result not pending", Validate(KindChat, env, result("done")), "not pending confirmation")
	check(t, "result unknown", Validate(KindChat, env, result("nope")), "not found")
	content := must(t, &ahptypes.ChatToolCallContentChangedAction{TurnId: "t1", ToolCallId: "streaming"})
	check(t, "content of a server tool", Validate(KindChat, env, content), "not running")
	confirm := must(t, &ahptypes.ChatToolCallConfirmedAction{TurnId: "t1", ToolCallId: "done", Approved: true})
	check(t, "confirm a finished tool", Validate(KindChat, env, confirm), "not pending confirmation")
	if owner, ok := ClientOwner(&ahptypes.ToolCallContributor{}); ok || owner != "" {
		t.Error("ClientOwner accepted a contributor that is not a client")
	}
}

func TestValidatePendingMessages(t *testing.T) {
	steering := ahptypes.PendingMessageKindSteering
	chat := &ahptypes.ChatState{QueuedMessages: []ahptypes.PendingMessage{
		{Id: "q", Message: userMessage("later")},
		{Id: "s", Kind: &steering, Message: userMessage("faster")},
	}}
	sent, _ := json.Marshal(userMessage("faster"))
	env := Env{Chat: chat, Delivered: map[string][]byte{"s": sent}}

	if EffectiveKind(chat.QueuedMessages[0]) != ahptypes.PendingMessageKindQueued || EffectiveKind(chat.QueuedMessages[1]) != steering {
		t.Fatal("EffectiveKind is wrong")
	}
	remove := func(kind ahptypes.PendingMessageKind, id string) ahptypes.StateAction {
		return must(t, &ahptypes.ChatPendingMessageRemovedAction{Kind: kind, Id: id})
	}
	check(t, "remove queued without kind", Validate(KindChat, env, remove(ahptypes.PendingMessageKindQueued, "q")), "")
	check(t, "remove with the wrong kind", Validate(KindChat, env, remove(steering, "q")), "no steering pending message")
	check(t, "remove delivered steering", Validate(KindChat, env, remove(steering, "s")), "already delivered")

	set := func(kind ahptypes.PendingMessageKind, text string) ahptypes.StateAction {
		return must(t, &ahptypes.ChatPendingMessageSetAction{Kind: kind, Id: "s", Message: userMessage(text)})
	}
	check(t, "same delivered steering", Validate(KindChat, env, set(steering, "faster")), "")
	check(t, "changed delivered steering", Validate(KindChat, env, set(steering, "slower")), "already delivered")
	check(t, "delivered steering turned queued", Validate(KindChat, env, set(ahptypes.PendingMessageKindQueued, "faster")), "already delivered")

	idle := Env{Chat: chat, Session: &ahptypes.SessionState{Lifecycle: ahptypes.SessionLifecycleReady}}
	start := must(t, &ahptypes.ChatTurnStartedAction{TurnId: "t", StartedAt: stamp(), Message: userMessage("later"), QueuedMessageId: ptr("q")})
	check(t, "start a queued message", Validate(KindChat, idle, start), "")
	check(t, "turn without id", Validate(KindChat, idle, must(t, &ahptypes.ChatTurnStartedAction{StartedAt: stamp(), Message: userMessage("x")})), "turnId is required")
}

func TestValidateConfig(t *testing.T) {
	root := &ahptypes.RootState{Config: &ahptypes.RootConfigState{Schema: ahptypes.ConfigSchema{Type: "object", Properties: map[string]ahptypes.ConfigPropertySchema{
		"theme":   {Type: "string", Title: "Theme"},
		"version": {Type: "string", Title: "Version", ReadOnly: ptr(true)},
	}}}}
	rootSet := func(key string) ahptypes.StateAction {
		return must(t, &ahptypes.RootConfigChangedAction{Config: map[string]json.RawMessage{key: json.RawMessage(`"x"`)}})
	}
	check(t, "writable root property", Validate(KindRoot, Env{Root: root}, rootSet("theme")), "")
	check(t, "read-only root property", Validate(KindRoot, Env{Root: root}, rootSet("version")), "read-only")
	check(t, "unknown root property", Validate(KindRoot, Env{Root: root}, rootSet("nope")), "unknown root config property")

	chatSchema := &ahptypes.SessionConfigSchema{Type: "object", Properties: map[string]ahptypes.SessionConfigPropertySchema{
		"model": {Type: "string", Title: "Model", ChatMutable: ptr(true)},
		"fixed": {Type: "string", Title: "Fixed"},
	}}
	chatSet := func(key string) ahptypes.StateAction {
		return must(t, &ahptypes.ChatConfigChangedAction{Config: map[string]json.RawMessage{key: json.RawMessage(`"x"`)}})
	}
	own := Env{Chat: &ahptypes.ChatState{Config: &ahptypes.ChatConfigState{Schema: chatSchema}}}
	check(t, "chat schema, mutable", Validate(KindChat, own, chatSet("model")), "")
	check(t, "chat schema, fixed", Validate(KindChat, own, chatSet("fixed")), "not chatMutable")
	check(t, "chat schema, unknown", Validate(KindChat, own, chatSet("nope")), "unknown chat config property")
	check(t, "no schema", Validate(KindChat, Env{Chat: &ahptypes.ChatState{}}, chatSet("model")), "no configuration schema")
	session := Env{Session: &ahptypes.SessionState{}}
	check(t, "session without config", Validate(KindSession, session, must(t, &ahptypes.SessionConfigChangedAction{
		Config: map[string]json.RawMessage{"x": json.RawMessage(`1`)},
	})), "no configuration")
}

func TestValidateInput(t *testing.T) {
	required := ptr(true)
	questions := []ahptypes.ChatInputQuestion{
		{Value: &ahptypes.ChatInputTextQuestion{Id: "text", Kind: ahptypes.ChatInputQuestionKindText, Required: required}},
		{Value: &ahptypes.ChatInputNumberQuestion{Id: "number", Kind: ahptypes.ChatInputQuestionKindNumber, Required: required}},
		{Value: &ahptypes.ChatInputBooleanQuestion{Id: "bool", Kind: ahptypes.ChatInputQuestionKindBoolean, Required: required}},
		{Value: &ahptypes.ChatInputSingleSelectQuestion{Id: "one", Kind: ahptypes.ChatInputQuestionKindSingleSelect, Required: required}},
		{Value: &ahptypes.ChatInputMultiSelectQuestion{Id: "many", Kind: ahptypes.ChatInputQuestionKindMultiSelect}},
	}
	answered := ahptypes.ChatInputAnswer{Value: &ahptypes.ChatInputAnswered{
		State: ahptypes.ChatInputAnswerStateSubmitted,
		Value: ahptypes.ChatInputAnswerValue{Value: &ahptypes.ChatInputTextAnswerValue{Kind: ahptypes.ChatInputAnswerValueKindText, Value: "x"}},
	}}
	skipped := ahptypes.ChatInputAnswer{Value: &ahptypes.ChatInputSkipped{State: ahptypes.ChatInputAnswerStateSkipped}}
	request := ahptypes.ChatInputRequest{Id: "r", Questions: questions, Answers: map[string]ahptypes.ChatInputAnswer{"text": answered}}
	answeredResponse := ahptypes.ChatInputResponseKindAccept
	chat := &ahptypes.ChatState{ActiveTurn: &ahptypes.ActiveTurn{Id: "t1", ResponseParts: []ahptypes.ResponsePart{
		{Value: &ahptypes.InputRequestResponsePart{Kind: ahptypes.ResponsePartKindInputRequest, Request: request}},
		{Value: &ahptypes.InputRequestResponsePart{Kind: ahptypes.ResponsePartKindInputRequest, Request: ahptypes.ChatInputRequest{Id: "closed"}, Response: &answeredResponse}},
	}}}
	env := Env{Chat: chat}

	change := func(question string) ahptypes.StateAction {
		return must(t, &ahptypes.ChatInputAnswerChangedAction{RequestId: "r", QuestionId: question, Answer: &answered})
	}
	for _, q := range []string{"text", "number", "bool", "one", "many"} {
		check(t, "change "+q, Validate(KindChat, env, change(q)), "")
	}
	check(t, "change unknown question", Validate(KindChat, env, change("nope")), "has no question")
	closed := must(t, &ahptypes.ChatInputAnswerChangedAction{RequestId: "closed", QuestionId: "text"})
	check(t, "change a closed request", Validate(KindChat, env, closed), "no open input request")

	complete := func(answers map[string]ahptypes.ChatInputAnswer) ahptypes.StateAction {
		return must(t, &ahptypes.ChatInputCompletedAction{RequestId: "r", Response: ahptypes.ChatInputResponseKindAccept, Answers: answers})
	}
	all := map[string]ahptypes.ChatInputAnswer{"number": answered, "bool": answered, "one": answered}
	check(t, "complete with every required answer", Validate(KindChat, env, complete(all)), "")
	check(t, "complete with a missing answer", Validate(KindChat, env, complete(map[string]ahptypes.ChatInputAnswer{"number": answered, "bool": answered})), "required question one")
	check(t, "complete with a skipped answer", Validate(KindChat, env, complete(map[string]ahptypes.ChatInputAnswer{"number": answered, "bool": answered, "one": skipped})), "required question one")
	decline := must(t, &ahptypes.ChatInputCompletedAction{RequestId: "r", Response: ahptypes.ChatInputResponseKindDecline})
	check(t, "decline without answers", Validate(KindChat, env, decline), "")
	if questionID(ahptypes.ChatInputQuestion{}) != "" || questionRequired(ahptypes.ChatInputQuestion{}) {
		t.Error("an empty question has an id or is required")
	}
}

func TestNormalizeActions(t *testing.T) {
	agents := must(t, &ahptypes.RootAgentsChangedAction{Agents: []ahptypes.AgentInfo{{Provider: "p"}}})
	agents.Value.(*ahptypes.RootAgentsChangedAction).Agents[0].Models = nil
	NormalizeAction(agents)
	if agents.Value.(*ahptypes.RootAgentsChangedAction).Agents[0].Models == nil {
		t.Error("agent models left nil")
	}
	noAgents := ahptypes.StateAction{Value: &ahptypes.RootAgentsChangedAction{}}
	NormalizeAction(noAgents)
	if noAgents.Value.(*ahptypes.RootAgentsChangedAction).Agents == nil {
		t.Error("agents left nil")
	}
	loaded := ahptypes.StateAction{Value: &ahptypes.ChatTurnsLoadedAction{Turns: []ahptypes.Turn{{Id: "t"}}}}
	NormalizeAction(loaded)
	if loaded.Value.(*ahptypes.ChatTurnsLoadedAction).Turns[0].ResponseParts == nil {
		t.Error("loaded turn parts left nil")
	}
	none := ahptypes.StateAction{Value: &ahptypes.ChatTurnsLoadedAction{}}
	NormalizeAction(none)
	if none.Value.(*ahptypes.ChatTurnsLoadedAction).Turns == nil {
		t.Error("loaded turns left nil")
	}

	s := &ahptypes.SessionState{ActiveClients: []ahptypes.SessionActiveClient{{ClientId: "c"}}}
	NormalizeSession(s)
	if s.ActiveClients[0].Tools == nil || s.Chats == nil {
		t.Error("session arrays left nil")
	}
	c := &ahptypes.ChatState{Turns: []ahptypes.Turn{{Id: "t"}}, ActiveTurn: &ahptypes.ActiveTurn{Id: "a"}}
	NormalizeChat(c)
	if c.Turns[0].ResponseParts == nil || c.ActiveTurn.ResponseParts == nil {
		t.Error("chat arrays left nil")
	}
	if KindUnknown.String() != "unknown" || KindRoot.String() != "root" || KindSession.String() != "session" {
		t.Error("Kind.String is wrong")
	}
}
