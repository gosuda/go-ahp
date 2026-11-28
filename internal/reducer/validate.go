package reducer

import (
	"bytes"
	"encoding/json"
	"fmt"
	"slices"

	"github.com/microsoft/agent-host-protocol/clients/go/ahptypes"
)

// Env is the state a client action is validated against.
type Env struct {
	// ClientID is the clientId of the dispatching connection.
	ClientID string
	Root     *ahptypes.RootState
	// Session is the target session, or for a chat action the owning session.
	Session *ahptypes.SessionState
	Chat    *ahptypes.ChatState
	// Delivered holds steering messages the host already handed to the
	// backend, keyed by pending-message id. Values are the encoded messages.
	Delivered map[string][]byte
}

// Validate checks a client-dispatched action addressed to a channel of the
// given kind. It returns "" when the host should accept the action and a
// human-readable rejection reason otherwise.
//
// The rules follow the "Server Validation of Client Actions" tables of the
// root, session, and chat channel specifications, plus the ownership rules
// for client-provided tools and active clients.
func Validate(kind Kind, env Env, a ahptypes.StateAction) string {
	t := TypeOf(a)
	if _, unknown := a.Value.(*ahptypes.StateActionUnknown); unknown || a.Value == nil {
		return fmt.Sprintf("unknown action type %q", t)
	}
	if !IsClientDispatchable(t) {
		return fmt.Sprintf("%s is not client-dispatchable", t)
	}
	if ScopeOf(t) != kind {
		return fmt.Sprintf("%s does not apply to %s channels", t, kind)
	}
	if err := CheckSafe(a); err != nil {
		return err.Error()
	}
	switch kind {
	case KindRoot:
		return validateRoot(env, a)
	case KindSession:
		return validateSession(env, a)
	case KindChat:
		return validateChat(env, a)
	}
	return "unsupported channel"
}

func validateRoot(env Env, a ahptypes.StateAction) string {
	switch v := a.Value.(type) {
	case *ahptypes.RootConfigChangedAction:
		if env.Root == nil || env.Root.Config == nil {
			return "the host has no root configuration"
		}
		for key := range v.Config {
			prop, ok := env.Root.Config.Schema.Properties[key]
			if !ok {
				return fmt.Sprintf("unknown root config property %q", key)
			}
			if prop.ReadOnly != nil && *prop.ReadOnly {
				return fmt.Sprintf("root config property %q is read-only", key)
			}
		}
	}
	return ""
}

func validateSession(env Env, a ahptypes.StateAction) string {
	s := env.Session
	switch v := a.Value.(type) {
	case *ahptypes.SessionActiveClientSetAction:
		if v.ActiveClient.ClientId != env.ClientID {
			return "a client can only set its own active-client entry"
		}
	case *ahptypes.SessionActiveClientRemovedAction:
		if v.ClientId != env.ClientID {
			return "a client can only remove its own active-client entry"
		}
	case *ahptypes.SessionConfigChangedAction:
		if s.Config == nil {
			return "the session has no configuration"
		}
		for key := range v.Config {
			prop, ok := s.Config.Schema.Properties[key]
			if !ok {
				return fmt.Sprintf("unknown session config property %q", key)
			}
			if prop.SessionMutable == nil || !*prop.SessionMutable {
				return fmt.Sprintf("session config property %q is not sessionMutable", key)
			}
		}
	}
	return ""
}

func validateChat(env Env, a ahptypes.StateAction) string {
	c := env.Chat
	switch v := a.Value.(type) {
	case *ahptypes.ChatTurnStartedAction:
		if env.Session != nil && env.Session.Lifecycle != ahptypes.SessionLifecycleReady {
			return fmt.Sprintf("session is %s, not ready", env.Session.Lifecycle)
		}
		if c.ActiveTurn != nil {
			return "a turn is already in progress"
		}
		if v.TurnId == "" {
			return "turnId is required"
		}
		if hasTurn(c, v.TurnId) {
			return fmt.Sprintf("turn %s already exists", v.TurnId)
		}
		if v.QueuedMessageId != nil && pendingIndex(c, *v.QueuedMessageId, "") < 0 {
			return fmt.Sprintf("no pending message %s", *v.QueuedMessageId)
		}
	case *ahptypes.ChatTurnCancelledAction:
		if c.ActiveTurn == nil || c.ActiveTurn.Id != v.TurnId {
			return "no active turn to cancel"
		}
	case *ahptypes.ChatTurnResumeAction:
		if c.ActiveTurn != nil {
			return "a turn is already in progress"
		}
		if len(c.Turns) == 0 {
			return "no errored turn to resume"
		}
		last := c.Turns[len(c.Turns)-1]
		if last.Id != v.TurnId || last.State != ahptypes.TurnStateError {
			return fmt.Sprintf("turn %s is not the latest errored turn", v.TurnId)
		}
		if !lastPartResumable(last) {
			return "the turn's final error is not resumable"
		}
	case *ahptypes.ChatToolCallConfirmedAction:
		tc, ok := FindToolCall(c, v.TurnId, v.ToolCallId)
		if !ok {
			return "tool call not found in the active turn"
		}
		if _, pending := tc.Value.(*ahptypes.ToolCallPendingConfirmationState); !pending {
			return "tool call not pending confirmation"
		}
	case *ahptypes.ChatToolCallResultConfirmedAction:
		tc, ok := FindToolCall(c, v.TurnId, v.ToolCallId)
		if !ok {
			return "tool call not found in the active turn"
		}
		if _, pending := tc.Value.(*ahptypes.ToolCallPendingResultConfirmationState); !pending {
			return "tool call result not pending confirmation"
		}
	case *ahptypes.ChatToolCallCompleteAction:
		return checkClientTool(c, env.ClientID, v.TurnId, v.ToolCallId)
	case *ahptypes.ChatToolCallContentChangedAction:
		return checkClientTool(c, env.ClientID, v.TurnId, v.ToolCallId)
	case *ahptypes.ChatWorkingDirectorySetAction:
		if env.Session != nil && !slices.Contains(env.Session.WorkingDirectories, v.Directory) {
			return "a chat working directory must be one of the session's working directories"
		}
	case *ahptypes.ChatPendingMessageSetAction:
		if v.Id == "" {
			return "pending message id is required"
		}
		if v.Kind != ahptypes.PendingMessageKindSteering && v.Kind != ahptypes.PendingMessageKindQueued {
			return fmt.Sprintf("unknown pending message kind %q", v.Kind)
		}
		if sent, ok := env.Delivered[v.Id]; ok {
			msg, _ := json.Marshal(v.Message)
			if v.Kind != ahptypes.PendingMessageKindSteering || !bytes.Equal(msg, sent) {
				return "steering message was already delivered to the agent and can no longer change"
			}
		}
	case *ahptypes.ChatPendingMessageRemovedAction:
		if pendingIndex(c, v.Id, v.Kind) < 0 {
			return fmt.Sprintf("no %s pending message %s", v.Kind, v.Id)
		}
		if _, ok := env.Delivered[v.Id]; ok {
			return "steering message was already delivered to the agent and can no longer be removed"
		}
	case *ahptypes.ChatConfigChangedAction:
		schema := effectiveChatSchema(env)
		if schema == nil {
			return "the chat has no configuration schema"
		}
		for key := range v.Config {
			prop, ok := schema.Properties[key]
			if !ok {
				return fmt.Sprintf("unknown chat config property %q", key)
			}
			if prop.ChatMutable == nil || !*prop.ChatMutable {
				return fmt.Sprintf("config property %q is not chatMutable", key)
			}
		}
	case *ahptypes.ChatInputAnswerChangedAction:
		req, ok := FindOpenInput(c, v.RequestId)
		if !ok {
			return fmt.Sprintf("no open input request %s", v.RequestId)
		}
		if len(req.Questions) > 0 && !slices.ContainsFunc(req.Questions, func(q ahptypes.ChatInputQuestion) bool { return questionID(q) == v.QuestionId }) {
			return fmt.Sprintf("input request %s has no question %s", v.RequestId, v.QuestionId)
		}
	case *ahptypes.ChatInputCompletedAction:
		req, ok := FindOpenInput(c, v.RequestId)
		if !ok {
			return fmt.Sprintf("no open input request %s", v.RequestId)
		}
		if v.Response == ahptypes.ChatInputResponseKindAccept {
			for _, q := range req.Questions {
				if !questionRequired(q) {
					continue
				}
				id := questionID(q)
				answer, ok := v.Answers[id]
				if !ok {
					answer, ok = req.Answers[id]
				}
				if !ok || !submitted(answer) {
					return fmt.Sprintf("required question %s has no submitted answer", id)
				}
			}
		}
	case *ahptypes.ChatTruncatedAction:
		if v.TurnId != nil && !hasTurn(c, *v.TurnId) {
			return fmt.Sprintf("turn %s not found", *v.TurnId)
		}
	}
	return ""
}

func effectiveChatSchema(env Env) *ahptypes.SessionConfigSchema {
	if env.Chat.Config != nil && env.Chat.Config.Schema != nil {
		return env.Chat.Config.Schema
	}
	if env.Session != nil && env.Session.Config != nil {
		return &env.Session.Config.Schema
	}
	return nil
}

func checkClientTool(c *ahptypes.ChatState, clientID, turnID, toolCallID string) string {
	tc, ok := FindToolCall(c, turnID, toolCallID)
	if !ok {
		return "tool call not found in the active turn"
	}
	running, ok := tc.Value.(*ahptypes.ToolCallRunningState)
	if !ok {
		return "tool call is not running"
	}
	if owner, ok := ClientOwner(running.Contributor); !ok || owner != clientID {
		return "tool call is not provided by this client"
	}
	return ""
}

// ClientOwner returns the clientId of a client tool contributor.
func ClientOwner(c *ahptypes.ToolCallContributor) (string, bool) {
	if c == nil {
		return "", false
	}
	if cc, ok := c.Value.(*ahptypes.ToolCallClientContributor); ok {
		return cc.ClientId, true
	}
	return "", false
}

// ToolCallID returns the id of any tool call state variant.
func ToolCallID(tc ahptypes.ToolCallState) string {
	switch v := tc.Value.(type) {
	case *ahptypes.ToolCallStreamingState:
		return v.ToolCallId
	case *ahptypes.ToolCallPendingConfirmationState:
		return v.ToolCallId
	case *ahptypes.ToolCallRunningState:
		return v.ToolCallId
	case *ahptypes.ToolCallAuthRequiredState:
		return v.ToolCallId
	case *ahptypes.ToolCallPendingResultConfirmationState:
		return v.ToolCallId
	case *ahptypes.ToolCallCompletedState:
		return v.ToolCallId
	case *ahptypes.ToolCallCancelledState:
		return v.ToolCallId
	}
	return ""
}

// FindToolCall finds a tool call in the chat's active turn.
func FindToolCall(c *ahptypes.ChatState, turnID, toolCallID string) (ahptypes.ToolCallState, bool) {
	if c.ActiveTurn == nil || c.ActiveTurn.Id != turnID {
		return ahptypes.ToolCallState{}, false
	}
	for _, p := range c.ActiveTurn.ResponseParts {
		if tc, ok := p.Value.(*ahptypes.ToolCallResponsePart); ok && ToolCallID(tc.ToolCall) == toolCallID {
			return tc.ToolCall, true
		}
	}
	return ahptypes.ToolCallState{}, false
}

// FindOpenInput finds an unanswered input request in the active turn.
func FindOpenInput(c *ahptypes.ChatState, requestID string) (ahptypes.ChatInputRequest, bool) {
	if c.ActiveTurn == nil {
		return ahptypes.ChatInputRequest{}, false
	}
	for _, p := range c.ActiveTurn.ResponseParts {
		if in, ok := p.Value.(*ahptypes.InputRequestResponsePart); ok && in.Response == nil && in.Request.Id == requestID {
			return in.Request, true
		}
	}
	return ahptypes.ChatInputRequest{}, false
}

func hasTurn(c *ahptypes.ChatState, id string) bool {
	return slices.ContainsFunc(c.Turns, func(t ahptypes.Turn) bool { return t.Id == id })
}

// pendingIndex returns the index of the pending message with id and, when
// kind is set, the same effective kind (absent means queued).
func pendingIndex(c *ahptypes.ChatState, id string, kind ahptypes.PendingMessageKind) int {
	return slices.IndexFunc(c.QueuedMessages, func(m ahptypes.PendingMessage) bool {
		return m.Id == id && (kind == "" || EffectiveKind(m) == kind)
	})
}

// EffectiveKind returns a pending message's kind, where absent means queued.
func EffectiveKind(m ahptypes.PendingMessage) ahptypes.PendingMessageKind {
	if m.Kind == nil {
		return ahptypes.PendingMessageKindQueued
	}
	return *m.Kind
}

func lastPartResumable(t ahptypes.Turn) bool {
	if len(t.ResponseParts) == 0 {
		return false
	}
	e, ok := t.ResponseParts[len(t.ResponseParts)-1].Value.(*ahptypes.ErrorResponsePart)
	return ok && e.Resumable != nil && *e.Resumable
}

func questionID(q ahptypes.ChatInputQuestion) string {
	switch v := q.Value.(type) {
	case *ahptypes.ChatInputTextQuestion:
		return v.Id
	case *ahptypes.ChatInputNumberQuestion:
		return v.Id
	case *ahptypes.ChatInputBooleanQuestion:
		return v.Id
	case *ahptypes.ChatInputSingleSelectQuestion:
		return v.Id
	case *ahptypes.ChatInputMultiSelectQuestion:
		return v.Id
	}
	return ""
}

func questionRequired(q ahptypes.ChatInputQuestion) bool {
	var r *bool
	switch v := q.Value.(type) {
	case *ahptypes.ChatInputTextQuestion:
		r = v.Required
	case *ahptypes.ChatInputNumberQuestion:
		r = v.Required
	case *ahptypes.ChatInputBooleanQuestion:
		r = v.Required
	case *ahptypes.ChatInputSingleSelectQuestion:
		r = v.Required
	case *ahptypes.ChatInputMultiSelectQuestion:
		r = v.Required
	}
	return r != nil && *r
}

func submitted(a ahptypes.ChatInputAnswer) bool {
	v, ok := a.Value.(*ahptypes.ChatInputAnswered)
	return ok && v.State == ahptypes.ChatInputAnswerStateSubmitted
}
