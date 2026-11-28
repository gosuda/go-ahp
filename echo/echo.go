// Package echo is an in-memory [host.Backend] that repeats the user's
// message back. It exists to exercise a host end to end without a real
// agent: it streams markdown, asks for tool confirmation, requests input,
// fails on request, and consumes steering messages.
//
// Message commands:
//
//	/tool <text>  run an "echo" tool call that needs confirmation
//	/ask          ask the user a question and echo the answer
//	/fail         end the turn with a resumable error
//	anything else is streamed back word by word
package echo

import (
	"context"
	"strings"
	"sync"
	"time"

	"github.com/gosuda/go-ahp/host"
	"github.com/microsoft/agent-host-protocol/clients/go/ahptypes"
)

// Provider is the agent provider id of the echo backend.
const Provider = "echo"

// Agent returns the root-state description of the echo agent.
func Agent() ahptypes.AgentInfo {
	return ahptypes.AgentInfo{
		Provider:     Provider,
		DisplayName:  "Echo",
		Description:  "Repeats your message back. For testing AHP clients.",
		Models:       []ahptypes.SessionModelInfo{},
		Capabilities: &ahptypes.AgentCapabilities{MultipleChats: &ahptypes.MultipleChatsCapability{}},
	}
}

// Backend is the echo backend. The zero value is not ready; use [New].
type Backend struct {
	// Delay is the pause between streamed words.
	Delay time.Duration

	mu    sync.Mutex
	turns map[string]*turn
}

type turn struct {
	confirm chan *ahptypes.ChatToolCallConfirmedAction
	answer  chan *ahptypes.ChatInputCompletedAction
}

// New returns an echo backend that streams words with a short delay.
func New() *Backend {
	return &Backend{Delay: 20 * time.Millisecond, turns: map[string]*turn{}}
}

func key(t *host.Turn) string { return t.Chat + "\x00" + t.ID }

func (b *Backend) lookup(t *host.Turn) *turn {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.turns[key(t)]
}

// CreateSession implements [host.Backend].
func (b *Backend) CreateSession(context.Context, host.SessionInfo) error { return nil }

// DisposeSession implements [host.Backend].
func (b *Backend) DisposeSession(context.Context, string) {}

// StartTurn implements [host.Backend].
func (b *Backend) StartTurn(ctx context.Context, t *host.Turn) error {
	st := &turn{
		confirm: make(chan *ahptypes.ChatToolCallConfirmedAction, 1),
		answer:  make(chan *ahptypes.ChatInputCompletedAction, 1),
	}
	b.mu.Lock()
	b.turns[key(t)] = st
	b.mu.Unlock()
	go func() {
		defer func() {
			b.mu.Lock()
			delete(b.turns, key(t))
			b.mu.Unlock()
		}()
		b.run(ctx, t, st)
	}()
	return nil
}

func (b *Backend) run(ctx context.Context, t *host.Turn, st *turn) {
	text := strings.TrimSpace(t.Message.Text)
	cmd, rest, _ := strings.Cut(text, " ")
	switch cmd {
	case "/tool":
		if !b.runTool(ctx, t, st, rest) {
			return
		}
	case "/ask":
		if !b.runAsk(ctx, t, st) {
			return
		}
	case "/fail":
		_ = t.Fail("echoError", "The echo agent failed because you asked it to.", true)
		return
	default:
		if !b.stream(ctx, t, "You said: "+text) {
			return
		}
	}
	_ = t.Complete()
}

// stream sends text as one markdown part, one word per delta.
func (b *Backend) stream(ctx context.Context, t *host.Turn, text string) bool {
	id, err := t.StartMarkdown("")
	if err != nil {
		return false
	}
	for i, w := range strings.Fields(text) {
		if b.Delay > 0 {
			select {
			case <-ctx.Done():
				return false
			case <-time.After(b.Delay):
			}
		}
		if i > 0 {
			w = " " + w
		}
		if t.AppendMarkdown(id, w) != nil {
			return false
		}
	}
	return ctx.Err() == nil
}

func (b *Backend) runTool(ctx context.Context, t *host.Turn, st *turn, arg string) bool {
	id := t.NewPartID()
	invocation := "Echo " + quote(arg)
	if t.Dispatch(ahptypes.StateAction{Value: &ahptypes.ChatToolCallStartAction{
		TurnId: t.ID, ToolCallId: id, ToolName: "echo", DisplayName: "Echo",
	}}) != nil {
		return false
	}
	if t.Dispatch(ahptypes.StateAction{Value: &ahptypes.ChatToolCallReadyAction{
		TurnId: t.ID, ToolCallId: id, InvocationMessage: ahptypes.StringOrMarkdown{Plain: &invocation},
	}}) != nil {
		return false
	}
	var c *ahptypes.ChatToolCallConfirmedAction
	select {
	case <-ctx.Done():
		return false
	case c = <-st.confirm:
	}
	if !c.Approved {
		return b.stream(ctx, t, "The tool call was denied.")
	}
	done := "Echoed " + quote(arg)
	if t.Dispatch(ahptypes.StateAction{Value: &ahptypes.ChatToolCallCompleteAction{
		TurnId: t.ID, ToolCallId: id,
		Result: ahptypes.ToolCallResult{
			Success:          true,
			PastTenseMessage: ahptypes.StringOrMarkdown{Plain: &done},
			Content: []ahptypes.ToolResultContent{{Value: &ahptypes.ToolResultTextContent{
				Type: ahptypes.ToolResultContentTypeText, Text: arg,
			}}},
		},
	}}) != nil {
		return false
	}
	return b.stream(ctx, t, "The tool returned: "+arg)
}

func (b *Backend) runAsk(ctx context.Context, t *host.Turn, st *turn) bool {
	required := true
	reqID := t.NewPartID()
	question := "What should I echo?"
	if t.Dispatch(ahptypes.StateAction{Value: &ahptypes.ChatInputRequestedAction{Request: ahptypes.ChatInputRequest{
		Id:      reqID,
		Message: &question,
		Questions: []ahptypes.ChatInputQuestion{{Value: &ahptypes.ChatInputTextQuestion{
			Id: "text", Message: question, Required: &required, Kind: ahptypes.ChatInputQuestionKindText,
		}}},
	}}}) != nil {
		return false
	}
	var a *ahptypes.ChatInputCompletedAction
	select {
	case <-ctx.Done():
		return false
	case a = <-st.answer:
	}
	if a.Response != ahptypes.ChatInputResponseKindAccept {
		return b.stream(ctx, t, "You did not answer.")
	}
	answer := ""
	if ans, ok := a.Answers["text"].Value.(*ahptypes.ChatInputAnswered); ok {
		if v, ok := ans.Value.Value.(*ahptypes.ChatInputTextAnswerValue); ok {
			answer = v.Value
		}
	}
	return b.stream(ctx, t, "You answered: "+answer)
}

// CancelTurn implements [host.Backend]. The turn context is already
// cancelled, which stops the turn's goroutine.
func (b *Backend) CancelTurn(context.Context, *host.Turn) {}

// ConfirmToolCall implements [host.Backend].
func (b *Backend) ConfirmToolCall(_ context.Context, t *host.Turn, c *ahptypes.ChatToolCallConfirmedAction) {
	if st := b.lookup(t); st != nil {
		select {
		case st.confirm <- c:
		default:
		}
	}
}

// AnswerInput implements [host.Backend].
func (b *Backend) AnswerInput(_ context.Context, t *host.Turn, a *ahptypes.ChatInputCompletedAction) {
	if st := b.lookup(t); st != nil {
		select {
		case st.answer <- a:
		default:
		}
	}
}

// Steer implements [host.Backend]. The echo agent consumes steering at once
// and notes it in a new markdown part.
func (b *Backend) Steer(_ context.Context, t *host.Turn, m ahptypes.PendingMessage) {
	if t.Dispatch(ahptypes.StateAction{Value: &ahptypes.ChatPendingMessageRemovedAction{
		Kind: ahptypes.PendingMessageKindSteering, Id: m.Id,
	}}) != nil {
		return
	}
	_, _ = t.StartMarkdown("(steering received: " + m.Message.Text + ") ")
}

func quote(s string) string { return "\"" + s + "\"" }
