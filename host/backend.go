package host

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/microsoft/agent-host-protocol/clients/go/ahptypes"
)

// ErrNotSupported is returned by [BaseBackend] for operations it does not
// implement.
var ErrNotSupported = errors.New("host: not supported by this backend")

// Backend runs the agents behind a host. The host owns protocol state; the
// backend reacts to accepted client actions and reports agent progress by
// dispatching server actions through [Host.Dispatch] or the [Turn] helpers.
//
// The host calls backend methods outside its lock on one goroutine per
// session, in the order the triggering actions were accepted. A method
// should return quickly and continue long-running work on its own
// goroutine; a slow method delays later calls for the same session but not
// for other sessions.
type Backend interface {
	// CreateSession prepares a new session. The host dispatches session/ready
	// when it returns nil and session/creationFailed when it returns an
	// error. ctx is cancelled when the session is disposed.
	CreateSession(ctx context.Context, s SessionInfo) error
	// DisposeSession releases a session. The session no longer exists in host
	// state when it is called.
	DisposeSession(ctx context.Context, session string)
	// StartTurn starts the agent on a turn. ctx is cancelled when the turn
	// ends for any reason, so a backend can tie its work for the turn to it.
	// A returned error ends the turn with chat/error.
	StartTurn(ctx context.Context, t *Turn) error
	// CancelTurn reports that a client cancelled the turn. The turn is
	// already over in host state.
	CancelTurn(ctx context.Context, t *Turn)
	// ConfirmToolCall reports the first accepted confirmation or denial of a
	// tool call. The tool call already moved to running or cancelled in host
	// state.
	ConfirmToolCall(ctx context.Context, t *Turn, c *ahptypes.ChatToolCallConfirmedAction)
	// AnswerInput reports that a client completed an input request.
	AnswerInput(ctx context.Context, t *Turn, a *ahptypes.ChatInputCompletedAction)
	// Steer hands a steering message to the agent during a turn. After the
	// agent consumes it, the backend dispatches chat/pendingMessageRemoved
	// with kind "steering" for the message id. The host never hands the same
	// message to the backend twice and rejects client edits or removals of a
	// message after handoff.
	Steer(ctx context.Context, t *Turn, m ahptypes.PendingMessage)
}

// ActionObserver is an optional interface for backends that want to see
// every accepted client action, including those without a dedicated Backend
// method, such as client tool results or configuration changes. The host
// calls it after the dedicated method, on the same per-session goroutine.
// Root channel actions are observed on a host-wide goroutine.
type ActionObserver interface {
	ObserveAction(ctx context.Context, e ActionEvent)
}

// ActionEvent is an accepted client action.
type ActionEvent struct {
	Channel   string
	ServerSeq int64
	Origin    ahptypes.ActionOrigin
	Action    ahptypes.StateAction
}

// SessionInfo describes a session that a client asked the host to create.
type SessionInfo struct {
	Session            string
	Provider           string
	WorkingDirectories []string
	Config             map[string]json.RawMessage
	// ClientID is the client that sent createSession.
	ClientID string
}

// BaseBackend implements [Backend] with no-op methods. Embed it to implement
// only the methods a backend needs. Its StartTurn returns ErrNotSupported.
type BaseBackend struct{}

func (BaseBackend) CreateSession(context.Context, SessionInfo) error { return nil }
func (BaseBackend) DisposeSession(context.Context, string)           {}
func (BaseBackend) StartTurn(context.Context, *Turn) error           { return ErrNotSupported }
func (BaseBackend) CancelTurn(context.Context, *Turn)                {}
func (BaseBackend) ConfirmToolCall(context.Context, *Turn, *ahptypes.ChatToolCallConfirmedAction) {
}
func (BaseBackend) AnswerInput(context.Context, *Turn, *ahptypes.ChatInputCompletedAction) {}
func (BaseBackend) Steer(context.Context, *Turn, ahptypes.PendingMessage)                  {}

// Turn is an active turn on a chat. Its methods dispatch the common server
// actions for the turn. They are safe for concurrent use and fail with an
// error after the turn ended.
type Turn struct {
	Session   string
	Chat      string
	ID        string
	StartedAt time.Time
	// Message is the user message that started the turn. It is a copy that
	// the backend may keep.
	Message ahptypes.Message

	h     *Host
	parts atomic.Uint64
}

// Dispatch dispatches a server action on the turn's chat channel.
func (t *Turn) Dispatch(a ahptypes.StateAction) error {
	_, err := t.h.Dispatch(t.Chat, a)
	return err
}

// NewPartID returns a response part id that is unique within the turn.
func (t *Turn) NewPartID() string {
	return fmt.Sprintf("%s.p%d", t.ID, t.parts.Add(1))
}

// StartMarkdown adds a markdown response part with initial content and
// returns its id for later [Turn.AppendMarkdown] calls.
func (t *Turn) StartMarkdown(content string) (string, error) {
	id := t.NewPartID()
	err := t.Dispatch(ahptypes.StateAction{Value: &ahptypes.ChatResponsePartAction{
		TurnId: t.ID,
		Part: ahptypes.ResponsePart{Value: &ahptypes.MarkdownResponsePart{
			Kind:    ahptypes.ResponsePartKindMarkdown,
			Id:      id,
			Content: content,
		}},
	}})
	return id, err
}

// AppendMarkdown appends text to a markdown response part with chat/delta.
func (t *Turn) AppendMarkdown(partID, text string) error {
	return t.Dispatch(ahptypes.StateAction{Value: &ahptypes.ChatDeltaAction{TurnId: t.ID, PartId: partID, Content: text}})
}

// Complete ends the turn successfully with chat/turnComplete.
func (t *Turn) Complete() error {
	return t.Dispatch(ahptypes.StateAction{Value: &ahptypes.ChatTurnCompleteAction{TurnId: t.ID, Duration: t.elapsed()}})
}

// Fail ends the turn with chat/error.
func (t *Turn) Fail(errorType, message string, resumable bool) error {
	part := ahptypes.ErrorResponsePart{
		Kind:  ahptypes.ResponsePartKindError,
		Error: ahptypes.ErrorInfo{ErrorType: errorType, Message: message},
	}
	if resumable {
		part.Resumable = &resumable
	}
	return t.Dispatch(ahptypes.StateAction{Value: &ahptypes.ChatErrorAction{TurnId: t.ID, Duration: t.elapsed(), Part: part}})
}

func (t *Turn) elapsed() int64 {
	ms := t.h.now().Sub(t.StartedAt).Milliseconds()
	if ms < 0 {
		return 0
	}
	return ms
}
