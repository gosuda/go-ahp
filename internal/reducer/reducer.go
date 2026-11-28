// Package reducer applies AHP actions to root, session, and chat state and
// validates client-dispatched actions before the host accepts them.
//
// State transitions are delegated to the pure reducers of the official Go
// client (github.com/microsoft/agent-host-protocol/clients/go/ahp), which are
// fixture-tested upstream against the shared cross-language reducer cases.
// The host therefore computes exactly the state that every conforming client
// computes from the same action stream. This package adds what only a host
// needs: channel kinds, the client-dispatchable table, validation rules from
// the specification, guards against inputs that make the upstream reducers
// panic, and normalization of required arrays.
package reducer

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"time"

	"github.com/microsoft/agent-host-protocol/clients/go/ahp"
	"github.com/microsoft/agent-host-protocol/clients/go/ahptypes"
)

// Kind is the type of a channel, derived from its URI scheme.
type Kind int

// Channel kinds the host serves.
const (
	KindUnknown Kind = iota
	KindRoot
	KindSession
	KindChat
)

func (k Kind) String() string {
	switch k {
	case KindRoot:
		return "root"
	case KindSession:
		return "session"
	case KindChat:
		return "chat"
	}
	return "unknown"
}

const (
	sessionPrefix = "ahp-session:/"
	chatPrefix    = "ahp-chat:/"
)

// KindOf classifies a channel URI. It returns KindUnknown for schemes the
// host does not serve and for session or chat URIs without an identifier.
func KindOf(uri ahptypes.URI) Kind {
	switch {
	case uri == ahptypes.RootResourceURI:
		return KindRoot
	case strings.HasPrefix(uri, sessionPrefix) && validID(uri[len(sessionPrefix):]):
		return KindSession
	case strings.HasPrefix(uri, chatPrefix) && validID(uri[len(chatPrefix):]):
		return KindChat
	}
	return KindUnknown
}

func validID(id string) bool {
	if id == "" || len(id) > 512 {
		return false
	}
	for _, r := range id {
		if r <= ' ' || r == 0x7f {
			return false
		}
	}
	return true
}

// Outcome is the result of applying an action.
type Outcome = ahp.ReduceOutcome

// Outcomes re-exported from the upstream reducers.
const (
	Applied    = ahp.ReduceOutcomeApplied
	NoOp       = ahp.ReduceOutcomeNoOp
	OutOfScope = ahp.ReduceOutcomeOutOfScope
)

// maxDurationMillis keeps producer-supplied durations inside the range that
// the upstream reducer can add to a timestamp without overflowing
// time.Duration (about 292 years).
const maxDurationMillis = int64(1<<63-1) / int64(time.Millisecond)

// CheckSafe reports inputs that would make the upstream reducers panic or
// corrupt state: unparsable turn timestamps and out-of-range durations. The
// host applies it to every action, client or server, before reducing.
func CheckSafe(a ahptypes.StateAction) error {
	switch v := a.Value.(type) {
	case nil:
		return fmt.Errorf("action is empty")
	case *ahptypes.ChatTurnStartedAction:
		if _, err := time.Parse(time.RFC3339Nano, v.StartedAt); err != nil {
			return fmt.Errorf("startedAt is not an ISO 8601 timestamp")
		}
	case *ahptypes.ChatTurnCompleteAction:
		return checkDuration(v.Duration)
	case *ahptypes.ChatTurnCancelledAction:
		return checkDuration(v.Duration)
	case *ahptypes.ChatErrorAction:
		return checkDuration(v.Duration)
	case *ahptypes.ChatTurnsLoadedAction:
		for _, t := range v.Turns {
			if t.StartedAt != nil {
				if _, err := time.Parse(time.RFC3339Nano, *t.StartedAt); err != nil {
					return fmt.Errorf("turn %s has an invalid startedAt", t.Id)
				}
			}
		}
	}
	return nil
}

func checkDuration(ms int64) error {
	if ms > maxDurationMillis {
		return fmt.Errorf("duration %d ms is out of range", ms)
	}
	return nil
}

// ApplyRoot applies a to s in place.
func ApplyRoot(s *ahptypes.RootState, a ahptypes.StateAction) (out Outcome, err error) {
	defer recoverInto(&err)
	out = ahp.ApplyActionToRoot(s, a)
	NormalizeRoot(s)
	return out, nil
}

// ApplySession applies a to s in place.
func ApplySession(s *ahptypes.SessionState, a ahptypes.StateAction) (out Outcome, err error) {
	defer recoverInto(&err)
	out = ahp.ApplyActionToSession(s, a)
	NormalizeSession(s)
	return out, nil
}

// ApplyChat applies a to s in place.
func ApplyChat(s *ahptypes.ChatState, a ahptypes.StateAction) (out Outcome, err error) {
	defer recoverInto(&err)
	out = ahp.ApplyActionToChat(s, a)
	NormalizeChat(s)
	return out, nil
}

func recoverInto(err *error) {
	if r := recover(); r != nil {
		*err = fmt.Errorf("reducer panic: %v", r)
	}
}

// NormalizeRoot replaces nil required arrays with empty ones, so the state
// encodes as the schema requires ([] rather than null).
func NormalizeRoot(s *ahptypes.RootState) {
	if s.Agents == nil {
		s.Agents = []ahptypes.AgentInfo{}
	}
	for i := range s.Agents {
		if s.Agents[i].Models == nil {
			s.Agents[i].Models = []ahptypes.SessionModelInfo{}
		}
	}
}

// NormalizeSession replaces nil required arrays with empty ones.
func NormalizeSession(s *ahptypes.SessionState) {
	if s.ActiveClients == nil {
		s.ActiveClients = []ahptypes.SessionActiveClient{}
	}
	for i := range s.ActiveClients {
		if s.ActiveClients[i].Tools == nil {
			s.ActiveClients[i].Tools = []ahptypes.ToolDefinition{}
		}
	}
	if s.Chats == nil {
		s.Chats = []ahptypes.ChatSummary{}
	}
}

// ActionOf wraps a pointer to an action struct, such as
// *ahptypes.ChatDeltaAction, in a StateAction. It fills an empty Type field.
// The result is a decoded copy of v.
func ActionOf(v any) (ahptypes.StateAction, error) {
	want, ok := typeByGo[reflect.TypeOf(v)]
	if !ok {
		return ahptypes.StateAction{}, fmt.Errorf("%T is not an action struct", v)
	}
	if f := reflect.ValueOf(v).Elem().FieldByName("Type"); f.String() == "" {
		f.SetString(string(want))
	}
	b, err := json.Marshal(v)
	if err != nil {
		return ahptypes.StateAction{}, err
	}
	var a ahptypes.StateAction
	err = json.Unmarshal(b, &a)
	return a, err
}

// NormalizeAction replaces nil required arrays inside an action with empty
// ones, so the encoded action and the state it produces match the schema.
func NormalizeAction(a ahptypes.StateAction) {
	switch v := a.Value.(type) {
	case *ahptypes.RootAgentsChangedAction:
		if v.Agents == nil {
			v.Agents = []ahptypes.AgentInfo{}
		}
		for i := range v.Agents {
			if v.Agents[i].Models == nil {
				v.Agents[i].Models = []ahptypes.SessionModelInfo{}
			}
		}
	case *ahptypes.SessionActiveClientSetAction:
		if v.ActiveClient.Tools == nil {
			v.ActiveClient.Tools = []ahptypes.ToolDefinition{}
		}
	case *ahptypes.ChatTurnsLoadedAction:
		if v.Turns == nil {
			v.Turns = []ahptypes.Turn{}
		}
		for i := range v.Turns {
			if v.Turns[i].ResponseParts == nil {
				v.Turns[i].ResponseParts = []ahptypes.ResponsePart{}
			}
		}
	}
}

// NormalizeChat replaces nil required arrays with empty ones.
func NormalizeChat(s *ahptypes.ChatState) {
	if s.Turns == nil {
		s.Turns = []ahptypes.Turn{}
	}
	for i := range s.Turns {
		if s.Turns[i].ResponseParts == nil {
			s.Turns[i].ResponseParts = []ahptypes.ResponsePart{}
		}
	}
	if s.ActiveTurn != nil && s.ActiveTurn.ResponseParts == nil {
		s.ActiveTurn.ResponseParts = []ahptypes.ResponsePart{}
	}
}
