package host

import (
	"bytes"
	"encoding/json"
	"time"

	"github.com/gosuda/go-ahp/jsonrpc"
	"github.com/microsoft/agent-host-protocol/clients/go/ahptypes"
)

const statusActivityMask ahptypes.SessionStatus = (1 << 5) - 1

func eqJSON(a, b any) bool {
	x, err1 := json.Marshal(a)
	y, err2 := json.Marshal(b)
	return err1 == nil && err2 == nil && bytes.Equal(x, y)
}

func strOrEmpty(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

// chatSummaryOf projects a chat's state onto its session catalog entry.
func chatSummaryOf(c *ahptypes.ChatState) ahptypes.ChatSummary {
	return ahptypes.ChatSummary{
		Resource:           c.Resource,
		Title:              c.Title,
		Status:             c.Status,
		Activity:           c.Activity,
		ModifiedAt:         c.ModifiedAt,
		Changes:            c.Changes,
		Origin:             c.Origin,
		Movable:            c.Movable,
		Interactivity:      c.Interactivity,
		Provider:           c.Provider,
		WorkingDirectories: c.WorkingDirectories,
	}
}

// syncChat publishes chat changes to the owning session: the catalog entry
// through session/chatUpdated (or session/chatAdded when a field must be
// cleared, which a partial update cannot express) and outstanding requests
// through session/inputNeededSet and session/inputNeededRemoved. The caller
// holds h.mu.
func (h *Host) syncChat(ce *chatEntry) {
	if h.chats[ce.uri] != ce {
		return
	}
	se := ce.session
	want := chatSummaryOf(ce.state)
	for _, have := range se.state.Chats {
		if have.Resource != ce.uri {
			continue
		}
		if !eqJSON(have, want) {
			h.publishChatSummary(se, have, want)
		}
		break
	}
	h.syncInputNeeded(se, ce.uri, inputRequestsOf(ce))
}

func (h *Host) publishChatSummary(se *sessionEntry, have, want ahptypes.ChatSummary) {
	var ch ahptypes.PartialChatSummary
	full := !eqJSON(have.Origin, want.Origin) || !eqJSON(have.Movable, want.Movable) ||
		!eqJSON(have.Interactivity, want.Interactivity) || !eqJSON(have.Provider, want.Provider)
	if have.Title != want.Title {
		ch.Title = &want.Title
	}
	if have.Status != want.Status {
		ch.Status = &want.Status
	}
	if strOrEmpty(have.Activity) != strOrEmpty(want.Activity) {
		if want.Activity == nil {
			full = true
		}
		ch.Activity = want.Activity
	}
	if have.ModifiedAt != want.ModifiedAt {
		ch.ModifiedAt = &want.ModifiedAt
	}
	if !eqJSON(have.Changes, want.Changes) {
		if want.Changes == nil {
			full = true
		}
		ch.Changes = want.Changes
	}
	if !eqJSON(have.WorkingDirectories, want.WorkingDirectories) {
		if len(want.WorkingDirectories) == 0 {
			full = true
		}
		ch.WorkingDirectories = want.WorkingDirectories
	}
	if full {
		h.commitInternal(se.uri, ahptypes.StateAction{Value: &ahptypes.SessionChatAddedAction{Summary: want}})
		return
	}
	if eqJSON(ch, ahptypes.PartialChatSummary{}) {
		return
	}
	h.commitInternal(se.uri, ahptypes.StateAction{Value: &ahptypes.SessionChatUpdatedAction{Chat: want.Resource, Changes: ch}})
}

// inputRequestsOf lists what the chat's active turn is waiting on, in the
// shape of SessionState.inputNeeded entries.
func inputRequestsOf(ce *chatEntry) []ahptypes.SessionInputRequest {
	c := ce.state
	if c.ActiveTurn == nil {
		return nil
	}
	var out []ahptypes.SessionInputRequest
	turnID := c.ActiveTurn.Id
	for _, p := range c.ActiveTurn.ResponseParts {
		switch v := p.Value.(type) {
		case *ahptypes.InputRequestResponsePart:
			if v.Response == nil {
				out = append(out, ahptypes.SessionInputRequest{Value: &ahptypes.SessionChatInputRequest{
					Id: ce.uri + "#input:" + v.Request.Id, Chat: ce.uri,
					Kind: ahptypes.SessionInputRequestKindChatInput, Request: v.Request,
				}})
			}
		case *ahptypes.ToolCallResponsePart:
			id := ce.uri + "#tool:"
			switch tc := v.ToolCall.Value.(type) {
			case *ahptypes.ToolCallPendingConfirmationState:
				out = append(out, ahptypes.SessionInputRequest{Value: &ahptypes.SessionToolConfirmationRequest{
					Id: id + tc.ToolCallId, Chat: ce.uri, Kind: ahptypes.SessionInputRequestKindToolConfirmation,
					TurnId: turnID, ToolCall: ahptypes.ToolCallConfirmationState{Value: tc},
				}})
			case *ahptypes.ToolCallPendingResultConfirmationState:
				out = append(out, ahptypes.SessionInputRequest{Value: &ahptypes.SessionToolConfirmationRequest{
					Id: id + tc.ToolCallId, Chat: ce.uri, Kind: ahptypes.SessionInputRequestKindToolConfirmation,
					TurnId: turnID, ToolCall: ahptypes.ToolCallConfirmationState{Value: tc},
				}})
			case *ahptypes.ToolCallRunningState:
				if cc, ok := clientContributor(tc.Contributor); ok {
					out = append(out, ahptypes.SessionInputRequest{Value: &ahptypes.SessionToolClientExecutionRequest{
						Id: id + tc.ToolCallId, Chat: ce.uri, Kind: ahptypes.SessionInputRequestKindToolClientExecution,
						TurnId: turnID, ClientId: cc, ToolCall: *tc,
					}})
				}
			case *ahptypes.ToolCallAuthRequiredState:
				out = append(out, ahptypes.SessionInputRequest{Value: &ahptypes.SessionToolAuthenticationRequest{
					Id: id + tc.ToolCallId, Chat: ce.uri, Kind: ahptypes.SessionInputRequestKindToolAuthentication,
					TurnId: turnID, ToolCall: *tc,
				}})
			}
		}
	}
	return out
}

func clientContributor(c *ahptypes.ToolCallContributor) (string, bool) {
	if c == nil {
		return "", false
	}
	cc, ok := c.Value.(*ahptypes.ToolCallClientContributor)
	if !ok {
		return "", false
	}
	return cc.ClientId, true
}

func inputRequestKey(r ahptypes.SessionInputRequest) (id, chat string) {
	switch v := r.Value.(type) {
	case *ahptypes.SessionChatInputRequest:
		return v.Id, v.Chat
	case *ahptypes.SessionToolConfirmationRequest:
		return v.Id, v.Chat
	case *ahptypes.SessionToolClientExecutionRequest:
		return v.Id, v.Chat
	case *ahptypes.SessionToolAuthenticationRequest:
		return v.Id, v.Chat
	}
	return "", ""
}

// syncInputNeeded makes the session's inputNeeded entries for one chat equal
// to want.
func (h *Host) syncInputNeeded(se *sessionEntry, chat string, want []ahptypes.SessionInputRequest) {
	have := map[string]ahptypes.SessionInputRequest{}
	var order []string
	for _, r := range se.state.InputNeeded {
		if id, c := inputRequestKey(r); c == chat {
			have[id] = r
			order = append(order, id)
		}
	}
	wanted := map[string]bool{}
	for _, r := range want {
		id, _ := inputRequestKey(r)
		wanted[id] = true
		if old, ok := have[id]; ok && eqJSON(old, r) {
			continue
		}
		h.commitInternal(se.uri, ahptypes.StateAction{Value: &ahptypes.SessionInputNeededSetAction{Request: r}})
	}
	for _, id := range order {
		if !wanted[id] {
			h.commitInternal(se.uri, ahptypes.StateAction{Value: &ahptypes.SessionInputNeededRemovedAction{Id: id}})
		}
	}
}

func parseTime(s string) time.Time {
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return time.Time{}
	}
	return t
}

// sessionSummary derives the root catalog entry of a session using the
// chat aggregation rules of the session channel specification.
func (h *Host) sessionSummary(se *sessionEntry) ahptypes.SessionSummary {
	s := se.state
	sum := ahptypes.SessionSummary{
		Provider:           s.Provider,
		Title:              s.Title,
		Origin:             s.Origin,
		Project:            s.Project,
		WorkingDirectories: s.WorkingDirectories,
		Resource:           se.uri,
		CreatedAt:          se.createdAt,
		ModifiedAt:         se.createdAt,
		DefaultChat:        s.DefaultChat,
		Chats:              []ahptypes.SessionChatSummary{},
	}
	newest := parseTime(se.createdAt)
	var contributor *ahptypes.ChatSummary
	var contributorTime time.Time
	for i := range s.Chats {
		cs := &s.Chats[i]
		status := cs.Status
		sum.Chats = append(sum.Chats, ahptypes.SessionChatSummary{
			Resource: cs.Resource, Title: cs.Title, Origin: cs.Origin, Interactivity: cs.Interactivity,
			Provider: cs.Provider, Status: &status, Changes: cs.Changes,
		})
		t := parseTime(cs.ModifiedAt)
		if t.After(newest) {
			newest, sum.ModifiedAt = t, cs.ModifiedAt
		}
		if s.DefaultChat != nil && *s.DefaultChat == cs.Resource {
			contributor, contributorTime = cs, time.Unix(1<<40, 0)
		} else if contributor == nil || t.After(contributorTime) {
			contributor, contributorTime = cs, t
		}
	}
	activity := s.Status & statusActivityMask
	sum.Activity = s.Activity
	if contributor != nil {
		activity = contributor.Status & statusActivityMask
		sum.Activity = contributor.Activity
	}
	for _, want := range []ahptypes.SessionStatus{ahptypes.SessionStatusError, ahptypes.SessionStatusInputNeeded} {
		for i := range s.Chats {
			if s.Chats[i].Status&statusActivityMask == want {
				activity, sum.Activity = want, s.Chats[i].Activity
				break
			}
		}
	}
	if s.Lifecycle == ahptypes.SessionLifecycleFailed {
		activity = ahptypes.SessionStatusError
	}
	sum.Status = s.Status&^statusActivityMask | activity
	return sum
}

// publishSummary sends root/sessionSummaryChanged for fields that changed
// since the last published summary. The caller holds h.mu.
func (h *Host) publishSummary(se *sessionEntry) {
	if h.sessions[se.uri] != se {
		return
	}
	now := h.sessionSummary(se)
	old := se.published
	var ch ahptypes.PartialSessionSummary
	changed := false
	if old.Title != now.Title {
		ch.Title, changed = &now.Title, true
	}
	if old.Status != now.Status {
		ch.Status, changed = &now.Status, true
	}
	if strOrEmpty(old.Activity) != strOrEmpty(now.Activity) {
		a := strOrEmpty(now.Activity)
		ch.Activity, changed = &a, true
	}
	if old.ModifiedAt != now.ModifiedAt {
		ch.ModifiedAt, changed = &now.ModifiedAt, true
	}
	if !eqJSON(old.WorkingDirectories, now.WorkingDirectories) {
		ch.WorkingDirectories, changed = now.WorkingDirectories, true
	}
	if !eqJSON(old.Chats, now.Chats) {
		ch.Chats, changed = now.Chats, true
	}
	if !eqJSON(old.DefaultChat, now.DefaultChat) && now.DefaultChat != nil {
		ch.DefaultChat, changed = now.DefaultChat, true
	}
	if !eqJSON(old.Origin, now.Origin) && now.Origin != nil {
		ch.Origin, changed = now.Origin, true
	}
	if !eqJSON(old.Project, now.Project) && now.Project != nil {
		ch.Project, changed = now.Project, true
	}
	if !changed {
		return
	}
	se.published, _ = copyJSON(now)
	h.notifyRoot("root/sessionSummaryChanged", ahptypes.SessionSummaryChangedParams{Channel: RootURI, Session: se.uri, Changes: ch})
}

// notifyRoot sends a root protocol notification to root subscribers.
func (h *Host) notifyRoot(method string, params any) {
	if len(h.rootSubs) == 0 {
		return
	}
	msg, err := jsonrpc.EncodeNotification(method, params)
	if err != nil {
		h.log.Error("encode root notification", "method", method, "err", err)
		return
	}
	for c := range h.rootSubs {
		c.send(msg)
	}
}
