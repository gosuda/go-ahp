package host

import (
	"context"
	"slices"

	"github.com/gosuda/go-ahp/internal/reducer"
	"github.com/microsoft/agent-host-protocol/clients/go/ahptypes"
)

// OwnedSession describes a session that the backend already runs and
// adds to the host itself, as an agent host does for sessions that other
// front-ends started.
type OwnedSession struct {
	// Session is the session's ahp-session URI.
	Session string
	// Chat is the URI of its default chat. Empty means a new ahp-chat URI.
	Chat string
	// Provider names one of the host's agents. Empty means the first.
	Provider           string
	Title              string
	WorkingDirectories []string
	Project            *ahptypes.ProjectInfo
}

// AddSession adds a session that the backend runs, with one default chat,
// ready at once: the host does not call [Backend.CreateSession] for it.
// Clients see it in listSessions and with root/sessionAdded. It returns
// the default chat's URI, for the backend to dispatch the chat's turns.
func (h *Host) AddSession(s OwnedSession) (string, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return "", ErrClosed
	}
	if reducer.KindOf(s.Session) != reducer.KindSession {
		return "", rpcError(ahptypes.ErrorCodeInvalidParams, "session must be an ahp-session URI: %s", s.Session)
	}
	if _, ok := h.sessions[s.Session]; ok {
		return "", rpcError(ahptypes.ErrorCodeSessionAlreadyExists, "session already exists: %s", s.Session)
	}
	provider := s.Provider
	if provider == "" && len(h.root.Agents) > 0 {
		provider = h.root.Agents[0].Provider
	}
	if _, ok := h.agent(provider); !ok {
		return "", rpcError(ahptypes.ErrorCodeProviderNotFound, "unknown provider %q", provider)
	}
	chatURI := s.Chat
	if chatURI == "" {
		chatURI = "ahp-chat:/" + h.cfg.NewID()
	}
	if _, taken := h.chats[chatURI]; taken || reducer.KindOf(chatURI) != reducer.KindChat {
		return "", rpcError(ahptypes.ErrorCodeInvalidParams, "chat is taken or not an ahp-chat URI: %s", chatURI)
	}
	now := timestamp(h.now())
	ctx, cancel := context.WithCancel(h.ctx)
	chat := &ahptypes.ChatState{Resource: chatURI, Status: ahptypes.SessionStatusIdle, ModifiedAt: now, Turns: []ahptypes.Turn{}}
	se := &sessionEntry{
		uri: s.Session,
		inc: h.nextInc(),
		state: &ahptypes.SessionState{
			Provider:           provider,
			Title:              s.Title,
			Status:             ahptypes.SessionStatusIdle,
			Lifecycle:          ahptypes.SessionLifecycleReady,
			WorkingDirectories: slices.Clone(s.WorkingDirectories),
			Project:            s.Project,
			ActiveClients:      []ahptypes.SessionActiveClient{},
			Chats:              []ahptypes.ChatSummary{chatSummaryOf(chat)},
			DefaultChat:        &chatURI,
		},
		createdAt: now,
		subs:      map[*conn]struct{}{},
		ctx:       ctx,
		cancel:    cancel,
		queue:     newSerialQueue(h),
	}
	reducer.NormalizeSession(se.state)
	h.sessions[se.uri] = se
	h.chats[chatURI] = &chatEntry{uri: chatURI, inc: h.nextInc(), session: se, state: chat, subs: map[*conn]struct{}{}, delivered: map[string][]byte{}}
	sum := h.sessionSummary(se)
	se.published, _ = copyJSON(sum)
	h.notifyRoot("root/sessionAdded", ahptypes.SessionAddedParams{Channel: RootURI, Summary: sum})
	h.commitInternal(RootURI, ahptypes.StateAction{Value: &ahptypes.RootActiveSessionsChangedAction{ActiveSessions: int64(len(h.sessions))}})
	return chatURI, nil
}

// RemoveSession removes a session, as disposeSession does, for a session
// that ended in the backend: the host does not call
// [Backend.DisposeSession] for it.
func (h *Host) RemoveSession(uri string) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return ErrClosed
	}
	se, ok := h.sessions[uri]
	if !ok {
		return notFound(uri)
	}
	h.removeSessionLocked(se)
	return nil
}

// removeSessionLocked drops se and its chats, and tells root subscribers.
// The caller holds h.mu.
func (h *Host) removeSessionLocked(se *sessionEntry) {
	for _, uri := range sessionChats(se) {
		if ce, ok := h.chats[uri]; ok {
			h.dropChat(ce)
		}
	}
	delete(h.sessions, se.uri)
	for sub := range se.subs {
		delete(sub.subs, se.uri)
	}
	for _, rec := range h.clients {
		rec.cancelGrace(se.uri)
	}
	h.notifyRoot("root/sessionRemoved", ahptypes.SessionRemovedParams{Channel: RootURI, Session: se.uri})
	h.commitInternal(RootURI, ahptypes.StateAction{Value: &ahptypes.RootActiveSessionsChangedAction{ActiveSessions: int64(len(h.sessions))}})
	se.cancel()
}
