package host_test

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"time"

	"github.com/microsoft/agent-host-protocol/clients/go/ahp"
	"github.com/microsoft/agent-host-protocol/clients/go/ahptypes"
	"github.com/microsoft/agent-host-protocol/clients/go/ahpws"

	"github.com/gosuda/go-ahp/echo"
	"github.com/gosuda/go-ahp/host"
	"github.com/gosuda/go-ahp/wstransport"
)

// talk is the client half of the README quick start. It uses only the
// official AHP Go client.
func talk(ctx context.Context, url, token string) (string, error) {
	tr, err := ahpws.Connect(ctx, url, ahpws.DialOptions{
		HTTPHeader: http.Header{"Authorization": {"Bearer " + token}},
	})
	if err != nil {
		return "", err
	}
	c, err := ahp.Connect(ctx, tr, ahp.DefaultConfig())
	if err != nil {
		return "", err
	}
	defer c.Shutdown(ctx)
	if _, err := c.Initialize(ctx, "readme-client", []string{ahptypes.ProtocolVersion}, nil); err != nil {
		return "", err
	}

	// Create a session for the echo agent and wait until it is ready.
	session := "ahp-session:/demo"
	provider := echo.Provider
	if err := c.Request(ctx, "createSession", ahptypes.CreateSessionParams{Channel: session, Provider: &provider}, nil); err != nil {
		return "", err
	}
	res, sessionSub, err := c.Subscribe(ctx, session)
	if err != nil {
		return "", err
	}
	s := *res.Snapshot.State.Session
	for s.Lifecycle != ahptypes.SessionLifecycleReady {
		a, err := next(ctx, sessionSub)
		if err != nil {
			return "", err
		}
		ahp.ApplyActionToSession(&s, a)
	}

	// Subscribe to the session's default chat and start a turn.
	chat := *s.DefaultChat
	res, chatSub, err := c.Subscribe(ctx, chat)
	if err != nil {
		return "", err
	}
	state := *res.Snapshot.State.Chat
	_, err = c.Dispatch(ctx, chat, ahptypes.StateAction{Value: &ahptypes.ChatTurnStartedAction{
		Type:      ahptypes.ActionTypeChatTurnStarted,
		TurnId:    "turn-1",
		StartedAt: time.Now().UTC().Format(time.RFC3339Nano),
		Message:   ahptypes.Message{Text: "hello world", Origin: ahptypes.MessageOrigin{Kind: ahptypes.MessageKindUser}},
	}})
	if err != nil {
		return "", err
	}

	// Apply streamed actions with the official reducer until the turn ends.
	for len(state.Turns) == 0 {
		a, err := next(ctx, chatSub)
		if err != nil {
			return "", err
		}
		ahp.ApplyActionToChat(&state, a)
	}
	var reply strings.Builder
	for _, part := range state.Turns[0].ResponseParts {
		if md, ok := part.Value.(*ahptypes.MarkdownResponsePart); ok {
			reply.WriteString(md.Content)
		}
	}
	return reply.String(), nil
}

// next waits for the next action on a subscription.
func next(ctx context.Context, sub *ahp.Subscription) (ahptypes.StateAction, error) {
	for {
		select {
		case ev, ok := <-sub.Events():
			if !ok {
				return ahptypes.StateAction{}, errors.New("subscription closed")
			}
			if a, ok := ev.(ahp.SubscriptionEventAction); ok {
				return a.Envelope.Action, nil
			}
		case <-ctx.Done():
			return ahptypes.StateAction{}, ctx.Err()
		}
	}
}

// This example connects the official AHP Go client to a host and runs one
// turn against the echo agent.
func Example_officialClient() {
	backend := echo.New()
	backend.Delay = 0
	h, err := host.New(host.Config{Backend: backend, Agents: []ahptypes.AgentInfo{echo.Agent()}})
	if err != nil {
		log.Fatal(err)
	}
	defer h.Close()
	ws, err := wstransport.NewHandler(h.ServeConn, wstransport.Options{Token: "secret"})
	if err != nil {
		log.Fatal(err)
	}
	srv := httptest.NewServer(ws)
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	reply, err := talk(ctx, "ws"+strings.TrimPrefix(srv.URL, "http"), "secret")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(reply)
	// Output: You said: hello world
}
