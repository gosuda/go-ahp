package host

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/microsoft/agent-host-protocol/clients/go/ahptypes"
)

func activeIDs(h *Host, session string) []string {
	s, _ := h.SessionState(session)
	var ids []string
	for _, ac := range s.ActiveClients {
		ids = append(ids, ac.ClientId)
	}
	return ids
}

func isActive(h *Host, session, clientID string) bool {
	for _, id := range activeIDs(h, session) {
		if id == clientID {
			return true
		}
	}
	return false
}

func TestActiveClientGrace(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const grace = 30 * time.Second
		contributor := &ahptypes.ToolCallContributor{Value: &ahptypes.ToolCallClientContributor{
			Kind: ahptypes.ToolCallContributorKindClient, ClientId: "tools",
		}}
		b := &fakeBackend{onStart: pendingTool("ctool", contributor)}
		h := newTestHost(t, b, func(c *Config) { c.ActiveClientGrace = grace })

		tools := dial(t, h, "tools")
		tools.initialize()
		entry := &ahptypes.SessionActiveClient{ClientId: "tools", Tools: []ahptypes.ToolDefinition{{Name: "run"}}}
		session, chat := createSession(t, h, tools, "s", entry)
		tools.subscribe(session)

		observer := dial(t, h, "observer")
		observer.initialize(session, chat)

		// A reconnect within the grace period that lists the session keeps
		// the client.
		last := tools.lastSeen
		tools.close()
		synctest.Wait()
		time.Sleep(grace / 2)
		tools = dial(t, h, "tools")
		tools.reconnect(last, []string{session})
		time.Sleep(grace)
		synctest.Wait()
		if !isActive(h, session, "tools") {
			t.Fatal("client removed although it reconnected in time")
		}

		// A reconnect that omits the session removes the client at once.
		last = tools.lastSeen
		tools.close()
		synctest.Wait()
		tools = dial(t, h, "tools")
		tools.reconnect(last, nil)
		if isActive(h, session, "tools") {
			t.Fatal("client kept although reconnect omitted the session")
		}

		// Unsubscribing removes the client at once.
		tools.subscribe(session)
		tools.mustAccept(tools.dispatch(session, &ahptypes.SessionActiveClientSetAction{ActiveClient: *entry}))
		if err := tools.rpc.Notify("unsubscribe", ahptypes.UnsubscribeParams{Channel: session}); err != nil {
			t.Fatal(err)
		}
		tools.sync()
		if isActive(h, session, "tools") {
			t.Fatal("client kept after unsubscribe")
		}

		// A disconnect without reconnect removes the client after the grace
		// period and fails the client tool call it was running.
		tools.subscribe(session)
		tools.mustAccept(tools.dispatch(session, &ahptypes.SessionActiveClientSetAction{ActiveClient: *entry}))
		observer.mustAccept(observer.dispatch(chat, &ahptypes.ChatTurnStartedAction{TurnId: "t1", StartedAt: nowStamp(), Message: userMessage("go")}))
		waitFor(t, "client tool running", func() bool { return toolStatus(h, chat, "ctool") == ahptypes.ToolCallStatusRunning })
		tools.close()
		synctest.Wait()
		time.Sleep(grace - time.Second)
		synctest.Wait()
		if !isActive(h, session, "tools") {
			t.Fatal("client removed before the grace period ended")
		}
		time.Sleep(2 * time.Second)
		synctest.Wait()
		if isActive(h, session, "tools") {
			t.Fatal("client kept after the grace period")
		}
		c, _ := h.ChatState(chat)
		var result *ahptypes.ToolCallCompletedState
		for _, p := range c.ActiveTurn.ResponseParts {
			if tc, ok := p.Value.(*ahptypes.ToolCallResponsePart); ok {
				result, _ = tc.ToolCall.Value.(*ahptypes.ToolCallCompletedState)
			}
		}
		if result == nil || result.Success {
			t.Fatalf("client tool call was not failed: %+v", result)
		}
		observer.sync()
		if observer.mirrorJSON(session) != hostJSON(t, h, session) || observer.mirrorJSON(chat) != hostJSON(t, h, chat) {
			t.Fatal("observer mirrors differ from host")
		}
	})
}

func TestClientRecordEviction(t *testing.T) {
	h := newTestHost(t, &fakeBackend{}, func(c *Config) { c.ClientRecordLimit = 2 })
	for _, id := range []string{"one", "two", "three"} {
		c := dial(t, h, id)
		c.initialize(RootURI)
		c.close()
	}
	h.mu.Lock()
	n := len(h.clients)
	_, oldest := h.clients["one"]
	h.mu.Unlock()
	if n != 2 || oldest {
		t.Fatalf("records: %d, oldest kept: %v", n, oldest)
	}
	// An evicted client gets a snapshot because the host no longer knows
	// what it holds.
	c := dial(t, h, "one")
	if kind := c.reconnect(h.ServerSeq(), []string{RootURI}); kind != "snapshot" {
		t.Fatalf("reconnect after eviction: %s", kind)
	}
}
