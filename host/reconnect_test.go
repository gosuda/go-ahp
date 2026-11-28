package host

import (
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/microsoft/agent-host-protocol/clients/go/ahptypes"
)

// TestReconnectProperty drives a host with random server and client actions
// while one client disconnects and reconnects at random points. Client "a"
// never disconnects. After every run, the reconnecting client's state, rebuilt
// from replay or from snapshots, must equal both the host's state and the
// state of the client that never disconnected. Small random replay buffers
// make both the replay path and the snapshot fallback happen.
func TestReconnectProperty(t *testing.T) {
	stats := map[string]int{}
	seeds := 40
	if testing.Short() {
		seeds = 10
	}
	for seed := 1; seed <= seeds; seed++ {
		t.Run(fmt.Sprintf("seed%d", seed), func(t *testing.T) {
			runReconnectScenario(t, uint64(seed), stats)
		})
	}
	t.Logf("reconnect results: %v", stats)
	if stats["replay"] == 0 || stats["snapshot"] == 0 {
		t.Fatalf("both reconnect paths must be exercised, got %v", stats)
	}
}

type scenario struct {
	t       *testing.T
	r       *rand.Rand
	h       *Host
	session string
	chats   []string
	a, b    *testClient
	n       int
}

func (s *scenario) id(prefix string) string {
	s.n++
	return fmt.Sprintf("%s%d", prefix, s.n)
}

func runReconnectScenario(t *testing.T, seed uint64, stats map[string]int) {
	r := rand.New(rand.NewPCG(seed, 0x5eed))
	ring := 4 + r.IntN(60)
	h := newTestHost(t, &fakeBackend{}, func(c *Config) {
		c.ReplayBufferActions = ring
		c.ReplayBufferBytes = 1 << 20
		if r.IntN(4) == 0 {
			// A byte bound that is small enough to matter.
			c.ReplayBufferBytes = 2048 + r.IntN(8192)
		}
	})
	s := &scenario{t: t, r: r, h: h}
	s.a = dial(t, h, "a")
	s.a.initialize(RootURI)
	var chat string
	s.session, chat = createSession(t, h, s.a, "s", nil)
	second := "ahp-chat:/second"
	if err := s.a.call("createChat", ahptypes.CreateChatParams{Channel: s.session, Chat: second, Title: ptr("second")}, nil); err != nil {
		t.Fatal(err)
	}
	s.chats = []string{chat, second}
	subs := []string{RootURI, s.session, chat, second}
	for _, uri := range subs[1:] {
		s.a.subscribe(uri)
	}
	s.b = dial(t, h, "b")
	s.b.initialize(subs...)

	connected := true
	for step := 0; step < 160; step++ {
		switch op := r.IntN(20); {
		case op < 8:
			s.serverAction()
		case op < 16:
			client := s.a
			if connected && r.IntN(2) == 0 {
				client = s.b
			}
			s.clientAction(client)
			client.sync()
		case op < 18:
			if connected {
				s.b.close()
				connected = false
			}
		default:
			if !connected {
				stats[s.reconnectB(subs)]++
				connected = true
			}
		}
	}
	if !connected {
		stats[s.reconnectB(subs)]++
	}
	s.a.sync()
	s.b.sync()
	for _, uri := range subs {
		want := hostJSON(t, h, uri)
		if got := s.a.mirrorJSON(uri); got != want {
			t.Fatalf("client a, %s\nclient: %s\nhost:   %s", uri, got, want)
		}
		if got := s.b.mirrorJSON(uri); got != want {
			t.Fatalf("client b, %s\nclient: %s\nhost:   %s", uri, got, want)
		}
	}
}

func (s *scenario) reconnectB(subs []string) string {
	old := s.b
	nb := dial(s.t, s.h, "b")
	nb.mirrors = old.mirrors
	last := old.lastSeen
	nb.lastSeen = last
	kind := nb.reconnect(last, subs)
	s.b = nb
	return kind
}

func (s *scenario) pick(xs []string) string { return xs[s.r.IntN(len(xs))] }

func (s *scenario) dispatch(channel string, v any) {
	_, _ = s.h.Dispatch(channel, toAction(s.t, v))
}

// serverAction dispatches a random backend action that fits the current
// state of a random chat.
func (s *scenario) serverAction() {
	chat := s.pick(s.chats)
	c, _ := s.h.ChatState(chat)
	r := s.r
	if c.ActiveTurn == nil {
		switch r.IntN(4) {
		case 0:
			s.dispatch(chat, &ahptypes.ChatTurnStartedAction{TurnId: s.id("st"), StartedAt: nowStamp(), Message: userMessage("server turn")})
		case 1:
			s.dispatch(s.session, &ahptypes.SessionTitleChangedAction{Title: s.id("title")})
		case 2:
			s.dispatch(chat, &ahptypes.ChatActivityChangedAction{Activity: ptr(s.id("idle"))})
		default:
			agent := testAgent()
			agent.Description = s.id("agent")
			s.dispatch(RootURI, &ahptypes.RootAgentsChangedAction{Agents: []ahptypes.AgentInfo{agent}})
		}
		return
	}
	turn := c.ActiveTurn.Id
	var markdown []string
	for _, p := range c.ActiveTurn.ResponseParts {
		if md, ok := p.Value.(*ahptypes.MarkdownResponsePart); ok {
			markdown = append(markdown, md.Id)
		}
	}
	switch r.IntN(8) {
	case 0, 1:
		s.dispatch(chat, &ahptypes.ChatResponsePartAction{TurnId: turn, Part: ahptypes.ResponsePart{Value: &ahptypes.MarkdownResponsePart{
			Kind: ahptypes.ResponsePartKindMarkdown, Id: s.id("md"), Content: "hello",
		}}})
	case 2, 3:
		if len(markdown) > 0 {
			s.dispatch(chat, &ahptypes.ChatDeltaAction{TurnId: turn, PartId: s.pick(markdown), Content: s.id(" w")})
		}
	case 4:
		id := s.id("tool")
		s.dispatch(chat, &ahptypes.ChatToolCallStartAction{TurnId: turn, ToolCallId: id, ToolName: "run", DisplayName: "Run"})
		msg := "run"
		s.dispatch(chat, &ahptypes.ChatToolCallReadyAction{TurnId: turn, ToolCallId: id, InvocationMessage: ahptypes.StringOrMarkdown{Plain: &msg}})
	case 5:
		s.dispatch(chat, &ahptypes.ChatUsageAction{TurnId: turn, Usage: ahptypes.UsageInfo{InputTokens: ptr(int64(r.IntN(1000)))}})
	case 6:
		s.dispatch(chat, &ahptypes.ChatTurnCompleteAction{TurnId: turn, Duration: int64(r.IntN(5000))})
	default:
		s.dispatch(chat, &ahptypes.ChatErrorAction{TurnId: turn, Duration: int64(r.IntN(5000)), Part: ahptypes.ErrorResponsePart{
			Kind: ahptypes.ResponsePartKindError, Error: ahptypes.ErrorInfo{ErrorType: "x", Message: "boom"}, Resumable: ptr(r.IntN(2) == 0),
		}})
	}
}

// clientAction dispatches a random client action. Some are invalid on
// purpose so rejections interleave with accepted actions.
func (s *scenario) clientAction(c *testClient) {
	chat := s.pick(s.chats)
	st, _ := s.h.ChatState(chat)
	r := s.r
	switch r.IntN(9) {
	case 0:
		if st.ActiveTurn == nil {
			c.dispatch(chat, &ahptypes.ChatTurnStartedAction{TurnId: s.id("ct"), StartedAt: nowStamp(), Message: userMessage("hi")})
		} else {
			c.dispatch(chat, &ahptypes.ChatTurnCancelledAction{TurnId: st.ActiveTurn.Id, Duration: int64(r.IntN(100))})
		}
	case 1:
		kind := ahptypes.PendingMessageKindQueued
		if r.IntN(2) == 0 {
			kind = ahptypes.PendingMessageKindSteering
		}
		c.dispatch(chat, &ahptypes.ChatPendingMessageSetAction{Kind: kind, Id: s.id("pm"), Message: userMessage("later")})
	case 2:
		if st.ActiveTurn != nil {
			for _, p := range st.ActiveTurn.ResponseParts {
				if tc, ok := p.Value.(*ahptypes.ToolCallResponsePart); ok {
					if pc, ok := tc.ToolCall.Value.(*ahptypes.ToolCallPendingConfirmationState); ok {
						c.dispatch(chat, &ahptypes.ChatToolCallConfirmedAction{TurnId: st.ActiveTurn.Id, ToolCallId: pc.ToolCallId, Approved: r.IntN(2) == 0})
						return
					}
				}
			}
		}
		c.dispatch(chat, &ahptypes.ChatToolCallConfirmedAction{TurnId: "nope", ToolCallId: "nope", Approved: true})
	case 3:
		m := userMessage(s.id("draft"))
		c.dispatch(chat, &ahptypes.ChatDraftChangedAction{Draft: &m})
	case 4:
		c.dispatch(chat, &ahptypes.ChatIsReadChangedAction{IsRead: r.IntN(2) == 0})
	case 5:
		c.dispatch(s.session, &ahptypes.SessionTitleChangedAction{Title: s.id("ct")})
	case 6:
		c.dispatch(s.session, &ahptypes.SessionIsReadChangedAction{IsRead: r.IntN(2) == 0})
	case 7:
		c.dispatch(chat, &ahptypes.ChatIsArchivedChangedAction{IsArchived: r.IntN(2) == 0})
	default:
		if len(st.Turns) > 0 && r.IntN(3) == 0 {
			c.dispatch(chat, &ahptypes.ChatTruncatedAction{TurnId: &st.Turns[r.IntN(len(st.Turns))].Id})
		} else {
			c.dispatch(chat, &ahptypes.ChatTurnCancelledAction{TurnId: "wrong", Duration: 1})
		}
	}
}
