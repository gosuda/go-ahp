<div align="center">

<h1>go-ahp</h1>

<strong>A Go server library for the Agent Host Protocol.</strong>

Multi-client state sync, replay, and reconnect for agent hosts.

[![License](https://img.shields.io/badge/license-MIT-blue.svg?style=flat)](LICENSE)
[![CI status](https://github.com/gosuda/go-ahp/actions/workflows/ci.yml/badge.svg)](https://github.com/gosuda/go-ahp/actions/workflows/ci.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/gosuda/go-ahp.svg)](https://pkg.go.dev/github.com/gosuda/go-ahp)
[![Go version](https://img.shields.io/github/go-mod/go-version/gosuda/go-ahp?style=flat)](go.mod)

[![Built with Depot](https://depot.dev/badges/built-with-depot.svg)](https://depot.dev?utm_source=gosuda)

</div>

## What is this?

The [Agent Host Protocol](https://microsoft.github.io/agent-host-protocol/) (AHP) connects an agent host to its front-ends. The agent host is the process that runs coding agents. A front-end is an editor, a desktop app, a web page, or a phone app that shows the agent's work. The host owns the state of every session and chat. Front-ends subscribe to that state, send actions, and receive every change in one order.

go-ahp is the server side of AHP, written in Go. You plug in an agent through a small Go interface, and go-ahp does the protocol work that every host needs:

- **Shared state**: root, session, and chat state, computed with the official AHP reducers. The host and every conforming client compute the same state from the same actions.
- **One order**: every accepted action gets a `serverSeq` from one counter, across all channels and all connections.
- **Reconnect**: a client that comes back gets the actions it missed from a replay buffer (4096 actions or 16 MiB by default). If those actions are no longer in the buffer, it gets fresh snapshots instead.
- **Many front-ends**: a client action must fit the current state, or the host rejects it. If two clients answer the same tool confirmation, the first answer wins and the host rejects the second.
- **No double effects**: the host detects a resent action by `clientId`, `clientSeq`, and a hash of its content, and applies it once.
- **Tested with the official client**: the tests drive the host with the official AHP Go client over a real WebSocket.

```go
h, _ := host.New(host.Config{Backend: echo.New(), Agents: []ahptypes.AgentInfo{echo.Agent()}})
ws, _ := wstransport.NewHandler(h.ServeConn, wstransport.Options{Token: "secret"})
http.Handle("/ahp", ws)
http.ListenAndServe("127.0.0.1:8787", nil)
// A client sends "hello world" to the echo agent and receives:
// You said: hello world
```

## Contents

- [Status](#status)
- [Install](#install)
- [Quick start](#quick-start)
- [Features](#features)
- [Usage](#usage)
- [Architecture](#architecture)
- [Design decisions](#design-decisions)
- [Compatibility](#compatibility)
- [Development](#development)
- [License](#license)

## Status

go-ahp is early. The first release is v0.1.0, and the Go API can change before v1.0.0. It implements AHP 1.1.0 (spec tag `spec/v1.1.0`, official Go client v1.1.0).

| Area | State |
|---|---|
| JSON-RPC 2.0 peer, WebSocket transport, in-memory pipe | Implemented |
| `initialize` with version negotiation and `initialSubscriptions` | Implemented |
| `reconnect` with replay or snapshots, `ping` | Implemented |
| `subscribe`, `unsubscribe`, `dispatchAction` | Implemented |
| `createSession`, `disposeSession`, `createChat`, `disposeChat` | Implemented. Forked chats and side chats return `InvalidParams`. |
| `listSessions` with cursors, `fetchTurns` with turn windows | Implemented |
| Root, session, and chat channels | Implemented |
| Tool confirmation, input requests, queued and steering messages | Implemented |
| `activeClients` and client-provided tools, with a grace period | Implemented |
| Windowed delivery (flow control) | Accepted in requests, never granted |
| Resources, changesets, terminals, annotations, automations | Not implemented. Their commands return `MethodNotFound`. |
| TCP transport, search, canvas, OTLP, MCP | Not implemented |
| Session persistence across restarts | Not implemented. State lives in memory. Only the `serverSeq` epoch can persist. |

[mako](https://github.com/ironpark/mako) plans to use go-ahp as its AHP server. go-ahp does not depend on mako.

## Install

go-ahp needs Go 1.25 or later. Add it to your module:

```bash
go get github.com/gosuda/go-ahp@latest
```

To try it without writing code, install the demo server `ahp-echo`:

```bash
go install github.com/gosuda/go-ahp/cmd/ahp-echo@latest
```

The command puts the binary in `$(go env GOPATH)/bin`. Make sure that this directory is on your `PATH`.

## Quick start

### 1. Run the demo server

`ahp-echo` serves a host with the echo agent. The echo agent repeats your message back, so you can test a client without a real agent.

```console
$ ahp-echo -token secret
time=... level=INFO msg="serving AHP" url=ws://127.0.0.1:8787/ahp
```

If you omit `-token` and the `AHP_TOKEN` environment variable is empty, `ahp-echo` generates a token and prints it.

### 2. Connect a client

Connect any AHP client to `ws://127.0.0.1:8787/ahp` with the header `Authorization: Bearer secret`. Browsers cannot set that header on a WebSocket, so they can use `ws://127.0.0.1:8787/ahp?token=secret` instead. A browser page must also match an `-origin` pattern, for example `-origin 'localhost:*'`.

This Go client uses only the official AHP client packages. It creates a session, sends one message, and prints the reply. The excerpt below leaves out error handling and the event loops:

```go
// Connect and initialize.
tr, _ := ahpws.Connect(ctx, "ws://127.0.0.1:8787/ahp", ahpws.DialOptions{
	HTTPHeader: http.Header{"Authorization": {"Bearer secret"}},
})
c, _ := ahp.Connect(ctx, tr, ahp.DefaultConfig())
c.Initialize(ctx, "my-client", []string{ahptypes.ProtocolVersion}, nil)

// Create a session for the echo agent.
provider := "echo"
c.Request(ctx, "createSession", ahptypes.CreateSessionParams{Channel: "ahp-session:/demo", Provider: &provider}, nil)

// Subscribe to the session and wait for lifecycle "ready". Then subscribe to
// its default chat and start a turn there.
c.Dispatch(ctx, chat, ahptypes.StateAction{Value: &ahptypes.ChatTurnStartedAction{
	Type:      ahptypes.ActionTypeChatTurnStarted,
	TurnId:    "turn-1",
	StartedAt: time.Now().UTC().Format(time.RFC3339Nano),
	Message:   ahptypes.Message{Text: "hello world", Origin: ahptypes.MessageOrigin{Kind: ahptypes.MessageKindUser}},
}})

// Apply the streamed actions with ahp.ApplyActionToChat until the turn ends.
// The reply is "You said: hello world".
```

The complete program, with error handling, is [host/example_client_test.go](host/example_client_test.go). `go test` runs it and compares its output with the expected reply.

### 3. Try the echo commands

| Message | What the echo agent does |
|---|---|
| `/tool <text>` | Starts an `echo` tool call that waits for confirmation. If you approve it, the reply is `The tool returned: <text>`. |
| `/ask` | Asks the user a question through an input request, then replies `You answered: <answer>`. |
| `/fail` | Ends the turn with a resumable error. |
| Anything else | Streams `You said: <message>` back word by word. |

A steering message sent during a turn appears in the reply as `(steering received: <text>)`.

### 4. Serve your own agent

Replace `echo.New()` with your own `host.Backend`. The next section shows how.

## Features

- Serve any number of front-ends on one host. Each one sees the same state and the same order of changes.
- Reconnect a dropped client from where it stopped. If the host still has the missing actions, it replays them. If not, it sends snapshots.
- Keep `serverSeq` increasing across restarts with a file-backed epoch store.
- Run agent turns that stream markdown, call tools that need confirmation, ask the user questions, and fail with resumable errors.
- Accept queued messages, which start the next turn, and steering messages, which reach the agent during the current turn.
- Let a client provide its own tools through `activeClients`. If the client leaves, the host fails its running tool calls after a grace period.
- Page through sessions with `listSessions` and through old turns with `fetchTurns`.
- Reject client actions that the specification does not allow, with a reason that the client sees.
- Protect a WebSocket endpoint with a token or your own authorization function, and with a browser Origin allowlist.
- Test a client or a backend without a network, with `jsonrpc.Pipe` and the echo backend.

## Usage

### Write a backend

A backend runs the agent. The host owns the protocol state. When a client action needs the agent, the host calls the backend. The backend reports progress with server actions.

```go
// shout answers every message in capital letters.
// BaseBackend supplies no-op versions of the other Backend methods.
type shout struct{ host.BaseBackend }

func (shout) StartTurn(ctx context.Context, t *host.Turn) error {
	// Return quickly. The agent works on its own goroutine.
	go func() {
		part, err := t.StartMarkdown("")
		if err != nil {
			return
		}
		for _, word := range strings.Fields(t.Message.Text) {
			if ctx.Err() != nil {
				return // The turn was cancelled.
			}
			_ = t.AppendMarkdown(part, strings.ToUpper(word)+" ")
		}
		_ = t.Complete()
	}()
	return nil
}
```

This code is [host/example_test.go](host/example_test.go), and `go test` compiles it. The host calls these `Backend` methods:

| Method | When the host calls it |
|---|---|
| `CreateSession(ctx, SessionInfo) error` | A client sent `createSession`. Return nil for `session/ready`, or an error for `session/creationFailed`. |
| `DisposeSession(ctx, session)` | The session is gone from host state. |
| `StartTurn(ctx, *Turn) error` | A turn started. When the turn ends for any reason, the host cancels `ctx`. An error ends the turn with `chat/error`. |
| `CancelTurn(ctx, *Turn)` | A client cancelled the turn. |
| `ConfirmToolCall(ctx, *Turn, *ChatToolCallConfirmedAction)` | The first accepted approval or denial of a tool call. |
| `AnswerInput(ctx, *Turn, *ChatInputCompletedAction)` | A client completed an input request. |
| `Steer(ctx, *Turn, PendingMessage)` | A steering message is ready for the agent. The host hands each one over once. |

The host calls the methods for one session in the order it accepted the actions, on one goroutine per session. A slow method delays later calls for its session but not for other sessions. A backend that also implements `host.ActionObserver` sees every accepted action with its `serverSeq`.

`*host.Turn` has helpers for the common server actions:

| Helper | Action |
|---|---|
| `StartMarkdown(content) (partID, error)` | `chat/responsePart` with a markdown part |
| `AppendMarkdown(partID, text)` | `chat/delta` |
| `Complete()` | `chat/turnComplete` |
| `Fail(errorType, message, resumable)` | `chat/error` |
| `Dispatch(action)` | Any server action on the turn's chat, such as `chat/toolCallStart` |
| `NewPartID()` | A response part id that is unique in the turn |

For actions outside a turn, such as a new session title, call `Host.Dispatch(channel, action)`. It returns the action's `serverSeq`. If the action does not change state, it returns `host.ErrNoEffect` and the host does not broadcast the action.

### Add sessions that the backend runs

An agent host often runs sessions that no AHP client created, for example sessions that a terminal or another front-end started. Call `Host.AddSession(host.OwnedSession{...})` to show such a session to clients. The session is ready at once, and the call returns the URI of its default chat. The host does not call `CreateSession` for it.

To report a turn that the agent started on its own, dispatch `chat/turnStarted` on the chat with `Host.Dispatch`. The host does not call `StartTurn` for that turn. A turn that a client starts on the session still goes to `StartTurn`.

When the session ends in the backend, call `Host.RemoveSession(uri)`. Clients get `root/sessionRemoved`, and the host does not call `DisposeSession`.

### Configure the host

Every `host.Config` field except `Backend` is optional. A zero value takes the default.

| Field | Default | Meaning |
|---|---|---|
| `Backend` | required | The agent backend. |
| `Agents` | none | Agents in the root state. Sessions can use only these providers. The first agent is the default. |
| `ServerInfo` | none | Returned from `initialize`. |
| `EpochStore` | `MemoryEpochStore` | Source of `serverSeq` epochs. Use `FileEpochStore` to keep `serverSeq` increasing across restarts. |
| `ReplayBufferActions` | 4096 | Replay buffer bound, in actions. |
| `ReplayBufferBytes` | 16 MiB | Replay buffer bound, in encoded bytes. |
| `ActiveClientGrace` | 30s | How long a disconnected client stays in `activeClients`. Negative removes it at once. |
| `ListSessionsLimit` | 100 | Default and largest `listSessions` page. |
| `TurnsPageSize` | 50 | Turns per `fetchTurns` call. |
| `ClientRecordLimit` | 1024 | Disconnected clients remembered for replay and duplicate detection. |
| `DedupeWindow` | 256 | Recent accepted `clientSeq` values kept per client. |
| `MaxOutboundBytes` | 64 MiB | Bytes queued for one connection. The host disconnects a client that falls further behind. |
| `Logger` | discard | A `*slog.Logger` for diagnostics. |
| `Now`, `NewID` | `time.Now`, UUIDs | Clock and id source, for tests. |

`Host.RootState`, `Host.SessionState`, `Host.ChatState`, and `Host.ServerSeq` return copies of the current state. `Host.SetAgents` replaces the agent list.

### Serve connections

`wstransport.NewHandler(h.ServeConn, opts)` returns an `http.Handler` that upgrades a request to a WebSocket and serves AHP on it, one JSON-RPC message per text frame.

| Option | Meaning |
|---|---|
| `Token` | Shared secret. The client sends `Authorization: Bearer <token>` or the `token` query parameter. The comparison takes constant time. |
| `Authorize` | Your own authorization function, `func(*http.Request) bool`. It runs instead of the token comparison. |
| `AllowAnonymous` | Accept requests without credentials. |
| `OriginPatterns` | Browser origins that can connect, in `path.Match` syntax, for example `localhost:*`. Requests without an `Origin` header are not from browsers and pass. |
| `ReadLimit` | Largest inbound frame. The default is 32 MiB. |
| `PingInterval` | WebSocket keepalive interval. Zero disables pings. |

> **If you set none of `Token`, `Authorize`, and `AllowAnonymous`, `NewHandler` returns an error. A misconfigured server cannot start open.**

The handler answers a foreign `Origin` with 403 before it looks at credentials. It answers missing or wrong credentials with 401. `wstransport.Dial` connects a Go client.

Any other transport works too. `Host.ServeConn` takes a `jsonrpc.Transport`, which has three methods: `ReadMessage`, `WriteMessage`, and `Close`. `jsonrpc.Pipe()` returns two connected in-memory ends, for tests and in-process front-ends.

### ahp-echo flags

| Flag | Default | Meaning |
|---|---|---|
| `-addr` | `127.0.0.1:8787` | Listen address. The endpoint is `ws://ADDR/ahp`. |
| `-token` | `$AHP_TOKEN`, else random | Connection token. |
| `-origin` | none | Allowed browser origin pattern. Repeat it for more patterns. |
| `-epoch-file` | none | File that keeps the `serverSeq` epoch across restarts. |

## Architecture

```text
  front-ends                go-ahp                                     your code
 +-----------+  WebSocket  +-------------+    +----------------------+    +-----------+
 | editor    | <---------> | wstransport | -> | host                 | -> | Backend   |
 | desktop   |  JSON-RPC   | jsonrpc     |    |  channel registry    | <- | (agent)   |
 | web, phone|             +-------------+    |  reducers            |    +-----------+
 +-----------+                                |  serverSeq, replay   |
                                              +----------------------+
```

| Package | Role |
|---|---|
| [`jsonrpc`](jsonrpc) | Bidirectional JSON-RPC 2.0 peer: both sides send requests and notifications. Includes the `Transport` interface and `Pipe`. |
| [`wstransport`](wstransport) | WebSocket transport with token authentication and an Origin allowlist, on [coder/websocket](https://github.com/coder/websocket). |
| [`host`](host) | The host core: channel registry, ordering, action rules, replay, client records, backend bridge. |
| [`internal/reducer`](internal/reducer) | Wraps the official reducers with channel kinds, the client-dispatchable table, the rules for client actions, and guards. |
| [`echo`](echo) | The in-memory echo backend. |
| [`cmd/ahp-echo`](cmd/ahp-echo) | The demo server. |

A client action goes through these steps:

1. The connection decodes `dispatchAction`. If the channel does not exist, the host ignores the action, as the specification says.
2. The host looks up the action in the client's duplicate window.
3. The host decides whether the current state allows the action. A rejected action goes back to its sender only, with a reason.
4. The host applies the action with the official reducer and assigns the next `serverSeq`. It stores the action in the replay buffer and sends it to every subscriber. The sender gets it with its `origin` set.
5. The host reacts. It calls the backend, starts the next queued message, and updates the session summary and the root state.

All state changes happen under one lock, so the order of `serverSeq` is the order of state changes. Backend calls and network writes happen outside the lock. Each connection has a bounded outbound queue, so a slow client cannot block the host or other clients.

## Design decisions

The AHP specification leaves some server behavior open. go-ahp resolves each gap as follows.

### serverSeq epochs

`serverSeq` is `epoch << 32 | n`. The host takes a new epoch from its `EpochStore` at start, and another one after 2^32 actions. `FileEpochStore` writes the epoch atomically, so `serverSeq` keeps increasing across restarts. Epochs stop at 2^21 - 1, so every `serverSeq` stays at or below 2^53 - 1, the largest integer that JavaScript represents exactly.

### Replay or snapshots

Replay needs all of these conditions:

- This process knows the `clientId`.
- Each channel in the reconnect is the same channel the client subscribed to, not a newer one with the same URI.
- `lastSeenServerSeq` is not ahead of the host.
- The replay buffer still holds every action after the client's position on each channel.

Otherwise the reply holds fresh snapshots. When the buffer passes either bound (4096 actions or 16 MiB), it drops its oldest actions first. The property test shows that both paths give the same state.

### Duplicate actions

A duplicate has the same `clientId`, `clientSeq`, and content hash as an accepted action. The content hash is a SHA-256 of the channel and the canonical action. The host rejects a duplicate with the reason `duplicate`. The same `clientSeq` with different content is a new action, because clients such as the official Go client start `clientSeq` again on each connection. `initialize` clears the client's window, and `reconnect` keeps it, so a resend after a reconnect applies once.

### Rejections

A rejection gets its own `serverSeq` and goes only to the client that sent the action. It changes no state and the replay buffer does not keep it. The host also rejects actions that the official reducers cannot apply, such as a turn with an unparsable `startedAt`.

### activeClients grace period

When a connection drops, its client stays in each session's `activeClients` for `ActiveClientGrace` (30 seconds). A reconnect within that time that lists the session keeps the entry. A reconnect that omits the session, or an `unsubscribe`, removes the entry at once. When the host removes a client, it fails the client's running tool calls, because nothing else can finish them.

### Turn windows

A subscription can ask for only the newest turns with `view.turns`, and `fetchTurns` loads older pages. The host sends `chat/turnsLoaded` only to the connection that asked. It is not part of host state and it is not in the replay buffer. A `chat/truncated` action can name a turn older than a subscriber's window. In that case, the host first loads that turn into the subscriber. The truncation then gives the same result for every subscriber.

### Sessions and chats

Every new session gets a default chat. `createChat` works only for agents that declare `capabilities.multipleChats`. Forked chats and side chats are not supported yet.

### Queued and steering messages

The host starts the first queued message as a new turn at three times:

- A turn completes.
- A client queues a message while the chat is idle.
- The session becomes ready.

The host hands each steering message to the backend once. After the handoff, the host rejects edits and removals of that message.

### Session summaries

The host keeps each session's chat catalog and `inputNeeded` list in sync with its chats. The session status comes from the default chat, or else from the most recently changed chat. A chat that needs input wins over a chat with an error, and an error wins over other states. A session that failed to start is in error.

### Smaller choices

- If no offered protocol version matches, the host replies with error `-32005` and `data.supportedVersions`, then closes the connection.
- The host accepts the `windows` field of requests but never grants windowed delivery.
- `listSessions` orders sessions by `modifiedAt`, newest first, then by URI. Cursors are opaque.
- `Host.Dispatch` returns `ErrNoEffect` for a server action that changes nothing, and the host does not broadcast it. A client action that changes nothing is still accepted and echoed.

## Compatibility

- Protocol: AHP 1.1.0. The host negotiates any offered 1.x version and 0.9.x through `ahptypes.NegotiateProtocolVersion`, and it always sends the 1.1.0 message set.
- Official code: go-ahp reuses the official AHP Go client module [`github.com/microsoft/agent-host-protocol/clients/go`](https://github.com/microsoft/agent-host-protocol/tree/main/clients/go) v1.1.0. The wire types come from its `ahptypes` package, which is generated from the specification schema. State changes go through its `ahp` reducers, which upstream tests against the shared cross-language reducer cases. go-ahp reuses them so the host computes exactly what conforming clients compute. That module uses the MIT license, the same license as go-ahp.
- Wire format: required arrays encode as `[]`, never `null`. The host rejects JSON-RPC batch arrays. A binary WebSocket frame closes the connection, because AHP messages are text.
- JavaScript clients: `serverSeq` stays within the exact integer range of a JavaScript number.
- Go: 1.25 or later.

## Development

```bash
git clone https://github.com/gosuda/go-ahp
cd go-ahp
go test -race ./...
go vet ./...
gofmt -l .
```

CI runs the tests with `-race -shuffle=on` on Linux and macOS, with Go 1.25 and the latest stable Go. It also runs `gofmt -l`, `go mod tidy`, `go vet`, and `govulncheck`. All CI runners use [Depot](https://depot.dev).

The tests that matter most:

| Test | What it shows |
|---|---|
| `TestReconnectProperty` | Random server and client actions run while one client disconnects at random points, with small random replay buffers. After replay or snapshots, that client's state equals the host state and the state of a client that never disconnected. Every run must hit both paths. |
| `TestOfficialClientInterop` | The official `ahp` and `ahpws` packages run a plain turn, a tool confirmation, an input request, and a replay reconnect against the echo backend. |
| `TestFirstToolConfirmationWins` | Two clients answer one tool confirmation at the same time. Exactly one wins, and the backend hears about it once. |
| `TestDedupe` | A resent action applies once, also after a reconnect. |
| `TestVersionNegotiation` | Version selection, the `-32005` error, and connection close. |
| `TestActiveClientGrace` | The grace period on a fake clock (`testing/synctest`), and the failure of orphaned client tool calls. |
| `TestValidate` | The rules for client actions, case by case. |

### Contributing

Open an issue or a pull request on [GitHub](https://github.com/gosuda/go-ahp). Use [Conventional Commits](https://www.conventionalcommits.org/) messages, and run `go test -race ./...` and `go vet ./...` before you push.

## License

MIT. See [LICENSE](LICENSE).

go-ahp uses the same license as the official AHP Go client, which it depends on.
