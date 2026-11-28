// Package host implements the server side of the Agent Host Protocol: the
// authoritative state for the root, session, and chat channels, ordering of
// all actions under one serverSeq, validation of client actions, replay and
// snapshot reconnects, and the bridge to an agent [Backend].
//
// A [Host] serves any number of connections. Each connection is a
// [jsonrpc.Transport]; the wstransport package provides one over WebSocket
// and [jsonrpc.Pipe] provides one in memory.
package host

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"time"

	"github.com/gosuda/go-ahp/internal/reducer"
	"github.com/gosuda/go-ahp/jsonrpc"
	"github.com/microsoft/agent-host-protocol/clients/go/ahptypes"
)

// RootURI is the URI of the root channel and of connection-level messages.
const RootURI = ahptypes.RootResourceURI

// Defaults for [Config] fields left at zero.
const (
	DefaultReplayBufferActions = 4096
	DefaultReplayBufferBytes   = 16 << 20
	DefaultActiveClientGrace   = 30 * time.Second
	DefaultListSessionsLimit   = 100
	DefaultTurnsPageSize       = 50
	DefaultClientRecordLimit   = 1024
	DefaultDedupeWindow        = 256
)

// ErrClosed is returned by operations on a closed host.
var ErrClosed = errors.New("host: closed")

// ErrNoEffect is returned by [Host.Dispatch] when the reducer leaves the
// state unchanged, for example a delta for a turn that already ended. The
// action is not sent to clients.
var ErrNoEffect = errors.New("host: action has no effect on the current state")

// Config configures a [Host].
type Config struct {
	// Backend runs agents. It is required.
	Backend Backend
	// Agents are advertised in the root state. Sessions can only be created
	// for these providers. The first agent is the default provider.
	Agents []ahptypes.AgentInfo
	// ServerInfo is returned from initialize.
	ServerInfo *ahptypes.Implementation

	// EpochStore provides the serverSeq epoch. Nil means a new
	// [MemoryEpochStore].
	EpochStore EpochStore
	// ReplayBufferActions and ReplayBufferBytes bound the replay buffer by
	// number of actions and by encoded bytes. A reconnect whose gap is not
	// fully in the buffer gets snapshots instead of replay.
	ReplayBufferActions int
	ReplayBufferBytes   int
	// ActiveClientGrace is how long a client that disconnected without
	// reconnecting stays in SessionState.activeClients. Negative means remove
	// at once.
	ActiveClientGrace time.Duration
	// ListSessionsLimit is the default and maximum page size of
	// listSessions.
	ListSessionsLimit int
	// TurnsPageSize is the number of turns fetchTurns loads per call.
	TurnsPageSize int
	// ClientRecordLimit bounds how many disconnected clients the host
	// remembers for replay and deduplication.
	ClientRecordLimit int
	// DedupeWindow is the number of recent accepted clientSeq values kept per
	// client for duplicate detection.
	DedupeWindow int
	// MaxOutboundBytes bounds the bytes queued for one connection. A client
	// that falls further behind is disconnected. Zero means the jsonrpc
	// default.
	MaxOutboundBytes int

	// Logger receives diagnostics. Nil discards them.
	Logger *slog.Logger
	// Now returns the current time. Nil means time.Now.
	Now func() time.Time
	// NewID returns unique identifiers for chats and turns the host creates.
	// Nil means random UUIDs.
	NewID func() string
}

// Host is an AHP server. Create it with [New].
type Host struct {
	cfg     Config
	log     *slog.Logger
	backend Backend
	ctx     context.Context
	cancel  context.CancelFunc
	workers sync.WaitGroup
	rootQ   *serialQueue

	mu       sync.Mutex
	closed   bool
	epoch    uint32
	n        uint64
	inc      uint64
	root     ahptypes.RootState
	rootSubs map[*conn]struct{}
	sessions map[string]*sessionEntry
	chats    map[string]*chatEntry
	ring     *replayRing
	clients  map[string]*clientRecord
	conns    map[*conn]struct{}
	touch    uint64
}

type sessionEntry struct {
	uri       string
	inc       uint64
	state     *ahptypes.SessionState
	createdAt string
	subs      map[*conn]struct{}
	published ahptypes.SessionSummary
	ctx       context.Context
	cancel    context.CancelFunc
	queue     *serialQueue
}

type chatEntry struct {
	uri        string
	inc        uint64
	session    *sessionEntry
	state      *ahptypes.ChatState
	subs       map[*conn]struct{}
	turn       *Turn
	turnCancel context.CancelFunc
	delivered  map[string][]byte
}

// New returns a host. It takes a serverSeq epoch from cfg.EpochStore.
func New(cfg Config) (*Host, error) {
	if cfg.Backend == nil {
		return nil, errors.New("host: Config.Backend is required")
	}
	if cfg.EpochStore == nil {
		cfg.EpochStore = &MemoryEpochStore{}
	}
	setDefault(&cfg.ReplayBufferActions, DefaultReplayBufferActions)
	setDefault(&cfg.ReplayBufferBytes, DefaultReplayBufferBytes)
	setDefault(&cfg.ListSessionsLimit, DefaultListSessionsLimit)
	setDefault(&cfg.TurnsPageSize, DefaultTurnsPageSize)
	setDefault(&cfg.ClientRecordLimit, DefaultClientRecordLimit)
	setDefault(&cfg.DedupeWindow, DefaultDedupeWindow)
	if cfg.ActiveClientGrace == 0 {
		cfg.ActiveClientGrace = DefaultActiveClientGrace
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.NewID == nil {
		cfg.NewID = newUUID
	}
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	epoch, err := cfg.EpochStore.NextEpoch()
	if err != nil {
		return nil, err
	}
	if epoch == 0 || epoch > MaxEpoch {
		return nil, fmt.Errorf("host: epoch store returned out-of-range epoch %d", epoch)
	}
	agents, err := copyJSON(cfg.Agents)
	if err != nil {
		return nil, fmt.Errorf("host: encode agents: %w", err)
	}
	zero := int64(0)
	ctx, cancel := context.WithCancel(context.Background())
	h := &Host{
		cfg:      cfg,
		log:      log,
		backend:  cfg.Backend,
		ctx:      ctx,
		cancel:   cancel,
		epoch:    epoch,
		inc:      1,
		root:     ahptypes.RootState{Agents: agents, ActiveSessions: &zero},
		rootSubs: map[*conn]struct{}{},
		sessions: map[string]*sessionEntry{},
		chats:    map[string]*chatEntry{},
		clients:  map[string]*clientRecord{},
		conns:    map[*conn]struct{}{},
	}
	h.rootQ = newSerialQueue(h)
	reducer.NormalizeRoot(&h.root)
	h.ring = newReplayRing(cfg.ReplayBufferActions, cfg.ReplayBufferBytes, h.currentSeq())
	return h, nil
}

func setDefault(v *int, def int) {
	if *v <= 0 {
		*v = def
	}
}

// Close disconnects every client, cancels backend contexts, and waits for
// queued backend calls to return.
func (h *Host) Close() error {
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return nil
	}
	h.closed = true
	conns := make([]*conn, 0, len(h.conns))
	for c := range h.conns {
		conns = append(conns, c)
	}
	for _, rec := range h.clients {
		rec.stopGrace()
	}
	h.mu.Unlock()
	h.cancel()
	for _, c := range conns {
		_ = c.rpc.Close()
	}
	h.workers.Wait()
	return nil
}

// ServeConn serves one client connection until it closes or ctx is
// cancelled. It returns the reason the connection ended.
func (h *Host) ServeConn(ctx context.Context, t jsonrpc.Transport) error {
	c := &conn{h: h, subs: map[string]struct{}{}}
	c.rpc = jsonrpc.NewConn(t, jsonrpc.Options{Handler: c, MaxOutboundBytes: h.cfg.MaxOutboundBytes})
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		_ = t.Close()
		return ErrClosed
	}
	h.conns[c] = struct{}{}
	h.mu.Unlock()
	err := c.rpc.Run(ctx)
	h.disconnected(c)
	return err
}

// ServerSeq returns the serverSeq of the most recent action.
func (h *Host) ServerSeq() int64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.currentSeq()
}

// RootState returns a copy of the root state.
func (h *Host) RootState() ahptypes.RootState {
	h.mu.Lock()
	defer h.mu.Unlock()
	s, _ := copyJSON(h.root)
	return s
}

// SessionState returns a copy of a session's state.
func (h *Host) SessionState(uri string) (ahptypes.SessionState, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	se, ok := h.sessions[uri]
	if !ok {
		return ahptypes.SessionState{}, false
	}
	s, _ := copyJSON(*se.state)
	return s, true
}

// ChatState returns a copy of a chat's state.
func (h *Host) ChatState(uri string) (ahptypes.ChatState, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	ce, ok := h.chats[uri]
	if !ok {
		return ahptypes.ChatState{}, false
	}
	s, _ := copyJSON(*ce.state)
	return s, true
}

// Dispatch applies a server action to a channel and sends it to the
// channel's subscribers. The Type field of the action struct may be left
// empty; Dispatch fills it in. It returns the action's serverSeq.
//
// Dispatch is how a backend reports agent progress. It is safe for
// concurrent use. It fails for an unknown channel, an action that does not
// belong to the channel's kind, input that the reducers cannot apply safely,
// and an action that leaves the state unchanged ([ErrNoEffect]).
func (h *Host) Dispatch(channel string, action ahptypes.StateAction) (int64, error) {
	if err := reducer.FillType(action); err != nil {
		return 0, err
	}
	canon, err := json.Marshal(action)
	if err != nil {
		return 0, fmt.Errorf("host: encode action: %w", err)
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return 0, ErrClosed
	}
	seq, _, err := h.commit(channel, canon, commitOpts{src: srcBackend})
	return seq, err
}

// SetAgents replaces the advertised agents with root/agentsChanged.
func (h *Host) SetAgents(agents []ahptypes.AgentInfo) error {
	if agents == nil {
		agents = []ahptypes.AgentInfo{}
	}
	_, err := h.Dispatch(RootURI, ahptypes.StateAction{Value: &ahptypes.RootAgentsChangedAction{Agents: agents}})
	return err
}

// seq returns a fresh serverSeq. The caller holds h.mu.
func (h *Host) nextSeq() int64 {
	if h.n == 1<<32-1 {
		if epoch, err := h.cfg.EpochStore.NextEpoch(); err == nil && epoch > h.epoch && epoch <= MaxEpoch {
			h.epoch, h.n = epoch, 0
		} else {
			// Without a new epoch the sequence would wrap. Stopping is safer
			// than sending a serverSeq that goes back.
			panic(fmt.Sprintf("host: serverSeq epoch %d exhausted: %v", h.epoch, err))
		}
	}
	h.n++
	return h.currentSeq()
}

func (h *Host) currentSeq() int64 { return int64(h.epoch)<<32 | int64(h.n) }

func (h *Host) nextInc() uint64 {
	h.inc++
	return h.inc
}

func (h *Host) now() time.Time { return h.cfg.Now() }

// timestamp formats t the way JavaScript's Date.toISOString does.
func timestamp(t time.Time) string { return t.UTC().Format("2006-01-02T15:04:05.000Z07:00") }

func (h *Host) agent(provider string) (ahptypes.AgentInfo, bool) {
	for _, a := range h.root.Agents {
		if a.Provider == provider {
			return a, true
		}
	}
	return ahptypes.AgentInfo{}, false
}

// copyJSON deep-copies v through its JSON encoding, which is how the wire
// sees it.
func copyJSON[T any](v T) (T, error) {
	var out T
	b, err := json.Marshal(v)
	if err != nil {
		return out, err
	}
	err = json.Unmarshal(b, &out)
	return out, err
}

func newUUID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

// serialQueue runs functions one at a time, in order, on a goroutine that
// exists only while the queue has work.
type serialQueue struct {
	h       *Host
	mu      sync.Mutex
	queue   []func()
	running bool
}

func newSerialQueue(h *Host) *serialQueue { return &serialQueue{h: h} }

func (q *serialQueue) push(f func()) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.queue = append(q.queue, f)
	if !q.running {
		q.running = true
		q.h.workers.Add(1)
		go q.run()
	}
}

func (q *serialQueue) run() {
	defer q.h.workers.Done()
	for {
		q.mu.Lock()
		if len(q.queue) == 0 {
			q.running = false
			q.mu.Unlock()
			return
		}
		f := q.queue[0]
		q.queue[0] = nil
		q.queue = q.queue[1:]
		q.mu.Unlock()
		q.call(f)
	}
}

func (q *serialQueue) call(f func()) {
	defer func() {
		if r := recover(); r != nil {
			q.h.log.Error("backend call panicked", "panic", r)
		}
	}()
	f()
}
