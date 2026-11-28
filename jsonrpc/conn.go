package jsonrpc

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
)

// DefaultMaxOutboundBytes is the default limit on queued outbound bytes per
// connection.
const DefaultMaxOutboundBytes = 64 << 20

// Options configures a [Conn].
type Options struct {
	// Handler receives incoming requests and notifications. If nil, requests
	// get MethodNotFound errors and notifications are dropped.
	Handler Handler
	// MaxOutboundBytes bounds the bytes queued for writing. When an enqueue
	// would exceed it, the connection closes with [ErrOutboundLimit] instead
	// of blocking the sender. Zero means [DefaultMaxOutboundBytes]; a
	// negative value disables the limit.
	MaxOutboundBytes int
}

// Conn is one side of a JSON-RPC 2.0 connection. Create it with [NewConn]
// and start it with [Conn.Run].
//
// Writes never block the caller: every outgoing message is appended to a
// per-connection queue that a writer goroutine drains in order. This lets a
// server broadcast to many peers while holding its own locks, and keeps the
// relative order of replies and notifications exactly as they were queued.
type Conn struct {
	t        Transport
	handler  Handler
	maxBytes int

	ctx    context.Context
	cancel context.CancelFunc

	mu          sync.Mutex
	queue       [][]byte
	queuedBytes int
	drainClose  bool
	closed      bool
	closeErr    error
	pending     map[uint64]chan response

	wake      chan struct{}
	done      chan struct{}
	started   atomic.Bool
	nextID    atomic.Uint64
	closeOnce sync.Once
}

type response struct {
	result json.RawMessage
	err    *Error
}

// NewConn returns a connection over t. It does not start reading or writing
// until [Conn.Run] is called.
func NewConn(t Transport, opts Options) *Conn {
	max := opts.MaxOutboundBytes
	if max == 0 {
		max = DefaultMaxOutboundBytes
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Conn{
		t:        t,
		handler:  opts.Handler,
		maxBytes: max,
		ctx:      ctx,
		cancel:   cancel,
		pending:  make(map[uint64]chan response),
		wake:     make(chan struct{}, 1),
		done:     make(chan struct{}),
	}
}

// Run reads and dispatches messages until the connection closes, then
// returns the close reason. Cancelling ctx closes the connection. Run must be
// called at most once.
func (c *Conn) Run(ctx context.Context) error {
	if !c.started.CompareAndSwap(false, true) {
		return errors.New("jsonrpc: Run called twice")
	}
	stop := context.AfterFunc(ctx, func() { c.closeWith(ctx.Err()) })
	defer stop()
	go c.writeLoop()
	for {
		data, err := c.t.ReadMessage(c.ctx)
		if err != nil {
			c.closeWith(err)
			break
		}
		c.handleMessage(data)
	}
	<-c.done
	return c.Err()
}

// Done is closed when the connection has closed.
func (c *Conn) Done() <-chan struct{} { return c.done }

// Context returns a context that is cancelled when the connection closes.
func (c *Conn) Context() context.Context { return c.ctx }

// Err returns the reason the connection closed, or nil while it is open. A
// connection closed by [Conn.Close] reports [ErrClosed].
func (c *Conn) Err() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closeErr
}

// Close closes the connection immediately and drops queued messages.
func (c *Conn) Close() error {
	c.closeWith(ErrClosed)
	return nil
}

// CloseAfterFlush writes every message already queued and then closes the
// connection. Messages queued after the call are dropped.
func (c *Conn) CloseAfterFlush() {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	c.drainClose = true
	c.mu.Unlock()
	c.signal()
}

func (c *Conn) closeWith(err error) {
	c.closeOnce.Do(func() {
		if err == nil {
			err = ErrClosed
		}
		c.mu.Lock()
		c.closed = true
		c.closeErr = err
		c.queue = nil
		c.queuedBytes = 0
		pending := c.pending
		c.pending = nil
		c.mu.Unlock()
		c.cancel()
		_ = c.t.Close()
		for _, ch := range pending {
			close(ch)
		}
		close(c.done)
	})
}

func (c *Conn) signal() {
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

// SendRaw queues one already encoded JSON-RPC message. It returns
// [ErrClosed] if the connection is closed and [ErrOutboundLimit] if the
// message would exceed the outbound limit, in which case the connection is
// closed.
func (c *Conn) SendRaw(data []byte) error {
	c.mu.Lock()
	if c.closed || c.drainClose {
		c.mu.Unlock()
		return ErrClosed
	}
	if c.maxBytes > 0 && c.queuedBytes+len(data) > c.maxBytes {
		c.mu.Unlock()
		c.closeWith(ErrOutboundLimit)
		return ErrOutboundLimit
	}
	c.queue = append(c.queue, data)
	c.queuedBytes += len(data)
	c.mu.Unlock()
	c.signal()
	return nil
}

// Notify queues a notification. params is encoded before Notify returns, so
// the caller may reuse it.
func (c *Conn) Notify(method string, params any) error {
	b, err := EncodeNotification(method, params)
	if err != nil {
		return err
	}
	return c.SendRaw(b)
}

// Call sends a request and waits for its response. On success the result is
// decoded into result unless result is nil. A JSON-RPC error response is
// returned as an *Error.
func (c *Conn) Call(ctx context.Context, method string, params any, result any) error {
	raw, err := marshalParams(params)
	if err != nil {
		return err
	}
	id := c.nextID.Add(1)
	ch := make(chan response, 1)
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return ErrClosed
	}
	c.pending[id] = ch
	c.mu.Unlock()
	msg, err := json.Marshal(outgoing{JSONRPC: "2.0", ID: json.RawMessage(strconv.FormatUint(id, 10)), Method: method, Params: raw})
	if err != nil {
		c.forget(id)
		return err
	}
	if err := c.SendRaw(msg); err != nil {
		c.forget(id)
		return err
	}
	select {
	case resp, ok := <-ch:
		if !ok {
			return c.closedErr()
		}
		if resp.err != nil {
			return resp.err
		}
		if result != nil && len(resp.result) > 0 && !bytes.Equal(resp.result, nullJSON) {
			if err := json.Unmarshal(resp.result, result); err != nil {
				return fmt.Errorf("jsonrpc: decode %s result: %w", method, err)
			}
		}
		return nil
	case <-ctx.Done():
		c.forget(id)
		return ctx.Err()
	}
}

func (c *Conn) closedErr() error {
	if err := c.Err(); err != nil && !errors.Is(err, ErrClosed) {
		return fmt.Errorf("%w: %w", ErrClosed, err)
	}
	return ErrClosed
}

func (c *Conn) forget(id uint64) {
	c.mu.Lock()
	if c.pending != nil {
		delete(c.pending, id)
	}
	c.mu.Unlock()
}

func (c *Conn) writeLoop() {
	for {
		c.mu.Lock()
		for len(c.queue) == 0 && !c.closed {
			if c.drainClose {
				c.mu.Unlock()
				c.closeWith(ErrClosed)
				return
			}
			c.mu.Unlock()
			select {
			case <-c.wake:
			case <-c.done:
				return
			}
			c.mu.Lock()
		}
		if c.closed {
			c.mu.Unlock()
			return
		}
		batch := c.queue
		c.queue = nil
		c.mu.Unlock()
		for _, msg := range batch {
			if err := c.t.WriteMessage(c.ctx, msg); err != nil {
				c.closeWith(err)
				return
			}
			c.mu.Lock()
			c.queuedBytes -= len(msg)
			c.mu.Unlock()
		}
	}
}

func (c *Conn) handleMessage(data []byte) {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) > 0 && trimmed[0] == '[' {
		_ = c.SendRaw(encodeResponse(nullJSON, nil, Errorf(CodeInvalidRequest, "batch requests are not supported")))
		return
	}
	var msg incoming
	if err := json.Unmarshal(trimmed, &msg); err != nil {
		_ = c.SendRaw(encodeResponse(nullJSON, nil, Errorf(CodeParseError, "parse error: %v", err)))
		return
	}
	hasID := len(msg.ID) > 0
	if hasID && !validID(msg.ID) {
		_ = c.SendRaw(encodeResponse(nullJSON, nil, Errorf(CodeInvalidRequest, "invalid id")))
		return
	}
	if msg.JSONRPC == nil || *msg.JSONRPC != "2.0" {
		if hasID && msg.Method != nil {
			_ = c.SendRaw(encodeResponse(msg.ID, nil, Errorf(CodeInvalidRequest, `jsonrpc member must be "2.0"`)))
		}
		return
	}
	switch {
	case msg.Method != nil:
		req := &Request{Method: *msg.Method, Params: msg.Params}
		if hasID {
			req.ID = msg.ID
		}
		c.dispatch(req)
	case hasID && (msg.Result != nil || msg.Error != nil):
		c.deliver(msg)
	default:
		if hasID {
			_ = c.SendRaw(encodeResponse(msg.ID, nil, Errorf(CodeInvalidRequest, "message is neither a request nor a response")))
		}
	}
}

func (c *Conn) dispatch(req *Request) {
	reply := c.replier(req)
	if c.handler == nil {
		reply(nil, Errorf(CodeMethodNotFound, "method not found: %s", req.Method))
		return
	}
	defer func() {
		if r := recover(); r != nil {
			reply(nil, Errorf(CodeInternalError, "internal error"))
		}
	}()
	c.handler.Handle(c.ctx, req, reply)
}

func (c *Conn) replier(req *Request) Replier {
	if req.IsNotification() {
		return func(any, error) {}
	}
	var once atomic.Bool
	id := req.ID
	return func(result any, err error) {
		if !once.CompareAndSwap(false, true) {
			return
		}
		_ = c.SendRaw(encodeResponse(id, result, err))
	}
}

func (c *Conn) deliver(msg incoming) {
	id, err := strconv.ParseUint(string(bytes.TrimSpace(msg.ID)), 10, 64)
	if err != nil {
		return
	}
	c.mu.Lock()
	ch, ok := c.pending[id]
	if ok {
		delete(c.pending, id)
	}
	c.mu.Unlock()
	if !ok {
		return
	}
	var resp response
	if msg.Error != nil && !bytes.Equal(bytes.TrimSpace(msg.Error), nullJSON) {
		var e Error
		if err := json.Unmarshal(msg.Error, &e); err != nil {
			e = Error{Code: CodeInternalError, Message: "malformed error object"}
		}
		resp.err = &e
	} else {
		resp.result = msg.Result
	}
	ch <- resp
}
