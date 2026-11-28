package host

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/gosuda/go-ahp/jsonrpc"
	"github.com/microsoft/agent-host-protocol/clients/go/ahptypes"
)

// conn is one client connection. All fields except rpc are guarded by h.mu.
type conn struct {
	h   *Host
	rpc *jsonrpc.Conn

	ready      bool // initialize or reconnect succeeded
	gone       bool // disconnected or superseded
	superseded bool
	clientID   string
	rec        *clientRecord
	subs       map[string]struct{}
}

func (c *conn) send(msg []byte) {
	if !c.gone {
		_ = c.rpc.SendRaw(msg)
	}
}

func rpcError(code int32, format string, args ...any) *jsonrpc.Error {
	return jsonrpc.Errorf(int64(code), format, args...)
}

func decodeParams(raw json.RawMessage, v any) error {
	if len(raw) == 0 {
		return rpcError(ahptypes.ErrorCodeInvalidParams, "params are required")
	}
	if err := json.Unmarshal(raw, v); err != nil {
		return rpcError(ahptypes.ErrorCodeInvalidParams, "invalid params: %v", err)
	}
	return nil
}

// Handle implements jsonrpc.Handler. The jsonrpc connection calls it for one
// message at a time, so messages from a client are processed in order.
func (c *conn) Handle(ctx context.Context, req *jsonrpc.Request, reply jsonrpc.Replier) {
	h := c.h
	switch req.Method {
	case "dispatchAction":
		h.handleDispatch(c, req.Params)
		return
	case "unsubscribe":
		var p ahptypes.UnsubscribeParams
		if decodeParams(req.Params, &p) == nil {
			h.handleUnsubscribe(c, p.Channel)
		}
		return
	}
	if req.IsNotification() {
		return
	}
	switch req.Method {
	case "initialize":
		var p ahptypes.InitializeParams
		if err := decodeParams(req.Params, &p); err != nil {
			reply(nil, err)
			return
		}
		h.handleInitialize(c, &p, reply)
	case "reconnect":
		var p ahptypes.ReconnectParams
		if err := decodeParams(req.Params, &p); err != nil {
			reply(nil, err)
			return
		}
		h.handleReconnect(c, &p, reply)
	case "ping":
		reply(nil, nil)
	default:
		handler, ok := commands[req.Method]
		if !ok {
			reply(nil, rpcError(ahptypes.ErrorCodeMethodNotFound, "method not supported: %s", req.Method))
			return
		}
		h.mu.Lock()
		defer h.mu.Unlock()
		if err := h.checkReady(c); err != nil {
			reply(nil, err)
			return
		}
		result, err := handler(h, c, req.Params)
		if err != nil {
			reply(nil, err)
			return
		}
		reply(result, nil)
	}
}

// commands are the requests that need an initialized connection. They run
// with h.mu held, so their replies are ordered with action broadcasts.
var commands = map[string]func(h *Host, c *conn, params json.RawMessage) (any, error){
	"subscribe":      (*Host).cmdSubscribe,
	"createSession":  (*Host).cmdCreateSession,
	"disposeSession": (*Host).cmdDisposeSession,
	"createChat":     (*Host).cmdCreateChat,
	"disposeChat":    (*Host).cmdDisposeChat,
	"listSessions":   (*Host).cmdListSessions,
	"fetchTurns":     (*Host).cmdFetchTurns,
}

func (h *Host) checkReady(c *conn) error {
	if h.closed {
		return rpcError(ahptypes.ErrorCodeInternalError, "host is shutting down")
	}
	if !c.ready {
		return rpcError(ahptypes.ErrorCodeInvalidRequest, "initialize or reconnect first")
	}
	return nil
}

// disconnected cleans up after a connection ends.
func (h *Host) disconnected(c *conn) {
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.conns, c)
	if c.gone {
		return
	}
	c.gone = true
	h.dropSubscriptions(c)
	if c.rec != nil && c.rec.conn == c {
		c.rec.conn = nil
		if !h.closed {
			h.startGrace(c.rec)
		}
	}
}

// dropSubscriptions removes c from every channel's subscriber set.
func (h *Host) dropSubscriptions(c *conn) {
	for uri := range c.subs {
		if subs := h.subscribers(uri); subs != nil {
			delete(subs, c)
		}
	}
	clear(c.subs)
}

// subscribers returns the subscriber set of an existing channel, or nil.
func (h *Host) subscribers(uri string) map[*conn]struct{} {
	if uri == RootURI {
		return h.rootSubs
	}
	if se, ok := h.sessions[uri]; ok {
		return se.subs
	}
	if ce, ok := h.chats[uri]; ok {
		return ce.subs
	}
	return nil
}

// channelInc returns the incarnation of an existing channel.
func (h *Host) channelInc(uri string) (uint64, bool) {
	if uri == RootURI {
		return 1, true
	}
	if se, ok := h.sessions[uri]; ok {
		return se.inc, true
	}
	if ce, ok := h.chats[uri]; ok {
		return ce.inc, true
	}
	return 0, false
}

// bindClient attaches c to the record for clientID, superseding an older
// connection of the same client.
func (h *Host) bindClient(c *conn, clientID string) *clientRecord {
	rec := h.clientRecord(clientID)
	if old := rec.conn; old != nil && old != c {
		old.gone, old.superseded = true, true
		h.dropSubscriptions(old)
		_ = old.rpc.Close()
	}
	rec.conn = c
	c.rec = rec
	c.clientID = clientID
	c.ready = true
	return rec
}

var errNotFound = errors.New("not found")
