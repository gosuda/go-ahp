// Package jsonrpc implements a bidirectional JSON-RPC 2.0 peer over a
// message transport.
//
// Both sides of a [Conn] may send requests and notifications, so the peer
// correlates request ids in both directions: ids it sends are matched against
// incoming responses, and ids it receives are echoed back verbatim in its
// replies. Each transport message carries exactly one JSON-RPC message, which
// is how AHP frames messages on WebSocket text frames. Batch arrays are
// rejected with an InvalidRequest error.
package jsonrpc

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
)

// Standard JSON-RPC 2.0 error codes.
const (
	CodeParseError     int64 = -32700
	CodeInvalidRequest int64 = -32600
	CodeMethodNotFound int64 = -32601
	CodeInvalidParams  int64 = -32602
	CodeInternalError  int64 = -32603
)

// ErrClosed is returned by operations on a closed connection or transport.
var ErrClosed = errors.New("jsonrpc: connection closed")

// ErrOutboundLimit is the close reason of a connection whose queued outbound
// messages exceeded [Options.MaxOutboundBytes]. It usually means the peer
// reads more slowly than the local side writes.
var ErrOutboundLimit = errors.New("jsonrpc: outbound queue limit exceeded")

// Transport carries complete JSON-RPC messages. Implementations must deliver
// messages reliably and in order.
//
// A [Conn] calls ReadMessage from one goroutine and WriteMessage from another
// goroutine, so ReadMessage and WriteMessage may run at the same time, but
// neither is called concurrently with itself. Close may be called at any time
// and must unblock pending reads and writes.
type Transport interface {
	ReadMessage(ctx context.Context) ([]byte, error)
	WriteMessage(ctx context.Context, data []byte) error
	Close() error
}

// Error is a JSON-RPC error object. Handlers return it to send a specific
// error code; any other error becomes an InternalError response.
type Error struct {
	Code    int64           `json:"code"`
	Message string          `json:"message"`
	Data    json.RawMessage `json:"data,omitempty"`
}

// Errorf returns an *Error with the given code and a formatted message.
func Errorf(code int64, format string, args ...any) *Error {
	return &Error{Code: code, Message: fmt.Sprintf(format, args...)}
}

// WithData returns a copy of e whose data member is the JSON encoding of v.
// If v cannot be encoded, the copy has no data member.
func (e *Error) WithData(v any) *Error {
	out := *e
	if b, err := json.Marshal(v); err == nil {
		out.Data = b
	}
	return &out
}

func (e *Error) Error() string {
	return fmt.Sprintf("jsonrpc: error %d: %s", e.Code, e.Message)
}

// Request is an incoming request or notification.
type Request struct {
	// ID is the raw JSON id of a request, echoed back in the reply. It is nil
	// for a notification.
	ID     json.RawMessage
	Method string
	// Params is the raw params member, or nil when absent.
	Params json.RawMessage
}

// IsNotification reports whether r carries no id and so expects no reply.
func (r *Request) IsNotification() bool { return r.ID == nil }

// Replier sends the reply to a request. It must be called exactly once per
// request; later calls are ignored. A non-nil err sends an error response:
// an *Error keeps its code, any other error becomes an InternalError. A nil
// err sends result as the success result, where a nil result encodes as
// JSON null.
//
// For notifications the Replier does nothing.
type Replier func(result any, err error)

// Handler handles incoming requests and notifications.
//
// A [Conn] calls Handle for one message at a time, in the order the messages
// arrive, and does not read the next message until Handle returns. Handle may
// call reply before it returns or later from another goroutine, which lets a
// handler keep message ordering for its quick work while slow work completes
// in the background.
type Handler interface {
	Handle(ctx context.Context, req *Request, reply Replier)
}

// HandlerFunc adapts a function to the [Handler] interface.
type HandlerFunc func(ctx context.Context, req *Request, reply Replier)

// Handle calls f(ctx, req, reply).
func (f HandlerFunc) Handle(ctx context.Context, req *Request, reply Replier) { f(ctx, req, reply) }

// outgoing is the wire shape of every message this package writes.
type outgoing struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method,omitempty"`
	Params  json.RawMessage `json:"params,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *Error          `json:"error,omitempty"`
}

// incoming is the wire shape used to classify a received message.
type incoming struct {
	JSONRPC *string         `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Method  *string         `json:"method"`
	Params  json.RawMessage `json:"params"`
	Result  json.RawMessage `json:"result"`
	Error   json.RawMessage `json:"error"`
}

var nullJSON = json.RawMessage("null")

// EncodeNotification returns the encoded JSON-RPC notification for method
// and params. The result can be sent to many connections with
// [Conn.SendRaw], which avoids encoding a broadcast once per peer.
func EncodeNotification(method string, params any) ([]byte, error) {
	raw, err := marshalParams(params)
	if err != nil {
		return nil, err
	}
	return json.Marshal(outgoing{JSONRPC: "2.0", Method: method, Params: raw})
}

func marshalParams(params any) (json.RawMessage, error) {
	if params == nil {
		return nil, nil
	}
	if raw, ok := params.(json.RawMessage); ok {
		return raw, nil
	}
	b, err := json.Marshal(params)
	if err != nil {
		return nil, fmt.Errorf("jsonrpc: encode params: %w", err)
	}
	return b, nil
}

func encodeResponse(id json.RawMessage, result any, err error) []byte {
	msg := outgoing{JSONRPC: "2.0", ID: id}
	if err != nil {
		var rpcErr *Error
		if !errors.As(err, &rpcErr) {
			rpcErr = &Error{Code: CodeInternalError, Message: err.Error()}
		}
		msg.Error = rpcErr
	} else {
		raw, encErr := marshalParams(result)
		if encErr != nil {
			msg.Error = &Error{Code: CodeInternalError, Message: encErr.Error()}
		} else if raw == nil {
			msg.Result = nullJSON
		} else {
			msg.Result = raw
		}
	}
	b, encErr := json.Marshal(msg)
	if encErr != nil {
		// The id and error message are always encodable, so this only fails
		// for a malformed result that slipped past marshalParams.
		b, _ = json.Marshal(outgoing{JSONRPC: "2.0", ID: id, Error: &Error{Code: CodeInternalError, Message: "jsonrpc: encode response"}})
	}
	return b
}

// validID reports whether raw is a JSON string, number, or null.
func validID(raw json.RawMessage) bool {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 {
		return false
	}
	switch c := raw[0]; {
	case c == '"':
		var s string
		return json.Unmarshal(raw, &s) == nil
	case c == 'n':
		return bytes.Equal(raw, nullJSON)
	case c == '-' || (c >= '0' && c <= '9'):
		var n json.Number
		return json.Unmarshal(raw, &n) == nil
	}
	return false
}
