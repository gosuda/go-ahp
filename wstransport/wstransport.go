// Package wstransport carries AHP over WebSocket, one JSON-RPC message per
// text frame, as the AHP transport specification describes.
//
// [NewHandler] authenticates a request and checks its Origin header before
// it upgrades the connection, so an unauthenticated or cross-site request
// never reaches the protocol layer. [Dial] connects a Go client.
package wstransport

import (
	"context"
	"crypto/subtle"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"path"
	"strings"
	"time"

	"github.com/coder/websocket"

	"github.com/gosuda/go-ahp/jsonrpc"
)

// DefaultReadLimit is the default largest inbound frame, in bytes.
const DefaultReadLimit = 32 << 20

// Transport is a [jsonrpc.Transport] over one WebSocket connection.
type Transport struct {
	c *websocket.Conn
}

// New wraps an established WebSocket connection.
func New(c *websocket.Conn) *Transport { return &Transport{c: c} }

// ReadMessage returns the next text frame. Binary frames close the
// connection, because AHP sends JSON-RPC as text.
func (t *Transport) ReadMessage(ctx context.Context) ([]byte, error) {
	typ, data, err := t.c.Read(ctx)
	if err != nil {
		return nil, err
	}
	if typ != websocket.MessageText {
		t.c.Close(websocket.StatusUnsupportedData, "AHP messages must be text frames")
		return nil, errors.New("wstransport: received a binary frame")
	}
	return data, nil
}

// WriteMessage sends data as one text frame.
func (t *Transport) WriteMessage(ctx context.Context, data []byte) error {
	return t.c.Write(ctx, websocket.MessageText, data)
}

// Close starts the WebSocket closing handshake and returns without waiting
// for the peer, so it never blocks the caller.
func (t *Transport) Close() error {
	go t.c.Close(websocket.StatusNormalClosure, "")
	return nil
}

// Options configures [NewHandler].
type Options struct {
	// Token is a shared secret. A client presents it as
	// "Authorization: Bearer <token>" or, for browsers that cannot set
	// headers on a WebSocket request, as the "token" query parameter.
	Token string
	// Authorize, if set, decides whether a request may connect. It runs
	// instead of the Token check.
	Authorize func(r *http.Request) bool
	// AllowAnonymous accepts requests without credentials. Without Token,
	// Authorize, or AllowAnonymous, NewHandler returns an error, so a
	// misconfigured server does not start open.
	AllowAnonymous bool
	// OriginPatterns lists the hosts that may connect from a browser, in
	// the pattern syntax of path.Match, for example "localhost:*" or
	// "*.example.com". The request's own host is always allowed. Requests
	// without an Origin header come from non-browser clients and are
	// allowed.
	OriginPatterns []string
	// ReadLimit is the largest inbound frame in bytes. Zero means
	// DefaultReadLimit.
	ReadLimit int64
	// PingInterval sends WebSocket pings at this interval and closes the
	// connection when one fails. Zero disables pings.
	PingInterval time.Duration
}

// NewHandler returns an HTTP handler that upgrades authorized requests to
// WebSocket and calls serve with the connection. serve runs until the
// connection should close.
func NewHandler(serve func(ctx context.Context, t jsonrpc.Transport) error, opts Options) (http.Handler, error) {
	if opts.Token == "" && opts.Authorize == nil && !opts.AllowAnonymous {
		return nil, errors.New("wstransport: set Token, Authorize, or AllowAnonymous")
	}
	for _, p := range opts.OriginPatterns {
		if _, err := path.Match(p, ""); err != nil {
			return nil, fmt.Errorf("wstransport: bad origin pattern %q: %w", p, err)
		}
	}
	if opts.ReadLimit <= 0 {
		opts.ReadLimit = DefaultReadLimit
	}
	return &handler{serve: serve, opts: opts}, nil
}

type handler struct {
	serve func(ctx context.Context, t jsonrpc.Transport) error
	opts  Options
}

func (h *handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if !originAllowed(r, h.opts.OriginPatterns) {
		http.Error(w, "origin not allowed", http.StatusForbidden)
		return
	}
	if !h.authorized(r) {
		w.Header().Set("WWW-Authenticate", `Bearer realm="ahp"`)
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	c, err := websocket.Accept(w, r, &websocket.AcceptOptions{
		// The Origin check above already ran with the same patterns.
		OriginPatterns: h.opts.OriginPatterns,
	})
	if err != nil {
		return
	}
	c.SetReadLimit(h.opts.ReadLimit)
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	if h.opts.PingInterval > 0 {
		go keepAlive(ctx, c, h.opts.PingInterval)
	}
	_ = h.serve(ctx, New(c))
	c.Close(websocket.StatusNormalClosure, "")
}

func (h *handler) authorized(r *http.Request) bool {
	if h.opts.Authorize != nil {
		return h.opts.Authorize(r)
	}
	if h.opts.Token == "" {
		return h.opts.AllowAnonymous
	}
	got := ""
	if auth := r.Header.Get("Authorization"); auth != "" {
		scheme, cred, ok := strings.Cut(auth, " ")
		if ok && strings.EqualFold(scheme, "Bearer") {
			got = strings.TrimSpace(cred)
		}
	} else {
		got = r.URL.Query().Get("token")
	}
	return subtle.ConstantTimeCompare([]byte(got), []byte(h.opts.Token)) == 1
}

func originAllowed(r *http.Request, patterns []string) bool {
	origin := r.Header.Get("Origin")
	if origin == "" {
		return true
	}
	u, err := url.Parse(origin)
	if err != nil || u.Host == "" {
		return false
	}
	if strings.EqualFold(u.Host, r.Host) {
		return true
	}
	for _, p := range patterns {
		if ok, _ := path.Match(strings.ToLower(p), strings.ToLower(u.Host)); ok {
			return true
		}
	}
	return false
}

func keepAlive(ctx context.Context, c *websocket.Conn, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			pctx, cancel := context.WithTimeout(ctx, every)
			err := c.Ping(pctx)
			cancel()
			if err != nil {
				c.CloseNow()
				return
			}
		}
	}
}

// DialOptions configures [Dial].
type DialOptions struct {
	// Token is sent as "Authorization: Bearer <token>" when set.
	Token string
	// Header carries additional request headers.
	Header http.Header
	// HTTPClient performs the handshake. Nil means http.DefaultClient.
	HTTPClient *http.Client
	// ReadLimit is the largest inbound frame in bytes. Zero means
	// DefaultReadLimit.
	ReadLimit int64
}

// Dial connects to an AHP WebSocket endpoint.
func Dial(ctx context.Context, urlStr string, opts DialOptions) (*Transport, error) {
	header := opts.Header.Clone()
	if header == nil {
		header = http.Header{}
	}
	if opts.Token != "" {
		header.Set("Authorization", "Bearer "+opts.Token)
	}
	c, resp, err := websocket.Dial(ctx, urlStr, &websocket.DialOptions{HTTPClient: opts.HTTPClient, HTTPHeader: header})
	if err != nil {
		if resp != nil {
			return nil, fmt.Errorf("wstransport: dial %s: %s: %w", urlStr, resp.Status, err)
		}
		return nil, fmt.Errorf("wstransport: dial %s: %w", urlStr, err)
	}
	limit := opts.ReadLimit
	if limit <= 0 {
		limit = DefaultReadLimit
	}
	c.SetReadLimit(limit)
	return New(c), nil
}
