package wstransport

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gosuda/go-ahp/jsonrpc"
)

// echoServe answers every request with its method name.
func echoServe(ctx context.Context, t jsonrpc.Transport) error {
	c := jsonrpc.NewConn(t, jsonrpc.Options{Handler: jsonrpc.HandlerFunc(func(_ context.Context, req *jsonrpc.Request, reply jsonrpc.Replier) {
		reply(req.Method, nil)
	})})
	return c.Run(ctx)
}

func newServer(t *testing.T, opts Options) (*httptest.Server, string) {
	t.Helper()
	h, err := NewHandler(echoServe, opts)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	return srv, "ws" + strings.TrimPrefix(srv.URL, "http")
}

func status(t *testing.T, url string, header http.Header) int {
	t.Helper()
	req, _ := http.NewRequest(http.MethodGet, url, nil)
	for k, v := range header {
		req.Header[k] = v
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	return resp.StatusCode
}

func TestNewHandlerFailsClosed(t *testing.T) {
	if _, err := NewHandler(echoServe, Options{}); err == nil {
		t.Fatal("handler without authentication was created")
	}
	if _, err := NewHandler(echoServe, Options{Token: "x", OriginPatterns: []string{"["}}); err == nil {
		t.Fatal("bad origin pattern was accepted")
	}
}

func TestAuthenticationAndOrigin(t *testing.T) {
	srv, _ := newServer(t, Options{Token: "secret", OriginPatterns: []string{"app.example.com", "localhost:*"}})
	cases := []struct {
		name   string
		url    string
		header http.Header
		want   int
	}{
		{"no token", srv.URL, nil, http.StatusUnauthorized},
		{"wrong token", srv.URL, http.Header{"Authorization": {"Bearer nope"}}, http.StatusUnauthorized},
		{"wrong scheme", srv.URL, http.Header{"Authorization": {"Basic secret"}}, http.StatusUnauthorized},
		{"foreign origin", srv.URL, http.Header{"Authorization": {"Bearer secret"}, "Origin": {"https://evil.example"}}, http.StatusForbidden},
		{"foreign origin with query token", srv.URL + "?token=secret", http.Header{"Origin": {"https://evil.example"}}, http.StatusForbidden},
		// A valid plain GET passes both checks and fails only the upgrade.
		{"bearer token", srv.URL, http.Header{"Authorization": {"Bearer secret"}}, http.StatusUpgradeRequired},
		{"query token", srv.URL + "?token=secret", nil, http.StatusUpgradeRequired},
		{"allowed origin", srv.URL, http.Header{"Authorization": {"Bearer secret"}, "Origin": {"https://app.example.com"}}, http.StatusUpgradeRequired},
		{"allowed origin pattern", srv.URL, http.Header{"Authorization": {"Bearer secret"}, "Origin": {"http://localhost:5173"}}, http.StatusUpgradeRequired},
	}
	for _, tc := range cases {
		if got := status(t, tc.url, tc.header); got != tc.want {
			t.Errorf("%s: status %d, want %d", tc.name, got, tc.want)
		}
	}
}

func TestDialRoundTrip(t *testing.T) {
	_, url := newServer(t, Options{Token: "secret", PingInterval: 10 * time.Millisecond})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := Dial(ctx, url, DialOptions{Token: "wrong"}); err == nil {
		t.Fatal("dial with a wrong token succeeded")
	}
	tr, err := Dial(ctx, url, DialOptions{Token: "secret"})
	if err != nil {
		t.Fatal(err)
	}
	c := jsonrpc.NewConn(tr, jsonrpc.Options{})
	go func() { _ = c.Run(ctx) }()
	defer c.Close()
	var got string
	if err := c.Call(ctx, "hello", nil, &got); err != nil {
		t.Fatal(err)
	}
	if got != "hello" {
		t.Fatalf("reply %q", got)
	}
	// Keepalive pings run while the connection is idle.
	time.Sleep(50 * time.Millisecond)
	if err := c.Call(ctx, "still-there", nil, &got); err != nil || got != "still-there" {
		t.Fatalf("after pings: %q, %v", got, err)
	}
}

func TestAnonymous(t *testing.T) {
	_, url := newServer(t, Options{AllowAnonymous: true})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	tr, err := Dial(ctx, url, DialOptions{})
	if err != nil {
		t.Fatal(err)
	}
	_ = tr.Close()
}
