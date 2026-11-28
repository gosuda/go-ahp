package jsonrpc

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"
)

func startPair(t *testing.T, ha, hb Handler) (*Conn, *Conn) {
	t.Helper()
	ta, tb := Pipe()
	a := NewConn(ta, Options{Handler: ha})
	b := NewConn(tb, Options{Handler: hb})
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); _ = a.Run(ctx) }()
	go func() { defer wg.Done(); _ = b.Run(ctx) }()
	t.Cleanup(func() { cancel(); wg.Wait() })
	return a, b
}

func testContext(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func TestCallsInBothDirections(t *testing.T) {
	echo := HandlerFunc(func(_ context.Context, req *Request, reply Replier) {
		var p map[string]any
		_ = json.Unmarshal(req.Params, &p)
		reply(map[string]any{"method": req.Method, "params": p}, nil)
	})
	a, b := startPair(t, echo, echo)
	ctx := testContext(t)

	var got struct {
		Method string         `json:"method"`
		Params map[string]any `json:"params"`
	}
	if err := a.Call(ctx, "fromA", map[string]any{"x": 1}, &got); err != nil {
		t.Fatal(err)
	}
	if got.Method != "fromA" || got.Params["x"] != float64(1) {
		t.Fatalf("unexpected result %+v", got)
	}
	if err := b.Call(ctx, "fromB", map[string]any{"y": "z"}, &got); err != nil {
		t.Fatal(err)
	}
	if got.Method != "fromB" || got.Params["y"] != "z" {
		t.Fatalf("unexpected result %+v", got)
	}
}

func TestConcurrentCallsCorrelate(t *testing.T) {
	slowFirst := HandlerFunc(func(_ context.Context, req *Request, reply Replier) {
		var n int
		_ = json.Unmarshal(req.Params, &n)
		go func() {
			time.Sleep(time.Duration(10-n) * time.Millisecond)
			reply(n*n, nil)
		}()
	})
	a, _ := startPair(t, nil, slowFirst)
	ctx := testContext(t)
	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var sq int
			if err := a.Call(ctx, "square", i, &sq); err != nil {
				t.Error(err)
				return
			}
			if sq != i*i {
				t.Errorf("square(%d) = %d", i, sq)
			}
		}()
	}
	wg.Wait()
}

func TestNotificationsArriveInOrder(t *testing.T) {
	var mu sync.Mutex
	var got []string
	done := make(chan struct{})
	h := HandlerFunc(func(_ context.Context, req *Request, reply Replier) {
		if !req.IsNotification() {
			t.Errorf("expected notification, got request %s", req.ID)
		}
		mu.Lock()
		got = append(got, req.Method)
		if len(got) == 100 {
			close(done)
		}
		mu.Unlock()
		reply("ignored", nil)
	})
	a, _ := startPair(t, nil, h)
	for i := 0; i < 100; i++ {
		if err := a.Notify("n"+string(rune('a'+i%26)), map[string]int{"i": i}); err != nil {
			t.Fatal(err)
		}
	}
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out")
	}
	for i, m := range got {
		if m != "n"+string(rune('a'+i%26)) {
			t.Fatalf("notification %d out of order: %s", i, m)
		}
	}
}

func TestErrorsAndNullResults(t *testing.T) {
	h := HandlerFunc(func(_ context.Context, req *Request, reply Replier) {
		switch req.Method {
		case "rpcError":
			reply(nil, Errorf(-32005, "unsupported").WithData(map[string][]string{"supportedVersions": {"1.0.0"}}))
		case "plainError":
			reply(nil, errors.New("boom"))
		case "null":
			reply(nil, nil)
		case "panic":
			panic("handler bug")
		default:
			reply(nil, Errorf(CodeMethodNotFound, "no %s", req.Method))
		}
	})
	a, _ := startPair(t, nil, h)
	ctx := testContext(t)

	err := a.Call(ctx, "rpcError", nil, nil)
	var rpcErr *Error
	if !errors.As(err, &rpcErr) || rpcErr.Code != -32005 || !strings.Contains(string(rpcErr.Data), "supportedVersions") {
		t.Fatalf("rpcError: got %v", err)
	}
	err = a.Call(ctx, "plainError", nil, nil)
	if !errors.As(err, &rpcErr) || rpcErr.Code != CodeInternalError || rpcErr.Message != "boom" {
		t.Fatalf("plainError: got %v", err)
	}
	var out any = "unchanged"
	if err := a.Call(ctx, "null", nil, &out); err != nil || out != "unchanged" {
		t.Fatalf("null: got %v, %v", out, err)
	}
	err = a.Call(ctx, "panic", nil, nil)
	if !errors.As(err, &rpcErr) || rpcErr.Code != CodeInternalError {
		t.Fatalf("panic: got %v", err)
	}
	err = a.Call(ctx, "missing", nil, nil)
	if !errors.As(err, &rpcErr) {
		t.Fatalf("missing: got %v", err)
	}
}

func TestMethodNotFoundWithoutHandler(t *testing.T) {
	a, _ := startPair(t, nil, nil)
	err := a.Call(testContext(t), "anything", nil, nil)
	var rpcErr *Error
	if !errors.As(err, &rpcErr) || rpcErr.Code != CodeMethodNotFound {
		t.Fatalf("got %v", err)
	}
}

// rawPeer drives the far end of a pipe with hand-written frames.
func rawPeer(t *testing.T, h Handler) (Transport, *Conn) {
	t.Helper()
	ta, tb := Pipe()
	c := NewConn(tb, Options{Handler: h})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = c.Run(ctx) }()
	t.Cleanup(func() { cancel(); <-done })
	return ta, c
}

func readJSON(t *testing.T, tr Transport) map[string]any {
	t.Helper()
	data, err := tr.ReadMessage(testContext(t))
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	if err := json.Unmarshal(data, &m); err != nil {
		t.Fatalf("decode %s: %v", data, err)
	}
	return m
}

func TestMalformedFrames(t *testing.T) {
	h := HandlerFunc(func(_ context.Context, req *Request, reply Replier) { reply(string(req.ID), nil) })
	tr, _ := rawPeer(t, h)
	ctx := testContext(t)
	cases := []struct {
		frame string
		code  float64
	}{
		{`{not json`, float64(CodeParseError)},
		{`[{"jsonrpc":"2.0","id":1,"method":"x"}]`, float64(CodeInvalidRequest)},
		{`{"jsonrpc":"1.0","id":2,"method":"x"}`, float64(CodeInvalidRequest)},
		{`{"jsonrpc":"2.0","id":{"bad":true},"method":"x"}`, float64(CodeInvalidRequest)},
		{`{"jsonrpc":"2.0","id":3}`, float64(CodeInvalidRequest)},
	}
	for _, c := range cases {
		if err := tr.WriteMessage(ctx, []byte(c.frame)); err != nil {
			t.Fatal(err)
		}
		m := readJSON(t, tr)
		e, _ := m["error"].(map[string]any)
		if e == nil || e["code"] != c.code {
			t.Fatalf("frame %s: got %v", c.frame, m)
		}
	}
	// String ids are echoed verbatim.
	if err := tr.WriteMessage(ctx, []byte(`{"jsonrpc":"2.0","id":"abc","method":"x"}`)); err != nil {
		t.Fatal(err)
	}
	m := readJSON(t, tr)
	if m["id"] != "abc" || m["result"] != `"abc"` {
		t.Fatalf("string id: got %v", m)
	}
	// A request with a null id still gets a reply with a null id.
	if err := tr.WriteMessage(ctx, []byte(`{"jsonrpc":"2.0","id":null,"method":"x"}`)); err != nil {
		t.Fatal(err)
	}
	m = readJSON(t, tr)
	if v, ok := m["id"]; !ok || v != nil {
		t.Fatalf("null id: got %v", m)
	}
}

func TestCloseFailsPendingCalls(t *testing.T) {
	block := make(chan struct{})
	h := HandlerFunc(func(_ context.Context, _ *Request, reply Replier) {
		go func() { <-block; reply(nil, nil) }()
	})
	a, _ := startPair(t, nil, h)
	defer close(block)
	errc := make(chan error, 1)
	go func() { errc <- a.Call(context.Background(), "wait", nil, nil) }()
	time.Sleep(20 * time.Millisecond)
	_ = a.Close()
	select {
	case err := <-errc:
		if !errors.Is(err, ErrClosed) {
			t.Fatalf("got %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("pending call did not fail")
	}
	if err := a.Call(context.Background(), "after", nil, nil); !errors.Is(err, ErrClosed) {
		t.Fatalf("call after close: %v", err)
	}
}

func TestOutboundLimitClosesConnection(t *testing.T) {
	ta, _ := Pipe() // nobody reads the far end
	c := NewConn(ta, Options{MaxOutboundBytes: 1024})
	go func() { _ = c.Run(context.Background()) }()
	defer c.Close()
	payload := strings.Repeat("x", 200)
	var err error
	for i := 0; i < 1000 && err == nil; i++ {
		err = c.Notify("fill", payload)
	}
	if !errors.Is(err, ErrOutboundLimit) && !errors.Is(err, ErrClosed) {
		t.Fatalf("expected limit error, got %v", err)
	}
	<-c.Done()
	if !errors.Is(c.Err(), ErrOutboundLimit) {
		t.Fatalf("close reason: %v", c.Err())
	}
}

func TestCloseAfterFlushDeliversQueuedMessages(t *testing.T) {
	tr, c := rawPeer(t, nil)
	for i := 0; i < 5; i++ {
		if err := c.Notify("n", i); err != nil {
			t.Fatal(err)
		}
	}
	c.CloseAfterFlush()
	for i := 0; i < 5; i++ {
		m := readJSON(t, tr)
		if m["params"] != float64(i) {
			t.Fatalf("message %d: %v", i, m)
		}
	}
	select {
	case <-c.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("connection did not close after flush")
	}
	if err := c.Notify("late", nil); !errors.Is(err, ErrClosed) {
		t.Fatalf("notify after close: %v", err)
	}
}
