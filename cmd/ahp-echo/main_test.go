package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gosuda/go-ahp/jsonrpc"
	"github.com/gosuda/go-ahp/wstransport"
	"github.com/microsoft/agent-host-protocol/clients/go/ahptypes"
)

// syncBuffer is a bytes.Buffer that the server and the test can share.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// start runs the command until the test ends and returns its endpoint.
func start(t *testing.T, args ...string) (url string, out *syncBuffer) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	out = &syncBuffer{}
	urls := make(chan string, 1)
	done := make(chan error, 1)
	go func() {
		done <- run(ctx, append([]string{"-addr", "127.0.0.1:0"}, args...), out, func(u string) { urls <- u })
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("run returned %v after shutdown", err)
			}
		case <-time.After(10 * time.Second):
			t.Error("run did not return after shutdown")
		}
	})
	select {
	case url = <-urls:
	case err := <-done:
		t.Fatalf("run ended early: %v\n%s", err, out)
	case <-time.After(10 * time.Second):
		t.Fatal("server did not start")
	}
	return url, out
}

func TestServe(t *testing.T) {
	epoch := filepath.Join(t.TempDir(), "epoch")
	url, out := start(t, "-token", "secret", "-epoch-file", epoch, "-origin", "localhost:*")
	if !strings.Contains(out.String(), `msg="serving AHP" url=`+url) {
		t.Fatalf("log: %s", out)
	}

	resp, err := http.Get("http" + strings.TrimPrefix(url, "ws"))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("request without a token: %d", resp.StatusCode)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	tr, err := wstransport.Dial(ctx, url, wstransport.DialOptions{Token: "secret"})
	if err != nil {
		t.Fatal(err)
	}
	c := jsonrpc.NewConn(tr, jsonrpc.Options{})
	go func() { _ = c.Run(ctx) }()
	defer c.Close()
	var res ahptypes.InitializeResult
	err = c.Call(ctx, "initialize", ahptypes.InitializeParams{
		ProtocolVersions: []string{ahptypes.ProtocolVersion}, ClientId: "cmd-test",
		InitialSubscriptions: []string{ahptypes.RootResourceURI},
	}, &res)
	if err != nil {
		t.Fatal(err)
	}
	if res.ServerInfo == nil || res.ServerInfo.Name != "ahp-echo" || len(res.Snapshots) != 1 {
		t.Fatalf("initialize result: %+v", res)
	}
	if agents := res.Snapshots[0].State.Root.Agents; len(agents) != 1 || agents[0].Provider != "echo" {
		t.Fatalf("agents: %+v", agents)
	}
	if b, err := os.ReadFile(epoch); err != nil || strings.TrimSpace(string(b)) != "1" {
		t.Fatalf("epoch file: %q, %v", b, err)
	}
}

func TestGeneratedToken(t *testing.T) {
	t.Setenv("AHP_TOKEN", "")
	url, out := start(t)
	line, _, _ := strings.Cut(out.String(), "\n")
	token, ok := strings.CutPrefix(line, "generated token: ")
	if !ok || len(token) != 32 {
		t.Fatalf("first line: %q", line)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	tr, err := wstransport.Dial(ctx, url, wstransport.DialOptions{Token: token})
	if err != nil {
		t.Fatal(err)
	}
	_ = tr.Close()
}

func TestTokenFromEnvironment(t *testing.T) {
	t.Setenv("AHP_TOKEN", "from-env")
	url, out := start(t)
	if strings.Contains(out.String(), "generated token") {
		t.Fatal("a token was generated although AHP_TOKEN is set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	tr, err := wstransport.Dial(ctx, url, wstransport.DialOptions{Token: "from-env"})
	if err != nil {
		t.Fatal(err)
	}
	_ = tr.Close()
}

func TestUsageErrors(t *testing.T) {
	ctx := context.Background()
	var out bytes.Buffer
	if err := run(ctx, []string{"-nope"}, &out, nil); !errors.Is(err, errUsage) {
		t.Fatalf("unknown flag: %v", err)
	}
	if err := run(ctx, []string{"extra"}, &out, nil); !errors.Is(err, errUsage) {
		t.Fatalf("extra argument: %v", err)
	}
	if err := run(ctx, []string{"-h"}, &out, nil); !errors.Is(err, flag.ErrHelp) {
		t.Fatalf("help: %v", err)
	}
	if !strings.Contains(out.String(), "-epoch-file") {
		t.Fatalf("usage text: %s", out.String())
	}
	if err := run(ctx, []string{"-token", "x", "-addr", "256.0.0.1:1"}, &out, nil); err == nil {
		t.Fatal("bad listen address was accepted")
	}
	if err := run(ctx, []string{"-token", "x", "-origin", "["}, &out, nil); err == nil {
		t.Fatal("bad origin pattern was accepted")
	}
}
