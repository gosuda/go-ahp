// Command ahp-echo serves an AHP host with the echo backend over WebSocket.
//
// Usage:
//
//	ahp-echo [-addr 127.0.0.1:8787] [-token SECRET] [-origin PATTERN]...
//
// The endpoint is ws://ADDR/ahp. Clients authenticate with
// "Authorization: Bearer SECRET" or the "token" query parameter. If -token
// and the AHP_TOKEN environment variable are both empty, a random token is
// generated and printed at startup. Browser clients must also match an
// -origin pattern, such as "localhost:*".
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/gosuda/go-ahp/echo"
	"github.com/gosuda/go-ahp/host"
	"github.com/gosuda/go-ahp/wstransport"
	"github.com/microsoft/agent-host-protocol/clients/go/ahptypes"
)

type listFlag []string

func (l *listFlag) String() string     { return strings.Join(*l, ",") }
func (l *listFlag) Set(v string) error { *l = append(*l, v); return nil }

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "ahp-echo:", err)
		os.Exit(1)
	}
}

func run() error {
	addr := flag.String("addr", "127.0.0.1:8787", "listen address")
	token := flag.String("token", os.Getenv("AHP_TOKEN"), "connection token (default: $AHP_TOKEN, or a random token)")
	epochFile := flag.String("epoch-file", "", "file that keeps the serverSeq epoch across restarts")
	var origins listFlag
	flag.Var(&origins, "origin", "allowed browser Origin host pattern, repeatable (for example localhost:*)")
	flag.Parse()

	if *token == "" {
		b := make([]byte, 16)
		if _, err := rand.Read(b); err != nil {
			return err
		}
		*token = hex.EncodeToString(b)
		fmt.Fprintf(os.Stderr, "generated token: %s\n", *token)
	}

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	cfg := host.Config{
		Backend:    echo.New(),
		Agents:     []ahptypes.AgentInfo{echo.Agent()},
		ServerInfo: &ahptypes.Implementation{Name: "ahp-echo"},
		Logger:     logger,
	}
	if *epochFile != "" {
		cfg.EpochStore = &host.FileEpochStore{Path: *epochFile}
	}
	h, err := host.New(cfg)
	if err != nil {
		return err
	}
	defer h.Close()

	ws, err := wstransport.NewHandler(h.ServeConn, wstransport.Options{
		Token:          *token,
		OriginPatterns: origins,
		PingInterval:   30 * time.Second,
	})
	if err != nil {
		return err
	}
	mux := http.NewServeMux()
	mux.Handle("/ahp", ws)

	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		return err
	}
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	logger.Info("serving AHP", "url", "ws://"+ln.Addr().String()+"/ahp")

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	errc := make(chan error, 1)
	go func() { errc <- srv.Serve(ln) }()
	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
	}
	_ = h.Close()
	shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdown); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}
