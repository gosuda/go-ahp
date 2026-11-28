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
	"io"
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

// errUsage marks a command-line error. The flag package already printed it
// with the usage text.
var errUsage = errors.New("usage error")

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx, os.Args[1:], os.Stderr, nil)
	stop()
	switch {
	case err == nil, errors.Is(err, flag.ErrHelp):
	case errors.Is(err, errUsage):
		os.Exit(2)
	default:
		fmt.Fprintln(os.Stderr, "ahp-echo:", err)
		os.Exit(1)
	}
}

// run serves until ctx ends. It writes logs to stderr and, when ready is not
// nil, passes it the endpoint URL once the server listens.
func run(ctx context.Context, args []string, stderr io.Writer, ready func(url string)) error {
	fs := flag.NewFlagSet("ahp-echo", flag.ContinueOnError)
	fs.SetOutput(stderr)
	addr := fs.String("addr", "127.0.0.1:8787", "listen address")
	token := fs.String("token", os.Getenv("AHP_TOKEN"), "connection token (default: $AHP_TOKEN, or a random token)")
	epochFile := fs.String("epoch-file", "", "file that keeps the serverSeq epoch across restarts")
	var origins listFlag
	fs.Var(&origins, "origin", "allowed browser Origin host pattern, repeatable (for example localhost:*)")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return err
		}
		return fmt.Errorf("%w: %v", errUsage, err)
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(stderr, "unexpected arguments: %s\n", strings.Join(fs.Args(), " "))
		fs.Usage()
		return errUsage
	}

	if *token == "" {
		b := make([]byte, 16)
		if _, err := rand.Read(b); err != nil {
			return err
		}
		*token = hex.EncodeToString(b)
		fmt.Fprintf(stderr, "generated token: %s\n", *token)
	}

	logger := slog.New(slog.NewTextHandler(stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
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
	url := "ws://" + ln.Addr().String() + "/ahp"
	logger.Info("serving AHP", "url", url)
	if ready != nil {
		ready(url)
	}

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
