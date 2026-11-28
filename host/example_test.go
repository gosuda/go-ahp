package host_test

import (
	"context"
	"log"
	"net/http"
	"strings"

	"github.com/microsoft/agent-host-protocol/clients/go/ahptypes"

	"github.com/gosuda/go-ahp/echo"
	"github.com/gosuda/go-ahp/host"
	"github.com/gosuda/go-ahp/wstransport"
)

// This example serves the echo backend over WebSocket at /ahp. Clients
// authenticate with "Authorization: Bearer secret".
func Example() {
	h, err := host.New(host.Config{
		Backend: echo.New(),
		Agents:  []ahptypes.AgentInfo{echo.Agent()},
	})
	if err != nil {
		log.Fatal(err)
	}
	defer h.Close()

	ws, err := wstransport.NewHandler(h.ServeConn, wstransport.Options{Token: "secret"})
	if err != nil {
		log.Fatal(err)
	}
	http.Handle("/ahp", ws)
	log.Fatal(http.ListenAndServe("127.0.0.1:8787", nil))
}

// shout is a backend that answers every message in capital letters.
// BaseBackend supplies no-op versions of the other Backend methods.
type shout struct{ host.BaseBackend }

func (shout) StartTurn(ctx context.Context, t *host.Turn) error {
	// Return quickly. The agent works on its own goroutine and reports
	// progress through the turn.
	go func() {
		part, err := t.StartMarkdown("")
		if err != nil {
			return
		}
		for _, word := range strings.Fields(t.Message.Text) {
			if ctx.Err() != nil {
				return // The turn was cancelled.
			}
			_ = t.AppendMarkdown(part, strings.ToUpper(word)+" ")
		}
		_ = t.Complete()
	}()
	return nil
}

// This example plugs a custom agent into a host.
func ExampleBackend() {
	h, err := host.New(host.Config{
		Backend: shout{},
		Agents: []ahptypes.AgentInfo{{
			Provider:    "shout",
			DisplayName: "Shout",
			Description: "Answers in capital letters.",
			Models:      []ahptypes.SessionModelInfo{},
		}},
	})
	if err != nil {
		log.Fatal(err)
	}
	defer h.Close()
	// Serve h with wstransport.NewHandler, as in the package example.
}
