// Command identity is the demo of thrall identities: a vault that only the clerk may open. See README.md.
package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/hamicek/aether/sdk/go/thrall"
)

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: identity vault|client")
		os.Exit(2)
	}
	var err error
	switch role := os.Args[1]; role {
	case "vault":
		err = runVault()
	case "client":
		err = runClient()
	default:
		err = fmt.Errorf("unknown role %q", role)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "identity:", err)
		os.Exit(1)
	}
}

// runVault starts the vault. Its state is the record of who opened it.
func runVault() error {
	return thrall.Start(thrall.Def[[]string]{
		Init: func(*thrall.Ctx) ([]string, error) { return []string{}, nil },
		HandleCall: map[string]thrall.CallFn[[]string]{
			"open": func(_ json.RawMessage, opened []string, ctx *thrall.Ctx) (any, []string, error) {
				// The caller comes from the bus server, not from the message, so it can be relied on.
				who := ctx.Caller().String()
				return "opened for " + who, append(opened, who), nil
			},
			"record": func(_ json.RawMessage, opened []string, _ *thrall.Ctx) (any, []string, error) {
				return opened, opened, nil
			},
		},
	})
}

// runClient starts a thrall that tries to open the vault. The clerk and the visitor are the same
// program: what sets them apart is the manifest.
func runClient() error {
	return thrall.Start(thrall.Def[struct{}]{
		Init: func(*thrall.Ctx) (struct{}, error) { return struct{}{}, nil },
		HandleCall: map[string]thrall.CallFn[struct{}]{
			"try": func(_ json.RawMessage, s struct{}, ctx *thrall.Ctx) (any, struct{}, error) {
				reply, err := ctx.Call("vault", "open", nil, 2*time.Second)
				if errors.Is(err, thrall.ErrNotAllowed) {
					return nil, s, thrall.Refuse("not_allowed", err.Error())
				}
				return reply, s, err
			},
			// force goes past the SDK, straight to the bus, under the clerk's name. The server checks the
			// subject against the sender's key and refuses.
			"force": func(_ json.RawMessage, s struct{}, ctx *thrall.Ctx) (any, struct{}, error) {
				err := ctx.NATS.Publish("aether."+ctx.App+".vault.call.clerk.open", []byte(`{"v":1,"kind":"call","op":"open","from":"clerk"}`))
				if err == nil {
					err = ctx.NATS.Flush()
				}
				if err == nil {
					err = ctx.NATS.LastError()
				}
				if err != nil {
					return nil, s, thrall.Refuse("server_refused", err.Error())
				}
				return "sent", s, nil
			},
		},
	})
}
