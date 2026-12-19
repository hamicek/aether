# Thrall identities demo

A vault, a clerk that may open it and a visitor that may not. The clerk and the visitor are the same
program; what sets them apart is [`aether.toml`](./aether.toml):

```toml
[identity]
enabled = true

[[thrall]]
name  = "clerk"
exec  = ["../../bin/identity", "client"]
calls = ["vault:open"]

[[thrall]]
name = "visitor"
exec = ["../../bin/identity", "client"]
```

With `[identity]` on, the lord gives every thrall a key of its own and the bus server lets each do only
what the manifest says. The server also vouches for the sender, so the vault can rely on
`ctx.Caller()`. The thralls here are in Go; in TypeScript and Python the same is `ctx.caller`. What the
runtime itself stores, such as the lord's lease and the event logs, no thrall can reach.

## Run

```bash
go build -o bin/aether ./cmd/aether
go build -o bin/identity ./examples/identity
cd examples/identity
../../bin/aether up -f aether.toml
```

From another shell in the same directory:

```bash
../../bin/aether call clerk try      # "opened for clerk"
../../bin/aether call visitor try    # refused at once: not allowed by the manifest
../../bin/aether call visitor force  # past the SDK, under the clerk's name: the server refuses
../../bin/aether call vault open     # "opened for _operator" - the CLI has an identity too
../../bin/aether call vault record   # ["clerk","_operator"]
```

What identities guarantee and where their limits are: [Thrall identities](../../README.md#thrall-identities).
