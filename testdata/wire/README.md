# Wire contract fixtures

Canonical JSON envelopes for the wire contract, shared by the SDK parity test suites
(Go, TypeScript, Python, C#). They pin the `Envelope` / `WireError` shape and cover every `Kind`,
the `omitempty` fields (`minimal`), an error reply (`reply_error`), a call with a deadline
(`call_deadline`), a refusal (`reply_refused`), the reply to a call dropped past its deadline
(`reply_deadline_exceeded`), the reply sent in place of one too large for a bus message
(`reply_too_large`), the reply to a call refused because the callee's mailbox was full
(`reply_overloaded`), a heartbeat reporting dropped calls (`hb_expired`) and the heartbeat of a
concurrent web thrall (`hb_concurrent`: handlers in flight and the declared concurrency), of a
web thrall that contained handler crashes (`hb_panics`) and of a thrall at its mailbox limit
(`hb_overload`: the limit, refused calls, dropped casts, messages the NATS library discarded and
poison durable casts).

The TS and Python suites also build the error replies the runtime itself sends (`reply_refused`,
`reply_deadline_exceeded`, `reply_too_large`, `reply_overloaded`) with the SDK's own builders and
assert them against these fixtures, as the Go SDK does for `reply_overloaded`, so the message text
is the same in every language.

**Go is the source of truth.** Regenerate after any intentional contract change:

```
go test ./internal/wire -run TestEnvelopeGolden -update
```

`identity/cases.json` pins what thrall identities mean on the wire: how a subject carries the caller
and the operation, what is read back from one, which inbox is whose, what a `calls` list allows and how
an idempotency key is made the caller's own. The Go, TypeScript and Python suites read it; C# does not
support identities yet. Regenerate it with:

```
go test ./sdk/go/thrall -run TestIdentityGolden -update
```

The parity tests compare parsed values (not bytes), so a language emitting fields in a
different order or with different whitespace still passes - only a real contract drift
(renamed field, changed type, altered subject) turns a test red.

Run the three suites:

```
go test ./internal/wire
cd sdk/ts && bun test
cd sdk/python && uv run --with nats-py -m unittest wire_parity_test
```
