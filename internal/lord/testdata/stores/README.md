# Stores of older versions

Each directory is the `store_dir` of a small application, left behind by the NATS server version in its
name: a durable thrall with two casts waiting (one of them fetched and not acknowledged) and three
handled, its event log with three events, and a KV bucket with one key. `TestStoreOfAnOlderVersion`
starts the application over a copy of each with the NATS server aether embeds now.

Before the embedded server is upgraded, leave one behind from the version in use:

```bash
AETHER_WRITE_STORE="$PWD/internal/lord/testdata/stores/nats-<version>" \
  go test -count=1 -run 'TestWriteStore$' ./internal/lord
```
