// Subject conventions - mirrors internal/wire/subjects.go.
export const subjects = {
  call: (app: string, name: string) => `aether.${app}.${name}.call`,
  cast: (app: string, name: string) => `aether.${app}.${name}.cast`,
  info: (app: string, name: string) => `aether.${app}.${name}.info`,
  // data = a single wildcard over call/cast/info -> one subscription, FIFO order.
  data: (app: string, name: string) => `aether.${app}.${name}.*`,
  ctl: (name: string) => `aether._lord.${name}.ctl`,
  hb: (name: string) => `aether._lord.${name}.hb`,
  // lordCtl = the lord's inbound control channel (thrall -> lord), request/reply, for
  // runtime spawn/stop. Unlike ctl, which is lord -> thrall.
  lordCtl: () => "aether._lord.ctl",
  events: "aether._lord.events",
  // JetStream stream for the durable mailbox (dots are not allowed in stream names).
  stream: (app: string, name: string) => `aether_${app}_${name}`,
  // eventLog = subject for event-sourcing appends (opt-in), captured by a separate retention
  // stream (eventLogStream) so it can be replayed in init - unlike the WorkQueue mailbox.
  eventLog: (app: string, name: string) => `aether.${app}.${name}.evt`,
  eventLogStream: (app: string, name: string) => `aether_${app}_${name}_evt`,
  // deliveryBucket = the KV bucket in which durable thralls count the handler starts of a
  // redelivered cast (keyed <app>.<name>.<stream sequence>), to give up a poison message.
  deliveryBucket: "aether_deliveries",
} as const;

// stateAPI is the prefix under which a thrall with an identity reaches the JetStream of the runtime's
// state, which is then in a NATS account of its own (wire.StateAPI in Go).
export const stateAPI = "$JS.state.API";
