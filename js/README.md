# @owlkei/sdk

The client SDK for Owlkei Go apps. `@owlkei/sdk/ws` speaks the WebSocket wire protocol v1
(`owlkei.v1`, [spec](../spec/ws/v1/README.md)) on the platform's `WebSocket`: browsers, Node 22+,
Deno, Bun and React Native. `@owlkei/sdk/devtools` reads an app's devtools on this machine
([below](#owlkeisdkdevtools)). No runtime dependency.

```ts
import { connect, OwlkeiError } from "@owlkei/sdk/ws";

const ws = connect("wss://app.example.com/ws");

// Subscribe first, then read the history over REST: nothing published after the ack is missed.
const sub = await ws.subscribe("rooms.42.messages", (message) => render(message));
const history = await fetch("/rooms/42/messages").then((r) => r.json());

try {
  const saved = await ws.publish("rooms.42.messages", { text: "hi" });
} catch (err) {
  if (err instanceof OwlkeiError && err.code === 422) showFieldErrors(err.fields);
}

await sub.unsubscribe();
ws.close();
```

In a page without a bundler: `<script src="owlkei.ws.min.js"></script>` defines `Owlkei.ws`.

## API

| Name                                                   | Does                                                                                                                                      |
| ------------------------------------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------- |
| `connect(url, options?)` / `new Client(url, options?)` | opens the connection, offering `owlkei.v1`                                                                                                |
| `client.subscribe(topic, handler)`                     | resolves on the server's ack with a `Subscription`; `handler(data, topic)` receives each event                                            |
| `subscription.unsubscribe()`                           | stops the handler; the last handler of a topic unsubscribes the connection                                                                |
| `client.publish(topic, data?)`                         | resolves with the server's reply value (`undefined` when none); binary data (`ArrayBuffer`, a typed array, `Blob`) goes in a binary frame |
| `client.ping()`                                        | resolves on the JSON pong                                                                                                                 |
| `client.close()`                                       | closes for good                                                                                                                           |
| `client.state`                                         | `connecting`, `open`, `reconnecting` or `closed`                                                                                          |
| `client.on(event, listener)`                           | `open`, `reconnecting(delayMs, closeCode)`, `close(closeCode)`, `error(error)`; returns the remover                                       |

Errors: `OwlkeiError` (the server refused the message: `code`, `status`, `message`, `fields`,
`requestId`, `retryAfter`), `ConnectionError` (`closeCode`), `TimeoutError`, and `TypeError` for an
invalid topic, before anything is sent.

## Options

| Option             | Default                         | Meaning                                                                                                                                                                              |
| ------------------ | ------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `reconnect`        | `true`                          | reconnect as the close code allows (shutdown, lost connection, lifetime, too slow, over budget); never after 1000, 1002, 1003, 1007, 1008, 4401, 4403 or an unknown 3xxx / 4xxx code |
| `backoff`          | `{ minMs: 1000, maxMs: 30000 }` | exponential backoff with full jitter, started over once a connection stayed open 30 s; 1013 waits four times longer and at least 1 s, 4408 reconnects within `minMs`                 |
| `heartbeatMs`      | `25000`                         | interval of the JSON ping, `false` for none                                                                                                                                          |
| `idleTimeoutMs`    | `60000`                         | a connection without any frame for this long counts as lost                                                                                                                          |
| `requestTimeoutMs` | `10000`                         | how long a request waits for its answer                                                                                                                                              |
| `binaryType`       | `"arraybuffer"`                 | binary events and replies as `ArrayBuffer` or `Blob`                                                                                                                                 |
| `WebSocket`        | `globalThis.WebSocket`          | another implementation                                                                                                                                                               |

After a reconnect the client subscribes again to every topic it held. A subscribe the server
refuses with `503` (busy, a part still starting, or its WebSocket memory full) is sent again on the
same connection after its `retryAfter`, at least 1 s (also without one), as long as the wait ends within
`requestTimeoutMs`; then the last `503` rejects. A publish is never sent again. Requests made while the
connection is down wait for the next open (up to 256, each within `requestTimeoutMs`); requests
already sent when it dropped reject with a `ConnectionError`.

## @owlkei/sdk/devtools

Reads the devtools of an app started with `IsDevtool: true` on the same machine
([spec](../spec/devtools/v1/README.md)): the hello, the snapshot by section, the live streams, the metrics,
running a job, sending requests to the app, opening WebSocket sessions on it, and inspecting its cache,
configuration and throttlers. The app prints a pairing link on its terminal,
`https://devtools.owlkei.com/#app=http://localhost:3000&token=okd1_…`.

```ts
import { connect, parsePairing } from "@owlkei/sdk/devtools";

const pairing = parsePairing(location.hash); // throws for an app that is not on this machine
history.replaceState(null, "", location.pathname); // the token leaves the address bar

const dt = connect(pairing);
const hello = await dt.hello(); // a wrong token rejects with an OwlkeiError, code 401
const routes = await dt.section("controller"); // the chunks joined, then parsed once
const contract = await dt.section("contract"); // typed: the answers each route can give, and gave
const config = await dt.section("config"); // typed: the configuration the app runs with
const graph = await dt.section("providers"); // typed: what each field was injected with
const start = await dt.section("bootstrap"); // typed: the app's start, step by step

await dt.stream("errors", (e) => show(e), { recent: 20 }); // the ring's newest 20, then live
await dt.stream("logs", (e) => print(e.level, e.name, e.fields)); // typed: the app's log records
await dt.onChange((section, value) => update(section, value));
const run = await dt.runJob("tick"); // { status: "started", run_id: "…" }
const series = await dt.metrics("1h"); // every point of the last hour, pages joined
const table = await dt.routeMetrics("15m"); // every route with a request in the window
await dt.onMetrics((point) => chart(point)); // one point every 10 s

const answer = await dt.run({ method: "GET", path: "/notes" }); // a real request, in-process
const ws = new Client("ws://app/ws", { WebSocket: dt.consoleSocket() }); // `Client` of @owlkei/sdk/ws

const page = await dt.cacheKeys({ prefix: "user:" }); // one page; `page.next` is the next cursor
const cached = await dt.cacheGet("user:42"); // masked by the app: no free text
const port = await dt.envValue("PORT"); // { status: "value", value: "3000" }, or "masked"
const client = await dt.throttlerKey(1, "192.0.2.1"); // { status, remaining, … }, nothing counted

dt.close();
```

In a page without a bundler: `<script src="owlkei.devtools.min.js"></script>` defines
`Owlkei.devtools`.

| Name                                       | Does                                                                                                                                                                                                                                                                |
| ------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `parsePairing(link)`                       | reads `{ app, token }` from the link, its fragment or the fragment without `#`; a `TypeError` (without the token) for a missing member, a malformed token, or an `app` not on `localhost`, `127.0.0.1`, `[::1]`                                                     |
| `parseStartupPanic(output)`                | reads `{ category, detail }` from what an app that did not start printed on its terminal; `null` when there is no startup panic; show `detail` as text, never as markup                                                                                             |
| `connect({ app?, token, ...options })`     | opens `/_owlkei/devtools`, offering `owlkei.v1` and `owlkei.bearer.<token>`; `app` defaults to `http://localhost:3000`; the options are the `Client`'s                                                                                                              |
| `dt.hello()`                               | `GET /_owlkei/devtools` with `Authorization: Bearer <token>`: `protocol`, `owlkei`, `go`, `module`, `pid`, `started_at`, `topics`, `sections`                                                                                                                       |
| `dt.section(name)`                         | the section's value (`null` when the app has none); starts again once when the server dropped the kept text (409); `contract`, `config`, `providers`, `bootstrap`, `cache`, `env` and `throttler` are typed                                                         |
| `dt.onChange(handler)`                     | `handler(section, value)` for each change of `modules`, `wiring`, `jobs`, `ws`, `bootstrap`; `value` is `undefined` when too large: read the section                                                                                                                |
| `dt.stream(name, handler, options?)`       | the events of `requests`, `errors`, `jobs`, `storage`, `connections` or `logs` (typed, `LogEvent`), once each in `seq` order; `recent: n` delivers the ring's newest `n` first; after a reconnect it reads the ring from its last `seq`                             |
| `dt.recent(name, options?)`                | one read of a ring: `{ first, last, events, more }`, the events after `after`, at most `limit` (1 to 100); for `logs` also `logger_level`, the lowest level the app logs                                                                                            |
| `dt.runJob(name)`                          | runs a job through its guards: `{ status, run_id? }`, `status` one of `started`, `running`, `unknown`, `stopping`, `pending`, `failed`                                                                                                                              |
| `dt.metrics(window, { afterS }?)`          | the app's series for `5m`, `15m`, `1h` or `6h` (spec Q2): `at_s` and one array per member under `http`, `runtime`, `ws`, the pages joined by `after_s`; with `afterS` only the newer points                                                                         |
| `dt.routeMetrics(window)`                  | the route table of a window (spec Q5): every row of every page, `total`, `unmatched`, `other` of the last page                                                                                                                                                      |
| `dt.onMetrics(handler)`                    | `handler(point)` with each tick's point (spec Q4); subscribes again after a reconnect                                                                                                                                                                               |
| `dt.run(request)`                          | sends `{ method, path, query?, host?, headers?, body?, timeoutMs? }` to the app and reads the whole answer: `end`, `code`, `headers`, `body` (`Uint8Array`), `id`, `trace`; no cookie jar, no redirect followed; never sent again by itself                         |
| `dt.consoleSocket(options?)`               | a `WebSocket` implementation for `new Client(url, { WebSocket })`: each connection is a session on the app's own endpoint, opened with the `host` and `headers` given; the URL is not used; a frame of the app over 16,384 bytes goes to `onerror`, not `onmessage` |
| `dt.cacheKeys({ cursor, limit, prefix }?)` | one page of the cache's keys: `entries` (`key`, `size`, `ttl_ms`, `is_masked`) and `next`, the cursor of the next page, left out at the end; `status` `unlisted` for a custom backend                                                                               |
| `dt.cacheGet(key)`, `dt.cacheDelete(key)`  | reads a masked value, or deletes a key; `status` tells `missing`, `reserved` (a key of the app's sessions or throttlers) or `failed` with its `reason`                                                                                                              |
| `dt.cacheSet(key, value, { ttlMs }?)`      | writes a text of at most 16,384 bytes, never 8; it never evicts an entry: `failed`, `reason` `full`, when there is no room                                                                                                                                          |
| `dt.envValue(key)`                         | one configuration value: `value` when it is a harmless form (a number, a host, a known word), else `masked`; a key with a secret name tells only `is_set`                                                                                                           |
| `dt.throttlerKey(id, key)`                 | what a throttler of `section("throttler")` would answer a client now, without counting a request                                                                                                                                                                    |
| `dt.client`                                | the `Client` underneath: `state`, `on("open" \| "reconnecting" \| "close" \| "error")`                                                                                                                                                                              |
| `dt.close()`                               | closes for good                                                                                                                                                                                                                                                     |

A run holds back the other answers of its connection, for up to 30 s: `requestTimeoutMs` is 35,000 here,
and a page that must stay live during a run opens a second connection. A run can change the app's data, and
its answer is the application's own text. `cacheSet` and `cacheDelete` change the app's cache; key names and values in the
cache come from the app's clients: show them as text, never as markup. On an app without the cache or
configuration module, or without a throttler, their methods reject with an `OwlkeiError`, code 404.

The client stays subscribed to a topic it has read (a section, a ring, `run-job`), since the
server answers a publish only on a subscribed topic. Events are collected only while a devtools
client is attached; metrics for the life of the app process; their `error`, `panic`, `stack` and `statement` members are the application's
own text: show them as text, never as markup.
