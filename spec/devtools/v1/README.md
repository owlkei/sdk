# Owlkei devtools protocol v1

The wire contract between an Owlkei Go app started with `IsDevtool: true` and its devtools clients
(the hosted page at `https://devtools.owlkei.com`, `@owlkei/sdk/devtools`). It runs on the
WebSocket protocol [`owlkei.v1`](../../ws/v1/README.md) unchanged: this file only adds the endpoint,
the pairing, the topics and what their messages hold. The server's source of truth is design 0044
of Owlkei Go (sections T, G, V, S and L) and, for the metrics, design 0045 (sections H, W, N and Q);
this file is their transcription, and a change to it starts there.

Rule numbers are the designs' (T token, G gate, V protocol, S snapshot and actions, L streams, H
HTTP series, W runtime and WebSocket points, N slots and windows, Q metrics topics, CT contract, AN
predicted answers, SN seen answers, CF configuration, CK security check, PV provider graph, BT
bootstrap timeline, PF startup panics, RX runs inside the app, RH request runner, RB its answer's
body, RC WebSocket console, RL limits, RD differences, MK masking, AC inspector topics, CA cache, EN
configuration keys, TH throttlers), so a test or a bug report can cite them. Gaps in the numbering are rules that concern only the server.

- [Pairing](#pairing)
- [Endpoint and gate](#endpoint-and-gate)
- [Protocol](#protocol)
- [Snapshot and actions](#snapshot-and-actions)
- [Streams](#streams)
- [Metrics](#metrics)
- [Contract and configuration](#contract-and-configuration)
- [Provider graph and bootstrap timeline](#provider-graph-and-bootstrap-timeline)
- [Runners](#runners)
- [Inspectors](#inspectors)
- [Startup panics](#startup-panics)
- [Clients](#clients)
- [Test vectors](#test-vectors)
- [Conformance app](#conformance-app)

## Pairing

- **T1. Token.** `okd1_` followed by 43 characters of unpadded base64url (`A-Z a-z 0-9 - _`), the
  encoding of 32 random bytes: 48 bytes in all. One token per user and machine, kept by the app in
  `<user config dir>/owlkei/devtools-token` (mode 0600), so it survives restarts; it changes when
  that file is deleted.
- **T4. The link.** The token is shown in one place: the app's terminal banner prints
  `Devtools: https://devtools.owlkei.com/#app=<scheme>://localhost:<port>&token=<token>`
  (`https` when the app serves TLS). No log record, event, snapshot section or reply ever holds it.
  The fragment never reaches a server.
- **T7. Receiving the link.** The page reads the fragment, removes it from the address bar
  (`history.replaceState`), and refuses an `app` that is not an `http` or `https` origin whose host
  is `localhost`, `127.0.0.1` or `[::1]`. It may keep the token in memory or `sessionStorage`, never
  in a URL.

## Endpoint and gate

The app serves `/_owlkei/devtools` (and `/_owlkei/mcp`, not part of this spec) only to connections
on loopback addresses without a forwarding header; any other connection gets `404 Not Found`
whatever it sends. Refusals carry the REST error body (`code`, `error`, `message`, `requestId`) and
never hold a byte of the token, the `Origin` or the `Host`. In the order a client meets them:

| # | Check | Refusal |
|---|---|---|
| G3 | the host of `Host`, port removed, case-insensitive, is `localhost`, `127.0.0.1` or `[::1]` | 403 `Forbidden` |
| G4 | `Origin` absent (not a browser), or exactly `https://devtools.owlkei.com`; `null`, the app's own origin and any other value are refused | 403 `Origin not allowed` |
| G5 | `OPTIONS` (a CORS preflight) ends here: 204 with `Access-Control-Allow-Origin: <the origin>`, `Access-Control-Allow-Methods: GET`, `Access-Control-Allow-Headers: Authorization`, `Access-Control-Max-Age: 600`, and `Access-Control-Allow-Private-Network: true` when asked; without `Origin` or `Access-Control-Request-Method`, 405 | - |
| G6 | the token: `Authorization: Bearer <token>`; on a WebSocket handshake without that header, the subprotocol entry `owlkei.bearer.<token>`. Never the URL: a token in the query is ignored | 401 `Unauthorized`, `WWW-Authenticate: Bearer` |

- **G7.** From G4 on, every answer to a request with an allowed `Origin` carries
  `Access-Control-Allow-Origin` and `Vary: Origin`, so a page can read the 401.
- **G8. The handshake.** `GET /_owlkei/devtools` with `Upgrade: websocket`, after G6. The app holds
  at most 4 devtools connections: the 5th handshake answers 503 with `Retry-After: 5`.
  `Sec-WebSocket-Protocol`, when present, must list `owlkei.v1` (else 400
  `Unsupported subprotocol`). The answer selects `owlkei.v1`; the token entry is never echoed. A
  browser offers `["owlkei.v1", "owlkei.bearer.<token>"]`; a client that can set headers may send
  `Authorization` instead.

A method other than `GET` and `OPTIONS` answers 405 with `Allow: GET, OPTIONS`. While the app shuts
down the endpoint answers 503 with `Connection: close`.

## Protocol

- **V1. Transport.** `owlkei.v1` unchanged on `/_owlkei/devtools`: the envelope, `ack` / `reply` /
  `error` / `event` / `pong`, the error body, the 65,536-byte frame, the heartbeat, at-most-once
  delivery and the close codes of [`spec/ws/v1`](../../ws/v1/README.md). The codes a devtools
  client meets: 1001 (the app stops), 1008, 1009, 1013 (the devtools budget is full), 4429 (the
  client reads too slowly). `~me` answers 401.
- **V2. Versions.** The protocol number is `1`, given by the hello (V5). Every `data` object the
  server sends has `"schema": 1`. Inside version 1 the server may add members, topics, sections,
  event kinds, span stages and statuses; a client ignores what it does not know. A removed or
  renamed member, a changed meaning or a smaller limit needs protocol `2`, which an app announces
  in its hello; an app serves one protocol version.
- **V3. Topics.**

  | Topic | `subscribe` | `publish` |
  |---|---|---|
  | `snapshot` | `ack`; then change events (S7) | reads a section (S1-S5) |
  | `requests`, `errors`, `jobs`, `storage`, `connections`, `logs` | `ack`; then the stream's events ([Streams](#streams)) | reads the ring (V7) |
  | `run-job` | `ack`; no event | runs a job (S8) |
  | `metrics` | `ack`; then one event per tick (Q4) | reads a window of the app's series (Q2, Q3) |
  | `metrics-routes` | `ack`; no event | reads a window per route (Q5, Q6) |
  | `run-request` | `ack`; no event | sends a request to the app (RH), or reads more of its answer's body (RB2) |
  | `console` | `ack`; then the frames of every console session (RC6) | opens, uses or closes a session (RC2-RC4) |
  | `cache` | `ack`; no event | lists, reads, writes or deletes cache keys (CA2-CA8) |
  | `env` | `ack`; no event | reads one configuration value (EN5) |
  | `throttler` | `ack`; no event | reads the state of one client (TH3, TH4) |

  Any other topic answers 404. A connection subscribes before it publishes (409 `Not subscribed`
  otherwise), as on any `owlkei.v1` topic.
- **V4. Limits.** 4 devtools connections per app. An event's `data` is at most 8,192 bytes
  (24,576 on `console`). A
  `reply` is at most 49,152 bytes of `data`. A snapshot chunk is at most 24,576 bytes of text. A
  section's text is at most 2 MiB (S4).
- **V5. Hello.** `GET /_owlkei/devtools` without `Upgrade`, after the gate, answers 200
  `application/json`, `Cache-Control: no-store`:
  ```json
  {"protocol":1,"owlkei":"v0.9.0","go":"go1.27","module":"github.com/acme/shop","pid":4242,
   "started_at":"2026-11-27T10:15:02Z",
   "topics":["snapshot","requests","errors","jobs","storage","connections","run-job","metrics",
             "metrics-routes","logs","run-request","console",
             "cache","env","throttler"],
   "sections":["pre_route","controller","modules","wiring","jobs","contract","config",
               "providers","bootstrap"]}
  ```
  `owlkei` and `module` are empty when the build does not record them; `sections` lists the
  snapshot sections this app has, in the order of S1.
- **V6. Input.** The `data` of a `publish` is a JSON object; a wrong member answers `error` 422
  with `fields` (the REST validation body), never an echo of the value. Unknown members are ignored.
- **V7. Reading a ring.** `publish` to a stream topic with `{"after": <seq>, "limit": <n>}`
  (`after` optional, default 0; `limit` optional, 1 to 100, default 100) is answered
  ```json
  {"schema":1,"first":812,"last":1042,"events":[…],"more":false}
  ```
  `events` are the ring's events with `seq` greater than `after`, oldest first, at most `limit`,
  and as many as fit V4; `more` tells that some were left out; `first` and `last` are the lowest
  and highest `seq` the ring holds (both 0 for an empty ring). `first > after + 1` means events
  were lost. The reply of `logs` has one more member, `logger_level`: the lowest level the app's
  logger writes (`debug`, `info`, `warn`, `error` or `fatal`), or `none` when the app uses a logger
  the devtools can't follow; its `logs` stream is then always empty.
- **V8. Order.** The events of one stream reach a connection in `seq` order. `seq` starts at 1 per
  stream and grows by 1 per stored event for the life of the app process. A client that subscribes
  and then reads the ring drops the events it already has, by `seq`.
- **V9. A slow client.** A devtools connection whose queue would pass 128 KiB or 512 frames is
  closed with 4429; the others and the app are not delayed. The client reconnects with backoff,
  subscribes again and reads the rings.

Events are collected only while a client is attached (a devtools connection is open, or an MCP
session is live) and for 30 s after the last one left; a unit that began before is not collected.
The rings hold, at most: `requests` 256 events or 512 KiB, `errors` 128 or 512 KiB, `jobs` 64 or
128 KiB, `storage` 128 or 128 KiB, `connections` 128 or 64 KiB, `logs` 512 or 512 KiB; the oldest is dropped first. When
collection stops the rings are emptied; `seq` keeps counting. Each stream stores at most 50 events
per second (burst 100): an event over the rate is dropped and the next stored one carries
`"skipped": <count>`. Metrics ([Metrics](#metrics)) are the exception: they are collected for the
life of the app process, whether or not a client is attached.

## Snapshot and actions

- **S1. Reading a section.** `publish` to `snapshot` takes `{"section": <name>, "id": <n>,
  "offset": <n>}`. `section` is required and is one of `pre_route`, `controller`, `render`,
  `modules`, `wiring`, `ws`, `auth`, `storage`, `jobs`, `httpclient`, `contract`, `config`,
  `providers`, `bootstrap`, `cache`, `env`, `throttler` (another value: 422, `fields.section` rule `oneof`). `offset` defaults to 0; `id` is required when `offset` is not 0.
- **S2. The reply.**
  ```json
  {"schema":1,"section":"controller","id":7,"size":183211,"offset":0,"text":"{\"http\":[…"}
  ```
  `text` is a slice of the section's JSON text, at most 24,576 bytes, cut at a UTF-8 boundary;
  `size` and `offset` count bytes of UTF-8. The text is complete when
  `offset + byteLength(text) == size`. The client joins the slices and parses once.
- **S3.** A section the app does not have (no jobs, no storage module) has the text `null`.
- **S4. The kept text.** A request with `offset` 0 encodes the section then and gives it a new `id`
  (a counter per app). When the text is longer than one chunk the app keeps it for this connection:
  one kept text per connection, released when its last chunk was sent, when a new `offset` 0
  request or a run (RB1) replaces it, or when the connection closes. A text over 2 MiB answers `error` 413
  `Payload Too Large`; a text the devtools budget can't hold now answers 503 with `retryAfter` 1.
- **S5.** A request with an `offset` above 0 is answered from the kept text when `section` and `id`
  match and `offset` is at most `size`; otherwise `error` 409 `Snapshot text is gone`, and the
  client starts again at `offset` 0. Asking the same offset twice, before the last chunk, gives the
  same slice.
- **S6.** A section's content is the app's devtool snapshot of that name (Owlkei Go's
  `internal/devtool/README.md`); this protocol adds no field to it. The sections `contract` and
  `config` are specified in [Contract and configuration](#contract-and-configuration), `providers` and
  `bootstrap` in [Provider graph and bootstrap timeline](#provider-graph-and-bootstrap-timeline),
  `cache`, `env` and `throttler` in [Inspectors](#inspectors).
- **S7. Changes.** A connection subscribed to `snapshot` receives
  ```json
  {"schema":1,"section":"modules","value":[{"name":"mail","state":"ready","is_async":true,"ready_after_ms":412}]}
  ```
  for the sections `modules`, `wiring`, `jobs`, `ws` and `bootstrap`. `value` is the section's whole new value,
  left out when its encoding is over 32,768 bytes (the client reads the section again). Triggers: a
  module's state changes (`modules`, `wiring`); a job run starts, ends or is skipped (`jobs`); a
  connection of the app's WebSocket endpoint opens or closes, or one of its messages completes
  (`ws`); a step of the app's start is recorded after the start returned, or an async import ends
  (`bootstrap`). A section is published at most once per 250 ms and only when it differs from the value
  last published. The other sections are read on demand; their live facts are the streams.
- **S8. `run-job`.** `publish` with `{"name": <job name>}` (required, at most 64 bytes) replies
  `{"schema":1,"status":"started","run_id":"9f86d081884c7d65"}`. `status` is `started`, `running`
  (the job is already running), `unknown` (no job of that name, or an app without jobs),
  `stopping`, `pending` or `failed` (its module's state); `run_id` is present only with `started`.
- **S9.** A run started this way goes through the job's guards, interceptors, pipes and filters,
  obeys the no-overlap rule, has the trigger `devtool`, and does not move the job's next run.

## Streams

Common members of every event: `schema` (1), `seq`, `at` (the unit's end, or the time of a log
record; UTC, RFC 3339 with milliseconds), and `skipped` when events were dropped before it. Durations are whole microseconds
(`duration_us`) unless named otherwise. A member without a value is left out.

- **L1. `requests`.** One event per HTTP request and per WebSocket `subscribe`, `publish` or
  `unsubscribe` of the app. A handshake that upgraded is not a request (it is a `connections`
  `open`).

  | Member | Value |
  |---|---|
  | `id`, `trace_id` | the request ID (16 hex) and the trace ID (32 hex) |
  | `transport` | `HTTP` or `WS` |
  | `operation` | the HTTP method, or `SUBSCRIBE`, `PUBLISH`, `UNSUBSCRIBE` |
  | `route` | the matched pattern (`/products/{id}`, `rooms.{room}.messages`, the WebSocket path for a refused handshake); absent when nothing matched |
  | `handler` | `ProductController.READ_products_BY_id`; absent without a route |
  | `code` | the status written, or the message's answer code |
  | `duration_us` | the unit's wall time |
  | `spans` | in emit order: `stage` (`pre-route`, `middleware`, `guard`, `pre_interceptor`, `pipe`, `handler`, `post_interceptor`, `exception_filter`, `render`, `storage`), `name` (the layer's type, the handler's method, the template, or the statement with its `?`), `duration_us`, `code` (when not 0); a `storage` span adds `operation` (`exec`, `select`, `transaction`, `savepoint`), `connection` (`sqlite/default`), `rows`, `cause`, `span` and `parent` |
  | `spans_dropped` | spans left out (at most 48 per unit, and an event fits 8,192 bytes) |

  ```json
  {"schema":1,"seq":1042,"at":"2026-11-27T10:15:02.123Z","id":"9f86d081884c7d65",
   "trace_id":"4bf92f3577b34da6a3ce929d0e0e4736","transport":"HTTP","operation":"GET",
   "route":"/notes/{id}","handler":"NoteController.READ_notes_BY_id","code":200,"duration_us":1830,
   "spans":[{"stage":"guard","name":"auth.Guard","duration_us":12},
            {"stage":"storage","name":"select * from notes where id = ?","duration_us":420,
             "operation":"select","connection":"sqlite/default","rows":1,"span":"00f067aa0ba902b7"},
            {"stage":"handler","name":"READ_notes_BY_id","duration_us":1310}]}
  ```
- **L2. `errors`.** Three kinds; members besides `id`, `trace_id`, `transport` (`HTTP`, `WS` or
  `JOB`), `route`, `handler`:

  | `kind` | When | Members |
  |---|---|---|
  | `error` | the app logs `UnhandledError` (HTTP, a WebSocket message, a job run) | `code`, `error` (the logged text, at most 1,024 bytes), `filter` |
  | `panic` | the app logs `UnhandledPanic` | `panic` (the recovered value as text, at most 1,024 bytes), `stack` (at most 4,096 bytes, when logged), `filter`, `hint` |
  | `refusal` | a `requests` unit ended with a code of 400 or more | `operation`, `code`, `category`, `name` |

  For a job, `route` is the job name and the event follows the record's throttle (it has its
  `count`). A unit that failed with an error or a panic produces its `error` or `panic` event, then
  its `refusal` event with the same `id`. The `category` of a `refusal`: `stage` (a pre-route stage
  refused; `name` is the stage, `loadshed`, `hostcheck`, `csrf`…), `no-route`, the stage of the
  unit's last span that is not `exception_filter` or `storage` (`middleware`, `guard`,
  `pre_interceptor`, `pipe`, `handler`, `post_interceptor`, `render`; `name` is that span's name),
  else `other`.
- **L3. `jobs`.**

  | `kind` | When | Members |
  |---|---|---|
  | `run` | a job run ends | `name`, `handler`, `id` (the run ID), `trace_id`, `trigger` (`schedule`, `devtool`), `result` (`ok`, `refused`, `error`, `panic`), `code`, `duration_us`, `spans`, `spans_dropped` |
  | `skip` | the app logs `JobSkipped` (at most once a minute per job) | `name`, `handler`, `reason` (`running`, `late`, `pending`, `failed`), `count` |
- **L4. `storage`.**

  | Member | Value |
  |---|---|
  | `kind` | `slow` (a statement at or over the slow threshold) or `repeated` (one statement text run 5 times in one unit, once per unit and text) |
  | `connection` | the connection's name |
  | `statement` | the text as the app wrote it, with its `?`, at most 1,024 bytes |
  | `duration_us`, `rows` | `slow` only |
  | `count` | `repeated` only: 5 |
  | `route`, `handler`, `id`, `trace_id` | of the unit that ran it; absent outside a unit |
- **L5. `connections`** (the connections of the app's own WebSocket endpoint).

  | `kind` | When | Members |
  |---|---|---|
  | `open` | a handshake upgraded | `connection` (its ID) |
  | `close` | a connection ended | `connection`, `code` (the close code, 1006 without a close frame), `cause` (`peer`, `lost`, `timeout`, `protocol`, `policy`, `budget`, `slow`, `lifetime`, `shutdown`, `shutdown-abort`, `internal`, `auth`), `duration_ms` |

  No address, no user, no topic.
- **L6. No value.** No event of a stream holds a path, a concrete topic, a query string, a header, a cookie, a
  body, a form or message value, a parameter value, a statement argument, a row value, a client
  address, a user ID, a session or an API key, unless the application wrote it into one of the
  members holding text the framework did not write: `error`, `panic` and `stack`, the `name` and
  `fields` of a `logs` event (the application's own words, as its log prints them) and `statement`
  (source text). A client shows them as text, never as markup.
- **L7. `logs`.** One event per record the app's logger writes, at or above the logger's level. The
  access log's lines are not in the stream (`requests` is their devtools form), nor are the
  devtools' own records. A client filters by `level`; the stream itself has no filter.

  | Member | Value |
  |---|---|
  | `level` | `debug`, `info`, `warn`, `error` or `fatal` |
  | `name` | the record's message: the record's name for the framework's records (`UnhandledError`), the application's text for its own; at most 256 bytes |
  | `id`, `trace_id` | the request ID and the trace ID of the unit that logged; `id` equals the `id` of the unit's `requests` and `errors` events |
  | `route`, `handler` | the matched pattern (`/notes/{id}`, a topic pattern, a job name), never a path, and the handler |
  | `fields` | an object: the record's other fields in the line's order, with the values the JSON log line has after masking (a masked one reads `[REDACTED]`); a text over 2,048 bytes is cut and ends with `[TRUNCATED]` |
  | `fields_dropped` | fields left out: the last ones of a `fields` over 6,144 bytes, or all of them when the event would pass 8,192 bytes |

  `id`, `trace_id`, `route` and `handler` are at most 512 bytes each. Control and bidirectional
  control characters are always `\u` escapes. `seq` orders the stream; the `at` of two records
  written at once may differ from that order. The last 50 events of the burst are kept for `warn`,
  `error` and `fatal`: a flood of `debug` and `info` records is dropped first, and counted in
  `skipped`.

  ```json
  {"schema":1,"seq":1042,"at":"2026-12-04T10:15:02.123Z","level":"error","name":"UnhandledError",
   "id":"9f86d081884c7d65","trace_id":"4bf92f3577b34da6a3ce929d0e0e4736",
   "route":"/notes/{id}","handler":"NoteController.READ_notes_BY_id",
   "fields":{"method":"GET","error":"sql: no rows in result set"}}
  ```

## Metrics

Counts of the app's work over time, kept in memory for the life of the app process: a client that
pairs hours after the start reads what happened meanwhile. Times are whole Unix seconds (`…_s`),
durations whole microseconds (`…_us`), sizes bytes (`…_bytes`).

### The HTTP series

- **H1. Series.** `total` (every counted request), one series per registered route, `unmatched`
  and `other`. Every counted request is in `total` and in exactly one of the others. Counted: every
  HTTP request of the app that ends, except a handshake that upgraded (101) and the devtools' own
  requests. WebSocket messages and job runs are not series (W3 counts the WebSocket).
- **H2. Routes.** The registered routes are fixed when the app starts: the app's routes (pages,
  `SERVE_` routes, redirects, `/assets/*`) in the order of the `controller` section, the WebSocket
  path as `GET`, then the `public/` files. A route is its method and its pattern
  (`/notes/{id}`); the versions of one route share a series. The first 1,024 keys have a series;
  `routes_untracked` counts the keys left out, whose requests count in `other`.
- **H3. Attribution.** A request that matched no route (a stage's own answer, 404, 405, 410, a
  refused path, any method token) counts in `unmatched`; a matched one in its route's series, with
  `HEAD` counted on `GET`; a key with no series in `other`. A request never creates a series.
- **H4. Status class.** 300 to 399: `3xx`; 400 to 499: `4xx`; 500 and above: `5xx`; below 300:
  `2xx`.
- **H5. Histogram.** 16 buckets: bucket `i` (0 to 14) counts the requests whose duration is at most
  `bounds_us[i]` and more than the bound before it; bucket 15 those over 5 s. The bounds are 100,
  250, 500, 1,000, 2,500, 5,000, 10,000, 25,000, 50,000, 100,000, 250,000, 500,000, 1,000,000,
  2,500,000 and 5,000,000 µs.
- **H6. `sum_us`.** The sum of the durations of the slot's requests, truncated once per slot.
- **H7. Stage times.** `stages_us[i]` sums, for the slot's requests, the spans (L1) of the stage
  `stages[i]`: `pre-route`, `middleware`, `guard`, `pre_interceptor`, `pipe`, `handler`,
  `post_interceptor`, `exception_filter`, `render`, `storage`; a `storage` span counts only with
  `operation` `exec` or `select`. `stages_us[i] / requests` is the mean time per request; storage
  time lies inside the stage that ran the statement, so the stages need not add up to the
  duration.
- **H8.** A unit whose stage spans could not all be kept (more than 4,096 units in flight) is still
  counted, with the stage times that were kept.
- **H9.** `handlers` lists the handler names of a route's versions in registration order, at most
  4, each at most 256 bytes; `route` is at most 1,024 bytes.
- **H10. No value.** `method`, `route` and `handlers` are the app's own registered text. No
  document or event holds a path, a path value, a query, a header, a method token a client sent,
  an address, or a request, trace or user ID.

### Runtime and WebSocket points

- **W1. Runtime.** Every tick samples the process once:

  | Member | Value of a slot |
  |---|---|
  | `cpu_us` | the CPU time (user and system) the process used during the slot |
  | `heap_bytes` | the last sample: bytes of heap objects |
  | `memory_bytes` | the last sample: memory the Go runtime holds from the system |
  | `goroutines` | the last sample |
  | `gc_count` | GC cycles ended during the slot |
  | `gc_pause_us` | their stop-the-world pause time |
  | `gc_pause_max_us` | the longest single pause among them (0 without a cycle) |
- **W2.** `cpu_us` is absent everywhere on a platform that gives no CPU time. `cpus` is the number
  of CPUs the app may use: CPU percent is `cpu_us / (step_s × 10,000)`, at most `cpus × 100`.
- **W3. WebSocket.** Only for an app with a WebSocket endpoint; otherwise `ws` is absent
  everywhere. `open` is the last sample of open connections; `opened`, `closed`, `refused` are the
  handshakes that upgraded, the connections closed and the handshakes refused during the slot;
  `subscribe`, `publish`, `unsubscribe`, `ping` the messages of each kind; `2xx`, `4xx`, `5xx` the
  answers by class; `published`, `delivered` the publish calls and the frames queued to
  connections. The devtools' own connections are never counted.

### Slots and windows

- **N1. Slots.** A slot is named by its start, a multiple of its step. A tick runs every 10 s, on
  the wall clock's multiples of 10 s, and seals the 10 s slot that just ended. A tick whose slot is
  not after the newest sealed one (a clock set back) adds to the newest slot. Slots no tick sealed
  (the machine slept) hold nothing and are not listed.
- **N2. Rings.** `total`, the runtime and the WebSocket points keep 90 slots of 10 s and 360 slots
  of 1 min; a route, `unmatched` and `other` keep 15 slots of 1 min and 36 slots of 10 min.
- **N3. Longer slots.** A count, a sum, `cpu_us`, `gc_count`, `gc_pause_us` is the sum of the
  slot's ticks; `heap_bytes`, `memory_bytes`, `goroutines`, `open` the last tick's;
  `gc_pause_max_us` the largest.
- **N4. Windows of the app's series.** `now_s` is the end of the newest sealed 10 s slot (0 before
  the first tick). `5m` and `15m` are the sealed 10 s slots that start at or after `now_s - 300`
  and `now_s - 900` (`step_s` 10, at most 30 and 90 points); `1h` and `6h` the newest 60 and 360
  slots of 1 min (`step_s` 60); the newest of those covers `now_s - at_s` seconds.
- **N5. Windows of the routes.** Whole slots: `5m` and `15m` the newest 5 and 15 slots of 1 min,
  `1h` and `6h` the newest 6 and 36 slots of 10 min, the one being filled included. `from_s` is
  the start of the oldest slot, or `since_s` when that is later; `seconds` is `now_s - from_s`.
  `total` is the app's series over the same slots, so a route's share of it is exact.
- **N7.** History lives in memory: after a restart every series is empty and `since_s`, the
  start, is new.

### The topics

- **Q1.** `metrics` and `metrics-routes` (V3). A connection subscribes before it publishes (409).
- **Q2. `metrics`, `publish`.** `data` is `{"window": <w>, "after_s": <n>}`: `window` required, one
  of `5m`, `15m`, `1h`, `6h`; `after_s` optional, 0 or more, default 0. The reply:
  ```json
  {"schema":1,"window":"15m","step_s":10,"now_s":1795947310,"since_s":1795940531,"cpus":8,
   "bounds_us":[100,250,500,1000,2500,5000,10000,25000,50000,100000,250000,500000,1000000,2500000,5000000],
   "stages":["pre-route","middleware","guard","pre_interceptor","pipe","handler","post_interceptor","exception_filter","render","storage"],
   "at_s":[1795947290,1795947300],
   "http":{"2xx":[41,38],"3xx":[0,1],"4xx":[2,0],"5xx":[0,0],"sum_us":[88210,70114],
           "buckets":[[3,20,12,5,2,1,0,0,0,0,0,0,0,0,0,0],[2,19,11,6,1,0,0,0,0,0,0,0,0,0,0,0]],
           "stages_us":[[0,0,610,0,940,71200,0,0,0,52100],[0,0,570,0,880,55900,0,0,0,40300]]},
   "runtime":{"cpu_us":[182000,164000],"heap_bytes":[18234568,18301224],"memory_bytes":[41234432,41234432],
              "goroutines":[14,14],"gc_count":[1,0],"gc_pause_us":[212,0],"gc_pause_max_us":[212,0]},
   "ws":{"open":[2,2],"opened":[0,0],"closed":[0,0],"refused":[0,0],"subscribe":[0,0],"publish":[12,9],
         "unsubscribe":[0,0],"ping":[1,1],"2xx":[12,9],"4xx":[0,0],"5xx":[0,0],"published":[12,9],"delivered":[24,18]},
   "more":false}
  ```
  Every array under `http`, `runtime` and `ws` has one entry per entry of `at_s`, oldest first;
  `buckets` and `stages_us` hold one inner array per point (16 and 10 numbers). Two neighbors of
  `at_s` further apart than `step_s` are a time without a tick (N1). Before the first tick `now_s`
  is 0 and every array is empty.
- **Q3. Paging.** The reply holds the points whose `at_s` is greater than `after_s`, oldest first,
  as many as fit V4, at least one when one exists; `more` tells that newer points were left out,
  and the client asks again with `after_s` set to the last `at_s` it received.
- **Q4. `metrics`, events.** After each tick, a subscribed connection receives the slot the tick
  sealed, as scalars, also when the slot had no request:
  ```json
  {"schema":1,"at_s":1795947300,"step_s":10,
   "http":{"2xx":38,"3xx":1,"4xx":0,"5xx":0,"sum_us":70114,
           "buckets":[2,19,11,6,1,0,0,0,0,0,0,0,0,0,0,0],"stages_us":[0,0,570,0,880,55900,0,0,0,40300]},
   "runtime":{"cpu_us":164000,"heap_bytes":18301224,"memory_bytes":41234432,"goroutines":14,
              "gc_count":0,"gc_pause_us":0,"gc_pause_max_us":0},
   "ws":{"open":2,"opened":0,"closed":0,"refused":0,"subscribe":0,"publish":9,"unsubscribe":0,"ping":1,
         "2xx":9,"4xx":0,"5xx":0,"published":9,"delivered":18}}
  ```
  It is not a stream: no `seq`, no ring, no `skipped`, no rate. A tick that sealed no new slot
  sends the newest slot again with its new values. A client that missed events reads the window
  again with `after_s`.
- **Q5. `metrics-routes`, `publish`.** `data` is `{"window": <w>, "offset": <n>, "limit": <n>}`:
  `window` as in Q2; `offset` optional, 0 or more, default 0; `limit` optional, 1 to 200, default
  100. The reply:
  ```json
  {"schema":1,"window":"1h","now_s":1795947310,"from_s":1795944000,"since_s":1795940531,"seconds":3310,
   "bounds_us":[…],"stages":[…],
   "total":{"2xx":1795,"3xx":12,"4xx":30,"5xx":3,"sum_us":3937600,"buckets":[…16],"stages_us":[…10]},
   "unmatched":{"2xx":0,"3xx":0,"4xx":9,"5xx":0,"sum_us":410,"buckets":[…16],"stages_us":[…10]},
   "other":{"2xx":0,"3xx":0,"4xx":0,"5xx":0,"sum_us":0,"buckets":[…16],"stages_us":[…10]},
   "routes":[{"method":"GET","route":"/notes/{id}","handlers":["NoteController.READ_notes_BY_id"],
              "2xx":120,"3xx":0,"4xx":3,"5xx":1,"sum_us":183000,"buckets":[…16],"stages_us":[…10]}],
   "routes_untracked":0,"next":0}
  ```
  `routes` holds the registered routes with at least one request in the window, in the order of
  H2.
- **Q6. Paging.** `offset` is a position in the order of H2. The reply scans from it and holds at
  most `limit` rows, and as many as fit V4; `next` is the position to continue from, 0 when the
  scan reached the end. `total`, `unmatched`, `other` and `routes_untracked` are in every page.
- **Q7. Validation** (V6). A missing or unknown `window`, a negative `after_s` or `offset`, a
  `limit` outside 1 to 200: `error` 422 with `fields` naming the member (rules `required`,
  `oneof`, `min`, `max`), never the value sent.
- **Q8. Limits.** A reply's `data` is at most 49,152 bytes, an event's at most 8,192 bytes, with
  every counter at its largest value too.

## Contract and configuration

Two sections of the snapshot, read like every section (S1-S5). `contract` tells, per route, the
answers the app can predict and the answers given since the app started; `config` is the
configuration the app runs with.

In `contract`, a member whose value is 0, false, empty text or an empty list is left out, except
`status`, `count`, `answers`, `seen` and `routes`. In `config`, every member of a group that is on
is present.

### The `contract` section

- **CT2. The section.** `contract` and `config` follow `httpclient` in S1, and are in the hello's
  `sections` of every app that serves the devtools. No change event (S7) is sent for them: a client
  reads `contract` again when it wants new counts.
- **CT3. The value.**
  ```json
  {"since_s":1795940531,
   "app":{"answers":[{"status":400,"from":"path"},{"status":400,"from":"stage","by":"hostcheck"},
                     {"status":421,"from":"stage","by":"hostcheck"},{"status":403,"from":"stage","by":"csrf"},
                     {"status":404,"from":"no-route"},{"status":405,"from":"no-route"}],
          "seen":[{"status":404,"count":12},{"status":418,"count":1,"is_unpredicted":true}]},
   "routes":[
    {"id":"Qx3fZk0aB1cd","method":"PUT","route":"/notes/{id}","handler":"UPDATE_notes_BY_id",
     "operation":"UPDATE","state":"ready",
     "answers":[{"status":401,"from":"user","by":"accounts.User"},
                {"status":403,"from":"guard","by":"auth.Permission"},
                {"status":403,"from":"guard","by":"auth.Can[github.com/acme/shop/notes.Note]"},
                {"status":400,"from":"input","by":"owlkei.Input"},
                {"status":413,"from":"input","by":"owlkei.Input"},
                {"status":415,"from":"input","by":"owlkei.Input"},
                {"status":422,"from":"pipe","by":"notes.UpdateNote"},
                {"status":200,"from":"handler"}],
     "seen":[{"status":200,"count":120},{"status":401,"count":7},
             {"status":404,"count":3,"is_unpredicted":true},{"status":500,"count":2},
             {"status":429,"count":4,"is_before_handler":true,"is_unpredicted":true}],
     "errors":[{"type":"*pgconn.PgError","count":1}],"panics":1}]}
  ```
  `since_s` is when counting started, as in the metrics (Q2).
- **CT4. Entries.** One entry per component of the `controller` section, in that section's order,
  except a `public/` file and the `/assets/*` route. `id` is that component's `id`; `handler` its
  `handler` (the method's name, without its controller); `version` its `versioning.value`; `method`
  its `http_method`; `route` is the pattern as the streams and the metrics write it (no trailing
  slash, `/` kept).
- **CT5. `operation`.** The first word of the handler's method name: `READ`, `CREATE`, `UPDATE`,
  `MODIFY`, `DELETE`, `PREFLIGHT`, `RENDER`, `SUBMIT`, `SERVE`; `REDIRECT` for a redirect route.
  The `GET` component of a `SUBMIT_x` without `RENDER_x` has `operation` `SUBMIT` and `method` `GET`.
- **CT6. `state`.** `ready` for a route that does not wait for an async module; else its module's
  state, `pending`, `ready` or `failed`, when the section is read.
- **CT7. `seen`** and the members `seen_other`, `errors`, `errors_other`, `panics`, `is_untracked`:
  [Seen answers](#seen-answers).
- **CT8. Limits.** `route` is cut to 1,024 bytes, `handler` to 256, `by` and `type` to 128, each at
  a UTF-8 boundary. `answers` holds at most 24 rows; `answers_cut` is the number left out, from the
  end. Entries are added in order while the section's text is under 1,572,864 bytes; `routes_cut`
  is the number of entries left out. The section's text is therefore always under S4's 2 MiB.
- **CT9. Without metrics** every `seen` is empty, and `since_s` and `is_untracked` are left out; the
  predicted answers are the same. An app that serves the devtools always has metrics.
- **CT10. No value.** Every text of the section is a name fixed when the app starts (a pattern, a
  handler, a layer, pipe or user type, a stage) or the Go type name of an error. No path, path
  value, query, header, body, cookie, method token a client sent, error text, panic value, stack,
  address, or request, trace or user ID.

### Predicted answers

- **AN1. A row** is `{"status": <int>, "from": <place>, "by": <name>}`; `by` is left out where the
  tables below give none. Rows come in the order of AN2 and AN3; inside one place, by the order
  given there, then by status ascending. Two rows equal in all three members are one row.
- **AN2. `app.answers`**, what a request can get before a route's own chain:

  | `from` | `by` | Statuses | When |
  |---|---|---|---|
  | `path` | - | 400 | always |
  | `stage` | the stage's name as in `pre_route` | the stage's (AN4), in the stages' fixed order | for each stage that is on and declares |
  | `no-route` | - | 404, 405 | always |

- **AN3. A route's `answers`:**

  | `from` | `by` | Statuses | When |
  |---|---|---|---|
  | `gate` | - | 503 | the route waits for an async module, whatever its state |
  | `redirect` | - | 307 | a redirect route; it has no other row |
  | `stage` | `loadshed` | 503 | `loadshed` is on and the route can read a request body: every route of `POST`, `PUT`, `PATCH` and `DELETE`, or one that takes the raw request |
  | `user` | the user type as Go prints it | 303 on a page route, else 401; and 429 when the `auth` section has `api_keys` | the handler takes the user, or a rights guard is bound |
  | `guard` | the guard's name, as its `guard` span and the `controller` section name it (a generic type keeps its full type argument; a client may shorten it) | 403 for a rights guard (`auth.Role`, `auth.Permission`, `auth.Can`); the guard's own for one that declares (AN4) | per guard, in the route's guard order (global, module, controller). A guard that is neither has no row |
  | `input` | `owlkei.Input`, `owlkei.Form` or `owlkei.File` | `owlkei.Input` on a JSON route: 400, 413, 415; on a `SUBMIT_`: 400, 413, 415, 503. `owlkei.Form`, `owlkei.File`: 400, 413, 503 | the handler takes that type, or a pipe of it; `owlkei.Input` rows first |
  | `pipe` | the pipe's type, as its `pipe` span names it | 422 | per pipe parameter with a `Check` or `validate` tags, in parameter order |
  | `static` | - | 206, 301, 304, 403, 404, 416 | a `SERVE_` route |
  | `handler` | - | 200 | every route that is not a redirect route |

- **AN4. Declarations.** `loadshed` 503; `hostcheck` 400, 421; `httpsredirect` 308, 400; `cors` 204,
  403; `csrf` 403; the throttler's guard 429. `proxy`, `headers` and `compress` declare nothing.
- **AN5. A route whose module is not ready** (`pending`, `failed`) has the `gate` row alone.
- **AN6. A lower bound.** The list is what the framework can read before a request. A handler, a
  user-written guard, interceptor, pipe `Transform`, middleware or filter can answer anything else,
  a filter can rewrite a listed status, and an input read inside a handler's body adds no `input`
  row. 500 (an unhandled error or a panic) is possible on every route and is never listed. A
  handler that returns its own status may never answer the 200 row.

### Seen answers

- **SN1. Counted.** Every request the metrics count ([Metrics](#metrics)) on a route that has an
  entry (CT4) adds 1 to one status of one table. The table is the one of the method (`HEAD` read as
  `GET`), the route pattern and the handler.
- **SN2. Versions, and before the handler.** The versions of one route are different handlers, so
  each has its own table. A request with a route and no handler (a middleware answered, or the
  route's module is not ready) is counted in the route's `before` table, which the versions of that
  route share; its rows have `"is_before_handler": true` in each of their entries.
- **SN3. No route.** A request without a route (a stage's answer, 400 for the path, 404, 405, a
  global middleware) is counted in the table of `app.seen`.
- **SN4. Statuses per table.** A table holds 12 distinct statuses. A request with a thirteenth adds
  to the table's `other`; `seen_other` is the sum of `other` of the entry's own table and of its
  `before` table.
- **SN5. Handlers per route.** Tables exist for the first 4 handlers of a method and pattern. A
  later version's entry has `"is_untracked": true` and an empty `seen`; so does every entry of a
  route the metrics do not track (H2). `routes_untracked` is the number of such
  entries.
- **SN6. Lifetime.** Counts grow from the app's start until the process ends, whether or not a
  client is attached; nothing is windowed, reset or written to disk.
- **SN7. Failures.** Where the app logs `UnhandledError` for an HTTP request, the table of that
  request counts the error's type name (SN8). Where it logs `UnhandledPanic`, the table counts one
  panic. A table holds 4 distinct type names; another adds to `errors_other`. An entry's `errors`
  (by count descending, then name), `errors_other` and `panics` are the sums over its own table and
  the `before` table. They are the records' counts: an exception answered with 500, a request whose
  client left and an error a user filter answered are in the 500 row and in neither.
- **SN8. The type name** is the Go type of the first error in the chain (at most 8 steps) that is
  not a wrapper or a plain text error of Go's `fmt` and `errors` packages; when every one is, the
  type of the error itself. `fmt.Errorf("load: %w", &pgconn.PgError{})` gives `*pgconn.PgError`;
  `errors.New("x")` gives `*errors.errorString`. Cut to 128 bytes.
- **SN9. Marked.** A row has `"is_unpredicted": true` when its status is 400 or more, is not 500,
  and is the status of no row of the entry's `answers` (for `app.seen`: of `app.answers`), the rows
  counted by `answers_cut` included.
- **SN10. Rows.** `seen` lists the statuses counted at least once: the entry's own rows by status
  ascending, then the `before` rows by status ascending. A route without a request has
  `"seen": []`.
- **SN11. Nothing lost, nothing twice.** With concurrent requests, the sum of a table's counts and
  its `other` equals the requests counted in it.

### The `config` section

- **CF2. The value** (an app with pages, a WebSocket endpoint, `Hosts`, `Headers`, `CSRF` off on
  purpose):
  ```json
  {"app":{"startup_timeout_ms":30000,"is_access_log":true,"is_devtool":true,"is_devtool_remote":false},
   "server":{"port":3000,"shutdown_timeout_ms":30000,"is_h2c":false,
             "tls":{"state":"on","source":"files","min_version":"1.2"},
             "read_header_timeout_ms":5000,"read_timeout_ms":30000,"write_timeout_ms":30000,
             "idle_timeout_ms":75000,"max_header_bytes":65536,
             "max_connections":2730,"max_connections_per_address":682,"max_connections_source":"default"},
   "http":{"max_body_bytes":10485760,"max_input_bytes":1048576,"serve_dirs":["downloads"]},
   "render":{"state":"on","dir":"web","is_reload":true,"has_layout":false},
   "ws":{"state":"on","path":"/ws","max_memory":268435456,"max_memory_source":"default",
         "max_connections":2978,"max_connections_source":"memory","max_connections_per_ip":32,
         "max_memory_per_ip":33554432,"max_lifetime":"24h0m0s"},
   "versioning":{"state":"on","type":"header","key":"X-API-Version","default_version":"1"},
   "proxy":{"state":"off"},
   "hosts":["app.example.com"],
   "origins":["https://app.example.com"],
   "load_shed":{"state":"on","mode":"adaptive","max_in_flight":0,"max_queue":64},
   "https_redirect":{"state":"off"},
   "headers":{"state":"on","values":{"Content-Security-Policy":"default-src 'self'; …",
              "Cross-Origin-Embedder-Policy":"-","Cross-Origin-Opener-Policy":"same-origin",
              "Cross-Origin-Resource-Policy":"same-origin","Permissions-Policy":"camera=(), …",
              "Referrer-Policy":"no-referrer","Strict-Transport-Security":"max-age=63072000; includeSubDomains",
              "X-Frame-Options":"DENY"}},
   "cors":{"state":"off"},
   "csrf":{"state":"disabled"},
   "compress":{"state":"on","min_size_bytes":1024},
   "security_check":{"missing":["auth-https","devtool"],"unguarded":[],"unguarded_subscribe":[],
                     "module_guards":[],"version_guards":[],"is_cut":false}}
  ```
- **CF3. Rules of the members.** Every member of CF2 is always present. A group that can be off has
  `state`: `on`, `off`, or `disabled` for `headers` and `csrf` turned off on purpose; a group that
  is not `on` has `state` alone. `hosts` and `origins` are `[]` when not set. Values are the
  resolved ones: a default where the option was left zero, `-1` for `http.max_body_bytes` without a
  limit, `max_input_bytes` the limit `Input` really has (the lower of the two limits). In
  `headers.values`, `"-"` is a header that is not sent. `versioning.type` is `query`, `header`,
  `media-type` or `custom`. `server.tls.source` is `files`, `config` or `files+config`;
  `min_version` is `1.0` to `1.3`. `load_shed.mode` is `fixed` or `adaptive`; `max_in_flight` is the
  option as written. `proxy` is always `off` here, since an app with `Proxy` serves no devtools; its
  other members are `mode` (`proxies`, `hops`), `trusted`, `hops`, `header` (`x-forwarded`,
  `forwarded`) and `is_host_forwarded`.
- **CF4. The allow list.** Each option of the app (`AppOptions`) is in this table; an option that is
  not here is not sent.

  | Option | Member, or why it is hidden |
  |---|---|
  | `Logger` | hidden: a code value |
  | `StartupTimeout`, `IsAccessLog`, `IsDevtool`, `IsDevtoolRemote` | `app.startup_timeout_ms`, `app.is_access_log`, `app.is_devtool`, `app.is_devtool_remote` |
  | `Server.Port`, `Server.ShutdownTimeout`, `Server.IsH2C` | `server.port`, `server.shutdown_timeout_ms`, `server.is_h2c` |
  | `Server.TLS.CertFile` | hidden: a file path; `server.tls.source` says a file is used |
  | `Server.TLS.KeyFile` | hidden: the path of the private key |
  | `Server.TLS.Config` | hidden: it holds key material; only its `MinVersion` is read, into `server.tls.min_version` |
  | `HTTP.MaxBodyBytes`, `HTTP.MaxInputBytes`, `HTTP.ServeDirs` | `http.max_body_bytes`, `http.max_input_bytes`, `http.serve_dirs` (as written) |
  | `Render.FS` | hidden: a code value; `render.state` says it is set |
  | `Render.Dir`, `Render.IsReload` | `render.dir`, `render.is_reload` |
  | `Render.Layout` | hidden: a code value; `render.has_layout` |
  | `WS.Path`, `WS.MaxMemory`, `WS.MaxConnections`, `WS.MaxConnectionsPerIP`, `WS.MaxLifetime` | `ws.path`, `ws.max_memory`, `ws.max_connections`, `ws.max_connections_per_ip`, `ws.max_lifetime` |
  | `Versioning.Type`, `Versioning.Key`, `Versioning.DefaultVersion` | `versioning.type`, `versioning.key`, `versioning.default_version` |
  | `Versioning.Extractor` | hidden: a code value; `type` `custom` says it exists |
  | `Proxy.TrustedProxies`, `Proxy.TrustedHops`, `Proxy.Header`, `Proxy.IsHostForwarded` | `proxy.trusted`, `proxy.hops`, `proxy.header`, `proxy.is_host_forwarded` |
  | `Hosts`, `Origins` | `hosts`, `origins` |
  | `LoadShed.IsEnabled`, `LoadShed.MaxInFlight`, `LoadShed.MaxQueue` | `load_shed.state`, `load_shed.max_in_flight`, `load_shed.max_queue` |
  | `HTTPSRedirect.IsEnabled`, `HTTPSRedirect.Host`, `HTTPSRedirect.Port` | `https_redirect.state`, `https_redirect.host`, `https_redirect.port` |
  | `Headers.IsEnabled`, `Headers.IsDisabled` | `headers.state` |
  | `Headers.ContentSecurityPolicy` and the seven other header fields | `headers.values["<the header's name>"]` |
  | `CORS.IsEnabled` | `cors.state` |
  | `CORS.AllowMethods`, `CORS.AllowHeaders`, `CORS.ExposeHeaders`, `CORS.MaxAge`, `CORS.IsAllowCredentials`, `CORS.IsAllowPrivateNetwork` | `cors.allow_methods`, `cors.allow_headers`, `cors.expose_headers`, `cors.max_age_s`, `cors.is_allow_credentials`, `cors.is_allow_private_network` |
  | `CSRF.IsEnabled`, `CSRF.IsDisabled` | `csrf.state` |
  | `Compress.IsEnabled`, `Compress.MinSize` | `compress.state`, `compress.min_size_bytes` |

  Members with no option of their own: `server.tls.state`, `server.tls.source`,
  `server.tls.min_version`, the four `server.…_timeout_ms` that have no option,
  `server.max_header_bytes`, the three `server.max_connections…`, `render.state`,
  `render.has_layout`, `ws.state`, `ws.max_memory_source`, `ws.max_connections_source`,
  `ws.max_memory_per_ip`, `versioning.state`, `proxy.state`, `proxy.mode`, `load_shed.mode`, and
  `security_check`.
- **CF5. Same values as the other sections.** The members of `headers`, `cors`, `https_redirect`,
  `compress` and `hosts` and `load_shed.mode` are the values the `pre_route` section sends; `ws` has
  the members of `options` in the `ws` section, with the same values. `origins` is the set `cors`
  shows as `allow_origins`.
- **CF6. `server` limits.** The four timeouts and `max_header_bytes` are the ones the app's server
  runs with. `max_connections` and `max_connections_per_address` bound its open connections;
  `max_connections_source` is what decided them: `memory` (the memory limit), `default` (no memory
  limit) or `files` (the open file limit).
- **CF8. Limits.** A list holds at most 256 entries, each cut to 256 bytes; a header value is cut to
  8,192 bytes. The section is under 512 KiB; a usual app's is under 4 KiB.
- **CK2. `security_check`.** `missing`: the names of the app's `SecurityCheck` warning, in its order
  (`[]` when nothing is missing). `unguarded`, `unguarded_subscribe`, `module_guards`,
  `version_guards`: the full lists behind the warning's attributes, sorted as there, each at most
  256 names; `is_cut` is true when a list was cut. The names' meanings are Owlkei Go's `README.md` ›
  The `SecurityCheck` warning; a client shows a name it does not know as it is.

## Provider graph and bootstrap timeline

Two more sections of the snapshot, read like every section (S1-S5). `providers` is the app's
dependency graph: every module, provider and controller, and what each field was injected with.
`bootstrap` is the app's start, step by step.

In both, a member whose value is 0, false, empty text or an empty list is left out, except
`modules`, `components`, `steps`, `module`, `to`, `at_us`, and `duration_us` where BT2 gives one.

### The `providers` section

- **PV2. The sections.** `providers` and `bootstrap` follow `config` in S1. Both are in the
  hello's `sections` of every app that serves the devtools, and never have the text `null`.
- **PV3. The value:**
  ```json
  {"modules":[{"name":"httpclient","is_global":true},
              {"name":"httpadapter.NewModule"},
              {"name":"main.NewAppModule","is_root":true,"imports":[0,1]}],
   "components":[
    {"kind":"provider","type":"httpclient.Service","package":"go.owlkei.com/owlkei/modules/httpclient",
     "module":0,"is_global":true},
    {"kind":"provider","type":"memory.TaskRepository","package":"example.com/tasks/infrastructure/memory","module":1},
    {"kind":"provider","type":"webhook.Notifier","package":"example.com/tasks/infrastructure/webhook","module":1,
     "fields":[{"name":"HTTP","to":0,"scope":"global"}]},
    {"kind":"provider","type":"usecase.CreateTask","package":"example.com/tasks/usecase","module":1,
     "fields":[{"name":"Tasks","port":"domain.TaskRepository","to":1,"scope":"own"}]},
    {"kind":"controller","type":"httpadapter.TaskController","package":"example.com/tasks/adapter/http","module":1,
     "fields":[{"name":"Create","to":3,"scope":"own"}],"routes":["Qx3fZk0aB1cd"]}]}
  ```
- **PV4. `modules`.** One entry per module, in the order the app discovers them (a module comes after
  the modules it imports; the root is last when the start returns). `name` is the module's name, as
  the `modules` and `wiring` sections print it. `state` is `pending` or `failed`, left out when the
  module is ready. `is_global` is its `IsGlobal`; `is_root` is true for the module given to `Create`.
  `imports` are the indexes of the modules it imports, `Imports` first, then `AsyncImports`, in the
  listed order; a module factory counts as the module it returned and is absent until it returned. A
  module an async factory returns later, and the modules that one imports, are appended: an index
  never changes after `Create()` returned.
- **PV5. `components`.** For each module in order: its providers in the order of `Providers(...)`,
  then its controllers in the order of `Controllers(...)`. A type listed by several modules is one
  component, of the first of them in `modules`. `kind` is `provider` or `controller`. `type` is the
  type as Go prints it (`usecase.CreateTask`); `package` is its import path; `module` is the index of
  its module. `is_global` is true for a provider every module can inject: a module that lists it has
  `IsGlobal` or is the root. Components are appended like modules; an index never changes after
  `Create()` returned.
- **PV6. `fields`.** One entry per exported field of the component's struct that the framework fills,
  in declaration order; `name` is the field's name (an embedded field: its type's name). The first
  row that applies:

  | The field's type | Entry |
  |---|---|
  | a provider type in the module's scope | `to`: that provider's component; `scope`: `own` when the component's module lists the provider, else `import` |
  | a provider type every module can inject | `to`; `scope` `global` |
  | `log.Logger`, `owlkei.Publisher` | `builtin`: `logger`, `publisher` |
  | an interface with a provider behind it | `port`: the interface as Go prints it; `to`: the provider behind it; `scope` by the same three cases |
  | an interface that waits for an async module | `port` alone |
  | anything else (a setting, an interface set at declaration, an unexported field) | no entry |

  A provider that is both imported and global has `scope` `import`. `to` is left out when its
  component was cut (PV9). A field whose provider comes from an async factory that has not returned yet
  has no entry until it did.
- **PV7. A controller's handlers.** `routes`: the `id`s of the `controller` section's components this
  controller serves (its redirect routes and the `GET` of a `SUBMIT_` without `RENDER_` included), in
  that section's order. `topics`: the `pattern`s of the `ws` section's topics it handles, sorted.
  `jobs`: the `name`s of its jobs in the `jobs` section, sorted. A controller that waits for an async
  module has them from the start, like its routes.
- **PV8. No value.** Every text is a name fixed when the program was built: a module name, a type, an
  import path, a field name, a route `id`, a topic pattern, a job name. No field value, no provider
  value, no option, no address.
- **PV9. Limits.** A name is cut to 256 bytes at a UTF-8 boundary. A list inside one module or one
  component (`imports`, `fields`, `routes`, `topics`, `jobs`) holds at most 256 entries; that object
  then has `"is_cut": true`. `modules` holds at most 2,048 entries (`modules_cut`: the number left
  out). Components are added in order while the section's text is under 1,572,864 bytes;
  `components_cut` is the number left out. An index that points at an entry left out is left out. The
  text is therefore under S4's 2 MiB.
- **PV10. One read is one view.** Every index of a text is valid in that text. No change event is sent
  for `providers`; it can differ from the last read only after a `modules` or `wiring` change event
  (S7).

### The `bootstrap` section

- **BT1. The value** (an async module that answered at the third attempt):
  ```json
  {"started_at":"2026-12-04T09:12:01.123Z","create_us":4120,"is_settled":true,
   "steps":[
    {"kind":"init","name":"main.NewAppModule","module":1,"at_us":310,"duration_us":0},
    {"kind":"factory","name":"warehouse.NewModule","module":2,"at_us":3900,"duration_us":3004211,
     "is_async":true,"attempts":2},
    {"kind":"init","name":"warehouse.NewModule","module":2,"at_us":3008300,"duration_us":0},
    {"kind":"ready","name":"warehouse.NewModule","module":2,"at_us":3008420},
    {"kind":"init","name":"stock.NewModule","module":0,"at_us":3008500,"duration_us":0},
    {"kind":"ready","name":"stock.NewModule","module":0,"at_us":3008910}]}
  ```
  `started_at` is the start of `Create()`, UTC with milliseconds. `create_us` is the time from there to
  the return of `Create()`, left out while it runs.
- **BT2. A step** is recorded when it ends, and `steps` keeps that order. `at_us` is the time from the
  start of `Create()` to the step's start (for `ready` and `failed`: the instant). `duration_us` is
  present, also when 0, for `factory`, `init` and `on_ready`. `module` is the module's index in the
  `modules` of `providers` (PV4) and `name` its name; a step about an async import that has no module
  yet has `name` alone, the label the `modules` section gives it. A client skips a step whose `kind`
  it does not know.
- **BT3. `factory`.** One per call of a module factory. `name` is the function's name without the
  directory of its import path (`warehouse.NewModule`); `module` is the module it returned. `is_async`
  is true for a factory of an `AsyncImports` entry, or imported by a module of one. `attempts` is the
  number of failed `owlkei.Retry` attempts while the call ran. `result` is left out when it returned a
  module, else `error` (an error, or a nil module) or `panic`. A factory in `Imports` that fails stops
  the app, so only an async step has a `result`. A call that ends because the app is stopping records
  nothing.
- **BT4. `init`.** One per module, the first time the app initialises it, in the order the `OnInit`
  hooks run: every module that is ready at `Create()`, and an async module when it is built.
  `duration_us` is the time of its `OnInit` hook, 0 for a module without one. The `storage.Register`
  module is initialised before every other module: its duration also holds opening the database and
  applying the migrations, and no other step's duration holds it. An `OnInit` that panics in an async
  module has `result` `panic`.
- **BT5. `on_ready`.** One per module that has an `OnReady` hook, when the hook returned; a hook of an
  async module that panicked has `result` `panic`.
- **BT6. `ready`, `failed`.** For a module that was `pending` during `Create()`: one step when its state
  changes, per row the state has in the `modules` section (each of its modules, or the label while it
  has none). A module ready at `Create()` has none: its `init` step is its mark. The cause of a
  `failed` step is the `last_error` of the `modules` section.
- **BT7. Bounds.** `steps` holds the first 4,096 steps; `steps_cut` counts the later ones. The number of
  steps is fixed by the app's code: no request and no retry adds one.
- **BT8. `is_settled`** is true when `Create()` returned and every async import ended: `steps` will not
  grow. An app without `AsyncImports` has it from the return of `Create()`.
- **BT9. No value.** A step holds a kind, a function or module name, numbers and `result`. No error
  text, no panic value, no stack, no option.
- **BT10. Changes.** `bootstrap` sends change events (S7): for a step recorded after `Create()` returned,
  and for an async import that ended.

## Runners

A paired client can send any request to the app (`run-request`) and open WebSocket sessions on the
app's own endpoint (`console`). Both enter the app as a client's connection does, under the address of
the devtools connection that asked: the same stages, middlewares, guards, pipes, filters, throttlers
and limits, traced and counted as any request. What the answer holds, bodies and frames included, is
kept in no stream.

- **RX2. No network.** A run opens no socket: it reaches this app only. `host` fills the `Host` header,
  no redirect is followed, no name is resolved.
- **RX3. The client the app sees** has the addresses and the TLS state of the devtools connection.
  Nothing else of that connection reaches the app: not its token, cookies, `Origin` or other headers.
- **RX4. Not the devtools.** Every form of a path under `/_owlkei/` answers the run 404.
- **RX6. Sent or not.** An `error` answer to a run means nothing was sent to the app. A `reply` means
  the request was written to the app, whatever `end` says.

### The request runner

- **RH1.** `publish` to `run-request` runs one request and replies when it ended. The other messages of
  the connection wait meanwhile: a client that wants two runs at once uses two connections.
- **RH2. Input.** A wrong member answers 422 with `fields`:

  | Member | Rule | `fields` rule |
  |---|---|---|
  | `method` | required; `GET`, `HEAD`, `POST`, `PUT`, `PATCH`, `DELETE` or `OPTIONS` | `required`, `oneof` |
  | `path` | required; 1 to 2,048 bytes; starts with `/`; every byte in `0x21`-`0x7E`, none of `?` `#` | `required`, `maxlength`, `path` |
  | `query` | at most 4,096 bytes; every byte in `0x21`-`0x7E`, no `#`; sent after `?` when not empty | `maxlength`, `query` |
  | `host` | a host name with an optional port; default: the `Host` of the devtools connection | `host` |
  | `headers` | a list of at most 64 strings `Name: value`, 8,192 bytes in all | `maxlength`, `header` |
  | | not a header the runner sets, in any case: `Host`, `Content-Length`, `Transfer-Encoding`, `Connection`, `Upgrade`, `Expect`, `Trailer`, `TE`, `Keep-Alive`, `Proxy-Connection`, `HTTP2-Settings` | `reserved` |
  | `body` or `body_base64` | UTF-8 text, or standard padded base64; at most 32,768 bytes once decoded; not both | `maxlength`, `base64`, `exclusive` |
  | `timeout_ms` | 100 to 30,000; default 10,000 | `min`, `max` |

  The path and the query go out as written (`/a/../b`, `/%2e%2e/`): the app answers them as it answers
  the network.
- **RH3. What is sent**: the request line, `Host`, each header in the given order, `Content-Length` when
  `body` or `body_base64` is present, the body. No `User-Agent`, `Accept`, `Origin`, `Cookie` or other
  header is added.
- **RH5. `end`**: `complete` (the whole answer was read), `body-limit` (the body is longer than 262,144
  bytes: the first ones are kept), `timeout` (`timeout_ms` passed) or `aborted` (the app ended the
  connection first, its answer is not HTTP or has a head over 65,536 bytes, or the app stops). With
  `timeout` and `aborted`, `code`, `headers` and the body read so far are present when the head was
  read.
- **RH6. The reply**:
  ```json
  {"schema":1,"end":"complete","code":200,
   "headers":["Content-Type: application/json","X-Request-Id: 9f86d081884c7d65"],
   "body":"eyJpZCI6M30=","body_size":8,"duration_us":1830,"id":"9f86d081884c7d65",
   "trace":{"schema":1,"seq":1042,"id":"9f86d081884c7d65"}}
  ```
  `headers`: the answer's fields, sorted by name, the values of one name in their order, without
  `Transfer-Encoding` and `Connection: close`; at most 64 lines and 8,192 bytes, else
  `is_headers_cut`. `body`: base64 of the first 18,432 bytes; `body_size`: the bytes kept; `body_id`:
  present when there are more (RB). `id`: the answer's `X-Request-Id`. A false, zero or empty member is
  left out.
- **RH7. `trace`** is the whole `requests` event (L1) of the run. It is left out when the stream did not
  keep it or the reply would pass V4; header lines are then cut too when it still would.

### The answer's body

- **RB1.** A body of more than 18,432 bytes is kept for the asking connection in the place of S4's text,
  and gets a `body_id`. A later run, or a section read at `offset` 0, replaces it.
- **RB2.** `publish` to `run-request` with `{"body_id": <n>, "offset": <k>}` runs nothing and replies
  `{"schema":1,"body_id":7,"body_size":40000,"offset":18432,"body":"…"}`: base64 of at most 18,432 bytes
  from `offset`. The body is complete when `offset` plus the decoded length equals `body_size`; that
  chunk releases it. An unknown `body_id`, or an `offset` over `body_size`, answers `error` 409
  `Response body is gone`.

### The WebSocket console

- **RC1.** A session is one client connection to the app's WebSocket endpoint: it passes the handshake
  and is counted, limited and closed as any connection.
- **RC2. `op` `open`**: `{"op":"open","host":…,"headers":[…]}`, both optional, as in RH2 with every
  `Sec-WebSocket-*` name reserved too. The reply's `status`:

  | `status` | When | Other members |
  |---|---|---|
  | `open` | the app accepted the connection | `session` (16 hex), `connection` (its ID in the `connections` stream) |
  | `refused` | the app answered otherwise, or not within 5 s | `code` (the HTTP status), `id` (its `X-Request-Id`), absent without an answer |
  | `unavailable` | the app has no WebSocket endpoint | - |
- **RC3. `op` `send`**: `{"op":"send","session":…,"text":…}`, or `"binary"` with base64 (one of the two,
  at most 32,768 bytes once decoded), writes one frame as given, valid `owlkei.v1` or not, and replies
  `{"schema":1,"status":"sent"}`; `closed` when the write failed, which ends the session.
- **RC4. `op` `close`** closes the session with 1000 and replies `{"schema":1,"status":"closed"}`.
- **RC5.** A session belongs to the connection that opened it: `send` and `close` from another one, or
  with an unknown or ended `session`, answer `error` 404. It is closed (1001) when its owner's
  connection ends.
- **RC6. Events.** Every connection subscribed to `console` receives, for every session:
  ```json
  {"schema":1,"session":"5f2c9a0d11e4b7a3","kind":"frame","frame":"text","size":14,"data":"eyJ0eXBlIjoiYWNrIn0="}
  {"schema":1,"session":"5f2c9a0d11e4b7a3","kind":"close","code":1001}
  ```
  `frame` is `text` or `binary`; `data` is base64 of the first 16,384 bytes, with `is_cut` when the frame
  is longer (`size` is its whole length). The frames of a session come in the app's order, then one
  `close` event with the code that ended it (1006 without a close frame). An event can come before the
  `reply` to the `open` of its session.
- **RC7.** Over 50 frames per second and session (burst 100) a frame is dropped, and the session's next
  event carries `skipped`, the number dropped. Console events are in no ring.

### Limits and differences

- **RL1.**

  | Limit of the app | Value | Over it |
  |---|---|---|
  | runs in flight | 4 | `error` 503, `retryAfter` 1 |
  | runs started | 10 per second, burst 20 | `error` 429, `retryAfter` 1 |
  | console sessions | 4 | `error` 429 |
  | memory for answers and sessions | the devtools budget | `error` 503, `retryAfter` 1 |
- **RL3. Shutdown.** When the app stops, a new run or session answers 503, the runs in flight end
  `aborted` and the sessions close with 1001.
- **RD. Differences from a request of the network.**

  | | A request from the network | A run or a console session |
  |---|---|---|
  | Transport | a TCP or TLS connection; HTTP/1.1 or HTTP/2 | an in-memory connection; always HTTP/1.1; one request per connection |
  | Connection bound of the app | counted | not counted; RL1 bounds it |
  | Client and local address, TLS | the socket's | the devtools connection's (RX3) |
  | Cookies | the browser's jar | only the `Cookie` header given; `Set-Cookie` is returned, never stored or sent again |
  | `Origin`, `Referer`, `Sec-Fetch-*`, `User-Agent` | the browser sets them | only when given: a run is a `curl`, not a browser, for CORS, CSRF and the `Origin` check |
  | Redirects | a browser follows them | never followed: the 3xx is the answer |
  | Sizes and time | the app's body limit; the whole answer | 32,768 bytes; the first 262,144 bytes; 30 s |
  | Shutdown | drained | canceled at once (RL3) |
  | `/_owlkei/` | the devtools | 404 (RX4) |
  | Framing | `Transfer-Encoding`, `Connection: close` visible | not listed (RH6) |

## Inspectors

A paired client can look into the app's cache, the configuration keys it declares and its throttlers:
a section for each (S1), without any value, and a topic of the same name for one key at a time. A value
leaves the app only as the answer to a request for its key, after masking; a configuration value under a
secret name never does.

A member whose value is 0, false or empty is left out, except `status`, `entries`, `keys` (the list of
`env`, the count of `throttler`), `items`, `size`, `limit`, `allowed`, `refused` and `remaining`.

### Masking

The rule is an allow list: a text is shown only when all of it is one harmless form. Anything else leaves
as its type and length.

- **MK1. Secret names.** A name is secret when it holds, in any ASCII case and anywhere in it, one of
  `PASS`, `PW`, `PSW`, `PIN`, `CODE`, `SECRET`, `TOKEN`, `KEY`, `CRED`, `AUTH`, `SESSION`, `COOKIE`,
  `SIGN`, `SALT`, `PRIVATE`, `CERT`, `DSN`, `JWT`, `BEARER`, `HOOK`, `OTP`, `SEED`. Nothing under such a
  name is shown, not even a number or a length.
- **MK2. Plain text.** A text is plain when it is at most 64 bytes, ASCII, and the whole of it is one of:

  | Form | Exactly |
  |---|---|
  | empty | `""` |
  | number | an optional `-`, 1 to 12 digits, optionally `.` and 1 to 6 digits |
  | word | in any ASCII case, one of `true false yes no on off null none`, `development dev production prod staging test local`, `trace debug info warn warning error fatal`, `json text pretty`, `sqlite postgres mysql redis memory file`, `http https tcp`, `enabled disabled`, `localhost`, `utc` |
  | duration | one to three of: 1 to 6 digits and `ns`, `us`, `ms`, `s`, `m` or `h` |
  | size | 1 to 6 digits, optionally `.` and 1 to 3 digits, then `B`, `KB`, `MB`, `GB`, `TB`, `KiB`, `MiB`, `GiB` or `TiB` in any ASCII case |
  | date | `2026-12-04`, or an RFC 3339 time |
  | host | a word of the list, an IP address without a zone, or 2 to 8 labels of 1 to 63 of `a-z0-9-` that neither start nor end with `-`, the last one 2 to 24 letters; then optionally `:` and a port 1 to 65535 (`[…]:port` for IPv6) |
  | URL | `http://`, `https://`, `ws://` or `wss://`, a host as above, optionally one final `/` |
- **MK3. Cache values.** The first row that applies gives the `kind`:

  | `kind` | The value | What is shown |
  |---|---|---|
  | `large` | over 65,536 bytes | nothing |
  | `binary` | not UTF-8, or holding a control character other than tab, LF, CR | nothing |
  | `json` | a JSON object or array of at most 64 levels | its compact encoding with sorted members, masked as below |
  | `text` | anything else | the text when it is plain, else nothing |

  In `json`: the value of a member with a secret name, whatever its type, is `"[MASKED]"`; a
  boolean or `null` elsewhere is kept; a number elsewhere is kept when plain (at most 12 digits), else it is
  `"[MASKED number <its length>]"`; a string elsewhere is kept when plain, else it is
  `"[MASKED string <its bytes>]"`; a member name is kept when it is a letter then `A-Za-z0-9_-`, at most
  32 bytes with at most 2 digits, else it is `"[MASKED <n>]"`, `n` counting the masked names of that
  object from 1.
- **MK4. The limit of the rule.** A secret that is itself a harmless form under a name MK1 does not know
  (`LUCKY=4821`, a numeric code as a segment of a cache key) is shown.
- **MK5. Reserved keys.** A cache key is reserved when it holds, in any ASCII case, at its start or after
  any prefix, `auth:` followed by one to three letters, one digit and `:` (the app's sessions and
  sign-ins), or `rl:` followed by `fw:`, `sw:`, `tb:` or `ws:` (its throttlers).
- **MK6. Names of cache keys.** A listed key is split at `:`. A segment is kept when it is a label (`a-z`,
  then `a-z0-9_-`, at most 16 bytes with at most 2 digits) or 1 to 12 digits. Any other segment, and every
  segment after a label with a secret name, is `[MASKED]`: `user:42` stays, `session:42` is
  `session:[MASKED]`.

### The topics

- **AC1.** `subscribe` answers `error` 404 when the app does not have the cache module, the configuration
  module or a throttler.
- **AC2.** Every reply has a `status`. An outcome is a `status`; `error` is 422 (V6), 404, 429, or a
  failure of the devtools themselves.
- **AC3. Order for `cache`:** a wrong input (422), a reserved key (`reserved`), the write rate (429), then
  the cache. `set` and `delete` together are limited to 20 per second per app (burst 20); past it `error`
  429 with `retryAfter` 1.
- **AC4. `failed`** has a `reason`: `timeout` (a cache of the app's own did not answer within 2 s),
  `backend` (it returned an error, whose text is never sent), `too-large` (the entry is over the cache's
  limit), and those of CA6.

### The cache

- **CA1. The section `cache`:**
  ```json
  {"backend":"memory","type":"*memorycache.MemoryCache","entries":1204,"max_entries":65536,"bytes":88211,
   "max_bytes":16777216,"hits":120,"misses":7,"evictions":0,"expirations":12,"shards":64,"is_sweeping":true}
  ```
  With another cache than the memory store: `{"backend":"custom","type":"<Go type>"}`. `entries` is also
  present when 0. `null` without the cache module.
- **CA2. `keys`.** `{"op":"keys","cursor":<n>,"limit":<n>,"prefix":<text>}`: `cursor` optional (default:
  the start), `limit` 1 to 500 (default 200), `prefix` at most 512 bytes. A `custom` cache answers
  `{"schema":1,"status":"unlisted"}`.
- **CA3. A page:**
  ```json
  {"schema":1,"status":"page",
   "entries":[{"key":"user:42","size":381,"ttl_ms":41233,"shard":17},
              {"key":"reset:[MASKED]","size":64,"shard":3,"is_masked":true}],
   "next":73014444032,"hidden":2}
  ```
  `size` is the value's length in bytes; `ttl_ms` is left out without an expiry. `key` is the name of MK6
  (`is_masked` when a segment was masked), cut to 512 bytes (`is_cut`). A reserved key is not listed;
  `hidden` counts those passed over. With `prefix`, an entry is listed when its `key` as listed starts with
  it. `next` is the `cursor` of the next page, left out at the end; a page may be empty and still have
  `next`. A `cursor` past the end is the end.
- **CA4.** While the cache changes, a key may be missed or listed twice. Listing and reading never change
  what the memory store evicts next, nor its `hits` and `misses`.
- **CA5. `get`.** `{"op":"get","key":<1 to 512 bytes>}` replies `missing`, or:
  ```json
  {"schema":1,"status":"found","size":35,"ttl_ms":41233,"kind":"json",
   "value":"{\"name\":\"[MASKED string 3]\",\"password\":\"[MASKED]\"}","masked":2}
  ```
  `kind` and `value` are MK3's; `masked` counts what was masked. `value` is left out when nothing is shown
  or the text is empty. It is cut to 16,384 bytes, and further until the reply fits V4 (`is_cut`).
- **CA6. `set`.** `{"op":"set","key":…,"value":<text>,"ttl_ms":<0 to 31,536,000,000>}`: `value` is
  required, at most 16,384 bytes, not 8 bytes (the size of a counter), without a control character other
  than tab, LF, CR (422 otherwise); `ttl_ms` 0 or absent is no expiry. It replies
  `{"schema":1,"status":"stored","size":<n>}`. It never evicts an entry of the app, and is `failed` with
  nothing changed for these reasons:

  | `reason` | When |
  |---|---|
  | `full` | a new key or a larger value, in a part of the cache that would then be more than half full |
  | `counter` | the key holds a value of 8 bytes |
  | `custom` | the cache is not the memory store |
- **CA7. `delete`.** `{"op":"delete","key":…}` replies `deleted`, or `missing` when the key was not there.
- **CA8.** `get`, `set` and `delete` of a reserved key (MK5) reply `{"schema":1,"status":"reserved"}`,
  whether it exists or not, and do nothing.

### The configuration keys

- **EN1. The section `env`** (`config` is the framework's own configuration):
  ```json
  {"files":["/srv/app/.env"],
   "keys":[{"key":"DATABASE_URL","source":"file","type":"string",
            "bound":[{"struct":"main.Settings","field":"DatabaseURL","type":"string"}]},
           {"key":"JWT_SECRET","source":"process","type":"string","is_secret":true}],
   "process_other":87}
  ```
  `keys` are sorted, at most 2,000 (`keys_cut` counts the rest), each name cut to 256 bytes. `null` without
  the configuration module.
- **EN2. Listed keys.** A key is listed when a file or a load function declares it, when the app set it, or
  when a struct the app reads its configuration into binds it. `process_other` counts the other variables
  of the process, which no answer names.
- **EN3. `source`** is where the value comes from: `process`, `file` (with `file`, an index into `files`),
  `load` (with `load`, the index of the load function) or `set`; an index that is left out is 0. A key that
  is bound and has no value has no `source`. `type` is `string`, `bool`, `int`, `uint`, `float` or `other`;
  `is_secret` is MK1 on the key.
- **EN4. `bound`** lists the struct fields that bind the key, at most 4; `bound_cut` counts the rest.
- **EN5. A value.** `publish` to `env` with `{"key":<1 to 256 bytes>}`; the first row that applies:

  | The key | Reply |
  |---|---|
  | not listed (EN2), or without a value | `{"schema":1,"status":"unknown"}` |
  | a secret name (MK1) | `{"schema":1,"status":"masked","is_set":true}`, `is_set` left out for an empty value |
  | not a text, a number or a boolean | `{"schema":1,"status":"unsupported","type":"other"}` |
  | a plain value (MK2) | `{"schema":1,"status":"value","value":"production"}`, `value` left out when empty |
  | anything else | `{"schema":1,"status":"masked","length":43}`, the value's bytes |
- **EN6.** The configuration is never written through the devtools.

### The throttlers

- **TH1. The section `throttler`:**
  ```json
  {"items":[{"id":1,"kind":"http","strategy":"fixed-window","limit":100,"window_ms":60000,"key":"client-ip",
             "backend":"memory","allowed":1204,"refused":3,"keys":12,"max_keys":32768,
             "bound":["*","API.READ_notes"],"bound_total":2}]}
  ```
  One item per throttler bound to a route, a topic or the whole app (`*` in `bound`), at most 64
  (`items_cut` counts the rest); `bound` holds at most 16 of `bound_total` names. `id` never changes while
  the app runs. `kind` is `http` or `ws`; `key` is `client-ip` or `custom`; `backend` is `memory` or
  `custom`, and `keys`, `max_keys` and `evictions` are there only for `memory`. `null` without a throttler.
- **TH2.** `allowed` and `refused` count since the app's start.
- **TH3. A client.** `publish` to `throttler` with `{"id":<n>,"key":<1 to 512 bytes>}`. For a `client-ip`
  throttler `key` is an IP address (an IPv6 address answers for its /64) or `unknown`, else the `status` is
  `invalid`; for a `custom` one, the text the app's key function returns. No item of that `id`: `unknown`.
- **TH4. Its state:**
  ```json
  {"schema":1,"status":"found","remaining":7,"is_allowed":true,"reset_s":1795940600}
  ```
  or `none`, with `remaining` equal to the limit, when nothing is stored. It is what the client's next
  request would get, without counting one. `failed` with `reason` `timeout`: the throttler's own backend
  did not answer within 2 s.
- **TH5.** No action lists a throttler's keys or resets one.

## Startup panics

An app that fails to start serves no devtools: what is wrong is on its terminal. This is the format of
that text, so that pasted output can be read (`parseStartupPanic` in `@owlkei/sdk/devtools`).

- **PF1. The text.** Every failure the framework or one of its modules raises while an app is
  configured, built or created (`New`, `Build`, `Register`, `Create`) is a panic whose text is
  `<category>: <detail>`: `detail` has at least one byte and may hold line feeds.
- **PF2. `category`** is `dependency injection`, `<word> conflict`, or `invalid <word>` with an optional
  second word; a word is 1 to 16 of `a-z`. The categories of v1 are the 32 of
  [`panics/categories.json`](panics/categories.json): `dependency injection`, `route conflict`,
  `event conflict`, and `invalid` followed by `app`, `module`, `handler`, `route`, `render`, `guard`,
  `interceptor`, `exception filter`, `middleware`, `schedule`, `auth`, `storage`, `model`, `httpclient`,
  `config`, `rule`, `retry`, `mcp`, `throttler`, `logger`, `access log`, `cors`, `csrf`, `helmet`,
  `compress`, `hostcheck`, `httpsredirect`, `loadshed`, `proxy`. A new category has this shape and is
  added to the list in the change that adds it; a client shows a category it does not know as it is.
- **PF3. Color.** The text is wrapped in `ESC[31m` and `ESC[0m`. A parser first removes every sequence
  `ESC [`, digits and `;`, `m`, and every carriage return.
- **PF4. In Go's output.** The Go runtime prints the failure. The panic block is the first line that
  starts with `panic: ` and the lines after it, up to the first empty line. The text is read from the
  last line of the block that starts with `panic: ` or with a tab and `panic: ` (the last panic of a
  chain): the rest of that line and the block's lines after it, each without one leading tab, joined by
  line feeds, without a final ` [recovered]` or ` [recovered, repanicked]`.
- **PF5. A bare line.** When no line starts with `panic: ` (a database command of the app prints the text
  alone): the first line that starts with a category, `: ` and one more byte. The text is that line and
  the lines after it that start with a space or a tab.
- **PF7. Not a startup panic.** A panic of the application's own code that reaches the terminal unwrapped
  has no category: there is nothing to parse, and a client shows such output as text. A `detail` can
  hold the application's own text too: a client shows it as text, never as markup.

## Clients

What every client of this repository does with the rules above:

- It refuses, before connecting, an `app` that is not a loopback origin (T7) and a token that is not
  T1's form, and never puts the token in a URL, a log line or an error message.
- It reads a section by joining its chunks (S2) and starts again once at `offset` 0 on a 409 (S5).
- It subscribes to a topic before it publishes to it (V3), and stays subscribed to the topics it
  has read.
- It delivers a stream's events once each, in `seq` order (V8). Reading the ring after the `ack`
  gives the events that came before; live events that arrive during the read wait and are
  delivered after it, minus the ones it already holds.
- After a reconnect it subscribes again and reads each stream's ring from the last `seq` it
  delivered (V9). A ring whose `last` is lower than that `seq` belongs to a restarted app: the
  client reads it from the start.
- It reads a metrics window by following `more` with `after_s` (Q3), and a route table by
  following `next` (Q6), and joins the pages; after a reconnect it subscribes to `metrics` again.
- **RD1.** It shows a run as sent inside the app, never as a browser's request: it shows `end` when it is
  not `complete`, the cut flags, and a 3xx with its `Location` as the answer, and keeps cookies only in a
  jar of its own that the developer can see and clear.
- It sends no message over 65,536 bytes to `run-request` or `console`, never sends a run again by
  itself, and never reads a section between a run and the last chunk of its body (RB1).

- It shows the key names and values of the inspectors as text, never as markup, and offers no action on a
  key whose name is masked or cut.

## Test vectors

One JSON file per case in [`vectors/`](vectors), checked against
[`vector.schema.json`](vector.schema.json) by `make check-spec`. Every vector is a `session`, in
the format of [`spec/ws/v1` › Test vectors](../../ws/v1/README.md#test-vectors) (V20 there), run
against the [conformance app](#conformance-app) on `/_owlkei/devtools` with the suite's token
offered as `owlkei.bearer.<token>` next to `owlkei.v1`. One addition: in a `send.text`,
`{{<name>}}` is replaced by the JSON of the value a `"@same:<name>"` matcher bound earlier in the
session (the `id` of a snapshot text, which a vector can't know in advance). `rules` cite this
file's rule numbers.

[`panics/`](panics) holds the [startup panics](#startup-panics): one file per case, `{"rules", "output",
"category", "detail"}`, checked against [`panic.schema.json`](panics/panic.schema.json), and
`categories.json`, the categories of PF2. A parser given `output` returns `category` and `detail`, or
nothing when `category` is `null`.

## Conformance app

The devtools of the Owlkei Go conformance app (`internal/conformance`, the same app as
[`spec/ws/v1` › Conformance app](../../ws/v1/README.md#conformance-app)):

| What | Used by |
|---|---|
| one job, `tick` (`SCHEDULE_EVERY_1_HOUR_tick`), that returns at once | `run-job` `started`, a `jobs` `run` event, a `snapshot` change of `jobs` |
| `GET /boom`, a route that returns a plain error (500) | an `errors` `error` event, then its `refusal`; a `logs` event `UnhandledError` with the same `id`; a `contract` entry with a 500 row and the error's type |
| `GET /conflict`, a route that returns an exception (409) | a `contract` entry with a 409 row marked `is_unpredicted`; a run answered 409 |
| `GET /large`, a route that answers 40,000 bytes, `0123456789` repeated | a run whose body comes in three chunks |
| `POST /session/login` | a `requests` event with `route` `/session/login`; a `metrics-routes` row for `/session/login` after the next tick |
| 200 redirect routes `/chunk/<n>` → `/boom` | a `controller` section of 24,577 to 49,152 bytes of ASCII: two chunks; `contract` entries with `operation` `REDIRECT` |
| no storage module, no render, no HTTP client | the sections `storage`, `render`, `httpclient` are `null`; the `storage` ring is empty |
| its WebSocket endpoint `/ws` | `connections` `open` and `close`; console sessions; a `providers` controller `conformance.topics` whose `topics` hold `echo` |
| the cache keys `greeting` = `hello`, `mode` = `production` and `profile` = `{"name":"owl","password":"zz-LEAK"}` | the `cache` topic: a page, a text that is not shown, one that is, a masked JSON value |
| a load function giving `CONFORMANCE_NAME` = `owl`, `CONFORMANCE_MODE` = `production`, `CONFORMANCE_PASSWORD` and `CONFORMANCE_URL` = `postgres://app:zz-LEAK@db.internal:5432/app`, and no file | the `env` section and topic |
| `GET /limited`, behind a throttler of 2 requests per hour | the only `throttler` item, `id` 1; no vector sends it a request |
| an async module whose `OnInit` panics, and an async factory that never returns | the `providers` component `conformance.failedStorage`; a `failed` step, and `is_settled` left out, in `bootstrap` |

The suite reads the app's origin from `OWLKEI_CONFORMANCE_DEVTOOLS_URL` (such as
`http://127.0.0.1:3000`) and the token from `OWLKEI_CONFORMANCE_DEVTOOLS_TOKEN`: the app's `cmd`
makes a fresh token for each run and writes it to the file named by `DEVTOOLS_TOKEN_FILE`. The
budget app has no devtools.
