# Owlkei devtools protocol v1

The wire contract between an Owlkei Go app started with `IsDevtool: true` and its devtools clients
(the hosted page at `https://devtools.owlkei.com`, `@owlkei/sdk/devtools`). It runs on the
WebSocket protocol [`owlkei.v1`](../../ws/v1/README.md) unchanged: this file only adds the endpoint,
the pairing, the topics and what their messages hold. The server's source of truth is design 0044
of Owlkei Go (sections T, G, V, S and L) and, for the metrics, design 0045 (sections H, W, N and Q);
this file is their transcription, and a change to it starts there.

Rule numbers are the designs' (T token, G gate, V protocol, S snapshot and actions, L streams, H
HTTP series, W runtime and WebSocket points, N slots and windows, Q metrics topics), so a test or a
bug report can cite them. Gaps in the numbering are rules that concern only the server.

- [Pairing](#pairing)
- [Endpoint and gate](#endpoint-and-gate)
- [Protocol](#protocol)
- [Snapshot and actions](#snapshot-and-actions)
- [Streams](#streams)
- [Metrics](#metrics)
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
  | `requests`, `errors`, `jobs`, `storage`, `connections` | `ack`; then the stream's events ([Streams](#streams)) | reads the ring (V7) |
  | `run-job` | `ack`; no event | runs a job (S8) |
  | `metrics` | `ack`; then one event per tick (Q4) | reads a window of the app's series (Q2, Q3) |
  | `metrics-routes` | `ack`; no event | reads a window per route (Q5, Q6) |

  Any other topic answers 404. A connection subscribes before it publishes (409 `Not subscribed`
  otherwise), as on any `owlkei.v1` topic.
- **V4. Limits.** 4 devtools connections per app. An event's `data` is at most 8,192 bytes. A
  `reply` is at most 49,152 bytes of `data`. A snapshot chunk is at most 24,576 bytes of text. A
  section's text is at most 2 MiB (S4).
- **V5. Hello.** `GET /_owlkei/devtools` without `Upgrade`, after the gate, answers 200
  `application/json`, `Cache-Control: no-store`:
  ```json
  {"protocol":1,"owlkei":"v0.9.0","go":"go1.27","module":"github.com/acme/shop","pid":4242,
   "started_at":"2026-11-27T10:15:02Z",
   "topics":["snapshot","requests","errors","jobs","storage","connections","run-job","metrics",
             "metrics-routes"],
   "sections":["pre_route","controller","modules","wiring","jobs"]}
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
  were lost.
- **V8. Order.** The events of one stream reach a connection in `seq` order. `seq` starts at 1 per
  stream and grows by 1 per stored event for the life of the app process. A client that subscribes
  and then reads the ring drops the events it already has, by `seq`.
- **V9. A slow client.** A devtools connection whose queue would pass 128 KiB or 512 frames is
  closed with 4429; the others and the app are not delayed. The client reconnects with backoff,
  subscribes again and reads the rings.

Events are collected only while a client is attached (a devtools connection is open, or an MCP
session is live) and for 30 s after the last one left; a unit that began before is not collected.
The rings hold, at most: `requests` 256 events or 512 KiB, `errors` 128 or 512 KiB, `jobs` 64 or
128 KiB, `storage` 128 or 128 KiB, `connections` 128 or 64 KiB; the oldest is dropped first. When
collection stops the rings are emptied; `seq` keeps counting. Each stream stores at most 50 events
per second (burst 100): an event over the rate is dropped and the next stored one carries
`"skipped": <count>`. Metrics ([Metrics](#metrics)) are the exception: they are collected for the
life of the app process, whether or not a client is attached.

## Snapshot and actions

- **S1. Reading a section.** `publish` to `snapshot` takes `{"section": <name>, "id": <n>,
  "offset": <n>}`. `section` is required and is one of `pre_route`, `controller`, `render`,
  `modules`, `wiring`, `ws`, `auth`, `storage`, `jobs`, `httpclient` (another value: 422,
  `fields.section` rule `oneof`). `offset` defaults to 0; `id` is required when `offset` is not 0.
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
  request replaces it, or when the connection closes. A text over 2 MiB answers `error` 413
  `Payload Too Large`; a text the devtools budget can't hold now answers 503 with `retryAfter` 1.
- **S5.** A request with an `offset` above 0 is answered from the kept text when `section` and `id`
  match and `offset` is at most `size`; otherwise `error` 409 `Snapshot text is gone`, and the
  client starts again at `offset` 0. Asking the same offset twice, before the last chunk, gives the
  same slice.
- **S6.** A section's content is the app's devtool snapshot of that name (Owlkei Go's
  `internal/devtool/README.md`); this protocol adds no field to it.
- **S7. Changes.** A connection subscribed to `snapshot` receives
  ```json
  {"schema":1,"section":"modules","value":[{"name":"mail","state":"ready","is_async":true,"ready_after_ms":412}]}
  ```
  for the sections `modules`, `wiring`, `jobs` and `ws`. `value` is the section's whole new value,
  left out when its encoding is over 32,768 bytes (the client reads the section again). Triggers: a
  module's state changes (`modules`, `wiring`); a job run starts, ends or is skipped (`jobs`); a
  connection of the app's WebSocket endpoint opens or closes, or one of its messages completes
  (`ws`). A section is published at most once per 250 ms and only when it differs from the value
  last published. The other sections are read on demand; their live facts are the streams.
- **S8. `run-job`.** `publish` with `{"name": <job name>}` (required, at most 64 bytes) replies
  `{"schema":1,"status":"started","run_id":"9f86d081884c7d65"}`. `status` is `started`, `running`
  (the job is already running), `unknown` (no job of that name, or an app without jobs),
  `stopping`, `pending` or `failed` (its module's state); `run_id` is present only with `started`.
- **S9.** A run started this way goes through the job's guards, interceptors, pipes and filters,
  obeys the no-overlap rule, has the trigger `devtool`, and does not move the job's next run.

## Streams

Common members of every event: `schema` (1), `seq`, `at` (the unit's end, UTC, RFC 3339 with
milliseconds), and `skipped` when events were dropped before it. Durations are whole microseconds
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
- **L6. No value.** No event holds a path, a concrete topic, a query string, a header, a cookie, a
  body, a form or message value, a parameter value, a statement argument, a row value, a client
  address, a user ID, a session or an API key. The members holding text the framework did not
  write are `error`, `panic` and `stack` (the application's own words, as its log prints them) and
  `statement` (source text). A client shows them as text, never as markup.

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

## Test vectors

One JSON file per case in [`vectors/`](vectors), checked against
[`vector.schema.json`](vector.schema.json) by `make check-spec`. Every vector is a `session`, in
the format of [`spec/ws/v1` › Test vectors](../../ws/v1/README.md#test-vectors) (V20 there), run
against the [conformance app](#conformance-app) on `/_owlkei/devtools` with the suite's token
offered as `owlkei.bearer.<token>` next to `owlkei.v1`. One addition: in a `send.text`,
`{{<name>}}` is replaced by the JSON of the value a `"@same:<name>"` matcher bound earlier in the
session (the `id` of a snapshot text, which a vector can't know in advance). `rules` cite this
file's rule numbers.

## Conformance app

The devtools of the Owlkei Go conformance app (`internal/conformance`, the same app as
[`spec/ws/v1` › Conformance app](../../ws/v1/README.md#conformance-app)):

| What | Used by |
|---|---|
| one job, `tick` (`SCHEDULE_EVERY_1_HOUR_tick`), that returns at once | `run-job` `started`, a `jobs` `run` event, a `snapshot` change of `jobs` |
| `GET /boom`, a route that returns a plain error (500) | an `errors` `error` event, then its `refusal` |
| `POST /session/login` | a `requests` event with `route` `/session/login`; a `metrics-routes` row for `/session/login` after the next tick |
| 200 redirect routes `/chunk/<n>` → `/boom` | a `controller` section of 24,577 to 49,152 bytes of ASCII: two chunks |
| no storage module, no render, no HTTP client | the sections `storage`, `render`, `httpclient` are `null`; the `storage` ring is empty |
| its WebSocket endpoint `/ws` | `connections` `open` and `close` |

The suite reads the app's origin from `OWLKEI_CONFORMANCE_DEVTOOLS_URL` (such as
`http://127.0.0.1:3000`) and the token from `OWLKEI_CONFORMANCE_DEVTOOLS_TOKEN`: the app's `cmd`
makes a fresh token for each run and writes it to the file named by `DEVTOOLS_TOKEN_FILE`. The
budget app has no devtools.
