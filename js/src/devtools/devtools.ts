import {
  Client,
  type ClientOptions,
  type Subscription,
  type WebSocketConstructor,
  type WebSocketLike,
} from "../ws/client.js";
import { OwlkeiError, errorBody } from "../ws/errors.js";
import { consoleSocketOf, type ConsoleOptions } from "./console.js";
import {
  inspect,
  type CacheKeys,
  type CacheResult,
  type CacheSection,
  type CacheValue,
  type EnvSection,
  type EnvValue,
  type ThrottlerKey,
  type ThrottlerSection,
} from "./inspectors.js";
import { DEFAULT_APP, appOrigin, checkedToken } from "./pairing.js";
import { RUN_TOPIC, publishRun, runMessage, type RunRequest, type RunResult } from "./run.js";
import { ignore, isRecord, utf8 } from "./values.js";

const PATH = "/_owlkei/devtools";
const PAIRING_PROTOCOL = "owlkei.bearer.";
const GONE = 409;
const RING_LIMIT = 100;
const REQUEST_TIMEOUT_MS = 35_000;

/** A section of the app's snapshot (spec S1). */
export type SectionName =
  | "pre_route"
  | "controller"
  | "render"
  | "modules"
  | "wiring"
  | "ws"
  | "auth"
  | "storage"
  | "jobs"
  | "httpclient"
  | "contract"
  | "config"
  | "providers"
  | "bootstrap"
  | "cache"
  | "env"
  | "throttler";

/** A live stream of the app (spec L1-L5, L7). */
export type StreamName = "requests" | "errors" | "jobs" | "storage" | "connections" | "logs";

/** The app's answer to `GET /_owlkei/devtools` (spec V5). */
export interface Hello {
  readonly protocol: number;
  readonly owlkei: string;
  readonly go: string;
  readonly module: string;
  readonly pid: number;
  readonly started_at: string;
  readonly topics: readonly string[];
  readonly sections: readonly SectionName[];
}

/** One event of a stream: the common members, and the stream's own (spec L). */
export interface StreamEvent {
  readonly schema: number;
  readonly seq: number;
  readonly at: string;
  readonly skipped?: number;
  readonly [member: string]: unknown;
}

/** The level of a log record (spec L7). */
export type LogLevel = "debug" | "info" | "warn" | "error" | "fatal";

/**
 * A record the app's logger wrote (spec L7). `name` and `fields` hold the application's own text:
 * show them as text, never as markup.
 */
export interface LogEvent extends StreamEvent {
  readonly level: LogLevel;
  readonly name?: string;
  readonly id?: string;
  readonly trace_id?: string;
  readonly route?: string;
  readonly handler?: string;
  readonly fields?: Readonly<Record<string, unknown>>;
  readonly fields_dropped?: number;
}

/** A read of a stream's ring (spec V7): `first > after + 1` means events were lost. */
export interface Recent<Event extends StreamEvent = StreamEvent> {
  readonly schema: number;
  readonly first: number;
  readonly last: number;
  readonly events: readonly Event[];
  readonly more: boolean;
  /** `logs` only: the lowest level the app's logger writes, `none` when it can't be followed. */
  readonly logger_level?: LogLevel | "none";
}

/** The answer to `runJob` (spec S8); `run_id` is present only with `started`. */
export interface RunJob {
  readonly schema: number;
  readonly status: string;
  readonly run_id?: string;
}

/** A window of the metrics (spec Q2, N4, N5). */
export type MetricsWindow = "5m" | "15m" | "1h" | "6h";

/** The counts of a series over a slot or a window (spec Q2, Q5): classes, sums and histogram. */
export interface MetricCounts {
  readonly "2xx": number;
  readonly "3xx": number;
  readonly "4xx": number;
  readonly "5xx": number;
  readonly sum_us: number;
  readonly buckets: readonly number[];
  readonly stages_us: readonly number[];
}

/** One tick's point of the app's series, sent to a `metrics` subscriber (spec Q4). */
export interface MetricsPoint {
  readonly schema: number;
  readonly at_s: number;
  readonly step_s: number;
  readonly http: MetricCounts;
  readonly runtime: Readonly<Record<string, number>>;
  readonly ws?: Readonly<Record<string, number>>;
}

/** A window of the app's series, one entry per point in each array, oldest first (spec Q2). */
export interface MetricsSeries {
  readonly schema: number;
  readonly window: MetricsWindow;
  readonly step_s: number;
  readonly now_s: number;
  readonly since_s: number;
  readonly cpus: number;
  readonly bounds_us: readonly number[];
  readonly stages: readonly string[];
  readonly at_s: readonly number[];
  readonly http: {
    readonly "2xx": readonly number[];
    readonly "3xx": readonly number[];
    readonly "4xx": readonly number[];
    readonly "5xx": readonly number[];
    readonly sum_us: readonly number[];
    readonly buckets: readonly (readonly number[])[];
    readonly stages_us: readonly (readonly number[])[];
  };
  readonly runtime: Readonly<Record<string, readonly number[]>>;
  readonly ws?: Readonly<Record<string, readonly number[]>>;
  readonly more: boolean;
}

/** A registered route's counts over the window (spec Q5). */
export interface RouteMetricsRow extends MetricCounts {
  readonly method: string;
  readonly route: string;
  readonly handlers: readonly string[];
}

/** The route table of a window: every row of every page (spec Q5, Q6). */
export interface RouteMetrics {
  readonly schema: number;
  readonly window: MetricsWindow;
  readonly now_s: number;
  readonly from_s: number;
  readonly since_s: number;
  readonly seconds: number;
  readonly bounds_us: readonly number[];
  readonly stages: readonly string[];
  readonly total: MetricCounts;
  readonly unmatched: MetricCounts;
  readonly other: MetricCounts;
  readonly routes: readonly RouteMetricsRow[];
  readonly routes_untracked: number;
  readonly next: number;
}

/** An answer a route's plan can give (spec AN1): the status, the place it comes from, its name. */
export interface ContractAnswer {
  readonly status: number;
  readonly from: string;
  readonly by?: string;
}

/** The requests answered with one status since the app started (spec SN1, SN2, SN9). */
export interface SeenAnswer {
  readonly status: number;
  readonly count: number;
  readonly is_before_handler?: boolean;
  readonly is_unpredicted?: boolean;
}

/** The unhandled errors of one Go type (spec SN7, SN8). */
export interface SeenError {
  readonly type: string;
  readonly count: number;
}

/** A route of the contract (spec CT3-CT8): `id` is the one of its `controller` component. */
export interface ContractRoute {
  readonly id: string;
  readonly method: string;
  readonly route: string;
  readonly version?: string;
  readonly handler: string;
  readonly operation: string;
  readonly state: string;
  readonly answers: readonly ContractAnswer[];
  readonly answers_cut?: number;
  readonly seen: readonly SeenAnswer[];
  readonly seen_other?: number;
  readonly errors?: readonly SeenError[];
  readonly errors_other?: number;
  readonly panics?: number;
  readonly is_untracked?: boolean;
}

/** The `contract` section: the answers each route can give, and those it gave (spec CT3). */
export interface Contract {
  readonly since_s: number;
  readonly app: {
    readonly answers: readonly ContractAnswer[];
    readonly seen: readonly SeenAnswer[];
  };
  readonly routes: readonly ContractRoute[];
  readonly routes_untracked?: number;
  readonly routes_cut?: number;
}

type Group<Values, Off extends string = "off"> =
  { readonly state: Off } | ({ readonly state: "on" } & Readonly<Values>);

/** The result of the app's `SecurityCheck` (spec CK2). */
export interface SecurityCheck {
  readonly missing: readonly string[];
  readonly unguarded: readonly string[];
  readonly unguarded_subscribe: readonly string[];
  readonly module_guards: readonly string[];
  readonly version_guards: readonly string[];
  readonly is_cut: boolean;
}

/** The `config` section: the configuration the app runs with (spec CF2, CF3). */
export interface Config {
  readonly app: {
    readonly startup_timeout_ms: number;
    readonly is_access_log: boolean;
    readonly is_devtool: boolean;
    readonly is_devtool_remote: boolean;
  };
  readonly server: {
    readonly port: number;
    readonly shutdown_timeout_ms: number;
    readonly is_h2c: boolean;
    readonly tls: Group<{ source: string; min_version: string }>;
    readonly read_header_timeout_ms: number;
    readonly read_timeout_ms: number;
    readonly write_timeout_ms: number;
    readonly idle_timeout_ms: number;
    readonly max_header_bytes: number;
    readonly max_connections: number;
    readonly max_connections_per_address: number;
    readonly max_connections_source: string;
  };
  readonly http: {
    readonly max_body_bytes: number;
    readonly max_input_bytes: number;
    readonly serve_dirs: readonly string[];
  };
  readonly render: Group<{ dir: string; is_reload: boolean; has_layout: boolean }>;
  readonly ws: Group<{
    path: string;
    max_memory: number;
    max_memory_source: string;
    max_connections: number;
    max_connections_source: string;
    max_connections_per_ip: number;
    max_memory_per_ip: number;
    max_lifetime: string;
  }>;
  readonly versioning: Group<{ type: string; key: string; default_version: string }>;
  readonly proxy: Group<{
    mode: string;
    trusted: readonly string[];
    hops: number;
    header: string;
    is_host_forwarded: boolean;
  }>;
  readonly hosts: readonly string[];
  readonly origins: readonly string[];
  readonly load_shed: Group<{ mode: string; max_in_flight: number; max_queue: number }>;
  readonly https_redirect: Group<{ host: string; port: number }>;
  readonly headers: Group<{ values: Readonly<Record<string, string>> }, "off" | "disabled">;
  readonly cors: Group<{
    allow_methods: readonly string[];
    allow_headers: readonly string[];
    expose_headers: readonly string[];
    max_age_s: number;
    is_allow_credentials: boolean;
    is_allow_private_network: boolean;
  }>;
  readonly csrf: { readonly state: "on" | "off" | "disabled" };
  readonly compress: Group<{ min_size_bytes: number }>;
  readonly security_check: SecurityCheck;
}

/** A module of the provider graph (spec PV4); `imports` are indexes into `modules`. */
export interface ProviderModule {
  readonly name?: string;
  /** `pending` or `failed`; left out when the module is ready. */
  readonly state?: string;
  readonly is_global?: boolean;
  readonly is_root?: boolean;
  readonly imports?: readonly number[];
  readonly is_cut?: boolean;
}

/** What a field was injected with (spec PV6); `to` is an index into `components`. */
export interface ProviderField {
  readonly name: string;
  /** The interface, for a field of an interface type. */
  readonly port?: string;
  readonly to?: number;
  /** `own`, `import` or `global`. */
  readonly scope?: string;
  /** `logger` or `publisher`. */
  readonly builtin?: string;
}

/** A provider or a controller (spec PV5, PV7); `module` is an index into `modules`. */
export interface ProviderComponent {
  /** `provider` or `controller`. */
  readonly kind: string;
  readonly type: string;
  readonly package?: string;
  readonly module?: number;
  readonly is_global?: boolean;
  readonly fields?: readonly ProviderField[];
  readonly routes?: readonly string[];
  readonly topics?: readonly string[];
  readonly jobs?: readonly string[];
  readonly is_cut?: boolean;
}

/** The `providers` section: the app's dependency graph (spec PV3). */
export interface Providers {
  readonly modules: readonly ProviderModule[];
  readonly components: readonly ProviderComponent[];
  readonly modules_cut?: number;
  readonly components_cut?: number;
}

/** A step of the app's start (spec BT2); `module` is an index into the `modules` of `Providers`. */
export interface BootstrapStep {
  /** `factory`, `init`, `on_ready`, `ready` or `failed`; skip a kind you do not know. */
  readonly kind: string;
  readonly name?: string;
  readonly module?: number;
  readonly at_us: number;
  readonly duration_us?: number;
  readonly is_async?: boolean;
  readonly attempts?: number;
  /** `error` or `panic`; left out when the step succeeded. */
  readonly result?: string;
}

/** The `bootstrap` section: the app's start, step by step (spec BT1). */
export interface Bootstrap {
  readonly started_at: string;
  readonly create_us?: number;
  readonly is_settled?: boolean;
  readonly steps: readonly BootstrapStep[];
  readonly steps_cut?: number;
}

/** Opens the devtools WebSocket with a list of subprotocols; the platform's `WebSocket` does. */
export type DevtoolsWebSocketConstructor = new (url: string, protocols: string[]) => WebSocketLike;

export interface DevtoolsOptions extends Omit<ClientOptions, "WebSocket"> {
  /**
   * Time a request waits for its answer. Default: 35,000 ms, since a run of up to 30 s holds back
   * the other answers of its connection.
   */
  readonly requestTimeoutMs?: number;
  /** The app's origin, on a loopback host. Default: `http://localhost:3000`. */
  readonly app?: string;
  /** The pairing token, `okd1_` and 43 base64url characters. */
  readonly token: string;
  /** The WebSocket implementation. Default: `globalThis.WebSocket`. */
  readonly WebSocket?: DevtoolsWebSocketConstructor;
}

/** A paired connection to an app's devtools. */
export interface Devtools {
  /** The `owlkei.v1` connection underneath: `state`, `on("open" | "close" …)`. */
  readonly client: Client;
  /** Reads the hello over HTTP; a refusal (401 for a wrong token) rejects with an `OwlkeiError`. */
  hello(): Promise<Hello>;
  /** Reads a section, joining its chunks; `null` for a section the app does not have. */
  section(name: "contract"): Promise<Contract | null>;
  section(name: "config"): Promise<Config | null>;
  section(name: "providers"): Promise<Providers>;
  section(name: "bootstrap"): Promise<Bootstrap>;
  section(name: "cache"): Promise<CacheSection | null>;
  section(name: "env"): Promise<EnvSection | null>;
  section(name: "throttler"): Promise<ThrottlerSection | null>;
  section(name: SectionName): Promise<unknown>;
  /** Calls `handler` with each section's new value (`undefined` when too large to carry). */
  onChange(handler: (section: SectionName, value: unknown) => void): Promise<Subscription>;
  /**
   * Calls `handler` with each event of a stream, in `seq` order and once each. With `recent`, the
   * newest `recent` events of the ring come first. After a reconnect the ring is read from the
   * last `seq` received, so nothing the ring still holds is missed.
   */
  stream(
    name: "logs",
    handler: (event: LogEvent) => void,
    options?: { readonly recent?: number },
  ): Promise<Subscription>;
  stream(
    name: StreamName,
    handler: (event: StreamEvent) => void,
    options?: { readonly recent?: number },
  ): Promise<Subscription>;
  /** Reads a stream's ring: the events after `after` (default 0), at most `limit` (1 to 100). */
  recent(
    name: "logs",
    options?: { readonly after?: number; readonly limit?: number },
  ): Promise<Recent<LogEvent>>;
  recent(
    name: StreamName,
    options?: { readonly after?: number; readonly limit?: number },
  ): Promise<Recent>;
  /** Runs a job now, through its guards (spec S8, S9). */
  runJob(name: string): Promise<RunJob>;
  /**
   * Reads a window of the app's series, following `more` until the newest point; with `afterS`,
   * only the points after it (spec Q2, Q3).
   */
  metrics(window: MetricsWindow, options?: { readonly afterS?: number }): Promise<MetricsSeries>;
  /** Reads the route table of a window, following `next` over every page (spec Q5, Q6). */
  routeMetrics(window: MetricsWindow): Promise<RouteMetrics>;
  /** Calls `handler` with each tick's point (spec Q4); subscribes again after a reconnect. */
  onMetrics(handler: (point: MetricsPoint) => void): Promise<Subscription>;
  /**
   * Sends a request to a route of the app, in-process, and reads the whole answer (spec RH, RB). It
   * carries no cookie and follows no redirect. The runs of one connection go one at a time. An
   * `OwlkeiError` 422, 429 or 503 means nothing was sent to the app; a 409 that the request was
   * answered but its body is gone.
   */
  run(request: RunRequest): Promise<RunResult>;
  /**
   * A `WebSocket` implementation whose connections are console sessions on the app's `WS.Path`
   * (spec RC), for `new Client(url, { WebSocket: devtools.consoleSocket() })`; the URL is not used.
   * `onerror` receives the app's reply when it refuses the session, and the event of a frame over
   * 16,384 bytes, which is not delivered.
   */
  consoleSocket(options?: ConsoleOptions): WebSocketConstructor;
  /**
   * Reads one page of the cache's keys (spec CA2, CA3): `limit` 1 to 500, default 200. Ask again
   * with `cursor` set to the page's `next` until it has none.
   */
  cacheKeys(options?: {
    readonly cursor?: number;
    readonly limit?: number;
    readonly prefix?: string;
  }): Promise<CacheKeys>;
  /** Reads one cache value, masked (spec CA5). An app without a cache rejects with a 404. */
  cacheGet(key: string): Promise<CacheValue>;
  /**
   * Writes a text to the app's cache (spec CA6), without an expiry by default. It never evicts: a
   * write without room is `failed`, `reason` `full`.
   */
  cacheSet(key: string, value: string, options?: { readonly ttlMs?: number }): Promise<CacheResult>;
  /** Deletes a key of the app's cache (spec CA7). */
  cacheDelete(key: string): Promise<CacheResult>;
  /** Reads one configuration value, masked unless it is a harmless form (spec EN5). */
  envValue(key: string): Promise<EnvValue>;
  /**
   * Reads what the throttler `id` would answer a client now, without counting a request (spec TH3,
   * TH4). `key` is the client's IP address, or the key of a throttler with a custom one.
   */
  throttlerKey(id: number, key: string): Promise<ThrottlerKey>;
  /** Closes the connection for good. */
  close(): void;
}

interface Stream {
  readonly name: StreamName;
  readonly handler: (event: StreamEvent) => void;
  readonly onEvent: (data: unknown) => void;
  last: number;
  buffer: StreamEvent[] | undefined;
  isStarted: boolean;
}

/**
 * Pairs with an app's devtools: the WebSocket offers `owlkei.v1` and `owlkei.bearer.<token>`, the
 * hello sends `Authorization: Bearer <token>`. Throws a `TypeError` for an app that is not a
 * loopback origin or a malformed token, before anything is sent.
 */
export function connect(options: DevtoolsOptions): Devtools {
  return new DevtoolsClient(options);
}

class DevtoolsClient implements Devtools {
  readonly client: Client;
  readonly #app: string;
  readonly #token: string;
  readonly #streams = new Set<Stream>();
  #turn: Promise<unknown> = Promise.resolve();
  #isOpened = false;

  constructor(options: DevtoolsOptions) {
    const { app, token, WebSocket: base, ...rest } = options;
    this.#app = appOrigin(app ?? DEFAULT_APP);
    this.#token = checkedToken(token);
    const ctor =
      base ?? (globalThis as unknown as { WebSocket?: DevtoolsWebSocketConstructor }).WebSocket;
    if (ctor === undefined) {
      throw new TypeError("owlkei: no WebSocket implementation; pass options.WebSocket");
    }
    const bearer = PAIRING_PROTOCOL + this.#token;
    const withToken = function (url: string, protocol: string): WebSocketLike {
      return new ctor(url, [protocol, bearer]);
    } as unknown as WebSocketConstructor;
    this.client = new Client(this.#app.replace(/^http/, "ws") + PATH, {
      requestTimeoutMs: REQUEST_TIMEOUT_MS,
      ...rest,
      WebSocket: withToken,
    });
    this.client.on("open", () => {
      if (this.#isOpened) {
        for (const s of this.#streams) if (s.isStarted) void this.#resume(s);
      }
      this.#isOpened = true;
    });
  }

  async hello(): Promise<Hello> {
    const response = await fetch(this.#app + PATH, {
      headers: { Authorization: `Bearer ${this.#token}` },
    });
    const body: unknown = await response.json().catch(() => undefined);
    if (!response.ok) {
      throw new OwlkeiError(
        isRecord(body)
          ? errorBody(body)
          : { code: response.status, error: response.statusText, message: response.statusText },
      );
    }
    if (!isRecord(body) || typeof body["protocol"] !== "number") {
      throw new Error("owlkei: the app sent a malformed hello");
    }
    return body as unknown as Hello;
  }

  section(name: "contract"): Promise<Contract | null>;
  section(name: "config"): Promise<Config | null>;
  section(name: "providers"): Promise<Providers>;
  section(name: "bootstrap"): Promise<Bootstrap>;
  section(name: "cache"): Promise<CacheSection | null>;
  section(name: "env"): Promise<EnvSection | null>;
  section(name: "throttler"): Promise<ThrottlerSection | null>;
  section(name: SectionName): Promise<unknown>;
  async section(name: SectionName): Promise<unknown> {
    await this.#ensure("snapshot");
    return this.#inTurn(async () => {
      try {
        return await this.#readSection(name);
      } catch (err) {
        if (!(err instanceof OwlkeiError) || err.code !== GONE) throw err;
        return this.#readSection(name);
      }
    });
  }

  onChange(handler: (section: SectionName, value: unknown) => void): Promise<Subscription> {
    return this.client.subscribe("snapshot", (data) => {
      if (isRecord(data) && typeof data["section"] === "string") {
        handler(data["section"] as SectionName, data["value"]);
      }
    });
  }

  stream(
    name: "logs",
    handler: (event: LogEvent) => void,
    options?: { readonly recent?: number },
  ): Promise<Subscription>;
  stream(
    name: StreamName,
    handler: (event: StreamEvent) => void,
    options?: { readonly recent?: number },
  ): Promise<Subscription>;
  async stream(
    name: StreamName,
    handler: (event: LogEvent) => void,
    options: { readonly recent?: number } = {},
  ): Promise<Subscription> {
    const recent = options.recent ?? 0;
    const s: Stream = {
      name,
      handler: handler as (event: StreamEvent) => void,
      onEvent: (data) => {
        const event = asEvent(data);
        if (event === undefined) return;
        if (s.buffer === undefined) deliver(s, event);
        else s.buffer.push(event);
      },
      last: 0,
      buffer: recent > 0 ? [] : undefined,
      isStarted: false,
    };
    const subscription = await this.client.subscribe(name, s.onEvent);
    this.#streams.add(s);
    try {
      if (recent > 0) {
        const head = await this.recent(name, { limit: 1 });
        await this.#catchUp(s, Math.max(0, head.last - recent));
      }
    } catch (err) {
      this.#streams.delete(s);
      await subscription.unsubscribe().catch(ignore);
      throw err;
    } finally {
      flush(s);
      s.isStarted = true;
    }
    return {
      topic: subscription.topic,
      unsubscribe: () => {
        this.#streams.delete(s);
        return subscription.unsubscribe();
      },
    };
  }

  recent(
    name: "logs",
    options?: { readonly after?: number; readonly limit?: number },
  ): Promise<Recent<LogEvent>>;
  recent(
    name: StreamName,
    options?: { readonly after?: number; readonly limit?: number },
  ): Promise<Recent>;
  async recent(
    name: StreamName,
    options: { readonly after?: number; readonly limit?: number } = {},
  ): Promise<Recent> {
    await this.#ensure(name);
    const data: Record<string, number> = {};
    if (options.after !== undefined) data["after"] = options.after;
    if (options.limit !== undefined) data["limit"] = options.limit;
    const reply = await this.client.publish(name, data);
    if (!isRecord(reply) || !Array.isArray(reply["events"]) || typeof reply["last"] !== "number") {
      throw new Error("owlkei: the app sent a malformed ring");
    }
    return reply as unknown as Recent;
  }

  async runJob(name: string): Promise<RunJob> {
    await this.#ensure("run-job");
    const reply = await this.client.publish("run-job", { name });
    if (!isRecord(reply) || typeof reply["status"] !== "string") {
      throw new Error("owlkei: the app sent a malformed run-job reply");
    }
    return reply as unknown as RunJob;
  }

  async metrics(
    window: MetricsWindow,
    options: { readonly afterS?: number } = {},
  ): Promise<MetricsSeries> {
    await this.#ensure("metrics");
    let page = await this.#metricsPage(window, options.afterS);
    let joined = page;
    while (page.more) {
      const last = page.at_s.at(-1);
      if (last === undefined) throw new Error("owlkei: the app sent a malformed metrics page");
      page = await this.#metricsPage(window, last);
      joined = joinSeries(joined, page);
    }
    return joined;
  }

  async routeMetrics(window: MetricsWindow): Promise<RouteMetrics> {
    await this.#ensure("metrics-routes");
    const rows: RouteMetricsRow[] = [];
    let offset = 0;
    for (;;) {
      const reply = await this.client.publish("metrics-routes", { window, offset });
      if (
        !isRecord(reply) ||
        !Array.isArray(reply["routes"]) ||
        typeof reply["next"] !== "number"
      ) {
        throw new Error("owlkei: the app sent a malformed route table");
      }
      const page = reply as unknown as RouteMetrics;
      rows.push(...page.routes);
      if (page.next === 0) return { ...page, routes: rows };
      if (page.next <= offset) throw new Error("owlkei: the app sent a malformed route table");
      offset = page.next;
    }
  }

  onMetrics(handler: (point: MetricsPoint) => void): Promise<Subscription> {
    return this.client.subscribe("metrics", (data) => {
      if (isRecord(data) && typeof data["at_s"] === "number" && isRecord(data["http"])) {
        handler(data as unknown as MetricsPoint);
      }
    });
  }

  async run(request: RunRequest): Promise<RunResult> {
    const message = runMessage(request);
    await this.#ensure(RUN_TOPIC);
    return this.#inTurn(() => publishRun(this.client, message));
  }

  consoleSocket(options: ConsoleOptions = {}): WebSocketConstructor {
    return consoleSocketOf(this.client, options);
  }

  async cacheKeys(
    options: { readonly cursor?: number; readonly limit?: number; readonly prefix?: string } = {},
  ): Promise<CacheKeys> {
    return (await inspect(this.client, "cache", { ...options, op: "keys" })) as CacheKeys;
  }

  async cacheGet(key: string): Promise<CacheValue> {
    return (await inspect(this.client, "cache", { op: "get", key })) as CacheValue;
  }

  async cacheSet(
    key: string,
    value: string,
    options: { readonly ttlMs?: number } = {},
  ): Promise<CacheResult> {
    const data = { op: "set", key, value, ttl_ms: options.ttlMs };
    return (await inspect(this.client, "cache", data)) as CacheResult;
  }

  async cacheDelete(key: string): Promise<CacheResult> {
    return (await inspect(this.client, "cache", { op: "delete", key })) as CacheResult;
  }

  async envValue(key: string): Promise<EnvValue> {
    return (await inspect(this.client, "env", { key })) as EnvValue;
  }

  async throttlerKey(id: number, key: string): Promise<ThrottlerKey> {
    return (await inspect(this.client, "throttler", { id, key })) as ThrottlerKey;
  }

  close(): void {
    this.#streams.clear();
    this.client.close();
  }

  // The app keeps one text per connection, a section's or an answer's body (spec S4, RB1).
  #inTurn<T>(read: () => Promise<T>): Promise<T> {
    const turn = this.#turn.then(read);
    this.#turn = turn.catch(ignore);
    return turn;
  }

  async #ensure(topic: string): Promise<void> {
    await this.client.subscribe(topic, ignore);
  }

  async #metricsPage(window: MetricsWindow, afterS: number | undefined): Promise<MetricsSeries> {
    const data: Record<string, string | number> = { window };
    if (afterS !== undefined && afterS > 0) data["after_s"] = afterS;
    const reply = await this.client.publish("metrics", data);
    if (!isRecord(reply) || !Array.isArray(reply["at_s"]) || !isRecord(reply["http"])) {
      throw new Error("owlkei: the app sent a malformed metrics page");
    }
    return reply as unknown as MetricsSeries;
  }

  async #readSection(name: SectionName): Promise<unknown> {
    const first = sectionReply(await this.client.publish("snapshot", { section: name }), name, 0);
    const parts = [first.text];
    let offset = utf8.encode(first.text).byteLength;
    while (offset < first.size) {
      const next = sectionReply(
        await this.client.publish("snapshot", { section: name, id: first.id, offset }),
        name,
        offset,
      );
      const length = utf8.encode(next.text).byteLength;
      if (next.id !== first.id || length === 0) {
        throw new Error("owlkei: the app sent a malformed snapshot chunk");
      }
      parts.push(next.text);
      offset += length;
    }
    if (offset !== first.size) throw new Error("owlkei: the app sent a malformed snapshot chunk");
    return JSON.parse(parts.join(""));
  }

  async #resume(s: Stream): Promise<void> {
    s.buffer = [];
    try {
      await this.client.subscribe(s.name, s.onEvent);
      await this.#catchUp(s, s.last);
    } catch {
      return;
    } finally {
      flush(s);
    }
  }

  async #catchUp(s: Stream, from: number): Promise<void> {
    let after = from;
    for (;;) {
      const ring = await this.recent(s.name, { after, limit: RING_LIMIT });
      if (ring.last < s.last) {
        s.last = 0;
        if (after > 0) {
          after = 0;
          continue;
        }
      }
      for (const event of ring.events) deliver(s, event);
      const tail = ring.events.at(-1);
      if (!ring.more || tail === undefined) return;
      after = tail.seq;
    }
  }
}

interface SectionReply {
  readonly id: number;
  readonly size: number;
  readonly text: string;
}

function sectionReply(reply: unknown, name: SectionName, offset: number): SectionReply {
  if (
    !isRecord(reply) ||
    reply["section"] !== name ||
    reply["offset"] !== offset ||
    typeof reply["id"] !== "number" ||
    typeof reply["size"] !== "number" ||
    typeof reply["text"] !== "string"
  ) {
    throw new Error("owlkei: the app sent a malformed snapshot chunk");
  }
  return { id: reply["id"], size: reply["size"], text: reply["text"] };
}

function joinSeries(first: MetricsSeries, next: MetricsSeries): MetricsSeries {
  const series: MetricsSeries = {
    ...next,
    at_s: [...first.at_s, ...next.at_s],
    http: joinColumns<unknown>(first.http, next.http) as MetricsSeries["http"],
    runtime: joinColumns(first.runtime, next.runtime),
  };
  if (first.ws === undefined || next.ws === undefined) return series;
  return { ...series, ws: joinColumns(first.ws, next.ws) };
}

function joinColumns<T>(
  first: Readonly<Record<string, readonly T[]>>,
  next: Readonly<Record<string, readonly T[]>>,
): Readonly<Record<string, readonly T[]>> {
  const out: Record<string, readonly T[]> = {};
  for (const [key, values] of Object.entries(first)) out[key] = [...values, ...(next[key] ?? [])];
  return out;
}

function deliver(s: Stream, event: StreamEvent): void {
  if (event.seq <= s.last) return;
  s.last = event.seq;
  try {
    s.handler(event);
  } catch (err) {
    queueMicrotask(() => {
      throw err;
    });
  }
}

function flush(s: Stream): void {
  const buffered = s.buffer ?? [];
  s.buffer = undefined;
  buffered.sort((a, b) => a.seq - b.seq);
  for (const event of buffered) deliver(s, event);
}

function asEvent(data: unknown): StreamEvent | undefined {
  return isRecord(data) && typeof data["seq"] === "number"
    ? (data as unknown as StreamEvent)
    : undefined;
}
