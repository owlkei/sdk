import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import {
  OwlkeiError,
  connect,
  parsePairing,
  type Bootstrap,
  type Config,
  type Contract,
  type Devtools,
  type DevtoolsOptions,
  type LogEvent,
  type LogLevel,
  type MetricsPoint,
  type Providers,
  type StreamEvent,
} from "../../src/devtools/index.js";
import { FakeSocket, settle } from "../ws/fake.js";
import { DevtoolsSocket, ring, ringEvent, type Server } from "./fake.js";

const TOKEN = "okd1_" + "Zk3".repeat(14) + "x";
const opened: Devtools[] = [];

async function drain(): Promise<void> {
  for (let i = 0; i < 10; i++) await settle();
}

function open(
  server: Server = () => undefined,
  options: Partial<DevtoolsOptions> = {},
): { dt: Devtools; socket: DevtoolsSocket } {
  DevtoolsSocket.server = server;
  const dt = connect({ token: TOKEN, WebSocket: DevtoolsSocket, heartbeatMs: false, ...options });
  opened.push(dt);
  const socket = DevtoolsSocket.current();
  socket.open();
  return { dt, socket };
}

beforeEach(() => {
  FakeSocket.reset();
  vi.useFakeTimers();
});

afterEach(() => {
  for (const dt of opened.splice(0)) dt.close();
  vi.unstubAllGlobals();
  vi.useRealTimers();
});

describe("parsePairing", () => {
  it("reads the app and the token of the link the app prints", () => {
    const link = `https://devtools.owlkei.com/#app=http://localhost:3000&token=${TOKEN}`;
    expect(parsePairing(link)).toEqual({ app: "http://localhost:3000", token: TOKEN });
  });

  it("reads a fragment with or without its #", () => {
    const fragment = `app=http://127.0.0.1:8080&token=${TOKEN}`;
    expect(parsePairing(fragment)).toEqual({ app: "http://127.0.0.1:8080", token: TOKEN });
    expect(parsePairing("#" + fragment).app).toBe("http://127.0.0.1:8080");
    expect(parsePairing(`#app=https://[::1]:3443&token=${TOKEN}`).app).toBe("https://[::1]:3443");
  });

  it("refuses a link without a token", () => {
    expect(() => parsePairing("#app=http://localhost:3000")).toThrow(TypeError);
  });

  it("refuses a malformed token without echoing it", () => {
    const bad = "okd1_zz-LEAK";
    expect(() => parsePairing(`#app=http://localhost:3000&token=${bad}`)).toThrow(
      expect.not.objectContaining({ message: expect.stringContaining("zz-LEAK") as unknown }),
    );
    expect(() => parsePairing(`#app=http://localhost:3000&token=${bad}`)).toThrow(TypeError);
  });

  it.each([
    "http://evil.example:3000",
    "http://localhost.evil.example",
    "http://app.localhost:3000",
    "ftp://localhost",
    "http://localhost:3000/path",
    "http://user@localhost:3000",
    "not a url",
  ])("refuses the app %s (T7)", (app) => {
    expect(() => parsePairing(`#app=${app}&token=${TOKEN}`)).toThrow(TypeError);
  });
});

describe("connect", () => {
  it("offers owlkei.v1 and the token entry on the devtools path", () => {
    const { socket } = open();
    expect(socket.url).toBe("ws://localhost:3000/_owlkei/devtools");
    expect(socket.offered).toEqual(["owlkei.v1", `owlkei.bearer.${TOKEN}`]);
  });

  it("connects to wss for an https app", () => {
    const { socket } = open(undefined, { app: "https://127.0.0.1:3443" });
    expect(socket.url).toBe("wss://127.0.0.1:3443/_owlkei/devtools");
  });

  it("refuses a non-loopback app and a malformed token before opening", () => {
    expect(() =>
      connect({ app: "http://evil.example", token: TOKEN, WebSocket: DevtoolsSocket }),
    ).toThrow(TypeError);
    expect(() => connect({ token: "okd1_short", WebSocket: DevtoolsSocket })).toThrow(TypeError);
    expect(FakeSocket.instances).toHaveLength(0);
  });
});

describe("hello", () => {
  it("sends the token in Authorization and returns the hello", async () => {
    const hello = { protocol: 1, topics: ["snapshot"], sections: ["controller"] };
    const fetch = vi.fn(() => Promise.resolve(new Response(JSON.stringify(hello))));
    vi.stubGlobal("fetch", fetch);
    const { dt } = open();
    expect(await dt.hello()).toEqual(hello);
    expect(fetch).toHaveBeenCalledWith("http://localhost:3000/_owlkei/devtools", {
      headers: { Authorization: `Bearer ${TOKEN}` },
    });
  });

  it("rejects a refusal with the server's error body", async () => {
    const body = {
      code: 401,
      error: "Unauthorized",
      message: "Unauthorized",
      requestId: "0123456789abcdef",
    };
    vi.stubGlobal("fetch", () =>
      Promise.resolve(new Response(JSON.stringify(body), { status: 401 })),
    );
    const { dt } = open();
    const err = await dt.hello().catch((e: unknown) => e);
    expect(err).toBeInstanceOf(OwlkeiError);
    expect(err).toMatchObject({ code: 401, requestId: "0123456789abcdef" });
  });
});

function inChunks(section: string, text: string, ...cuts: readonly number[]): Server {
  const bytes = new TextEncoder().encode(text);
  return (_, data) => {
    const offset = (data as { offset?: number }).offset ?? 0;
    const end = cuts.find((cut) => cut > offset) ?? bytes.byteLength;
    const chunk = new TextDecoder().decode(bytes.subarray(offset, end));
    return {
      reply: { schema: 1, section, id: 3, size: bytes.byteLength, offset, text: chunk },
    };
  };
}

describe("section", () => {
  it("subscribes to snapshot, then joins the chunks and parses once", async () => {
    const text = JSON.stringify({ http: [{ route: "/é" }, { route: "/notes" }] });
    const cut = text.indexOf("é") + 1;
    const head = text.slice(0, cut);
    const size = new TextEncoder().encode(text).byteLength;
    const headBytes = new TextEncoder().encode(head).byteLength;
    const { dt, socket } = open((topic, data) => {
      const d = data as { offset?: number; id?: number };
      if (d.offset === undefined) {
        return { reply: { schema: 1, section: "controller", id: 7, size, offset: 0, text: head } };
      }
      return {
        reply: {
          schema: 1,
          section: "controller",
          id: 7,
          size,
          offset: d.offset,
          text: text.slice(cut),
        },
      };
    });
    expect(await dt.section("controller")).toEqual(JSON.parse(text));
    expect(socket.sentJSON()[0]).toMatchObject({ type: "subscribe", topic: "snapshot" });
    expect(socket.published("snapshot").map((m) => m["data"])).toEqual([
      { section: "controller" },
      { section: "controller", id: 7, offset: headBytes },
    ]);
  });

  it("starts again once at offset 0 when the kept text is gone (409)", async () => {
    let id = 0;
    const { dt, socket } = open((_, data) => {
      const d = data as { offset?: number; id?: number };
      if (d.offset === undefined) {
        id++;
        return { reply: { schema: 1, section: "jobs", id, size: 7, offset: 0, text: '{"a":' } };
      }
      if (d.id === 1) return { error: 409 };
      return { reply: { schema: 1, section: "jobs", id: d.id, size: 7, offset: 5, text: "1}" } };
    });
    expect(await dt.section("jobs")).toEqual({ a: 1 });
    expect(socket.published("snapshot").map((m) => m["data"])).toEqual([
      { section: "jobs" },
      { section: "jobs", id: 1, offset: 5 },
      { section: "jobs" },
      { section: "jobs", id: 2, offset: 5 },
    ]);
  });

  it("rejects the second 409 with the OwlkeiError", async () => {
    const { dt } = open((_, data) => {
      const d = data as { offset?: number };
      if (d.offset === undefined) {
        return { reply: { schema: 1, section: "jobs", id: 1, size: 7, offset: 0, text: '{"a":' } };
      }
      return { error: 409 };
    });
    const err = await dt.section("jobs").catch((e: unknown) => e);
    expect(err).toBeInstanceOf(OwlkeiError);
    expect(err).toMatchObject({ code: 409 });
  });

  it("returns null for a section the app does not have", async () => {
    const { dt } = open(() => ({
      reply: { schema: 1, section: "storage", id: 1, size: 4, offset: 0, text: "null" },
    }));
    expect(await dt.section("storage")).toBeNull();
  });

  it("reads config from one chunk, typed (CF2)", async () => {
    const text = JSON.stringify({
      app: { is_devtool: true },
      ws: { state: "on", path: "/ws" },
      csrf: { state: "disabled" },
      security_check: { missing: ["devtool"], is_cut: false },
    });
    const { dt, socket } = open(inChunks("config", text));
    const config: Config | null = await dt.section("config");
    expect(config).toEqual(JSON.parse(text));
    expect(config?.app.is_devtool).toBe(true);
    expect(config?.ws.state === "on" ? config.ws.path : undefined).toBe("/ws");
    expect(config?.csrf.state).toBe("disabled");
    expect(config?.security_check.missing).toEqual(["devtool"]);
    expect(socket.published("snapshot").map((m) => m["data"])).toEqual([{ section: "config" }]);
  });

  it("joins contract from three chunks, typed (CT3)", async () => {
    const text = JSON.stringify({
      since_s: 1795940531,
      app: { answers: [{ status: 404, from: "no-route" }], seen: [] },
      routes: [
        {
          id: "Qx3fZk0aB1cd",
          method: "GET",
          route: "/notes/{id}",
          handler: "READ_notes_BY_id",
          operation: "READ",
          state: "ready",
          answers: [{ status: 200, from: "handler" }],
          seen: [{ status: 409, count: 2, is_unpredicted: true }],
          errors: [{ type: "*errors.errorString", count: 1 }],
        },
      ],
    });
    const { dt, socket } = open(inChunks("contract", text, 40, 90));
    const contract: Contract | null = await dt.section("contract");
    expect(contract).toEqual(JSON.parse(text));
    const [route] = contract?.routes ?? [];
    expect(route?.seen[0]?.is_unpredicted).toBe(true);
    expect(route?.errors?.[0]?.type).toBe("*errors.errorString");
    expect(socket.published("snapshot").map((m) => m["data"])).toEqual([
      { section: "contract" },
      { section: "contract", id: 3, offset: 40 },
      { section: "contract", id: 3, offset: 90 },
    ]);
  });

  it("joins providers from three chunks, typed (PV3)", async () => {
    const text = JSON.stringify({
      modules: [{ name: "tasks.NewModule" }, { name: "main.NewApp", is_root: true, imports: [0] }],
      components: [
        { kind: "provider", type: "memory.Tasks", package: "example.com/memory", module: 0 },
        {
          kind: "controller",
          type: "main.Tasks",
          package: "main",
          module: 1,
          fields: [{ name: "Store", port: "domain.Tasks", to: 0, scope: "import" }],
          routes: ["Qx3fZk0aB1cd"],
        },
      ],
    });
    const { dt, socket } = open(inChunks("providers", text, 50, 170));
    const providers: Providers = await dt.section("providers");
    expect(providers).toEqual(JSON.parse(text));
    const [field] = providers.components[1]?.fields ?? [];
    expect(providers.components[field?.to ?? -1]?.type).toBe("memory.Tasks");
    expect(socket.published("snapshot").map((m) => m["data"])).toEqual([
      { section: "providers" },
      { section: "providers", id: 3, offset: 50 },
      { section: "providers", id: 3, offset: 170 },
    ]);
  });

  it("reads bootstrap, typed (BT1)", async () => {
    const text = JSON.stringify({
      started_at: "2026-12-04T09:12:01.123Z",
      create_us: 4120,
      steps: [{ kind: "init", name: "main.NewApp", module: 0, at_us: 310, duration_us: 0 }],
    });
    const { dt } = open(inChunks("bootstrap", text));
    const bootstrap: Bootstrap = await dt.section("bootstrap");
    expect(bootstrap).toEqual(JSON.parse(text));
    expect(bootstrap.steps[0]?.duration_us).toBe(0);
  });
});

function logEvent(
  seq: number,
  level: LogLevel,
  extra: Record<string, unknown> = {},
): Record<string, unknown> {
  return ringEvent(seq, { level, name: "Saved", ...extra });
}

describe("stream", () => {
  it("delivers live events in seq order and once each", async () => {
    const { dt, socket } = open();
    const got: StreamEvent[] = [];
    await dt.stream("requests", (e) => got.push(e));
    socket.event("requests", ringEvent(1));
    socket.event("requests", ringEvent(2));
    socket.event("requests", ringEvent(2));
    socket.event("requests", ringEvent(1));
    socket.event("requests", { schema: 1 });
    socket.event("requests", ringEvent(3));
    expect(got.map((e) => e.seq)).toEqual([1, 2, 3]);
  });

  it("with recent, reads the newest events of the ring first and drops duplicates by seq", async () => {
    const reads: unknown[] = [];
    const { dt } = open((_, data) => {
      reads.push(data);
      const d = data as { after?: number; limit?: number };
      if (d.limit === 1) return ring([ringEvent(5)], 5, 9);
      DevtoolsSocket.current().event("errors", ringEvent(9));
      DevtoolsSocket.current().event("errors", ringEvent(10));
      return ring([ringEvent(7), ringEvent(8), ringEvent(9)], 5, 9);
    });
    const got: number[] = [];
    await dt.stream("errors", (e) => got.push(e.seq), { recent: 3 });
    expect(reads).toEqual([{ limit: 1 }, { after: 6, limit: 100 }]);
    expect(got).toEqual([7, 8, 9, 10]);
  });

  it("pages the ring while more is true", async () => {
    const { dt } = open((_, data) => {
      const d = data as { after?: number; limit?: number };
      if (d.limit === 1) return ring([ringEvent(1)], 1, 3);
      if (d.after === 0) return ring([ringEvent(1), ringEvent(2)], 1, 3, true);
      return ring([ringEvent(3)], 1, 3);
    });
    const got: number[] = [];
    await dt.stream("jobs", (e) => got.push(e.seq), { recent: 10 });
    expect(got).toEqual([1, 2, 3]);
  });

  it("after a reconnect, reads the ring from the last seq it received", async () => {
    const reads: unknown[] = [];
    const { dt, socket } = open((_, data) => {
      reads.push(data);
      return ring([ringEvent(3), ringEvent(4)], 1, 4);
    });
    const got: number[] = [];
    await dt.stream("requests", (e) => got.push(e.seq));
    socket.event("requests", ringEvent(1));
    socket.event("requests", ringEvent(2));
    socket.drop(1001);
    await vi.advanceTimersByTimeAsync(31_000);
    const next = DevtoolsSocket.current();
    expect(next).not.toBe(socket);
    next.open();
    await drain();
    expect(next.sentJSON()[0]).toMatchObject({ type: "subscribe", topic: "requests" });
    expect(reads).toEqual([{ after: 2, limit: 100 }]);
    expect(got).toEqual([1, 2, 3, 4]);
  });

  it("after a reconnect to a restarted app (a lower last), reads its ring from the start", async () => {
    const reads: unknown[] = [];
    const { dt, socket } = open((_, data) => {
      reads.push(data);
      return ring([ringEvent(1)], 1, 1);
    });
    const got: number[] = [];
    await dt.stream("connections", (e) => got.push(e.seq));
    socket.event("connections", ringEvent(40));
    socket.drop(1006);
    await vi.advanceTimersByTimeAsync(31_000);
    DevtoolsSocket.current().open();
    await drain();
    expect(reads).toEqual([
      { after: 40, limit: 100 },
      { after: 0, limit: 100 },
    ]);
    expect(got).toEqual([40, 1]);
  });

  it("delivers logs typed, in seq order and once each, also after a reconnect (L7)", async () => {
    const reads: unknown[] = [];
    const { dt, socket } = open((topic, data) => {
      reads.push([topic, data]);
      return ring([logEvent(2, "warn"), logEvent(3, "fatal")], 1, 3);
    });
    const got: [number, LogLevel, unknown][] = [];
    await dt.stream("logs", (e) => got.push([e.seq, e.level, e.fields?.["error"]]));
    socket.event("logs", logEvent(1, "info"));
    socket.event("logs", logEvent(2, "error", { fields: { error: "disk full" } }));
    socket.event("logs", logEvent(2, "error"));
    socket.drop(1001);
    await vi.advanceTimersByTimeAsync(31_000);
    const next = DevtoolsSocket.current();
    next.open();
    await drain();
    expect(next.sentJSON()[0]).toMatchObject({ type: "subscribe", topic: "logs" });
    expect(reads).toEqual([["logs", { after: 2, limit: 100 }]]);
    expect(got).toEqual([
      [1, "info", undefined],
      [2, "error", "disk full"],
      [3, "fatal", undefined],
    ]);
  });
});

describe("recent", () => {
  it("subscribes, then reads the ring with the given bounds", async () => {
    const { dt, socket } = open(() => ring([ringEvent(3)], 1, 3));
    const r = await dt.recent("storage", { after: 2, limit: 5 });
    expect(r).toEqual({ schema: 1, first: 1, last: 3, events: [ringEvent(3)], more: false });
    expect(socket.sentJSON().map((m) => [m["type"], m["topic"], m["data"]])).toEqual([
      ["subscribe", "storage", undefined],
      ["publish", "storage", { after: 2, limit: 5 }],
    ]);
  });
});

describe("recent logs", () => {
  it("reads typed events and the logger's level (V7, L7)", async () => {
    const event = logEvent(3, "warn", { name: "StorageSlow", fields_dropped: 2 });
    const reply = { schema: 1, first: 1, last: 3, events: [event], more: false };
    const { dt, socket } = open(() => ({ reply: { ...reply, logger_level: "info" } }));
    const r = await dt.recent("logs", { after: 2 });
    expect(r).toEqual({ ...reply, logger_level: "info" });
    const events: readonly LogEvent[] = r.events;
    const level: LogLevel | "none" | undefined = r.logger_level;
    const levels: LogLevel[] = r.events.map((e) => e.level);
    expect([events[0]?.name, events[0]?.fields_dropped, level, levels]).toEqual([
      "StorageSlow",
      2,
      "info",
      ["warn"],
    ]);
    expect(socket.published("logs").map((m) => m["data"])).toEqual([{ after: 2 }]);
  });
});

describe("runJob", () => {
  it("subscribes to run-job, then publishes the name", async () => {
    const { dt, socket } = open(() => ({
      reply: { schema: 1, status: "started", run_id: "9f86d081884c7d65" },
    }));
    expect(await dt.runJob("tick")).toEqual({
      schema: 1,
      status: "started",
      run_id: "9f86d081884c7d65",
    });
    expect(socket.published("run-job").map((m) => m["data"])).toEqual([{ name: "tick" }]);
  });
});

describe("onChange", () => {
  it("calls the handler with the section and its value, undefined when left out", async () => {
    const { dt, socket } = open();
    const got: unknown[] = [];
    await dt.onChange((section, value) => got.push([section, value]));
    socket.event("snapshot", { schema: 1, section: "jobs", value: { items: [] } });
    socket.event("snapshot", { schema: 1, section: "modules" });
    socket.event("snapshot", { schema: 1, section: "bootstrap", value: { steps: [] } });
    expect(got).toEqual([
      ["jobs", { items: [] }],
      ["modules", undefined],
      ["bootstrap", { steps: [] }],
    ]);
  });
});

function seriesPage(
  at: readonly number[],
  more: boolean,
  extra: Record<string, unknown> = {},
): Record<string, unknown> {
  const per = (v: number): number[] => at.map(() => v);
  return {
    schema: 1,
    window: "1h",
    step_s: 60,
    now_s: 1795947310,
    since_s: 1795940531,
    cpus: 8,
    bounds_us: [100, 250, 500, 1000, 2500, 5000, 10000, 25000, 50000, 100000, 250000, 500000],
    stages: ["pre-route", "middleware", "guard"],
    at_s: at,
    http: {
      "2xx": per(4),
      "3xx": per(0),
      "4xx": per(1),
      "5xx": per(0),
      sum_us: per(900),
      buckets: at.map(() => [1, 2, 3]),
      stages_us: at.map(() => [0, 0, 7]),
    },
    runtime: { heap_bytes: per(18234568), goroutines: per(14), gc_count: per(1) },
    more,
    ...extra,
  };
}

function rowsPage(routes: readonly string[], next: number, total: number): Record<string, unknown> {
  const counts = { sum_us: 0, buckets: [0], stages_us: [0] };
  return {
    schema: 1,
    window: "1h",
    now_s: 1795947310,
    from_s: 1795944000,
    since_s: 1795940531,
    seconds: 3310,
    bounds_us: [100],
    stages: ["handler"],
    total: { "2xx": total, "3xx": 0, "4xx": 0, "5xx": 0, ...counts },
    unmatched: { "2xx": 0, "3xx": 0, "4xx": 0, "5xx": 0, ...counts },
    other: { "2xx": 0, "3xx": 0, "4xx": 0, "5xx": 0, ...counts },
    routes: routes.map((route) => ({
      method: "GET",
      route,
      handlers: ["C.READ"],
      "2xx": 1,
      "3xx": 0,
      "4xx": 0,
      "5xx": 0,
      ...counts,
    })),
    routes_untracked: 0,
    next,
  };
}

describe("metrics (F3)", () => {
  it("subscribes once, reads the window and joins two pages by after_s", async () => {
    const reads: unknown[] = [];
    const { dt, socket } = open((topic, data) => {
      reads.push([topic, data]);
      const d = data as { after_s?: number };
      if (d.after_s === undefined || d.after_s === 0) {
        return { reply: seriesPage([1795947240, 1795947300], true) };
      }
      return { reply: seriesPage([1795947360], false) };
    });
    const series = await dt.metrics("1h");
    expect(series.at_s).toEqual([1795947240, 1795947300, 1795947360]);
    expect(series.http["2xx"]).toEqual([4, 4, 4]);
    expect(series.http.buckets).toEqual([
      [1, 2, 3],
      [1, 2, 3],
      [1, 2, 3],
    ]);
    expect(series.runtime["goroutines"]).toEqual([14, 14, 14]);
    expect(series.more).toBe(false);
    expect(reads).toEqual([
      ["metrics", expect.objectContaining({ window: "1h" })],
      ["metrics", expect.objectContaining({ window: "1h", after_s: 1795947300 })],
    ]);
    await dt.metrics("5m", { afterS: 1795947000 });
    expect(
      socket.sentJSON().filter((m) => m["type"] === "subscribe" && m["topic"] === "metrics"),
    ).toHaveLength(1);
    expect(reads[2]).toEqual([
      "metrics",
      expect.objectContaining({ window: "5m", after_s: 1795947000 }),
    ]);
  });

  it("joins a two-page route table and keeps the last page's totals", async () => {
    const reads: unknown[] = [];
    const { dt, socket } = open((topic, data) => {
      reads.push([topic, data]);
      const d = data as { offset?: number };
      if (!d.offset) return { reply: rowsPage(["/a", "/b"], 2, 3) };
      return { reply: rowsPage(["/c"], 0, 3) };
    });
    const table = await dt.routeMetrics("1h");
    expect(table.routes.map((r) => r.route)).toEqual(["/a", "/b", "/c"]);
    expect(table.total["2xx"]).toBe(3);
    expect(table.next).toBe(0);
    expect(reads[1]).toEqual([
      "metrics-routes",
      expect.objectContaining({ window: "1h", offset: 2 }),
    ]);
    expect(socket.sentJSON()[0]).toMatchObject({ type: "subscribe", topic: "metrics-routes" });
  });

  it("rejects a 422 with the OwlkeiError", async () => {
    const { dt } = open(() => ({ error: 422 }));
    const err = await dt.metrics("5m").catch((e: unknown) => e);
    expect(err).toBeInstanceOf(OwlkeiError);
    expect(err).toMatchObject({ code: 422 });
    const routes = await dt.routeMetrics("5m").catch((e: unknown) => e);
    expect(routes).toBeInstanceOf(OwlkeiError);
    expect(routes).toMatchObject({ code: 422 });
  });

  it("delivers each tick's event to onMetrics and subscribes again after a reconnect", async () => {
    const { dt, socket } = open();
    const got: MetricsPoint[] = [];
    await dt.onMetrics((p) => got.push(p));
    const point = {
      schema: 1,
      at_s: 1795947300,
      step_s: 10,
      http: {
        "2xx": 38,
        "3xx": 1,
        "4xx": 0,
        "5xx": 0,
        sum_us: 70114,
        buckets: [2],
        stages_us: [0],
      },
      runtime: { goroutines: 14 },
    };
    socket.event("metrics", point);
    expect(got).toEqual([point]);
    expect(socket.sentJSON()[0]).toMatchObject({ type: "subscribe", topic: "metrics" });
    socket.drop(1001);
    await vi.advanceTimersByTimeAsync(31_000);
    const next = DevtoolsSocket.current();
    expect(next).not.toBe(socket);
    next.open();
    await drain();
    expect(next.sentJSON()[0]).toMatchObject({ type: "subscribe", topic: "metrics" });
    next.event("metrics", { ...point, at_s: 1795947310 });
    expect(got.map((p) => p.at_s)).toEqual([1795947300, 1795947310]);
  });
});
