import { afterAll, beforeAll, describe, expect, it } from "vitest";

import {
  OwlkeiError,
  connect,
  type CacheKeys,
  type ContractRoute,
  type Devtools,
  type LogEvent,
  type MetricsPoint,
  type SectionName,
  type StreamEvent,
  type StreamName,
} from "../../src/devtools/index.js";
import { Client } from "../../src/ws/index.js";
import { runSession, sessionVectors } from "../session.js";

const app = process.env["OWLKEI_CONFORMANCE_DEVTOOLS_URL"];
const token = process.env["OWLKEI_CONFORMANCE_DEVTOOLS_TOKEN"] ?? "";
const vectors = sessionVectors("devtools");
const waitMs = 5000;
const SECTIONS: readonly SectionName[] = [
  "pre_route",
  "controller",
  "render",
  "modules",
  "wiring",
  "ws",
  "auth",
  "storage",
  "jobs",
  "httpclient",
  "contract",
  "config",
  "providers",
  "bootstrap",
  "cache",
  "env",
  "throttler",
];

function inbox<T>(fits: (value: T) => boolean): {
  readonly handler: (value: T) => void;
  next(label: string, ms?: number): Promise<T>;
} {
  const queued: T[] = [];
  let wake: (() => void) | undefined;
  return {
    handler: (value) => {
      if (!fits(value)) return;
      queued.push(value);
      wake?.();
    },
    next: async (label, ms = waitMs) => {
      const deadline = Date.now() + ms;
      for (;;) {
        const first = queued.shift();
        if (first !== undefined) return first;
        const remaining = deadline - Date.now();
        if (remaining <= 0) throw new Error(`${label}: nothing arrived within ${String(ms)} ms`);
        await new Promise<void>((resolve) => {
          const timer = setTimeout(resolve, remaining);
          wake = () => {
            clearTimeout(timer);
            wake = undefined;
            resolve();
          };
        });
      }
    },
  };
}

async function watch(
  dt: Devtools,
  name: StreamName,
  fits: (e: StreamEvent) => boolean,
): Promise<{ next(label: string): Promise<StreamEvent>; stop(): Promise<void> }> {
  const box = inbox(fits);
  const sub = await dt.stream(name, box.handler);
  return { next: (label) => box.next(label), stop: () => sub.unsubscribe() };
}

describe.skipIf(app === undefined)(
  "devtools conformance against OWLKEI_CONFORMANCE_DEVTOOLS_URL",
  () => {
    const origin = app ?? "";
    const wsURL = origin.replace(/^http/, "ws") + "/_owlkei/devtools";
    let dt: Devtools;

    beforeAll(() => {
      dt = connect({ app: origin, token, heartbeatMs: false });
    });

    afterAll(() => {
      dt.close();
    });

    it("has every session vector", () => {
      expect(vectors.length).toBeGreaterThanOrEqual(38);
    });

    it.each(vectors.map((v) => [v.name, v] as const))(
      "vector %s",
      async (_, vector) => {
        await runSession(wsURL, vector, ["owlkei.v1", `owlkei.bearer.${token}`]);
      },
      15_000,
    );

    it("reads the hello with the token", async () => {
      const hello = await dt.hello();
      expect(hello.protocol).toBe(1);
      expect([...hello.topics].sort()).toEqual([
        "cache",
        "connections",
        "console",
        "env",
        "errors",
        "jobs",
        "logs",
        "metrics",
        "metrics-routes",
        "requests",
        "run-job",
        "run-request",
        "snapshot",
        "storage",
        "throttler",
      ]);
      expect(hello.sections).toContain("jobs");
      expect(hello.sections.slice(-7)).toEqual([
        "contract",
        "config",
        "providers",
        "bootstrap",
        "cache",
        "env",
        "throttler",
      ]);
    });

    it("refuses the hello with a wrong token: 401", async () => {
      const wrong = connect({ app: origin, token: "okd1_" + "A".repeat(43), reconnect: false });
      try {
        const err = await wrong.hello().catch((e: unknown) => e);
        expect(err).toBeInstanceOf(OwlkeiError);
        expect((err as OwlkeiError).code).toBe(401);
      } finally {
        wrong.close();
      }
    });

    it("reads every section as JSON, the controller one in chunks", async () => {
      for (const name of SECTIONS) {
        const value = await dt.section(name);
        expect(value === null || typeof value === "object", name).toBe(true);
      }
      const controller = (await dt.section("controller")) as { http: unknown[] };
      expect(controller.http.length).toBeGreaterThan(200);
      expect(await dt.section("storage")).toBeNull();
    });

    it("reads the configuration the app runs with (CF2, CK2)", async () => {
      const config = await dt.section("config");
      expect(config?.app.is_devtool).toBe(true);
      expect(config?.ws).toMatchObject({ state: "on", path: "/ws" });
      expect(config?.render).toEqual({ state: "off" });
      expect(config?.security_check.missing).toContain("devtool");
    });

    it("reads the contract: predicted answers, and the ones given (CT3, SN7, SN9)", async () => {
      const requests = await watch(
        dt,
        "requests",
        (e) => e["route"] === "/boom" || e["route"] === "/conflict",
      );
      try {
        expect((await fetch(`${origin}/boom`)).status).toBe(500);
        await requests.next("requests: /boom");
        expect((await fetch(`${origin}/conflict`)).status).toBe(409);
        await requests.next("requests: /conflict");
      } finally {
        await requests.stop();
      }
      const contract = await dt.section("contract");
      const route = (path: string): ContractRoute | undefined =>
        contract?.routes.find((r) => r.route === path);
      const boom = route("/boom");
      expect(boom?.seen.map((s) => [s.status, s.is_unpredicted])).toEqual([[500, undefined]]);
      expect(boom?.errors?.[0]?.type).toBe("*errors.errorString");
      const conflict = route("/conflict");
      expect(conflict?.answers).toEqual([{ status: 200, from: "handler" }]);
      expect(conflict?.seen.map((s) => [s.status, s.is_unpredicted])).toEqual([[409, true]]);
      expect(route("/chunk/0")).toMatchObject({
        operation: "REDIRECT",
        answers: [{ status: 307, from: "redirect" }],
      });
      expect(contract?.app.answers).toContainEqual({ status: 404, from: "no-route" });
    });

    it("reads the provider graph (PV5, PV6, PV7)", async () => {
      const { modules, components } = await dt.section("providers");
      const topics = components.find((c) => c.type === "conformance.topics");
      expect(topics).toMatchObject({ kind: "controller" });
      expect(topics?.topics).toContain("echo");
      expect(modules[topics?.module ?? -1]?.is_root).toBe(true);
      const storage = components.findIndex((c) => c.type === "conformance.failedStorage");
      expect(components[storage]?.kind).toBe("provider");
      const failed = components.find((c) => c.type === "conformance.failedTopic");
      expect(failed?.fields).toEqual([{ name: "Storage", to: storage, scope: "import" }]);
    });

    it("reads the bootstrap timeline, unsettled, with its failed step (BT1, BT6, BT8)", async () => {
      const changes = inbox<SectionName>((section) => section === "bootstrap");
      const sub = await dt.onChange(changes.handler);
      try {
        let bootstrap = await dt.section("bootstrap");
        while (!bootstrap.steps.some((s) => s.kind === "failed")) {
          await changes.next("bootstrap change");
          bootstrap = await dt.section("bootstrap");
        }
        expect(bootstrap.create_us).toBeGreaterThan(0);
        expect(bootstrap.is_settled ?? false).toBe(false);
      } finally {
        await sub.unsubscribe();
      }
    });

    it("pages the cache's keys, each listed once, and holds no value in its section (CA1, CA3)", async () => {
      const keys: string[] = [];
      let cursor: number | undefined = 0;
      while (cursor !== undefined) {
        const page: CacheKeys = await dt.cacheKeys({ cursor, limit: 1 });
        keys.push(...(page.entries ?? []).map((e) => e.key));
        cursor = page.next;
      }
      expect(keys.sort()).toEqual(["greeting", "mode", "profile"]);
      const cache = await dt.section("cache");
      expect(cache).toMatchObject({ backend: "memory", entries: 3 });
      expect(JSON.stringify(cache)).not.toContain("greeting");
    });

    it("writes a cache key, and refuses a value of 8 bytes (CA6)", async () => {
      const result = await dt.cacheSet("zz-client", "info", { ttlMs: 60_000 });
      expect(result).toMatchObject({ status: "stored", size: 4 });
      const read = await dt.cacheGet("zz-client");
      expect(read).toMatchObject({ status: "found", kind: "text", value: "info" });
      expect(read.ttl_ms).toBeGreaterThan(0);
      expect((await dt.cacheDelete("zz-client")).status).toBe("deleted");
      const err = await dt.cacheSet("zz-client", "12345678").catch((e: unknown) => e);
      expect(err).toBeInstanceOf(OwlkeiError);
      expect((err as OwlkeiError).fields).toHaveProperty("value");
    });

    it("lists the declared configuration keys, and shows only a harmless value (EN1, EN5)", async () => {
      const env = await dt.section("env");
      expect(env?.keys.map((k) => [k.key, k.source, k.is_secret])).toEqual([
        ["CONFORMANCE_MODE", "load", undefined],
        ["CONFORMANCE_NAME", "load", undefined],
        ["CONFORMANCE_PASSWORD", "load", true],
        ["CONFORMANCE_URL", "load", undefined],
      ]);
      expect(await dt.envValue("CONFORMANCE_MODE")).toMatchObject({ value: "production" });
      expect(await dt.envValue("CONFORMANCE_NAME")).toEqual({
        schema: 1,
        status: "masked",
        length: 3,
      });
    });

    it("reads a throttler and the state of a client it counted (TH1, TH4)", async () => {
      await fetch(`${origin}/limited`);
      const throttler = await dt.section("throttler");
      const [item] = throttler?.items ?? [];
      expect(item).toMatchObject({
        kind: "http",
        limit: 2,
        window_ms: 3_600_000,
        backend: "memory",
      });
      expect(item?.bound).toEqual(["limitedRoutes.READ_limited"]);
      const state = await dt.throttlerKey(item?.id ?? 0, "127.0.0.1");
      expect(state.status).toBe("found");
      expect(state.remaining).toBeLessThan(2);
    });

    it("streams a request with its route pattern", async () => {
      const requests = await watch(dt, "requests", (e) => e["route"] === "/session/login");
      try {
        const response = await fetch(`${origin}/session/login`, { method: "POST" });
        expect(response.status).toBe(200);
        const e = await requests.next("requests");
        expect(e).toMatchObject({
          schema: 1,
          transport: "HTTP",
          operation: "POST",
          route: "/session/login",
          code: 200,
        });
        expect(e.seq).toBeGreaterThan(0);
        expect(typeof e["handler"]).toBe("string");
      } finally {
        await requests.stop();
      }
    });

    it("streams GET /boom on errors as an error, then a refusal with the same id", async () => {
      const errors = await watch(dt, "errors", (e) => e["route"] === "/boom");
      try {
        const response = await fetch(`${origin}/boom`);
        expect(response.status).toBe(500);
        const failure = await errors.next("errors: error");
        const refusal = await errors.next("errors: refusal");
        expect(failure).toMatchObject({ kind: "error", transport: "HTTP", code: 500 });
        expect(typeof failure["error"]).toBe("string");
        expect(refusal).toMatchObject({ kind: "refusal", id: failure["id"], code: 500 });
        expect(refusal.seq).toBeGreaterThan(failure.seq);
      } finally {
        await errors.stop();
      }
    });

    it("streams the record of GET /boom on logs, with the id of its errors event (L7)", async () => {
      const errors = await watch(dt, "errors", (e) => e["kind"] === "error");
      const logs = inbox<LogEvent>((e) => e.name === "UnhandledError");
      const sub = await dt.stream("logs", logs.handler);
      try {
        expect((await fetch(`${origin}/boom`)).status).toBe(500);
        const failure = await errors.next("errors: error");
        const record = await logs.next("logs: UnhandledError");
        expect(record).toMatchObject({
          schema: 1,
          level: "error",
          route: "/boom",
          handler: failure["handler"],
          id: failure["id"],
          trace_id: failure["trace_id"],
          fields: { error: "conformance: GET /boom fails on purpose" },
        });
        const ring = await dt.recent("logs", { after: record.seq - 1, limit: 1 });
        expect(ring.events).toEqual([record]);
        expect(ring.logger_level).toBe("info");
      } finally {
        await sub.unsubscribe();
        await errors.stop();
      }
    });

    it("runs the job tick: a jobs run event and a snapshot change", async () => {
      const jobs = await watch(dt, "jobs", (e) => e["kind"] === "run" && e["name"] === "tick");
      const changes = inbox<[SectionName, unknown]>(([section]) => section === "jobs");
      const sub = await dt.onChange((section, value) => {
        changes.handler([section, value]);
      });
      try {
        const run = await dt.runJob("tick");
        expect(run.status).toBe("started");
        const e = await jobs.next("jobs");
        expect(e).toMatchObject({ trigger: "devtool", result: "ok", id: run.run_id });
        const [, value] = await changes.next("snapshot change");
        expect(value).toMatchObject({ items: [{ name: "tick" }] });
      } finally {
        await sub.unsubscribe();
        await jobs.stop();
      }
    });

    it("runs GET /conflict: the answer, and its requests event (RH6, RH7)", async () => {
      const result = await dt.run({ method: "GET", path: "/conflict" });
      expect(result).toMatchObject({ end: "complete", code: 409 });
      expect(result.headers).toContain(`X-Request-Id: ${result.id ?? ""}`);
      const body: unknown = JSON.parse(new TextDecoder().decode(result.body));
      expect(body).toMatchObject({ code: 409, message: "Conflict" });
      expect(result.trace).toMatchObject({ id: result.id, route: "/conflict", code: 409 });
    });

    it("runs GET /large: the chunks of its body joined (RB2)", async () => {
      const result = await dt.run({ method: "GET", path: "/large" });
      expect(result).toMatchObject({ end: "complete", code: 200, body_size: 40_000 });
      expect(new TextDecoder().decode(result.body)).toBe("0123456789".repeat(4000));
    });

    it("runs POST /session/login with a body, and answers a run the app refuses (RH2)", async () => {
      const result = await dt.run({ method: "POST", path: "/session/login", body: "" });
      expect(result.code).toBe(200);
      const err = await dt
        .run({ method: "GET", path: "/", headers: ["Host: zz"] })
        .catch((e: unknown) => e);
      expect(err).toBeInstanceOf(OwlkeiError);
      expect((err as OwlkeiError).fields).toMatchObject({ headers: { rule: "reserved" } });
    });

    it("echoes through a Client on a console session, which ends with it (RC)", async () => {
      const connections = await watch(dt, "connections", () => true);
      const client = new Client("ws://console", {
        WebSocket: dt.consoleSocket(),
        heartbeatMs: false,
      });
      try {
        await client.subscribe("echo", () => undefined);
        await expect(client.publish("echo", { text: "é" })).resolves.toEqual({ text: "é" });
        await client.subscribe("binary", () => undefined);
        const reply = await client.publish("binary", new Uint8Array([0, 255]));
        expect([...new Uint8Array(reply as ArrayBuffer)]).toEqual([0, 255]);
        const opened = await connections.next("connections: open");
        client.close();
        const closed = await connections.next("connections: close");
        expect(closed).toMatchObject({
          kind: "close",
          connection: opened["connection"],
          code: 1000,
        });
      } finally {
        client.close();
        await connections.stop();
      }
    });

    it("refuses a console session from an Origin the app does not allow (RC2)", async () => {
      const ConsoleSocket = dt.consoleSocket({ headers: ["Origin: https://zz.example"] });
      const socket = new ConsoleSocket("ws://console", "owlkei.v1");
      const reason = await new Promise((resolve) => {
        socket.onerror = resolve;
      });
      expect(reason).toMatchObject({ status: "refused", code: 403 });
    });

    it("streams a connection to /ws as open, then close", async () => {
      let opened: string | undefined;
      const connections = await watch(dt, "connections", (e) => {
        if (e["kind"] === "open" && opened === undefined) {
          opened = String(e["connection"]);
          return true;
        }
        return e["kind"] === "close" && e["connection"] === opened;
      });
      const ws = new Client(origin.replace(/^http/, "ws") + "/ws", {
        reconnect: false,
        heartbeatMs: false,
      });
      try {
        await ws.ping();
        const opened = await connections.next("connections: open");
        expect(opened).toMatchObject({ kind: "open" });
        expect(typeof opened["connection"]).toBe("string");
        ws.close();
        const closed = await connections.next("connections: close");
        expect(closed).toMatchObject({ kind: "close", connection: opened["connection"] });
      } finally {
        ws.close();
        await connections.stop();
      }
    });

    it("counts a request: an onMetrics event within 15 s, then the window and the route table (F4)", async () => {
      const ticks = inbox<MetricsPoint>(() => true);
      const sub = await dt.onMetrics(ticks.handler);
      try {
        const response = await fetch(`${origin}/session/login`, { method: "POST" });
        expect(response.status).toBe(200);
        const point = await ticks.next("metrics event", 15_000);
        expect(typeof point.http["2xx"]).toBe("number");
        expect(typeof point.http["4xx"]).toBe("number");
        expect(typeof point.http.sum_us).toBe("number");
        const series = await dt.metrics("5m");
        expect(series.at_s.length).toBeGreaterThanOrEqual(1);
        expect(series.http["2xx"]).toHaveLength(series.at_s.length);
        const table = await dt.routeMetrics("5m");
        expect(table.routes.some((r) => r.route === "/session/login")).toBe(true);
      } finally {
        await sub.unsubscribe();
      }
    }, 30_000);

    it("reads the ring of a stream with recent", async () => {
      const got = inbox<StreamEvent>(() => true);
      const sub = await dt.stream("requests", got.handler, { recent: 5 });
      try {
        const first = await got.next("recent requests");
        expect(first.seq).toBeGreaterThan(0);
        const r = await dt.recent("requests", { limit: 1 });
        expect(r.first).toBeGreaterThan(0);
        expect(r.events).toHaveLength(1);
      } finally {
        await sub.unsubscribe();
      }
    });
  },
);
