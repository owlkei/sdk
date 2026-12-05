import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import {
  OwlkeiError,
  connect,
  type CacheSection,
  type Devtools,
  type EnvSection,
  type ThrottlerSection,
} from "../../src/devtools/index.js";
import { FakeSocket } from "../ws/fake.js";
import { DevtoolsSocket, type Answer, type Server } from "./fake.js";

const TOKEN = "okd1_" + "Zk3".repeat(14) + "x";
const opened: Devtools[] = [];

function open(server: Server): { dt: Devtools; socket: DevtoolsSocket } {
  DevtoolsSocket.server = server;
  const dt = connect({ token: TOKEN, WebSocket: DevtoolsSocket, heartbeatMs: false });
  opened.push(dt);
  const socket = DevtoolsSocket.current();
  socket.open();
  return { dt, socket };
}

const answer = (data: Record<string, unknown>): Answer => ({ reply: { schema: 1, ...data } });

const sent = (socket: DevtoolsSocket): unknown[] =>
  socket.published().map((m) => [m["topic"], m["data"]]);

function section(name: string, value: unknown): Server {
  const text = JSON.stringify(value);
  return () => answer({ section: name, id: 1, size: text.length, offset: 0, text });
}

beforeEach(() => {
  FakeSocket.reset();
  vi.useFakeTimers();
});

afterEach(() => {
  for (const dt of opened.splice(0)) dt.close();
  vi.useRealTimers();
});

describe("the inspector sections", () => {
  it("reads cache, typed (CA1)", async () => {
    const value = { backend: "memory", type: "*memorycache.MemoryCache", entries: 0, shards: 64 };
    const { dt } = open(section("cache", value));
    const cache: CacheSection | null = await dt.section("cache");
    expect(cache).toEqual(value);
    expect(cache?.entries).toBe(0);
  });

  it("reads env, typed (EN1)", async () => {
    const bound = [{ struct: "main.Settings", field: "Port", type: "int" }];
    const value = { keys: [{ key: "PORT", source: "process", type: "string", bound }] };
    const { dt } = open(section("env", value));
    const env: EnvSection | null = await dt.section("env");
    expect(env).toEqual(value);
    expect(env?.keys[0]?.bound?.[0]?.field).toBe("Port");
  });

  it("reads throttler, typed, and null without one (TH1)", async () => {
    const item = {
      id: 1,
      kind: "http",
      strategy: "fixed-window",
      limit: 2,
      allowed: 0,
      refused: 0,
    };
    const { dt } = open(section("throttler", { items: [item] }));
    const throttler: ThrottlerSection | null = await dt.section("throttler");
    expect(throttler?.items).toEqual([item]);
    DevtoolsSocket.server = section("throttler", null);
    expect(await dt.section("throttler")).toBeNull();
  });
});

describe("the cache", () => {
  it("reads one page of keys, and the next from its cursor (CA2, CA3)", async () => {
    const page = { status: "page", entries: [{ key: "user:42", size: 381 }], next: 73014444032 };
    const { dt, socket } = open(() => answer(page));
    const first = await dt.cacheKeys();
    expect(first).toEqual({ schema: 1, ...page });
    await dt.cacheKeys({ cursor: first.next ?? 0, limit: 10, prefix: "user:" });
    expect(sent(socket)).toEqual([
      ["cache", { op: "keys" }],
      ["cache", { op: "keys", cursor: 73014444032, limit: 10, prefix: "user:" }],
    ]);
    expect(socket.sentJSON()[0]).toMatchObject({ type: "subscribe", topic: "cache" });
  });

  it("reads, writes and deletes a key (CA5, CA6, CA7)", async () => {
    const found = { status: "found", size: 35, kind: "json", value: "{}", masked: 1 };
    const { dt, socket } = open((_, data) => {
      const { op } = data as { op: string };
      if (op === "get") return answer(found);
      return answer(op === "set" ? { status: "stored", size: 5 } : { status: "deleted" });
    });
    await expect(dt.cacheGet("profile")).resolves.toEqual({ schema: 1, ...found });
    await expect(dt.cacheSet("mode", "debug")).resolves.toMatchObject({ status: "stored" });
    await dt.cacheSet("mode", "", { ttlMs: 500 });
    await expect(dt.cacheDelete("mode")).resolves.toEqual({ schema: 1, status: "deleted" });
    expect(sent(socket)).toEqual([
      ["cache", { op: "get", key: "profile" }],
      ["cache", { op: "set", key: "mode", value: "debug" }],
      ["cache", { op: "set", key: "mode", value: "", ttl_ms: 500 }],
      ["cache", { op: "delete", key: "mode" }],
    ]);
  });

  it("returns a refused write as a status, and rejects the server's error (AC2)", async () => {
    const { dt } = open(() => answer({ status: "failed", reason: "full" }));
    const result = await dt.cacheSet("mode", "debug");
    expect(result).toEqual({ schema: 1, status: "failed", reason: "full" });
    DevtoolsSocket.server = () => ({ error: 429 });
    const err = await dt.cacheDelete("mode").catch((e: unknown) => e);
    expect(err).toBeInstanceOf(OwlkeiError);
    expect(err).toMatchObject({ code: 429 });
  });

  it("refuses a message over 65,536 bytes before sending it", async () => {
    const { dt, socket } = open(() => answer({ status: "stored" }));
    await expect(dt.cacheSet("mode", "a".repeat(70_000))).rejects.toThrow(TypeError);
    expect(socket.published()).toEqual([]);
  });

  it("rejects a malformed reply", async () => {
    const { dt } = open(() => answer({}));
    await expect(dt.cacheGet("mode")).rejects.toThrow("malformed");
  });
});

describe("the configuration and the throttlers", () => {
  it("reads one configuration value (EN5)", async () => {
    const { dt, socket } = open(() => answer({ status: "masked", length: 43 }));
    const value = await dt.envValue("DATABASE_URL");
    expect(value).toEqual({ schema: 1, status: "masked", length: 43 });
    expect(sent(socket)).toEqual([["env", { key: "DATABASE_URL" }]]);
  });

  it("reads the state of one client (TH3, TH4)", async () => {
    const state = { status: "found", remaining: 0, reset_s: 1795940600 };
    const { dt, socket } = open(() => answer(state));
    await expect(dt.throttlerKey(1, "192.0.2.1")).resolves.toEqual({ schema: 1, ...state });
    expect(sent(socket)).toEqual([["throttler", { id: 1, key: "192.0.2.1" }]]);
  });
});
