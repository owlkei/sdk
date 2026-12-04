import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { OwlkeiError, connect, type Devtools, type RunResult } from "../../src/devtools/index.js";
import { Client, type WebSocketLike } from "../../src/ws/index.js";
import { FakeSocket, settle } from "../ws/fake.js";
import { DevtoolsSocket, type Answer, type Server } from "./fake.js";

const TOKEN = "okd1_" + "Zk3".repeat(14) + "x";
const SESSION = "5f2c9a0d11e4b7a3";
const closers: { close(): void }[] = [];

async function drain(): Promise<void> {
  for (let i = 0; i < 20; i++) await settle();
}

function open(server: Server): { dt: Devtools; socket: DevtoolsSocket } {
  DevtoolsSocket.server = server;
  const dt = connect({ token: TOKEN, WebSocket: DevtoolsSocket, heartbeatMs: false });
  closers.push(dt);
  const socket = DevtoolsSocket.current();
  socket.open();
  return { dt, socket };
}

const record = (data: unknown): Record<string, unknown> => data as Record<string, unknown>;
const base64 = (text: string): string => Buffer.from(text).toString("base64");
const text = (body: Uint8Array): string => Buffer.from(body).toString();

beforeEach(() => {
  FakeSocket.reset();
  vi.useFakeTimers();
});

afterEach(() => {
  for (const c of closers.splice(0)) c.close();
  vi.useRealTimers();
});

describe("run", () => {
  const ended = (extra: Record<string, unknown> = {}): Answer => ({
    reply: { schema: 1, end: "complete", code: 200, duration_us: 5, ...extra },
  });

  it("sends the request with its wire names and returns the reply with its body decoded (RH2, RH6)", async () => {
    const { dt, socket } = open(() =>
      ended({ headers: ["Content-Type: text/plain"], body: base64("hé"), body_size: 3, id: "a" }),
    );
    const result = await dt.run({
      method: "POST",
      path: "/notes",
      query: "a=1",
      host: "shop.test",
      headers: ["Accept: */*"],
      body: "",
      timeoutMs: 500,
    });
    expect(socket.published()[0]?.["data"]).toEqual({
      method: "POST",
      path: "/notes",
      query: "a=1",
      host: "shop.test",
      headers: ["Accept: */*"],
      body: "",
      timeout_ms: 500,
    });
    expect(result).toMatchObject({ end: "complete", code: 200, body_size: 3, id: "a" });
    expect(text(result.body)).toBe("hé");
    expect(socket.sentJSON()[0]).toMatchObject({ type: "subscribe", topic: "run-request" });
  });

  it("returns an empty body for a run without an answer (RH5)", async () => {
    const { dt, socket } = open(() => ({ reply: { schema: 1, end: "timeout", duration_us: 9 } }));
    const result = await dt.run({ method: "GET", path: "/" });
    expect(result.end).toBe("timeout");
    expect(result.code).toBeUndefined();
    expect(result.body).toEqual(new Uint8Array());
    expect(socket.published()[0]?.["data"]).toEqual({ method: "GET", path: "/" });
  });

  it("sends bytes, and text whose JSON escape would not fit, as body_base64", async () => {
    const { dt, socket } = open(() => ended());
    await dt.run({ method: "PUT", path: "/", body: new Uint8Array([0, 255]) });
    const control = "\u0001".repeat(20_000);
    await dt.run({ method: "PUT", path: "/", body: control });
    const [bytes, escaped] = socket.published().map((m) => m["data"]);
    expect(bytes).toEqual({ method: "PUT", path: "/", body_base64: "AP8=" });
    expect(escaped).toEqual({ method: "PUT", path: "/", body_base64: base64(control) });
  });

  it("refuses a message over 65,536 bytes before sending it", async () => {
    const { dt, socket } = open(() => ended());
    const run = dt.run({ method: "POST", path: "/", body: "a".repeat(70_000) });
    await expect(run).rejects.toThrow(TypeError);
    expect(socket.published()).toEqual([]);
  });

  it("joins the chunks of a long body (RB2)", async () => {
    const whole = "0123456789";
    const { dt, socket } = open((_, data) => {
      const at = record(data)["offset"];
      if (at === undefined) return ended({ body: base64("0123"), body_size: 10, body_id: 7 });
      const from = Number(at);
      const body = base64(whole.slice(from, from + 4));
      return { reply: { schema: 1, body_id: 7, body_size: 10, offset: from, body } };
    });
    const result = await dt.run({ method: "GET", path: "/large" });
    expect(text(result.body)).toBe(whole);
    expect(result.end).toBe("complete");
    expect(
      socket
        .published()
        .slice(1)
        .map((m) => m["data"]),
    ).toEqual([
      { body_id: 7, offset: 4 },
      { body_id: 7, offset: 8 },
    ]);
  });

  it("rejects when the body is gone while joining, and runs nothing again", async () => {
    const { dt, socket } = open((_, data) =>
      "offset" in record(data)
        ? { error: 409 }
        : ended({ body: base64("0123"), body_size: 10, body_id: 7 }),
    );
    const err = await dt.run({ method: "POST", path: "/" }).catch((e: unknown) => e);
    expect(err).toBeInstanceOf(OwlkeiError);
    expect(err).toMatchObject({ code: 409 });
    expect(socket.published()).toHaveLength(2);
  });

  it("rejects an empty chunk instead of asking forever", async () => {
    const { dt } = open((_, data) =>
      "offset" in record(data)
        ? { reply: { schema: 1, body_id: 7, body_size: 10, offset: 4 } }
        : ended({ body: base64("0123"), body_size: 10, body_id: 7 }),
    );
    await expect(dt.run({ method: "GET", path: "/" })).rejects.toThrow("malformed");
  });

  it("keeps the runs and section reads of one connection apart (RB1)", async () => {
    const order: string[] = [];
    const { dt } = open((topic, data) => {
      const d = record(data);
      if (topic === "snapshot") {
        order.push("section");
        return { reply: { schema: 1, section: "jobs", id: 8, size: 4, offset: 0, text: "null" } };
      }
      order.push("offset" in d ? "chunk" : String(d["path"]));
      return "offset" in d
        ? { reply: { schema: 1, body_id: 7, body_size: 8, offset: 4, body: base64("4567") } }
        : ended({ body: base64("0123"), body_size: 8, body_id: 7 });
    });
    await Promise.all([
      dt.run({ method: "GET", path: "/a" }),
      dt.section("jobs"),
      dt.run({ method: "GET", path: "/b" }),
    ]);
    expect(order).toHaveLength(5);
    expect(order[order.indexOf("/a") + 1]).toBe("chunk");
    expect(order[order.indexOf("/b") + 1]).toBe("chunk");
  });

  it("waits for a run as long as the app may take", async () => {
    const { dt, socket } = open(() => undefined);
    let result: RunResult | undefined;
    void dt.run({ method: "GET", path: "/", timeoutMs: 30_000 }).then((r) => (result = r));
    await vi.advanceTimersByTimeAsync(30_000);
    const id = socket.published()[0]?.["id"];
    socket.receiveJSON({ type: "reply", id, data: { schema: 1, end: "timeout" } });
    await drain();
    expect(result?.end).toBe("timeout");
  });
});

describe("consoleSocket", () => {
  const opened: Answer = {
    reply: { schema: 1, status: "open", session: SESSION, connection: "9f86d081884c7d65" },
  };
  const frame = (data: string, extra: Record<string, unknown> = {}): Record<string, unknown> => ({
    schema: 1,
    session: SESSION,
    kind: "frame",
    frame: "text",
    size: data.length,
    data: base64(data),
    ...extra,
  });

  const serve: Server = (_, data) => {
    const op = record(data)["op"];
    if (op === "open") return opened;
    return { reply: { schema: 1, status: op === "send" ? "sent" : "closed" } };
  };

  interface Log {
    readonly socket: WebSocketLike;
    readonly events: unknown[];
  }

  function raw(dt: Devtools): Log {
    const socket = new (dt.consoleSocket())("ws://ignored", "owlkei.v1");
    const events: unknown[] = [];
    socket.onopen = () => events.push("open");
    socket.onmessage = (e) => events.push(e.data);
    socket.onerror = (e) => events.push(["error", e]);
    socket.onclose = (e) => events.push(["close", e.code]);
    return { socket, events };
  }

  it("is a full owlkei.v1 transport for a Client (RC2, RC3, RC6)", async () => {
    const { dt, socket } = open((topic, data) => {
      const d = record(data);
      if (d["op"] === "send") {
        const sent = JSON.parse(String(d["text"])) as Record<string, unknown>;
        const answer =
          sent["type"] === "publish"
            ? { type: "reply", id: sent["id"], data: sent["data"] }
            : { type: "ack", id: sent["id"] };
        queueMicrotask(() => {
          socket.event(topic, frame(JSON.stringify(answer)));
        });
      }
      return serve(topic, data);
    });
    const WebSocket = dt.consoleSocket({ host: "shop.test", headers: ["Cookie: a=b"] });
    const client = new Client("ws://shop.test/ws", { WebSocket, heartbeatMs: false });
    closers.push(client);
    await client.subscribe("echo", () => undefined);
    await expect(client.publish("echo", { text: "é" })).resolves.toEqual({ text: "é" });
    expect(socket.published()[0]?.["data"]).toEqual({
      op: "open",
      host: "shop.test",
      headers: ["Cookie: a=b"],
    });
    client.close();
    await drain();
    expect(socket.published().at(-1)?.["data"]).toEqual({ op: "close", session: SESSION });
  });

  it("delivers the frames of its own session, also those that came before the open reply", async () => {
    const { dt, socket } = open((topic, data) => {
      if (record(data)["op"] === "open") {
        socket.event(topic, frame("early"));
        socket.event(topic, frame("other", { session: "0000000000000000" }));
      }
      return serve(topic, data);
    });
    const { events } = raw(dt);
    await drain();
    socket.event("console", frame("later"));
    socket.event("console", frame("other", { session: "0000000000000000" }));
    socket.event("console", frame("bin", { frame: "binary" }));
    expect(events.slice(0, 3)).toEqual(["open", "early", "later"]);
    expect(events).toHaveLength(4);
    expect(events[3]).toBeInstanceOf(ArrayBuffer);
    expect(text(new Uint8Array(events[3] as ArrayBuffer))).toBe("bin");
  });

  it("sends binary frames as base64", async () => {
    const { dt, socket } = open(serve);
    const { socket: session } = raw(dt);
    await drain();
    session.send(new Uint8Array([0, 255]));
    await drain();
    expect(socket.published().at(-1)?.["data"]).toEqual({
      op: "send",
      session: SESSION,
      binary: "AP8=",
    });
  });

  it("hands a cut frame to onerror, never to onmessage", async () => {
    const { dt, socket } = open(serve);
    const { events } = raw(dt);
    await drain();
    const cut = frame("a", { size: 20_000, is_cut: true });
    socket.event("console", cut);
    expect(events).toEqual(["open", ["error", cut]]);
  });

  it("refuses a frame whose message is over 65,536 bytes without sending it", async () => {
    const { dt, socket } = open(serve);
    const { socket: session, events } = raw(dt);
    await drain();
    session.send('"'.repeat(32_768));
    await drain();
    expect(socket.published()).toHaveLength(1);
    expect(events[1]).toEqual(["error", expect.any(TypeError)]);
  });

  it.each([{ status: "refused", code: 403, id: "9f86d081884c7d65" }, { status: "unavailable" }])(
    "reports $status to onerror, then closes with 1006 (RC2)",
    async (refusal) => {
      const { dt } = open(() => ({ reply: { schema: 1, ...refusal } }));
      const { socket, events } = raw(dt);
      await drain();
      expect(events).toEqual([
        ["error", { schema: 1, ...refusal }],
        ["close", 1006],
      ]);
      expect(socket.readyState).toBe(3);
    },
  );

  it("closes with the app's code, once (RC6)", async () => {
    const { dt, socket } = open(serve);
    const { events } = raw(dt);
    await drain();
    const close = { schema: 1, session: SESSION, kind: "close", code: 1008 };
    socket.event("console", close);
    socket.event("console", close);
    expect(events).toEqual(["open", ["close", 1008]]);
  });

  it("closes with 1006 when the devtools connection is lost, 1000 when it was closed (RC5)", async () => {
    const { dt, socket } = open(serve);
    const lost = raw(dt);
    await drain();
    socket.drop(1001);
    expect(lost.events).toEqual(["open", ["close", 1006]]);
    const closed = raw(dt);
    dt.close();
    expect(closed.events).toEqual([["close", 1000]]);
    const late = raw(dt);
    await drain();
    expect(late.events.at(-1)).toEqual(["close", 1000]);
  });

  it("closes the session of a socket closed while it was opening", async () => {
    const { dt, socket } = open(serve);
    await dt.client.subscribe("console", () => undefined);
    const { socket: session, events } = raw(dt);
    await settle();
    session.close();
    await drain();
    expect(events).toEqual([["close", 1006]]);
    const ops = socket.published().map((m) => record(m["data"])["op"]);
    expect(ops.filter((op) => op === "open").length).toBe(
      ops.filter((op) => op === "close").length,
    );
  });
});
