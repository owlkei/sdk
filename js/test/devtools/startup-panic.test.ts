import { readFileSync, readdirSync } from "node:fs";
import { join } from "node:path";
import { describe, expect, it } from "vitest";

import { parseStartupPanic } from "../../src/devtools/index.js";

interface Vector {
  readonly output: string;
  readonly category: string | null;
  readonly detail: string;
}

const dir = new URL("../../../spec/devtools/v1/panics/", import.meta.url).pathname;
const read = (name: string): unknown => JSON.parse(readFileSync(join(dir, name), "utf8"));
const vectors = readdirSync(dir)
  .filter((name) => name !== "categories.json" && name !== "panic.schema.json")
  .map((name) => [name, read(name) as Vector] as const);

describe("parseStartupPanic", () => {
  it("has every vector", () => {
    expect(vectors.length).toBeGreaterThanOrEqual(13);
  });

  it.each(vectors)("%s", (_, { output, category, detail }) => {
    expect(parseStartupPanic(output)).toEqual(category === null ? null : { category, detail });
  });

  it.each(read("categories.json") as string[])("reads the category %s (PF2)", (category) => {
    const want = { category, detail: "x: y" };
    expect(parseStartupPanic(`panic: ${category}: x: y\n\ngoroutine 1 [running]:\n`)).toEqual(want);
    expect(parseStartupPanic(`${category}: x: y`)).toEqual(want);
  });

  it.each([
    "invalid Thing: x",
    "invalid a1: x",
    "invalid abcdefghijklmnopq: x",
    "invalid a b c: x",
    "invalid : x",
    "invalid module:x",
    "invalid module: ",
    "Route conflict: x",
    "",
  ])("returns null for %j (PF1, PF2)", (text) => {
    expect(parseStartupPanic(text)).toBeNull();
    expect(parseStartupPanic(`panic: ${text}\n\ngoroutine 1 [running]:\n`)).toBeNull();
  });

  it("removes carriage returns and any SGR sequence, and keeps other escapes (PF3)", () => {
    expect(
      parseStartupPanic("panic: \x1b[1;31minvalid app: \x1b[2Kx\x1b[0m\r\n\r\ngoroutine 1:\r\n"),
    ).toEqual({ category: "invalid app", detail: "\x1b[2Kx" });
  });

  it("does not read a bare line when a panic line exists (PF5)", () => {
    expect(parseStartupPanic("panic: boom\n\ninvalid app: x\n")).toBeNull();
  });

  it("is linear in its input", () => {
    const n = 200_000;
    const hostile = [
      "\x1b[".repeat(n),
      "\x1b[" + "1;".repeat(n),
      "panic: a\n\t".repeat(n),
      "panic: " + " [recovered]".repeat(n),
      "invalid ".repeat(n),
      "invalid a: \n ".repeat(n),
      "invalid app: " + "x\n ".repeat(n),
    ];
    const start = performance.now();
    for (const output of hostile) parseStartupPanic(output);
    expect(performance.now() - start).toBeLessThan(5000);
  });
});
