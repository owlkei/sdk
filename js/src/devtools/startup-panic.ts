const PANIC = "panic: ";
const SEPARATOR = ": ";
const SGR = "\x1b[";
const CATEGORY =
  /^(?:dependency injection|[a-z]{1,16} conflict|invalid [a-z]{1,16}(?: [a-z]{1,16})?)$/;
const RECOVERED = [" [recovered, repanicked]", " [recovered]"];

/** Why an app did not start (spec PF1): `invalid module` and what is wrong, over several lines. */
export interface StartupPanic {
  readonly category: string;
  readonly detail: string;
}

/**
 * Reads the startup panic in what an app printed on its terminal (spec PF1-PF5); `null` when there
 * is none, such as for a panic of the application's own code. `detail` can hold the application's
 * own text: show it as text, never as markup.
 */
export function parseStartupPanic(output: string): StartupPanic | null {
  const lines = withoutColor(output).split("\n");
  const start = lines.findIndex((line) => line.startsWith(PANIC));
  if (start >= 0) return split(lastPanic(lines, start));
  const bare = lines.findIndex((line) => split(line) !== null);
  if (bare < 0) return null;
  let end = bare + 1;
  while (/^[ \t]/.test(lines[end] ?? "")) end++;
  return split(lines.slice(bare, end).join("\n"));
}

function withoutColor(output: string): string {
  const [head = "", ...rest] = output.split(SGR);
  const parts = rest.map((part) => {
    const end = part.search(/[^0-9;]/);
    return part[end] === "m" ? part.slice(end + 1) : SGR + part;
  });
  return [head, ...parts].join("").replaceAll("\r", "");
}

function lastPanic(lines: readonly string[], start: number): string {
  const empty = lines.indexOf("", start);
  const block = lines
    .slice(start, empty < 0 ? undefined : empty)
    .map((line) => (line.startsWith("\t") ? line.slice(1) : line));
  const last = block.findLastIndex((line) => line.startsWith(PANIC));
  const text = block.slice(last).join("\n").slice(PANIC.length);
  const suffix = RECOVERED.find((s) => text.endsWith(s)) ?? "";
  return text.slice(0, text.length - suffix.length);
}

function split(text: string): StartupPanic | null {
  const at = text.indexOf(SEPARATOR);
  const category = text.slice(0, Math.max(at, 0));
  const detail = text.slice(at + SEPARATOR.length);
  return detail !== "" && CATEGORY.test(category) ? { category, detail } : null;
}
