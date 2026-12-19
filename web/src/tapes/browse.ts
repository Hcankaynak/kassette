import type { MessageFilter } from "../api";

// ---------------------------------------------------------------- selection

// Ranges are sorted, non-overlapping, non-adjacent inclusive [from, to] pairs.
export type Ranges = [number, number][];

export function normalize(rs: Ranges): Ranges {
  const sorted = rs.map((r) => [Math.min(r[0], r[1]), Math.max(r[0], r[1])] as [number, number]).sort((a, b) => a[0] - b[0]);
  const out: Ranges = [];
  for (const r of sorted) {
    const last = out[out.length - 1];
    if (last && r[0] <= last[1] + 1) last[1] = Math.max(last[1], r[1]);
    else out.push([r[0], r[1]]);
  }
  return out;
}

export function contains(rs: Ranges, seq: number): boolean {
  let lo = 0;
  let hi = rs.length - 1;
  while (lo <= hi) {
    const mid = (lo + hi) >> 1;
    if (seq < rs[mid][0]) hi = mid - 1;
    else if (seq > rs[mid][1]) lo = mid + 1;
    else return true;
  }
  return false;
}

export function add(rs: Ranges, from: number, to = from): Ranges {
  return normalize([...rs, [from, to]]);
}

export function remove(rs: Ranges, seq: number): Ranges {
  const out: Ranges = [];
  for (const [a, b] of rs) {
    if (seq < a || seq > b) out.push([a, b]);
    else {
      if (a < seq) out.push([a, seq - 1]);
      if (seq < b) out.push([seq + 1, b]);
    }
  }
  return out;
}

export function toggle(rs: Ranges, seq: number): Ranges {
  return contains(rs, seq) ? remove(rs, seq) : add(rs, seq);
}

export function size(rs: Ranges): number {
  return rs.reduce((n, [a, b]) => n + b - a + 1, 0);
}

// selectRange adds every *visible* seq between anchor and seq (inclusive):
// with a filter active, hidden messages in between are not selected.
export function selectRange(rs: Ranges, visible: number[], anchor: number, seq: number): Ranges {
  const lo = Math.min(anchor, seq);
  const hi = Math.max(anchor, seq);
  const picked: Ranges = [];
  for (const s of visible) if (s >= lo && s <= hi) picked.push([s, s]);
  return normalize([...rs, ...picked]);
}

// ---------------------------------------------------------------- filter form

export interface FilterForm {
  topics: string[];
  partition: string;
  key: string;
  keyMode: "exact" | "prefix" | "contains";
  from: string; // datetime-local
  to: string;
  text: string;
  jsonpath: string;
  jsonEq: string;
  jsonEqOn: boolean;
}

export const emptyFilter: FilterForm = {
  topics: [],
  partition: "",
  key: "",
  keyMode: "exact",
  from: "",
  to: "",
  text: "",
  jsonpath: "",
  jsonEq: "",
  jsonEqOn: false,
};

export function toFilter(f: FilterForm): MessageFilter {
  const out: MessageFilter = {};
  if (f.topics.length) out.topics = f.topics;
  if (f.partition.trim() !== "" && /^\d+$/.test(f.partition.trim())) out.partition = Number(f.partition);
  if (f.key) {
    out.key = f.key;
    out.key_mode = f.keyMode;
  }
  const from = f.from ? new Date(f.from).getTime() : NaN;
  const to = f.to ? new Date(f.to).getTime() : NaN;
  if (!isNaN(from)) out.from_ms = from;
  if (!isNaN(to)) out.to_ms = to;
  if (f.text) out.text = f.text;
  if (f.jsonpath.trim()) {
    out.jsonpath = f.jsonpath.trim();
    if (f.jsonEqOn) out.jsonpath_eq = f.jsonEq;
  }
  return out;
}

export function isEmptyFilter(f: MessageFilter): boolean {
  return Object.keys(f).length === 0;
}

// describeFilter gives a short human summary for mixtape parts.
export function describeFilter(f: MessageFilter): string {
  const parts: string[] = [];
  if (f.seqs?.length) {
    const n = size(f.seqs);
    parts.push(`${n.toLocaleString()} selected message${n === 1 ? "" : "s"}`);
  }
  if (f.topics?.length) parts.push(`topic ${f.topics.join(", ")}`);
  if (f.partition !== undefined) parts.push(`partition ${f.partition}`);
  if (f.key) parts.push(`key ${f.key_mode && f.key_mode !== "exact" ? f.key_mode + " " : ""}"${f.key}"`);
  if (f.from_ms) parts.push(`from ${new Date(f.from_ms).toLocaleString()}`);
  if (f.to_ms) parts.push(`before ${new Date(f.to_ms).toLocaleString()}`);
  if (f.text) parts.push(`value contains "${f.text}"`);
  if (f.jsonpath) parts.push(f.jsonpath_eq !== undefined ? `${f.jsonpath} = ${f.jsonpath_eq}` : `has ${f.jsonpath}`);
  return parts.length ? parts.join(" · ") : "all messages";
}

// ---------------------------------------------------------------- bytes

export function b64ToBytes(b64: string | null): Uint8Array | null {
  if (b64 === null) return null;
  const bin = atob(b64);
  const out = new Uint8Array(bin.length);
  for (let i = 0; i < bin.length; i++) out[i] = bin.charCodeAt(i);
  return out;
}

export function bytesToB64(b: Uint8Array | null): string | null {
  if (b === null) return null;
  let s = "";
  for (let i = 0; i < b.length; i += 0x8000) s += String.fromCharCode(...b.subarray(i, i + 0x8000));
  return btoa(s);
}

export function utf8(b: Uint8Array): { text: string; valid: boolean } {
  try {
    return { text: new TextDecoder("utf-8", { fatal: true }).decode(b), valid: true };
  } catch {
    return { text: new TextDecoder("utf-8").decode(b), valid: false };
  }
}

export function textToBytes(s: string): Uint8Array {
  return new TextEncoder().encode(s);
}

export function isJSON(text: string): boolean {
  if (!text.trim()) return false;
  try {
    JSON.parse(text);
    return true;
  } catch {
    return false;
  }
}

// reformatJSON re-indents valid JSON text without parsing values, so numbers
// keep their exact digits (JSON.parse would round integers above 2^53).
// indent 0 gives the compact form.
export function reformatJSON(text: string, indent: number): string {
  let out = "";
  let depth = 0;
  let inStr = false;
  let esc = false;
  const nl = () => (indent ? "\n" + " ".repeat(depth * indent) : "");
  for (let i = 0; i < text.length; i++) {
    const c = text[i];
    if (inStr) {
      out += c;
      if (esc) esc = false;
      else if (c === "\\") esc = true;
      else if (c === '"') inStr = false;
      continue;
    }
    switch (c) {
      case " ":
      case "\t":
      case "\n":
      case "\r":
        break;
      case '"':
        inStr = true;
        out += c;
        break;
      case "{":
      case "[": {
        // keep empty containers on one line
        let j = i + 1;
        while (j < text.length && " \t\n\r".includes(text[j])) j++;
        if (text[j] === (c === "{" ? "}" : "]")) {
          out += c + text[j];
          i = j;
          break;
        }
        depth++;
        out += c + nl();
        break;
      }
      case "}":
      case "]":
        depth--;
        out += nl() + c;
        break;
      case ",":
        out += "," + nl();
        break;
      case ":":
        out += indent ? ": " : ":";
        break;
      default:
        out += c;
    }
  }
  return out;
}

// prettyJSON returns indented JSON or null when b is not JSON.
export function prettyJSON(b: Uint8Array): string | null {
  const { text, valid } = utf8(b);
  if (!valid || !isJSON(text)) return null;
  return reformatJSON(text, 2);
}

// hexDump renders 16 bytes per line: offset, hex, ASCII.
export function hexDump(b: Uint8Array, max = 64 * 1024): string {
  const lines: string[] = [];
  const n = Math.min(b.length, max);
  for (let off = 0; off < n; off += 16) {
    const row = b.subarray(off, Math.min(off + 16, n));
    const hex = Array.from(row, (x) => x.toString(16).padStart(2, "0")).join(" ");
    const ascii = Array.from(row, (x) => (x >= 0x20 && x < 0x7f ? String.fromCharCode(x) : ".")).join("");
    lines.push(`${off.toString(16).padStart(8, "0")}  ${hex.padEnd(47)}  ${ascii}`);
  }
  if (b.length > n) lines.push(`… ${(b.length - n).toLocaleString()} more bytes`);
  return lines.join("\n");
}

// parseHex accepts hex with optional whitespace; returns null when invalid.
export function parseHex(s: string): Uint8Array | null {
  const clean = s.replace(/\s+/g, "");
  if (clean.length % 2 !== 0 || /[^0-9a-fA-F]/.test(clean)) return null;
  const out = new Uint8Array(clean.length / 2);
  for (let i = 0; i < out.length; i++) out[i] = parseInt(clean.slice(i * 2, i * 2 + 2), 16);
  return out;
}

// datetime-local value for a ms timestamp (local time, seconds precision).
export function toLocalInput(ms: number): string {
  const d = new Date(ms);
  const pad = (n: number) => String(n).padStart(2, "0");
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())}T${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}`;
}
