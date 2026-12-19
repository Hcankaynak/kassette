import { describe, expect, it } from "vitest";
import {
  add,
  b64ToBytes,
  bytesToB64,
  contains,
  describeFilter,
  emptyFilter,
  hexDump,
  isJSON,
  reformatJSON,
  normalize,
  parseHex,
  prettyJSON,
  remove,
  selectRange,
  size,
  toFilter,
  toggle,
  utf8,
} from "./browse";
import { filterParams } from "../api";

describe("selection ranges", () => {
  it("normalizes, merges adjacent and overlapping", () => {
    expect(normalize([[5, 7], [1, 2], [3, 3], [9, 8]])).toEqual([[1, 3], [5, 9]]);
  });
  it("toggles, removes from the middle, counts", () => {
    let r = add([], 1, 10);
    r = toggle(r, 5);
    expect(r).toEqual([[1, 4], [6, 10]]);
    expect(contains(r, 5)).toBe(false);
    expect(contains(r, 10)).toBe(true);
    r = toggle(r, 5);
    expect(r).toEqual([[1, 10]]);
    expect(size(remove(r, 1))).toBe(9);
  });
  it("shift-range selects only visible rows", () => {
    expect(selectRange([], [2, 4, 6, 8, 10], 8, 4)).toEqual([[4, 4], [6, 6], [8, 8]]);
    expect(selectRange([[1, 1]], [1, 2, 3], 1, 3)).toEqual([[1, 3]]);
  });
});

describe("filter form", () => {
  it("builds only set fields", () => {
    expect(toFilter(emptyFilter)).toEqual({});
    const f = toFilter({ ...emptyFilter, topics: ["a"], partition: "2", key: "k", keyMode: "prefix", jsonpath: " $.x ", jsonEqOn: true, jsonEq: "" });
    expect(f).toEqual({ topics: ["a"], partition: 2, key: "k", key_mode: "prefix", jsonpath: "$.x", jsonpath_eq: "" });
    expect(toFilter({ ...emptyFilter, partition: "x" })).toEqual({});
  });
  it("renders URL params, keeping an empty jsonpath_eq", () => {
    const p = filterParams({ topics: ["a", "b"], key: "k", key_mode: "exact", jsonpath: "$.s", jsonpath_eq: "" });
    expect(p.getAll("topic")).toEqual(["a", "b"]);
    expect(p.has("key_mode")).toBe(false);
    expect(p.has("jsonpath_eq")).toBe(true);
  });
  it("describes filters", () => {
    expect(describeFilter({})).toBe("all messages");
    expect(describeFilter({ seqs: [[0, 4], [9, 9]], topics: ["t"] })).toBe("6 selected messages · topic t");
    expect(describeFilter({ jsonpath: "$.s", jsonpath_eq: "paid" })).toBe("$.s = paid");
  });
});

describe("bytes", () => {
  it("round-trips base64 including null", () => {
    const b = new Uint8Array([0, 1, 255, 128]);
    expect(b64ToBytes(bytesToB64(b))).toEqual(b);
    expect(b64ToBytes(null)).toBeNull();
    expect(bytesToB64(null)).toBeNull();
  });
  it("detects UTF-8 and JSON", () => {
    expect(utf8(new Uint8Array([0xff])).valid).toBe(false);
    expect(prettyJSON(new TextEncoder().encode('{"a":1}'))).toBe('{\n  "a": 1\n}');
    expect(prettyJSON(new TextEncoder().encode("nope"))).toBeNull();
    expect(prettyJSON(new Uint8Array())).toBeNull();
  });
  it("reformats JSON without losing number precision", () => {
    const src = '{"id":12345678901234567890,"s":"a, {b}: \\"q\\"","e":[],"o":{},"n":[1,{"x":null}]}';
    const pretty = prettyJSON(new TextEncoder().encode(src))!;
    expect(pretty).toContain("12345678901234567890");
    expect(pretty).toContain('"e": []');
    expect(pretty.split("\n")[1]).toBe('  "id": 12345678901234567890,');
    expect(reformatJSON(pretty, 0)).toBe(src);
    expect(isJSON("{")).toBe(false);
  });
  it("hex dumps and parses hex", () => {
    const dump = hexDump(new TextEncoder().encode("Hello, Kafka!\n\x00ok"));
    expect(dump.split("\n")[0]).toBe("00000000  48 65 6c 6c 6f 2c 20 4b 61 66 6b 61 21 0a 00 6f  Hello, Kafka!..o");
    expect(parseHex("de ad\nBE EF")).toEqual(new Uint8Array([0xde, 0xad, 0xbe, 0xef]));
    expect(parseHex("abc")).toBeNull();
    expect(parseHex("zz")).toBeNull();
  });
});
