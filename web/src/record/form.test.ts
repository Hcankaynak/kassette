import { describe, expect, it } from "vitest";
import { buildRecordParams, defaultTapeName, describeRecording, emptyRecordForm, localToMs, validateRecordForm } from "./form";

const base = { ...emptyRecordForm, connectionId: 1, topics: ["gw.orders"], name: "t" };

describe("record form", () => {
  it("builds params for picked topics, earliest, until end", () => {
    const p = buildRecordParams({ ...base, start: "earliest", stopAtEnd: true, tags: " a, ,b " });
    expect(p).toEqual({
      connection_id: 1,
      name: "t",
      start: "earliest",
      topics: ["gw.orders"],
      tags: ["a", "b"],
      stop: { at_end: true },
    });
  });

  it("builds params for regex, time window, count and duration", () => {
    const p = buildRecordParams({
      ...base,
      topicMode: "regex",
      regex: "^gw\\.",
      start: "timestamp",
      from: "2026-01-02T10:00",
      stopAtTime: true,
      to: "2026-01-02T10:05",
      stopAtCount: true,
      count: "1000",
      stopAfterDuration: true,
      duration: "1.5",
      durationUnit: "m",
    });
    expect(p.topics).toBeUndefined();
    expect(p.topic_regex).toBe("^gw\\.");
    expect(p.from_ms).toBe(localToMs("2026-01-02T10:00"));
    expect(p.stop).toEqual({ to_ms: localToMs("2026-01-02T10:05"), max_messages: 1000, duration_ms: 90_000 });
  });

  it("validates conflicting choices", () => {
    expect(validateRecordForm(base)).toEqual({});
    const e = validateRecordForm({
      ...emptyRecordForm,
      stopAtEnd: true,
      stopAtCount: true,
      count: "1.5",
      topicMode: "regex",
      regex: "(",
    });
    expect(Object.keys(e).sort()).toEqual(["connectionId", "count", "name", "regex", "stopAtEnd"]);
    const now = localToMs("2026-01-02T12:00");
    expect(validateRecordForm({ ...base, stopAtTime: true, to: "2026-01-02T11:00" }, now).to).toMatch(/past/);
    expect(
      validateRecordForm({ ...base, start: "timestamp", from: "2026-01-02T11:00", stopAtTime: true, to: "2026-01-02T10:00" }).to,
    ).toMatch(/after/);
  });

  it("describes the recording in plain language", () => {
    expect(describeRecording({ ...base, start: "earliest", stopAtEnd: true })).toBe(
      "Records gw.orders, from the beginning, until the current end is reached.",
    );
    expect(describeRecording(base)).toBe("Records gw.orders, new messages only, until you press Stop.");
  });

  it("makes a sortable default tape name", () => {
    expect(defaultTapeName("local", new Date(2026, 0, 2, 9, 5))).toBe("local-20260102-0905");
  });
});
