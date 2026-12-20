import { describe, expect, it } from "vitest";
import type { PlaySource, TopicInfo } from "../api";
import { buildPlayParams, describePlay, emptyPlayForm, estimateMs, speedOf, targetState, validatePlayForm, type PlayForm } from "./form";

const form = (o: Partial<PlayForm> = {}): PlayForm => ({ ...emptyPlayForm, sourceId: 3, connectionId: 1, ...o });
const src: PlaySource = {
  ref: { tape_id: 3 },
  kind: "tape",
  name: "smoke",
  count: 1200,
  ts_min_ms: 0,
  ts_max_ms: 60_000,
  topics: [{ topic: "orders", partitions: 3, count: 1200 }],
};

describe("play form", () => {
  it("builds minimal params with defaults", () => {
    expect(buildPlayParams(form())).toEqual({
      source: { tape_id: 3 },
      connection_id: 1,
      speed: 1,
      partitioning: "keep",
      timestamps: "original",
      compression: "lz4",
    });
  });

  it("maps speed, loops and topics", () => {
    const p = buildPlayParams(
      form({
        sourceKind: "mixtape",
        speed: "max",
        loopMode: "times",
        loops: "5",
        loopGapS: "1.5",
        topicMap: { orders: " test.orders ", quotes: "", trades: "trades" },
      }),
    );
    expect(p.source).toEqual({ mixtape_id: 3 });
    expect(p.max_speed).toBe(true);
    expect(p.speed).toBeUndefined();
    expect(p.loops).toBe(5);
    expect(p.loop_gap_ms).toBe(1500);
    expect(p.topic_map).toEqual({ orders: "test.orders" });
    expect(buildPlayParams(form({ loopMode: "forever" })).loop_forever).toBe(true);
    expect(buildPlayParams(form({ speed: "custom", customSpeed: "2.5x" })).speed).toBe(2.5);
  });

  it("validates", () => {
    expect(validatePlayForm(form())).toEqual({});
    const e = validatePlayForm(
      form({ sourceId: null, connectionId: null, speed: "custom", customSpeed: "0", loopMode: "times", loops: "1.5", loopGapS: "-1", topicMap: { a: "bad name" } }),
    );
    expect(Object.keys(e).sort()).toEqual(["connection", "loopGap", "loops", "source", "speed", "topicMap"]);
    expect(speedOf(form({ speed: "custom", customSpeed: "" }))).toBeNaN();
  });

  it("estimates the duration", () => {
    expect(estimateMs(form(), src)).toBe(60_000);
    expect(estimateMs(form({ speed: "10" }), src)).toBe(6_000);
    expect(estimateMs(form({ loopMode: "times", loops: "3", loopGapS: "5" }), src)).toBe(190_000);
    expect(estimateMs(form({ speed: "max" }), src)).toBeNull();
    expect(estimateMs(form({ loopMode: "forever" }), src)).toBeNull();
    expect(describePlay(form({ speed: "10" }), src, "dev")).toBe("Play tape “smoke” (1,200 messages) to dev at 10×, once: about 6s.");
  });

  it("checks targets on the client", () => {
    const targets: TopicInfo[] = [
      { name: "orders", partitions: 2, replicas: 1, internal: false },
      { name: "copy", partitions: 6, replicas: 1, internal: false },
    ];
    const t = src.topics[0];
    expect(targetState(form(), t, undefined).kind).toBe("unknown");
    expect(targetState(form(), t, targets)).toEqual({ kind: "few", text: "2 partitions, needs 3" });
    expect(targetState(form({ partitioning: "key" }), t, targets).kind).toBe("ok");
    expect(targetState(form({ topicMap: { orders: "copy" } }), t, targets).kind).toBe("ok");
    expect(targetState(form({ topicMap: { orders: "nope" } }), t, targets).kind).toBe("missing");
  });
});
