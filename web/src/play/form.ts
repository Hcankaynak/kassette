// Pure logic for the Play form (unit-tested, no React).
import type { Compression, Partitioning, PlayParams, PlaySource, TimestampMode, TopicInfo } from "../api";
import { formatDuration, formatNumber } from "../api";

export const speedPresets = ["1", "2", "10", "100", "max", "custom"] as const;
export type SpeedPreset = (typeof speedPresets)[number];
export type LoopMode = "once" | "times" | "forever";

export interface PlayForm {
  sourceKind: "tape" | "mixtape";
  sourceId: number | null;
  connectionId: number | null;
  /** source topic → target topic; blank or missing keeps the name */
  topicMap: Record<string, string>;
  speed: SpeedPreset;
  customSpeed: string;
  loopMode: LoopMode;
  loops: string;
  loopGapS: string;
  partitioning: Partitioning;
  timestamps: TimestampMode;
  compression: Compression;
}

export const emptyPlayForm: PlayForm = {
  sourceKind: "tape",
  sourceId: null,
  connectionId: null,
  topicMap: {},
  speed: "1",
  customSpeed: "",
  loopMode: "once",
  loops: "2",
  loopGapS: "0",
  partitioning: "keep",
  timestamps: "original",
  compression: "lz4",
};

const topicRE = /^[a-zA-Z0-9._-]{1,249}$/;

/** Speed multiplier, 0 for max, NaN when the custom value is invalid. */
export function speedOf(f: PlayForm): number {
  if (f.speed === "max") return 0;
  if (f.speed !== "custom") return Number(f.speed);
  const v = Number(f.customSpeed.trim().replace(/x$/i, ""));
  return f.customSpeed.trim() && Number.isFinite(v) && v >= 0.01 && v <= 100000 ? v : NaN;
}

export function targetOf(f: PlayForm, topic: string): string {
  return f.topicMap[topic]?.trim() || topic;
}

export type PlayErrors = Partial<Record<"source" | "connection" | "speed" | "loops" | "loopGap" | "topicMap", string>>;

export function validatePlayForm(f: PlayForm): PlayErrors {
  const e: PlayErrors = {};
  if (!f.sourceId) e.source = "Choose a tape or mixtape";
  if (!f.connectionId) e.connection = "Choose a target connection";
  if (Number.isNaN(speedOf(f))) e.speed = "Enter a speed between 0.01 and 100000";
  if (f.loopMode === "times") {
    const n = Number(f.loops);
    if (!Number.isInteger(n) || n < 1 || n > 1_000_000) e.loops = "Enter a whole number from 1 to 1,000,000";
  }
  if (f.loopMode !== "once") {
    const g = Number(f.loopGapS || "0");
    if (!Number.isFinite(g) || g < 0 || g > 86400) e.loopGap = "Enter 0 to 86400 seconds";
  }
  const bad = Object.values(f.topicMap)
    .map((t) => t.trim())
    .filter((t) => t && !topicRE.test(t));
  if (bad.length) e.topicMap = `Not a valid topic name: ${bad.join(", ")}`;
  return e;
}

export function buildPlayParams(f: PlayForm): PlayParams {
  const speed = speedOf(f);
  const topic_map: Record<string, string> = {};
  for (const [from, to] of Object.entries(f.topicMap)) {
    if (to.trim() && to.trim() !== from) topic_map[from] = to.trim();
  }
  const p: PlayParams = {
    source: f.sourceKind === "tape" ? { tape_id: f.sourceId! } : { mixtape_id: f.sourceId! },
    connection_id: f.connectionId!,
    partitioning: f.partitioning,
    timestamps: f.timestamps,
    compression: f.compression,
  };
  if (Object.keys(topic_map).length) p.topic_map = topic_map;
  if (speed === 0) p.max_speed = true;
  else p.speed = speed;
  if (f.loopMode === "forever") p.loop_forever = true;
  if (f.loopMode === "times") p.loops = Number(f.loops);
  if (f.loopMode !== "once") {
    const gap = Math.round(Number(f.loopGapS || "0") * 1000);
    if (gap > 0) p.loop_gap_ms = gap;
  }
  return p;
}

/** Wall time of the whole replay, or null when unknown / unbounded. */
export function estimateMs(f: PlayForm, src: PlaySource | undefined): number | null {
  if (!src) return null;
  const speed = speedOf(f);
  if (speed === 0 || Number.isNaN(speed) || f.loopMode === "forever") return null;
  const loops = f.loopMode === "times" ? Number(f.loops) || 1 : 1;
  const span = src.ts_max_ms - src.ts_min_ms;
  const gap = f.loopMode === "once" ? 0 : Math.max(0, Number(f.loopGapS) || 0) * 1000;
  return (span * loops + gap * (loops - 1)) / speed;
}

export type TargetState = { kind: "ok" | "missing" | "few" | "unknown"; text: string };

/** Client-side check of one mapping row against the target cluster's topics. */
export function targetState(f: PlayForm, t: { topic: string; partitions: number }, targets: TopicInfo[] | undefined): TargetState {
  if (!targets) return { kind: "unknown", text: "" };
  const name = targetOf(f, t.topic);
  const info = targets.find((x) => x.name === name);
  if (!info) return { kind: "missing", text: "does not exist" };
  if (f.partitioning === "keep" && info.partitions < t.partitions) {
    return { kind: "few", text: `${info.partitions} partition${info.partitions === 1 ? "" : "s"}, needs ${t.partitions}` };
  }
  return { kind: "ok", text: `${info.partitions} partition${info.partitions === 1 ? "" : "s"}` };
}

export function describePlay(f: PlayForm, src: PlaySource | undefined, connName: string | undefined): string {
  if (!src || !connName) return "Choose what to play and where.";
  const speed = speedOf(f);
  const pace = speed === 0 ? "as fast as possible" : Number.isNaN(speed) ? "…" : speed === 1 ? "at the original pace" : `at ${speed}×`;
  const loops = f.loopMode === "forever" ? "looping until stopped" : f.loopMode === "times" ? `${f.loops} times` : "once";
  const est = estimateMs(f, src);
  return `Play ${src.kind} “${src.name}” (${formatNumber(src.count)} messages) to ${connName} ${pace}, ${loops}${est !== null ? `: about ${formatDuration(Math.max(Math.round(est / 1000) * 1000, 1000))}` : ""}.`;
}
