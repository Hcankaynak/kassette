// Pure logic for the Record form (unit-tested, no React).
import type { RecordParams, StartMode } from "../api";

export type DurationUnit = "s" | "m" | "h";

export interface RecordForm {
  connectionId: number | null;
  topicMode: "pick" | "regex";
  topics: string[];
  regex: string;
  start: StartMode;
  from: string; // datetime-local value
  stopAtEnd: boolean;
  stopAtTime: boolean;
  to: string; // datetime-local value
  stopAtCount: boolean;
  count: string;
  stopAfterDuration: boolean;
  duration: string;
  durationUnit: DurationUnit;
  name: string;
  description: string;
  tags: string;
}

export const emptyRecordForm: RecordForm = {
  connectionId: null,
  topicMode: "pick",
  topics: [],
  regex: "",
  start: "latest",
  from: "",
  stopAtEnd: false,
  stopAtTime: false,
  to: "",
  stopAtCount: false,
  count: "",
  stopAfterDuration: false,
  duration: "",
  durationUnit: "m",
  name: "",
  description: "",
  tags: "",
};

const unitMs: Record<DurationUnit, number> = { s: 1000, m: 60_000, h: 3_600_000 };

/** datetime-local ("2026-01-02T10:00") → epoch ms in the browser's time zone. */
export function localToMs(v: string): number {
  if (!v) return NaN;
  return new Date(v).getTime();
}

/** epoch ms → datetime-local value. */
export function msToLocal(ms: number): string {
  const d = new Date(ms);
  const pad = (n: number) => String(n).padStart(2, "0");
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())}T${pad(d.getHours())}:${pad(d.getMinutes())}`;
}

export function defaultTapeName(connName: string, now = new Date()): string {
  const pad = (n: number) => String(n).padStart(2, "0");
  return `${connName}-${now.getFullYear()}${pad(now.getMonth() + 1)}${pad(now.getDate())}-${pad(now.getHours())}${pad(now.getMinutes())}`;
}

export type RecordErrors = Partial<Record<keyof RecordForm | "stop", string>>;

export function validateRecordForm(f: RecordForm, now = Date.now()): RecordErrors {
  const e: RecordErrors = {};
  if (!f.connectionId) e.connectionId = "Choose a connection";
  if (f.topicMode === "pick" && f.topics.length === 0) e.topics = "Select at least one topic";
  if (f.topicMode === "regex") {
    if (!f.regex.trim()) e.regex = "Enter a regular expression";
    else {
      try {
        new RegExp(f.regex);
      } catch {
        e.regex = "Invalid regular expression";
      }
    }
  }
  const from = localToMs(f.from);
  if (f.start === "timestamp" && !Number.isFinite(from)) e.from = "Pick a start time";
  if (f.stopAtTime) {
    const to = localToMs(f.to);
    if (!Number.isFinite(to)) e.to = "Pick an end time";
    else if (f.start === "timestamp" && Number.isFinite(from) && to <= from) e.to = "Must be after the start time";
    else if (f.start === "latest" && to <= now) e.to = "Is in the past, but the recording starts at latest";
  }
  if (f.stopAtEnd && f.start === "latest") e.stopAtEnd = "Starting at latest and stopping at the current end records nothing";
  if (f.stopAtCount && !(Number(f.count) > 0 && Number.isInteger(Number(f.count)))) e.count = "Enter a whole number > 0";
  if (f.stopAfterDuration && !(Number(f.duration) > 0)) e.duration = "Enter a number > 0";
  if (!f.name.trim()) e.name = "Name is required";
  return e;
}

export function buildRecordParams(f: RecordForm): RecordParams {
  const p: RecordParams = {
    connection_id: f.connectionId ?? 0,
    name: f.name.trim(),
    start: f.start,
    stop: {},
  };
  if (f.description.trim()) p.description = f.description.trim();
  const tags = f.tags
    .split(",")
    .map((t) => t.trim())
    .filter(Boolean);
  if (tags.length) p.tags = tags;
  if (f.topicMode === "pick") p.topics = [...f.topics];
  else p.topic_regex = f.regex.trim();
  if (f.start === "timestamp") p.from_ms = localToMs(f.from);
  if (f.stopAtEnd) p.stop.at_end = true;
  if (f.stopAtTime) p.stop.to_ms = localToMs(f.to);
  if (f.stopAtCount) p.stop.max_messages = Number(f.count);
  if (f.stopAfterDuration) p.stop.duration_ms = Math.round(Number(f.duration) * unitMs[f.durationUnit]);
  return p;
}

/** One-sentence plain-language summary of what will be recorded. */
export function describeRecording(f: RecordForm): string {
  const what =
    f.topicMode === "pick"
      ? f.topics.length === 0
        ? "no topics yet"
        : f.topics.length <= 3
          ? f.topics.join(", ")
          : `${f.topics.length} topics`
      : `topics matching /${f.regex || "…"}/`;
  const from =
    f.start === "latest" ? "new messages only" : f.start === "earliest" ? "from the beginning" : `from ${f.from.replace("T", " ") || "…"}`;
  const stops: string[] = [];
  if (f.stopAtEnd) stops.push("the current end is reached");
  if (f.stopAtTime) stops.push(`${f.to.replace("T", " ") || "…"} is reached`);
  if (f.stopAtCount) stops.push(`${f.count || "…"} messages are recorded`);
  if (f.stopAfterDuration) stops.push(`${f.duration || "…"}${f.durationUnit} have passed`);
  const until = stops.length === 0 ? "until you press Stop" : `until ${stops.join(", or ")}`;
  return `Records ${what}, ${from}, ${until}.`;
}
