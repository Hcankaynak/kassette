import type { JobStatus, TapeStatus } from "../api";

const labels: Record<string, string> = {
  pending: "Pending",
  running: "Running",
  stopping: "Stopping",
  succeeded: "Done",
  failed: "Failed",
  cancelled: "Cancelled",
  interrupted: "Interrupted",
  recording: "Recording",
  complete: "Complete",
  incomplete: "Incomplete",
  importing: "Importing",
};

/** Colored status label for jobs and tapes. Running states pulse. */
export function StatusPill({ status }: { status: JobStatus | TapeStatus }) {
  return <span className={`pill pill--${status}`}>{labels[status] ?? status}</span>;
}
