import { useEffect, useRef, useState } from "react";
import { useQueryClient } from "@tanstack/react-query";
import { api, globalEventsUrl, terminalStatuses, type Job, type MetricSample } from "../api";

export interface LogLine {
  t: number;
  level: string;
  msg: string;
}

/**
 * Live view of one job: loads stored metrics, then follows the job's SSE
 * stream. The stream is closed once the job reaches a final status.
 */
export function useJobStream<S>(id: number) {
  const [job, setJob] = useState<Job | null>(null);
  const [samples, setSamples] = useState<MetricSample<S>[]>([]);
  const [logs, setLogs] = useState<LogLine[]>([]);
  const [error, setError] = useState<string | null>(null);
  const qc = useQueryClient();
  const lastT = useRef(0);

  useEffect(() => {
    let es: EventSource | null = null;
    let cancelled = false;
    setJob(null);
    setSamples([]);
    setLogs([]);
    setError(null);
    lastT.current = 0;

    const addSample = (s: MetricSample<S>) => {
      if (s.t <= lastT.current) return;
      lastT.current = s.t;
      setSamples((prev) => [...prev.slice(-3599), s]);
    };

    api.jobs
      .metrics<S>(id)
      .then((items) => {
        if (cancelled) return;
        items.forEach(addSample);
        es = new EventSource(api.jobs.eventsUrl(id));
        es.addEventListener("job", (e) => {
          const j = JSON.parse((e as MessageEvent).data) as Job;
          setJob(j);
          if (terminalStatuses.includes(j.status)) es?.close();
        });
        es.addEventListener("status", (e) => {
          const j = JSON.parse((e as MessageEvent).data).data as Job;
          setJob(j);
          if (terminalStatuses.includes(j.status)) {
            es?.close();
            qc.invalidateQueries({ queryKey: ["jobs"] });
            qc.invalidateQueries({ queryKey: ["tapes"] });
          }
        });
        es.addEventListener("sample", (e) => {
          const ev = JSON.parse((e as MessageEvent).data);
          addSample({ t: Math.floor(Date.now() / 1000), sample: ev.data as S });
        });
        es.addEventListener("log", (e) => {
          const line = JSON.parse((e as MessageEvent).data).data as LogLine;
          setLogs((prev) => [...prev.slice(-199), line]);
        });
        es.onerror = () => {
          // EventSource reconnects by itself; only surface a hard failure.
          if (es?.readyState === EventSource.CLOSED) setError("Lost connection to the server");
        };
      })
      .catch((e) => !cancelled && setError(String(e.message ?? e)));

    return () => {
      cancelled = true;
      es?.close();
    };
  }, [id, qc]);

  return { job, samples, logs, error };
}

/** Ids of running jobs, kept current over the global SSE stream. */
export function useRunningJobs(): number[] {
  const [running, setRunning] = useState<number[]>([]);
  const qc = useQueryClient();
  useEffect(() => {
    const es = new EventSource(globalEventsUrl);
    es.addEventListener("hello", (e) => setRunning(JSON.parse((e as MessageEvent).data).running ?? []));
    es.addEventListener("status", (e) => {
      const j = JSON.parse((e as MessageEvent).data).data as Job;
      setRunning((prev) => {
        const without = prev.filter((id) => id !== j.id);
        return terminalStatuses.includes(j.status) ? without : [...without, j.id];
      });
      qc.invalidateQueries({ queryKey: ["jobs"] });
      if (terminalStatuses.includes(j.status)) qc.invalidateQueries({ queryKey: ["tapes"] });
    });
    return () => es.close();
  }, [qc]);
  return running;
}
