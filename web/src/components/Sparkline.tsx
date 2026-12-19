/** Tiny dependency-free area sparkline (full charts arrive with uPlot in the perf step). */
export function Sparkline({ values, height = 56, label }: { values: number[]; height?: number; label?: string }) {
  const w = 600;
  const pts = values.slice(-120);
  if (pts.length < 2) return <div className="spark spark--empty" style={{ height }} />;
  const max = Math.max(...pts, 1);
  const step = w / (pts.length - 1);
  const y = (v: number) => height - 2 - (v / max) * (height - 6);
  const line = pts.map((v, i) => `${(i * step).toFixed(1)},${y(v).toFixed(1)}`).join(" ");
  return (
    <svg className="spark" viewBox={`0 0 ${w} ${height}`} preserveAspectRatio="none" style={{ height }} role="img" aria-label={label}>
      <polygon points={`0,${height} ${line} ${w},${height}`} className="spark-area" />
      <polyline points={line} className="spark-line" />
    </svg>
  );
}
