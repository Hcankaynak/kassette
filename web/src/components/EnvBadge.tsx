import type { Environment } from "../api";

/** Colored environment label, shown everywhere a connection appears. */
export function EnvBadge({ env, large = false }: { env: Environment; large?: boolean }) {
  return <span className={`env-badge env-badge--${env} ${large ? "env-badge--lg" : ""}`}>{env}</span>;
}
