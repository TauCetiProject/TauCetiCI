import { WORKFLOW } from "./model";
import { staleAt, STALE_WAITING_SECONDS } from "./operations-activity";

export const FLEET_REPO = "TauCetiProject/TauCeti";
const lanes = ["ordinary", "priority", "unknown"] as const;
type Lane = typeof lanes[number];
type Row = { labels: string | null; kind: string; created: number; started: number | null;
  assigned: number; status: string; conclusion: string | null; current_attempt: number };

const ordinaryLabel = "tauceti-fleet-pr", priorityLabel = "tauceti-fleet-pr-priority";
export const requestedFleetLabels = (labels: string[] = []) =>
  labels.filter(label => label === ordinaryLabel || label === priorityLabel);

function lane(row: Row): Lane | null {
  const labels: string[] = JSON.parse(row.labels || "[]") || [];
  const ordinary = labels.includes(ordinaryLabel);
  const priority = labels.includes(priorityLabel);
  if (ordinary !== priority) return priority ? "priority" : "ordinary";
  if (!ordinary && (["github", "namespace"].includes(row.kind) ||
      labels.some(label => label.startsWith("tauceti-fleet-")))) return null;
  return "unknown";
}

const bins = () => ({
  running: 0, stale: 0, undated: 0,
  // Minute start (plus one for non-boundary times), count and exact earliest creation.
  waits: {} as Record<number, [number, number]>,
  starts: {} as Record<number, number>,
});
type Snapshot = Record<Lane, ReturnType<typeof bins>>;

const count = (n: unknown) => typeof n === "number" && Number.isSafeInteger(n) && n >= 0;
const record = (v: unknown) => v !== null && typeof v === "object" && !Array.isArray(v);
export function validFleetSnapshot(value: any): value is Snapshot {
  return lanes.every(key => {
    const b = value?.[key];
    return b && count(b.running) && count(b.stale) && count(b.undated)
      && record(b.starts) && Object.values(b.starts).every(count)
      && record(b.waits) && Object.values(b.waits).every(pair =>
        Array.isArray(pair) && count(pair[0]) && Number.isFinite(pair[1]));
  });
}

// Use the active prefix and the jobs_recent time range. Finished jobs can still contribute starts.
// Read only the fields needed here, never returning runner identities or labels.
export function fleetSnapshot(sql: SqlStorage, clock: number): Snapshot {
  const result = { ordinary: bins(), priority: bins(), unknown: bins() };
  const since = Math.floor(clock / 60) * 60 - 3600;
  const query = `SELECT CASE WHEN j.active=1 THEN NOT EXISTS (
      SELECT 1 FROM runs newer WHERE newer.id=j.run AND newer.attempt>j.attempt
    ) ELSE 0 END current_attempt, json_extract(j.data,'$.labels') labels,
    json_extract(j.data,'$.kind') kind,json_extract(j.data,'$.created') created,
    json_extract(j.data,'$.started') started,json_extract(j.data,'$.assigned') assigned,
    json_extract(j.data,'$.status') status,json_extract(j.data,'$.conclusion') conclusion
    FROM jobs j CROSS JOIN runs r ON r.id=j.run AND r.attempt=j.attempt
    WHERE json_extract(j.data,'$.estimated')=0 AND json_extract(j.data,'$.name')='sandboxed-build'
    AND json_extract(r.data,'$.repo')=? AND json_extract(r.data,'$.workflow')=?
    AND json_extract(r.data,'$.trigger')='pr' AND `;
  for (const active of [1, 0]) {
    const rows = sql.exec<Row>(query + (active
      ? "j.active=1"
      : "j.active=0 AND CAST(json_extract(j.data,'$.updated') AS REAL)>=?"),
      FLEET_REPO, WORKFLOW, ...(active ? [] : [since]));
    for (const row of rows) {
      const key = lane(row);
      if (!key) continue;
      const b = result[key];
      const running = row.status === "in_progress" && row.assigned;
      if (row.assigned && (running || row.status === "completed") && row.conclusion !== "skipped"
          && row.started && row.started >= since) {
        const minute = Math.floor(row.started / 60) * 60;
        b.starts[minute] = (b.starts[minute] || 0) + 1;
      }
      // A rerun supersedes live demand, but cannot undo an observed start.
      if (!row.current_attempt) continue;
      if (running) { b.running++; continue; }
      if (!row.created) { b.undated++; continue; }
      if (staleAt(row.created, clock - STALE_WAITING_SECONDS)) { b.stale++; continue; }
      const minute = Math.floor(row.created / 60) * 60 + (row.created % 60 ? 1 : 0);
      const wait = b.waits[minute] ??= [0, row.created];
      wait[0]++;
      wait[1] = Math.min(wait[1], row.created);
    }
  }
  return result;
}

export function mergeFleet(sources: (Snapshot | undefined)[], clock: number, failing: boolean) {
  const through = Math.floor(clock / 60) * 60;
  function summarize(key: Lane) {
    let oldest = Infinity;
    const counts = { running: 0, waiting: 0, stale_waiting: 0, waiting_age_unknown: 0,
      waiting_1h: 0, waiting_4h: 0, waiting_6h: 0, started_last_hour: 0 };
    for (const source of sources) {
      if (!source) continue;
      const b = source[key];
      counts.running += b.running;
      counts.waiting += b.undated;
      counts.waiting_age_unknown += b.undated;
      counts.stale_waiting += b.stale;
      for (const [minute, n] of Object.entries(b.starts))
        if (+minute >= through - 3600 && +minute < through) counts.started_last_hour += n;
      for (const [minute, [n, first]] of Object.entries(b.waits)) {
        if (staleAt(first, clock - STALE_WAITING_SECONDS)) { counts.stale_waiting += n; continue; }
        oldest = Math.min(first, oldest);
        counts.waiting += n;
        const age = through - +minute;
        if (age >= 3600) counts.waiting_1h += n;
        if (age >= 14400) counts.waiting_4h += n;
        if (age >= 21600) counts.waiting_6h += n;
      }
    }
    return { ...counts, oldest_waiting_at: isFinite(oldest) ? new Date(oldest * 1000).toISOString() : null };
  }
  return { partial: failing || !sources.length || sources.some(s => !s),
    through: new Date(through * 1000).toISOString(),
    ordinary: summarize("ordinary"), priority: summarize("priority"), unknown: summarize("unknown") };
}
