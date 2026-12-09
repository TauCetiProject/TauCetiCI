/**
 * A plain, script-free page for one pull request's place in the merge queue
 * (`/queue/pr/<n>` and `/queue/pr/<n>.json`), and one for the head batch's
 * open tasks (`/queue/head` and `/queue/head.json`). They read only the public
 * operations objects the website already reads: the manifest, the queue
 * domain object, the PR's lookup shard and, for the batches it names, the
 * batch summaries. It makes no GitHub request and never enters a Durable
 * Object.
 */

export const QUEUE_PR_ROUTE = /^\/queue\/pr\/(\d{1,9})(\.json)?$/;
export const QUEUE_HEAD_ROUTE = /^\/queue\/head(\.json)?$/;
export const QUEUE_PR_SCHEMA = "tauceti.operations.queue-pr/v1";
export const QUEUE_HEAD_SCHEMA = "tauceti.operations.queue-head/v1";
/** Releases since the last submission, none of them delivering work, from which a task is looping. */
export const LOOPING_RELEASES = 3;
const INTERACTIVE = "https://taucetiproject.org/ci/#queue?pr=";
const MAX_BATCH_SHARDS = 16;

/** Reads a public object by its `/v1/operations/...` path; null when absent. */
export type PublicReader = (path: string) => Promise<any | null>;

export type QueuePrResult = { status: number; view: any };

function objectPath(ref: any, scope: string): string | null {
  const url = ref && typeof ref.url === "string" ? ref.url : "";
  return new RegExp(`^/v1/operations/objects/${scope}/[a-f0-9]{64}\\.json$`).test(url) ? url : null;
}

function str(value: any): string | null {
  return typeof value === "string" && value ? value : null;
}

function count(value: any): number | null {
  return Number.isSafeInteger(value) && value >= 0 ? value : null;
}

/** Microseconds since the epoch, or null. Timestamps are compared as instants, never as strings:
 * the publisher writes an optional fractional part (up to microseconds), so string order is not
 * time order, and `Date.parse` alone would drop the digits past the millisecond. */
function instant(value: any): bigint | null {
  if (typeof value !== "string") return null;
  const m = /^(.*T\d{2}:\d{2}:\d{2})(?:\.(\d{1,9}))?(Z|[+-]\d{2}:\d{2})$/.exec(value);
  const base = Date.parse(m ? m[1] + m[3] : value);
  if (!Number.isFinite(base)) return null;
  const fraction = m && m[2] ? BigInt((m[2] + "000000").slice(0, 6)) : 0n;
  return BigInt(base) * 1000n + fraction;
}

function seconds(from: any, to: any): number | null {
  const start = Date.parse(from),
    end = Date.parse(to);
  return Number.isFinite(start) && Number.isFinite(end) ? Math.max(0, Math.round((end - start) / 1000)) : null;
}

/**
 * One open task's attempts, from the batch summary's `active_tasks` (with the publisher's
 * `claim_history`) and the snapshot's active claims, both already in the queue object. Ages are
 * measured to the snapshot's observation time, not the time of the request.
 * `state` is `looping` when at least LOOPING_RELEASES claims have been released since the last
 * submission (or since the task opened) without delivering work, `working` while a live claim is
 * held, and otherwise `waiting` for a worker. A submission newer than the newest release does not
 * make a task `working`: a checkpoint is recorded with its release's time and a late submission can
 * be rejected after its claim expired, so only a live claim says a worker is on it.
 */
export function taskAttempts(task: any, claims: any[], latestAttempt: any, observedAt: string | null) {
  const history = task.claim_history && typeof task.claim_history === "object" ? task.claim_history : null;
  // A claim is live only when its expiry is known and after the observation; one whose times
  // cannot be read is not counted as anyone working.
  const observed = instant(observedAt);
  const created = (c: any) => instant(c.created_at) ?? -1n;
  const claim = claims
    .filter((c: any) => {
      if (!c || String(c.task_id) !== String(task.id)) return false;
      const expires = instant(c.expires_at);
      return observed !== null && expires !== null && expires > observed;
    })
    .sort((a: any, b: any) => (created(b) > created(a) ? 1 : created(b) < created(a) ? -1 : 0))[0];
  const releases = Array.isArray(history?.recent_releases)
    ? history.recent_releases.map((r: any) => ({
        reason: str(r.reason),
        claimed_at: str(r.claimed_at),
        released_at: str(r.released_at),
        seconds: seconds(r.claimed_at, r.released_at),
      }))
    : [];
  const looping = count(history?.releases_since_submission);
  const lastSubmission = str(history?.last_submission_at);
  let state: string, summary: string;
  if (!history) {
    state = claim ? "working" : "unknown";
    summary = claim ? "working" : "attempt history not published";
  } else if (looping !== null && looping >= LOOPING_RELEASES) {
    state = "looping";
    summary = `looping: ${looping} attempts rejected since ${lastSubmission ? "the last submission" : "the task opened"}`;
    if (claim) summary += "; another attempt is running";
  } else if (claim) {
    state = "working";
    summary = count(history.claims) === 1 ? "working (first attempt)" : "working";
  } else {
    state = "waiting";
    summary = "waiting for a worker";
  }
  const attemptUrl = str(latestAttempt?.url);
  return {
    id: String(task.id),
    kind: str(task.kind),
    batch_id: task.batch_id ? String(task.batch_id) : null,
    created_at: str(task.created_at),
    open_seconds: seconds(task.created_at, observedAt),
    claims: count(history?.claims),
    submissions: count(history?.submissions),
    last_submission_at: lastSubmission,
    releases_since_submission: looping,
    recent_releases: releases,
    current_claim: claim
      ? {
          worker: str(claim.worker),
          claimed_at: str(claim.created_at),
          expires_at: str(claim.expires_at),
          seconds: seconds(claim.created_at, observedAt),
        }
      : null,
    state,
    summary,
    latest_ci_attempt: latestAttempt
      ? {
          id: str(latestAttempt.id),
          result: str(latestAttempt.conclusion) || str(latestAttempt.outcome) || str(latestAttempt.status),
          url: attemptUrl,
        }
      : null,
  };
}

/** The receiver publishes at most this many open tasks per batch summary. */
const PUBLISHED_TASKS = 10;

function openTasks(batch: any, claims: any[], observedAt: string | null) {
  return (Array.isArray(batch?.active_tasks) ? batch.active_tasks : [])
    .filter((t: any) => t && t.state === "open")
    .map((t: any) => taskAttempts(t, claims, batch.latest_attempt || null, observedAt));
}

/**
 * Whether a batch's published open tasks are all of them: false when the receiver's task
 * collection is incomplete (a retention eviction or a partial snapshot) or the batch has more open
 * tasks than its summary carries. `open_task_count` is null when the summary does not say.
 */
export function taskCoverage(batch: any, queue: any) {
  const shown = Array.isArray(batch?.active_tasks) ? batch.active_tasks.length : 0;
  const total = count(batch?.open_task_count);
  const collection = queue?.collection_complete?.tasks !== false && queue?.coverage !== "partial";
  const all = total !== null ? total <= shown : shown < PUBLISHED_TASKS;
  return { tasks_complete: !!batch && collection && all, open_task_count: total };
}

function batchSummary(batch: any) {
  if (!batch) return null;
  const attempt = batch.latest_attempt || null;
  return {
    id: String(batch.id),
    state: str(batch.state),
    sealed: !!batch.sealed,
    size: typeof batch.size === "number" ? batch.size : null,
    version: typeof batch.version === "number" ? batch.version : null,
    tip: str(batch.tip),
    created_at: str(batch.created_at),
    sealed_at: str(batch.sealed_at),
    first_dispatch_at: str(batch.first_dispatch_at),
    landed_at: str(batch.landed_at),
    latest_attempt: attempt
      ? {
          id: str(attempt.id),
          version: typeof attempt.version === "number" ? attempt.version : null,
          outcome: str(attempt.outcome),
          status: str(attempt.status),
          conclusion: str(attempt.conclusion),
          dispatched_at: str(attempt.dispatched_at),
          completed_at: str(attempt.completed_at),
          url: str(attempt.url),
        }
      : null,
  };
}

/** Active batches in the order they are expected to become the head: the
 * head first, then the other active batches oldest first. The published
 * summaries do not say which batch is the control-file lane or an emergency
 * batch, both of which go before older ordinary batches, so beyond the head
 * this order is approximate. */
function line(queue: any): string[] {
  const active = new Set((queue.active_batch_ids || []).map(String));
  const batches = (queue.batches || []).filter((b: any) => active.has(String(b.id)));
  const head = batches.filter((b: any) => b.state === "head");
  const rest = batches
    .filter((b: any) => b.state !== "head" && !b.landed_at)
    .sort((a: any, b: any) => (BigInt(a.id) < BigInt(b.id) ? -1 : 1));
  return [...head, ...rest].map((b: any) => String(b.id));
}

export async function queuePr(read: PublicReader, scope: string, pr: string): Promise<QueuePrResult> {
  const manifest = await read("/v1/operations/manifest.json");
  if (!manifest) return { status: 503, view: { error: "Queue data is not published yet" } };
  if (manifest.scope !== scope) return { status: 503, view: { error: "Public scope is being refreshed" } };
  const queuePath = objectPath(manifest.domains?.queue, scope);
  const queue = queuePath ? await read(queuePath) : null;
  if (!queue) return { status: 503, view: { error: "Queue data is not published yet" } };
  const shardPath = objectPath((queue.pr_shards || [])[Number(BigInt(pr) % 64n)], scope);
  const shard = shardPath ? await read(shardPath) : null;
  if (!shard) return { status: 503, view: { error: "PR lookup is unavailable" } };
  const repositories: string[] = (queue.scope?.repositories || []).filter((r: any) => typeof r === "string");
  const records = repositories.flatMap((repo) => (shard.prs?.[repo + "#" + pr] ? [shard.prs[repo + "#" + pr]] : []));
  const order = line(queue);
  const summaries = new Map<string, any>((queue.batches || []).map((b: any) => [String(b.id), b]));
  const named = new Set<string>();
  for (const record of records) {
    for (const i of record.inputs || []) if (i.batch_id) named.add(String(i.batch_id));
    for (const m of record.members || []) if (m.batch_id) named.add(String(m.batch_id));
  }
  // Batches outside the summary (older ones) come from their shards, each
  // shard read once. A PR's retained history rarely spans many shards; past
  // MAX_BATCH_SHARDS the rest are reported as truncated, not guessed.
  const missing = [...named].filter((id) => /^\d{1,12}$/.test(id) && !summaries.has(id));
  const byShard = new Map<number, string[]>();
  for (const id of missing) {
    const index = Number(BigInt(id) % 64n);
    byShard.set(index, [...(byShard.get(index) || []), id]);
  }
  const shards = [...byShard.entries()].slice(0, MAX_BATCH_SHARDS);
  await Promise.all(
    shards.map(async ([index, ids]) => {
      const path = objectPath((queue.batch_shards || [])[index], scope);
      const value = path ? await read(path) : null;
      for (const id of ids) {
        const found = (value?.batches || []).find((b: any) => String(b.id) === id);
        if (found) summaries.set(id, found);
      }
    }),
  );
  const batchesTruncated = byShard.size > MAX_BATCH_SHARDS;
  const head = order.length && summaries.get(order[0])?.state === "head" ? order[0] : null;
  const claims = Array.isArray(queue.claims) ? queue.claims : [];
  const observed = str(queue.observed_at);
  const batch = (id: string) => {
    const summary = batchSummary(summaries.get(id));
    const place = order.indexOf(id);
    return summary
      ? {
          ...summary,
          place_in_line: place < 0 ? null : place,
          ahead: place < 0 ? [] : order.slice(0, place),
          open_tasks: openTasks(summaries.get(id), claims, observed),
          ...taskCoverage(summaries.get(id), queue),
        }
      : { id, state: null, place_in_line: null, ahead: [], open_tasks: [], tasks_complete: false, open_task_count: null };
  };
  const prs = records.map((record: any) => ({
    repository: record.repository,
    pr: String(record.pr),
    url: `https://github.com/${record.repository}/pull/${pr}`,
    title:
      [...(record.inputs || []), ...(record.members || [])].map((x: any) => str(x.title)).find(Boolean) || null,
    inputs: (record.inputs || []).map((i: any) => ({
      id: str(i.id),
      accepted_head: str(i.accepted_head),
      approved_at: str(i.approved_at),
      state: str(i.state),
      no_repair: !!i.no_repair,
      batch_id: i.batch_id ? String(i.batch_id) : null,
      landed_at: str(i.landed_at),
      landed_commit: str(i.landed_commit),
    })),
    members: (record.members || []).map((m: any) => ({
      batch_id: String(m.batch_id),
      batch_version: typeof m.batch_version === "number" ? m.batch_version : null,
      accepted_head: str(m.accepted_head),
      commit: str(m.commit),
      commit_url: str(m.commit_url),
      disposition: str(m.disposition),
      inserted_at: str(m.inserted_at),
      landed_at: str(m.landed_at),
      removed: !!m.removed,
      withdrawn: !!m.withdrawn,
      explanation: str(m.explanation),
    })),
  }));
  return {
    status: 200,
    view: {
      schema: QUEUE_PR_SCHEMA,
      pr,
      found: prs.length > 0,
      observed_at: str(queue.observed_at),
      computed_at: str(queue.computed_at),
      canonical_sha: str(queue.canonical_sha),
      head_batch: head,
      head_tasks: head ? openTasks(summaries.get(head), claims, observed) : [],
      ...(head ? headCoverage(taskCoverage(summaries.get(head), queue)) : {}),
      batches_truncated: batchesTruncated,
      line: order,
      line_note:
        "Head first, then the other active batches oldest first. The control-file lane and emergency batches go before older batches but are not marked in the published data, so after the head this order is approximate.",
      forge_note:
        "Forgejo pull requests are published under the same repository and number as GitHub ones, so a number used on both forges shows both records.",
      interactive_url: INTERACTIVE + pr,
      prs,
      batches: Object.fromEntries([...named].map((id) => [id, batch(id)])),
    },
  };
}

/** The head batch and its open tasks: the manifest and the queue object, nothing else. */
function headCoverage(c: { tasks_complete: boolean; open_task_count: number | null }) {
  return { head_tasks_complete: c.tasks_complete, head_open_task_count: c.open_task_count };
}

/** What to say about a task list that may not be all of the batch's open tasks. */
function partialNote(complete: any, shown: number, total: any): string {
  if (complete !== false) return "";
  const of = typeof total === "number" && total > shown ? `${shown} of ${total}` : `${shown}`;
  return `<p class="note">The published task data is incomplete: showing ${escape(of)} open tasks; there may be more.</p>`;
}

function noTasks(complete: any): string {
  return complete === false ? "<p>No open tasks published; the published task data is incomplete.</p>" : "<p>No open tasks.</p>";
}

export async function queueHead(read: PublicReader, scope: string): Promise<QueuePrResult> {
  const manifest = await read("/v1/operations/manifest.json");
  if (!manifest) return { status: 503, view: { error: "Queue data is not published yet" } };
  if (manifest.scope !== scope) return { status: 503, view: { error: "Public scope is being refreshed" } };
  const queuePath = objectPath(manifest.domains?.queue, scope);
  const queue = queuePath ? await read(queuePath) : null;
  if (!queue) return { status: 503, view: { error: "Queue data is not published yet" } };
  const order = line(queue);
  const summaries = new Map<string, any>((queue.batches || []).map((b: any) => [String(b.id), b]));
  const head = order.length && summaries.get(order[0])?.state === "head" ? summaries.get(order[0]) : null;
  const observed = str(queue.observed_at);
  return {
    status: 200,
    view: {
      schema: QUEUE_HEAD_SCHEMA,
      observed_at: observed,
      computed_at: str(queue.computed_at),
      head_batch: head ? String(head.id) : null,
      batch: head ? batchSummary(head) : null,
      head_tasks: head ? openTasks(head, Array.isArray(queue.claims) ? queue.claims : [], observed) : [],
      ...(head ? headCoverage(taskCoverage(head, queue)) : {}),
      line: order,
      interactive_url: INTERACTIVE.replace("?pr=", ""),
    },
  };
}

export function escape(value: any): string {
  return String(value ?? "")
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;")
    .replaceAll("'", "&#39;");
}

function safeUrl(value: any): string | null {
  return typeof value === "string" && /^https:\/\/[^\s"'<>]+$/.test(value) ? value : null;
}

function a(text: any, url: any): string {
  const href = safeUrl(url);
  return href ? `<a href="${escape(href)}">${escape(text)}</a>` : escape(text);
}

function short(sha: any): string {
  return typeof sha === "string" ? sha.slice(0, 12) : "unknown";
}

function describeBatch(b: any, head: string | null): string {
  if (!b || !b.state) return "not in the published summary";
  if (b.landed_at) return `landed ${b.landed_at}`;
  if (b.state === "head") return "the head: its staging build decides whether it lands";
  if (b.state !== "open" || b.place_in_line === null) return `${b.state}; no longer in line`;
  const sealed = b.sealed ? "sealed (membership fixed)" : "open (still taking pull requests)";
  const ahead = b.ahead.length
    ? `expected after batch${b.ahead.length > 1 ? "es" : ""} ${b.ahead.join(", ")}`
    : head
      ? `waiting behind head ${head}`
      : "next to become the head";
  return `${sealed}, ${ahead}`;
}

function duration(value: any): string {
  if (typeof value !== "number" || !Number.isFinite(value)) return "unknown";
  const minutes = Math.floor(value / 60),
    hours = Math.floor(minutes / 60),
    days = Math.floor(hours / 24);
  if (days) return `${days}d ${hours % 24}h`;
  if (hours) return `${hours}h ${minutes % 60}m`;
  return minutes ? `${minutes}m` : `${Math.round(value)}s`;
}

/** Open tasks as a list: state first, then the counts, the current claim and the newest releases. */
export function renderTasks(tasks: any[]): string {
  if (!tasks.length) return "";
  const items = tasks.map((t: any) => {
    const parts = [
      `<strong>Task ${escape(t.id)} (${escape(t.kind || "unknown")}): ${escape(t.summary)}</strong>.`,
      ` Open ${escape(duration(t.open_seconds))} (since ${escape(t.created_at || "unknown")}).`,
    ];
    if (t.claims !== null || t.submissions !== null)
      parts.push(
        ` Claimed ${escape(t.claims ?? "?")} time${t.claims === 1 ? "" : "s"}; ${escape(t.submissions ?? "?")} submission${t.submissions === 1 ? "" : "s"}` +
          (t.last_submission_at ? `, the last ${escape(t.last_submission_at)}` : "") +
          ".",
      );
    else if (t.last_submission_at) parts.push(` Last submission ${escape(t.last_submission_at)}.`);
    parts.push(
      t.current_claim
        ? ` Current claim: ${escape(t.current_claim.worker || "unknown worker")}, running ${escape(duration(t.current_claim.seconds))} (claimed ${escape(t.current_claim.claimed_at || "unknown")}).`
        : " No worker holds it.",
    );
    if (t.recent_releases.length)
      parts.push(
        " Recent releases, newest first: " +
          t.recent_releases
            .map(
              (r: any) =>
                `<code>${escape(r.reason || "unknown")}</code> ${escape(r.released_at || "unknown")}` +
                (r.seconds !== null ? ` after ${escape(duration(r.seconds))}` : ""),
            )
            .join("; ") +
          ".",
      );
    const attempt = t.latest_ci_attempt;
    if (attempt)
      parts.push(
        ` Latest staging CI attempt ${escape(attempt.id || "?")}: ${escape(attempt.result || "unknown")}${attempt.url ? " (" + a("run", attempt.url) + ")" : ""}.`,
      );
    return `<li class="task-${escape(t.state)}">${parts.join("")}</li>`;
  });
  return `<ul>${items.join("")}</ul>`;
}

const TASK_NOTE =
  "A task is looping when at least three claims have been released since its last submission (or since it opened) without delivering work; it is working while a worker holds it, and otherwise waiting for a worker. Workers are named by an alias. Ages are measured to the time the queue data was observed.";

export function renderQueuePr(view: any): string {
  const title = `Merge queue (gerat): PR #${view.pr}`;
  const out: string[] = [
    `<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>${escape(title)}</title>`,
    `<style>body{font:16px/1.5 system-ui,sans-serif;max-width:52rem;margin:2rem auto;padding:0 1rem}code{font-size:.9em}li{margin:.3rem 0}.note{color:#555}</style></head><body>`,
    `<h1>${escape(title)}</h1>`,
    `<p class="note">Queue data observed ${escape(view.observed_at || "unknown")}. This page reads the published queue snapshot and refreshes when reloaded. Interactive view: ${a(view.interactive_url, view.interactive_url)}.</p>`,
  ];
  if (!view.found) {
    out.push(
      `<p>The merge queue has no retained record of PR #${escape(view.pr)}. A pull request appears here once it is approved: by a repository admin's <code>bors r+</code>, or by an all-green AI review scoreboard on its current head.</p>`,
    );
  }
  for (const pr of view.prs) {
    out.push(`<h2>${a(`${pr.repository}#${pr.pr}`, pr.url)}${pr.title ? ": " + escape(pr.title) : ""}</h2>`);
    out.push("<h3>Approvals</h3><ul>");
    for (const i of pr.inputs)
      out.push(
        `<li>Accepted revision <code>${escape(short(i.accepted_head))}</code>, approved ${escape(i.approved_at || "unknown")}: <strong>${escape(i.state || "unknown")}</strong>` +
          (i.batch_id ? `, batch ${escape(i.batch_id)}` : "") +
          (i.no_repair ? ". Agents may not edit this contribution" : "") +
          (i.landed_commit
            ? `. Landed ${escape(i.landed_at || "")} as ${a(short(i.landed_commit), `https://github.com/${pr.repository}/commit/${i.landed_commit}`)}`
            : "") +
          ".</li>",
      );
    if (!pr.inputs.length) out.push("<li>None retained.</li>");
    out.push("</ul><h3>Staging batches</h3><ul>");
    for (const m of pr.members) {
      const b = view.batches[m.batch_id];
      const fate = m.landed_at ? `landed ${m.landed_at}` : m.removed ? "removed from the batch" : m.withdrawn ? "withdrawn from the batch" : "a member";
      let line =
        `<li>Batch ${escape(m.batch_id)} (version ${escape(m.batch_version ?? "?")}): ${escape(fate)}, inserted ${escape(m.inserted_at || "unknown")} at <code>${escape(short(m.accepted_head))}</code>, ${escape((m.disposition || "unknown").replaceAll("_", " "))}` +
        (m.commit ? `, constituent ${a(short(m.commit), m.commit_url)}` : "") +
        `. Batch: ${escape(describeBatch(b, view.head_batch))}.`;
      const attempt = b && b.latest_attempt;
      if (attempt)
        line += ` Latest staging CI attempt ${escape(attempt.id || "?")}: ${escape(attempt.conclusion || attempt.outcome || attempt.status || "unknown")}${attempt.url ? " (" + a("run", attempt.url) + ")" : ""}.`;
      if (m.explanation) line += `<br><span class="note">${escape(m.explanation)}</span>`;
      if (b && !m.removed && !m.withdrawn && !m.landed_at) {
        if (b.open_tasks?.length)
          line += `<br>Open tasks on this batch:${renderTasks(b.open_tasks)}${partialNote(b.tasks_complete, b.open_tasks.length, b.open_task_count)}`;
        else if (b.tasks_complete === false && !b.landed_at)
          line += `<br><span class="note">No open tasks published for this batch; the published task data is incomplete.</span>`;
      }
      out.push(line + "</li>");
    }
    if (!pr.members.length) out.push("<li>Not in a staging batch.</li>");
    out.push("</ul>");
  }
  out.push(
    `<h2>Queue</h2><p>Batches in the order they are expected to land: ${escape(view.line.join(", ") || "none")}. ${escape(view.line_note)}</p>`,
    view.head_batch
      ? `<h3>Head batch ${escape(view.head_batch)}</h3>` +
          (view.head_tasks?.length
            ? `<p>Open tasks:</p>${renderTasks(view.head_tasks)}${partialNote(view.head_tasks_complete, view.head_tasks.length, view.head_open_task_count)}<p class="note">${escape(TASK_NOTE)}</p>`
            : noTasks(view.head_tasks_complete))
      : "",
    view.batches_truncated ? `<p class="note">Details of some older batches were not read; see the interactive view.</p>` : "",
    `<p class="note">${escape(view.forge_note)} The pull request's live head is not part of this data: a commit pushed after the accepted revision does not land with its batch.</p>`,
    `<p class="note">Machine-readable: ${a(`/queue/pr/${view.pr}.json`, `https://ci-data.taucetiproject.org/queue/pr/${view.pr}.json`)}.</p>`,
    "</body></html>",
  );
  return out.join("\n");
}

export function renderQueueHead(view: any): string {
  const title = "Merge queue (gerat): head batch";
  const b = view.batch;
  const attempt = b && b.latest_attempt;
  return [
    `<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>${escape(title)}</title>`,
    `<style>body{font:16px/1.5 system-ui,sans-serif;max-width:52rem;margin:2rem auto;padding:0 1rem}code{font-size:.9em}li{margin:.3rem 0}.note{color:#555}</style></head><body>`,
    `<h1>${escape(title)}</h1>`,
    `<p class="note">Queue data observed ${escape(view.observed_at || "unknown")}. This page reads the published queue snapshot and refreshes when reloaded. Interactive view: ${a(view.interactive_url, view.interactive_url)}.</p>`,
    b
      ? `<p>Batch ${escape(b.id)} (version ${escape(b.version ?? "?")}, ${escape(b.size ?? "?")} members) is the head: its staging build decides whether it lands.` +
          (attempt
            ? ` Latest staging CI attempt ${escape(attempt.id || "?")}: ${escape(attempt.conclusion || attempt.outcome || attempt.status || "unknown")}${attempt.url ? " (" + a("run", attempt.url) + ")" : ""}.`
            : "") +
          "</p>"
      : "<p>No batch is the head.</p>",
    b
      ? view.head_tasks.length
        ? `<h2>Open tasks</h2>${renderTasks(view.head_tasks)}${partialNote(view.head_tasks_complete, view.head_tasks.length, view.head_open_task_count)}`
        : noTasks(view.head_tasks_complete)
      : "",
    `<p class="note">${escape(TASK_NOTE)}</p>`,
    `<p>Batches in the order they are expected to land: ${escape(view.line.join(", ") || "none")}. One pull request's place: <code>/queue/pr/&lt;number&gt;</code>.</p>`,
    `<p class="note">Machine-readable: ${a("/queue/head.json", "https://ci-data.taucetiproject.org/queue/head.json")}.</p>`,
    "</body></html>",
  ].join("\n");
}

/** Forgejo PRs share GitHub's repository key and numbers in the published
 * data, so a Forgejo number cannot be shown without risking another PR's
 * record. Until the producer publishes forge identity, say so plainly. */
export function forgejoUnpublished(pr: string) {
  return {
    schema: QUEUE_PR_SCHEMA,
    pr,
    forge: "forgejo",
    published: false,
    found: false,
    note: "Forgejo pull requests are not published yet: the queue snapshot does not yet tell them apart from GitHub pull requests with the same number.",
    interactive_url: INTERACTIVE + pr,
  };
}

export function renderForgejoUnpublished(view: any): string {
  const title = `Merge queue (gerat): Forgejo PR #${view.pr}`;
  return [
    `<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>${escape(title)}</title></head><body>`,
    `<h1>${escape(title)}</h1>`,
    `<p>${escape(view.note)}</p>`,
    `<p>Interactive view (it shows every record under this number, from either forge): ${a(view.interactive_url, view.interactive_url)}.</p>`,
    "</body></html>",
  ].join("\n");
}
