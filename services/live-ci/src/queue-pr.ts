/**
 * A plain, script-free page for one pull request's place in the merge queue
 * (`/queue/pr/<n>` and `/queue/pr/<n>.json`). It reads only the public
 * operations objects the website already reads: the manifest, the queue
 * domain object, the PR's lookup shard and, for the batches it names, the
 * batch summaries. It makes no GitHub request and never enters a Durable
 * Object.
 */

export const QUEUE_PR_ROUTE = /^\/queue\/pr\/(\d{1,9})(\.json)?$/;
export const QUEUE_PR_SCHEMA = "tauceti.operations.queue-pr/v1";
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
  const batch = (id: string) => {
    const summary = batchSummary(summaries.get(id));
    const place = order.indexOf(id);
    return summary
      ? {
          ...summary,
          place_in_line: place < 0 ? null : place,
          ahead: place < 0 ? [] : order.slice(0, place),
        }
      : { id, state: null, place_in_line: null, ahead: [] };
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
      out.push(line + "</li>");
    }
    if (!pr.members.length) out.push("<li>Not in a staging batch.</li>");
    out.push("</ul>");
  }
  out.push(
    `<h2>Queue</h2><p>Batches in the order they are expected to land: ${escape(view.line.join(", ") || "none")}. ${escape(view.line_note)}</p>`,
    view.batches_truncated ? `<p class="note">Details of some older batches were not read; see the interactive view.</p>` : "",
    `<p class="note">${escape(view.forge_note)} The pull request's live head is not part of this data: a commit pushed after the accepted revision does not land with its batch.</p>`,
    `<p class="note">Machine-readable: ${a(`/queue/pr/${view.pr}.json`, `https://ci-data.taucetiproject.org/queue/pr/${view.pr}.json`)}.</p>`,
    "</body></html>",
  );
  return out.join("\n");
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
