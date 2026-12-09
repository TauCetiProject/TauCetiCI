import { test } from "node:test";
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { build } from "esbuild";
import { Miniflare, convertV4MiniflareOptions } from "miniflare";

const repo = "TauCetiProject/TauCeti";
const code = await build({
  entryPoints: ["src/queue-pr.ts"],
  bundle: true,
  platform: "node",
  format: "esm",
  write: false,
});
const { queuePr, queueHead, renderQueuePr, renderQueueHead, renderTasks, taskAttempts, QUEUE_PR_ROUTE, QUEUE_HEAD_ROUTE } = await import(
  "data:text/javascript;base64," + Buffer.from(code.outputFiles[0].text).toString("base64")
);

const sha = (c) => c.repeat(40);
const hex = (n) => n.toString(16).padStart(64, "0");

/** Public objects shaped like production's: batch 1453 (two members, open)
 * behind head 1443 and sealed 1450. */
function published(scope, overrides = {}) {
  const objects = new Map();
  const ref = (n, value) => {
    const url = `/v1/operations/objects/${scope}/${hex(n)}.json`;
    objects.set(url, value);
    return { url };
  };
  const batch = (id, state, sealed, extra = {}) => ({
    id: String(id),
    repository: repo,
    state,
    sealed,
    size: 2,
    version: 2,
    tip: sha("c"),
    created_at: "2026-11-30T00:21:01Z",
    sealed_at: null,
    first_dispatch_at: null,
    landed_at: null,
    latest_attempt: null,
    ...extra,
  });
  const shardFor = new Map();
  shardFor.set(47708 % 64, {
    schema: "tauceti.operations.prs/v1",
    prs: {
      [repo + "#47708"]: {
        repository: repo,
        pr: "47708",
        inputs: [
          {
            id: "27663",
            accepted_head: sha("1"),
            approved_at: "2026-11-30T00:26:30Z",
            batch_id: "1453",
            landed_at: null,
            landed_commit: null,
            no_repair: true,
            pr: "47708",
            repository: repo,
            state: "inserted",
            title: "feat: tag <nightly> builds",
          },
        ],
        members: [
          {
            batch_id: "1453",
            batch_version: 2,
            accepted_head: sha("1"),
            commit: sha("3"),
            commit_url: `https://github.com/${repo}/commit/${sha("3")}`,
            disposition: "clean_replay",
            explanation: "",
            inserted_at: "2026-11-30T00:26:32Z",
            landed_at: null,
            removed: false,
            withdrawn: false,
            title: "feat: tag <nightly> builds",
          },
          {
            batch_id: "900",
            batch_version: 4,
            accepted_head: sha("0"),
            commit: sha("9"),
            commit_url: "javascript:alert(1)",
            disposition: "removed",
            explanation: "<script>x</script>",
            inserted_at: "2026-11-01T00:00:00Z",
            landed_at: null,
            removed: true,
            withdrawn: false,
          },
        ],
      },
    },
  });
  const prShards = Array.from({ length: 64 }, (_, i) =>
    ref(1000 + i, shardFor.get(i) || { schema: "tauceti.operations.prs/v1", prs: {} }),
  );
  const batchShards = Array.from({ length: 64 }, (_, i) =>
    ref(2000 + i, {
      schema: "tauceti.operations.batches/v1",
      batches: i === 900 % 64 ? [batch(900, "rejected", true, { landed_at: null })] : [],
    }),
  );
  const queue = {
    schema: "tauceti.operations.queue/v1",
    observed_at: "2026-11-30T02:15:49Z",
    computed_at: "2026-11-30T02:15:51Z",
    canonical_sha: sha("5"),
    scope: { repositories: [repo] },
    active_batch_ids: ["1443", "1454", "1453", "1450"],
    batches: [
      batch(1443, "head", true, {
        latest_attempt: { id: "480", version: 105, outcome: "pending", url: "https://github.com/x/y/actions/runs/1" },
      }),
      batch(1454, "open", false),
      batch(1453, "open", false),
      batch(1450, "open", true),
    ],
    pr_shards: prShards,
    batch_shards: batchShards,
    ...overrides,
  };
  const manifest = {
    schema: "tauceti.operations.manifest/v1",
    scope,
    domains: { queue: ref(1, queue) },
  };
  objects.set("/v1/operations/manifest.json", manifest);
  return objects;
}

const reader = (objects) => async (path) => objects.get(path) ?? null;

test("route accepts only numeric PR paths", () => {
  assert.deepEqual([..."/queue/pr/47708".match(QUEUE_PR_ROUTE)].slice(1), ["47708", undefined]);
  assert.equal("/queue/pr/47708.json".match(QUEUE_PR_ROUTE)[2], ".json");
  for (const bad of ["/queue/pr/", "/queue/pr/abc", "/queue/pr/1/2", "/queue/pr/1234567890"])
    assert.equal(QUEUE_PR_ROUTE.test(bad), false, bad);
});

test("a member's batch, its place in line and its history are reported", async () => {
  const scope = "a".repeat(64);
  const { status, view } = await queuePr(reader(published(scope)), scope, "47708");
  assert.equal(status, 200);
  assert.equal(view.found, true);
  assert.equal(view.head_batch, "1443");
  assert.deepEqual(view.line, ["1443", "1450", "1453", "1454"]);
  assert.deepEqual(view.batches["1453"].ahead, ["1443", "1450"]);
  assert.equal(view.batches["1453"].place_in_line, 2);
  assert.equal(view.batches["900"].state, "rejected"); // read from its batch shard
  assert.equal(view.prs[0].inputs[0].no_repair, true);
  assert.equal(view.prs[0].title, "feat: tag <nightly> builds");
  assert.equal(view.interactive_url, "https://taucetiproject.org/ci/#queue?pr=47708");
  const html = renderQueuePr(view);
  assert.match(html, /Batch 1453 \(version 2\): a member/);
  assert.match(html, /expected after batches 1443, 1450/);
  assert.match(html, /feat: tag &lt;nightly&gt; builds/);
  assert.doesNotMatch(html, /<script/i);
  assert.doesNotMatch(html, /javascript:/);
  assert.match(html, /&lt;script&gt;x&lt;\/script&gt;/);
  assert.match(html, /Batch: rejected; no longer in line\./);
  assert.equal(view.batches_truncated, false);
});

test("the head batch reports its CI attempt", async () => {
  const scope = "a".repeat(64);
  const objects = published(scope);
  const shard = objects.get(`/v1/operations/objects/${scope}/${hex(1000 + (47708 % 64))}.json`);
  shard.prs[repo + "#47708"].members[0].batch_id = "1443";
  const { view } = await queuePr(reader(objects), scope, "47708");
  assert.equal(view.batches["1443"].place_in_line, 0);
  const html = renderQueuePr(view);
  assert.match(html, /the head: its staging build decides/);
  assert.match(html, /Latest staging CI attempt 480: pending \(<a href="https:\/\/github.com\/x\/y\/actions\/runs\/1">run<\/a>\)/);
});

const task = (id, history, extra = {}) => ({
  id: String(id),
  kind: "repair",
  batch_id: "1443",
  state: "open",
  created_at: "2026-11-29T11:15:49Z",
  claim_history: history,
  ...extra,
});
const looping = {
  claims: 49,
  submissions: 0,
  last_submission_at: null,
  releases_since_submission: 48,
  recent_releases: [
    { reason: "agent_failed", claimed_at: "2026-11-30T01:30:00Z", released_at: "2026-11-30T01:50:30Z" },
    { reason: "agent_failed", claimed_at: "2026-11-30T01:05:00Z", released_at: "2026-11-30T01:25:00Z" },
  ],
};

test("open tasks on the head say whether they are working, looping or waiting", async () => {
  const scope = "a".repeat(64);
  const objects = published(scope);
  const queue = objects.get(`/v1/operations/objects/${scope}/${hex(1)}.json`);
  queue.batches[0].active_tasks = [
    task(2165, looping),
    task(2166, { claims: 1, submissions: 0, last_submission_at: null, releases_since_submission: 0, recent_releases: [] }),
    task(2167, {
      claims: 3,
      submissions: 1,
      last_submission_at: "2026-11-30T01:00:00Z",
      releases_since_submission: 2,
      recent_releases: [{ reason: "expired", claimed_at: "2026-11-30T01:10:00Z", released_at: "2026-11-30T01:40:00Z" }],
    }),
    task(2168, { claims: 2, submissions: 1, last_submission_at: "2026-11-30T02:00:00Z", releases_since_submission: 0, recent_releases: [{ reason: "submitted", claimed_at: "2026-11-30T01:10:00Z", released_at: "2026-11-30T02:00:00Z" }] }),
    task(2169, looping, { state: "submitted" }),
  ];
  queue.claims = [
    { batch_id: "1443", task_id: "2165", operation: "task", worker: "queue-worker-0123456789ab", created_at: "2026-11-30T02:00:49Z", expires_at: "2026-11-30T03:00:00Z" },
    { batch_id: "1443", task_id: "2166", operation: "task", worker: "queue-worker-ba9876543210", created_at: "2026-11-30T02:10:49Z", expires_at: "2026-11-30T03:00:00Z" },
    // Expired before the observation: not a current claim.
    { batch_id: "1443", task_id: "2167", operation: "task", worker: "queue-worker-ffffffffffff", created_at: "2026-11-30T01:00:00Z", expires_at: "2026-11-30T02:00:00Z" },
  ];
  const { view } = await queuePr(reader(objects), scope, "47708");
  const byId = Object.fromEntries(view.head_tasks.map((t) => [t.id, t]));
  assert.deepEqual(Object.keys(byId), ["2165", "2166", "2167", "2168"]);
  assert.equal(byId["2165"].state, "looping");
  assert.equal(byId["2165"].summary, "looping: 48 attempts rejected since the task opened; another attempt is running");
  assert.equal(byId["2165"].open_seconds, 15 * 3600);
  assert.equal(byId["2165"].current_claim.seconds, 15 * 60);
  assert.equal(byId["2165"].recent_releases[0].seconds, 20 * 60 + 30);
  assert.equal(byId["2165"].latest_ci_attempt.url, "https://github.com/x/y/actions/runs/1");
  assert.equal(byId["2166"].summary, "working (first attempt)");
  assert.equal(byId["2167"].state, "waiting");
  assert.equal(byId["2167"].current_claim, null);
  // A submission newer than every release but no live claim: the controller has already handled
  // it (a checkpoint shares its release's time, a late result is rejected), so nothing is working.
  assert.equal(byId["2168"].state, "waiting");
  const html = renderQueuePr(view);
  assert.match(html, /<h3>Head batch 1443<\/h3>/);
  assert.match(html, /Task 2165 \(repair\): looping: 48 attempts rejected since the task opened/);
  assert.match(html, /Open 15h 0m/);
  assert.match(html, /Claimed 49 times; 0 submissions\./);
  assert.match(html, /Current claim: queue-worker-0123456789ab, running 15m/);
  assert.match(html, /<code>agent_failed<\/code> 2026-11-30T01:50:30Z after 20m/);
  assert.match(html, /Task 2167 \(repair\): waiting for a worker<\/strong>\. .*No worker holds it\./);
  // A member of the head batch sees its open tasks under its own batch too.
  const shard = objects.get(`/v1/operations/objects/${scope}/${hex(1000 + (47708 % 64))}.json`);
  shard.prs[repo + "#47708"].members[0].batch_id = "1443";
  const member = await queuePr(reader(objects), scope, "47708");
  assert.equal(member.view.batches["1443"].open_tasks.length, 4);
  assert.match(renderQueuePr(member.view), /Open tasks on this batch:<ul>/);
  // The head page reads the manifest and queue object alone.
  const reads = [];
  const counting = async (path) => (reads.push(path), objects.get(path) ?? null);
  const head = await queueHead(counting, scope);
  assert.equal(reads.length, 2);
  assert.equal(head.view.head_batch, "1443");
  assert.equal(head.view.head_tasks.length, 4);
  const page = renderQueueHead(head.view);
  assert.match(page, /Batch 1443 \(version 2, 2 members\) is the head/);
  assert.match(page, /looping: 48 attempts rejected/);
  assert.doesNotMatch(page, /<script/i);
});

test("a task without published history is shown without a guessed state", () => {
  const view = taskAttempts(task(1, undefined), [], null, "2026-11-30T02:15:49Z");
  assert.equal(view.state, "unknown");
  assert.equal(view.claims, null);
  const escaped = taskAttempts(task(2, { ...looping, recent_releases: [{ reason: "<b>x</b>" }] }), [], null, null);
  assert.equal(escaped.open_seconds, null);
  assert.equal(escaped.recent_releases[0].reason, "<b>x</b>");
});

test("a checkpoint or a late rejected submission without a live claim is not working", () => {
  const observed = "2026-11-30T02:15:49Z";
  const checkpoint = taskAttempts(
    task(1, { claims: 2, submissions: 1, last_submission_at: "2026-11-30T02:00:00Z", releases_since_submission: 0, recent_releases: [{ reason: "repair-checkpoint", claimed_at: "2026-11-30T01:30:00Z", released_at: "2026-11-30T02:00:00Z" }] }),
    [],
    null,
    observed,
  );
  assert.equal(checkpoint.state, "waiting");
  const late = taskAttempts(
    task(2, { claims: 2, submissions: 1, last_submission_at: "2026-11-30T02:10:00Z", releases_since_submission: 1, recent_releases: [{ reason: "expired", claimed_at: "2026-11-30T01:00:00Z", released_at: "2026-11-30T02:00:00Z" }] }),
    [],
    null,
    observed,
  );
  assert.equal(late.state, "waiting");
});

test("claim expiry and order compare instants, not strings", () => {
  const history = { claims: 1, submissions: 0, last_submission_at: null, releases_since_submission: 0, recent_releases: [] };
  // "12:06:00Z" sorts after "12:06:00.100000Z" as a string but is earlier.
  const expired = taskAttempts(task(1, history), [{ task_id: "1", worker: "w", created_at: "2026-11-30T11:00:00Z", expires_at: "2026-11-30T12:06:00Z" }], null, "2026-11-30T12:06:00.100000Z");
  assert.equal(expired.current_claim, null);
  assert.equal(expired.state, "waiting");
  const atObservation = taskAttempts(task(1, history), [{ task_id: "1", worker: "w", created_at: "2026-11-30T11:00:00Z", expires_at: "2026-11-30T12:06:00.000Z" }], null, "2026-11-30T12:06:00Z");
  assert.equal(atObservation.current_claim, null);
  const live = taskAttempts(task(1, history), [{ task_id: "1", worker: "w", created_at: "2026-11-30T11:00:00Z", expires_at: "2026-11-30T12:06:00.200000Z" }], null, "2026-11-30T12:06:00.100000Z");
  assert.equal(live.state, "working");
  const newest = taskAttempts(
    task(1, history),
    [
      { task_id: "1", worker: "older", created_at: "2026-11-30T12:00:00.500000Z", expires_at: "2026-11-30T13:00:00Z" },
      { task_id: "1", worker: "newer", created_at: "2026-11-30T12:00:01Z", expires_at: "2026-11-30T13:00:00Z" },
    ],
    null,
    "2026-11-30T12:06:00Z",
  );
  assert.equal(newest.current_claim.worker, "newer");
});

test("a claim whose expiry or observation time is unknown is not live, and microseconds count", () => {
  const history = { claims: null, submissions: null, last_submission_at: "2026-11-30T01:00:00Z", releases_since_submission: 0, recent_releases: [] };
  const claim = (expires_at) => [{ task_id: "1", worker: "w", created_at: "2026-11-30T11:00:00Z", expires_at }];
  assert.equal(taskAttempts(task(1, history), claim(undefined), null, "2026-11-30T12:00:00Z").current_claim, null);
  assert.equal(taskAttempts(task(1, history), claim("2026-11-30T13:00:00Z"), null, null).current_claim, null);
  // Same millisecond, later microsecond: still live.
  assert.notEqual(taskAttempts(task(1, history), claim("2026-11-30T12:06:00.100999Z"), null, "2026-11-30T12:06:00.100001Z").current_claim, null);
  assert.equal(taskAttempts(task(1, history), claim("2026-11-30T12:06:00.100001Z"), null, "2026-11-30T12:06:00.100999Z").current_claim, null);
  // An unknown claim count is not a first attempt; the last submission still shows.
  const view = taskAttempts(task(1, history), claim("2026-11-30T13:00:00Z"), null, "2026-11-30T12:00:00Z");
  assert.equal(view.summary, "working");
  assert.match(renderTasks([view]), /Last submission 2026-11-30T01:00:00Z\./);
});

test("an incomplete task list is never shown as complete", async () => {
  const scope = "a".repeat(64);
  const history = { claims: 1, submissions: 0, last_submission_at: null, releases_since_submission: 0, recent_releases: [] };
  // More open tasks than the summary carries.
  let objects = published(scope);
  let queue = objects.get(`/v1/operations/objects/${scope}/${hex(1)}.json`);
  queue.batches[0].active_tasks = Array.from({ length: 10 }, (_, i) => task(3000 + i, history));
  queue.batches[0].open_task_count = 12;
  let head = await queueHead(reader(objects), scope);
  assert.equal(head.view.head_tasks_complete, false);
  assert.equal(head.view.head_open_task_count, 12);
  assert.match(renderQueueHead(head.view), /showing 10 of 12 open tasks; there may be more/);
  // An older summary without the count, at the cap.
  delete queue.batches[0].open_task_count;
  head = await queueHead(reader(objects), scope);
  assert.equal(head.view.head_tasks_complete, false);
  // The task collection lost records to retention: even an empty list is qualified.
  objects = published(scope);
  queue = objects.get(`/v1/operations/objects/${scope}/${hex(1)}.json`);
  queue.batches[0].active_tasks = [];
  queue.collection_complete = { tasks: false };
  head = await queueHead(reader(objects), scope);
  assert.equal(head.view.head_tasks_complete, false);
  assert.match(renderQueueHead(head.view), /No open tasks published; the published task data is incomplete/);
  const pr = await queuePr(reader(objects), scope, "47708");
  assert.equal(pr.view.head_tasks_complete, false);
  assert.match(renderQueuePr(pr.view), /No open tasks published; the published task data is incomplete/);
  // A member of a batch with no published tasks is told the data is incomplete too.
  const shard = objects.get(`/v1/operations/objects/${scope}/${hex(1000 + (47708 % 64))}.json`);
  shard.prs[repo + "#47708"].members[0].batch_id = "1443";
  const member = await queuePr(reader(objects), scope, "47708");
  assert.equal(member.view.batches["1443"].tasks_complete, false);
  assert.match(renderQueuePr(member.view), /No open tasks published for this batch; the published task data is incomplete/);
  // A complete list says so plainly.
  queue.collection_complete = { tasks: true };
  queue.batches[0].open_task_count = 0;
  head = await queueHead(reader(objects), scope);
  assert.equal(head.view.head_tasks_complete, true);
  assert.match(renderQueueHead(head.view), /<p>No open tasks\.<\/p>/);
});

test("the head route", () => {
  assert.equal(QUEUE_HEAD_ROUTE.test("/queue/head"), true);
  assert.equal("/queue/head.json".match(QUEUE_HEAD_ROUTE)[1], ".json");
  assert.equal(QUEUE_HEAD_ROUTE.test("/queue/head/1"), false);
});

test("an unknown PR, a withdrawn scope and missing objects", async () => {
  const scope = "a".repeat(64);
  const unknown = await queuePr(reader(published(scope)), scope, "12");
  assert.equal(unknown.status, 200);
  assert.equal(unknown.view.found, false);
  assert.match(renderQueuePr(unknown.view), /no retained record of PR #12/);
  assert.equal((await queuePr(reader(published(scope)), "b".repeat(64), "47708")).status, 503);
  assert.equal((await queuePr(reader(new Map()), scope, "47708")).status, 503);
  // An object URL outside the current scope is never read.
  const foreign = published(scope);
  foreign.get("/v1/operations/manifest.json").domains.queue.url = `/v1/operations/objects/${"b".repeat(64)}/${hex(1)}.json`;
  assert.equal((await queuePr(reader(foreign), scope, "47708")).status, 503);
});

test("the Worker serves the page from R2 alone", async (t) => {
  const mf = new Miniflare(
    convertV4MiniflareOptions({
      modules: true,
      script: readFileSync("dist/index.js", "utf8"),
      compatibilityDate: "2026-10-15",
      durableObjects: {
        DIRECTORIES: { className: "RunDirectory", useSQLite: true },
        FACTS: { className: "FactPartition", useSQLite: true },
        DAYS: { className: "DayAggregate", useSQLite: true },
        CONTROL: { className: "Control", useSQLite: true },
        OPERATIONS: { className: "Operations", useSQLite: true },
      },
      r2Buckets: ["ARCHIVE"],
      queueProducers: { EVENTS: "events" },
      bindings: {
        ALLOWED_REPOSITORIES: JSON.stringify([repo]),
        OPERATIONS_PUBLIC_REPOSITORIES: JSON.stringify([repo]),
        PUBLIC_ORIGIN: "https://taucetiproject.org",
        PUBLICATION_MODE: "shadow",
      },
      outboundService: async () => {
        throw new Error("no outbound requests");
      },
    }),
  );
  t.after(() => mf.dispose());
  const scope = createHash("sha256")
    .update(JSON.stringify({ repositories: [repo], hosts: "[]" }))
    .digest("hex");
  const bucket = await mf.getR2Bucket("ARCHIVE");
  const missing = await mf.dispatchFetch("https://example.com/queue/pr/47708");
  assert.equal(missing.status, 503);
  await missing.text();
  for (const [path, value] of published(scope)) await bucket.put("public" + path, JSON.stringify(value));
  const page = await mf.dispatchFetch("https://example.com/queue/pr/47708");
  assert.equal(page.status, 200);
  assert.match(page.headers.get("content-type"), /text\/html/);
  assert.equal(page.headers.get("cache-control"), "public,max-age=15");
  assert.match(await page.text(), /Merge queue \(gerat\): PR #47708/);
  const data = await mf.dispatchFetch("https://example.com/queue/pr/47708.json");
  assert.equal(data.headers.get("access-control-allow-origin"), "*");
  const view = await data.json();
  assert.equal(view.schema, "tauceti.operations.queue-pr/v1");
  assert.deepEqual(view.batches["1453"].ahead, ["1443", "1450"]);
  const head = await mf.dispatchFetch("https://example.com/queue/pr/47708", { method: "HEAD" });
  assert.equal(head.status, 200);
  assert.equal((await mf.dispatchFetch("https://example.com/queue/pr/x")).status, 404);
  const headPage = await mf.dispatchFetch("https://example.com/queue/head");
  assert.equal(headPage.status, 200);
  assert.match(await headPage.text(), /Merge queue \(gerat\): head batch/);
  const headData = await (await mf.dispatchFetch("https://example.com/queue/head.json")).json();
  assert.equal(headData.schema, "tauceti.operations.queue-head/v1");
  assert.equal(headData.head_batch, "1443");
  const forgejo = await mf.dispatchFetch("https://example.com/queue/pr/47708?forge=forgejo");
  assert.equal(forgejo.status, 200);
  const forgejoText = await forgejo.text();
  assert.match(forgejoText, /Forgejo pull requests are not published yet/);
  assert.match(forgejoText, /https:\/\/taucetiproject.org\/ci\/#queue\?pr=47708/);
  assert.doesNotMatch(forgejoText, /feat: tag/);
  const forgejoJson = await (await mf.dispatchFetch("https://example.com/queue/pr/47708.json?forge=forgejo")).json();
  assert.equal(forgejoJson.published, false);
  assert.equal((await mf.dispatchFetch("https://example.com/queue/pr/47708?forge=gitlab")).status, 400);
  assert.equal((await mf.dispatchFetch("https://example.com/queue/pr/47708?forge=github")).status, 200);
  // Unreadable published data is a format-appropriate 503, never cached.
  await bucket.put("public/v1/operations/manifest.json", "{not json");
  const broken = await mf.dispatchFetch("https://example.com/queue/pr/48000.json");
  assert.equal(broken.status, 503);
  assert.equal(broken.headers.get("cache-control"), "no-store");
  assert.equal((await broken.json()).error, "Queue data could not be read");
});
