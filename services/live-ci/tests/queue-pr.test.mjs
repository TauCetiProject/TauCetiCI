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
const { queuePr, renderQueuePr, QUEUE_PR_ROUTE } = await import(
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
