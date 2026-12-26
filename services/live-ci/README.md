# Live CI reports

Cloudflare hosts the CI event store, repair scheduler and report API. The public
website remains on GitHub Pages. Visiting it never initiates a GitHub read.

Production is `https://ci-data.taucetiproject.org`. It starts in **shadow** mode:
the page retains its existing charts until validation and explicit activation.
The current collector and downloadable SQLite release remain available during
that transition.

## Processing and storage

Signed GitHub deliveries are archived before they enter the queue.
Up to 16 consumer invocations process at most four messages concurrently each;
this capacity does not change the separate GitHub read budget.
A sharded run directory routes job events to their repository/UTC-day fact object. Each
run attempt and job has its own identity. Terminal observations cannot be
reopened by older deliveries. Later summaries preserve metadata already enriched
by an earlier summary.

Every fact replacement commits its previous/new metric contribution and an
outbox together. Day objects apply outbox deltas with persistent receipts.
Retries across either object boundary cannot double-count.
Outbox delivery groups at most 40 updates for the same day into one request,
retaining each update's individual receipt. Overlapping batches are safe to
replay, and deployment skew falls back to individual updates.
Fact activity and dirty-day notifications return to the scheduler through durable
alarms, starting
new request chains instead of reentering ingestion. Notifications coalesce by
revision, survive failures and do not postpone an earlier scheduled alarm when
more events arrive. Daily duration/wait
distributions retain exact nearest-rank percentiles; sums and counts are
reversible. Fleet bins retain running-time integrals, queue interval boundaries,
wait distributions and Namespace picker ticks. Matching queue departures are
applied before arrivals. A trailing-wait window includes jobs completed before
the chart begins.

Active intervals advance in bounded alarm batches. Drain-only wakes never
refresh intervals: existing outbox receipts drain before the next refresh page,
and a persisted deadline starts the next sweep five minutes after one finishes.
This prevents a delivery backlog from generating more updates on every retry.
Webhook changes and completions still apply immediately. Clock-only refreshes
update the saved contribution without replacing the indexed job row. Unchanged
metadata, run records and directory mappings do not generate replacement writes.
Partition notifications track inactive/active transitions, with a daily heartbeat
while active; live counts still read the latest observed job state. Day-change
notifications coalesce for up to a minute without postponing earlier alarms.
Pending notifications and their existing revision counters survive retries and
object eviction. Delivery failures retain their independent one-minute retry.
Only dirty time bins are recalculated. SQLite computes queue peaks and exact
daily quantiles, returning compact results without loading a day's interval boundaries or timing samples
into the Worker heap. Publishing reads at most 90 materialized daily summaries,
rather than raw jobs or all historical records. Current activity publishes each
minute; changed chart generations publish every ten minutes. The current UTC day
is provisional. An unavailable or unfinished input remains explicit.
Publication runs independently of repair batches, so initial reconciliation
cannot hold up snapshots of incoming webhook activity.

Operations PR lookups retain 64 index slots. Up to four neighboring slots share
one immutable lookup object, so a batch-version change does not require a
separate upload for every slot. The existing `prs` dictionary and full member
identities remain compatible with older readers. Groups split by encoded byte
size above 256 KiB; an individual bucket retains its existing payload limit.
Dirty groups capture unchanged neighbors before upload. Publication still uses
the global four-upload limit, immutable objects before the manifest pointer,
and the existing captured-generation and scope fences.

Self-hosted jobs have their own fleet and runner-minute series. Their build
outcomes, durations and waits contribute to the same PR and merge statistics as
GitHub-hosted and Namespace jobs.
Bors membership repairs run in a separate bounded lane, independent of GitHub
quota. Staging coverage counts missing membership and pending repairs; completed
runs with unknown batch sizes remain visible as diamonds below the scatter plot.

Raw general facts are retained for 30 days and `pr-build` facts for 90 days, then
retired while their applied metrics remain. Compact daily summaries are retained
long term. Existing fact and aggregate archives expire after seven days. Closed days keep
only their compact summary and acknowledge late corrections without reopening
expired raw evidence. Raw deliveries and failed deliveries expire after 14 days; validation
copies after 30 days. Retired rendered assets expire after 14 days. Run-directory
mappings are pruned after the longest supported raw-fact window. Late events
outside these windows do not reopen historical collection.

Job webhooks supply the normal freshness path. Inventory discovers missing runs;
missing jobs for unfinished workflows are enumerated regardless of workflow type
or age. A verified empty enumeration is invalidated when the workflow changes
scheduling state. Auxiliary terminal job history remains webhook-only; historical
build-job and optional-detail enrichment expire 24 hours after the last update. Successful PR builds have
phase artifacts sampled one in twenty, with means divided by the sampled count; recent failed PR builds can receive log
classification. Optional enrichment has its own 60-request rolling hourly cap
within the dedicated monitor App's 2,000-request rolling hourly allowance. Unchanged waiting-workflow metadata
is rechecked hourly; running-job metadata retains its fifteen-minute backstop. Current state repairs take precedence.
Unresolved parent attempts expire after 24 hours from admission; retries and
re-enqueueing cannot renew that lifetime. Protected health reports this admission
time separately from retry deadlines. Satisfied and retired repair entries are
pruned automatically in bounded pages,
and inventory cannot re-admit ineligible work. Protected health exposes retired
counts by reason and the optional request count.

The trusted `ci-live-summary.yml` workflow is manual diagnosis only. It retains
OIDC authentication and a six-request reservation; its artifact search records a
completed result even when no artifact exists. Normal build completion no longer
starts a reporting runner. The legacy collector, resource refresh and SQLite
publication workflows are likewise manual analysis/export tools. Optional logs,
artifacts and commit comparisons require `collector.incremental --analysis`.
Host resource sampling runs only when the repository variable
`CI_RESOURCE_EXPERIMENT` is `1`; the normal sandbox command runs directly.

The site caches the eleven already-published SVG assets, with digest checks and
previous-chart preservation, instead of downloading the historical SQLite
release and recalculating those charts. The SQLite release remains available for
explicit analyses. Full per-module telemetry lists and ruleset snapshots are no
longer collected, and chart publication does not write an unused full-series
JSON export on each generation.

## Public contract

`GET /v1/ci/manifest.json` returns `tauceti-ci.manifest/v1`:

- `mode`: `shadow` or `live`.
- `generated_at`, `observed_at`: publication and event-receipt times.
- `current`: observed running/queued counts by runner, inventory confirmation time, computation time and truncation state.
- `groups`: independent fleet, daily, detail, queue and staging publication times,
  source cutoffs, coverage description, pending work and known gaps.
  The queue group also reports `latest_complete` (count, observation `at`, and
  `snapshot_at`) for the last complete count included in that chart, plus
  `latest_scan_incomplete`. These describe the published asset, even when newer
  live observations have arrived. A reused candidate snapshot keeps its original
  timestamp; older stored observations without that timestamp report null.
- `assets`: SVG filenames mapped to immutable revisioned URLs.
- `coverage`: enumerated inventory intervals per repository.
- `github`: rolling request/reservation accounting, budget and cooldown.

Webhook observation is **not exhaustive enumeration**: `complete` remains false.
Inventory coverage, detail completeness and rendering timestamps are distinct.
An empty observation is not proof of zero activity. The browser labels stale
coverage, preserves working images after failures and pauses polling when hidden.

Ready-to-merge history samples the committed production ai-merge-queue snapshot
once a minute when its public telemetry is configured. It counts distinct PRs
in waiting/reserved inputs or the current version of an open/head batch, excluding
removed and withdrawn members. Landed batches and superseded versions do not
count. Source timestamps are retained: polling cannot make a stopped producer
look current. Incomplete input/member/batch coverage leaves a gap. This uses the
existing telemetry store and makes no GitHub requests or queue mutations.
The chart labels and highlights its latest complete sample so a small current
backlog stays visible beside a large historical peak. Journal backfills carry
`reconstructed: true`; the rendered chart labels their cutoff explicitly.
`scripts/queue_backlog.py` prepares minute samples from a sanitized, complete
read-only queue snapshot. It uses journal admission times (not inherited
approval ages), requires every input's approval, and checks the final replay
against waiting inputs and active membership. Journal order resolves clocks
recorded before a concurrent operation; minute boundaries inside an ambiguous
timestamp interval remain incomplete. Import only the period before direct
telemetry begins through the existing bounded `/admin/import` endpoint.
Historical bors snapshots remain; installations without a production queue
continue reading bors. Bors history uses the last completed candidate snapshot while bors
scans for changes, matching the legacy report. A partial startup scan without a
completed snapshot remains a gap. Explicit partial observations break the line,
as do missing observations more than three minutes apart; isolated valid samples
remain visible. The time axis starts at the first recorded day, within the
thirty-day window. Queue snapshots were first recorded on 2026-10-04.

`GET /queue/pr/<n>` is a plain HTML page, without scripts, for one pull request's
place in the merge queue (gerat); `GET /queue/pr/<n>.json` is the same view as
`tauceti.operations.queue-pr/v1`. Both are built from the public operations
objects alone (the manifest, the queue object, the PR's lookup shard and batch
summaries), honour the public scope, make no GitHub request and never enter a
Durable Object. They show each retained approval, each staging batch the PR
joined, that batch's state, the batches expected to land before it and its
latest staging CI attempt, and link to the interactive view at
`https://taucetiproject.org/ci/#queue?pr=<n>`. Edge and browser caches keep them
for fifteen seconds. The published batch summaries do not mark the control-file
lane or emergency batches, so after the head the order is approximate. Forgejo
pull requests are published under the same repository and number as GitHub
ones, so a number used on both forges shows both records. Until the queue
publishes forge identity, `?forge=forgejo` returns a page saying Forgejo pull
requests are not published yet, with the interactive link, rather than a record
that may belong to a GitHub pull request.

Both the PR page and `GET /queue/head` (`/queue/head.json`,
`tauceti.operations.queue-head/v1`, built from the manifest and the queue object
alone) list each open task on the head batch, and the PR page also each open task
on a batch the PR is in: its kind, how long it has been open, its claim and
submission counts and the time of the last submission, the current claim's worker
alias and age, its newest releases (reason code, time and attempt length) and the
batch's latest staging CI run. Each task has a state: `looping: N attempts
rejected since the last submission` when at least three claims have been released
since its last submission (or since it opened) without delivering work, `working`
while a worker holds a live claim, and otherwise `waiting for a worker`. When the
receiver's task collection is incomplete or a batch has more open tasks than the
ten its summary carries (`open_task_count`), the pages say the list is
incomplete rather than presenting it as every open task. The counts come from the queue
publisher's `claim_history` on each open task record
(`tauceti_queue.monitoring.claim_history` in TauCetiWorker); release reasons are
published as codes, never as a worker's error text, and claim tokens are never
published. Ages are measured to the snapshot's observation time. These pages read
no object beyond the ones listed above, so their request cost is unchanged.

Assets live at `/v1/ci/assets/<revision>/<filename>`. They are uploaded before the
manifest pointer changes. Public reads use R2 only, support ETags and CORS, and
carry no GitHub credentials. `/healthz` exposes service identity/version only.
Protected `/admin/health` exposes scheduler and processing diagnostics.
`GET /admin/repairs?kind=run` returns at most 20 pending repair records.
`POST /admin/prune-repairs` checks up to 100 repairs against stored facts and
removes satisfied or policy-retired work; follow its returned cursor to scan the backlog.
`POST /admin/replay-failed` requeues up to 100 retained failed deliveries;
follow its returned cursor for additional pages. These operations require the
admin bearer token and make no GitHub requests. Successful replay moves the body
back to the normal delivery archive; duplicate messages remain idempotent.

The Operations Durable Object keeps its SQLite database under Cloudflare's 10 GiB
per-object limit. Operations `/health` reports `storage.status`: `warning` from 80%
of the limit, and `full` within 128 MiB of it. When full, ingestion returns HTTP 507
with code `storage_full` and the minute tick only retires objects, since on a full
database any allocating write breaks the object while deletes still succeed.
Published objects unreferenced for two days are retired, up to 1,000 per minute,
examining at most 20,000 rows of `ops_objects` and of `ops_object_keys` per pass
from a cursor that wraps. Reference times of reachable objects are refreshed before
publication resumes, so the two days start when an object stops being reachable.
`GET /admin/operations-storage` reports per-table rowid ranges and sampled row sizes;
`?exact=` and `?bytes=` take table names for `COUNT(*)` and a full payload scan.
`POST /admin/operations-prune` with `{"older_than_days": 7, "limit": 1000}` retires
up to 5,000 objects (never newer than two days), examining `window` rows (at most
50,000) of each table after `objects_after`/`keys_after`; pass back the returned
`cursor`. `links_after`/`links_limit` also delete links whose parent object no
longer exists, and `children_after`/`children_limit` delete `ops_children` rows
whose object no longer exists (left by a release that predates them).

`POST /admin/repair-members` processes up to eight due bors membership repairs.
`POST /admin/recompute` with `{"repo":"TauCetiProject/TauCeti","day":"2026-10-17"}`
recalculates at most forty stored self-hosted jobs using reversible metric deltas.
`changed` counts reclassified jobs and `unidentified` counts jobs still lacking host evidence.
Pass its returned `cursor` until null; retries cannot duplicate totals. These
authenticated maintenance operations do not read GitHub. After a historical
repair, a bootstrap completion checkpoint requests a fresh chart generation.

Fleet hosts are reported as `eastanglia` (Chris) and `leanfro` (tauchonki and tauchonki2).
Aliases come from permanent machine labels, broker host labels, or the runner
name; they do not change dispatch names or policy. Unidentified self-hosted jobs
remain in `self-hosted`. Older stored jobs without retained identity evidence
need a replay of archived job records to split their historical totals.
Rebuild `ci.sqlite` with the updated Tools version to retain archived runner names,
then rerun `scripts/bootstrap.py` with the original `--since` and
`--sampling-cutover` values. The added runner names change the content hashes of
those imports, so new deliveries replace their previous contributions. Existing
receipts for unchanged records remain valid. The raw database `runner_kind`
category stays `self-hosted`; only reporting derives the public alias.

After correcting historical jobs, `POST /admin/refresh-day` with
`{"day":"2026-10-22"}` materializes that day's latest aggregate and refreshes
published charts immediately. It returns the day's daily metrics for verification,
requires the admin bearer token and makes no GitHub requests.

`GET /admin/backlog` reports at most ten fact partitions, including each bounded
outbox count, receipt sequence, oldest receipt, active-job count, last drain and
refresh times, and refresh deadline/cursor. Follow the returned `cursor` with
`?cursor=...` for the next page. This admin-only read makes no GitHub requests
and does not flush or refresh facts. Counts above 10,000 are marked inexact;
`outbox_upper_bound` uses the receipt-id span without scanning the whole queue.
Inactive partitions remain included because they may still have pending receipts;
an unavailable partition returns its own error without hiding the rest of the page.
Interval refresh pauses during a delivery outage, so last-drain/refresh times
should be checked when aggregate charts become stale.
`next_alarm` reports the scheduled wake time in Unix seconds, or null if no
alarm is scheduled. To restart a stranded outbox, `POST /admin/resume-drain`
with `{"repo":"TauCetiProject/TauCeti","day":"2026-10-23"}` schedules its
normal drain alarm within one second. This requires the admin bearer token and
an allowed repository. It preserves an earlier future alarm, re-arms an elapsed
alarm, and does nothing when the outbox is empty; it never rewrites facts or receipts.

`POST /admin/discard-outbox-batch` accepts the same repository/day and permanently
abandons undelivered metric corrections for an inactive historical partition.
It refuses current/future days and partitions with active jobs or runs. Raw
facts, saved contributions, already-applied aggregates and receipt sequences
remain intact; drain alarms stop. Historical aggregates stay partial rather
than replaying the discarded work. The discard time, highest receipt ID and
exact deletion count appear in `/admin/backlog` for that partition.
Each call deletes at most 100,000 entries without replaying their contents;
repeat while `remaining` is true. Diagnostics retain the cumulative deleted count.

## Setup and bootstrap

```sh
cd services/live-ci
npm ci
npm test
python3 scripts/setup.py deploy
```

Alternatively, `python3 scripts/setup.py watch` waits for registration and
installation and performs these two finishing steps once. It checks at most
every five minutes and exits after connecting the App. This is an optional
one-time setup helper; serving reports has no host dependency.

The setup tool explicitly selects the TauCeti Cloudflare account, creates its
queues/bucket, applies retention, deploys the Worker and uploads secrets through
stdin. Private files live under `~/.config/tauceti-live-ci`, with mode 0600.

Open `https://ci-data.taucetiproject.org/setup/register` in an authenticated
GitHub browser. Create the dedicated read-only App and install it on the
organisation's fleet repositories. The callback saves credentials privately.
Then finish verification and redeploy:

```sh
python3 scripts/setup.py finish
python3 scripts/setup.py deploy
```

The App needs Actions, contents and metadata read permissions; subscriptions are
`workflow_run`, `workflow_job` and `push`. The service uses its installation
quota. The existing worker-state installation remains separate.

Build the legacy database once from an immutable archive checkout, then import:

```sh
python3 -m collector.build_db --out /path/to/bootstrap.sqlite
python3 services/live-ci/scripts/bootstrap.py --db /path/to/bootstrap.sqlite
```

Use a snapshot preceding webhook cutover. The importer preserves historical
sampling weights and running-only estimates. It streams records in bounded
batches and maintains disposable local receipts so interruptions are resumable.
Four HTTP batches run concurrently by default (`--concurrency 1` serializes
them). The completion checkpoint waits for every batch acknowledgement.
Records interleave four independent UTC days to avoid concentrating every
request on the same day object; `--interleave-days 1` restores strict recent-first
ordering. Lower `--concurrency` or pause/resume the importer if live queue age
starts growing during catch-up.
The original archives and SQLite release remain the historical export. Do not
rebuild that input database between retries of the same bootstrap operation.

To close an archive-to-webhook gap with a newer immutable database, use a new
receipt file and `--sampling-cutover 2026-10-19T01:00:00Z` (the first complete
live hour), with `--since` before the missing period. This mode imports older
runs updated since that point as well. Sample weights apply before cutover;
each observed job counts once afterwards. Unsampled run metadata records a zero
historical weight, so overlapping webhook jobs do not duplicate the sampled
cohort. Actual jobs and their timestamps remain stored, and later events retain
the cutover metadata. Completion republishes charts after every batch is saved.

Deploy the TauCeti page and summary-workflow changes through their normal PR.
No page credentials or API tokens are needed. The page remains on its fallbacks
while the service is in shadow mode.

## Validation and activation

Each hour, the service independently reads three settled run attempts through
the quota owner, after snapshotting their stored jobs. It compares job inventory,
state, runner and timestamps without repairing the reference into the mirror
first. Results are retained privately under `validation/`. Publication freshness
is required as well as agreement.

`GET /admin/activation-check` reports current readiness and comparison results.
There is no mandatory comparison waiting period. Live activation requires the
dedicated App to be configured and a report published within five minutes.
Comparisons continue after launch. To activate:

```sh
printf 'live\n' > ~/.config/tauceti-live-ci/publication-mode
python3 scripts/setup.py deploy
```

Rollback changes that file to `shadow` and redeploys. It preserves facts, repair
state and archives. Live activity can launch while historical import continues:
the browser keeps the site's complete static charts until bootstrap sends its
completion checkpoint. Import prioritizes recent runs and overlaps four event
deliveries at a time; it consumes no GitHub quota. Current inventory and missing
run metadata take priority over older job and detail repairs within the same
2,000-request rolling budget.
Current inventory and stale active runs also precede old inventory pages, so
initial catch-up cannot starve activity reconciliation.

Keep existing collection/publication schedules during rollout. Retire overlapping
collection schedules only after live
freshness and archival/export continuity have been verified; manual backfills
and SQLite export must remain available.

Tests cover transactional replay, reordered deliveries, attempts, exact
percentiles, phase corrections, synthetic queued cancellations, quota pauses,
HMAC authentication, closed-day migration and public-read isolation. A production
archive cohort is checked against the existing Python daily/fleet calculations.
The 1x/10x fixture checks contribution growth and independence from retained
history. Its local timings are not evidence of Cloudflare network capacity;
observe production queue age, request usage, storage and processing costs during
rollout before asserting a production throughput limit.

The operations jobs report includes per-pool activity computed before the public
job-list limits: running and waiting counts, oldest running/waiting references,
latest observed completion and rolling 1/3/24-hour outcome counts. A rebuildable
Facts index backfills in pages of 100; coverage remains partial until every
source finishes. Completion windows end at the latest whole minute and advance
from cached minute bins on publisher ticks, without GitHub discovery requests.
Success, failure (including timeout), cancellation, skip and other outcomes stay
separate. Counts cover retained observations, not an assertion of full GitHub
inventory. Raw fact retirement removes the corresponding index records.

The jobs report also exposes `pool_activity.fleet_pr` for TauCeti's
`pr-build.yml` pull request `sandboxed-build` jobs. Requested labels
`tauceti-fleet-pr` and `tauceti-fleet-pr-priority` select `ordinary` and
`priority`. Ambiguous or unidentified jobs appear under `unknown`; other
known platforms and estimated jobs are excluded. Each group reports running,
waiting, cumulative waits of at least 1/4/6 hours, the oldest known live
creation time, undated waits, stale waits and assigned starts in the last
complete 60 minutes (including jobs already finished). Age thresholds and
starts advance at whole minutes through the reported UTC boundary. Stale
waits follow the same whole-hour rule as pool activity. Missing observations
or failed refreshes set `partial`. These counts can highlight unequal waits;
they do not identify which runner could have served a job.

Queue batches may include a boolean `sealed` independently of `state`: `open` with
`sealed: true` denotes the fixed-membership successor being prepared behind the head.
The optional numeric `settings.sealed_successor_min_members` reports its size threshold
(100 by default; zero disables future successor sealing). Older publishers may omit
both fields; ingestion retains strict validation of every supplied field.


The prepared operations jobs object includes a per-repository `backlog` summary
from retained run and job facts, before run/job/partition detail limits. It
separates pending and queued workflows from verified stuck records and records
without confirmed active jobs. A stuck classification requires a verified
empty/terminal attempt, no active jobs or placeholders, and 90 minutes without
a run transition. Age alone never removes a pending, waiting or requested
workflow. Unknown job inventory is reported separately; this summary neither
cancels nor dispatches work.

Known GitHub zombies are left out of every waiting figure. A job not running
24 hours after it was created, a workflow queued with no jobs 24 hours after it
was created, and a queued or in-progress workflow whose remaining jobs are all
such jobs, are counted only in `stale_waiting_jobs` and the per-category `stale`
count. They are never in `waiting_jobs`, `queued`, `stuck` or
`oldest_waiting_at`. GitHub cancels self-hosted jobs queued that long, so such
records never start and hold no runner; some are completions the service
missed. Facts snapshots carry creation hours, and the publication classifies
them by its own clock, so a quiet partition's records still age out. We never
file GitHub support requests about zombie runs; see TauCetiWorker
`docs/queue/github-zombie-runs.md`.
Counts include only the latest retained attempt, and missing or pending source
partitions make coverage partial. Existing partition reconciliation refreshes
quiet cached partitions after an upgrade. Summary reads make no GitHub requests.
Every hour, the existing metadata inventory also reconciles pending
workflows created in the previous 24 hours. It shares the existing quota and
retry/splitting machinery, remains below urgent active-run repair in priority,
and does not enumerate job details. Short filtered pages do not establish the
end of an inventory. Observed waiting/running jobs take precedence when their
parent workflow state lags.

Queue attempts may include the controller's dispatch metadata (`sent_at`, `dispatch_retry_at`,
`request_id`, `dispatch_state`, `dispatch_error`, `dispatch_retryable`), and tasks a qualified
`task_binding` (`tauceti-queue.task-binding/v1`: Forgejo source, GitHub execution, policy digest
and queue epoch, or `tauceti-queue.mixed-task/v1` for a GitHub-retained task whose members may
come from either forge: GitHub and Forgejo identities, policy digest and epoch). A publisher that cannot parse a task's stored binding sends `task_binding: null`
with `identity_coverage: "invalid"`. Older publishers may omit all of these fields; ingestion
retains strict validation of every supplied field.
