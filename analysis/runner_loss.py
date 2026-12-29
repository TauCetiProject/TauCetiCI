"""Report correlated Fleet disconnects in saved TauCeti Actions job pages."""

from __future__ import annotations

import argparse
from bisect import bisect_left, bisect_right
from collections import Counter, defaultdict, deque
from datetime import datetime, timezone
import json
from pathlib import Path
import re
import subprocess

REPO = "TauCetiProject/TauCeti"
API = f"https://api.github.com/repos/{REPO}"
MESSAGE = (
    "The self-hosted runner lost communication with the server. Verify the machine is running "
    "and has a healthy network connection. Anything in your workflow that terminates the runner "
    "process, starves it for CPU/Memory, or blocks its network access can cause this error."
)


def lookup(check):
    # Only the decimal ID from a verified check URL enters this fixed repository route.
    try:
        raw = subprocess.check_output(
            ["gh", "api", "--hostname", "github.com",
             f"repos/{REPO}/check-runs/{check}/annotations?per_page=100"],
            timeout=20, stderr=subprocess.DEVNULL,
        )
        return json.loads(raw)
    except (OSError, ValueError, subprocess.SubprocessError):
        return None


def evidence(annotations):
    """Unknown on unavailable evidence, malformed responses or a possibly truncated page."""
    if not isinstance(annotations, list) or not all(
        isinstance(a, dict) and a.get("annotation_level") in ("failure", "notice", "warning")
        and isinstance(a.get("path"), str) and isinstance(a.get("message"), str)
        and type(a.get("start_line")) is int and type(a.get("end_line")) is int
        and 0 < a["start_line"] <= a["end_line"] for a in annotations
    ):
        return None
    if any(a.get("annotation_level") == "failure" and a.get("path") == ".github"
           and a.get("start_line") == a.get("end_line") == 1
           and a.get("message") == MESSAGE for a in annotations):
        return True
    return False if len(annotations) < 100 else None


def timestamp(text):
    if not isinstance(text, str):
        return None
    try:
        value = datetime.fromisoformat(text.replace("Z", "+00:00"))
        return value.astimezone(timezone.utc) if value.tzinfo else None
    except (ValueError, OverflowError):
        return None


def check_id(job):
    match = re.fullmatch(re.escape(API) + r"/check-runs/([1-9][0-9]*)", str(job.get("check_run_url")))
    return match[1] if match else None


def candidate(job):
    """Retain only immutable, terminal Fleet PR jobs. Never infer a PR from a dispatch SHA."""
    if not isinstance(job, dict) or job.get("status") != "completed" or job.get("name") not in (
        "pr-build / sandboxed-build", "sandboxed-build"
    ) or not isinstance(job.get("conclusion"), str):
        return None
    runner = job.get("runner_name")
    fleet = re.fullmatch(r"fleet-([0-9a-f]{12})-[0-9a-f]{16}", str(runner))
    title = re.fullmatch(r"pr-build (?:pr=([1-9][0-9]{0,9}) head=[0-9a-f]{40}|([1-9][0-9]{0,9}))",
                         str(job.get("workflow_name")))
    jid, run = job.get("id"), job.get("run_id")
    end = timestamp(job.get("completed_at"))
    if not (fleet and title and end and type(jid) is int and jid > 0 and type(run) is int and run > 0
            and job.get("url") == f"{API}/actions/jobs/{jid}"
            and job.get("run_url") == f"{API}/actions/runs/{run}"):
        return None
    return (fleet[1], end, runner, int(title[1] or title[2]), run, job.get("conclusion"),
            timestamp(job.get("started_at")), check_id(job))


def bursts(losses, jobs):
    """Earliest qualifying window wins. Keep sliding past isolated early losses."""
    pending = deque()
    counts = Counter()
    groups = []
    for row in losses:
        if groups and (row[0] - groups[-1][0][0]).total_seconds() <= 120:
            groups[-1].append(row)
            continue
        while pending and (row[0] - pending[0][0]).total_seconds() > 120:
            previous = pending.popleft()[2]
            counts[previous] -= 1
            if not counts[previous]:
                del counts[previous]
        pending.append(row)
        counts[row[2]] += 1
        # Fleet assigns ephemeral runner names. Count distinct instances, even on repeat jobs.
        if len(counts) >= 3:
            groups.append(list(pending))
            pending.clear()
            counts.clear()
    if not groups:
        return []
    intervals = [(r[6], r[0]) for r in jobs if r[6] and r[6] < r[0]]
    starts = sorted(a for a, _ in intervals)
    ends = sorted(b for _, b in intervals)
    successes = [r for r in jobs if r[5] == "success"]
    success_times = [r[0] for r in successes]
    result = []
    for group in groups:
        first, last = group[0][0], group[-1][0]
        # Jobs visible immediately before the first loss (start < first <= end).
        concurrent = bisect_left(starts, first) - bisect_left(ends, first)
        index = bisect_right(success_times, last)
        next_success = None
        if index < len(successes):
            end, jid, _, pr, run, *_ = successes[index]
            next_success = {"at": end.isoformat(), "job": jid, "pr": pr, "run": run}
        result.append({"first": first.isoformat(), "last": last.isoformat(),
                       "jobs": [row[1] for row in group], "prs": sorted({row[3] for row in group}),
                       "observed_concurrent_at_first": concurrent, "next_host_success": next_success})
    return result


def report(jobs, annotations, max_lookups=0):
    unique = {}
    owners = {}
    excluded = set()
    ignored = 0
    for job in jobs:
        row = candidate(job)
        if row is None:
            # A different terminal identity for the same repository job ID
            # contradicts a qualifying snapshot even if this one isn't Fleet.
            if isinstance(job, dict) and job.get("status") == "completed":
                jid = job.get("id")
                if type(jid) is int and job.get("url") == f"{API}/actions/jobs/{jid}":
                    excluded.add(jid)
                    check = check_id(job)
                    if check and owners.setdefault(check, jid) != jid:
                        owners[check] = None
            ignored += 1
            continue
        jid = job["id"]
        # Discarded conflicts must still prevent reuse of their annotation evidence.
        check = row[-1]
        if check and owners.setdefault(check, jid) != jid:
            owners[check] = None
        snapshot = (row, job["workflow_name"], job.get("head_sha"), job.get("run_attempt"))
        if unique.setdefault(jid, snapshot) != snapshot:
            unique[jid] = None  # Disagreeing terminal snapshots must not depend on file order.
    hosts = defaultdict(list)
    for jid in excluded.intersection(unique):
        unique[jid] = None
    for jid, snapshot in unique.items():
        if snapshot is not None:
            host, end, *rest = snapshot[0]
            hosts[host].append((end, jid, *rest))

    lookups = 0
    results = {}
    for host in sorted(hosts):
        losses = []
        failures = unknown = 0
        ordered = sorted(hosts[host])
        for row in ordered:
            end, jid, runner, pr, run, conclusion, start, check = row
            if conclusion != "failure":
                continue
            failures += 1
            if not check or owners[check] != jid:
                unknown += 1
                continue
            if check not in annotations and lookups < max_lookups:
                lookups += 1
                annotations[check] = lookup(check)
            verdict = evidence(annotations.get(check))
            if verdict is None:
                unknown += 1
            elif verdict:
                losses.append(row)
        durations = [(r[0] - r[6]).total_seconds() for r in losses if r[6] and r[6] <= r[0]]
        results[host] = {
            "observed_completed": len(hosts[host]), "failures": failures,
            "unknown_evidence": unknown, "disconnects": len(losses),
            "affected_prs": len({r[3] for r in losses}),
            "elapsed_runner_seconds": sum(durations), "timed_jobs": len(durations),
            "bursts": bursts(losses, ordered),
            "losses": [{"at": end.isoformat(), "pr": pr, "job": jid, "run": run}
                       for end, jid, _, pr, run, *_ in losses],
        }
    return {"hosts": results, "ignored_rows": ignored, "conflicting_jobs": sum(
        item is None for item in unique.values()), "lookups": lookups}


def pages(paths):
    for path in paths:
        data = json.loads(path.read_text(encoding="utf-8-sig"))
        for page in data if isinstance(data, list) else [data]:
            if not isinstance(page, dict) or not isinstance(page.get("jobs"), list):
                raise ValueError(f"{path}: expected an Actions jobs page")
            yield from page["jobs"]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("pages", type=Path, nargs="+")
    parser.add_argument("--annotations", type=Path, help="saved REST pages keyed by check run ID")
    parser.add_argument("--max-lookups", type=int, default=0, help="maximum additional gh calls")
    args = parser.parse_args()
    if args.max_lookups < 0:
        parser.error("--max-lookups must be nonnegative")
    try:
        annotations = json.loads(args.annotations.read_text(encoding="utf-8-sig")) if args.annotations else {}
        if not isinstance(annotations, dict):
            parser.error("expected a JSON object of check IDs to annotation lists")
        result = report(pages(args.pages), annotations, args.max_lookups)
    except (ValueError, OSError) as exc:
        parser.error(str(exc))
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
