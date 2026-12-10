"""Separate human gates for preparing, inventorying, running and verifying a round."""

import argparse
import datetime as dt
import json
import signal
import sys
import tempfile
from pathlib import Path

from . import core as c
from . import regular, verify


def checkout():
    """Qualify the actual source checkout, never a hardcoded release revision."""
    repo = Path(__file__).resolve().parents[5]
    cfg = {"repo": str(repo), "expected_branch": c.PINNED_BRANCH}
    cfg["expected_commit"] = c.subprocess.run(
        ["git", "-C", str(repo), "rev-parse", "HEAD"],
        capture_output=True,
        text=True,
        check=True,
        timeout=10,
    ).stdout.strip()
    return repo, c.compactor_contract(cfg)


def prepare(args):
    previous = args.previous_workdir.expanduser().resolve()
    prior = (
        args.prior_config.expanduser()
        if args.prior_config
        else previous / "config.json"
    )
    original = json.loads(prior.read_text())
    inventory = json.loads((previous / "inventory.json").read_text())
    if (
        original["attempt_id"] != inventory["attempt_id"]
        or original["end_exclusive_utc"] != inventory["cutoff_exclusive_utc"]
        or c.inventory_fingerprint(original) != inventory["config_fingerprint"]
    ):
        raise ValueError("previous config does not match its frozen inventory")
    now = dt.datetime.now(c.UTC)
    cutoff = args.cutoff or (now - dt.timedelta(minutes=5)).replace(
        minute=0, second=0, microsecond=0
    ).strftime("%Y-%m-%dT%H:00:00Z")
    if c.hour_value(cutoff) <= c.hour_value(inventory["cutoff_exclusive_utc"]):
        raise ValueError("new cutoff must advance beyond the preceding round")
    if c.hour_value(cutoff) > now - dt.timedelta(minutes=5):
        raise ValueError("wait five minutes after the cutoff boundary before freezing")
    repo, contract = checkout()
    cfg = {
        **original,
        "repo": str(repo),
        "expected_commit": contract["commit"],
        "expected_branch": contract["branch"],
        "end_exclusive_utc": cutoff,
        "attempt_id": args.attempt
        or f"regular-{now:%Y%m%dT%H%M%SZ}-{c.uuid.uuid4().hex[:8]}",
    }
    if cfg["attempt_id"] == original["attempt_id"]:
        raise ValueError("new round requires a new attempt")
    cfg["results_prefix"] = (
        f"{original['results_prefix'].rsplit('/', 1)[0]}/{cfg['attempt_id']}"
    )
    with tempfile.TemporaryDirectory() as tmp:
        check = Path(tmp) / "config.json"
        check.write_text(json.dumps(cfg))
        c.load_config(check)
    work = c.verify_workdir(args.workdir.expanduser(), cfg)
    if work == previous or previous in work.parents or work in previous.parents:
        raise ValueError("new work directory must be disjoint from preceding state")
    if work.exists() and any(work.iterdir()):
        raise FileExistsError(
            "new work directory must be empty; preserve existing state"
        )
    # Local-only metadata stays outside the fingerprinted operational config.
    c.write_json(
        work / "preparation.json",
        {
            "schema": "catchup-preparation-v1",
            "previous_workdir": str(previous),
            "prior_manifest_digest": inventory["manifest_digest"],
            "prior_config_fingerprint": inventory["config_fingerprint"],
            "attempt_id": cfg["attempt_id"],
            "config_fingerprint": c.inventory_fingerprint(cfg),
        },
        exclusive=True,
    )
    c.write_json(work / "config.json", cfg, exclusive=True)
    return cfg, work


def baseline_path(cfg, work):
    preparation = json.loads((work / "preparation.json").read_text())
    if (
        preparation["schema"] != "catchup-preparation-v1"
        or preparation["attempt_id"] != cfg["attempt_id"]
        or preparation["config_fingerprint"] != c.inventory_fingerprint(cfg)
    ):
        raise ValueError("preparation/config binding differs")
    path = Path(preparation["previous_workdir"]) / "inventory.json"
    prior = json.loads(path.read_text())
    if (
        prior["manifest_digest"] != preparation["prior_manifest_digest"]
        or prior["config_fingerprint"] != preparation["prior_config_fingerprint"]
    ):
        raise ValueError("previous frozen manifest changed since preparation")
    return path


def inventory_summary(result):
    tasks = result["tasks"]
    baseline = result.get("regular_baseline", {})
    inherited = set(baseline.get("task_ids", []))
    prior = baseline.get("cutoff_exclusive_utc")
    cutoff = result["cutoff_exclusive_utc"]
    inherited_verified = sum(
        regular.task_id(t) in inherited and t["state"] == "complete" for t in tasks
    )
    new = [t for t in tasks if regular.task_id(t) not in inherited]
    pending = [t for t in new if t["state"] == "pending"]
    bad_scope = not prior or inherited_verified != len(inherited)
    for task in new:
        start = dt.datetime.strptime(regular.task_id(task), "%Y%m%dT%H").replace(
            tzinfo=c.UTC
        )
        if (
            not prior
            or not c.hour_value(prior) <= start < c.hour_value(cutoff)
            or task["state"] not in {"pending", "complete"}
        ):
            bad_scope = True
    conflicts = len(result.get("output_conflicts", []))
    routes = result.get("unknown_destination_routes", {})
    issues = bool(
        result["blocked_count"]
        or bad_scope
        or result["unknown_routes"]
        or conflicts
        or any(
            routes.get(k)
            for k in (
                "unpartitioned_objects",
                "unknown_families",
                "invalid_routes",
                "orphan_hours",
            )
        )
    )
    return issues, (
        f"{'NO GO' if issues else 'GO'} inventory: "
        f"inherited_verified={inherited_verified}/{len(inherited)} interval=[{prior},{cutoff})\n"
        f"new_pending={len(pending)} new_pending_files={sum(t['source_files'] for t in pending)} "
        f"new_pending_bytes={sum(t['source_bytes'] for t in pending)}\n"
        f"total_hours={len(tasks)} total_files={sum(t['source_files'] for t in tasks)} "
        f"total_bytes={sum(t['source_bytes'] for t in tasks)}\n"
        f"blocked={result['blocked_count']} conflicts={conflicts} "
        f"unknown_routes={len(result['unknown_routes'])} scope_issues={int(bad_scope)}"
    )


def emit(result, summary, as_json):
    print(json.dumps(result, indent=2) if as_json else summary)


def failure_review(failure):
    """Small operator view of retained evidence; no network calls or certification."""
    evidence = failure.get("evidence", {})
    audit = evidence.get("destination_diagnostics", {})
    groups = {}
    for row in audit.get("orphan_hours", []):
        tid = f"{row['date']}T{row['hour']:02d}"
        group = groups.setdefault(tid, {"families": set(), "files": 0})
        group["families"].add(row.get("family", "unknown"))
        group["files"] += row.get("objects", 0)
    lines = [
        "STOP: previous inventory check failed; no processing authorized.",
        f"Previous cutoff: {evidence.get('cutoff_exclusive_utc', 'unknown')}",
        f"Unmatched output: {len(groups)} UTC hours, "
        f"{len(audit.get('orphan_hours', []))} family/hour entries, "
        f"{sum(g['files'] for g in groups.values())} files.",
        f"Unknown families: {len(audit.get('unknown_families', []))}; "
        f"malformed paths: {len(audit.get('invalid_routes', []))}; "
        f"objects at root: {audit.get('unpartitioned_objects', 0)}.",
        "UTC hour       Families  Files  Receipt owner (claimed, not certified)",
    ]
    owners = audit.get("receipt_owners", {})
    for tid, group in sorted(groups.items())[:10]:
        owner = owners.get(tid, {})
        label = owner.get("attempt_id") or owner.get("state", "not checked in this report")
        lines.append(f"{tid[:8]} {tid[9:]}:00  {len(group['families']):8}  {group['files']:5}  {label}")
    if len(groups) > 10:
        lines.append(f"... {len(groups) - 10} more hours in full JSON.")
    lines.extend([
        "Meaning: later output can be outside an older inventory without damaging it.",
        "Next: identify the attempt that wrote these hours and its completed workdir.",
        "Use that verified predecessor if appropriate; otherwise request scope review.",
        "Do not delete output, bypass checks, or run compaction to clear this error.",
    ])
    return "\n".join(lines)


def main(argv=None):
    arguments = sys.argv[1:] if argv is None else argv
    if "--workdir" not in arguments and not any(a.startswith("--workdir=") for a in arguments):
        from . import checkpoints

        return checkpoints.main(arguments)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workdir", type=Path, required=True)
    parser.add_argument(
        "--json",
        action="store_true",
        help="print full evidence instead of a concise summary",
    )
    commands = parser.add_subparsers(dest="command", required=True)
    prep = commands.add_parser(
        "prepare", help="local-only; freeze config and actual clean checkout HEAD"
    )
    prep.add_argument("--previous-workdir", type=Path, required=True)
    prep.add_argument(
        "--prior-config",
        type=Path,
        help="first round: exact preceding installed config",
    )
    prep.add_argument("--attempt")
    cutoff = prep.add_mutually_exclusive_group(required=True)
    cutoff.add_argument("--cutoff")
    cutoff.add_argument("--latest-complete", action="store_true")
    commands.add_parser(
        "inventory",
        help="authenticate preceding census; discover only the new raw interval",
    )
    run = commands.add_parser("run", help="one bounded batch; never automatic recovery")
    run.add_argument("--max-hours", type=int, default=24)
    commands.add_parser(
        "status", help="fresh read-only receipt/output census, no raw listing"
    )
    commands.add_parser(
        "verify", help="fresh census; create-only final-verification.json"
    )
    review = commands.add_parser("review", help="summarize a saved failure locally; no S3 calls")
    review.add_argument("--report", type=Path, help="default: newest inventory failure in WORK/diagnostics")
    args = parser.parse_args(argv)
    try:
        if args.command == "review":
            path = args.report or max(
                (args.workdir.expanduser() / "diagnostics").glob("inventory-failure-*.json"),
                key=lambda p: p.stat().st_mtime,
            )
            failure = json.loads(path.expanduser().read_text())
            emit(failure, failure_review(failure), args.json)
            return 0
        if args.command == "prepare":
            cfg, work = prepare(args)
            emit(
                cfg,
                f"GO prepare (local configuration only): cutoff={cfg['end_exclusive_utc']} "
                f"attempt={cfg['attempt_id']}\ncommit={cfg['expected_commit']} work={work}\n"
                "S3 has NOT been checked. Next: inventory; do not run until inventory passes.",
                args.json,
            )
            return 0
        cfg = c.load_config(args.workdir.expanduser() / "config.json")
        work = c.verify_workdir(args.workdir.expanduser(), cfg)
        output = work / "final-verification.json"
        if args.command == "verify" and output.exists():
            raise FileExistsError(
                "preserve existing final-verification.json before another census"
            )
        contract = c.compactor_contract(cfg)
        c.prepare_process_env(cfg)
        _, client, _ = c.s3_client(cfg)
        if args.command == "inventory":
            result = c.inventory_command(
                cfg,
                client,
                work,
                reuse_from=baseline_path(cfg, work),
                qualified_continuation=True,
            )
            issues, summary = inventory_summary(result)
            emit(result, summary, args.json)
            return 2 if issues else 0
        if args.command in {"status", "verify"}:
            result = verify.verify(
                cfg, work, client, allow_pending=args.command == "status"
            )
            if args.command == "verify":
                c.write_json(output, result, exclusive=True)
            totals = result.get("totals", {})
            pending = result.get("pending_tasks", [])
            good = result["verified"] or (
                args.command == "status" and result.get("ready_to_run")
            )
            reason = (
                c.safe_text(result["errors"][0].get("error", "unknown failure"))
                if result["errors"]
                else "none"
            )
            emit(
                result,
                f"{'GO' if good else 'NO GO'} {args.command}: "
                f"verified={result.get('verified_tasks', 0)}/{result.get('task_count', '?')} "
                f"{'ready-to-run' if pending and good else 'complete' if result['verified'] else 'needs review'}\n"
                f"pending_hours={len(pending)} pending_files={sum(t['source_files'] for t in pending)} "
                f"pending_bytes={sum(t['source_bytes'] for t in pending)} errors={len(result['errors'])}\n"
                f"source_files={totals.get('source_files', 0)} output_files={totals.get('output_files', 0)} "
                f"source_rows={totals.get('source_rows', 0)} output_rows={totals.get('output_rows', 0)}\n"
                f"first_error={reason}; cutoff={cfg['end_exclusive_utc']}; "
                f"{'report=' + str(output) if args.command == 'verify' else 'fresh census; --json for details'}",
                args.json,
            )
            return 0 if good else 2
        for sig in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP):
            signal.signal(sig, c.signal_handler)
        manifest = c.load_manifest(cfg, work, client)
        metadata = {"baseline_receipts", "baseline_receipt_origins"}
        if contract != {
            k: v for k, v in manifest["catalog"].items() if k not in metadata
        }:
            raise RuntimeError("live source contract differs from frozen inventory")
        result = c.run_tasks(
            cfg, client, None, manifest, work, "catchup", 4, args.max_hours
        )
        if result.get("run_id"):
            c.write_json(
                work / "progress" / f"{result['run_id']}-run-summary.json",
                result,
                exclusive=True,
            )
        label = (
            "NO GO"
            if result["failed"]
            else ("INCOMPLETE" if result["remaining"] else "GO")
        )
        tasks = {regular.task_id(t): t for t in manifest.get("tasks", [])}
        skipped = result.get(
            "skipped_completed",
            result["completed"] if not result.get("dispatched") else [],
        )
        completed_files = sum(
            tasks[t]["source_files"] for t in result["completed"] if t in tasks
        )
        remaining_files = sum(
            tasks[t]["source_files"] for t in result["remaining"] if t in tasks
        )
        emit(
            result,
            f"{label} run: dispatched={result.get('dispatched', 0)} "
            f"skipped_verified={len(skipped)} completed_total={len(result['completed'])}\n"
            f"remaining={len(result['remaining'])} failed={len(result['failed'])} "
            f"completed_source_files={completed_files} remaining_source_files={remaining_files}\n"
            "review status before another batch; verify before the next round",
            args.json,
        )
        return 0 if label == "GO" else 2
    except Exception as exc:
        report = getattr(exc, "report", {})
        failure = {
            "schema": "catchup-command-failure-v1",
            "command": args.command,
            "error": c.safe_text(exc),
            "evidence": report,
            "next_action": report.get(
                "next_action",
                "Stop before processing. Review this error and the saved report; "
                "do not delete output or change frozen configuration to bypass the check.",
            ),
        }
        diagnostic = args.workdir.expanduser() / "diagnostics" / (
            f"{args.command}-failure-{c.uuid.uuid4().hex[:8]}.json"
        )
        # Write only into a valid external workdir; never overwrite prior evidence.
        try:
            if "cfg" in locals():
                c.verify_workdir(args.workdir.expanduser(), cfg)
                c.write_json(diagnostic, failure, exclusive=True)
                short = diagnostic.with_suffix(".txt")
                with short.open("x", encoding="utf-8") as stream:
                    stream.write(failure_review(failure) + "\n")
                location = f"Short review: {short}\nFull evidence (optional): {diagnostic}"
            else:
                location = "No workdir evidence written: preparation did not complete."
        except Exception as save_error:
            location = f"Could not save diagnostics: {c.safe_text(save_error)}"
        print(
            f"NO GO {args.command}: {failure['error']}\n"
            f"Next: {failure['next_action']}\n{location}", file=sys.stderr
        )
        return 2
