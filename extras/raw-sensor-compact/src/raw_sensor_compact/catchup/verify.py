#!/usr/bin/env python3
"""Read-only receipt/destination census; no raw listing or S3 writes."""

import datetime as dt

from . import core as c

FIELDS = (
    "source_files",
    "source_bytes",
    "output_files",
    "output_bytes",
    "source_rows",
    "output_rows",
)
BASELINE_TOTALS = dict(
    zip(
        FIELDS,
        (779075, 36184781853, 3902, 11538671941, 1564867947, 1564867947),
        strict=True,
    )
)


def family_rows(record, source, outputs):
    truly_empty = (
        record.get("status") == "empty"
        and source["files"] == 0
        and not outputs
        and record.get("output_files", 0) == 0
        and record.get("output_bytes", 0) == 0
    )
    values = []
    for field in ("source_rows", "output_rows"):
        value = record.get(field, 0 if truly_empty else None)
        if type(value) is not int or value < 0:
            raise ValueError(
                f"missing/invalid {field}; nonempty historical/legacy metadata cannot be treated as zero"
            )
        values.append(value)
    if values[0] != values[1] or (truly_empty and any(values)):
        raise ValueError(
            "per-family reported row counts differ or empty family claims rows"
        )
    return values


def verify(
    cfg, workdir, client, *, manifest=None, baseline_check=True, allow_pending=False,
    destination_interval=None,
):
    report = {
        "schema": "catchup-final-verification-v1",
        "verified": False,
        "attempt_id": cfg["attempt_id"],
        "verified_utc": dt.datetime.now(c.UTC).isoformat(),
        "errors": [],
        "tasks": [],
        "pending_tasks": [],
        "assurance": "Frozen source identities, immutable receipts and fresh destination identities; no raw listing or payload equality scan",
    }
    try:
        manifest = (
            manifest if manifest is not None else c.load_manifest(cfg, workdir, client)
        )
        remote = c.get_optional(
            client, cfg["bucket"], f"{c.attempt_state_prefix(cfg)}/inventory.json"
        )
        if remote != manifest:
            raise ValueError("frozen local and remote manifest contents differ")
        report.update(
            manifest_digest=manifest["manifest_digest"],
            inventory_digest=manifest["inventory_digest"],
            cutoff_exclusive_utc=manifest["cutoff_exclusive_utc"],
        )
        from . import regular

        report["source_identity_digest"] = c.digest(regular.sources(manifest))
        baseline = manifest.get("regular_baseline")
        checkpoint = manifest.get("checkpoint_baseline")
        if baseline and baseline_check and not allow_pending:
            regular.assert_finished(cfg, client)
        receipt_catalog = manifest["catalog"]
        reuse = manifest.get("source_inventory_reuse", {})
        if (
            baseline_check
            and not baseline
            and not checkpoint
            and (
                reuse.get("origin_attempt") != c.V7_ATTEMPT
                or reuse.get("origin_manifest_digest") != c.REVIEWED_V7_MANIFEST_DIGEST
                or reuse.get("origin_cutoff_exclusive_utc")
                != c.PARENT_APPROVED_V7_CUTOFF
            )
        ):
            raise ValueError("final census requires exact inherited v7 baseline")
        tasks = manifest["tasks"]
        ids = [f"{t['date']}T{t['hour']:02d}" for t in tasks]
        if (
            ids != sorted(set(ids))
            or manifest.get("blocked")
            or manifest.get("unknown_routes")
        ):
            raise ValueError(
                "duplicate/unordered tasks or blocked/unknown source inventory"
            )
        lister = c.bounded_destination_lister(client, cfg)
        audit = c.audit_destination_routes(
            client, cfg, manifest["catalog"]["families"], tasks, lister,
            interval=destination_interval or (
                (checkpoint["cutoff_exclusive_utc"], manifest["cutoff_exclusive_utc"])
                if checkpoint else None
            ),
        )
        report["destination_diagnostics"] = {
            k: v for k, v in audit.items() if k != "outputs"
        }
        if any(
            audit[k]
            for k in (
                "unpartitioned_objects",
                "unknown_families",
                "invalid_routes",
                "orphan_hours",
            )
        ):
            cutoff = c.hour_value(manifest["cutoff_exclusive_utc"])
            later = [
                row for row in audit["orphan_hours"]
                if dt.datetime.strptime(
                    f"{row['date']}T{row['hour']:02d}", "%Y%m%dT%H"
                ).replace(tzinfo=c.UTC) >= cutoff
            ]
            report["destination_diagnostics"]["hours_at_or_after_cutoff"] = later
            owners = {}
            # One bounded read per distinct unexpected hour, not per family.
            for date, hour in sorted({(r["date"], r["hour"]) for r in audit["orphan_hours"]})[:24]:
                tid = f"{date}T{hour:02d}"
                try:
                    receipt = c.get_optional(
                        client, cfg["bucket"], c.receipt_key(cfg, {"date": date, "hour": hour})
                    )
                    owners[tid] = (
                        {"attempt_id": receipt.get("attempt_id"),
                         "implementation_commit": receipt.get("implementation_commit"),
                         "state": "receipt found; not certified by this review"}
                        if receipt else {"state": "no receipt found"}
                    )
                except Exception as exc:
                    owners[tid] = {"state": "receipt lookup failed", "error": c.safe_text(exc)}
            report["destination_diagnostics"]["receipt_owners"] = owners
            examples = [
                f"{cfg['destination_root']}/{row['family']}/"
                f"dayPK={row['date']}/hourPK={row['hour']:02d}/"
                for row in audit["orphan_hours"][:3]
            ]
            examples += audit.get("unpartitioned_examples", [])[:3]
            examples += [
                f"{cfg['destination_root']}/{family}/"
                for family in audit["unknown_families"][:3]
            ]
            examples += [str(row) for row in audit["invalid_routes"][:3]]
            report["next_action"] = (
                "Do not delete or overwrite output. Inspect the listed S3 prefixes and "
                "their receipts. Output at/after the previous cutoff may belong to "
                "later work, not damaged historical output; confirm its owning attempt "
                "before choosing the correct predecessor or requesting a scope repair. "
                "Unknown families or malformed paths need separate review."
            )
            raise ValueError(
                "Existing compacted output does not fit the previous inventory: "
                f"hours/families without a source match={len(audit['orphan_hours'])} "
                f"(at/after cutoff={len(later)}), "
                f"unknown families={len(audit['unknown_families'])}, "
                f"malformed paths={len(audit['invalid_routes'])}, "
                f"objects at output root={audit['unpartitioned_objects']}. "
                f"Checked cutoff={manifest['cutoff_exclusive_utc']}. "
                f"Example paths: {', '.join(examples) or 'see diagnostic report'}"
            )
        for task, tid in zip(tasks, ids, strict=True):
            row = {"task_id": tid, "verified": False}
            try:
                outputs = c.output_inventory(
                    client,
                    cfg,
                    {**task, "output_families": manifest["catalog"]["families"]},
                    snapshot=audit["outputs"],
                )
                receipt = c.get_optional(
                    client, cfg["bucket"], c.receipt_key(cfg, task)
                )
                if allow_pending and receipt is None and not any(outputs.values()):
                    start = dt.datetime.strptime(tid, "%Y%m%dT%H").replace(tzinfo=c.UTC)
                    if (
                        not (baseline or checkpoint)
                        or (baseline and tid in baseline["task_ids"])
                        or not c.hour_value((baseline or checkpoint)["cutoff_exclusive_utc"])
                        <= start
                        < c.hour_value(manifest["cutoff_exclusive_utc"])
                        or task.get("state") != "pending"
                    ):
                        raise ValueError(
                            "untouched task lacks valid new-interval pending provenance"
                        )
                    row.update(
                        state="pending",
                        source_files=task["source_files"],
                        source_bytes=task["source_bytes"],
                    )
                    report["pending_tasks"].append(row.copy())
                    report["tasks"].append(row)
                    continue
                ok, reason = c.verify_receipt(
                    client,
                    cfg,
                    receipt_catalog,
                    task,
                    outputs,
                    check_siblings=False,
                    receipt=receipt,
                )
                if not ok:
                    raise ValueError(reason)
                source_rows = output_rows = 0
                for family, record in receipt["results"].items():
                    try:
                        sr, orr = family_rows(
                            record, task["families"][family], outputs.get(family, [])
                        )
                    except ValueError as exc:
                        raise ValueError(f"{family}: {exc}") from exc
                    source_rows += sr
                    output_rows += orr
                row.update(
                    verified=True,
                    source_files=task["source_files"],
                    source_bytes=task["source_bytes"],
                    output_files=sum(len(v) for v in outputs.values()),
                    output_bytes=sum(o["size"] for v in outputs.values() for o in v),
                    source_rows=source_rows,
                    output_rows=output_rows,
                    receipt_digest=c.digest(receipt),
                    inherited=(
                        tid in baseline["task_ids"]
                        if baseline
                        else c.hour_value(task["cutoff_exclusive_utc"])
                        <= c.hour_value(c.PARENT_APPROVED_V7_CUTOFF)
                    ),
                )
            except Exception as exc:
                row["error"] = c.safe_text(exc)
                report["errors"].append({"task_id": tid, "error": row["error"]})
            report["tasks"].append(row)
        rows = report["tasks"]
        good = [r for r in rows if r["verified"]]
        inherited = [r for r in good if r["inherited"]]
        report.update(
            task_count=len(rows),
            verified_tasks=len(good),
            listing_pages=lister.pages,
            listed_objects=lister.objects,
            totals={f: sum(r[f] for r in good) for f in FIELDS},
            inherited_tasks=len(inherited),
            inherited_totals={f: sum(r[f] for r in inherited) for f in FIELDS},
        )
        if (
            baseline_check
            and baseline
            and (
                len(inherited) != len(baseline["task_ids"])
                or report["inherited_totals"] != baseline["census"]["totals"]
            )
        ):
            report["errors"].append(
                {
                    "error": "inherited census differs from preceding verified baseline totals"
                }
            )
        elif (
            baseline_check
            and not baseline
            and not checkpoint
            and (len(inherited) != 322 or report["inherited_totals"] != BASELINE_TOTALS)
        ):
            report["errors"].append(
                {
                    "error": "inherited 322-task census differs from exact verified v7 totals"
                }
            )
        report["verified"] = not report["errors"] and len(good) == len(tasks)
        report["ready_to_run"] = (
            allow_pending
            and not report["errors"]
            and len(good) + len(report["pending_tasks"]) == len(tasks)
        )
    except Exception as exc:
        report["errors"].append({"error": c.safe_text(exc)})
    return report
