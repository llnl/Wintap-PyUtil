import contextlib
import io
import json
import subprocess
from unittest import mock

import pytest

from raw_sensor_compact.catchup import cli, core
from raw_sensor_compact.catchup.regular import BaselineVerificationError

from .helpers import REPO, config


def git(repo, *args):
    return subprocess.run(
        ["git", "-C", str(repo), *args], check=True, text=True, capture_output=True
    ).stdout.strip()


def test_inventory_failure_saves_evidence_and_action(tmp_path, capsys):
    cfg = config()
    cfg["end_exclusive_utc"] = "2026-12-10T15:00:00Z"
    core.write_json(tmp_path / "config.json", cfg)
    report = {
        "errors": [{"error": "Existing output outside previous inventory"}],
        "destination_diagnostics": {"orphan_hours": [{"date": "20261209", "hour": 15}]},
        "next_action": "Do not delete output. Inspect the listed prefixes.",
    }
    with (
        mock.patch.object(core, "compactor_contract", return_value={}),
        mock.patch.object(core, "s3_client", return_value=(None, None, None)),
        mock.patch.object(core, "prepare_process_env"),
        mock.patch.object(cli, "baseline_path", return_value=tmp_path / "previous.json"),
        mock.patch.object(core, "inventory_command", side_effect=BaselineVerificationError(report)),
    ):
        assert cli.main(["--workdir", str(tmp_path), "inventory"]) == 2
    saved = list((tmp_path / "diagnostics").glob("inventory-failure-*.json"))
    assert len(saved) == 1
    assert json.loads(saved[0].read_text())["evidence"] == report
    output = capsys.readouterr().err
    assert "Do not delete output" in output
    assert str(saved[0]) in output
    assert saved[0].with_suffix(".txt").is_file()


def test_review_existing_failure_is_short_and_local(tmp_path, capsys):
    failure = {"evidence": {"cutoff_exclusive_utc": "2026-12-09T15:00:00Z",
        "destination_diagnostics": {"orphan_hours": [
            {"date": "20261209", "hour": 15, "family": f, "objects": 2}
            for f in ("pidstat", "raw_process")
        ]}}}
    core.write_json(tmp_path / "diagnostics/inventory-failure-test.json", failure)
    with mock.patch.object(core, "s3_client", side_effect=AssertionError("local review")):
        assert cli.main(["--workdir", str(tmp_path), "review"]) == 0
    text = capsys.readouterr().out
    assert "1 UTC hours, 2 family/hour entries, 4 files" in text
    assert len(text.splitlines()) < 20
    assert "not checked in this report" in text


def test_checkout_qualifies_exact_head_branch_and_clean_tracked_tree(tmp_path):
    repo = tmp_path / "repo"
    source = repo / "extras/raw-sensor-compact/src/raw_sensor_compact/catchup/core.py"
    source.parent.mkdir(parents=True)
    source.write_text("# synthetic checkout\n")
    git(repo, "init", "-b", core.PINNED_BRANCH)
    git(repo, "add", ".")
    git(
        repo,
        "-c",
        "user.name=Synthetic",
        "-c",
        "user.email=synthetic@example.invalid",
        "commit",
        "-m",
        "fixture",
    )
    cfg = {
        "repo": str(repo),
        "expected_commit": git(repo, "rev-parse", "HEAD"),
        "expected_branch": core.PINNED_BRANCH,
    }
    with mock.patch.object(core, "__file__", str(source)):
        assert core.compactor_contract(cfg)["commit"] == cfg["expected_commit"]
        (repo / "unrelated.drawio").write_text("untracked")
        assert core.compactor_contract(cfg)["commit"] == cfg["expected_commit"]
        with pytest.raises(RuntimeError, match="exact configured"):
            core.compactor_contract({**cfg, "expected_commit": "a" * 40})
        git(repo, "switch", "-c", "wrong-branch")
        with pytest.raises(RuntimeError, match="exact configured"):
            core.compactor_contract(cfg)
        git(repo, "switch", core.PINNED_BRANCH)
        source.write_text("# changed\n")
        with pytest.raises(RuntimeError, match="clean tracked"):
            core.compactor_contract(cfg)
    with pytest.raises(RuntimeError, match="configured source checkout"):
        source.write_text("# synthetic checkout\n")
        core.compactor_contract(cfg)


def test_prepare_keeps_exact_old_config_and_pins_new_checkout(tmp_path):
    previous = tmp_path / "previous"
    previous.mkdir()
    cfg = config()
    cfg.update(
        end_exclusive_utc="2026-12-09T15:00:00Z", attempt_id="regular-synthetic-prior"
    )
    core.write_json(previous / "config.json", cfg)
    original = (previous / "config.json").read_bytes()
    core.write_json(
        previous / "inventory.json",
        {
            "attempt_id": cfg["attempt_id"],
            "cutoff_exclusive_utc": cfg["end_exclusive_utc"],
            "config_fingerprint": core.inventory_fingerprint(cfg),
            "manifest_digest": "synthetic",
        },
    )
    args = [
        "--workdir",
        str(tmp_path / "new"),
        "prepare",
        "--previous-workdir",
        str(previous),
        "--cutoff",
        "2026-12-09T16:00:00Z",
    ]
    with (
        mock.patch.object(
            cli,
            "checkout",
            return_value=(REPO, {"commit": "a" * 40, "branch": core.PINNED_BRANCH}),
        ),
        mock.patch.object(
            core, "s3_client", side_effect=AssertionError("prepare must be local")
        ),
    ):
        assert cli.main(args) == 0
        assert cli.main(args) == 2
    new = json.loads((tmp_path / "new/config.json").read_text())
    assert new["expected_commit"] == "a" * 40
    assert (previous / "config.json").read_bytes() == original
    assert cli.baseline_path(new, tmp_path / "new") == previous / "inventory.json"
    with (
        mock.patch.object(
            core, "compactor_contract", side_effect=RuntimeError("dirty source")
        ),
        mock.patch.object(
            core, "s3_client", side_effect=AssertionError("no AWS before preflight")
        ),
    ):
        assert cli.main(["--workdir", str(tmp_path / "new"), "inventory"]) == 2


def test_inventory_go_and_nogo_are_concise_and_accounted():
    result = {
        "tasks": [
            {
                "date": "20261209",
                "hour": 15,
                "state": "pending",
                "source_files": 2,
                "source_bytes": 10,
            }
        ],
        "blocked_count": 0,
        "unknown_routes": [],
        "cutoff_exclusive_utc": "2026-12-09T16:00:00Z",
        "regular_baseline": {
            "task_ids": [],
            "cutoff_exclusive_utc": "2026-12-09T15:00:00Z",
        },
    }
    issues, summary = cli.inventory_summary(result)
    assert not issues
    assert "GO inventory: inherited_verified=0/0" in summary
    assert "total_hours=1 total_files=2 total_bytes=10" in summary
    assert "new_pending=1 new_pending_files=2 new_pending_bytes=10" in summary
    assert len(summary.splitlines()) == 4
    result["regular_baseline"]["task_ids"] = ["20261209T14"]
    assert cli.inventory_summary(result)[0]
    result["regular_baseline"]["task_ids"] = []
    result["tasks"][0]["hour"] = 14
    assert cli.inventory_summary(result)[0]
    result["tasks"][0]["hour"] = 15
    result["tasks"][0]["state"] = "unexpected"
    assert cli.inventory_summary(result)[0]
    result["tasks"][0]["state"] = "pending"
    result["output_conflicts"] = [{"task": "synthetic"}]
    issues, summary = cli.inventory_summary(result)
    assert issues and summary.startswith("NO GO inventory:")


@pytest.mark.parametrize("command", ["status", "verify"])
def test_census_is_fresh_and_final_evidence_is_exclusive(tmp_path, command):
    cfg = config()
    cfg.update(end_exclusive_utc="2026-12-09T16:00:00Z")
    core.write_json(tmp_path / "config.json", cfg)
    report = {
        "verified": True,
        "errors": [],
        "verified_tasks": 2,
        "task_count": 2,
        "totals": {
            "source_files": 4,
            "output_files": 2,
            "source_rows": 8,
            "output_rows": 8,
        },
    }
    with (
        mock.patch.object(core, "compactor_contract", return_value={}),
        mock.patch.object(core, "prepare_process_env"),
        mock.patch.object(core, "s3_client", return_value=(None, "fresh-client", None)),
        mock.patch.object(cli.verify, "verify", return_value=report) as census,
    ):
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            assert cli.main(["--workdir", str(tmp_path), command]) == 0
        assert output.getvalue().startswith(f"GO {command}: verified=2/2")
        assert census.call_args.args[2] == "fresh-client"
        if command == "verify":
            assert (
                json.loads((tmp_path / "final-verification.json").read_text()) == report
            )
            assert cli.main(["--workdir", str(tmp_path), command]) == 2
        else:
            assert not (tmp_path / "final-verification.json").exists()


def test_compactor_command_does_not_opt_into_manifest_feature(tmp_path):
    task = {
        "date": "20261209",
        "hour": 15,
        "source_files": 1,
        "source_bytes": 10,
        "families": {"raw_process": {}},
        "source_root": config()["raw_root"],
        "destination_root": config()["destination_root"],
    }
    command = core.make_command(config(), task, tmp_path / "report.jsonl")
    assert "--finalize-manifests" not in command
    assert "--backfill-manifests" not in command


def test_zero_pending_run_has_no_run_id_and_no_spurious_report(tmp_path):
    cfg = config()
    cfg["end_exclusive_utc"] = "2026-12-09T16:00:00Z"
    core.write_json(tmp_path / "config.json", cfg)
    result = {
        "completed": [],
        "remaining": [],
        "failed": [],
        "dispatched": 0,
        "batch_complete": True,
    }
    with (
        mock.patch.object(core, "compactor_contract", return_value={}),
        mock.patch.object(core, "prepare_process_env"),
        mock.patch.object(core, "s3_client", return_value=(None, None, None)),
        mock.patch.object(core, "load_manifest", return_value={"catalog": {}}),
        mock.patch.object(core, "run_tasks", return_value=result),
        mock.patch.object(cli.signal, "signal"),
    ):
        assert cli.main(["--workdir", str(tmp_path), "run"]) == 0
    assert not (tmp_path / "progress").exists()


@pytest.mark.parametrize(
    "remaining,failed,label,code",
    [
        ([], [], "GO", 0),
        (["next-hour"], [], "INCOMPLETE", 2),
        ([], [{"error": "synthetic"}], "NO GO", 2),
    ],
)
def test_run_reports_round_remaining_and_keeps_full_evidence(
    tmp_path, remaining, failed, label, code
):
    cfg = config()
    cfg["end_exclusive_utc"] = "2026-12-09T16:00:00Z"
    core.write_json(tmp_path / "config.json", cfg)
    result = {
        "run_id": "synthetic-run",
        "skipped_completed": [],
        "completed": ["synthetic-hour"],
        "remaining": remaining,
        "failed": failed,
        "batch_complete": not failed and not remaining,
    }
    with (
        mock.patch.object(core, "compactor_contract", return_value={}),
        mock.patch.object(core, "prepare_process_env"),
        mock.patch.object(core, "s3_client", return_value=(None, None, None)),
        mock.patch.object(core, "load_manifest", return_value={"catalog": {}}),
        mock.patch.object(core, "run_tasks", return_value=result),
        mock.patch.object(cli.signal, "signal"),
    ):
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            assert cli.main(["--workdir", str(tmp_path), "run"]) == code
    assert output.getvalue().startswith(
        f"{label} run: dispatched=0 skipped_verified=0 completed_total=1"
    )
    assert (
        json.loads((tmp_path / "progress/synthetic-run-run-summary.json").read_text())
        == result
    )
