import datetime as dt
import io
import json
import pathlib
import unittest
from unittest import mock

from raw_sensor_compact.catchup import core as c

HERE = pathlib.Path(__file__).resolve().parent
REPO = HERE.parents[3]


def config():
    cfg = json.loads((HERE / "config.json").read_text())
    cfg["repo"] = str(REPO)
    # Functional fixtures override remote configuration values with local
    # synthetic identities; pin-validation tests load the checked-in config.
    cfg["expected_commit"] = c.PINNED_COMMIT
    cfg["end_exclusive_utc"] = None
    cfg["attempt_id"] = "manual-20261209-test"
    return cfg


def v6_fixture():
    return {
        "inherited_qualification": {
            stage: json.loads((HERE / f"{stage}-complete.json").read_text())
            for stage in ("tune4", "tune8")
        }
    }


def trust_synthetic_v6_fixture(fixture):
    source_digest = c.digest(
        [
            {
                k: v
                for k, v in task.items()
                if k not in {"state", "state_reason", "output_families"}
            }
            for task in fixture["tasks"]
        ]
    )
    return mock.patch.multiple(
        c,
        REVIEWED_V6_MANIFEST_DIGEST=fixture["manifest_digest"],
        REVIEWED_V6_CONFIG_FINGERPRINT=fixture["config_fingerprint"],
        REVIEWED_V6_INVENTORY_DIGEST=source_digest,
    )


class FakeS3:
    def __init__(self, objects=()):
        self.objects = {}
        self.puts = []
        self.fail_put = False

    def seed(self, key, size=11, etag='"e"', modified=None):
        self.objects[key] = {
            "Key": key,
            "Size": size,
            "ETag": etag,
            "LastModified": modified
            or dt.datetime(2026, 12, 6, 12, tzinfo=dt.timezone.utc),
        }

    def list_objects_v2(self, **kw):
        if hasattr(self, "list_calls"):
            if isinstance(self.list_calls, list):
                self.list_calls.append(dict(kw))
            else:
                self.list_calls += 1
        prefix = kw["Prefix"]
        delimiter = kw.get("Delimiter")
        contents = []
        common = set()
        for key, item in sorted(self.objects.items()):
            if not key.startswith(prefix):
                continue
            rest = key[len(prefix) :]
            if delimiter and delimiter in rest:
                common.add(prefix + rest.split(delimiter, 1)[0] + delimiter)
            else:
                contents.append(item)
        if kw.get("MaxKeys") == 1:
            contents = contents[:1]
            common = set(sorted(common)[:1])
        return {
            "Contents": contents,
            "CommonPrefixes": [{"Prefix": p} for p in sorted(common)],
            "IsTruncated": False,
        }

    def get_object(self, **kw):
        if kw["Key"] not in self.objects:
            e = KeyError(kw["Key"])
            e.response = {
                "Error": {"Code": "NoSuchKey"},
                "ResponseMetadata": {"HTTPStatusCode": 404},
            }
            raise e
        value = self.objects[kw["Key"]]
        if isinstance(value.get("Body"), str):
            return {"Body": io.BytesIO(value["Body"].encode())}
        return {"Body": io.BytesIO(json.dumps(value).encode())}

    def put_object(self, **kw):
        if self.fail_put:
            raise OSError("simulated S3 put failure")
        if kw.get("IfNoneMatch") == "*" and kw["Key"] in self.objects:
            raise RuntimeError("precondition failed")
        body = kw["Body"].read() if hasattr(kw["Body"], "read") else kw["Body"]
        saved = {**kw, "Body": body}
        self.puts.append(saved)
        self.objects[kw["Key"]] = {
            "Key": kw["Key"],
            "Body": body.decode() if isinstance(body, bytes) else body,
        }
        return {}


def source_key(
    date="20261205", family="raw_process", hour=10, name="a.parquet", modified=None
):
    return (
        f"acme/acme5/20261125/raw_sensor/{family}/dayPK={date}/hourPK={hour:02d}/{name}"
    )


def qualification_marker(attempt, stage, workers):
    return {
        "schema": "catchup-cohort-complete-v1",
        "state": "completed",
        "attempt_id": attempt,
        "stage": stage,
        "workers": workers,
        "run_id": f"{attempt}-{stage}-test",
        "completed": [f"20261205T{hour:02d}" for hour in range(8)],
        "resource_summary": {"completed_hours": 8},
    }


def qualification_allowlist(attempt):
    return {
        (stage, attempt): {
            "run_id": f"{attempt}-{stage}-test",
            "canonical_sha256": c.digest(qualification_marker(attempt, stage, workers)),
        }
        for stage, workers in (("tune4", 4), ("tune8", 8))
    }


class CatchupTests(unittest.TestCase):
    def setUp(self):
        # Inventory tests exercise routing, not the mutable development checkout.
        from raw_sensor_compact.contracts import CONTRACT_DIGEST, CONTRACT_ID, FAMILIES

        contract = {
            "commit": c.PINNED_COMMIT,
            "branch": c.PINNED_BRANCH,
            "contract_id": CONTRACT_ID,
            "contract_digest": CONTRACT_DIGEST,
            "families": sorted(FAMILIES),
        }
        patcher = mock.patch.object(c, "compactor_contract", return_value=contract)
        patcher.start()
        self.addCleanup(patcher.stop)
