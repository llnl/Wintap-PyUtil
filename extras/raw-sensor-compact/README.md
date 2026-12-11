# Raw sensor compaction

This standalone tool is pinned to **DuckDB 2.0.0**. It implements a fixed-contract
transformation from retained producer Parquet to compacted Parquet, locally or by
reading/writing directly with DuckDB over S3. It has no source-delete, whole-task retry,
checkpoint, entity, or coordinator operations. Parent acceptance records RC-03 as
accepted for bounded representative process/network/file/pidstat scope only; it does
not certify all families/history or a hard network deadline. See the Analytics
feature verification for exact scope and retained evidence.

## Fixed layout and invocation

### Human-driven catch-up rounds

#### View-only compacted database

From this directory, build a small local DuckDB catalog:

```bash
uv run --locked create-compact-db
```

Defaults: the ACME5 compacted prefix, local `acme5-raw-compacted.duckdb`, and a
printed publication command targeting
`s3://axon-aegis-transfer/databases/acme5-raw-compacted.duckdb`.
Optional `--source-root`, `--output`, `--database-uri`, `--region`, and `--profile`
override these. `--profile default` explicitly selects shared-file credentials;
otherwise the builder explicitly uses EC2 instance-role credentials (`CHAIN
'instance'`), without access keys in SQL. On EC2, do not pass `--profile default`
unless you intentionally want shared-file credentials instead of the instance role.

The command creates one view per available known top-level compacted family,
reports absent families, and refuses existing local output or an empty catalog.
It performs file discovery/schema binding, not row scans or compaction verification.
Hive partition discovery is enabled for file pruning on `dayPK`/`hourPK`, explicitly
typed as VARCHAR to match the stored compacted contract and retain leading zeros.
Physical partition values must agree with the directory layout. The network
`protoPK` remains a physical column because compacted network files are flat.
No tables or
credentials are embedded; build secrets are session-scoped. The file is checkpointed
and closed before local publication. No S3 writes, catch-up claims, or changes to
raw/compacted data are made. Upload is a separate printed `aws s3 cp` command:
review its destination because it can replace an existing object. Prefer versioned
catalog names if readers already have a catalog attached.

Readers initialize their own credentials before attaching:

```sql
CREATE OR REPLACE SECRET compact_db_s3 (
    TYPE S3, PROVIDER CREDENTIAL_CHAIN, CHAIN 'instance', REGION 'us-east-1'
);
ATTACH 's3://axon-aegis-transfer/databases/acme5-raw-compacted.duckdb'
    AS raw (READ_ONLY);
USE raw;
SELECT * FROM raw_process LIMIT 10;
```

Readers need permissions for both the catalog object and underlying Parquet
(including S3 listing for globs). Use DuckDB 2.x with the S3 extensions available.
Views are live globs: new hours appear without rebuilding, but new families require
a new catalog. This is not a certified snapshot and can expose an in-progress
round's output. Schema compatibility remains the compacted contract's responsibility.

#### S3 checkpoint workflow (new default)

**Dataset-local state layout (persistent versus disposable):**

```text
acme/acme5/20261125/
  raw_sensor/          original telemetry (retained)
  compacted/           compacted Parquet (retained)
  compaction-state/    DURABLE checkpoints, configs, inventories, receipts,
                       batches, verification, diagnostics and summaries
  compaction-tmp/      disposable new-round results/progress artifacts
```

Never clean `compaction-state/`. Local cache/spill remains reconstructable scratch
under `~/.local/state/raw-sensor-catchup/`. New rounds no longer write state or
results under bucket-level `__temporary__/`.

**One-time relocation after the confirmed December 11 cleanup:** stop all old
launchers/workers, update the clean checkout, then run:

```bash
uv run --locked raw-sensor-catchup relocate-state --workers-stopped \
  --deleted-after 2026-12-11T15:00:00Z \
  --deleted-before 2026-12-11T15:01:00Z
uv run --locked raw-sensor-catchup progress
uv run --locked raw-sensor-catchup prepare
```

For intact legacy state, omit the deletion-window arguments. Relocation reads
legacy S3 versions, copies current objects or versions hidden by delete markers
**only within the explicit window**, excludes active/operation claims, verifies
the latest checkpoint/config/verification bindings and publishes the pointer last.
Conflicting destination bytes stop rather than overwrite; identical partial copies
are restartable. No source/output listing, telemetry changes, legacy-prefix writes
or deletes occur. Requires `s3:ListBucketVersions`, `s3:GetObjectVersion` and write
access to the durable prefix. Missing retained versions block recovery.

Historical objects are copied byte-for-byte: their logical old scope/paths and
digests remain intact. The checkpoint CLI transparently redirects legacy state
references to the durable prefix, never falling back to the old location. New
round configs use the new scope. Run only the updated checkpoint launcher; an old
checkout or explicit `--workdir` launcher does not share the new claims. Do not
automatically restore claim markers or infer takeover from elapsed time.

**Forgot where you left off?** Run this anytime, including during an active run:

```bash
uv run --locked raw-sensor-catchup progress
```

It shows the last verified cutoff, active round/target, where you are in the flow,
and the next command. A UTC-hour text bar covers the last 24 closed hours:
`#` receipt found inside checkpointed history, `R` receipt outside that history,
`.` no receipt, `!` invalid receipt metadata, `?` lookup failure. Blank cells are
outside the requested window. Use `progress --hours 48` for a wider view (max 96).

This is read-only and advisory: two checkpoint GETs, active/command metadata,
optional active config/inventory, then one receipt GET per displayed hour with up
to eight concurrent reads. No raw/output LIST, historical chain walk, ownership
claim or writes. It can run even when the checkout differs from an active round's
pinned source; it does not authorize dispatch. Receipt bodies can be large, so
runtime still depends on network latency/size. A missing receipt is not proof that
no output exists. `status` is the heavier output census; `verify` certifies/publishes
the round. An operation marker may mean running **or interrupted**; progress never
claims to know which or recommends automatic takeover.

**Finish any running legacy round before updating its checkout.** Run its old
`verify` first and retain its `final-verification.json`. Once all old launchers and
workers have stopped, update the source, run Linux tests, and migrate once:

```bash
uv run --locked pytest -q
uv run --locked raw-sensor-catchup migrate \
  --from-workdir /path/to/completed/round --workers-stopped
```

Migration requires the completed round's config, inventory and saved successful
final verification; it rechecks the legacy evidence once before publishing an
anchor. It must not run alongside any legacy launcher, which does not participate
in the new ownership protocol. Do not seed from a stale or incomplete round.

After migration, no WORK or PREVIOUS variables:

```bash
uv run --locked raw-sensor-catchup prepare --latest-complete
uv run --locked raw-sensor-catchup run
uv run --locked raw-sensor-catchup status
uv run --locked raw-sensor-catchup verify
```

Preparation finds the latest **completed checkpoint**, claims the dataset, freezes
the cutoff and inventories only new hours.
The default interval is `[last checkpoint cutoff, floor(current UTC time, hour))`;
`prepare` alone is sufficient (`--latest-complete` remains an optional alias).
There is no five-minute delay. At 17:02 UTC the cutoff is 17:00, including the
16:00–17:00 hour but excluding the current open hour. The clock boundary does not
prove uploads are settled; source admission uses the narrow allowance below.
Explicit `--cutoff` may select an earlier closed boundary.
New checkpoint rounds freeze a **five-second boundary tolerance**: an object's S3
LastModified may be at most five seconds after its own partition's closing hour,
not five seconds after an arbitrary later round cutoff. The processing interval
is unchanged. Longer arrivals block with the hour and reason. Existing frozen
round configurations without this option retain their previous strict behavior.

Boundary arrivals automatically trigger read-only investigation of at most five
objects (blocked/largest delays first): HEAD upload timestamp metadata and a bounded
version listing (ten entries per object). The terminal shows up to three concise
findings: family/hour, delay, accepted/blocked, S3/upload times, observed version
count and cautious interpretation. Full findings and exact object keys are retained
in the round inventory or diagnostics. Metadata/version permission failures are
reported, never treated as acceptance. This is not proof of sensor behavior; clocks,
retry bindings and version-list truncation limit inference. No machine-name metadata
is copied into findings. No payload reads, remote changes or cleanup are performed.
Source identity checks before/after processing use the same frozen deadline and
still reject new/changed objects; tolerance is not a waiver of source immutability.
GO prepare is now remote admission: next is run, not a separate required inventory
command. Run remains one manual
four-worker batch (up to 24 fresh hours); repeat manually after status review.
Verification checks only the active interval, publishes immutable evidence and a
completion checkpoint, conditionally advances latest, then releases ownership.
`history` shows the latest checkpoint. `audit --max-rounds 64` explicitly checks
historical checkpoints/receipts/output; ordinary continuation never walks history.

Canonical state is under the existing S3 state prefix's `checkpoints-v1/`:
`latest-complete.json`, `active.json`, `operation.json`, and
`rounds/<attempt>/{config,final-verification,complete}.json`, with round diagnostics
and summaries. New-hour inventories and immutable receipts retain their existing
attempt/shared locations. Local cache is `~/.local/state/raw-sensor-catchup/`;
spill/cache paths are not persisted in portable config identity. A cache can be
rebuilt on another host; it is not the predecessor authority.

Historical certification is trusted at checkpoint publication; ordinary rounds
do **not** detect later mutation of older certified output. Preserve raw/certified
output immutability, schema/value/NULL/multiplicity rules and no-overwrite. New
interval output without acceptable receipts still blocks. Root/family route probes
are shallow; historical hour objects are not re-listed. IAM-authorized writers to
checkpoint/latest objects are trusted; hashes are integrity bindings, not signatures.

Claims do not expire automatically. Another host fails fast; one command guard
also prevents simultaneous commands on the same host. Interrupted command/host:
first stop **all** old workers, then explicitly use
`resume --workers-stopped` (adopt/reconstruct active round) or
`release --workers-stopped` (discard ownership only; retain output/evidence).
Never use these flags merely because a timeout elapsed. There is no automatic
takeover, deletion, whole-COPY replay, scheduler or strong storage fencing against
an old process after an incorrect human takeover. Do not update source during a
round; source commit remains pinned. Resume with the round's pinned source.

#### Legacy explicit-workdir workflow

From `extras/raw-sensor-compact/`, use the source-installed entry point. Each
command is a separate human gate; nothing schedules or automatically starts the
next batch. Keep each round's work directory outside the checkout and spill tree.

```bash
uv run --locked raw-sensor-catchup --workdir WORK prepare \
  --previous-workdir PREVIOUS --prior-config OLD_CONFIG --latest-complete
uv run --locked raw-sensor-catchup --workdir WORK inventory
uv run --locked raw-sensor-catchup --workdir WORK run --max-hours 24
uv run --locked raw-sensor-catchup --workdir WORK status
uv run --locked raw-sensor-catchup --workdir WORK verify
```

`--prior-config` is needed only when the preceding round's exact configuration
is not `PREVIOUS/config.json`. Preparation preserves that configuration and its
fingerprint, pins the **actual clean tracked checkout HEAD** on
`feature/raw-sensor-compaction-revisited`, and freezes the latest UTC hour that
ended at least five minutes ago (or an explicit `--cutoff`). Commit/review source
changes before preparation; untracked unrelated files do not disqualify HEAD.
`preparation.json` remembers the preceding work directory without changing the
operational configuration schema or fingerprint fields.

Inventory authenticates the immutable remote manifest chain back to the exact
accepted December 9 15 UTC bootstrap and verifies preceding receipts/output
identities before listing only the new raw interval. Older f82/v6/v7 receipts
retain their exact compatibility rules; subsequent round receipts retain explicit
attempt/commit metadata bound to authenticated predecessor manifests. Arbitrary
receipt hashes or code pins are not new trust anchors. The chain is capped at 64
manifests; preserve state for review at that bound.

Default output is a concise GO/NO GO summary; put `--json` before the command for
full evidence. `run` defaults to up to 24 fresh hours and processes one bounded four-worker batch, with unchanged
resource/admission ceilings, retained raw input, no overwrite and no whole-COPY
replay. It returns exit 2 for failed or incomplete rounds (including successful
batches with deferred hours); inspect `status` before choosing another batch.
`status` is a fresh read-only receipt/output census, not an assertion based on
old local logs. `verify` additionally creates `final-verification.json`
exclusively; preserve existing evidence before another verification. Inventory,
receipts and per-run reports remain in their existing local/S3 state locations.

This launcher is scoped to the already approved canonical dataset/profile/region,
not a general dataset configurator. It does not enable the separate opt-in hour
manifest finalization/backfill feature, install bundles, change credentials,
perform cleanup, or qualify the current source for remote production use.

`GO prepare` means local configuration passed, **not** that S3 is ready. Inventory
must pass separately before processing. Failed inventory checks save create-only
reports under `WORK/diagnostics/`, including destination mismatch counts, example
paths and a safe next action. A previous-inventory mismatch may be later-hour output
in the shared destination tree; it does not alone establish damaged historical
output. Never delete output to clear that message. Inspect the paths and their
receipts/owning attempts before changing the predecessor or requesting a scope fix.
Each failure also saves a short `.txt` review alongside the full JSON. To summarize
an existing failure without accessing S3, run:

```bash
uv run --locked raw-sensor-catchup --workdir WORK review
```

The review groups unmatched families/files by UTC hour. New inventory diagnostics
also read receipts for up to 24 unmatched hours to report claimed owning attempts;
these owner labels are guidance, not certification. Old reports without those reads
say the owner was not checked. At most ten hour rows are printed.

Source follows the sensor raw layout. Network sources are grouped under physical
`protoPK=tcp` and `protoPK=udp` directories. Destination is flat by hour, with
network provenance represented by the physical VARCHAR `protoPK` column:

```text
<raw_sensor>/<event>/dayPK=YYYYMMDD/hourPK=HH/**/*.parquet
<raw_sensor>/raw_process_conn_incr/dayPK=YYYYMMDD/hourPK=HH/protoPK=tcp|udp/**/*.parquet

<compacted>/<event>/dayPK=YYYYMMDD/hourPK=HH/*.parquet
```

For local operation, use the isolated project environment:

```bash
uv sync --project extras/raw-sensor-compact --locked --group dev
uv run --project extras/raw-sensor-compact --locked raw-sensor-compact --help
uv run --project extras/raw-sensor-compact --locked raw-sensor-compact \
  --source-root /data/raw_sensor --destination-root /data/compacted \
  --start 2026-11-11T08:00:00Z --end 2026-11-11T09:00:00Z \
  --families raw_process raw_process_conn_incr pidstat
```

The range is inclusive start/exclusive end and uses whole UTC hours. Source and
destination roots must be separate. For S3, pass `s3://bucket/prefix` for both,
select known families, provide an operator-assigned `--worker-id`, and choose an
ordinary local `--report-jsonl` path outside the source and destination trees.
Explicit non-overlapping UTC ranges are operator-assigned;
the tool does not coordinate workers. No STS identity call is made. Existing output
hours are skipped, raw sources are retained, and failures after COPY may require
manual inspection/removal of only that exact derived hour before retry.

### Hour manifests and compacted DBT status

The opt-in `--finalize-manifests --run-id ID` mode processes **all 26 families** for
each selected hour in one invocation and publishes one immutable, create-only
`_manifests/dayPK=YYYYMMDD/hourPK=HH.json` manifest after verifying the all-family
source inventory did not change. It refuses `skipped_existing` task outcomes; rerunning
against previously written outputs is not evidence of a new finalization. Per-family
tasks run sequentially in this invocation, so this is not a distributed-worker evidence
aggregator. Conflicting manifests at an existing hour key fail closed.

`--backfill-manifests` is diagnostic only and never publishes: it checks local existing
shard schema/footer identity and reports why present source/output state cannot prove
historical task outcomes or a common source snapshot. Its S3 assessment is listing-only,
not shard-schema validation. Do not treat either report as qualification or as a
backfill. No historical publication path exists until durable task/source receipts and
an approved evidence workflow are available.

Compacted DBT now requires manifests, validates selected listed shards, reads only their
exact paths, clamps an unmanifested requested tail, and rejects an interior gap. The
current DBT resolver has only been exercised with local filesystem roots. S3 manifest
reads and DBT S3 exact-file scans are not qualified. The implementation does not yet
provide immutable generations plus a current-generation pointer, crash-safe DBT inventory
cleanup, or distributed finalization. **Do not cut over legacy compacted S3/production
ranges** based on this development slice; see the Analytics hourly-compaction-manifests
verification/checklist for remaining gates.

The S3 boto3 client uses botocore standard retry handling with **3 total attempts
(initial request plus up to 2 retries)**, 5-second connect timeout, and 30-second
read timeout. DuckDB 2.0 `httpfs` uses up to **2 retries per HTTP request**, with
100 ms base wait, 2x backoff, and a timeout capped at 30 seconds and the remaining
hourly task budget. These are transport/request retries only: the compactor never
replays a whole hour or retries the enclosing DuckDB COPY after a failure. A failed
COPY can have an ambiguous final PUT or partial output; inspect the exact destination
hour and do not assume it is safe to rerun. SDK retry handling uses standard transient
error classification; it does not force retries for ordinary 400/403 responses.

The `--max-task-requests` and `--max-list-pages` counters bound **boto3 SDK** calls
only; DuckDB `httpfs` HEAD/GET/PUT/multipart requests, retries, and their traffic
are not intercepted or counted. Schemas are inspected through DuckDB `httpfs`, not
separate boto3 ranged footer GETs. `boto_footer_bytes` remains zero
to represent no SDK footer reads; it does not report DuckDB metadata traffic.
`source_object_bytes` is the
inventory sum, not bytes transferred. The source file/object and inventory byte
caps apply before COPY. Output file/object/byte caps are acceptance checks after
COPY and cannot prevent an oversized direct write or bound upload traffic; a
post-write violation requires manual inspection. Per-hour DuckDB queries are
interrupted at their deadline, but interruption may not immediately stop an
in-flight HTTP operation or guarantee no remote activity after timeout. Memory and
spill limits are passed to DuckDB. The writer does not claim a hard process/network
traffic deadline. DuckDB reads fixed-hour S3 objects and writes shards directly to S3;
it does not stage full payloads locally. httpfs is loaded from the prepared runtime;
installation is attempted only when loading fails. If DuckDB rejects
the configured credential-chain authentication, the resolved profile credentials
and session token are supplied only to an in-memory DuckDB secret after that
authentication error. Authorization denials do not trigger credential fallback.
Use a recent botocore/boto3 release: some endpoint-compatible S3 implementations
are not compatible with the SDK's newer checksum request defaults. Such an endpoint
failure is reported as a transport/API failure, not reclassified as IAM denial.

## Contract and validation

Each of the 26 supported families has a pinned, ordered v1 column/type contract.
The writer rejects unknown columns, incompatible types, nested input, noncanonical
physical partition columns and protocol conflicts. Missing nullable producer fields
are projected as typed NULLs. `dayPK`, `hourPK`, and network `protoPK` are physical
VARCHAR columns, not inferred Hive fields. Output Parquet stores the fixed contract
identifier and digest in its footer; all payload fields must be physically OPTIONAL.

The S3 writer checks complete source inventory identity before COPY, fixed source
schema/type and physical timestamp annotations, path/protocol consistency, source/output
Parquet row-group counts, output schema/footer contract identity, and physically
OPTIONAL output fields. Schema and footer inspection uses bounded independent-cursor
metadata lanes (at most `--metadata-concurrency`, default 8) over URI chunks; this is
explicit application-level concurrency, not an assumption that DuckDB parallelizes one
metadata-table-function call. The lane count has a hard cap of 32. The shared DuckDB
HTTP pool is bounded separately, with `async_threads` set from `--threads` (minimum 16,
maximum 32) and the memory-aware
`read_ahead_depth` default left unchanged. The compactor does not issue boto3 footer
GETs or per-source HEAD/auth-probe calls.
Production S3 validation intentionally omits payload-value/hash, non-NULL, and
ActivityType/Protocol variant scans, so a same-row-count value corruption is not
ruled out by the compactor. `validation_assurance` in each report states this reduced
assurance, and `payload_value_checks`/`variant_counts_assurance` explicitly say
`not_performed`. Exact value/multiset checks belong in regression/qualification tests.
Source inventory is rechecked immediately before COPY; destination inventory is
checked against DuckDB's returned files after COPY. The operational harness performs
its own source identity check before committing its receipt. A no-source result includes
zero file/byte/row counts and an inventory timing; a skipped existing destination is
still never overwritten.
When COPY raises, the failure report retains the engine exception class and a bounded,
sanitized reason. URI/path, Parquet filename, credential-like assignments (including
quoted values and bearer/basic authorization), IPv4/IPv6 addresses, and long opaque
tokens are redacted; this diagnostic does not classify the cause as
transient or establish whether a partial object was written. Existing manual-inspection
requirements remain in force.
For a failed hour, do not treat already-written families as a complete hour or
overwrite their shards. Inspect the output, archive/clear the exact partial-hour
objects under explicit operator authorization, then rebuild from retained raw input.
Keep completion receipts and frozen inventory evidence outside the canonical data
roots. Raw retention is the current policy; temporary qualification data and recovery
archives may be cleaned independently after verification.
The local writer retains its existing stronger count/hash/variant checks. The test
suite uses a bounded `EXCEPT ALL` oracle for synthetic fixtures only; production
does not sort or materialize rows for exact comparison.

## Tests and limits

```bash
uv run --project extras/raw-sensor-compact --locked pytest -q
uv run --project extras/raw-sensor-compact --locked ruff check \
  extras/raw-sensor-compact/src/raw_sensor_compact \
  extras/raw-sensor-compact/tests
```

Unit suites are synthetic/local. They do not establish historical producer
coverage or RC-05 throughput/cost improvement. The current repair record includes
one bounded real-input S3 hour each for network (TCP+UDP), process, process-file and
pidstat, independent bidirectional multiset comparisons against the fixed producer
contract, and one selected compacted DBT network reader build. This is scoped
representative evidence only. RC-05 local performance measurements are synthetic
and should not be generalized to S3 or other producer data; bounded S3 worker scaling
was inconclusive. Neither result changes the scoped RC-03 acceptance.
