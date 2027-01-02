# Lessons learned

What building the CDC → Iceberg benchmark taught, written down as it happened, so it can
later become a write-up. The project spans three repos:
[source-app](https://github.com/jacobinagabriel/source-app) (RDS for PostgreSQL 17 and
the traffic generator), main-terraform (shared base layer and GitHub OIDC roles) and this
one (the pipelines). [PLAN.md](PLAN.md) has the decisions; this file has what they cost.

## How entries are written

Each entry is short and answers three questions:

- **What happened**: the facts, including the symptom if something broke.
- **Why it mattered**: the cost in time, money, correctness or design.
- **Takeaway**: what to do (or avoid) next time.

Tags say which area it touches: `source-app`, `main-terraform`, `cdc-iceberg-bench`,
`DMS`, `Kinesis/Firehose`, `Glue`, `Iceberg`, `AWS IAM`, `Terraform`, `CI/CD`, `AWS docs`, `cost`,
`workflow`. Newest entries go at the bottom; each is numbered so it can be referenced.

## Index

| # | Date | Lesson | Tags |
|---|---|---|---|
| 1 | 2026-12-21 | [Iceberg time travel is not change history](#1-iceberg-time-travel-is-not-change-history) | `Iceberg` `cdc-iceberg-bench` `Kinesis/Firehose` `Glue` |
| 2 | 2026-12-26 | [Schema changes lose data without an error](#2-schema-changes-lose-data-without-an-error) | `DMS` `Kinesis/Firehose` `Glue` `Iceberg` `Terraform` |
| 3 | 2026-12-26 | [Bronze doesn't need Iceberg](#3-bronze-doesnt-need-iceberg) | `Iceberg` `Kinesis/Firehose` `DMS` `cost` |
| 4 | 2026-12-27 | [DMS can't feed a Kinesis streaming table](#4-dms-cant-feed-a-kinesis-streaming-table) | `Kinesis/Firehose` `Iceberg` `DMS` `AWS docs` `workflow` |
| 5 | 2026-12-27 | [Pick the Kinesis partition key from the ordering you need](#5-pick-the-kinesis-partition-key-from-the-ordering-you-need) | `Kinesis/Firehose` `DMS` `Iceberg` |

## Entries

### 1. Iceberg time travel is not change history

*2026-12-21 · `Iceberg` · `cdc-iceberg-bench` · `Kinesis/Firehose` · `Glue`*

- **What happened:** The plan promised silver tables "with time travel". On a closer
  look, Iceberg time travel only reaches snapshot boundaries, and a snapshot is one
  write: about one a minute for `dms_stream_silver` (Firehose buffer), one per merge
  for `dms_batch_silver` (every 4 hours). One snapshot can hold several changes to
  the same row, so the states in between are gone (created → paid → shipped shows
  only shipped). Snapshot time is also when Firehose or Glue wrote, not when
  PostgreSQL committed. Bronze snapshots are per minute too; only bronze's rows
  (`_op`, `_commit_ts`, `_txid`, `_before`, one per change) hold every change.
- **Why it mattered:** "Show the state as of transaction X" can't be answered from
  Iceberg's metadata, on any layer. Committing once per transaction to fix that isn't
  an option: each commit writes metadata, manifests, small files and a Glue catalog
  update. At 10 transactions/s that's hundreds of thousands of snapshots and millions
  of small files a day, so writers hit commit limits, queries slow down, and
  maintenance falls behind. Firehose batches records anyway, so it can't commit per
  transaction.
- **Takeaway:** Commits batch the writes, and history belongs in rows. The design:
  - **Bronze**: every change.
  - **History table** (SCD2: `valid_from`, `valid_to`, `is_current`), updated
    incrementally from new bronze rows with `MERGE`. Partition by `is_current` and
    `months(valid_to)`, sort by `id`, add a Bloom filter on `id`. Then "state at T",
    "one row's history" and "current state" each read only a small part of the table.
    Alternatives: daily snapshot tables plus bronze changes, or a current table plus
    an append-only closed-history table. Not Iceberg's changelog view: it works
    between snapshots, so it's per minute again. To order changes inside one
    transaction, bronze needs DMS's `transaction_record_id`.
  - **Silver**: current state for everyday queries.
  - **Silver time travel** for operations only: rolling back bad writes, reproducible
    reports and training sets (pinned `snapshot_id`), diffing what a job wrote,
    consistent reads during writes, incremental reads downstream. Expire snapshots
    after a few days; keep important versions with tags (e.g. month-end) and use
    branches for write-audit-publish. It audits the pipeline's writes, not the
    source's business changes.
  - Keep both kinds of time: **transaction time** (source commit, in bronze and the
    history table) and **system time** (lake arrival, in snapshots and
    `_transform_ts`). The gap between them is the pipeline latency the benchmark
    measures.

<!--
Template:

### N. Short title

*YYYY-MM-DD · `tag` · `tag`*

- **What happened:** ...
- **Why it mattered:** ...
- **Takeaway:** ...
-->

### 2. Schema changes lose data without an error

*2026-12-26 · `DMS` · `Kinesis/Firehose` · `Glue` · `Iceberg` · `Terraform`*

Design reasoning from reading the code, not yet tested on AWS. Points marked
*(unverified)* weren't checked against the docs.

- **What happened:** Both pipelines write only the columns listed in Terraform, so a
  source schema change doesn't carry through.
  - `dms_stream`: the Lambda builds each row from that list and drops unknown columns,
    and Firehose skips fields the Iceberg table doesn't have. A new column is lost
    without an error, a rename looks like a drop plus an add (new values lost), a
    dropped column becomes NULL, and a new table is dropped by the Lambda. Only a failed
    type conversion is kept, in `firehose-errors/`.
  - `dms_batch`: the merge ignores new columns. A dropped or renamed column can write
    NULLs or fail the job, depending on which file Spark takes the schema from, and a
    type change may become NULL without an error.
  - Terraform ignores later changes to the Iceberg tables (`lifecycle ignore_changes`),
    so new columns need a manual `ALTER TABLE` in Athena, ideally before the source
    migration.
  - Open question: with `capture_ddls = false`, it isn't clear DMS sends a new column's
    values before the task is restarted or reloaded.
- **Why it mattered:** A new column's history is gone for good. Current values can be
  reloaded from the source, Kinesis keeps the raw messages for 24 hours, and `_before`
  holds the old value once a row is updated or deleted again. Everything else is lost.
  Nothing in AWS fixes this on its own either: no Glue or Athena service evolves Iceberg
  tables (a crawler only adds columns to plain Parquet tables), and Iceberg tables change
  only through their writer. Glue Schema Registry versions schemas but doesn't change
  tables, and DMS doesn't use it with JSON *(unverified)*. Firehose's schema evolution is
  in preview and may not fit a Kinesis source *(unverified)*. The Debezium Iceberg sink
  can add columns itself.
- **Takeaway:** Treat schema change as a design input from day one.
  - First, cheaply: a drift check that compares the source's columns with the Terraform
    list and fails loudly.
  - Then automate only safe changes (added columns, widening such as int → bigint): the
    Glue job compares new files with silver and runs `ALTER TABLE ADD COLUMN` before the
    merge, and the Lambda reports unknown columns to one process that adds them. Drops,
    renames and other type changes raise an alert.
  - Test what DMS sends when a source table gets a new column before relying on any of it.

### 3. Bronze doesn't need Iceberg

*2026-12-26 · `Iceberg` · `Kinesis/Firehose` · `DMS` · `cost`*

Design reasoning, not yet tested on AWS. Points marked *(unverified)* weren't checked
against the docs.

- **What happened:** Looking for a bronze that survives schema changes (entry 2) showed
  that bronze should keep the raw message and leave typing to silver ("schema on read").
  Explode only the top level of the DMS message into a fixed schema:
  `table_name | op | commit_ts | data | before | metadata`, the last three as strings.
  The schema never changes, so new columns are kept, and silver parses `data`, applies
  types, and can be changed and backfilled. Exploding the row itself into all-string
  columns only fixes type changes: added columns are still lost with a fixed column list,
  and strings need casts, compress worse and sort wrongly. Iceberg's VARIANT type would
  fit, but needs Iceberg v3, and Firehose writes v2 *(unverified)*.
- **Why it mattered:** With that layout, Iceberg adds little to bronze. Bronze only
  appends and has `commit_ts` on every row, so filtering on it replaces time travel, and
  the latest change per id up to a time rebuilds any past state in source time (entry 1).
  There are no schema changes, updates or deletes, and plain Parquet needs no compaction
  or snapshot expiry. Iceberg would still earn its place for privacy deletes (one
  `DELETE` instead of rewriting files), heavy querying, incremental reads or many small
  files. With real personal data, the delete case could change the answer; this
  project's data is synthetic.
- **Cost:** Raw JSON isn't cheaper than Parquet: it's larger even with gzip, and Athena
  bills by data scanned. Plain S3 saves on what surrounds the files: compaction, Iceberg
  metadata, the Lambda, and maybe a lower Firehose rate per GB. Firehose may round each
  record up to 5 KB *(unverified)*. Buffering doesn't help, since the rounding happens
  before the buffer; at this volume it's cents (about 100k records billed as ~0.5 GB
  instead of ~0.1 GB). DMS straight to S3 is the cheapest path but loses the "before"
  row; a Lambda reading Kinesis and writing batched files keeps it but has to handle
  retries and duplicates. A middle ground lands raw JSON and converts it daily to
  Parquet with the payload as a string column.
- **Takeaway:** Use plain Parquet for bronze, top level only, partitioned by date with
  Athena partition projection (no crawler), and keep Iceberg for silver, which needs time
  travel. Both pipelines then work the same way, since `dms_batch` bronze is already plain
  Parquet. Silver still needs Firehose or a merge job, and small files can be handled with
  a 5–15 minute Firehose buffer or a daily compaction job. Next step: switch streaming
  bronze to this layout.

### 4. DMS can't feed a Kinesis streaming table

*2026-12-27 · `Kinesis/Firehose` · `Iceberg` · `DMS` · `AWS docs` · `workflow`*

- **What happened:** `dms_stream_st` (PRs #5 and #7) was meant to drop the code from
  streaming bronze: a second delivery on the `dms_stream` Kinesis stream
  (`awscc_kinesis_channel`), validated by a JSON Schema in the Glue Schema Registry,
  writing straight into one Iceberg table in S3 Tables, `dms_stream_st.changes`, with no
  Firehose and no Lambda. It failed in two deploys, on requirements the docs don't state:
  1. Run 52026174881, about 14 minutes in: "PartitionSpec is required". The API reference
     marks `PartitionSpec` optional, but the service requires it. The only form allowed
     is `TIME_HOUR` on a `timestamptz` column, and that column then becomes required in
     every record.
  2. Run 52029518711, about 5 minutes in, after partitioning on the nested
     `metadata.timestamp` (#7): "The PartitionSpec.PartitionFields[0].SourceName
     specified in ...GSRSchemaARN was not found in the schema definition". The partition
     column must be top-level; nested paths aren't followed. Every AWS example uses a
     top-level event-time column, so nothing hints at this.
- **Why it mattered:** DMS can't meet that requirement:
  - Every DMS Kinesis message has only three top-level objects: `data`, `before` and
    `metadata`. Its timestamps live in `metadata.timestamp`, `metadata.commit-timestamp`
    and source columns inside `data`.
  - No DMS setting adds a top-level field. Endpoint settings add fields inside
    `metadata`, and add-column transformation rules add them inside `data`.
  - The delivery doesn't transform records: it validates each one against the schema and
    appends it, with no mapping step and no Lambda hook (unlike Firehose's processor
    Lambda).
  - Declaring a top-level timestamp in the schema would let the delivery be created, but
    every DMS record would lack it and go to the dead-letter output.

  The only workaround is a relay (a Lambda or Flink app) that reads the DMS stream,
  copies `metadata.timestamp` to a root field and writes to a second stream that feeds
  the streaming table. That brings back the code and the extra hop the option was meant
  to remove, so it's a redesign, not a fix. If AWS later allows nested partition columns
  or makes the partition optional, the existing code needs a one-line change. Finding
  all this out was slow: each failed attempt cost 5 to 14 minutes of a deploy through
  Cloud Control.
- **Takeaway:** Streaming tables fit producers that control their record format and put
  an event time at the root; fixed-format CDC producers like DMS don't. The API reference
  isn't the full contract: verify a new service's real requirements with a small spike
  before wiring it into a full deploy.

### 5. Pick the Kinesis partition key from the ordering you need

*2026-12-27 · `Kinesis/Firehose` · `DMS` · `Iceberg`*

- **What happened:** DMS keys Kinesis records by schema and table name, so each table
  sits on one shard. Load across shards follows each table's change rate, and the six
  keys can collide on the same shard. On-demand streams split shards but never a single
  key, so a hot table is capped at one shard (1 MB/s or 1,000 records/s).
- **Why it mattered:** Kinesis orders records only within a shard, so the key decides
  what ordering each layer gets:
  - Bronze is append-only and ordered by commit timestamp and transaction id, so it
    doesn't care.
  - Silver (upsert by `id`) needs order per row only. A primary-key partition key keeps
    that, so silver stays correct.
  - What a per-key partition loses is order across rows: a transaction's rows in
    different tables may briefly be split. With Firehose committing every 60 s across
    all shards in one commit, and shard skew of milliseconds, that window is at most
    about one commit, and rare. It grows under throttling, retries or smaller buffers.
- **Takeaway:** Choose the partition key from the ordering you actually need. A per-table
  key gives stricter order but hot shards; a per-key partition gives even load and only
  per-row order, which is enough for an upsert.
