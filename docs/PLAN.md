# Plan: cdc-iceberg-bench

The benchmark half of the project. The source system is
[source-app](https://github.com/jacobinagabriel/source-app) (its `docs/PLAN.md` has the
shared decisions and the contract).

## Shared decisions

| Decision | Choice |
|---|---|
| Source | source-app's **RDS for PostgreSQL 17**, through **contract v4** (`/source-app/prod/*` in SSM). The plan fails if the contract version or engine differs |
| What's compared | CDC into **Iceberg**: every change (bronze) and the current state with time travel (silver) |
| Zero-ETL | RDS for PostgreSQL zero-ETL only targets Redshift, not Iceberg, so at most an extra, non-Iceberg data point (Redshift history mode) |
| Lake | One general-purpose S3 bucket + the Glue Data Catalog (IAM access, no Lake Formation), Athena workgroup `cdc-iceberg-bench` |
| Network | DMS and ECS tasks in the public subnets with public IPs and no inbound rules (no NAT or endpoints, like source-app) |
| IaC / CI/CD | Terraform ≥ 1.11, state `cdc-iceberg-bench/prod/terraform.tfstate`; OIDC roles from main-terraform; deploy up/down in the `prod` environment with your approval |
| IAM | Roles named `cdc-iceberg-bench-*`, all with `app-role-boundary`. DMS's fixed-name roles live in main-terraform |
| Source hygiene | The bench only adds to the source database (a DMS user, schema `cdc_bench`, replication slots) and removes all of it on down. On RDS, a slot nobody reads fills the disk |

## PRs

1. **DMS, two ways, end to end** (this PR): one replication instance, two tasks.
   - `dms_stream`: DMS → Kinesis (partitioned by table) → two Firehose streams with a
     transform Lambda → Iceberg bronze (append, with before-images) and silver
     (upsert/delete by `id`).
   - `dms_batch`: DMS → Parquet in S3 (bronze) → Glue 5.0 job every 4 hours, which
     reads only new files (Spark file stream with a checkpoint, `availableNow`) and
     `MERGE`s the latest change per key into Iceberg silver.
   - db-setup/db-teardown as one-off psql tasks; deploy workflow up/down.
   - Later, `dms_stream_st`: a second bronze from the same Kinesis stream, delivered by
     a Kinesis streaming table into one Iceberg table in S3 Tables (no Firehose, no
     Lambda). The stream became on-demand with its own KMS key, which streaming tables
     require.
2. **Harness and load generator**: a heartbeat table and latency measurement per
   pipeline (p50/p95/p99), correctness checks (source vs silver, gaps and duplicates in
   bronze, time travel vs history rebuilt from bronze), controlled load profiles.
3. **Debezium** (Kafka Connect on ECS → MSK Serverless → Iceberg sink), with its own
   `pgoutput` slot.
4. **Optional: zero-ETL → Redshift Serverless with history mode**.
5. **Table maintenance**: compaction, snapshot expiry, orphan files, and their cost.
6. **Experiments**: each pipeline alone and together, bursts, slot backlog, restarts.
7. **Cost model and report**.

## Known differences between the two DMS pipelines

- Before-images: DMS only writes them to streaming targets, so `dms_batch` bronze has the
  new row only.
- Latency: `dms_stream` ≈ Firehose buffer; `dms_batch` ≈ DMS CDC file interval + merge
  schedule + job run time.
- Ordering: `dms_stream` keeps each table's changes in order in one Kinesis shard (so more
  shards only spread tables); `dms_batch` orders by DMS timestamp, then file, then
  position in the file, with full-load rows first.

## Known differences of `dms_stream_st`

- One table for all six source tables (a delivery writes one table): `metadata."table-name"`
  says which; `data` and `before` hold the union of their columns.
- Types come from a JSON Schema, not the source: timestamps are DMS's text, decimals are
  doubles, and `id` is a string in every table (uuid in four, bigint in two).
- Latency: at least 5 minutes (the shortest streaming table freshness), against
  Firehose's 60 seconds.
- Partitioned by hour on `metadata.timestamp` (Kinesis requires an hourly partition on a
  timestamp), so a message without a valid DMS timestamp goes to the dead-letter output.
- The schema can't change: a new source column means recreating the delivery and its table.

## To check on the first deploy

- The JSON layout DMS writes to Kinesis (where `before` and the transaction metadata sit):
  the DMS docs show no full message. Failures land in `firehose-errors/`.
- Whether DMS accepts the non-superuser `cdc_dms` (with `rds_replication`) for CDC.
- Whether `dms.t3.medium` and source-app's `db.t4g.micro` keep up with two slots.
- `dms_stream_st`: that the delivery is `ACTIVE`, and that `streaming-table-errors/`
  stays empty. Two guesses in the schema: that the "string" `id` accepts the integer ids
  of `products` and `dist_centers` (if not, a DMS `add-column` rule with the key as text
  replaces `id`), and that DMS writes `numeric` as JSON numbers, not strings.
- `dms_stream_st` row counts per table and operation against `dms_stream_bronze`, and
  whether Athena time travel works on S3 Tables.
