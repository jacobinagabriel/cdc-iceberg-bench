# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

CDC pipelines from PostgreSQL into Apache Iceberg on AWS, compared on latency, correctness
and cost. The source database belongs to the sibling repo **source-app**; this repo only
reads it through source-app's SSM contract (`/source-app/prod/*`, currently **v4**). A
third repo, main-terraform, owns the shared VPC, the GitHub OIDC roles, the DMS
fixed-name roles and the IAM permissions boundary.

Every pipeline produces, per source table, a **bronze** layer (every change, append-only)
and a **silver** layer (current state, Iceberg). Pipelines today: `dms_stream`,
`dms_batch`, `dms_stream_st` (see the README table). `docs/PLAN.md` holds the design
decisions and roadmap; `docs/LESSONS-LEARNED.md` records what went wrong and why.

## Commands

```bash
uv sync
make lint                      # ruff check + ruff format --check
make test                      # pytest; the Spark tests need Java 17
uv run pytest tests/test_transform.py::test_name   # a single test
make tf-check                  # terraform fmt -check + validate (no backend)
make diagram                   # re-render docs/images/architecture.png (needs Graphviz)
make source-counts             # source row counts via an ECS task (AWS_PROFILE, stack up)
```

Spark tests in `tests/test_batch_merge.py` skip when `java` is missing, unless
`REQUIRE_SPARK_TESTS=1` (set in CI, so they must pass there). They pull the Iceberg Spark
runtime (`iceberg-spark-runtime-3.5_2.12:1.7.1`, Glue 5.0's) on first run.

Terraform lint/security runs from `infra/` (config lives there): `tflint --init && tflint
--recursive`, and `checkov --config-file .checkov.yaml`. Pre-commit re-renders the
architecture PNG when `docs/diagrams/` changes; the commit then stops so the new PNG can
be staged.

Deploying goes through GitHub Actions (**Deploy → up / down**, from `main`, approved in
the `prod` environment, with the OIDC deploy role); up also runs db-setup, starts the DMS
tasks and the merge schedule, and down cleans the database first. Order matters: source-app
must be up before this repo's up, and this repo must be down before source-app's down.

## Architecture

**Two Python files, each deployed as-is by Terraform** (no packaging step):

- `src/cdc_bench/transform.py`: the Firehose processor Lambda (Python 3.12) for
  `dms_stream`. One function serves two Firehose streams, switched by the `MODE` env var
  (`bronze` appends every change with `_op`, `_commit_ts`, `_dms_ts`, `_txid`, `_before`,
  `_transform_ts`; `silver` emits insert/update/delete by `id`). It routes records via
  `metadata.otfMetadata` and converts each value to the Iceberg column type given in the
  `TABLE_SCHEMAS` env var. Unknown tables/control records are `Dropped`; bad values are
  `ProcessingFailed` (land in `firehose-errors/`).
- `src/cdc_bench/batch_merge.py`: the Glue 5.0 job (Spark 3.5, Python 3.11) for
  `dms_batch`. Per table, a Spark file stream with an S3 checkpoint and
  `trigger(availableNow=True)` reads only new DMS Parquet files, `latest_changes` keeps the
  last change per `id` (full-load `LOAD*` files first, then `_dms_ts`, file name, position
  in file), and `MERGE`s into silver. Pure functions at the top are unit-tested locally;
  `main()` only runs on Glue (imports `awsglue` lazily).

Code must stay compatible with Python 3.11 (Glue), which is why `requires-python` is
`>=3.11` and `pyspark==3.5.*` is pinned.

**Terraform** (`infra/envs/prod` composes `infra/modules/*`):

- `shared`: reads source-app's contract and main-terraform's boundary from SSM (never
  another stack's state) and fails the plan via preconditions if the contract version or
  engine is wrong. The plan therefore needs source-app to be up.
- `lake`: the bucket, Athena workgroup, and **the single source of truth for the source
  tables' columns and types** (`local.tables`), fed to every pipeline.
- `dms`: one replication instance + source endpoint, shared by both DMS tasks (each task
  has its own replication slot).
- `dms_stream` (+ `streaming_table.tf` for `dms_stream_st` via the `awscc` provider),
  `dms_batch`, and `ops` (ECS Fargate tasks that run `sql/*.sql` with psql; invoked by
  `scripts/run-ops.sh`).
- `envs/prod/main.tf` also writes `/cdc-iceberg-bench/prod/*` SSM parameters; their
  existence is what makes source-app's down workflow refuse to run.

## Rules and gotchas

- **Schema changes don't propagate.** Columns are hard-coded in `infra/modules/lake`;
  Glue Iceberg tables have `lifecycle ignore_changes`. A new source column is silently
  dropped by both pipelines. If source-app's models change, update `local.tables` here
  and plan the `ALTER TABLE` (see LESSONS-LEARNED #2).
- Contract version is pinned in two places: `infra/modules/shared/variables.tf`
  (`contract_version` default) and `CONTRACT_VERSION` in `.github/workflows/deploy.yml`.
- Every `aws_iam_role` must set `permissions_boundary` (custom checkov `CKV2_CUSTOM_1`,
  also enforced by AWS) and role names start with `cdc-iceberg-bench-`.
- The bench only *adds* to the source database (user `cdc_dms`, schema `cdc_bench`,
  replication slots) and `sql/db-teardown.sql` removes all of it. `sql/db-setup.sql` runs
  on every up, so it must stay idempotent. An unread slot fills the RDS disk.
- `dms_stream_st` is known not to work with DMS's message shape (streaming tables need a
  top-level timestamp partition column; LESSONS-LEARNED #4). Toggle it with
  `streaming_table_enabled`.
- When something non-obvious is learned, add a numbered entry to
  `docs/LESSONS-LEARNED.md` (template and tags are in the file; newest at the bottom, and
  update the index table).
