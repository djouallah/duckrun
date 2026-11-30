# Overview

duckrun is **glue over DuckDB + delta-rs + dbt-duckdb**: a notebook `connect()` for SQL over Delta,
and a dbt adapter that materializes models as Delta tables.

## How it works

DuckDB does the work: it runs every query, reads Delta through `delta_scan` views, and writes every
parquet file (`COPY … TO parquet`), MERGE / UPDATE / DELETE rewrites and compaction included.
delta-rs does only what nothing else can do from Python: it reads the `_delta_log` and commits the
new files and the files they replace as one transaction. dbt orchestrates on top.

```mermaid
flowchart LR
    sql["SQL / dbt model"] --> duck["DuckDB<br/>executes · reads via delta_scan<br/>writes the parquet files"]
    duck -->|"file actions<br/>add · remove"| drs["delta-rs<br/>reads the log · commits<br/>pinned to version N"]
    drs -->|"commit N+1, or<br/>CommitFailedError"| tbl[("Delta table<br/>local · OneLake · S3 · GCS · ADLS")]
    tbl -.->|"delta_scan(…, version ⇒ N)"| duck
```

Writes are **snapshot-pinned**: the read is fixed at `delta_scan(…, version => N)` and the commit is
made against `N`, so a concurrent commit is rejected with `CommitFailedError` instead of silently
overwriting a lost update.

![Two writers race on one table: Writer A reads v5 and computes; Writer B commits v6 in between; A's commit against v5 is rejected with CommitFailedError instead of silently overwriting B](snapshot-timeline.png)

The full model is in [Snapshot isolation](snapshot-isolation.md); the engine-split rationale in the
[Design document](design_document.md).
