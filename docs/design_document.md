# Design: DuckDB writes, delta-rs commits, `delta_scan` views read

## Context

duckrun is **glue over DuckDB + dbt-duckdb + delta-rs**. It exists to give dbt Delta Lake support and to expose the same engine as a SQL-first notebook API (`conn.sql(...)`). It is not an engine and not a DataFrame library: no transform builder, no second SQL dialect; transforms are DuckDB SQL.

All state lives in Delta Lake. DuckDB runs the model logic and writes every parquet file (`cow.write_files`: one `COPY … TO parquet` in a fixed read layout); delta-rs reads the `_delta_log` and commits the new files and the files they replace as one transaction (`create_write_transaction`). `engine.py` + `delta_plugin.py` drive both. Each Delta table is surfaced to dbt as a `delta_scan` view named `database.schema.identifier`, which is what makes `{{ this }}`, `ref()` and `is_incremental()` resolve against real Delta tables across separate `dbt build` processes. Views are recreated at run start by discovering tables on disk, and a table built mid-run becomes visible when its own materialization recreates the view. `location` is deterministic: `root_path/<schema>/<identifier>` or `config(location=…)`.

## Why these choices

- **DuckDB writes the files, delta-rs only commits.** DuckDB's own Delta writer is blind `INSERT` only (no `UPDATE` / `DELETE` / `MERGE`) and its direction is writing through Unity Catalog, which defeats Delta's filesystem simplicity. So duckrun does the rewrite itself in DuckDB (copy-on-write: read the touched files, write their replacements) and hands delta-rs only the add / remove actions, because nothing else commits Delta from Python. DuckDB does the join, the spill and the parquet encoding; delta-rs runs no query of its own (one temporary exception, the deletion-vector fallback, is under Tradeoffs).
- **Delta as the write format.** Iceberg writers still need to mature; a POC stalled on table maintenance. `connect(format='iceberg')` reads and writes a Fabric Lakehouse's Iceberg REST catalog through DuckDB natively, with none of the machinery on this page involved.
- **A separate adapter, not a dbt-duckdb PR.** Committing Delta needs the `deltalake` package, and dbt-duckdb deliberately keeps its dependency footprint minimal.
- **A `delta_scan` view, not per-table `ATTACH (TYPE delta)`.** A single-table attach is its own catalog and cannot sit inside dbt's three-part `lake.mart.dim_duid`, so `{{ this }}` would not resolve; a view can be created with the exact name dbt expects and always reads the latest `_delta_log` snapshot, which `is_incremental()` needs.

## The invariant

| Concern            | Mechanism                                                        |
|--------------------|-----------------------------------------------------------------|
| Write Delta        | DuckDB `COPY` (`cow.write_files`), then one delta-rs commit (`create_write_transaction`) |
| Read a Delta table | `delta_scan('<location>')`                                       |
| `{{ this }}` / `ref()` / `is_incremental()` | a DuckDB **view** `db.schema.id` over `delta_scan('<location>')` |
| New table mid-run  | `CREATE OR REPLACE VIEW …` — no attach                           |
| Cross-process state| views recreated at run start from the Delta tables on disk       |

## Design

### 1. Disk discovery → relation cache + read-path views (`impl.py`)

dbt populates its relation cache at run start by calling `list_relations_without_caching(schema_relation)` for every schema in the manifest. For each call duckrun enumerates the Delta table directories under `root_path/<schema>`:

- **Local / `az://`** — a DuckDB `glob('<base>/*/_delta_log/*.json')` (`*.json`, since `00…0.json` is gone after `cleanup_metadata()`); separators are normalized before splitting on `/_delta_log/`.
- **OneLake / `abfss://`** — directories are listed with the OneLake DFS REST API, because it is the cheaper call: one non-recursive List Paths returns just the table directories however big the tables are, where a glob needs one request per directory, or a recursive listing that pages through every data file. A REST listing can name a directory that holds parquet but no `_delta_log` (an interrupted write), so a directory delta-rs failed to open is confirmed with `remote.has_delta_log` before it becomes a relation. Only a positive "no log" answer drops it: a wrongly dropped relation would flip `is_incremental()` off and clobber the table.

Relations are returned with `type=Table` — the physical object is a view, but dbt-core's `is_incremental()` requires `relation.type == 'table'`. Discovery also registers the `delta_scan` view for each table so read-only commands (`dbt test` / `show` / `docs`) have something to query. Views created on that connection do not survive into the model-run phase, so the run-phase `{{ this }}` view is pre-registered separately (step 2). If `root_path` is unset or nothing is found, `super()`'s result is returned unchanged.

### 2. Materialization (`_delta_core.sql`)

`duckrun__build_delta()`: if the Delta table exists, pre-register `{{ this }}` as a `delta_scan` view *before* `run_hooks`, so pre-hooks and the model's own self-reference resolve on the run-phase connection; create the schema; stage the model as a view; hand it to the duckrun plugin, which writes it with DuckDB and commits it with delta-rs; drop the staging view; then `create or replace view {{ target_relation }} as select * from delta_scan('<location>')` and `persist_docs`. A new table is immediately visible to downstream `ref()` in the same run. `table.sql`, `incremental.sql` and `delta.sql` all call it.

### 2b. Plugin reads on the model's cursor (`delta_plugin.py`)

The staged view, and any `SET VARIABLE` a pre-hook set, live in the session of the cursor dbt ran the model on — dbt-duckdb gives each model its own child cursor via `configure_cursor`. The plugin overrides `configure_cursor(cursor)` to keep that cursor and reads on it in `store()` / `load()`; a fresh child cursor would see `getvariable(...)` as `NULL`.

### 3. Memory: one pin (`engine.py`) { #3-memory-one-cap-split-across-two-engines }

DuckDB does all the heavy work, writes included; delta-rs only reads the log and commits. So there is one guardrail:

- **One DuckDB `memory_limit` pin** per connection: `_MEM_LIMIT_FRACTION` (0.85) of the effective limit, tighten-only. DuckDB's own default is 80% of *host* RAM, blind to cgroups, which gets the process OOM-killed on Fabric / k8s.

The effective limit (`_effective_mem_limit_bytes`) is the tightest of physical RAM, the cgroup cap and the RAM actually free.

## Cross-process state

1. **Empty store**: discovery finds nothing → `is_incremental()` false → the model is written as a new table; each model ends as a `delta_scan` view.
2. **Populated store, fresh process**: discovery caches existing tables → `is_incremental()` true; the materialization pre-registers `{{ this }}`; incremental models merge / append, pinned to the version read.

## Tradeoffs

Two libraries across one write still cost something a single native engine would not:

- **delta-rs's commit API has gaps.** `create_write_transaction` takes add and remove actions and nothing else, so duckrun refuses what it cannot commit correctly: row-level changes on a change-data-feed table (no change files), rows into an identity column (its high-water mark lives in the schema), and removing a file that carries a deletion vector (a remove action has no field for it). The last one is worked around: delta-rs rewrites that file first, rows unchanged, until delta-rs#5131 lands (`dv_fallback.py`).
- **The fence is a version check, not a conflict check.** The commit carries no read-set, so any commit since the version read refuses a MERGE / UPDATE / DELETE, even one that touched other files. See [Snapshot isolation](snapshot-isolation.md).
- **A compaction is recorded as `WRITE`.** The commit API has no `OPTIMIZE` operation; `dataChange=false` on every action is what tells readers no data moved.
- **Two log readers.** DuckDB reads the table through duckdb-delta's `delta_scan`; delta-rs reads the same `_delta_log` independently to commit.

A single native engine reading and writing Delta with full MERGE support would remove all of this. Until one exists for Python, the boundary stays where it is: DuckDB writes the data and delta-rs commits it, so either side can be swapped without touching the other.
