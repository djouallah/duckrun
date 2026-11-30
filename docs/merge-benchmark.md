# Incremental MERGE benchmark

The `merge-spill` job in [`local_stress_tests.yml`](../.github/workflows/local_stress_tests.yml)
builds a TPCH `lineitem` fact table (scale factor **10**, ~60M rows, the release gate) and runs
several merge shapes against it — mixed upsert, insert-only, update-only, idempotent re-merge, and
the full MERGE clause set (CDC delete+update+insert, by-source delete, expression update) — plus
a plain `append` and `overwrite` of the same batch for comparison. Everything goes through
`duckrun.connect()` + `conn.sql(...)` on a GitHub-hosted runner (~16 GB RAM) with duckrun's shipping
memory defaults, and every UPDATE / INSERT / DELETE is checked for correctness. The latest scorecard
is below; every run appends a line to the [run history](merge-benchmark-history.md).

Every MERGE runs in DuckDB (copy-on-write: it joins the batch against the pinned target and rewrites
only the files a changed row lands in) and delta-rs commits the file swap. An insert-only merge
removes no row, so duckrun routes it, from SQL and dbt alike, to a DuckDB anti-join committed as a
plain append (see [`insert`](dbt-adapter.md#insert-insert-only-computed-in-duckdb)).

<!-- MERGE:START -->

## 🔀 Incremental MERGE test — duckrun on Delta Lake (via the connection API)

**What this checks:** that duckrun MERGEs incremental batches into a large Delta *fact* table **through the connection API** — a chain of `conn.sql(...)` MERGEs (the delta_rs spill cap + the per-merge DuckDB memory pin) — applying UPDATEs and INSERTs correctly without being OOM-killed, and how the same shape compares against a plain `append` / `overwrite` (which never scan the target).

### Setup (the inputs)
| | |
|---|---|
| Engine | duckrun &middot; DuckDB 2.0.0 &middot; delta_rs 1.5.0 |
| Target fact table | TPCH `lineitem`, scale factor **10.0** → **59,986,052 rows** |
| Primary key (merge on) | `(l_orderkey, l_linenumber)` |
| Effective memory | 15038 MB (runner RAM, no artificial limit) |
| Merge spill cap | 9023 MB — delta_rs `max_spill_size` |

### The operations (a chain — each builds on the previous)
1. **Mixed upsert (~1% sample):** ~80% existing keys → UPDATE, ~20% key-shifted → INSERT.
2. **Insert-only (~5% sample):** key-shifted past max key, future `l_shipdate` (2035) → all INSERT.
3. **Update-only (~5% sample):** existing keys, no shift → 100% match; row count unchanged.
4. **Idempotent re-merge:** re-merge unchanged rows → nothing changes.
5. **CDC merge (full clause set):** one MERGE that DELETEs a tombstoned slice, UPDATEs a sample, and INSERTs key-shifted rows — `WHEN MATCHED … THEN DELETE` + `WHEN MATCHED THEN UPDATE SET *` + `WHEN NOT MATCHED THEN INSERT *`.
6. **Full sync (by-source delete):** matched rows UPDATEd, keys a ~50% (inline-subquery) source no longer carries DELETEd via `WHEN NOT MATCHED BY SOURCE` — the heaviest shape (whole-target anti-join).
7. **Expression update:** a 100%-match UPDATE whose SET is an arbitrary expression + `CASE` over the source, not a plain column copy.
8. **Append (no merge):** the batch appended — no target scan/join (far cheaper).
9. **Append #2 (no merge):** a second plain append of new data (the version-guard verb was removed; a read-modify-append on the SAME table is auto-fenced instead).
10. **Overwrite (no merge):** the table replaced by the batch — also no target scan/join.

_Operations 5–7 exercise delta-rs's full MERGE clause set and run on the LOCAL stress gate only; the OneLake path-smoke job skips them._

### Results (row counts in millions; peak RSS is the process's, per op)
| Operation | Increment | Updates | Inserts | Before | After | Expected | Count ✓ | Values ✓ | Peak RSS | Time |
|---|---:|---:|---:|---:|---:|---:|:---:|:---:|---:|---:|
| Mixed upsert | 0.6M | 0.5M | 0.1M | 60.0M | 60.1M | 60.1M | ✅ | ✅ | 4,702 MB | 399.9s |
| Insert-only (future shipdate) | 3.0M | 0.0M | 3.0M | 60.1M | 63.1M | 63.1M | ✅ | ✅ | 3,317 MB | 6.3s |
| Update-only (100% match) | 3.2M | 3.2M | 0.0M | 63.1M | 63.1M | 63.1M | ✅ | ✅ | 5,651 MB | 277.4s |
| Idempotent re-merge | 0.0M | 0.0M | 0.0M | 63.1M | 63.1M | 63.1M | ✅ | ✅ | 5,405 MB | 211.4s |
| CDC merge (delete+update+insert) | 1.8M | 0.9M | 0.6M | 30.1M | 30.4M | 30.4M | ✅ | ✅ | 5,435 MB | 141.1s |
| Full sync (update + by-source delete) | 15.0M | 15.0M | 0.0M | 30.1M | 15.0M | 15.0M | ✅ | ✅ | 8,964 MB | 105.0s |
| Expression update (set expressions + CASE) | 1.5M | 1.5M | 0.0M | 30.1M | 30.1M | 30.1M | ✅ | ✅ | 6,977 MB | 131.7s |
| Append (no merge) | 3.2M | 0.0M | 3.2M | 63.1M | 66.3M | 66.3M | ✅ | ✅ | 4,875 MB | 7.4s |
| Append #2 (plain) (no merge) | 3.3M | 0.0M | 3.3M | 66.3M | 69.6M | 69.6M | ✅ | ✅ | 5,480 MB | 7.3s |
| Overwrite (no merge) | 3.5M | 0.0M | 3.5M | 69.6M | 3.5M | 3.5M | ✅ | ✅ | 5,609 MB | 5.9s |

**Result: ✅ all operations correct.** The chain tail reached **69,576,138 rows**, peak memory **8,964 MB** — duckrun stayed within the runner's RAM and every update/insert landed through the connection API.

<!-- MERGE:END -->
