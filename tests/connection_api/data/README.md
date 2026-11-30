# Vendored Delta tables

Real tables written by engines duckrun cannot itself produce. delta-rs never enables column
mapping, so a table with it on can only come from Spark/Databricks or Fabric — and the whole point
of these fixtures is that nothing about them is hand-stamped.

## `table_with_column_mapping/`

Copied verbatim from [delta-io/delta-rs](https://github.com/delta-io/delta-rs), path
`crates/test/tests/data/table_with_column_mapping`, at commit
`857bd0e1e0c55c0337d500986667c7034c45ce87`. Licensed Apache-2.0, like delta-rs itself.

A Databricks write with `delta.columnMapping.mode = name` (protocol 2/5), 5 rows in 2 files,
partitioned. Its schema:

| logical name | physical name | role |
|---|---|---|
| `Company Very Short` | `col-173b4db9-b5ad-427f-9e75-516aae37fbbb` | partition column |
| `Super Name` | `col-3877fd94-0973-4941-ac6b-646849a1ff65` | data column |

Which makes it the right referee for [#32](https://github.com/djouallah/duckrun/issues/32):
the parquet footer, `add.stats` and `add.partitionValues` are all keyed by the **physical** name
while `metaData.partitionColumns` is keyed by the **logical** one, the partition column is absent
from the parquet, and a logical name contains a space.

## `table_with_dv_small/`

Copied verbatim from [delta-io/delta-rs](https://github.com/delta-io/delta-rs), path
`crates/test/tests/data/table-with-dv-small`, at commit
`8685b82baaefc64fdfac6c06e342aff8dfe9c87d`. Licensed Apache-2.0, like delta-rs itself.

A Databricks table (protocol 3/7, `deletionVectors`) with one file of 10 rows (`value` 0–9), of
which a `DELETE … WHERE value IN (0, 9)` left 2 marked deleted in a deletion vector. delta-rs and
DuckDB cannot write a deletion vector, so only a real one tests that duckrun never commits a
remove of that file without its vector ([#88](https://github.com/djouallah/duckrun/issues/88)).

## `table_with_dv_multi/`

Written for duckrun by Fabric Spark (Spark 4.1, Delta Lake 4.2) on 2026-11-28, copied from OneLake
as Spark left it: the five commit JSONs, the three data files and the deletion-vector file (Fabric's
`_delta_log/_stats` and `.crc` side files are left out; no reader needs them). It is the table
`table_with_dv_small` can't be: several columns, several files, and two files with vectors.

```python
spark.sql("""CREATE TABLE dvfix.sales_dv (region STRING, sale_date DATE, channel STRING, qty INT,
             amount DOUBLE) USING delta TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')""")
# three appends, one file each (coalesce(1)):
#   file 1: ('east', 2026-01-01, 'web', 1, amount) for amount in 1.5 .. 6.5
#   file 2: ('east', 2026-01-01, 'web', 1, amount) for amount in 11.5 .. 16.5
#   file 3: ('west', 2026-01-02, 'store', qty, amount) for (qty, amount) in (2, 21.5) .. (5, 24.5)
spark.sql("DELETE FROM dvfix.sales_dv WHERE amount IN (1.5, 11.5)")
```

Protocol 3/7, 14 live rows. Files 1 and 2 each carry a vector (cardinality 1) and are equal on every
non-float column, so a rewrite that matches rows on those columns must cope with several files
sharing one key and with a multi-column match.
