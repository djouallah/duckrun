"""TEMPORARY: rewrite files that carry a deletion vector, so DuckDB can rewrite them next.

duckrun's rewrites (MERGE, UPDATE, DELETE, REPLACE WHERE) remove the files they touch through
delta-rs's commit API, and its ``RemoveAction`` has no field for a deletion vector
(delta-io/delta-rs#5131). A remove of a file that has one, written without it, leaves the file live
for Spark / Fabric readers, so duckrun cannot remove such a file itself.

So, when a rewrite touches a file with a deletion vector, :func:`purge` first has delta-rs rewrite
exactly those files, rows unchanged: a MERGE whose source is one live row of each file and whose only
clause sets a column to itself. delta-rs's MERGE removes each file with its vector, and writes its
live rows to a new file that has none. That commit changes no data. The statement then runs as
usual (DuckDB writes, delta-rs commits) on the version it left, and rewrites those new files again
in duckrun's read layout. duckrun never writes a deletion vector.

This is the only place duckrun has delta-rs write data files. Delete the module once the commit API
can remove a file with its deletion vector."""
from typing import List, Optional, Sequence

from deltalake import CommitProperties, DeltaTable
from deltalake.exceptions import CommitFailedError

from dbt.adapters.duckrun import cow
from dbt.adapters.duckrun._log import logger

_NESTED = ("struct", "array", "map")
_FLOAT = ("float", "double")


def _q(name: str) -> str:
    return '"' + str(name).replace('"', '""') + '"'


def _match_columns(dt: DeltaTable) -> List[str]:
    """The columns a source row is matched on: every top-level column of a type the MERGE can
    compare (no struct / array / map), floats left out when anything else is left (a NaN matches
    nothing). Matching more rows than the source row is harmless: their files are rewritten too,
    rows unchanged."""
    kinds = [(f.name, getattr(f.type, "type", None)) for f in dt.schema().fields]
    flat = [(c, k) for c, k in kinds if k not in _NESTED]
    return [c for c, k in flat if k not in _FLOAT] or [c for c, _ in flat]


def purge(cur, dt: DeltaTable, path: str, files: Sequence[str], *, read_version: int,
          operation: str) -> Optional[int]:
    """Rewrite the files among ``files`` (full paths, as the scan's :data:`cow.FILE_COL` reports
    them) that carry a deletion vector, rows unchanged, as ONE delta-rs MERGE pinned to
    ``read_version`` (``dt`` loaded at it). Returns the new version (``dt`` is loaded at it), or
    None when no file in ``files`` has a vector. Raises :class:`cow.Unsupported` when it cannot."""
    dvs = cow.dv_files(cur, dt)
    hit = sorted({f for f in files if dvs and cow._dv_hit(f, dvs)})
    if not hit:
        return None
    keys = _match_columns(dt)
    if not keys:
        raise cow.Unsupported(
            f"{operation.lower()}: {len(hit)} file(s) it rewrites carry a deletion vector, and the "
            f"table has no column to rewrite them by (only struct / array / map columns)")
    generated = set(cow.generated_columns(dt))
    target = next((c for c in keys if c not in generated), keys[0])
    fcol = _q(cow.FILE_COL)
    files_in = ", ".join("'" + f.replace("'", "''") + "'" for f in hit)
    # DISTINCT: two files' sampled rows can be equal on every key column (a low-cardinality slice),
    # and a target row matched by two source rows makes delta-rs's MERGE fail (1.6.6+) or write the
    # row twice (1.5.0).
    cols = ", ".join(_q(c) for c in keys)
    source = cur.sql(
        f"SELECT DISTINCT {cols} FROM (SELECT {cols} FROM {cow.scan(path, read_version)} "
        f"WHERE {fcol} IN ({files_in}) QUALIFY row_number() OVER (PARTITION BY {fcol}) = 1)")
    # Each term parenthesized: delta-rs parses `a IS NOT DISTINCT FROM b AND c` as
    # `a IS NOT DISTINCT FROM (b AND c)` and fails to plan it.
    predicate = " AND ".join(f"(target.{_q(c)} IS NOT DISTINCT FROM source.{_q(c)})" for c in keys)
    props = CommitProperties(max_commit_retries=0, custom_metadata={
        "duckrun.readVersion": str(read_version),
        "duckrun.operation": f"REWRITE DELETION VECTORS ({operation})"})
    logger.info(f"{operation.lower()}: {len(hit)} file(s) carry a deletion vector; delta_rs "
                f"rewrites them first, rows unchanged (delta-rs#5131)")
    try:
        (dt.merge(source=source, predicate=predicate, source_alias="source",
                  target_alias="target", commit_properties=props,
                  post_commithook_properties=cow.COMMIT_HOOKS)
           .when_matched_update(updates={_q(target): f"target.{_q(target)}"})
           .execute())
    except CommitFailedError as e:
        raise CommitFailedError(
            f"{operation.lower()}: table '{path}' changed since version {read_version} "
            f"(a concurrent write committed); {operation.lower()} refused. Re-read and retry."
        ) from e
    new_version = read_version + 1
    dt.load_as_version(new_version)
    left = cow.dv_files(cur, dt)
    still = [f for f in hit if left and cow._dv_hit(f, left)]
    if still:
        raise cow.Unsupported(
            f"{operation.lower()}: {len(still)} file(s) with a deletion vector could not be "
            f"rewritten (version {new_version} changed no rows); rewrite the table once with "
            f"CREATE OR REPLACE TABLE t AS SELECT * FROM t")
    return new_version

