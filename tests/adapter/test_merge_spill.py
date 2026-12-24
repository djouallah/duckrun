"""merge_delta memory: cross-platform RAM detection, the memory_limit pin, and post-write maintenance.

DuckDB runs every MERGE and is bounded once, at session setup, by the ``configure_duckdb_session``
memory_limit pin (85% of the *effective* limit — min of physical RAM, the cgroup cap, and
currently-available RAM; DuckDB's own default is 80% of *host* RAM, blind to containers), spilling
to its ``temp_directory`` past it. There is no per-model or per-path tightening beyond that.
``max_spill_size`` / ``merge_max_spill_size`` are accepted no-ops since 0.6.0. These tests pin that
wiring down.
"""
import re
import threading
import time

import duckdb
import pytest
import pyarrow as pa

from deltalake import DeltaTable
from deltalake.exceptions import CommitFailedError

from dbt.adapters.duckrun import engine


def _table(ids):
    return pa.table({
        "id": pa.array(list(ids), pa.int64()),
        "value": pa.array([i * 10 for i in ids], pa.int64()),
    })


def _rows(path):
    t = DeltaTable(path).to_pyarrow_table().sort_by("id")
    return dict(zip(t.column("id").to_pylist(), t.column("value").to_pylist()))


# --------------------------------------------------------------- RAM detection

def test_total_ram_bytes_is_plausible():
    total = engine._total_ram_bytes()
    # On any real CI/dev box (Windows or Linux) this must resolve to a sane positive value.
    assert total is not None
    assert total > 256 * 1024 * 1024  # > 256 MiB


def test_cgroup_mem_limit_is_none_or_positive():
    # No container limit on a dev box (returns None); inside a memory-capped cgroup it must
    # be a sane positive value. Either way it must never raise.
    lim = engine._cgroup_mem_limit_bytes()
    assert lim is None or lim > 0


def test_available_ram_bytes_is_plausible():
    avail = engine._available_ram_bytes()
    # Some RAM is always free on a live box; and it can't exceed physical RAM.
    assert avail is not None
    assert 0 < avail <= engine._total_ram_bytes()


def test_effective_limit_is_min_of_all_signals(monkeypatch):
    # Pin the leaves so the assertion isn't racing two live samples of fluctuating free RAM.
    # RSS is pinned to 0 here so this test isolates the min-of-signals rule; the RSS add-back
    # is exercised on its own in test_effective_limit_adds_own_rss_back.
    monkeypatch.setattr(engine, "_total_ram_bytes", lambda: 16 * 2 ** 30)
    monkeypatch.setattr(engine, "_cgroup_mem_limit_bytes", lambda: None)
    monkeypatch.setattr(engine, "_available_ram_bytes", lambda: 9 * 2 ** 30)
    monkeypatch.setattr(engine, "_proc_rss_bytes", lambda: 0)
    assert engine._effective_mem_limit_bytes() == 9 * 2 ** 30


def test_effective_limit_recomputed_fresh_every_call(monkeypatch):
    """The fix for the anchoring bug: the limit is sampled per call, NOT frozen at startup. As
    free RAM drops between jobs (earlier models / a background DuckDB job took it), the cap must
    drop with it — no stale connection-time snapshot."""
    monkeypatch.setattr(engine, "_total_ram_bytes", lambda: 32 * 2 ** 30)
    monkeypatch.setattr(engine, "_cgroup_mem_limit_bytes", lambda: None)
    monkeypatch.setattr(engine, "_proc_rss_bytes", lambda: 0)
    seq = iter([20 * 2 ** 30, 8 * 2 ** 30])  # free RAM at job 1, then less at job 2
    monkeypatch.setattr(engine, "_available_ram_bytes", lambda: next(seq))
    assert engine._effective_mem_limit_bytes() == 20 * 2 ** 30
    assert engine._effective_mem_limit_bytes() == 8 * 2 ** 30


def test_effective_limit_folds_in_available(monkeypatch):
    """Fabric case: cgroup is the unlimited root, physical RAM is the whole node, but most of it
    is already in use — available RAM must be what bounds the budget."""
    monkeypatch.setattr(engine, "_total_ram_bytes", lambda: 16 * 2 ** 30)
    monkeypatch.setattr(engine, "_cgroup_mem_limit_bytes", lambda: None)
    monkeypatch.setattr(engine, "_available_ram_bytes", lambda: 6 * 2 ** 30)
    monkeypatch.setattr(engine, "_proc_rss_bytes", lambda: 0)
    assert engine._effective_mem_limit_bytes() == 6 * 2 ** 30
    assert engine._effective_mem_limit_source() == "available RAM"


def test_effective_limit_adds_own_rss_back(monkeypatch):
    """The anti-ratchet fix (c3e2ad7): our own resident memory is reclaimable for the next job, so
    it's added back into the available term before the min() clamp — otherwise each model's cap would
    shrink partly because the previous model's RSS hadn't been freed yet (counting the process against
    itself)."""
    monkeypatch.setattr(engine, "_total_ram_bytes", lambda: 16 * 2 ** 30)
    monkeypatch.setattr(engine, "_cgroup_mem_limit_bytes", lambda: None)
    monkeypatch.setattr(engine, "_available_ram_bytes", lambda: 6 * 2 ** 30)
    monkeypatch.setattr(engine, "_proc_rss_bytes", lambda: 2 * 2 ** 30)
    # available (6) + our RSS (2) = 8, still under total (16) → the add-back shows through.
    assert engine._effective_mem_limit_bytes() == 8 * 2 ** 30
    # And the final min() still clamps: RSS added back can never push past the physical ceiling.
    monkeypatch.setattr(engine, "_available_ram_bytes", lambda: 15 * 2 ** 30)
    monkeypatch.setattr(engine, "_proc_rss_bytes", lambda: 8 * 2 ** 30)
    assert engine._effective_mem_limit_bytes() == 16 * 2 ** 30



def test_mem_fractions_are_sane():
    """The DuckDB memory pin is a proper fraction of the effective limit."""
    assert 0 < engine._MEM_LIMIT_FRACTION < 1


# ----------------------------------------------------------- byte-size parsing

def test_parse_byte_size_units():
    assert engine._parse_byte_size("25.0 GiB") == int(25.0 * 2 ** 30)
    assert engine._parse_byte_size("512 MiB") == 512 * 2 ** 20
    assert engine._parse_byte_size("10GB") == 10 * 10 ** 9
    assert engine._parse_byte_size("1073741824B") == 1073741824
    assert engine._parse_byte_size("0 bytes") == 0


def test_parse_byte_size_rejects_garbage():
    for bad in (None, "", "garbage", "GiB"):
        assert engine._parse_byte_size(bad) is None


# ------------------------------------------------- DuckDB cgroup-aware memory

class _FakeCon:
    """Minimal DuckDB stand-in: records SETs, answers current_setting()."""

    def __init__(self, settings):
        self._settings = dict(settings)
        self.sets = []

    def execute(self, sql):
        m = re.match(r"\s*SELECT current_setting\('([^']+)'\)", sql)
        if m:
            val = self._settings.get(m.group(1))
            return _FakeResult(val)
        m = re.match(r"\s*SET (\w+)\s*=\s*'?([^']*?)'?\s*$", sql)
        if m:
            self.sets.append((m.group(1), m.group(2)))
            self._settings[m.group(1)] = m.group(2)
            return _FakeResult(None)
        return _FakeResult(None)


class _FakeResult:
    def __init__(self, val):
        self._val = val

    def fetchall(self):
        return [(self._val,)]


def test_configure_duckdb_session_disables_preserve_insertion_order():
    """duckrun turns preserve_insertion_order off by default so large writes/merges (which
    stream the whole result into delta_rs) don't make DuckDB buffer everything and OOM."""
    con = _FakeCon({"memory_limit": "100.0 GiB", "temp_directory": ".tmp"})
    engine.configure_duckdb_session(con)
    assert ("preserve_insertion_order", "false") in con.sets


def test_configure_duckdb_session_enables_parquet_metadata_cache():
    """duckrun turns parquet_metadata_cache on (DuckDB defaults it off) — safe because Delta files
    are immutable, and it lets repeated delta_scans reuse row-group metadata instead of re-parsing
    every footer."""
    con = _FakeCon({"memory_limit": "100.0 GiB", "temp_directory": ".tmp"})
    engine.configure_duckdb_session(con)
    assert ("parquet_metadata_cache", "true") in con.sets


def test_configure_duckdb_session_sets_temp_dir_when_empty(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    con = _FakeCon({"memory_limit": "100.0 GiB", "temp_directory": ""})
    engine.configure_duckdb_session(con)
    assert any(k == "temp_directory" for k, _ in con.sets)


def test_configure_duckdb_session_pins_memory_limit(monkeypatch):
    """The one memory_limit pin, applied at session setup at ANY thread count: 85% of the
    effective limit, clamping DuckDB's 80%-of-host-RAM default that OOM-kills containers.
    There is no per-model or per-path tightening beyond this."""
    monkeypatch.setattr(engine, "_effective_mem_limit_bytes", lambda: 16 * 2 ** 30)
    for threads in (1, 4):
        monkeypatch.setattr(engine, "RUN_THREADS", threads)
        con = _FakeCon({"memory_limit": "100.0 GiB", "temp_directory": ".tmp"})
        engine.configure_duckdb_session(con)
        target = int(16 * 2 ** 30 * engine._MEM_LIMIT_FRACTION)
        assert ("memory_limit", f"{target}B") in con.sets


def test_pin_keeps_a_lower_profile_limit(monkeypatch):
    """The pin clamps DuckDB's host-RAM default down; it never loosens an explicit smaller limit."""
    monkeypatch.setattr(engine, "_effective_mem_limit_bytes", lambda: 16 * 2 ** 30)
    con = _FakeCon({"memory_limit": "2.0 GiB", "temp_directory": ".tmp"})
    engine.configure_duckdb_session(con)
    assert not any(k == "memory_limit" for k, _ in con.sets)


def test_pin_noop_when_effective_limit_unknown(monkeypatch):
    """No cgroup/physical/available signal: leave DuckDB's own default alone rather than guess."""
    monkeypatch.setattr(engine, "_effective_mem_limit_bytes", lambda: None)
    con = _FakeCon({"memory_limit": "100.0 GiB", "temp_directory": ".tmp"})
    engine.configure_duckdb_session(con)
    assert not any(k == "memory_limit" for k, _ in con.sets)



# ---------------------------------------------------------------- end to end

def test_merge_with_default_spill_upserts_correctly(tmp_path):
    """The copy-on-write merge produces a correct upsert."""
    path = str(tmp_path / "t")
    engine.write_delta(path, _table([1, 2, 3]), "overwrite")  # v0
    # update id=3, insert id=4
    engine.merge_delta(path, pa.table({"id": pa.array([3, 4], pa.int64()),
                                       "value": pa.array([999, 40], pa.int64())}), "id", read_version=0)
    assert _rows(path) == {1: 10, 2: 20, 3: 999, 4: 40}


def test_merge_with_explicit_spill_size_upserts_correctly(tmp_path):
    """An explicit max_spill_size (a no-op since 0.6.0, warned) still produces the correct upsert."""
    path = str(tmp_path / "t")
    engine.write_delta(path, _table([1, 2, 3]), "overwrite")
    engine.merge_delta(
        path,
        pa.table({"id": pa.array([2], pa.int64()), "value": pa.array([222], pa.int64())}),
        "id",
        max_spill_size=256 * 1024 * 1024,
        read_version=0,
    )
    assert _rows(path) == {1: 10, 2: 222, 3: 30}


# ----------------------------------------------- post-merge maintenance

def _commit_ops(path):
    """The operation of each commit in the table's history, newest first: duckrun's own marker
    (``duckrun.operation`` in commitInfo — delta-rs's commit API records every commit as WRITE),
    else delta-rs's operation name."""
    return [c.get("duckrun.operation") or c.get("operation") for c in DeltaTable(path).history()]


def _debt(small_files, small_bytes):
    """Force the byte trigger's inputs (the real _maintain decision runs against these). The policy
    now reads the per-file ``small_sizes`` list (it filters < half-target and sums), so hand it
    ``small_files`` evenly-split values that each stay under half the target and total ``small_bytes``
    — the (count, sum) the trigger sees is then exactly (small_files, small_bytes)."""
    per = small_bytes // small_files if small_files else 0
    sizes = [per] * small_files
    if small_files:
        sizes[0] += small_bytes - per * small_files  # carry rounding remainder on the first file
    return lambda *a, **k: {"small_files": small_files, "small_bytes": small_bytes,
                            "small_sizes": sizes, "partitions": []}


def test_merge_compacts_when_byte_debt_clears(tmp_path, monkeypatch):
    """When the small-file debt clears the byte trigger (>=8 small files AND >=2x the target in
    small bytes), the merge path compacts like append — so a merged-on-every-run table doesn't grow
    small files and tombstoned versions forever."""
    path = str(tmp_path / "t")
    engine.write_delta(path, _table([1, 2, 3]), "overwrite")
    monkeypatch.setattr(engine, "compaction_debt", _debt(8, 2 * engine._TARGET_FILE_SIZE))
    engine.merge_delta(
        path,
        pa.table({"id": pa.array([4], pa.int64()), "value": pa.array([40], pa.int64())}),
        "id",
        read_version=0,
        cur=duckdb.connect(),
    )
    # Data is still correct, and an OPTIMIZE commit was added (compaction ran).
    assert _rows(path) == {1: 10, 2: 20, 3: 30, 4: 40}
    assert any(op and "OPTIMIZE" in op.upper() for op in _commit_ops(path))


def test_merge_skips_compaction_below_the_byte_trigger(tmp_path, monkeypatch):
    """Just under the file-count half of the AND (7 small files, however many bytes) leaves the
    merge untouched — compaction is gated on real debt, not unconditional."""
    path = str(tmp_path / "t")
    engine.write_delta(path, _table([1, 2, 3]), "overwrite")
    monkeypatch.setattr(engine, "compaction_debt", _debt(7, 2 * engine._TARGET_FILE_SIZE))
    engine.merge_delta(
        path,
        pa.table({"id": pa.array([4], pa.int64()), "value": pa.array([40], pa.int64())}),
        "id",
        read_version=0,
        cur=duckdb.connect(),
    )
    assert _rows(path) == {1: 10, 2: 20, 3: 30, 4: 40}
    assert not any(op and "OPTIMIZE" in op.upper() for op in _commit_ops(path))


# ----------------------------------------------- maintenance gates (non-fatal / vacuum / cleanup)

class _MaintDT:
    """Minimal stand-in for a DeltaTable in the _maintain gate tests."""

    def __init__(self, history=None, version=0):
        self._history = history or []
        self._version = version
        self.vacuumed = False

    def vacuum(self, dry_run=True):
        self.vacuumed = True

    def history(self, limit=None):
        return self._history

    def version(self):
        return self._version

    def cleanup_metadata(self):
        # _maintain runs cleanup on its own gate, independent of the (failed) compaction; a no-op here.
        pass


def test_maintain_is_non_fatal_when_compaction_loses_the_race(monkeypatch):
    """The data already committed before _maintain runs, so a compaction that loses an OCC race
    must be swallowed (logged, not raised) — otherwise dbt fails a model whose data succeeded. The
    lost race must be the compaction's own CommitFailedError, and the vacuum after it is skipped."""
    dt = _MaintDT()
    calls = []

    def lose_the_race(cur, path, **kw):
        calls.append(path)
        raise CommitFailedError("a concurrent writer committed first")

    monkeypatch.setattr(engine, "compaction_debt", _debt(8, 2 * engine._TARGET_FILE_SIZE))
    monkeypatch.setattr(engine, "_delta_table", lambda path, so: dt)
    monkeypatch.setattr(engine, "compact", lose_the_race)
    # A real (non-None) cursor is required for _maintain to proceed past the no-cursor guard.
    engine._maintain(duckdb.connect(), "some/path", storage_options=None)
    assert calls == ["some/path"]  # the compaction really ran and really lost
    assert dt.vacuumed is False


def test_maintenance_policy_swallows_only_a_lost_race():
    """run_maintenance swallows the lost-race CommitFailedError and nothing else."""
    policy = engine._policy()

    def lose():
        raise CommitFailedError("lost")

    policy.run_maintenance(lose, lambda: None, should=True)

    def broken():
        raise RuntimeError("real fault")

    with pytest.raises(RuntimeError):
        policy.run_maintenance(broken, lambda: None, should=True)


# The post-write vacuum gate is now split: _last_vacuum_age_s(dt) reads the history age, and the
# policy's should_vacuum(compacted, age) decides. These pin the same due/not-due outcomes as before
# (compaction just ran → compacted=True), through the new API.
def _vacuum_due(dt):
    return engine._policy().should_vacuum(compacted=True, last_vacuum_age_s=engine._last_vacuum_age_s(dt))


def test_vacuum_due_when_no_vacuum_in_recent_history():
    dt = _MaintDT(history=[{"operation": "MERGE", "timestamp": 0}])
    assert engine._last_vacuum_age_s(dt) == float("inf")  # never vacuumed → infinitely old
    assert _vacuum_due(dt) is True


def test_vacuum_not_due_right_after_a_vacuum():
    now = int(time.time() * 1000)
    assert _vacuum_due(_MaintDT(history=[{"operation": "VACUUM END", "timestamp": now}])) is False


def test_vacuum_due_once_past_the_retention_window():
    old = int(time.time() * 1000) - (169 * 3600 * 1000)  # just over 168h
    assert _vacuum_due(_MaintDT(history=[{"operation": "VACUUM END", "timestamp": old}])) is True


def test_cleanup_due_on_first_maintenance_of_a_table():
    assert engine._cleanup_due("cleanup-path-A", _MaintDT(version=3)) is True


def test_cleanup_gate_counts_commits_since_last_cleanup(monkeypatch):
    path = "cleanup-path-B"
    monkeypatch.setitem(engine._last_cleanup_version, path, 10)
    assert engine._cleanup_due(path, _MaintDT(version=12)) is False   # 12 - 10 = 2  < 50
    assert engine._cleanup_due(path, _MaintDT(version=60)) is True    # 60 - 10 = 50 >= 50


# ------------------------------------------- disk helper (the delta_rs disk spill cap it served is gone)

def _fake_disk(monkeypatch, free_bytes):
    import shutil as _shutil

    class _Usage:
        free = free_bytes
    monkeypatch.setattr(_shutil, "disk_usage", lambda path: _Usage)


@pytest.mark.parametrize("current, moved", [(".tmp", True), ("/data/spill", False)])
def test_fabric_spills_to_the_work_disk_unless_told_otherwise(monkeypatch, current, moved):
    """DuckDB's default is `.tmp`, not empty, so the work disk was never used."""
    work = "/home/trusted-service-user/work"
    monkeypatch.setattr(engine.os.path, "isdir", lambda p: p == work)
    monkeypatch.setattr(engine.os, "makedirs", lambda *a, **k: None)
    monkeypatch.setenv("TMPDIR", "/tmp")
    con = _FakeCon({"memory_limit": "100.0 GiB", "temp_directory": current})
    engine.configure_duckdb_session(con)
    spill = [v for k, v in con.sets if k == "temp_directory"]
    assert [v.startswith(work) for v in spill] == ([True] if moved else [])


def test_overwrites_vacuum_once_a_day(tmp_path, monkeypatch):
    import duckdb
    from deltalake import DeltaTable
    path = (tmp_path / "t").as_posix()
    con = duckdb.connect()
    ran = []
    monkeypatch.setattr(DeltaTable, "vacuum", lambda self, **k: ran.append(self.version()))
    day = 24 * 3600 * 1000
    stamps = {}
    monkeypatch.setattr(DeltaTable, "history", lambda self, limit=None: [
        {"timestamp": stamps[v]} for v in range(self.version(), max(-1, self.version() - 2), -1)])
    for version, at in enumerate([5 * day, 5 * day + 1, 6 * day - 1, 6 * day, 6 * day + 1]):
        stamps[version] = at
        engine.write_delta(path, con.sql(f"select {version} as id"), "overwrite", cur=con)
    assert ran == [3]

@pytest.mark.parametrize("mode", ["append", "overwrite"])
def test_a_failed_log_cleanup_does_not_fail_a_landed_write(tmp_path, monkeypatch, mode):
    """delta-rs deletes expired log files inside the commit call by default, where a store fault fails
    a write whose rows are already in; only duckrun's own cleanup, which just warns, may do it."""
    import os

    import duckdb
    from deltalake import DeltaTable
    path = (tmp_path / "t").as_posix()
    con = duckdb.connect()

    def broken(self):
        raise OSError("blob does not exist")
    monkeypatch.setattr(DeltaTable, "cleanup_metadata", broken)
    monkeypatch.setattr(engine, "_first_commit_of_the_day", lambda dt: True)
    for i in range(3):
        engine.write_delta(path, con.sql(f"select {i} as id"), "append", cur=con)
    DeltaTable(path).create_checkpoint()
    expired = sorted((tmp_path / "t" / "_delta_log").glob("*.json"))
    old = time.time() - 60 * 86400
    for f in expired:
        os.utime(f, (old, old))

    engine.write_delta(path, con.sql("select 9 as id"), mode, cur=con)
    assert DeltaTable(path).version() == 3
    assert all(f.exists() for f in expired)

    monkeypatch.undo()
    engine._last_cleanup_version.pop(path, None)
    engine.write_delta(path, con.sql("select 10 as id"), "append", cur=con)
    assert not any(f.exists() for f in expired[:-1])
