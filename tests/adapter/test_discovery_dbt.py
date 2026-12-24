"""dbt-side disk-discovery behavior, through REAL `dbt run` / `docs generate`.

Two things only the adapter's discovery path (impl.list_relations_without_caching /
_with_delta_stats) provides, and that the connection-API suites cannot cover:

  * Drop-then-dbt. dbt itself has no DROP — but the notebook API does (`conn.sql("drop table
    x")` deletes the table's folder), and both surfaces share one lakehouse. The next run of a
    model with the dropped table's name must be a full build, not an incremental merge.

  * The docs Stats panel. `dbt docs generate` enriches the catalog with stats:* columns read
    from the Delta log (_with_delta_stats); a shape regression only shows up as a silently
    empty panel, so pin it here.
"""
import json
import os
import threading
from pathlib import Path

import duckrun
import pytest

from dbt.cli.main import dbtRunner


MODEL_SQL = """{{ config(materialized='incremental', unique_key='id') }}
select 1 as id, 'a' as name
{% if is_incremental() %}
union all select 2 as id, 'b' as name
{% endif %}
"""


@pytest.fixture
def project(tmp_path):
    """A one-model incremental project on a fresh local lakehouse root. The model emits row 1 on a
    first (full) build and rows 1+2 on an incremental build — so which branch ran is readable
    straight off the table contents."""
    proj = tmp_path / "proj"
    (proj / "models").mkdir(parents=True)
    (proj / "dbt_project.yml").write_text(
        "name: disco\nversion: '1.0'\nconfig-version: 2\nprofile: disco\n"
        "model-paths: [models]\n", encoding="utf-8")
    (proj / "profiles.yml").write_text(
        "disco:\n  target: dev\n  outputs:\n    dev:\n"
        "      type: duckrun\n      root_path: \"{{ env_var('DISCO_PATH') }}\"\n",
        encoding="utf-8")
    (proj / "models" / "events.sql").write_text(MODEL_SQL, encoding="utf-8")
    root = (tmp_path / "wh").as_posix()
    os.environ["DISCO_PATH"] = root
    return proj, root


def _dbt(proj: Path, *args: str):
    return dbtRunner().invoke([*args, "--project-dir", str(proj), "--profiles-dir", str(proj)])


def _rows(root):
    con = duckrun.connect(root, schema="main", read_only=True)
    return dict(con.sql("select id, name from events order by id").fetchall())


def test_dropped_table_rebuilds_instead_of_merging(project):
    proj, root = project
    # Run 1 (full build) then run 2 (incremental): discovery found the table, so the merge branch
    # ran and added row 2 — the baseline the drop must reset.
    assert _dbt(proj, "run").success
    assert _rows(root) == {1: "a"}
    assert _dbt(proj, "run").success
    assert _rows(root) == {1: "a", 2: "b"}

    # Drop via the notebook surface: the table's folder is deleted.
    duckrun.connect(root, schema="main", read_only=False).sql("drop table events")
    assert not (Path(root) / "main" / "events").exists()

    # Run 3: nothing to discover, so this is a first-run full build again — row 1 only, real
    # schema. Had anything of the old table survived, is_incremental() would be true and the run
    # would merge {1,2} into it.
    assert _dbt(proj, "run").success
    assert _rows(root) == {1: "a"}
    cols = {r[0] for r in duckrun.connect(root, schema="main")
            .sql("describe events").fetchall()}
    assert cols == {"id", "name"}


def test_show_discovery_opens_concurrently_and_creates_schema_once(project, monkeypatch):
    """Issue #16: `dbt show` of a trivial model took ~30s because discovery replayed each
    table's Delta log serially (one delta-rs open per relation) and re-created the schema once
    per relation. Pin the fix through the real command: the per-relation opens run off the main
    thread (the concurrent pool), the schema is created once per schema, and discovery still
    registers views (a multi-table schema works)."""
    proj, root = project
    assert _dbt(proj, "run").success  # materialize `events` so discovery has it too

    # More tables via the notebook surface.
    con = duckrun.connect(root, schema="main", read_only=False)
    for i in range(4):
        con.sql(f"create table t{i} as select {i} as id")

    from dbt.adapters.duckrun import engine as dr_engine
    from dbt.adapters.duckrun.impl import DuckrunAdapter

    main_id = threading.get_ident()
    opens, schema_creates = [], []
    real_open = dr_engine._delta_table
    real_cs = DuckrunAdapter.create_schema
    monkeypatch.setattr(dr_engine, "_delta_table", lambda path, so: (
        opens.append((Path(str(path)).name, threading.get_ident())), real_open(path, so))[1])
    monkeypatch.setattr(DuckrunAdapter, "create_schema", lambda self, relation: (
        schema_creates.append(str(relation)), real_cs(self, relation))[1])

    assert _dbt(proj, "show", "-s", "events").success

    # Every discovered table's log open happened off the main thread — the concurrent pool.
    off_main = {name for name, tid in opens if tid != main_id}
    assert off_main >= {"events", "t0", "t1", "t2", "t3"}
    # One schema in the project → exactly one create_schema, not one per relation.
    assert len(schema_creates) == 1


def test_show_discovery_batches_across_schemas_and_binds_views_concurrently(project, monkeypatch):
    """Issue #16, round 2: after the per-schema delta-rs opens went concurrent, a multi-schema
    project still paid the tax schema-by-schema (dbt lists every manifest schema serially on
    duckrun's single thread), and the delta_scan view registrations — whose CREATE binds by
    replaying the Delta log a second time — stayed serial. Pin the batching fix through the real
    command: ONE cross-schema open pool for the whole cache population, and every view bind off
    the main thread (the concurrent registration pool)."""
    proj, root = project
    # A second model in a custom schema so the manifest spans two physical schemas.
    (proj / "models" / "other.sql").write_text(
        "{{ config(materialized='table', schema='x2') }}\nselect 42 as answer",
        encoding="utf-8")
    assert _dbt(proj, "run").success

    # More tables in the default schema so the view-registration batch is a real pool (>1).
    con = duckrun.connect(root, schema="main", read_only=False)
    for i in range(2):
        con.sql(f"create table t{i} as select {i} as id")

    from dbt.adapters.duckrun import engine as dr_engine
    from dbt.adapters.duckrun.impl import DuckrunAdapter

    main_id = threading.get_ident()
    open_batches, view_regs = [], []
    real_open = dr_engine.open_delta_tables
    real_reg = DuckrunAdapter._register_delta_view
    monkeypatch.setattr(dr_engine, "open_delta_tables", lambda targets: (
        open_batches.append([loc for loc, _ in targets]), real_open(targets))[1])
    monkeypatch.setattr(DuckrunAdapter, "_register_delta_view", lambda self, relation, dt=None,
                        cursor=None: (view_regs.append((str(relation), threading.get_ident())),
                                      real_reg(self, relation, dt=dt, cursor=cursor))[1])

    assert _dbt(proj, "show", "-s", "events").success

    # The whole cache population opened its Delta logs in ONE cross-schema batch that spans
    # both physical schemas — not one pool per schema.
    non_empty = [b for b in open_batches if b]
    assert len(non_empty) == 1
    schemas_in_batch = {Path(loc).parent.name for loc in non_empty[0]}
    assert schemas_in_batch == {"main", "main_x2"}
    # Every discovered table's view got registered, and every bind ran off the main thread —
    # serial binds on the shared cursor were the residual per-schema cost.
    assert {name for name, _ in view_regs} >= {'"memory"."main"."events"',
                                               '"memory"."main"."t0"', '"memory"."main"."t1"',
                                               '"memory"."main_x2"."other"'}
    assert all(tid != main_id for _, tid in view_regs)


def test_docs_stats_panel_reads_the_delta_log(project):
    proj, root = project
    assert _dbt(proj, "run").success
    assert _dbt(proj, "run").success          # table now holds 2 rows
    assert _dbt(proj, "docs", "generate").success

    catalog = json.loads((proj / "target" / "catalog.json").read_text(encoding="utf-8"))
    node = catalog["nodes"]["model.disco.events"]
    stats = node["stats"]
    # The three Delta-log-sourced stats are present and included, with the real row count.
    assert stats["num_rows"]["include"] is True
    assert int(stats["num_rows"]["value"]) == 2
    assert stats["bytes"]["include"] is True and int(stats["bytes"]["value"]) > 0
    assert stats["last_modified"]["include"] is True
    # And the relation itself is reported as a table (the delta_scan view classification).
    assert node["metadata"]["type"] == "BASE TABLE"


LOCATED_SQL = """{{ config(materialized='incremental', incremental_strategy='append',
                        location=env_var('DISCO_PATH') ~ '/elsewhere/t') }}
select i as id from range(3) r(i)
{% if is_incremental() %} where i > (select max(id) from {{ this }}) {% endif %}
"""


def _new_process():
    """dbt-duckdb keeps one DuckDB per process; drop it, so the next command starts as a new one."""
    from dbt.adapters.duckdb.connections import DuckDBConnectionManager
    from dbt.adapters.duckrun.impl import DuckrunConnectionManager

    DuckDBConnectionManager.close_all_connections()
    DuckrunConnectionManager.close_all_connections()


def _ids(path):
    import duckdb
    return [r[0] for r in duckdb.sql(f"select id from delta_scan('{path}') order by id").fetchall()]


def test_a_model_with_its_own_location_is_incremental_in_a_new_process(project):
    """Discovery lists root_path/<schema>, so a table at config(location=...) was unknown to the next
    process: is_incremental() was false, and the full query was appended to the existing table."""
    proj, root = project
    (proj / "models" / "located.sql").write_text(LOCATED_SQL, encoding="utf-8")
    for _ in range(2):
        _new_process()
        assert _dbt(proj, "run", "-s", "located").success
        assert _ids(f"{root}/elsewhere/t") == [0, 1, 2]


def test_an_unseen_table_is_not_appended_to_as_a_first_build(project):
    """Without cache population the located table stays unknown to dbt: refuse, don't duplicate."""
    proj, root = project
    (proj / "models" / "located.sql").write_text(LOCATED_SQL, encoding="utf-8")
    assert _dbt(proj, "run", "-s", "located").success
    _new_process()
    res = _dbt(proj, "run", "-s", "located", "--no-populate-cache")
    assert not res.success
    assert "compiled as a first build" in res.result.results[0].message
    assert _ids(f"{root}/elsewhere/t") == [0, 1, 2]
    _new_process()
    assert _dbt(proj, "run", "-s", "located", "--no-populate-cache", "--full-refresh").success
    assert _ids(f"{root}/elsewhere/t") == [0, 1, 2]


def test_a_located_model_ignores_a_same_named_table_under_the_root(project):
    """The first build at its own location is a full build even when root/<schema>/<name> exists."""
    proj, root = project
    duckrun.connect(root, schema="main", read_only=False).sql("create table located as select 99 as id")
    (proj / "models" / "located.sql").write_text(LOCATED_SQL, encoding="utf-8")
    _new_process()
    assert _dbt(proj, "run", "-s", "located").success
    assert _ids(f"{root}/elsewhere/t") == [0, 1, 2]


def test_a_located_table_is_readable_by_a_command_that_builds_nothing(project):
    proj, root = project
    (proj / "models" / "located.sql").write_text(LOCATED_SQL, encoding="utf-8")
    (proj / "models" / "down.sql").write_text("select max(id) as m from {{ ref('located') }}",
                                              encoding="utf-8")
    assert _dbt(proj, "run", "-s", "located").success
    _new_process()
    assert _dbt(proj, "show", "-s", "down").success


SNAPSHOT_SQL = """{% snapshot snap %}
{{ config(unique_key='id', strategy='check', check_cols='all', target_schema='main') }}
select 1 as id, {{ var('v', 1) }} as "Total Amount"
{% endsnapshot %}
"""


def test_snapshot_with_a_column_that_needs_quoting(project):
    proj, root = project
    (proj / "snapshots").mkdir()
    (proj / "snapshots" / "snap.sql").write_text(SNAPSHOT_SQL, encoding="utf-8")
    assert _dbt(proj, "snapshot").success
    assert _dbt(proj, "snapshot", "--vars", "{v: 2}").success
    rows = duckrun.connect(root, schema="main").sql(
        'select "Total Amount", dbt_valid_to is null from snap order by 1').fetchall()
    assert rows == [(1, False), (2, True)]


PY_MODEL = """
def model(dbt, session):
    dbt.config(materialized='incremental', incremental_strategy='append')
    if dbt.is_incremental:
        import os
        import duckrun
        if os.environ.get('DISCO_INTERLOPER'):
            other = duckrun.connect(os.environ['DISCO_PATH'], schema='main', read_only=False)
            other.sql('insert into py_inc values (100)')
    return session.sql('select 1 as id')
"""


def test_a_python_append_is_fenced_to_the_version_before_it_ran(project, monkeypatch):
    """The version was captured after the python model had run, and its append was never fenced."""
    proj, root = project
    (proj / "models" / "py_inc.py").write_text(PY_MODEL, encoding="utf-8")
    assert _dbt(proj, "run", "-s", "py_inc").success
    _new_process()
    assert _dbt(proj, "run", "-s", "py_inc").success
    assert _ids(f"{root}/main/py_inc") == [1, 1]
    _new_process()
    monkeypatch.setenv("DISCO_INTERLOPER", "1")
    res = _dbt(proj, "run", "-s", "py_inc")
    assert not res.success and "changed since version" in res.result.results[0].message
    assert _ids(f"{root}/main/py_inc") == [1, 1, 100]
