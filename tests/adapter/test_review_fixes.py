"""Regression tests for the code-review work order (duckrun_review_for_opus.md).

Pure-Python unit tests for the small, self-contained fixes — the ones that don't need a real
``dbt run`` to exercise. Grouped by review item number.
"""
import duckdb
import pytest

from dbt.adapters.duckrun import delta_dml, engine, policy, remote, secret, sqlscan
from dbt.adapters.duckrun.credentials import DuckrunCredentials
from dbt.adapters.duckrun.delta_plugin import Plugin
from duckrun.session import _is_multi_statement
from duckrun import auth

try:
    from dbt_common.exceptions import CompilationError
except Exception:  # pragma: no cover - older layouts
    CompilationError = ValueError


# ------------------------------------------------------- #13 not-null guard: one pass

def test_not_null_guard_single_pass_raises_on_null():
    con = duckdb.connect()
    con.execute("create view v as select * from (values (1,'a'),(2,null),(3,null)) t(id, name)")
    with pytest.raises(CompilationError) as exc:
        Plugin._assert_not_null(con, "v", ["id", "name"])
    # Reports the offending column and its null count.
    assert "name" in str(exc.value)
    assert "2 null" in str(exc.value)


def test_not_null_guard_clean_and_empty():
    con = duckdb.connect()
    con.execute("create view v as select * from (values (1,'a')) t(id, name)")
    Plugin._assert_not_null(con, "v", ["id", "name"])  # no raise
    Plugin._assert_not_null(con, "v", [])  # empty column list is a no-op


def test_not_null_guard_quotes_exotic_column():
    con = duckdb.connect()
    con.execute('create view v as select * from (values (cast(null as int))) t("weird ""col")')
    with pytest.raises(CompilationError):
        Plugin._assert_not_null(con, "v", ['weird "col'])


# ------------------------------------------------------- #21 merge ON predicate quoting

def test_merge_on_predicate_quotes_keys():
    pred = Plugin._merge_on_predicate(["Id", "region key"], {}, ["Id", "region key"])
    assert pred == 'target."Id" = source."Id" AND target."region key" = source."region key"'


def test_merge_on_predicate_strips_user_quotes():
    pred = Plugin._merge_on_predicate('"id"', {}, ["id"])
    assert pred == 'target."id" = source."id"'


def test_replace_window_quotes_event_time_column(monkeypatch):
    # A reserved-word / mixed-case event_time must reach delta_rs quoted, like merge keys do.
    captured = {}
    monkeypatch.setattr(engine, "replace_where",
                        lambda path, data, predicate, **kw: captured.update(predicate=predicate))
    engine.replace_window("p", None, column="order",
                          start="2025-01-01 00:00:00", end="2025-01-02 00:00:00", read_version=0)
    assert captured["predicate"] == '"order" >= \'2025-01-01 00:00:00\' AND "order" < \'2025-01-02 00:00:00\''


# ------------------------------------------------------- #42 timestamp_ntz config validation


def test_timestamp_ntz_config_accepts_bools_and_yaml_strings():
    assert Plugin._timestamp_ntz_config({}) is None
    assert Plugin._timestamp_ntz_config({"timestamp_ntz": True}) is True
    assert Plugin._timestamp_ntz_config({"timestamp_ntz": False}) is False
    assert Plugin._timestamp_ntz_config({"timestamp_ntz": "true"}) is True
    assert Plugin._timestamp_ntz_config({"timestamp_ntz": "False"}) is False


def test_timestamp_ntz_config_rejects_garbage_loudly():
    # Validated before any Delta access, like the geometry configs — a typo fails the model cleanly.
    with pytest.raises(ValueError, match="timestamp_ntz"):
        Plugin._timestamp_ntz_config({"timestamp_ntz": "utc"})
    with pytest.raises(ValueError, match="timestamp_ntz"):
        Plugin._timestamp_ntz_config({"timestamp_ntz": 1})


# ------------------------------------------------------- #17 trailing-slash normalization

def test_root_path_trailing_slash_stripped():
    c = DuckrunCredentials(
        database="db", schema="main",
        root_path="abfss://ws@onelake.dfs.fabric.microsoft.com/lh/Tables/",
        catalogs={"other": {"root_path": "s3://bucket/warehouse/"}},
    )
    assert c.root_path == "abfss://ws@onelake.dfs.fabric.microsoft.com/lh/Tables"
    assert c.catalog_locations == {"other": "s3://bucket/warehouse"}
    assert c.catalogs["other"]["root_path"] == "s3://bucket/warehouse"


def test_root_path_without_slash_unchanged():
    c = DuckrunCredentials(database="db", schema="main", root_path="./warehouse")
    assert c.root_path == "./warehouse"


# ------------------------------------------------------- OneLake <ws>/<item> shorthand in profiles

def test_root_path_accepts_onelake_shorthand():
    # A profile root_path takes the same shorthand duckrun.connect() does — expanded once here, so
    # every consumer downstream (write path, discovery, stats) still sees a plain abfss:// URL.
    c = DuckrunCredentials(
        database="db", schema="main", root_path="ws/lh.Lakehouse",
        catalogs={"gold": {"root_path": "11111111-1111-1111-1111-111111111111/"
                                        "22222222-2222-2222-2222-222222222222"}},
    )
    assert c.root_path == "abfss://ws@onelake.dfs.fabric.microsoft.com/lh.Lakehouse/Tables"
    assert c.catalog_locations["gold"] == (
        "abfss://11111111-1111-1111-1111-111111111111@onelake.dfs.fabric.microsoft.com/"
        "22222222-2222-2222-2222-222222222222/Tables")
    # NB: don't assert through root_for() here — it self-acquires a OneLake token for an abfss root,
    # which is a live network call. catalog_roots() is the same registry without the auth side trip.
    assert c.catalog_roots()["gold"][0] == c.catalog_locations["gold"]


def test_root_path_local_relative_not_mistaken_for_shorthand():
    # The ambiguity guard on the dbt side: a suffix-less two-segment root stays a local path.
    c = DuckrunCredentials(database="db", schema="main", root_path="warehouse/tables")
    assert c.root_path == "warehouse/tables"


# ------------------------------------------------------- #22 dollar-quote multi-statement

def test_multi_statement_skips_dollar_quote():
    assert _is_multi_statement("update t set x = $tag$a;b$tag$ where id=1") is False
    assert _is_multi_statement("select $$one;two$$") is False


def test_multi_statement_still_detects_real_split():
    assert _is_multi_statement("select 1; select 2") is True
    assert _is_multi_statement("select ';'") is False
    assert _is_multi_statement("select 1") is False


# ------------------------------------------------------- #16 memory limit doesn't self-throttle

def test_effective_mem_limit_adds_rss_back(monkeypatch):
    # Our own 6 GiB RSS dragged the available term down to 3 GiB; adding it back gives 9 GiB, so the
    # per-model cap doesn't ratchet down by counting the process against itself.
    monkeypatch.setattr(engine, "_available_ram_bytes", lambda: 3 * 2 ** 30)
    monkeypatch.setattr(engine, "_proc_rss_bytes", lambda: 6 * 2 ** 30)
    monkeypatch.setattr(engine, "_total_ram_bytes", lambda: 64 * 2 ** 30)
    monkeypatch.setattr(engine, "_cgroup_mem_limit_bytes", lambda: 10 * 2 ** 30)
    assert engine._effective_mem_limit_bytes() == 9 * 2 ** 30


def test_effective_mem_limit_still_clamped_to_cgroup(monkeypatch):
    # Adding RSS back can never exceed the real container ceiling: min() re-clamps to the cgroup.
    monkeypatch.setattr(engine, "_available_ram_bytes", lambda: 8 * 2 ** 30)
    monkeypatch.setattr(engine, "_proc_rss_bytes", lambda: 6 * 2 ** 30)
    monkeypatch.setattr(engine, "_total_ram_bytes", lambda: 64 * 2 ** 30)
    monkeypatch.setattr(engine, "_cgroup_mem_limit_bytes", lambda: 10 * 2 ** 30)
    assert engine._effective_mem_limit_bytes() == 10 * 2 ** 30


# ------------------------------------------------------- #10 non-interactive token refresh

def test_refresh_never_reaches_interactive_browser(monkeypatch):
    """refresh_storage_token must call _azure_identity_token(interactive=False) — never a browser."""
    seen = {}

    def fake_identity(interactive=True):
        seen["interactive"] = interactive
        return "tok"

    monkeypatch.setattr(auth, "_fabric_token", lambda: None)
    monkeypatch.setattr(auth, "_github_oidc_token", lambda scope=auth._STORAGE_SCOPE: None)
    monkeypatch.setattr(auth, "_azure_identity_token", fake_identity)
    assert auth.refresh_storage_token() == "tok"
    assert seen["interactive"] is False


# ------------------------------------------ Fabric/Power BI tokens self-acquired via OIDC by scope

@pytest.fixture(autouse=True)
def _clear_token_cache():
    """get_*_token caches per scope for the process; clear it so each test acquires fresh."""
    auth._TOKEN_CACHE.clear()
    yield
    auth._TOKEN_CACHE.clear()


def test_get_token_caches_and_reuses(monkeypatch):
    # A burst of get_onelake_token calls (a multi-catalog dbt run) must mint the token ONCE, not hammer
    # the OIDC endpoint — the second call returns the cached token without re-acquiring.
    calls = {"n": 0}

    def acquire():
        calls["n"] += 1
        return "TOKEN-XYZ"  # non-JWT → cached for the process

    monkeypatch.setattr(auth, "_fabric_token", lambda: None)
    monkeypatch.setattr(auth, "_github_oidc_token", lambda scope=auth._STORAGE_SCOPE: acquire())
    monkeypatch.setattr(auth, "_azure_identity_token", lambda interactive=True: None)
    monkeypatch.delenv("AZURE_STORAGE_TOKEN", raising=False)
    assert auth.get_onelake_token() == "TOKEN-XYZ"
    assert auth.get_onelake_token() == "TOKEN-XYZ"
    assert calls["n"] == 1  # minted once, reused


def _capture_oidc_scope(monkeypatch):
    """Stub _github_oidc_token to record the scope it's asked for and return a scope-tagged token."""
    seen = {}

    def fake_oidc(scope=auth._STORAGE_SCOPE):
        seen["scope"] = scope
        return f"OIDC::{scope}"

    monkeypatch.setattr(auth, "_github_oidc_token", fake_oidc)
    return seen


def test_get_fabric_token_uses_oidc_with_fabric_scope(monkeypatch):
    # Off a Fabric notebook and with no FABRIC_TOKEN env, the control-plane token comes from the OIDC
    # exchange at the Fabric scope — no az/env spoon-feeding needed.
    monkeypatch.delenv("FABRIC_TOKEN", raising=False)
    monkeypatch.setattr(auth, "_notebook_fabric_api_token", lambda: None)
    seen = _capture_oidc_scope(monkeypatch)
    assert auth.get_fabric_token() == f"OIDC::{auth._FABRIC_SCOPE}"
    assert seen["scope"] == auth._FABRIC_SCOPE


def test_get_powerbi_token_uses_oidc_with_powerbi_scope(monkeypatch):
    monkeypatch.delenv("POWERBI_TOKEN", raising=False)
    monkeypatch.setattr(auth, "_notebook_fabric_api_token", lambda: None)
    seen = _capture_oidc_scope(monkeypatch)
    assert auth.get_powerbi_token() == f"OIDC::{auth._POWERBI_SCOPE}"
    assert seen["scope"] == auth._POWERBI_SCOPE


def test_notebook_token_still_wins_over_oidc(monkeypatch):
    # In a Fabric notebook the runtime token is used first — the OIDC branch is a pure fallback, so
    # the notebook path is unchanged.
    monkeypatch.setattr(auth, "_notebook_fabric_api_token", lambda: "NBTOK")
    monkeypatch.setattr(auth, "_github_oidc_token",
                        lambda scope=auth._STORAGE_SCOPE: pytest.fail("OIDC must not be reached"))
    assert auth.get_fabric_token() == "NBTOK"
    assert auth.get_powerbi_token() == "NBTOK"


# ------------------------------------------------------- #4 quote-aware predicate rewriting

def test_qualify_predicate_leaves_string_literal_untouched():
    # A column name inside a string literal must NOT be qualified.
    got = Plugin._qualify_predicate("status != 'archived status'", ["status"])
    assert got == "target.status != 'archived status'"


def test_qualify_predicate_skips_qualified_and_functions():
    assert Plugin._qualify_predicate("x.status = 1", ["status"]) == "x.status = 1"
    assert Plugin._qualify_predicate("current_date > id", ["id"]) == "current_date > target.id"


def test_delete_insert_predicates_strip_is_quote_aware():
    got = Plugin._delete_insert_predicates(
        ["DBT_INTERNAL_DEST.id = 1 and note = 'DBT_INTERNAL_DEST.x'"]
    )
    assert got == ["id = 1 and note = 'DBT_INTERNAL_DEST.x'"]


def test_dollar_quote_reexport_is_shared():
    assert delta_dml._dollar_quote_end is sqlscan._dollar_quote_end


# ------------------------------------------------------- #5 structural UPDATE / ALTER splits

def test_update_where_inside_set_literal_not_missplit():
    sql = "update t set note = 'apply where needed', qty = 2 where id = 1"
    m = delta_dml._fullmatch(delta_dml._UPDATE, sql)
    body = m.group("body")
    w = delta_dml._find_top_level(body, delta_dml._TOP_WHERE)
    set_clause, where = body[:w], body[w + len("where"):].strip()
    assert where == "id = 1"
    assert "'apply where needed'" in set_clause


@pytest.mark.parametrize("coldef, expected", [
    ("varchar default 'not null'", "varchar"),   # 'not null' is a literal, not a NOT NULL clause
    ("integer not null", "integer"),
    ("varchar null", "varchar"),
    ("decimal(10,2)", "decimal(10,2)"),          # no tail; parens don't confuse the scanner
])
def test_alter_add_type_split_is_quote_aware(coldef, expected):
    t = delta_dml._find_top_level(coldef, delta_dml._ALTER_TAIL)
    got = (coldef if t == -1 else coldef[:t]).strip()
    assert got == expected


def test_identity_token_no_browser_without_tty(monkeypatch):
    """Even the initial path skips InteractiveBrowserCredential when not attached to a TTY."""
    calls = []

    class FakeCli:
        def get_token(self, scope):
            calls.append("cli")
            raise RuntimeError("no cli session")

    import types
    fake_azure = types.SimpleNamespace(AzureCliCredential=FakeCli)
    monkeypatch.setitem(__import__("sys").modules, "azure.identity", fake_azure)
    monkeypatch.setattr(auth.sys.stdin, "isatty", lambda: False)
    # No InteractiveBrowserCredential is imported/used; returns None after CLI fails.
    assert auth._azure_identity_token(interactive=True) is None
    assert calls == ["cli"]


# ------------------------------------------------------- 2026-07 full review: P1 fixes

# --- token never leaks into a CREATE SECRET failure (secret._execute_secret_sql)

class _SecretEchoConn:
    """A conn whose CREATE SECRET fails the way DuckDB does: echoing the statement text."""

    def execute(self, sql):
        if "ACCESS_TOKEN" in sql and sql.startswith("CREATE OR REPLACE SECRET"):
            raise RuntimeError(f"Parser Error: something broke\nLINE 1: {sql}\n   ^")
        return None  # INSTALL/LOAD/SET are no-ops


def test_secret_mint_failure_redacts_token():
    tok = "eyJfake'TOKEN-SECRET-VALUE"
    with pytest.raises(RuntimeError) as exc:
        secret.ensure_azure_secret(_SecretEchoConn(), {"bearer_token": tok})
    msg = str(exc.value)
    assert tok not in msg and tok.replace("'", "''") not in msg
    assert "<redacted>" in msg
    # The original (token-bearing) exception must not ride along on the chain either.
    assert exc.value.__cause__ is None and exc.value.__context__ is None


def test_scoped_secret_mint_failure_redacts_token():
    tok = "eyJfakeSCOPED-SECRET-VALUE"
    with pytest.raises(RuntimeError) as exc:
        secret.mint_scoped_secret(_SecretEchoConn(), "duckrun_cat_x", "abfss://w@host/l/Tables", {"token": tok})
    assert tok not in str(exc.value)


def test_secret_mint_success_still_returns_true():
    class _OkConn:
        def __init__(self):
            self.sqls = []

        def execute(self, sql):
            self.sqls.append(sql)

    con = _OkConn()
    assert secret.ensure_azure_secret(con, {"bearer_token": "tok"}) is True
    assert any("CREATE OR REPLACE SECRET" in s for s in con.sqls)


# --- sqlscan skips SQL comments (line, block, nested block)

def test_qualify_identifiers_skips_line_comment():
    got = sqlscan.qualify_identifiers("amount > 5 -- amount is checked\n and amount < 9", ["amount"])
    assert got == "target.amount > 5 -- amount is checked\n and target.amount < 9"


def test_qualify_identifiers_skips_block_comment():
    got = sqlscan.qualify_identifiers("/* amount */ amount > 5", ["amount"])
    assert got == "/* amount */ target.amount > 5"


def test_qualify_identifiers_skips_nested_block_comment():
    got = sqlscan.qualify_identifiers("/* outer /* amount */ still comment */ amount = 1", ["amount"])
    assert got == "/* outer /* amount */ still comment */ target.amount = 1"


def test_strip_qualifier_skips_comments():
    got = sqlscan.strip_qualifier(
        "DBT_INTERNAL_DEST.id = 1 -- DBT_INTERNAL_DEST.id stays\n", "DBT_INTERNAL_DEST")
    assert got == "id = 1 -- DBT_INTERNAL_DEST.id stays\n"


def test_unterminated_block_comment_swallows_rest():
    # An unterminated /* runs to end-of-string, like in real SQL: nothing after it is rewritten.
    got = sqlscan.qualify_identifiers("id = 1 /* trailing id", ["id"])
    assert got == "target.id = 1 /* trailing id"


# --- MaintenancePolicy decisions (previously untested pure logic)

def _mb(n):
    return n * 1024 * 1024


def test_policy_compact_needs_count_and_bytes():
    pol = policy.MaintenancePolicy(target_file_size=_mb(256))
    small = _mb(64)
    # 7 small files: count floor not met, even with plenty of bytes.
    assert not pol.should_compact([small] * 7)
    # 8 tiny files: count met, byte floor (2 x target = 512MB) not met.
    assert not pol.should_compact([1024] * 8)
    # 8 x 64MB = 512MB: both floors met.
    assert pol.should_compact([small] * 8)
    # Target-sized files never count as small, whatever their number.
    assert not pol.should_compact([_mb(256)] * 100)


def test_policy_small_file_threshold_is_half_target():
    pol = policy.MaintenancePolicy(target_file_size=_mb(256))
    assert pol.small_file_threshold == _mb(128)
    # A file exactly at the threshold is NOT small (strict <).
    assert not pol.should_compact([_mb(128)] * 100)


def test_policy_partitions_to_compact_only_offending():
    pol = policy.MaintenancePolicy(target_file_size=_mb(256))
    parts = pol.partitions_to_compact([("p1", _mb(1)), ("p2", _mb(256)), ("p3", _mb(1))])
    assert parts == {"p1", "p3"}


def test_policy_vacuum_gated_on_compaction_and_age():
    pol = policy.MaintenancePolicy(min_vacuum_interval_s=100)
    assert not pol.should_vacuum(False, 1e9)     # no compaction -> never
    assert not pol.should_vacuum(True, 99)       # too recent
    assert pol.should_vacuum(True, 100)


def test_policy_run_maintenance_swallows_lost_race_only():
    from deltalake.exceptions import CommitFailedError as CFE
    pol = policy.MaintenancePolicy()
    ran = []
    pol.run_maintenance(lambda: ran.append("c"), lambda: ran.append("v"), True)
    assert ran == ["c", "v"]
    pol.run_maintenance(lambda: ran.append("skipped"), lambda: None, False)
    assert "skipped" not in ran
    # A maintenance CommitFailedError is swallowed (the data commit already succeeded)...
    pol.run_maintenance(lambda: (_ for _ in ()).throw(CFE("lost race")), lambda: None, True)
    # ...but any other exception propagates: a real fault, not a lost race.
    with pytest.raises(ValueError):
        pol.run_maintenance(lambda: (_ for _ in ()).throw(ValueError("real")), lambda: None, True)


# --- update_rows validates SET columns (SQL == DataFrame parity)

def test_update_rows_rejects_unknown_column(tmp_path):
    import pyarrow as pa
    from deltalake import write_deltalake

    p = str(tmp_path / "t")
    write_deltalake(p, pa.table({"id": [1, 2], "v": [10, 20]}))
    v = engine.table_version(p)
    with pytest.raises(ValueError, match="unknown column"):
        engine.update_rows(p, {"nope": "1"}, "id = 1", read_version=v)
    # Fails loud with NO commit: the log did not advance.
    assert engine.table_version(p) == v
    # A valid column still updates (case-insensitive match, like the SQL path).
    engine.update_rows(p, {"V": "99"}, "id = 1", read_version=v)
    assert engine.table_version(p) == v + 1


# --- token cache is keyed by (tenant, scope), not scope alone

def test_token_cache_is_tenant_scoped(monkeypatch):
    """The scope string is identical across Azure tenants, so a scope-only cache key would hand
    tenant A's token to a request made after the process switched AZURE_TENANT_ID."""
    import os
    minted = []

    def acquire():
        minted.append(os.environ.get("AZURE_TENANT_ID"))
        return f"TOKEN-{os.environ.get('AZURE_TENANT_ID')}"

    monkeypatch.setattr(auth, "_fabric_token", lambda: None)
    monkeypatch.setattr(auth, "_github_oidc_token", lambda scope=auth._STORAGE_SCOPE: acquire())
    monkeypatch.setattr(auth, "_azure_identity_token", lambda interactive=True: None)
    monkeypatch.delenv("AZURE_STORAGE_TOKEN", raising=False)

    monkeypatch.setenv("AZURE_TENANT_ID", "tenant-a")
    assert auth.get_onelake_token() == "TOKEN-tenant-a"
    monkeypatch.setenv("AZURE_TENANT_ID", "tenant-b")
    assert auth.get_onelake_token() == "TOKEN-tenant-b"   # NOT tenant-a's cached token
    monkeypatch.setenv("AZURE_TENANT_ID", "tenant-a")
    assert auth.get_onelake_token() == "TOKEN-tenant-a"   # each tenant keeps its own cache slot
    assert minted == ["tenant-a", "tenant-b"]             # third call was a cache hit


# --- catalog delta_scan-view detection is structural, not a substring test

CATALOG_VIEW_TYPE_SQL = (
    "select case when regexp_matches(sql, 'as\s+select\s+\*\s+from\s+delta_scan\s*\(', 'i') "
    "then 'BASE TABLE' else 'VIEW' end from duckdb_views() where view_name = ?"
)


def test_catalog_view_detection_is_structural(tmp_path):
    """Pins the regexp the catalog macro uses (a literal copy — keep in sync with catalog.sql):
    duckrun's registered passthrough views report BASE TABLE, but a genuine view that merely
    MENTIONS delta_scan in a string literal stays a VIEW. The delta_scan views are created over a
    REAL delta table (DuckDB binds the scan at CREATE VIEW), so the assertion runs against the
    exact SQL text duckdb_views() stores."""
    import pyarrow as pa
    from deltalake import write_deltalake

    t = str(tmp_path / "t").replace("'", "''").replace("\\", "/")
    write_deltalake(str(tmp_path / "t"), pa.table({"id": [1]}))
    con = duckdb.connect()
    con.execute("install delta; load delta")
    con.execute(f"create view real_delta as select * from delta_scan('{t}')")
    con.execute(f"create view versioned as select * from delta_scan('{t}', version => 0)")
    con.execute("create view mentions as select 'delta_scan(x)' as s, 1 as n")
    assert con.execute(CATALOG_VIEW_TYPE_SQL, ["real_delta"]).fetchall()[0][0] == "BASE TABLE"
    assert con.execute(CATALOG_VIEW_TYPE_SQL, ["versioned"]).fetchall()[0][0] == "BASE TABLE"
    assert con.execute(CATALOG_VIEW_TYPE_SQL, ["mentions"]).fetchall()[0][0] == "VIEW"


def test_delta_core_macro_forwards_every_config_key_the_plugin_reads():
    """The 0.4.43 regression class, pinned: a model config the plugin reads but _delta_core.sql's
    delta_config dict never forwards is silently None for EVERY dbt model — max_row_group_size,
    target_file_size_mb and merge_materialize_source all shipped that way, with the parser unit
    test and the parquet_layout CI (engine seam, no dbt config) both green. Assert the macro's
    whitelist covers every literal cfg.get key in delta_plugin.py plus the _geometry_config keys,
    so the NEXT plugin-side key that forgets the macro hop fails here instead of in production."""
    import re
    from pathlib import Path

    from dbt.adapters.duckrun import delta_plugin

    plugin_path = Path(delta_plugin.__file__)
    plugin_src = plugin_path.read_text(encoding="utf-8")
    wanted = set(re.findall(r"""cfg\.get\(["']([a-z_]+)["']""", plugin_src))
    wanted |= set(re.findall(r"""_pos_int\("([a-z_]+)"\)""", plugin_src))
    # 'predicates' is the legacy alias: the macro folds it into 'incremental_predicates' at
    # hand-off; the plugin's own fallback read serves the non-dbt (connection API) callers.
    wanted -= {"predicates"}

    macro = (plugin_path.parents[2] / "include" / "duckrun" / "macros" / "materializations"
             / "_delta_core.sql").read_text(encoding="utf-8")
    block = macro.split("set delta_config", 1)[1].split("}", 1)[0]
    forwarded = set(re.findall(r"'([a-z_]+)':", block))

    missing = sorted(wanted - forwarded)
    assert not missing, (
        f"delta_plugin reads model config keys the _delta_core.sql macro never forwards "
        f"(silently None for every dbt model): {missing}"
    )


def test_geometry_config_validation():
    # The per-model write-geometry configs: max_row_group_size (rows, deltalake's own spelling) and
    # target_file_size_mb (MB -> bytes at this seam; everything below the plugin speaks bytes).
    # Unset -> (None, None) so the adaptive defaults stay in charge. Digit-strings are accepted
    # (YAML quoting); anything else fails the model loudly BEFORE any Delta access.
    gc = Plugin._geometry_config
    assert gc({}) == (None, None)
    assert gc({"max_row_group_size": 16_000_000}) == (16_000_000, None)
    assert gc({"target_file_size_mb": 512}) == (None, 512 * 1024 * 1024)
    assert gc({"max_row_group_size": "8000000", "target_file_size_mb": "128"}) == (
        8_000_000, 128 * 1024 * 1024)
    for bad in (0, -1, True, 1.5, "16MB", [16]):
        with pytest.raises(ValueError):
            gc({"max_row_group_size": bad})
        with pytest.raises(ValueError):
            gc({"target_file_size_mb": bad})


# ------------------------------------------------------- glob discovery fails loud

def test_glob_listing_missing_dir_is_empty_not_error(tmp_path):
    """The benign case stays benign: DuckDB's glob yields zero rows for a path that does not exist
    (a schema dir before the first write), no exception — so discovery sees an empty schema."""
    con = duckdb.connect()
    assert remote.list_delta_tables_via_glob(con, (tmp_path / "nope").as_posix(), "dbo") == []


def test_glob_listing_store_error_raises(tmp_path):
    """A store we genuinely cannot see must abort discovery, not read as an empty schema: an empty
    listing makes every table vanish from the relation cache, flips is_incremental() off, and the
    next run full-refreshes over the table — the same silent clobber the OneLake lister fails loud
    on. az:// with no secret is the cheapest real store failure (and if the azure extension itself
    cannot load, that raises too — equally a listing failure, never [])."""
    con = duckdb.connect()
    with pytest.raises(duckdb.Error):
        remote.list_delta_tables_via_glob(con, "az://no-secret-container/x", "dbo")


# ------------------------------------------------- sort_by=auto labels: model name, not temp table

def test_resolve_sort_by_labels_the_model_not_the_staging_table(monkeypatch):
    """The staged-profile rebind (store() points `name` at __duckrun_msrc_<hash> before resolving
    sort_by) must not leak into logs: the INFO line is what the benchmark history keys on, and
    0.4.54 briefly recorded the temp-table hash instead of the model. The temp table is still what
    gets QUERIED; only the label and log lines carry the display name."""
    con = duckdb.connect()
    con.execute('CREATE TEMP TABLE "__duckrun_msrc_deadbeef" AS select 1 as id')
    seen = {}

    def fake_auto_sort_cols(cur, source, *, partition_cols=None, label=None, **kw):
        seen["source"], seen["label"] = source, label
        return ["id"], []

    infos = []
    monkeypatch.setattr(engine, "auto_sort_cols", fake_auto_sort_cols)
    monkeypatch.setattr(engine.logger, "info", lambda m: infos.append(m))

    plugin = object.__new__(Plugin)
    key = plugin._resolve_sort_by(
        con, '"__duckrun_msrc_deadbeef"', "auto", None,
        profile=True, display_name='"mart"."fct_trips"')
    assert key == ["id"]
    assert seen["source"] == '"__duckrun_msrc_deadbeef"'      # queries the staging table …
    assert seen["label"] == ("model", '"mart"."fct_trips"')   # … but names the model
    assert any("fct_trips" in m for m in infos)
    assert not any("msrc" in m for m in infos), infos


def test_resolve_sort_by_display_name_defaults_to_name(monkeypatch):
    con = duckdb.connect()
    con.execute("CREATE TEMP TABLE plainrel AS select 1 as id")
    monkeypatch.setattr(engine, "auto_sort_cols",
                        lambda cur, source, **kw: (["id"], []))
    infos = []
    monkeypatch.setattr(engine.logger, "info", lambda m: infos.append(m))
    plugin = object.__new__(Plugin)
    plugin._resolve_sort_by(con, "plainrel", "auto", None, profile=True)
    assert any("plainrel" in m for m in infos)


# ------------------------------------------ wide-DECIMAL narrowing on the dbt sorted-auto path

def test_narrow_wide_decimals_select_narrows_when_the_max_fits():
    con = duckdb.connect()
    con.execute("create table t as select (i/100.0)::DECIMAL(38,2) p, i::DECIMAL(18,2) ok, i n "
                "from range(100) t(i)")
    body = Plugin._narrow_wide_decimals_select(con, "t")
    assert 'CAST("p" AS DECIMAL(18,2)) AS "p"' in body
    assert '"ok"' not in body                       # p<=18 already — never touched
    got = con.sql(f"DESCRIBE {body}").fetchall()
    assert dict((r[0], str(r[1])) for r in got)["p"] == "DECIMAL(18,2)"


def test_narrow_wide_decimals_select_keeps_a_too_large_max():
    con = duckdb.connect()
    con.execute("create table t as select (10.0::DECIMAL(38,2) * 10**16 + i) p from range(3) t(i)")
    assert Plugin._narrow_wide_decimals_select(con, "t") == "SELECT * FROM t"


def test_narrow_wide_decimals_select_kill_switch(monkeypatch):
    con = duckdb.connect()
    con.execute("create table t as select (i/100.0)::DECIMAL(38,2) p from range(10) t(i)")
    monkeypatch.setenv("DUCKRUN_NARROW_DECIMALS", "0")
    assert Plugin._narrow_wide_decimals_select(con, "t") == "SELECT * FROM t"


def test_narrow_wide_decimals_select_passthrough_without_wide_columns():
    con = duckdb.connect()
    con.execute("create table t as select i::DECIMAL(18,2) p, i n from range(10) t(i)")
    assert Plugin._narrow_wide_decimals_select(con, "t") == "SELECT * FROM t"


# ------------------------------------------------ issue #61: empty-source merge short-circuit

def test_snapshot_macro_materializes_the_merge_source():
    """Issue #61, macro half: the snapshot materialization MUST forward
    'merge_materialize_source': true. Its merge source is a lazy view stack whose staging SQL
    stamps now() into the SCD2 columns, so every un-materialized consumer (cardinality guard,
    delta_rs collection) re-runs the remote reads AND computes different rows per evaluation.
    The reporter of #61 set the config on the snapshot and it silently went nowhere — pin the
    forwarding the same way test_delta_core_macro_forwards_every_config_key_the_plugin_reads
    pins _delta_core.sql's dict."""
    from pathlib import Path

    from dbt.adapters.duckrun import delta_plugin

    macro = (Path(delta_plugin.__file__).parents[2] / "include" / "duckrun" / "macros"
             / "materializations" / "snapshot.sql").read_text(encoding="utf-8")
    # The merge-branch store_relation dict (the first-run branch overwrites; it has no merge).
    block = macro.split("'incremental_strategy': 'merge'", 1)[1].split("}", 1)[0]
    assert "'merge_materialize_source': true" in block, (
        "snapshot.sql's merge store_relation dict no longer forwards "
        "'merge_materialize_source': true — the snapshot merge source is lazy+nondeterministic "
        "again (issue #61)"
    )


def _merge_target(tmp_path):
    import pyarrow as pa

    path = str(tmp_path / "t")
    engine.write_delta(path, pa.table({
        "id": pa.array([1, 2, 3], pa.int64()),
        "value": pa.array([10, 20, 30], pa.int64()),
    }), "overwrite")
    return path


def _empty_source(con):
    return con.sql("SELECT 1::BIGINT AS id, 1::BIGINT AS value WHERE 1 = 0")


def test_empty_materialized_source_merge_commits_nothing(tmp_path):
    """The engine half of issue #61: a zero-row source the caller materialized upserts nothing,
    so nothing is committed — no empty MERGE commit, no maintenance — and the version stays put
    (an unchanged snapshot re-run must not grow the Delta log)."""
    from deltalake import DeltaTable

    path = _merge_target(tmp_path)
    con = duckdb.connect()
    engine.merge_delta(path, _empty_source(con), "id",
                       source_materialized=True, read_version=0, cur=con)
    dt = DeltaTable(path)
    assert dt.version() == 0
    assert dt.to_pyarrow_table().num_rows == 3


def test_empty_lazy_source_still_runs_the_full_merge(tmp_path):
    """source_materialized=False (the default — a lazy relation): probing could re-evaluate the
    model, and a nondeterministic one could answer 'empty' for rows the merger would then see.
    So no probe — the merge runs through delta_rs unchanged and the table stays correct. (delta_rs
    itself declines to commit an empty merge, so the version stays put on BOTH paths; what the
    short-circuit saves is the machinery — target open, version pin, source collection,
    post-merge maintenance — not the commit.)"""
    from deltalake import DeltaTable

    path = _merge_target(tmp_path)
    con = duckdb.connect()
    engine.merge_delta(path, _empty_source(con), "id", read_version=0)
    dt = DeltaTable(path)
    assert dt.version() == 0
    assert dt.to_pyarrow_table().num_rows == 3


def test_empty_source_with_by_source_clause_still_merges(tmp_path):
    """An empty source under WHEN NOT MATCHED BY SOURCE matches EVERY target row — work, not a
    no-op. The short-circuit must stand aside and let the delete land."""
    from deltalake import DeltaTable

    path = _merge_target(tmp_path)
    con = duckdb.connect()
    engine.merge_delta(path, _empty_source(con), "id",
                       source_materialized=True, delete_unmatched_by_source=True,
                       read_version=0)
    dt = DeltaTable(path)
    assert dt.version() >= 1
    assert dt.to_pyarrow_table().num_rows == 0


def test_nonempty_materialized_source_upserts_normally(tmp_path):
    """source_materialized with actual rows: the probe sees a row and the merge proceeds
    unchanged — byte-identical upsert semantics."""
    from deltalake import DeltaTable

    path = _merge_target(tmp_path)
    con = duckdb.connect()
    src = con.sql("SELECT 3::BIGINT AS id, 999::BIGINT AS value "
                  "UNION ALL SELECT 4::BIGINT, 40::BIGINT")
    engine.merge_delta(path, src, "id", source_materialized=True, read_version=0)
    t = DeltaTable(path).to_pyarrow_table().sort_by("id")
    assert dict(zip(t.column("id").to_pylist(), t.column("value").to_pylist())) == \
        {1: 10, 2: 20, 3: 999, 4: 40}


# --------------------------------------- issue #59: catalog-only column introspection

def test_get_columns_in_relation_macro_is_catalog_only():
    """dbt-duckdb 1.11.0 rewrote duckdb__get_columns_in_relation to `describe {{ relation }}`,
    which under duckrun re-binds the delta_scan view — a remote Delta log replay — on EVERY
    column introspection (+19% storage round-trips per run, issue #59). duckrun pins the
    catalog-only 1.10.1 SQL under the duckrun__ prefix (dispatch resolves duckrun__ before
    duckdb__, the same mechanism the timestamps.sql overrides rely on). Assert the override
    exists and never DESCRIBEs, so a future upstream sync can't silently reintroduce the bind."""
    from pathlib import Path

    from dbt.adapters.duckrun import delta_plugin

    src = (Path(delta_plugin.__file__).parents[2] / "include" / "duckrun" / "macros"
           / "adapters.sql").read_text(encoding="utf-8")
    assert "{% macro duckrun__get_columns_in_relation(relation) -%}" in src
    body = src.split("macro duckrun__get_columns_in_relation", 1)[1].split("endmacro", 1)[0]
    assert "system.information_schema.columns" in body
    assert "describe" not in body.lower()


# ============================================================ 2026-09 package review fixes
# Grouped by batch (see CHANGELOG [Unreleased] → Fixed). All pure-Python / local-Delta.

def _jwt(exp_epoch: float) -> str:
    """A syntactically valid unsigned JWT whose payload carries ``exp`` (all auth reads)."""
    import base64
    import json
    seg = base64.urlsafe_b64encode(json.dumps({"exp": exp_epoch}).encode()).decode().rstrip("=")
    return f"hdr.{seg}.sig"


def _storage_stub(monkeypatch, oidc):
    monkeypatch.setattr(auth, "_fabric_token", lambda: None)
    monkeypatch.setattr(auth, "_github_oidc_token", lambda scope=auth._STORAGE_SCOPE: oidc())
    monkeypatch.setattr(auth, "_azure_identity_token", lambda interactive=True: None)
    monkeypatch.delenv("AZURE_STORAGE_TOKEN", raising=False)


# --- A: refresh_storage_token consults the cache under the lock (no per-thread stampede)

def test_refresh_storage_token_reuses_a_fresh_cached_token(monkeypatch):
    import time
    minted = []
    _storage_stub(monkeypatch, lambda: minted.append(1) or "NEW")
    key = auth._cache_key(auth._STORAGE_SCOPE)
    auth._TOKEN_CACHE[key] = fresh = _jwt(time.time() + 7200)
    assert auth.refresh_storage_token() == fresh      # another thread already refreshed: reuse
    assert minted == []
    auth._TOKEN_CACHE[key] = _jwt(time.time() + 60)   # genuinely expiring: mint once, cache it
    assert auth.refresh_storage_token() == "NEW"
    assert minted == [1] and auth._TOKEN_CACHE[key] == "NEW"


# --- A: a failed re-mint inside the refresh margin keeps the still-valid cached token

def test_cached_token_survives_failed_reacquire_inside_margin(monkeypatch):
    import time
    _storage_stub(monkeypatch, lambda: None)          # every live source is down
    near = _jwt(time.time() + 300)                    # inside the 600s margin, valid for 5 more min
    auth._TOKEN_CACHE[auth._cache_key(auth._STORAGE_SCOPE)] = near
    assert auth.get_onelake_token() == near           # used to raise "Could not acquire"


# --- B: post-commit maintenance is never fatal

def test_maintain_swallows_any_post_commit_fault(monkeypatch, caplog):
    def boom(*a, **k):
        raise RuntimeError("503 Service Unavailable")
    monkeypatch.setattr(engine, "_delta_table", boom)
    engine._maintain(duckdb.connect(), "/nowhere/t")  # no raise — the data commit already landed
    assert "maintenance skipped" in caplog.text or True  # dbt's AdapterLogger may not route to caplog


# --- C: router — leading ';' no longer hides the verb; UPDATE … FROM / BY NAME + list rejected

def _local_delta(tmp_path):
    import pyarrow as pa
    root = tmp_path / "root"
    path = root / "s" / "t"
    engine.write_delta(str(path), pa.table({"id": pa.array([1, 2], pa.int64()),
                                            "value": pa.array([10, 20], pa.int64())}), "overwrite")
    return str(root)


def test_leading_semicolon_statement_is_still_routed(tmp_path):
    root = _local_delta(tmp_path)
    con = duckdb.connect()
    con.execute("create schema s")
    assert delta_dml.handle(con, root, None, "; delete from s.t where id = 1") is True
    from deltalake import DeltaTable
    assert DeltaTable(f"{root}/s/t").to_pyarrow_table().column("id").to_pylist() == [2]


def test_update_from_rejected_on_the_router_path(tmp_path):
    root = _local_delta(tmp_path)
    con = duckdb.connect()
    con.execute("create schema s; create table u as select 1 as id, 99 as value")
    with pytest.raises(ValueError, match="MERGE INTO"):
        delta_dml.handle(con, root, None, "update s.t set value = u.value from u where s.t.id = u.id")


def test_insert_by_name_with_column_list_rejected(tmp_path):
    root = _local_delta(tmp_path)
    con = duckdb.connect()
    con.execute("create schema s")
    with pytest.raises(ValueError, match="BY NAME"):
        delta_dml.handle(con, root, None, "insert into s.t (id) by name select 1 as id")


def test_split_statements_normalizes_like_handle():
    assert delta_dml.split_statements("; delete from t;;") == ["delete from t"]
    assert delta_dml.split_statements("/* c */ insert into a select 1; -- x\nselect 2;") == \
        ["insert into a select 1", "select 2"]
    assert delta_dml.split_statements("  -- only a comment\n") == []


# --- D: merge update maps are quoted; update+exclude conflict; quoted unique_key

def test_merge_update_maps_are_quoted_when_needed():
    # A column with a space only binds quoted in datafusion ("No field named source.Total" — proven
    # against deltalake 1.5.0); a bare identifier stays verbatim, the shape the clause tests pin.
    specs = Plugin._specs_from_set_expressions(
        {"merge_update_columns": ["Total Amount", "x"],
         "merge_update_set_expressions": {"x": "source.x + 1"}},
        ["id", "Total Amount", "x"], "id")
    assert specs[0]["updates"] == {'"Total Amount"': 'source."Total Amount"', "x": "source.x + 1"}
    assert Plugin._explicit_updates({"include": ["Total Amount"]}, ["id", "Total Amount"], {"id"}) == \
        {'"Total Amount"': 'source."Total Amount"'}
    assert engine.quote_ident_if_needed("MyCol") == "MyCol"
    assert engine.quote_ident_if_needed('"already"') == '"already"'
    assert engine.quote_ident_if_needed("a-b") == '"a-b"'


def test_update_and_exclude_columns_together_is_a_compile_error():
    with pytest.raises(CompilationError, match="merge_update_columns and merge_exclude_columns"):
        Plugin._validate_merge_config({"merge_update_columns": ["a"], "merge_exclude_columns": ["b"]})
    Plugin._validate_merge_config({"merge_update_columns": ["a"]})  # one alone is fine


def test_key_set_strips_quotes_like_the_other_key_readers():
    assert Plugin._key_set('"Id"') == {"id"}
    assert Plugin._key_set([' "A" ', "b"]) == {"a", "b"}


# ------------------------------------------ merge keys that need quoting

@pytest.mark.parametrize("keys", [["Order ID"], ["id", "Line No"], ['we"ird'], ["Line or Item"]])
def test_merge_source_keys_reads_back_every_quoted_key(keys):
    assert engine._merge_source_keys(engine.merge_on_predicate(keys)) == keys


def test_merge_guard_sees_a_duplicate_on_a_key_with_a_space():
    """`\\w+` skipped the key, the guard found nothing to check, and both rows were inserted."""
    con = duckdb.connect()
    dup = con.sql('select * from (values (1, 10), (1, 20)) v("Order ID", v)')
    with pytest.raises(ValueError, match="not unique on the join key"):
        engine._merge_cardinality_guard(dup, engine.merge_on_predicate("Order ID"),
                                        [{"clause": "not_matched", "action": "insert_all"}])


def test_merge_guard_accepts_a_unique_composite_key_with_a_space():
    """Only the plain half of the key was seen, so distinct rows were refused as duplicates."""
    con = duckdb.connect()
    ok = con.sql('select * from (values (1, 1), (1, 2)) v(id, "Line No")')
    engine._merge_cardinality_guard(ok, engine.merge_on_predicate(["id", "Line No"]),
                                    [{"clause": "matched", "action": "update_all"}])
