"""
The duckrun adapter: a thin subclass of dbt-duckdb.

State lives entirely in Delta Lake. Writes always go through delta_rs (see engine.py /
delta_plugin.py); DuckDB is only ever used to *read* (via ``delta_scan``) and to run model
logic. Each existing Delta table is surfaced to dbt as a plain ``delta_scan`` view named to
match ``database.schema.identifier`` so ``{{ this }}``, ``ref()`` and ``is_incremental()``
resolve, with no attach or re-attach when a table is created.
"""
from dbt.adapters.base.meta import available
from dbt.adapters.capability import Capability, CapabilityDict, CapabilitySupport, Support
from dbt.adapters.contracts.connection import ConnectionState
from dbt.adapters.events.logging import AdapterLogger
from dbt.adapters.duckdb.connections import DuckDBConnectionManager
from dbt.adapters.duckdb.impl import DuckDBAdapter

from dbt.adapters.duckrun import delta_dml
from dbt.adapters.duckrun import remote
from dbt.adapters.duckrun import secret
from dbt.adapters.duckrun.credentials import DuckrunCredentials
from dbt.adapters.duckrun.environment import DuckrunEnvironment

logger = AdapterLogger("Duckrun")

try:  # dbt 1.8+
    from dbt.adapters.contracts.relation import RelationType
except ImportError:  # pragma: no cover - older layouts
    from dbt.contracts.relation import RelationType


class DuckrunConnectionManager(DuckDBConnectionManager):
    TYPE = "duckrun"

    @classmethod
    def open(cls, connection):
        # Fail loud if the kernel still has Fabric's stale duckdb/deltalake loaded (installed an
        # upgrade but skipped notebookutils.session.restartPython()). Lazy import: same wheel.
        from duckrun._runtime import check_runtime_versions
        check_runtime_versions()
        # duckrun keeps dbt-duckdb's environment model unchanged — ONE DuckDB database instance per
        # process, one child cursor per dbt thread — and only swaps in DuckrunEnvironment for the
        # extra setup it needs (self-acquired OneLake secret, catalog ATTACHes, the DML-intercepting
        # cursor wrapper); see environment.py. Pre-seed the base class's singleton _ENV with it for
        # the local case; remote/MotherDuck fall through to dbt-duckdb's stock environment selection
        # in the base open().
        base = DuckDBConnectionManager
        if connection.state != ConnectionState.OPEN:
            creds = cls.get_credentials(connection.credentials)
            is_local = not getattr(creds, "remote", None) and not getattr(
                creds, "is_motherduck", False
            )
            if is_local:
                with base._LOCK:
                    if not base._ENV or base._ENV.creds != creds:
                        base._ENV = DuckrunEnvironment(creds)
        # dbt-duckdb stores its singleton Environment on whichever class `open` is invoked on.
        # adapter.store_relation() looks it up via the *base* class (DuckDBConnectionManager.env()),
        # so delegate to the base to keep _ENV there, then mirror it onto this subclass.
        handle = base.open(connection)
        DuckrunConnectionManager._ENV = base._ENV
        return handle


class DuckrunAdapter(DuckDBAdapter):
    ConnectionManager = DuckrunConnectionManager
    Credentials = DuckrunCredentials

    # dbt-duckdb declares MicrobatchConcurrency=Full, but that can't hold for a Delta target.
    # Every batch of a microbatch model writes the SAME table, so unlike two independent models
    # they contend rather than parallelize: they serialize on the Delta log anyway, and they race
    # to `create or replace view <model>` (the read view over HEAD) from separate DuckDB
    # transactions — which DuckDB rejects with "Catalog write-write conflict on alter". Declaring
    # it unimplemented makes dbt run one model's batches in order while still running *models*
    # across threads, which is where the parallelism was ever going to come from.
    _capabilities = CapabilityDict(
        {
            **DuckDBAdapter._capabilities,
            Capability.MicrobatchConcurrency: CapabilitySupport(support=Support.NotImplemented),
        }
    )

    def __init__(self, config, mp_context):
        super().__init__(config, mp_context)
        # `threads` is honored from the profile, exactly as in dbt-duckdb — dbt's own default of 1
        # applies when the profile omits it. duckrun used to pin it to 1 because store() hands
        # delta_rs a live Arrow stream off a DuckDB cursor and the delta plugin kept ONE cursor
        # slot, so parallel models could stream from the same connection (which DuckDB rejects
        # outright). The cursor is now per-thread, matching dbt-duckdb's own model of one child
        # cursor per dbt thread, so the pin is gone.
        #
        # Publish the thread count to the engine: it divides the discovery pool (pool_workers)
        # and backs the plugin's multi-thread cursor guard. See engine.set_run_threads.
        from . import engine
        engine.set_run_threads(getattr(config, "threads", 1))
        if engine.RUN_THREADS > 1:
            logger.info(
                f"duckrun: running {engine.RUN_THREADS} threads; concurrent writers share one "
                f"pinned DuckDB memory_limit (DuckDB spills to disk past it), and a microbatch "
                f"model's batches still run in order"
            )

    @available
    def delta_table_exists(self, location) -> bool:
        """True if a Delta table already exists at ``location``."""
        from . import engine
        so = self.config.credentials.storage_options_for_location(location)
        return engine.table_exists(location, so)

    @available
    def delta_version(self, location):
        """Current Delta version at ``location``, or None if the table does not exist. Captured
        at the *start* of a model build (before it reads ``{{ this }}``) so a ``append_if_unchanged`` can
        pin to it: if any writer commits during the run, the append fails instead of landing a
        duplicate."""
        from . import engine
        from deltalake.exceptions import TableNotFoundError
        so = self.config.credentials.storage_options_for_location(location)
        try:
            return engine._delta_table(location, so).version()
        except TableNotFoundError:
            # Genuinely-missing table -> None (first run overwrites; append_if_unchanged has no pin yet).
            # A real fault (transient storage error, bad token) must RE-RAISE: swallowing it here
            # would silently degrade append_if_unchanged's start-of-build pin to HEAD-at-write, reopening
            # the read->write race the pin exists to close.
            return None

    @available
    def delta_state(self, location) -> dict:
        """``{'exists': bool, 'version': int|None}`` from a SINGLE DeltaTable open, so a model's
        materialization asks the log once instead of twice (delta_table_exists + delta_version were
        two separate opens = two remote log replays per model). Same semantics as calling both:
        a genuinely-missing table -> ``{exists: False, version: None}``; a real fault (transient
        storage error, bad token) RE-RAISES rather than masquerading as absent (see delta_version)."""
        from . import engine
        from deltalake.exceptions import TableNotFoundError
        so = self.config.credentials.storage_options_for_location(location)
        try:
            return {"exists": True, "version": engine._delta_table(location, so).version()}
        except TableNotFoundError:
            return {"exists": False, "version": None}

    @available
    def persist_delta_docs(self, location, relation_docs, column_docs) -> None:
        """Persist a model's relation/column descriptions into the Delta table's metadata so they
        survive into a later ``dbt docs generate`` (a fresh process that rebuilds the views from
        disk). Called from the materialization after the write. Best-effort."""
        from . import engine
        so = self.config.credentials.storage_options_for_location(location)
        try:
            engine.persist_docs_to_delta(location, relation_docs, dict(column_docs or {}), so)
        except Exception as exc:  # best-effort: docs persistence must not fail the build
            logger.debug(f"duckrun: could not persist Delta docs at {location!r}: {exc}")

    def _apply_delta_comments(self, cursor, relation, location, dt=None):
        """Re-apply persisted Delta docs (relation + column descriptions) as COMMENT ON statements
        on a freshly (re-)registered delta_scan view, so catalog queries (``dbt docs generate``)
        return non-null comments even in a process that never ran the model. Best-effort.
        ``dt`` reuses discovery's already-opened handle instead of a second log open."""
        from . import engine
        if dt is not None:
            relation_docs, column_docs = engine.docs_from_dt(dt)
        else:
            so = self.config.credentials.storage_options_for_location(location)
            relation_docs, column_docs = engine.read_delta_docs(location, so)
        if not relation_docs and not column_docs:
            return
        # The physical object is a view, so COMMENT ON VIEW (DuckDB reports it under the view's
        # catalog entry, which get_catalog reads).
        for stmt in engine.comment_on_sql(relation.render(), "view", relation_docs, column_docs):
            try:
                cursor.execute(stmt)
            except Exception as exc:  # best-effort: a single failed comment must not abort registration
                logger.debug(f"duckrun: could not apply comment for {location!r}: {exc}")

    # ------------------------------------------------------------------ discovery
    def _cursor(self):
        return self.connections.get_thread_connection().handle.cursor()

    def _mint_secret_guarded(self, cursor, storage_options):
        """``secret.ensure_azure_secret``, skipped when this run's connection already holds this
        exact token's secret. Discovery mints per schema and secrets are database-global, so
        every repeat with an unchanged token was pure waste (INSTALL/LOAD + CREATE SECRET per
        schema per command). Guarded on the live thread handle via a weakref — a rebuilt
        connection or a rotated token still re-mints; a non-weakreffable handle just mints
        every time (the old behavior)."""
        import weakref
        token = secret.bearer_token(storage_options)
        try:
            handle = self.connections.get_thread_connection().handle
        except Exception:  # no thread connection (bare-adapter harness) → just mint, unguarded
            handle = None
        prev = getattr(self, "_minted_secret", None)
        if token and handle is not None and prev and prev[0]() is handle and prev[1] == token:
            return
        if secret.ensure_azure_secret(cursor, storage_options) and token and handle is not None:
            try:
                self._minted_secret = (weakref.ref(handle), token)
            except TypeError:  # pragma: no cover - handle type without weakref support
                pass

    def _ensure_remote_secret(self, cursor):
        """Mint the DuckDB Azure secret from a ``bearer_token`` in ``storage_options`` on
        this connection, before discovery globs the store.

        For an abfss:// OneLake target the bearer token is the only credential and dbt-duckdb
        never creates a secret for it (unlike a profile ``secrets:`` block, which it mints at
        connection-open). Read-only commands materialize nothing, so without this the very
        first thing that touches the store is the discovery glob below — which throws on
        ``abfss://`` with no secret, making every table look absent ("schema does not exist").
        A no-op when no token is configured (local/az://).
        """
        so = getattr(self.config.credentials, "storage_options", None)
        try:
            self._mint_secret_guarded(cursor, so)
        except Exception as exc:  # pragma: no cover - logged, then discovery proceeds
            logger.debug(f"duckrun: could not create Azure secret before Delta discovery: {exc}")

    def _discover_delta_relations(self, schema_relation):
        """Discover Delta tables physically present under ``root_path/<schema>`` and return
        them as relations so they land in dbt's relation cache.

        This is what makes the adapter stateless across processes: dbt rebuilds its relation
        cache at run start by calling list_relations_without_caching for every manifest
        schema, even on a fresh in-memory DuckDB. Returning a table-typed relation per Delta
        table makes ``is_incremental()`` true on later runs.

        This only returns the relations (for the cache); list_relations_without_caching then
        calls _register_delta_view on each so the physical ``delta_scan`` view exists too —
        which is what lets read-only commands (``dbt test``/``show``/``docs``), that run no
        model and so never hit a materialization, still query the table. For ``run``/``build``
        the materialization re-creates the view anyway (pre-register {{ this }} + step-4 view).
        """
        # Resolve the root/token of the catalog this (database, schema) belongs to: the default
        # catalog for the target database, an attached catalog for a `+database: <alias>` model.
        # Single-catalog projects resolve to the top-level root_path/storage_options, unchanged.
        creds = self.config.credentials
        root_path, storage_options = creds.root_for(schema_relation.database)
        if not root_path:
            return []

        schema = schema_relation.schema
        database = schema_relation.database

        # OneLake (abfss://) table directories are enumerated with the OneLake DFS REST API: one
        # non-recursive List Paths returns just the table directories, which is cheaper than a
        # glob (one request per directory, or a recursive listing of every data file). Local /
        # az:// stores use DuckDB glob.
        if remote.is_abfss(root_path):
            # Inside a Fabric notebook the profile carries no token (the notebook has its own); grab
            # one from notebookutils so the REST list AND the delta_scan views work — otherwise a
            # read-only command finds zero tables ("schema does not exist"). No-op when a token is
            # already present or none can be acquired. Persist it onto the default catalog's creds so
            # the write/refresh paths (configure_cursor) reuse it instead of re-fetching per schema.
            fresh = secret.with_onelake_token(root_path, storage_options)
            if secret.bearer_token(fresh) and not secret.bearer_token(storage_options):
                storage_options = fresh
                if str(database).strip('"') not in (getattr(creds, "catalogs", None) or {}):
                    creds.storage_options = storage_options
            # Mint the DuckDB Azure secret from that token so the delta_scan views we're about to
            # register are actually queryable by read-only commands.
            try:
                self._mint_secret_guarded(self._cursor(), storage_options)
            except Exception as exc:  # pragma: no cover - logged, then discovery proceeds
                logger.debug(f"duckrun: could not mint Azure secret before abfss discovery: {exc}")
            names = self._discover_via_rest(root_path, schema, storage_options)
        else:
            names = self._discover_via_glob(root_path, schema)

        # A model with its own location is looked up there; a folder of the same name under the root is
        # not its table.
        found = [
            self.Relation.create(
                database=database, schema=schema, identifier=name, type=RelationType.Table
            )
            for name in names
        ]
        return [r for r in found if self._relation_key(r) not in self._located] if self._located else found

    def _discover_via_rest(self, root_path, schema, so=None):
        """Table names under ``<root_path>/<schema>`` on a OneLake/ADLS store, via REST. ``so`` is
        the catalog's storage_options (the token for THIS root).

        Fail loud on ANY listing error. The benign "no tables" cases (no token, absent schema
        dir) already return ``[]`` inside ``remote.list_delta_tables``; whatever escapes its
        retried request (3 attempts on 429/5xx) is a store we genuinely cannot see right now.
        Degrading that to an empty schema makes every existing table vanish from the relation
        cache, flips ``is_incremental()`` off, and the model then full-refreshes over the table —
        the exact clobber :meth:`_live_relations` and :meth:`_has_delta_log` bend over backwards
        to avoid. The connection API (``session._list_tables``) makes the same call unguarded."""
        return remote.list_delta_tables(root_path, str(schema).strip('"'), so)

    def _discover_via_glob(self, root_path, schema):
        """Table names under ``<root_path>/<schema>`` on a local / az:// store, via DuckDB glob."""
        cursor = self._cursor()
        # az:// needs its Azure secret on the connection before the glob can authenticate.
        self._ensure_remote_secret(cursor)
        return remote.list_delta_tables_via_glob(cursor, root_path, schema)

    def _open_delta_tables(self, targets):
        """Concurrent Delta-log opens for discovery — see :func:`engine.open_delta_tables`
        (shared with the connection API's catalog refresh)."""
        from . import engine
        return engine.open_delta_tables(targets)

    def _live_relations(self, plan, cursor):
        """``[(relation, dt)]`` for the discovered relations that must actually surface, given
        ``plan = [(relation, location, storage_options, dt)]``.

        THE one filter for both discovery paths (per-schema and the cross-schema prefetch), so
        the two can't drift. What is hidden:

        * **Non-Delta directories** (issue #19). On OneLake the (cheaper) REST listing
          returns directory NAMES — it can't tell a Delta table from a plain folder of parquet
          (an interrupted write). Claiming such a directory exists makes ``is_incremental()``
          true for a table that has no queryable view, and the model then dies with a catalog
          error pointing at its own SQL. Confirm the ``_delta_log`` before believing it, exactly
          as :meth:`duckrun.session.DuckSession._register_view` does.

        The ``_delta_log`` probe only runs for a relation delta-rs already *failed* to open, so a
        healthy schema pays no extra round trip. A relation is only dropped on a positive "no
        log" answer: no token to probe with, or a probe that errors, keeps it (best-effort — a
        relation wrongly dropped would flip ``is_incremental()`` off and clobber the table).
        """
        live = []
        for rel, loc, so, dt in plan:
            # delta-rs couldn't open it. On OneLake that's the signal to settle whether the
            # directory is a Delta table at all (issue #19) — but only when we hold a token to
            # ask with, since has_delta_log() reports False for a missing one.
            if (dt is None and remote.is_abfss(loc) and secret.bearer_token(so)
                    and not self._has_delta_log(loc, so)):
                continue
            live.append((rel, dt))
        return live

    @staticmethod
    def _has_delta_log(location, storage_options) -> bool:
        """``remote.has_delta_log`` for discovery: False ONLY on a positive "no ``_delta_log``"
        answer. A probe that errors returns True (keep the relation) — a relation wrongly dropped
        would flip ``is_incremental()`` off and have the model clobber the table, which is worse
        than the catalog error this check exists to prevent."""
        try:
            if remote.has_delta_log(location, storage_options):
                return True
        except Exception as exc:  # transient probe failure -> keep the relation
            logger.debug(f"duckrun: could not confirm _delta_log for {location!r}: {exc}")
            return True
        logger.debug(f"duckrun: skipping {location!r}: no _delta_log (not a Delta table)")
        return False

    def _register_delta_view(self, relation, dt=None, cursor=None):
        """Create the ``delta_scan`` view for a discovered Delta relation on the live
        connection so read-only commands (``dbt test``, ``dbt show``, ``dbt docs``) that
        never materialize anything can still query the model.

        ``dbt run``/``build`` create this same view in the materialization (step 4); doing it
        here too is harmless — the materialization's ``create or replace`` just supersedes it.
        But for a command that runs no models, this is the only place the physical view gets
        created from the Delta tables discovered on disk. ``dt`` is discovery's already-opened
        handle, reused for the docs read. ``cursor`` lets a concurrent caller
        (:meth:`_register_delta_views`) supply a per-worker cursor; default is the shared one.
        The caller has already created the schema (once, not per relation).
        """
        location, _ = self._location_of(relation)
        if not location:
            return
        try:
            if cursor is None:
                cursor = self._cursor()
            loc_sql = location.replace("'", "''")  # escape quotes in the delta_scan path literal
            cursor.execute(
                f"create or replace view {relation.render()} as "
                f"select * from delta_scan('{loc_sql}')"
            )
            # Re-apply persisted docs as COMMENT ON so a docs/test/show process (which rebuilt
            # this view from disk and so lost any in-run comment) still reports them.
            self._apply_delta_comments(cursor, relation, location, dt=dt)
        except Exception as exc:
            # A table mid-write or an unreadable log shouldn't abort cache population;
            # the materialization re-creates the view on the next run regardless. Log at
            # debug so a systematic failure (e.g. a missing secret) is still diagnosable.
            logger.debug(f"duckrun: could not register delta_scan view for {location!r}: {exc}")

    def _register_delta_views(self, pairs):
        """Register the ``delta_scan`` views for ``[(relation, dt), …]``, concurrently.

        ``CREATE VIEW … AS SELECT * FROM delta_scan(…)`` binds at creation — DuckDB's delta
        extension replays the table's log over the network to resolve the view's types, and it
        shares no metadata cache with the delta-rs opens that preceded it. Registered serially,
        those binds were the residual startup tax of issue #16 after the delta-rs opens went
        concurrent (several seconds per schema on OneLake from a high-latency connection).

        Each worker gets its own raw child cursor of the shared DuckDB database — the catalog,
        attached databases and (temporary) secrets are all instance-global, and concurrent DDL
        on distinct view names doesn't conflict — so the wrapped shared cursor never crosses a
        thread. Falls back to serial registration on the shared cursor when the raw connection
        isn't reachable (remote/MotherDuck environments) or there's only one view to make.
        Per-view failures stay best-effort inside :meth:`_register_delta_view`, so one broken
        table can't sink the batch."""
        from . import engine

        if not pairs:
            return
        conn = None
        try:
            conn = getattr(DuckDBConnectionManager.env(), "conn", None)
        except Exception:  # no environment yet (bare-adapter harness) → serial fallback
            conn = None
        if conn is None or len(pairs) == 1:
            for rel, dt in pairs:
                self._register_delta_view(rel, dt=dt)
            return

        from concurrent.futures import ThreadPoolExecutor

        def _work(pair):
            rel, dt = pair
            cursor = conn.cursor()
            try:
                self._register_delta_view(rel, dt=dt, cursor=cursor)
            finally:
                try:
                    cursor.close()
                except Exception:  # pragma: no cover - close is best-effort
                    pass

        with ThreadPoolExecutor(max_workers=engine.pool_workers(len(pairs))) as pool:
            list(pool.map(_work, pairs))

    # ------------------------------------------------------------ bulk discovery prefetch
    # dbt populates its relation cache at task start by listing EVERY manifest schema, fanned out
    # over a pool sized by `threads` — so on the common single-threaded profile they run serially.
    # The per-schema work is remote-latency-bound (delta-rs log opens + delta_scan view binds),
    # so paying it schema-by-schema left a multi-schema project with most of issue #16's tax
    # even after the per-schema opens went concurrent. _relations_cache_for_schemas is the one
    # place dbt announces the whole burst up front — so prefetch there: list every schema, then
    # open ALL tables' logs in one cross-schema pool, then bind all views in another, and let
    # each list_relations_without_caching call consume its precomputed slice. The prefetch dies
    # with the burst (cleared in `finally`), so nothing is ever served stale to a later call.
    _prefetched = None

    @staticmethod
    def _prefetch_key(schema_relation):
        return (
            str(schema_relation.database).strip('"').lower(),
            str(schema_relation.schema).strip('"').lower(),
        )

    # Models with their own config(location=...): discovery lists root_path/<schema>, where they are
    # not, so they are looked up one by one from their configs at cache population.
    _located = {}        # (database, schema, identifier) -> (location, storage_options)
    _located_live = {}   # (database, schema) -> [(relation, dt)] for those that exist
    # `external` is left out on purpose: its location is an output file, not a Delta table.
    _DELTA_MATERIALIZATIONS = ("table", "incremental", "delta", "seed", "snapshot")

    @classmethod
    def _relation_key(cls, relation):
        return (*cls._prefetch_key(relation), str(relation.identifier).strip('"').lower())

    def _location_of(self, relation):
        """``(location, storage_options)`` of a relation's Delta table: its model's own
        config(location=...), else ``<root>/<schema>/<identifier>``. ``(None, …)`` with no root."""
        own = self._located.get(self._relation_key(relation))
        if own is not None:
            return own
        root_path, so = self.config.credentials.root_for(relation.database)
        if not root_path:
            return None, so
        return (root_path.rstrip("/") + "/" + str(relation.schema).strip('"')
                + "/" + str(relation.identifier).strip('"')), so

    def _locate_models(self, relation_configs, cache_schemas) -> None:
        """Fill ``_located`` / ``_located_live`` for the models of ``cache_schemas`` that set
        ``location``. A table that is not there is left out; one whose existence cannot be settled is
        kept, so the build fails on opening it instead of taking an existing table for a new one."""
        from concurrent.futures import ThreadPoolExecutor
        from . import engine

        self._located, self._located_live = {}, {}
        wanted = {self._prefetch_key(s) for s in cache_schemas}
        relations = []
        for node in relation_configs:
            cfg = getattr(node, "config", None)
            location = cfg.get("location") if cfg is not None else None
            if not location or cfg.get("materialized") not in self._DELTA_MATERIALIZATIONS:
                continue
            rel = self.Relation.create_from(
                quoting=self.config, relation_config=node).incorporate(type=RelationType.Table)
            if self._prefetch_key(rel) not in wanted:
                continue
            so = cfg.get("storage_options") or self.config.credentials.storage_options_for_location(location)
            self._located[self._relation_key(rel)] = (location, so)
            relations.append(rel)
        if not relations:
            return

        def _open(rel):
            location, so = self._location_of(rel)
            try:
                dt = engine.open_if_exists(location, so)
                return dt is not None, dt
            except Exception as exc:
                logger.debug(f"duckrun: could not open {location!r}: {exc}")
                return True, None

        with ThreadPoolExecutor(max_workers=engine.pool_workers(len(relations))) as pool:
            for rel, (exists, dt) in zip(relations, pool.map(_open, relations)):
                if exists:
                    self._located_live.setdefault(self._prefetch_key(rel), []).append((rel, dt))

    def _relations_cache_for_schemas(self, relation_configs, cache_schemas=None):
        relation_configs = list(relation_configs)
        if not cache_schemas:
            cache_schemas = self._get_cache_schemas(relation_configs)
        self._locate_models(relation_configs, cache_schemas)
        try:
            self._prefetched = self._prefetch_discovery(cache_schemas)
        except remote.OneLakeAccessError:
            raise  # a real access failure stays loud, exactly as in per-schema discovery
        except Exception as exc:  # best-effort: fall back to the per-schema path unchanged
            logger.debug(f"duckrun: bulk discovery prefetch failed, using per-schema path: {exc}")
            self._prefetched = None
        try:
            super()._relations_cache_for_schemas(relation_configs, cache_schemas)
        finally:
            self._prefetched = None

    def _prefetch_discovery(self, cache_schemas):
        """Discover, tombstone-filter and view-register every schema's Delta tables in one
        cross-schema pass; returns ``{(db, schema): [relations]}`` for
        list_relations_without_caching to consume. Semantics per schema are identical to the
        per-schema path — same listing, same tombstone contract, same best-effort registration —
        only the batching differs."""
        schemas, listed = {}, {}
        for schema_relation in cache_schemas:
            key = self._prefetch_key(schema_relation)
            if key in schemas:  # two quotings of the same schema → one discovery
                continue
            schemas[key] = schema_relation
            listed[key] = self._discover_delta_relations(schema_relation)

        plan = []  # (key, relation, location, storage_options)
        for key, discovered in listed.items():
            if not discovered:
                continue
            root_path, so = self.config.credentials.root_for(schemas[key].database)
            root_path = (root_path or "").rstrip("/")
            for rel in discovered:
                loc = (root_path + "/" + str(rel.schema).strip('"')
                       + "/" + str(rel.identifier).strip('"'))
                plan.append((key, rel, loc, so))

        # ONE concurrent open pool across all schemas (Delta-log check + persisted-docs read),
        # then the shared live filter — same contract as the per-schema path (:meth:`_live_relations`).
        dts = self._open_delta_tables([(loc, so) for _, _, loc, so in plan])
        cur = self._cursor()
        by_key = {key: [] for key in listed}
        for (key, rel, loc, so), dt in zip(plan, dts):
            by_key[key].append((rel, loc, so, dt))
        live = {key: self._live_relations(items, cur) + self._located_live.get(key, [])
                for key, items in by_key.items()}

        # Schemas first (views need them; once per schema), then ONE concurrent bind pool
        # across all schemas' views.
        pairs = []
        for key, rels in live.items():
            if not rels:
                continue
            try:
                self.create_schema(schemas[key])
            except Exception as exc:  # best-effort, same contract as view registration
                logger.debug(f"duckrun: could not create schema for {schemas[key]}: {exc}")
            pairs.extend(rels)
        self._register_delta_views(pairs)
        return {key: [rel for rel, _ in rels] for key, rels in live.items()}

    def list_relations_without_caching(self, schema_relation):
        try:
            in_memory = list(super().list_relations_without_caching(schema_relation))
        except Exception:  # best-effort: a missing/empty in-memory schema still allows disk discovery
            in_memory = []

        # Inside a cache-population burst everything (listing, tombstone filter, view
        # registration) already happened in the cross-schema prefetch — just merge.
        if self._prefetched is not None:
            discovered = self._prefetched.get(self._prefetch_key(schema_relation))
            if discovered is not None:
                return self._merge_discovered(in_memory, discovered)

        discovered = self._discover_delta_relations(schema_relation)
        located = self._located_live.get(self._prefetch_key(schema_relation), []) if self._located_live else []
        if not discovered and not located:
            return in_memory

        # Filter to the relations that must actually surface — on OneLake, not
        # directories that aren't Delta tables at all; see :meth:`_live_relations`. Every
        # discovered relation shares this schema_relation's catalog, so resolve its root/token once.
        # ONE delta-rs open per relation serves BOTH that filter and the persisted-docs read
        # that view registration re-applies — this path runs for every manifest schema on every dbt
        # command, and the opens run concurrently (_open_delta_tables) because serialized log
        # replays over OneLake were a ~30s startup tax on `dbt show` (issue #16).
        root_path, so = self.config.credentials.root_for(schema_relation.database)
        root_path = root_path or ""
        cur = self._cursor()
        locs = [(root_path.rstrip("/") + "/" + str(rel.schema).strip('"')
                 + "/" + str(rel.identifier).strip('"')) for rel in discovered]
        dts = self._open_delta_tables([(loc, so) for loc in locs])
        live = self._live_relations(
            [(rel, loc, so, dt) for rel, loc, dt in zip(discovered, locs, dts)], cur
        ) + located
        discovered = [rel for rel, _ in live]
        if not discovered:
            return in_memory

        # Physically register each discovered Delta table as a delta_scan view so read-only
        # commands (dbt test/show/docs) can query models without a prior in-process run. The
        # schema is created once here, not per relation — every relation shares it, and the
        # repeated probe+create pairs were pure log noise (issue #16).
        try:
            self.create_schema(schema_relation)
        except Exception as exc:  # best-effort, same contract as view registration below
            logger.debug(f"duckrun: could not create schema for {schema_relation}: {exc}")
        self._register_delta_views(live)

        return self._merge_discovered(in_memory, discovered)

    @staticmethod
    def _merge_discovered(in_memory, discovered):
        """Merge disk-discovered relations over the in-memory catalog's.

        A Delta table on disk is the source of truth, so disk discovery WINS over the
        in-memory catalog. This matters when several dbt runs share one process (dbt's test
        harness, a notebook, a long-lived runner): run 1 leaves a `delta_scan` *view* (type
        view) in the in-memory DuckDB, and if that stale view shadowed the disk table here,
        the relation would be reported as a view and is_incremental() would be false on run
        2 — making the model clobber instead of merge. Reporting the discovered table (type
        table) instead makes a shared process behave exactly like a fresh one. Non-Delta
        relations (native `view`/`seed`) aren't discovered, so they pass through untouched.
        """
        if not discovered:
            return in_memory
        discovered_names = {str(r.identifier).strip('"').lower() for r in discovered}
        merged = [
            r for r in in_memory
            if str(r.identifier).strip('"').lower() not in discovered_names
        ]
        merged.extend(discovered)
        return merged

    # --- column introspection with no cache population -------------------------------------------
    def get_columns_in_relation(self, relation):
        """dbt-duckdb's answer (an ``information_schema`` query), plus an on-demand bind when it
        comes back empty.

        A duckrun model is a ``delta_scan`` view, and every path that creates one hangs off dbt's
        relation-cache population (:meth:`_relations_cache_for_schemas` →
        :meth:`list_relations_without_caching` → :meth:`_register_delta_view`). ``dbt
        run-operation`` never populates that cache — ``RunOperationTask`` is not a graph task, it
        compiles the manifest and runs the macro — so ``information_schema`` is empty there and
        every column-introspection consumer (dbt-codegen's ``generate_model_yaml``, dbt-osmosis,
        project macros) silently got ZERO columns back for a model sitting on disk — so there was
        no supported way to bootstrap a ``schema.yml`` for an existing model (issue #24). Bind the
        one relation being asked about, then ask again.

        The fallback only runs where the answer was already wrong (empty). Every path that
        works today — a materialization introspecting its temp table, anything after cache
        population — is answered by the base call and pays nothing extra.
        """
        columns = super().get_columns_in_relation(relation)
        if columns or not self._bind_delta_view(relation):
            return columns
        return super().get_columns_in_relation(relation)

    def _bind_delta_view(self, relation):
        """Register the ``delta_scan`` view for ONE ``relation`` on demand. True when a bind was
        attempted, False when there is nothing to bind.

        The single-relation counterpart of discovery's bulk registration, under the same contract
        (:func:`delta_dml.live_delta_target` — shared with the cursor's lazy bind so the two can't
        drift): a table that isn't on disk must not surface. Nothing here may
        turn a previously-silent introspection into a failed run, so every error is swallowed at
        debug and leaves the caller with the empty column list it already had.
        """
        if relation is None or not relation.identifier or not relation.schema:
            return False
        try:
            location, so = self._location_of(relation)
            if not location:
                return False

            should_bind, dt = delta_dml.live_delta_target(self._cursor(), location, so)
            if not should_bind:
                return False

            # The view needs its schema; a custom-schema model has none in a fresh in-memory DuckDB.
            try:
                self.create_schema(relation)
            except Exception as exc:  # best-effort, same contract as the registration below
                logger.debug(f"duckrun: could not create schema for {relation}: {exc}")
            self._register_delta_view(relation, dt=dt)
            return True
        except Exception as exc:  # pragma: no cover - introspection must never turn loud here
            logger.debug(f"duckrun: on-demand bind for {relation} failed: {exc}")
            return False

    # --- dbt docs: table stats from the Delta log -------------------------------------------------
    # The stock catalog query (duckrun__get_catalog) emits only column metadata, so dbt-docs shows an
    # empty Stats panel (issue #3). dbt assembles the panel from columns named
    # stats:<key>:{label,value,description,include}; we enrich the catalog agate table with those,
    # sourced from each relation's Delta log (engine.delta_stats — no data scan). Done in Python here
    # rather than in SQL because byte size / last-modified live in the Delta log, not DuckDB metadata.
    _STATS_SPEC = (
        ("num_rows", "Row Count", "Number of rows in the table"),
        ("bytes", "Approximate Size", "Approximate size of the table on disk (bytes)"),
        ("last_modified", "Last Modified", "Time of the most recent Delta commit (UTC)"),
    )

    def get_catalog(self, *args, **kwargs):
        table, exceptions = super().get_catalog(*args, **kwargs)
        return self._with_delta_stats(table), exceptions

    def get_catalog_by_relations(self, *args, **kwargs):
        table, exceptions = super().get_catalog_by_relations(*args, **kwargs)
        return self._with_delta_stats(table), exceptions

    def _with_delta_stats(self, table):
        """Return ``table`` with stats:* columns appended, sourced per-relation from the Delta log.

        A relation with no Delta table at ``root_path/schema/name`` (a native ``view``) gets
        ``include=False`` stats, so dbt leaves it statless. Best-effort: if
        anything goes wrong the original table is returned unchanged — docs must never break.
        """
        from datetime import datetime, timezone
        from dbt_common.clients.agate_helper import table_from_data_flat
        from . import engine

        creds = self.config.credentials
        if len(table.rows) == 0 or not (creds.root_path or creds.catalogs):
            return table
        cur = self._cursor()

        cache = {}
        cols = list(table.column_names)

        # Pre-open every distinct relation's Delta log concurrently (same serial-log-replay tax
        # as discovery, issue #16); the row loop below stays serial — it does DuckDB cursor work.
        # Each row carries its catalog (table_database); resolve that catalog's root/token so
        # stats for a `+database: <alias>` model come from the right Lakehouse.
        targets = {}
        for r in table.rows:
            d = dict(zip(cols, r))
            key = (d.get("table_database"), d.get("table_schema"), d.get("table_name"))
            if key in targets:
                continue
            root_path, so = creds.root_for(key[0])
            if root_path:
                targets[key] = (root_path.rstrip("/") + "/" + str(key[1]).strip('"')
                                + "/" + str(key[2]).strip('"'), so)
        opened = dict(zip(targets, self._open_delta_tables(list(targets.values()))))

        def stats_for(database, schema, name):
            key = (database, schema, name)
            if key not in cache:
                if key not in targets:  # no root for this catalog
                    cache[key] = None
                    return None
                loc, so = targets[key]
                dt = opened.get(key)
                cache[key] = (engine.delta_stats(cur, loc, so, dt=dt) if dt is not None
                              else engine.delta_stats(cur, loc, so))
            return cache[key]

        stat_cols = [f"stats:{k}:{p}" for k, _, _ in self._STATS_SPEC
                     for p in ("label", "value", "description", "include")]
        rows = []
        for r in table.rows:
            d = dict(zip(cols, r))
            st = stats_for(d.get("table_database"), d.get("table_schema"), d.get("table_name"))
            for k, label, desc in self._STATS_SPEC:
                present = st is not None and st.get(k) is not None
                if k == "last_modified" and present:
                    val = datetime.fromtimestamp(st[k] / 1000, tz=timezone.utc).isoformat()
                else:
                    val = st.get(k) if present else None
                d[f"stats:{k}:label"] = label
                d[f"stats:{k}:value"] = val
                d[f"stats:{k}:description"] = desc
                d[f"stats:{k}:include"] = bool(present)
            rows.append(d)
        return table_from_data_flat(rows, cols + stat_cols)
