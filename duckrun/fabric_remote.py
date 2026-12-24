"""Fabric REST plumbing behind :class:`duckrun.workspace.Workspace`.

Two halves:

* the control plane: workspace and item lookup, item create / update from an inline definition, jobs,
  schedules, semantic-model refresh, long-running operations;
* the throwaway-notebook executor behind :meth:`Workspace.run_python`. Fabric has no
  Livy-for-Python endpoint, so arbitrary Python runs on Fabric compute by creating a temporary
  notebook, running it on demand, tailing its log, reading back a small result file it wrote to
  OneLake Files, and deleting it.

Internal module: the public surface is ``duckrun.workspace()``.
"""
import base64
import io
import json
import os
import uuid
import zipfile
from typing import Dict, List, Optional

from dbt.adapters.duckrun import remote as _remote

from . import auth

# Fabric REST control plane.
_FABRIC_API = "https://api.fabric.microsoft.com/v1"
# OneLake / ADLS Gen2 data-plane version, for reading back the result file (mirrors remote.py).
_DFS_API_VERSION = "2023-11-03"

# Payload dirs that must never travel to the remote notebook: build/output/vcs cruft.
_ZIP_EXCLUDE_DIRS = {"target", "dbt_packages", "logs", ".git", "__pycache__", ".venv", "venv"}
# Files that hold credentials by convention: a payload folder is sent without them.
_ZIP_EXCLUDE_SUFFIXES = (".pem", ".key", ".pfx", ".p12")

# Terminal Fabric job-instance states.
_JOB_DONE = {"Completed", "Failed", "Cancelled", "Deduped"}

# Workspace folder the throwaway run notebooks are parked in (created on first use) so they
# never clutter the workspace root for other users. Cosmetic: created best-effort, root fallback.
# 0_ prefix sorts it to the top of the item list, visibly "not your stuff".
_TEMP_FOLDER = "0_temp"

# Retry status/attempt policy lives in dbt.adapters.duckrun.remote (retry_request) — shared with
# the DFS side so the two REST layers can't drift.
# Overall wall-clock cap on a single remote run, and the poll cadence (seconds). Big remote jobs
# are the point of this module — a multi-hour dbt batch at high scale factors is normal — so the
# cap defaults to 6h and is env-overridable (the poll re-mints its token as needed either way).
_POLL_TIMEOUT = int(os.environ.get("DUCKRUN_POLL_TIMEOUT", str(6 * 60 * 60)))
_POLL_INTERVAL = 10


class RemoteRunError(RuntimeError):
    """The remote notebook job failed, timed out, or its result could not be read back.

    ``item_id`` is the temp notebook the failed run happened in, when one was created — a job that
    burned capacity before dying is exactly the one worth attributing."""

    item_id: Optional[str] = None


class _JobStateUnknown(RemoteRunError):
    """The job was started, or may have been, and never seen to end: it may still be running."""


# --------------------------------------------------------------------------------------------------
# Payload packaging + notebook building (pure — no network)
# --------------------------------------------------------------------------------------------------

def _holds_credentials(name: str) -> bool:
    low = name.lower()
    return low == ".env" or low.startswith(".env.") or low.endswith(_ZIP_EXCLUDE_SUFFIXES)


def _zip_payload(source: str, entry: Optional[str] = None):
    """Zip an arbitrary Python payload for :meth:`Workspace.run_python` — a single ``.py`` file,
    or a folder, minus build/vcs cruft and credential files (``.env*``, ``*.pem``, ``*.key``, …). Returns
    ``(zip_bytes, entry_rel)`` where ``entry_rel`` is the archive-relative script to execute:
    the file itself for a file payload; for a folder, ``entry`` names it (relative to the
    folder) and is validated against the archive."""
    source = os.path.abspath(source)
    buf = io.BytesIO()
    if os.path.isfile(source):
        entry_rel = os.path.basename(source)
        with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
            zf.writestr(entry_rel, _read_bytes(source))
        return buf.getvalue(), entry_rel
    if not os.path.isdir(source):
        raise RemoteRunError(f"run_python payload not found: {source!r}")
    if not entry:
        raise RemoteRunError("run_python needs entry='relative/script.py' when the payload is a folder")
    entry_rel = entry.replace(os.sep, "/")
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        for root, dirs, files in os.walk(source):
            dirs[:] = [d for d in dirs if d not in _ZIP_EXCLUDE_DIRS]
            for name in files:
                full = os.path.join(root, name)
                arc = os.path.relpath(full, source).replace(os.sep, "/")
                if _holds_credentials(name):
                    _log(f"not sent (credential file): {arc}")
                    continue
                zf.writestr(arc, _read_bytes(full))
    with zipfile.ZipFile(io.BytesIO(buf.getvalue())) as zf:
        if entry_rel not in zf.namelist():
            raise RemoteRunError(f"entry {entry_rel!r} not found in payload folder {source!r}")
    return buf.getvalue(), entry_rel


def _read_bytes(path: str) -> bytes:
    with open(path, "rb") as fh:
        return fh.read()


def _python_code_cell(src: str) -> dict:
    """A code cell carrying the Python language marker (matches a real Fabric Python notebook)."""
    return {"cell_type": "code", "source": src.splitlines(keepends=True),
            "metadata": {"microsoft": {"language": "python", "language_group": "jupyter_python"}},
            "execution_count": None, "outputs": []}


def _normalize_cell_sources(notebook: dict) -> dict:
    """``notebook`` with every cell's ``source`` as a LIST of lines — the shape Fabric renders.

    nbformat lets a cell's ``source`` be one string OR a list of lines, and editors do write the
    string form, but Fabric wants the list. Both spellings parse, so nothing downstream would
    notice: the upload succeeds and the notebook only misbehaves once opened in the workspace.
    ``keepends=True`` matches how :func:`_python_code_cell` builds one, so a normalized cell is
    byte-identical to a duckrun-built one. Cells already in list form are left alone — the notebooks
    duckrun builds itself pass through untouched, and the input dict is never mutated."""
    cells = notebook.get("cells")
    if not isinstance(cells, list):
        return notebook
    if not any(isinstance(c, dict) and isinstance(c.get("source"), str) for c in cells):
        return notebook
    return {**notebook, "cells": [
        {**c, "source": c["source"].splitlines(keepends=True)}
        if isinstance(c, dict) and isinstance(c.get("source"), str) else c
        for c in cells
    ]}


def _python_notebook(cells: List[dict]) -> dict:
    """An nbformat-4 PURE-PYTHON Fabric notebook wrapping ``cells``. The metadata here is EXACTLY
    what a real Fabric pure-Python notebook carries (copied from a known-good one) and is load-
    bearing: kernel_info.name == "jupyter" (PySpark uses "synapse_pyspark") plus kernelspec.name ==
    "jupyter" and microsoft.language_group == "jupyter_python". Getting any of these wrong makes
    Fabric create a Spark notebook, where restartPython() crashes the job (-9)."""
    return {
        "nbformat": 4,
        "nbformat_minor": 5,
        "cells": cells,
        "metadata": {
            "kernelspec": {"name": "jupyter", "language": "Jupyter", "display_name": "Jupyter"},
            "language_info": {"name": "python"},
            "microsoft": {"language": "python", "language_group": "jupyter_python"},
            "kernel_info": {"name": "jupyter", "jupyter_kernel_name": "python3.12"},
            "dependencies": {"lakehouse": {}},
        },
    }


def build_script_notebook(runid: str, payload_b64: str, entry: str, args: List[str],
                          result_path: str, pip: Optional[List[str]], env: Optional[Dict[str, str]],
                          cores: Optional[int], setup: Optional[str] = None) -> dict:
    """The :meth:`Workspace.run_python` notebook: unzip an arbitrary Python payload and run its
    ``entry`` script as a SUBPROCESS of the kernel (a fresh interpreter — the runtime's
    preinstalled duckdb/deltalake natives can never be stale in it, so no restartPython dance),
    tee'ing its output to the live ``.log`` beside the result JSON. Pure: no network, no Fabric.

    All config is embedded as PYTHON literals (``repr``) — never ``json.dumps``, whose
    ``false``/``true`` are NameErrors in a Python cell. ``pip`` packages (if any) are installed
    before the script; ``setup`` is an optional Python snippet exec'd in the harness namespace
    first (``say``/``tee``/``WORK`` available) — the hook for e.g. installing a portable JDK.
    The harness itself needs nothing installed: ``notebookutils`` ships with the runtime.

    The whole body is wrapped so ANY failure lands, with its traceback
    and log, in the result JSON — the cell always exits cleanly and the runner judges success
    from ``returncode``, not the Fabric job state."""
    cfg = {"runid": runid, "entry": entry, "args": [str(a) for a in (args or [])],
           "result": result_path, "pip": list(pip or []), "env": dict(env or {}),
           "setup": setup or ""}
    configure = None
    if cores:
        configure = "%%configure -f\n" + json.dumps({"vCores": int(cores)})

    work = (
        "import base64, io, json, os, subprocess, sys, threading, traceback, zipfile\n"
        f"CFG = {cfg!r}\n"
        f"PAYLOAD_B64 = {payload_b64!r}\n"
        # A Fabric notebook's /tmp is a cramped ~19 GiB overlay; the work dir is a ~135 GiB local disk.
        # Unpack, spill (DuckDB's temp_directory defaults under cwd) and TMPDIR all go there.
        "_SCRATCH = '/home/trusted-service-user/work' if os.path.isdir('/home/trusted-service-user/work') else '/tmp'\n"
        "_TMPDIR = os.path.join(_SCRATCH, 'duckrun_tmp')\n"
        "os.makedirs(_TMPDIR, exist_ok=True)\n"
        "os.environ['TMPDIR'] = _TMPDIR\n"
        "WORK = os.path.join(_SCRATCH, 'duckrun_py', CFG['runid'])\n"
        "_buf = io.StringIO()\n"
        # Live log: a daemon thread flushes the captured output beside the result JSON every ~15s, so
        # the runner can tail the run as it happens. Best-effort: a failed flush never touches the job.
        "LOG_PATH = CFG['result'][:-5] + '.log'\n"
        "_log_done = threading.Event()\n"
        "def _flush_log():\n"
        "    import notebookutils as _nb\n"
        "    _last = -1\n"
        "    while True:\n"
        "        _stop = _log_done.wait(15)\n"
        "        _v = _buf.getvalue()\n"
        "        if len(_v) != _last:\n"
        "            _last = len(_v)\n"
        "            try:\n"
        "                _nb.fs.put(LOG_PATH, _v, overwrite=True)\n"
        "            except Exception:\n"
        "                pass\n"
        "        if _stop:\n"
        "            return\n"
        "threading.Thread(target=_flush_log, daemon=True).start()\n"
        "def say(msg):\n"
        "    print(msg, flush=True)\n"
        "    _buf.write(str(msg) + '\\n')\n"
        "def tee(cmd, env=None, cwd=None):\n"
        "    say('$ ' + ' '.join(cmd))\n"
        "    _p = subprocess.Popen(cmd, env=env, cwd=cwd, text=True,\n"
        "                          stdout=subprocess.PIPE, stderr=subprocess.STDOUT)\n"
        "    for _line in _p.stdout:\n"
        "        say(_line.rstrip('\\n'))\n"
        "    return _p.wait()\n"
        "rc = -1\n"
        "try:\n"
        "    os.makedirs(WORK, exist_ok=True)\n"
        "    with zipfile.ZipFile(io.BytesIO(base64.b64decode(PAYLOAD_B64))) as _z:\n"
        "        _z.extractall(WORK)\n"
        "    os.chdir(WORK)\n"
        "    if CFG['pip']:\n"
        "        if tee([sys.executable, '-m', 'pip', 'install', '-q'] + CFG['pip']) != 0:\n"
        "            raise RuntimeError('pip install failed: %s' % CFG['pip'])\n"
        "    if CFG['setup']:\n"
        "        exec(CFG['setup'])\n"
        "    _env = dict(os.environ)\n"
        "    _env.update(CFG['env'])\n"
        "    rc = tee([sys.executable, os.path.join(WORK, CFG['entry'])] + CFG['args'],\n"
        "             env=_env, cwd=WORK)\n"
        "except BaseException:\n"
        "    _buf.write('\\n' + traceback.format_exc())\n"
        "    print(traceback.format_exc(), flush=True)\n"
        "_log_done.set()\n"
        "_payload = json.dumps({'runid': CFG['runid'], 'returncode': rc, 'success': rc == 0,\n"
        "                       'log': _buf.getvalue()[-400000:]})\n"
        "import notebookutils\n"
        "try:\n"
        "    notebookutils.fs.put(CFG['result'], _payload, overwrite=True)\n"
        "except Exception:\n"
        "    pass\n"
        "notebookutils.notebook.exit(json.dumps({'runid': CFG['runid'], 'returncode': rc}))\n"
    )

    cells = [_python_code_cell(configure)] if configure else []
    cells += [_python_code_cell(work)]
    nb = _python_notebook(cells)
    nb["metadata"]["duckrun"] = {"cores": cores, "runid": runid}
    return nb


# --------------------------------------------------------------------------------------------------
# REST plumbing (control plane + a small data-plane read for the result file)
# --------------------------------------------------------------------------------------------------

def _sleep(seconds: float) -> None:
    """Indirection so tests can stub the wait."""
    import time
    time.sleep(seconds)


def _http_request(method: str, url: str, *, token: str, params: Optional[dict] = None,
                  json_body: Optional[dict] = None, headers: Optional[dict] = None, timeout: int = 60):
    """A bounded-retry HTTP call — bearer-header assembly here, the retry loop shared with the DFS
    side (``remote.retry_request``), so 429/5xx/Retry-After handling can't drift between the two REST
    layers. All the higher-level control-plane calls funnel through here, so tests script the whole
    REST sequence by monkeypatching this one function."""
    hdrs = {"Authorization": f"Bearer {token}"}
    if json_body is not None:
        hdrs["Content-Type"] = "application/json"
    if headers:
        hdrs.update(headers)
    return _remote.retry_request(method, url, headers=hdrs, params=params, json_body=json_body,
                                 timeout=timeout)


def _fresh_token(current: str, acquire) -> str:
    """``current``, unless it is a JWT near expiry — then re-acquire from the live source. A remote
    job can legally poll for up to ``_POLL_TIMEOUT`` (an hour) on one ~1h token, so the calls made
    *after* the wait (result read, teardown, refresh polling) would otherwise 401 near the cap.
    Best-effort: a failed re-acquire keeps the old token; a non-JWT (test stub) is never churned."""
    try:
        if auth.token_is_expiring(current):
            return acquire() or current
    except Exception:
        pass
    return current


def _paged_values(url: str, *, token: str, params: Optional[dict] = None) -> List[Dict]:
    """Every item across all pages of a Fabric list endpoint (``GET`` returning ``{"value": […]}``).
    Fabric caps each response and points at the rest via ``continuationUri``/``continuationToken``;
    reading only ``value`` silently returns page one, so name→id resolution in a big tenant or
    workspace reports "not found" for items that exist. The DFS data plane already pages
    (``remote.py`` follows ``x-ms-continuation``) — this is the control-plane counterpart."""
    out: List[Dict] = []
    while True:
        resp = _http_request("GET", url, token=token, params=params)
        resp.raise_for_status()
        body = resp.json()
        out.extend(body.get("value", []))
        next_uri = body.get("continuationUri")
        next_tok = body.get("continuationToken")
        if next_uri:
            url, params = next_uri, None
        elif next_tok:
            params = dict(params or {})
            params["continuationToken"] = next_tok
        else:
            return out


def _resolve_workspace_id(token: str, workspace: str) -> str:
    """A workspace GUID for ``workspace`` (a name or an already-GUID). Names are resolved via
    ``GET /workspaces``; a value that already looks like a GUID is returned unchanged."""
    if _looks_like_guid(workspace):
        return workspace
    for ws in _paged_values(f"{_FABRIC_API}/workspaces", token=token):
        if ws.get("displayName") == workspace:
            return ws["id"]
    raise RemoteRunError(f"workspace {workspace!r} not found (or token can't see it)")


def _workspace_display_name(token: str, ws_id: str) -> str:
    """The display name for a workspace GUID (``GET /workspaces/{id}``). The reverse of
    :func:`_resolve_workspace_id` — XMLA / data-source connection strings key off the name, not the id."""
    resp = _http_request("GET", f"{_FABRIC_API}/workspaces/{ws_id}", token=token)
    resp.raise_for_status()
    return resp.json()["displayName"]


def _looks_like_guid(value: str) -> bool:
    """Strict full-GUID test, shared with the dbt adapter (``remote.looks_like_guid``). The looser
    5-dash-separated-hex check this replaced accepted strings like ``1-2-3-4-5``, classifying the
    same value differently from ``session``'s strict ``_GUID`` — a real name that merely looks
    dashed now correctly goes through name→id resolution."""
    return _remote.looks_like_guid(value)


def _platform_part(name: str, item_type: str = "Notebook") -> dict:
    """The ``.platform`` file (item metadata). Fabric's Create-with-definition 'respects the platform
    file if provided'; without it a notebook fell back to a PySpark item. Mirrors the working
    reference (djouallah/dbt_fabric_python_delta run.Notebook/.platform)."""
    return {
        "$schema": "https://developer.microsoft.com/json-schemas/fabric/gitIntegration/platformProperties/2.0.0/schema.json",
        "metadata": {"type": item_type, "displayName": name},
        "config": {"version": "2.0", "logicalId": str(uuid.uuid4())},
    }


def _b64_part(path: str, content) -> dict:
    """One inline definition part: base64 ``content`` (a ``dict`` → JSON, ``str`` → utf-8, or raw
    ``bytes``) at ``path``."""
    if isinstance(content, dict):
        raw = json.dumps(content).encode("utf-8")
    elif isinstance(content, str):
        raw = content.encode("utf-8")
    else:
        raw = content
    return {"path": path, "payload": base64.b64encode(raw).decode("ascii"), "payloadType": "InlineBase64"}


def _ensure_folder(token: str, ws_id: str, name: str, required: bool = False) -> Optional[str]:
    """The id of the root-level workspace folder called ``name``, creating it if absent.

    Two contracts: the implicit temp parking of throwaway run notebooks passes
    ``required=False`` — folders are cosmetic there, so ANY failure (tenant without the folders
    API, permissions, transient error) returns None and the item lands at the workspace root
    rather than failing the run. An EXPLICIT ``deploy(folder=...)`` passes ``required=True`` —
    the user asked for that placement, so failure raises instead of silently ignoring them."""
    try:
        for f in _paged_values(f"{_FABRIC_API}/workspaces/{ws_id}/folders", token=token):
            if f.get("displayName") == name and not f.get("parentFolderId"):
                return f["id"]
        resp = _http_request("POST", f"{_FABRIC_API}/workspaces/{ws_id}/folders",
                             token=token, json_body={"displayName": name})
        if resp.status_code in (200, 201):
            return resp.json()["id"]
        if required:
            raise RemoteRunError(
                f"could not create workspace folder {name!r} (HTTP {resp.status_code}): "
                f"{resp.text[:200]}")
    except RemoteRunError:
        raise
    except Exception as exc:  # noqa: BLE001 — cosmetic unless required
        if required:
            raise RemoteRunError(f"could not resolve workspace folder {name!r}: {exc}") from exc
    return None


def _create_item(token: str, ws_id: str, endpoint: str, name: str, parts: List[dict],
                 fmt: Optional[str] = None, item_id: Optional[str] = None,
                 folder_id: Optional[str] = None) -> str:
    """Create a Fabric item from an inline base64 definition, or — when ``item_id`` is given — UPDATE
    that existing item's definition in place; return the item id. Handles both the synchronous 200/201
    and the long-running-operation 202 (poll to done). ``endpoint`` is the item collection (e.g.
    ``"notebooks"`` / ``"semanticModels"``); ``parts`` are ``_b64_part`` dicts; ``fmt`` is the
    definition ``format`` when the item type needs one (notebooks: ``"ipynb"``).

    Overwrite goes through ``updateDefinition`` (not delete-then-recreate): the item id and its
    schedules survive, there is no async-delete name-release race, and a stuck/undeletable item can't
    block a redeploy. ``updateMetadata`` is deliberately NOT sent, so only the definition content is
    replaced — the item's identity (displayName / logicalId) is left untouched."""
    definition = {"parts": parts}
    if fmt:
        definition["format"] = fmt
    if item_id is not None:
        url = f"{_FABRIC_API}/workspaces/{ws_id}/{endpoint}/{item_id}/updateDefinition"
        resp = _http_request("POST", url, token=token, json_body={"definition": definition})
        if resp.status_code in (200, 201):
            return item_id
        if resp.status_code == 202:
            _await_operation(token, resp.headers.get("Location"))
            return item_id
        raise RemoteRunError(
            f"could not update {endpoint} {item_id} (HTTP {resp.status_code}): {resp.text[:300]}")
    body = {"displayName": name, "definition": definition}
    if folder_id:
        body["folderId"] = folder_id
    resp = _http_request("POST", f"{_FABRIC_API}/workspaces/{ws_id}/{endpoint}", token=token, json_body=body)
    if resp.status_code in (200, 201):
        return resp.json()["id"]
    if resp.status_code == 202:
        return _await_lro_item_id(token, resp)
    resp.raise_for_status()
    raise RemoteRunError(f"unexpected status {resp.status_code} creating {endpoint}: {resp.text[:200]}")


def _create_notebook(token: str, ws_id: str, name: str, notebook: dict,
                     item_id: Optional[str] = None, folder_id: Optional[str] = None) -> str:
    """Create a notebook item from an inline base64 ipynb definition (or update ``item_id`` in place);
    return its item id. ``folder_id`` parks it inside a workspace folder instead of the root. Cell
    sources are normalized on the way out (see :func:`_normalize_cell_sources`), so a hand-edited
    ipynb carrying string sources deploys as something Fabric renders."""
    parts = [
        _b64_part("notebook-content.ipynb", _normalize_cell_sources(notebook)),
        _b64_part(".platform", _platform_part(name, "Notebook")),
    ]
    return _create_item(token, ws_id, "notebooks", name, parts, fmt="ipynb", item_id=item_id,
                        folder_id=folder_id)


# Fabric requires this small settings part alongside a TMSL model.bim; supplied internally.
_PBISM = {
    "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/semanticModel/definitionProperties/1.0.0/schema.json",
    "version": "5.0",
    "settings": {},
}
# Power BI REST API — enhanced refresh lives here (a different host/audience than the Fabric API).
_POWERBI_API = "https://api.powerbi.com/v1.0/myorg"
# Terminal states of a Power BI enhanced-refresh operation.
_REFRESH_DONE = {"Completed", "Failed", "Cancelled", "Disabled"}


def _create_semantic_model(token: str, ws_id: str, name: str, model_bim: bytes,
                           item_id: Optional[str] = None, folder_id: Optional[str] = None) -> str:
    """Create a semantic model from a TMSL ``model.bim`` (raw file bytes), or update ``item_id`` in
    place; return its item id."""
    parts = [_b64_part("model.bim", model_bim), _b64_part("definition.pbism", _PBISM)]
    return _create_item(token, ws_id, "semanticModels", name, parts, item_id=item_id,
                        folder_id=folder_id)


def _create_pipeline(token: str, ws_id: str, name: str, pipeline_json: bytes,
                     item_id: Optional[str] = None, folder_id: Optional[str] = None) -> str:
    """Create a data pipeline from a ``pipeline-content.json`` (raw file bytes), or update ``item_id``
    in place; return its item id. The JSON is shipped verbatim — no id/reference rewriting."""
    parts = [
        _b64_part("pipeline-content.json", pipeline_json),
        _b64_part(".platform", _platform_part(name, "DataPipeline")),
    ]
    return _create_item(token, ws_id, "dataPipelines", name, parts, item_id=item_id,
                        folder_id=folder_id)


# Fabric requires a settings part alongside variables.json; supplied internally (no value sets).
_VARLIB_SETTINGS = {
    "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/variableLibrary/definition/settings/1.0.0/schema.json",
    "valueSetsOrder": [],
}


def _create_variable_library(token: str, ws_id: str, name: str, variables_json: bytes,
                             item_id: Optional[str] = None, folder_id: Optional[str] = None) -> str:
    """Create a variable library from a ``variables.json`` (raw file bytes), or update ``item_id`` in
    place; return its item id."""
    parts = [
        _b64_part("variables.json", variables_json),
        _b64_part("settings.json", _VARLIB_SETTINGS),
    ]
    return _create_item(token, ws_id, "variableLibraries", name, parts, item_id=item_id,
                        folder_id=folder_id)


# A freshly created Direct Lake model's OneLake read permission propagates asynchronously — Microsoft
# documents role-definition changes taking ~5 min. A reframe fired before it lands fails with a
# transient "artifact not found / no permission", so retry a failed refresh across that window.
_REFRESH_RETRY_WAIT = 60
_REFRESH_RETRIES = 6


def _refresh_semantic_model(pbi_token: str, ws_id: str, item_id: str) -> None:
    """Trigger an enhanced refresh (a *reframe* for Direct Lake) and poll it to completion. Raises
    ``RemoteRunError`` on a failed/cancelled refresh or timeout. Uses the Power BI REST API, so it
    takes a Power BI-scoped token (``auth.get_powerbi_token``), not the Fabric control-plane one.

    Retries a failed refresh: right after a model is created its OneLake read permission may still be
    propagating (~5 min), so the first reframe can transiently fail with 'artifact not found'."""
    base = f"{_POWERBI_API}/groups/{ws_id}/datasets/{item_id}/refreshes"
    for attempt in range(_REFRESH_RETRIES):
        # Each attempt can poll for up to an hour; don't let the whole loop ride one ~1h token.
        pbi_token = _fresh_token(pbi_token, auth.get_powerbi_token)
        resp = _http_request("POST", base, token=pbi_token, json_body={})
        if resp.status_code not in (200, 202):
            resp.raise_for_status()
            raise RemoteRunError(f"unexpected status {resp.status_code} starting refresh: {resp.text[:200]}")

        deadline_polls = _POLL_TIMEOUT // max(_POLL_INTERVAL, 1)
        entry, status = None, "Unknown"
        for _ in range(int(deadline_polls) + 1):
            _sleep(_POLL_INTERVAL)
            r = _http_request("GET", base, token=pbi_token, params={"$top": 1})
            r.raise_for_status()
            entries = r.json().get("value", [])
            entry = entries[0] if entries else None
            status = entry.get("status") if entry else "Unknown"
            _log(f"refresh {item_id} status: {status}")
            if status in _REFRESH_DONE:
                break
        else:
            raise RemoteRunError("timed out refreshing semantic model")

        if status == "Completed":
            return
        if attempt < _REFRESH_RETRIES - 1:
            _log(f"refresh {status}; OneLake permission may still be propagating — retrying in {_REFRESH_RETRY_WAIT}s")
            _sleep(_REFRESH_RETRY_WAIT)
            continue
        raise RemoteRunError(f"semantic model refresh {status}: {entry}")


def _get_definition(token: str, ws_id: str, endpoint: str, item_id: str,
                    fmt: Optional[str] = None) -> List[dict]:
    """The item's definition parts (``[{"path", "payload", "payloadType"}, ...]``) — the read twin
    of :func:`_create_item`. ``fmt`` is the definition ``format`` when the type has one to ask for
    (notebooks: ``"ipynb"``; semantic models: ``"TMSL"``, i.e. a ``model.bim``). Handles the
    synchronous 200 and the long-running 202 (poll, then fetch the operation result)."""
    resp = _http_request(
        "POST", f"{_FABRIC_API}/workspaces/{ws_id}/{endpoint}/{item_id}/getDefinition",
        token=token, params={"format": fmt} if fmt else None,
    )
    if resp.status_code == 200:
        body = resp.json()
    elif resp.status_code == 202:
        body = _await_lro_result(token, resp)
    else:
        raise RemoteRunError(
            f"could not read {endpoint} {item_id} definition (HTTP {resp.status_code}): {resp.text[:300]}")
    return body["definition"]["parts"]


def _await_lro_result(token: str, resp) -> dict:
    """Poll a long-running operation to ``Succeeded`` and return its ``/result`` body (for
    operations whose payload is the result document, e.g. ``getDefinition``)."""
    location = resp.headers.get("Location")
    if not location:
        raise RemoteRunError("operation returned no Location to poll")
    deadline_polls = _POLL_TIMEOUT // max(_POLL_INTERVAL, 1)
    for _ in range(int(deadline_polls) + 1):
        _sleep(_POLL_INTERVAL)
        r = _http_request("GET", location, token=token)
        r.raise_for_status()
        status = r.json().get("status")
        if status == "Succeeded":
            rr = _http_request("GET", location.rstrip("/") + "/result", token=token)
            rr.raise_for_status()
            return rr.json()
        if status in ("Failed", "Undetermined"):
            raise RemoteRunError(f"operation failed: {r.json()}")
    raise RemoteRunError("timed out waiting for operation result")


def _await_lro_item_id(token: str, resp) -> str:
    """Poll a create long-running-operation to completion and return the created item id."""
    location = resp.headers.get("Location")
    if not location:  # same guard as _await_lro_result: a bare GET None is a MissingSchema, not a RemoteRunError
        raise RemoteRunError("create operation returned no Location to poll")
    deadline_polls = _POLL_TIMEOUT // max(_POLL_INTERVAL, 1)
    for _ in range(int(deadline_polls) + 1):
        _sleep(_POLL_INTERVAL)
        r = _http_request("GET", location, token=token)
        r.raise_for_status()
        body = r.json()
        status = body.get("status")
        if status == "Succeeded":
            # The operation result carries the item; some tenants return it from a `/result` sub-url.
            if body.get("id"):
                return body["id"]
            rr = _http_request("GET", location.rstrip("/") + "/result", token=token)
            rr.raise_for_status()
            return rr.json()["id"]
        if status in ("Failed", "Undetermined"):
            raise RemoteRunError(f"item create failed: {body}")
    raise RemoteRunError("timed out creating item")


def _run_job_and_wait(token: str, ws_id: str, item_id: str, job_type: str = "RunNotebook",
                      tail=None) -> str:
    """Start an on-demand job for the item and poll the instance to a terminal state. Returns the
    terminal status; raises ``RemoteRunError`` on a non-Completed terminal state or timeout.
    ``job_type`` is the Fabric job kind — ``"RunNotebook"`` for a notebook, ``"Pipeline"`` for a data
    pipeline. Compute size (vCores) is carried by the notebook's ``%%configure`` cell, which API runs
    honor. A lost connection or a throttled answer while polling says nothing about the job, so polling
    goes on until the deadline. When the job may still be running at the end (deadline passed, or the
    start request died half-way), raises ``_JobStateUnknown``. ``tail`` (optional zero-arg callable) is
    invoked once per poll, to stream the remote log live; its failures are swallowed (tailing must
    never kill a run).
    Status lines are only printed on TRANSITIONS so the tailed log is the heartbeat, not
    'InProgress' spam."""
    from requests.exceptions import RequestException

    try:
        resp = _http_request(
            "POST", f"{_FABRIC_API}/workspaces/{ws_id}/items/{item_id}/jobs/instances",
            token=token, params={"jobType": job_type},
        )
    except RequestException as exc:
        raise _JobStateUnknown(f"lost the connection while starting the job: {exc}") from exc
    if resp.status_code not in (200, 201, 202):
        resp.raise_for_status()
        raise RemoteRunError(f"unexpected status {resp.status_code} starting job: {resp.text[:200]}")
    instance_url = resp.headers.get("Location")
    if not instance_url:
        raise RemoteRunError("job start returned no instance Location to poll")

    deadline_polls = _POLL_TIMEOUT // max(_POLL_INTERVAL, 1)
    status, last_logged = "Unknown", None
    for _ in range(int(deadline_polls) + 1):
        _sleep(_POLL_INTERVAL)
        # A long remote job (a multi-hour dbt batch) outlives the ~1h control-plane token the
        # poll started with — re-acquire near expiry or the poll itself dies with a 401 while
        # the remote job keeps running.
        token = _fresh_token(token, auth.get_fabric_token)
        try:
            r = _http_request("GET", instance_url, token=token)
        except RequestException as exc:
            _log(f"job status unavailable, still polling: {exc}")
            continue
        if r.status_code in _remote._RETRY_STATUS:
            _log(f"job status unavailable (HTTP {r.status_code}), still polling")
            continue
        try:
            r.raise_for_status()
        except Exception as exc:
            raise _JobStateUnknown(f"cannot read the job's status: {exc}") from exc
        body = r.json()
        status = body.get("status", "Unknown")
        if status != last_logged:
            _log(f"job {body.get('id', '')} status: {status}")
            last_logged = status
        if tail is not None:
            try:
                tail()
            except Exception:  # noqa: BLE001 — tailing is best-effort by contract
                pass
        if status in _JOB_DONE:
            if status != "Completed":
                reason = body.get("failureReason") or body
                raise RemoteRunError(f"remote job {status}: {reason}")
            return status
    raise _JobStateUnknown(f"remote job did not finish within {_POLL_TIMEOUT}s (last status {status})")


def _schedule_item(token: str, ws_id: str, item_id: str, job_type: str, configuration: dict) -> str:
    """Create (or update) the item's job schedule and return the schedule id. Idempotent: if the item
    already has a schedule, the first one is updated in place rather than stacking a duplicate — Fabric
    allows many schedules per item, so a blind create on every deploy would pile them up."""
    base = f"{_FABRIC_API}/workspaces/{ws_id}/items/{item_id}/jobs/{job_type}/schedules"
    body = {"enabled": True, "configuration": configuration}
    listing = _http_request("GET", base, token=token)
    listing.raise_for_status()
    existing = listing.json().get("value", [])
    if existing:
        resp = _http_request("PATCH", f"{base}/{existing[0]['id']}", token=token, json_body=body)
    else:
        resp = _http_request("POST", base, token=token, json_body=body)
    if resp.status_code not in (200, 201):
        resp.raise_for_status()
        raise RemoteRunError(f"unexpected status {resp.status_code} scheduling: {resp.text[:200]}")
    return resp.json()["id"]


def _delete_item(token: str, ws_id: str, item_id: str) -> None:
    """Best-effort teardown of the temp notebook; warns rather than raising so a delete failure
    never masks the run's own result."""
    try:
        resp = _http_request("DELETE", f"{_FABRIC_API}/workspaces/{ws_id}/items/{item_id}", token=token)
        if resp.status_code not in (200, 202, 204):
            _log(f"warning: could not delete temp notebook {item_id} (HTTP {resp.status_code})")
    except Exception as exc:  # noqa: BLE001 — teardown must not raise
        _log(f"warning: could not delete temp notebook {item_id}: {exc}")


def _await_operation(token: str, location: Optional[str]) -> None:
    """Poll a Fabric long-running operation (no item-id result — e.g. ``updateDefinition``) to
    ``Succeeded``; raise on ``Failed`` or timeout. No-op when there's no ``Location`` to poll."""
    if not location:
        return
    deadline_polls = _POLL_TIMEOUT // max(_POLL_INTERVAL, 1)
    for _ in range(int(deadline_polls) + 1):
        _sleep(_POLL_INTERVAL)
        r = _http_request("GET", location, token=token)
        r.raise_for_status()
        status = r.json().get("status")
        if status == "Succeeded":
            return
        if status in ("Failed", "Undetermined"):
            raise RemoteRunError(f"operation failed: {r.json()}")
    raise RemoteRunError("timed out waiting for operation")


def read_result_json(files_url: str, storage_token: str) -> dict:
    """Read back the small result JSON the notebook wrote to OneLake Files, via a data-plane DFS
    GET (mirrors remote.py). ``files_url`` is the ``abfss://`` path of the result file."""
    return json.loads(_dfs_get(files_url, storage_token))


def _dfs_get(abfss_url: str, storage_token: str) -> str:
    filesystem, host, path = _remote._parse_abfss(abfss_url)
    resp = _remote.retry_request(
        "GET", f"https://{host}/{filesystem}/{path}",
        headers={"Authorization": f"Bearer {storage_token}", "x-ms-version": _DFS_API_VERSION},
        timeout=60,
    )
    resp.raise_for_status()
    return resp.text


def _dfs_delete(abfss_url: str, storage_token: str) -> None:
    """Best-effort DFS DELETE (the live-tail .log teardown) — absence or failure is fine."""
    filesystem, host, path = _remote._parse_abfss(abfss_url)
    try:
        _remote.retry_request(
            "DELETE", f"https://{host}/{filesystem}/{path}",
            headers={"Authorization": f"Bearer {storage_token}", "x-ms-version": _DFS_API_VERSION},
            timeout=60,
        )
    except Exception:  # noqa: BLE001 — cleanup only
        pass


def _log(message: str) -> None:
    print(f"[duckrun.remote] {message}")


def _execute_notebook(*, fabric_token: str, storage_token: str, ws_id: str, name: str,
                      notebook: dict, result_path: str, attempts: int = 1,
                      backoffs=(180, 600), keep_notebook: bool = False) -> dict:
    """THE shared notebook executor — create the item, run it while live-tailing its ``.log``
    (each new chunk printed as ``[remote] …``), read the result JSON back, tear down. Behind
    :meth:`Workspace.run_python`.

    Session-level failures — the job dies WITHOUT writing the result JSON, i.e. the payload
    never ran (typically capacity throttling right after another heavy job, or contention) —
    are retried up to ``attempts`` with growing ``backoffs``. A result whose payload ran and
    failed is returned as-is, never retried. Neither is a job that completed without a readable result
    (its payload ran) or one that may still be running: its notebook is then left in place, with a
    warning naming it, because a second copy or a delete under it would do harm. The previous result
    object is deleted up front so a stale success can never masquerade as this run's.

    Returns the result dict with ``_streamed_chars`` added (how much of ``log`` the live tail
    already printed — callers print only the remainder) and ``_item_id`` (the notebook this ran in,
    which the callers surface for capacity attribution). Raises the job error when no attempt
    produced a result, with ``item_id`` set on the exception for the same reason. The notebook is
    deleted on the way out unless ``keep_notebook``."""
    log_path = result_path[:-5] + ".log"
    streamed = {"chars": 0, "token": storage_token}

    def _tail() -> None:
        streamed["token"] = _fresh_token(streamed["token"], auth.get_onelake_token)
        text = _dfs_get(log_path, streamed["token"])
        new = text[streamed["chars"]:]
        if new:
            streamed["chars"] = len(text)
            for line in new.splitlines():
                print(f"[remote] {line}")

    _dfs_delete(result_path, _fresh_token(storage_token, auth.get_onelake_token))
    item_id = _create_notebook(fabric_token, ws_id, name, notebook,
                               folder_id=_ensure_folder(fabric_token, ws_id, _TEMP_FOLDER))
    job_err: Optional[Exception] = None
    result: Optional[dict] = None
    maybe_running = False
    try:
        for attempt in range(1, attempts + 1):
            job_err = None
            try:
                fabric_token = _fresh_token(fabric_token, auth.get_fabric_token)
                _run_job_and_wait(fabric_token, ws_id, item_id, tail=_tail)
            except Exception as exc:  # noqa: BLE001 — result read decides, not the job state
                job_err = exc
                maybe_running = isinstance(exc, _JobStateUnknown)
            try:
                # The wait can consume most of the tokens' ~1h life — re-check before the read.
                result = read_result_json(result_path,
                                          _fresh_token(storage_token, auth.get_onelake_token))
            except Exception:  # noqa: BLE001 — absent result = the payload never ran
                result = None
            if result is not None:
                maybe_running = False      # the payload writes it last
                result["_streamed_chars"] = streamed["chars"]
                result["_item_id"] = item_id
                return result
            if maybe_running or job_err is None:
                break
            if attempt < attempts:
                delay = backoffs[min(attempt - 1, len(backoffs) - 1)]
                _log(f"job died before the payload ran ({job_err}); retrying in {delay}s")
                _sleep(delay)
    finally:
        if maybe_running:
            _log(f"warning: the job may still be running; notebook {item_id} ({name}) was left in place")
        elif not keep_notebook:
            _delete_item(_fresh_token(fabric_token, auth.get_fabric_token), ws_id, item_id)
        _dfs_delete(log_path, _fresh_token(streamed["token"], auth.get_onelake_token))
    if job_err is not None:
        try:
            job_err.item_id = item_id      # arbitrary exception type — __slots__ would reject it
        except AttributeError:
            pass
        raise job_err
    err = RemoteRunError("remote job finished but produced no result JSON")
    err.item_id = item_id
    raise err


def _print_remote_log(log_text: str) -> None:
    """Print the part of the captured remote log the live tail did not catch."""
    _log("remote log:")
    for line in log_text.splitlines():
        print(line)
