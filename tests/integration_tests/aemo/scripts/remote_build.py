"""Run `dbt build` then `dbt test` for the aemo project INSIDE a Fabric Python notebook.

Shipped with the project folder by scripts/run_build.py through ``Workspace.run_python``, which
installs duckrun, unpacks the folder on the notebook's local work disk and runs this file there in a
fresh interpreter. The dbt log streams back live; the one ``AEMO_RESULT {json}`` line at the end is
what run_build.py reads. Config arrives through the environment, never a token: duckrun acquires its
own from the Fabric runtime.
"""
import json
import os
import sys


def main() -> int:
    from dbt.cli.main import dbtRunner

    project = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    os.chdir(project)
    dbt = dbtRunner()
    out = []
    for command in json.loads(sys.argv[1]):
        res = dbt.invoke([*command, "--project-dir", project, "--profiles-dir", project])
        nodes = [{"node": getattr(getattr(r, "node", None), "name", None),
                  "status": str(getattr(r, "status", ""))} for r in (res.result or [])]
        out.append({"success": bool(res.success), "nodes": nodes})
    print("AEMO_RESULT " + json.dumps(out), flush=True)
    return 0 if all(r["success"] for r in out) else 1


if __name__ == "__main__":
    sys.exit(main())
