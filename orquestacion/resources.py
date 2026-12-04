"""The bridge to the lakehouse-chile repository (imported, not copied) and the injectable things a test must control."""
from __future__ import annotations

import os
import re
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

import dagster as dg

HERE = Path(__file__).resolve().parent.parent


def lakehouse_path() -> Path:
    p = Path(os.environ.get("LAKEHOUSE_PATH", HERE.parent / "lakehouse-chile"))
    if not (p / "ingest" / "bronze.py").is_file():
        raise RuntimeError(f"lakehouse-chile not found at {p}; set LAKEHOUSE_PATH to a checkout of it")
    if str(p) not in sys.path:
        sys.path.insert(0, str(p))
    return p


LAKEHOUSE = lakehouse_path()

from ingest.sources import FIXTURES, INDICATORS, FixtureTransport, HttpTransport  # noqa: E402

DBT_SUMMARY = re.compile(r"Done\. PASS=(\d+) WARN=(\d+) ERROR=(\d+) SKIP=(\d+)")


class Lakehouse(dg.ConfigurableResource):
    """Where the data lives and where it comes from. Tests subclass it to inject a fake transport and a fixed clock."""

    data_dir: str = "data"
    source: str = "fixtures"                      # fixtures | http
    fixtures_dir: str = str(FIXTURES)

    def make_transport(self):
        if self.source == "fixtures":
            return FixtureTransport(Path(self.fixtures_dir))
        if self.source == "http":
            return HttpTransport()
        raise ValueError("source must be 'fixtures' or 'http'")

    def now(self) -> datetime:
        return datetime.now(timezone.utc)

    def dbt_build(self) -> dict:
        data = Path(self.data_dir).resolve()
        dbt_dir = LAKEHOUSE / "dbt_project"
        env = {**os.environ, "LAKEHOUSE_DIR": str(data), "DBT_PROFILES_DIR": str(dbt_dir)}
        r = subprocess.run([sys.executable, "-m", "dbt.cli.main", "build", "--project-dir", str(dbt_dir), "--target-path", str(data / "dbt_target")],
                           env=env, cwd=str(LAKEHOUSE), capture_output=True, text=True)
        m = DBT_SUMMARY.search(r.stdout)
        out = {"returncode": r.returncode, "tail": r.stdout[-1500:]}
        if m:
            out.update(passed=int(m.group(1)), warned=int(m.group(2)), errors=int(m.group(3)), skipped=int(m.group(4)))
        return out
