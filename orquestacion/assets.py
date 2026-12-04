"""The pipeline as Dagster assets.

    bronze_indicators  (partitioned by YEAR)   lands every indicator for that year into bronze      retries on source outages
    warehouse          (not partitioned)       dbt build over everything landed so far               deterministic: no retries
    checks on warehouse                        freshness (the data stopped arriving?) and reconciliation (rows lost?)

Design rules, each with a test:
  * IDEMPOTENT: running a partition twice changes nothing (bronze lands by content hash; dbt rebuilds deterministically).
  * A FAILURE FOR ONE INDICATOR DOES NOT LOSE THE OTHERS: everything that can land is landed, then the asset fails; the rerun
    (automatic retry or manual) finds the rest 'unchanged' and only does the missing work.
  * RETRY ONLY WHAT A RETRY CAN FIX: a source outage is retried with exponential backoff; a payload whose SHAPE changed
    (quarantine) and a failing dbt test are not, because the second attempt would fail the same way.
  * DOWNSTREAM NEVER RUNS ON A FAILED UPSTREAM: if landing fails the warehouse is not rebuilt on half-landed data.
"""

import json
from datetime import date
from pathlib import Path

import dagster as dg

from .resources import INDICATORS, Lakehouse, lakehouse_path

lakehouse_path()
from ingest.bronze import land_all, partition_dir  # noqa: E402

FIRST_YEAR = 2019
YEARS = dg.StaticPartitionsDefinition([str(y) for y in range(FIRST_YEAR, date.today().year + 2)])

# How stale the latest observation of an indicator may be before the data counts as "stopped arriving".
# Daily series: a long weekend plus a day. Monthly series publish with a lag (CPI ~ 1 month, Imacec and unemployment ~ 2).
FRESHNESS_DAYS = {"uf": 0, "dolar": 5, "euro": 5, "libra_cobre": 5, "tpm": 5, "utm": 31, "ipc": 75, "imacec": 110, "tasa_desempleo": 110}
DAILY = {"uf", "dolar", "euro", "libra_cobre", "tpm"}


class SourceUnavailable(Exception):
    """The source did not answer after the transport's own retries. Worth retrying later."""


def build_assets(retry_delay: float = 30.0, max_retries: int = 3):
    retry = dg.RetryPolicy(max_retries=max_retries, delay=retry_delay, backoff=dg.Backoff.EXPONENTIAL, jitter=dg.Jitter.PLUS_MINUS)

    @dg.asset(partitions_def=YEARS, retry_policy=retry, group_name="bronze", compute_kind="python",
              description="Raw payloads of every indicator for one year, landed immutably (idempotent, revisions kept, invalid payloads quarantined).")
    def bronze_indicators(context: dg.AssetExecutionContext, lakehouse: Lakehouse) -> dg.MaterializeResult:
        year = int(context.partition_key)
        summary = land_all(Path(lakehouse.data_dir), lakehouse.make_transport(), INDICATORS, [year], now=lakehouse.now())
        per = {r.indicator: {"status": r.status, "rows": r.rows, "detail": r.detail} for r in summary.results}
        meta = {"year": year, "attempt": context.retry_number + 1, "statuses": dg.MetadataValue.json(summary.as_dict()), "per_indicator": dg.MetadataValue.json(per)}
        quarantined = [i for i, v in per.items() if v["status"] == "quarantined"]
        failed = [i for i, v in per.items() if v["status"] == "failed"]
        if quarantined:       # the source changed its shape: retrying cannot help, a person has to look
            raise dg.Failure(description=f"payload failed validation for {', '.join(quarantined)} in {year}: quarantined, not retried",
                             metadata={**meta, "quarantined": quarantined}, allow_retries=False)
        if failed:            # the others are already landed: only these remain for the retry
            raise SourceUnavailable(f"the source did not answer for {', '.join(failed)} in {year} (attempt {context.retry_number + 1})")
        return dg.MaterializeResult(metadata=meta)

    @dg.asset(deps=[bronze_indicators], group_name="warehouse", compute_kind="dbt",
              description="dbt build over everything landed so far (silver, gold, tests). Deterministic: rebuilding gives the same result.")
    def warehouse(context: dg.AssetExecutionContext, lakehouse: Lakehouse) -> dg.MaterializeResult:
        r = lakehouse.dbt_build()
        meta = {k: v for k, v in r.items() if k != "tail"}
        if r["returncode"] != 0:       # a failing dbt test is a data problem, not a transient one: no retry
            raise dg.Failure(description="dbt build failed (a data test or a model)", metadata={**meta, "output_tail": r["tail"]}, allow_retries=False)
        return dg.MaterializeResult(metadata=meta)

    return bronze_indicators, warehouse


def silver_counts(data_dir: Path) -> tuple[int, int]:
    import duckdb
    con = duckdb.connect(str(Path(data_dir) / "warehouse.duckdb"), read_only=True)
    try:
        return (con.sql("select count(*) from silver_indicator_values").fetchall()[0][0], con.sql("select count(*) from silver_rejected_values").fetchall()[0][0])
    finally:
        con.close()


def raw_points(data_dir: Path) -> int:
    """Distinct (indicator, date) points in the LATEST landing of every partition: what the warehouse must account for."""
    points = set()
    for ind in INDICATORS:
        for year in range(FIRST_YEAR, date.today().year + 2):
            files = sorted(partition_dir(data_dir, ind, year).glob("ingested_at=*.json"))
            if files:
                for row in json.loads(files[-1].read_text(encoding="utf-8"))["payload"]["serie"]:
                    points.add((ind, row["fecha"][:10]))
    return len(points)
