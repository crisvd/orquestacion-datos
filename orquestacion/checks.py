"""Asset checks: does the warehouse still tell the truth about the raw data, and is it recent enough?"""

from datetime import date, timedelta
from pathlib import Path

import dagster as dg

from .assets import DAILY, FRESHNESS_DAYS, raw_points, silver_counts
from .resources import Lakehouse


def stale_indicators(data_dir: Path, as_of: date) -> dict[str, dict]:
    """Indicators whose latest observation is older than their allowance. {code: {last_date, allowed_days, age_days}}"""
    import duckdb
    con = duckdb.connect(str(Path(data_dir) / "warehouse.duckdb"), read_only=True)
    try:
        rows = con.sql("select code, last_date from dim_indicator").fetchall()
    finally:
        con.close()
    out = {}
    for code, last in rows:
        allowed = FRESHNESS_DAYS[code]
        age = (as_of - last).days
        if last is None or age > allowed:
            out[code] = {"last_date": str(last), "allowed_days": allowed, "age_days": age}
    return out


def build_checks(warehouse):
    @dg.asset_check(asset=warehouse, blocking=True, description="Has every indicator received data recently enough? Catches 'the data stopped arriving', which completeness cannot see.")
    def freshness(lakehouse: Lakehouse) -> dg.AssetCheckResult:
        stale = stale_indicators(Path(lakehouse.data_dir), lakehouse.now().date())
        daily_stale = [c for c in stale if c in DAILY]
        return dg.AssetCheckResult(
            passed=not stale,
            severity=dg.AssetCheckSeverity.ERROR if daily_stale else dg.AssetCheckSeverity.WARN,   # a stale monthly series is a warning, a stale daily one is an error
            metadata={"stale": dg.MetadataValue.json(stale), "as_of": str(lakehouse.now().date())})

    @dg.asset_check(asset=warehouse, blocking=True, description="Raw observations in the latest bronze files = silver + rejected. Nothing lost between layers.")
    def reconciliation(lakehouse: Lakehouse) -> dg.AssetCheckResult:
        data = Path(lakehouse.data_dir)
        raw, (silver, rejected) = raw_points(data), silver_counts(data)
        return dg.AssetCheckResult(passed=raw == silver + rejected, severity=dg.AssetCheckSeverity.ERROR,
                                   metadata={"raw_points": raw, "silver": silver, "rejected": rejected, "difference": raw - silver - rejected})

    return freshness, reconciliation
