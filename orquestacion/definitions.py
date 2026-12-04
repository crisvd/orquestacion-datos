"""Everything Dagster discovers: assets, checks, the job, the daily schedule and the failure sensor."""

from datetime import date

import dagster as dg

from .alerts import build_alert, deliver
from .assets import YEARS, build_assets
from .checks import build_checks
from .resources import Lakehouse

TZ = "America/Santiago"


def refresh_year_partitions(scheduled: date, years: list[str]) -> list[str]:
    """Which year partitions a daily run should refresh: the current year; and in the first ten days of January also the
    previous one, because the source revises the last values of the closing year after it ends."""
    wanted = [str(scheduled.year)]
    if scheduled.month == 1 and scheduled.day <= 10:
        wanted.insert(0, str(scheduled.year - 1))
    return [y for y in wanted if y in years]


def build_definitions(retry_delay: float = 30.0, max_retries: int = 3, lakehouse: Lakehouse | None = None) -> dg.Definitions:
    bronze, warehouse = build_assets(retry_delay, max_retries)
    freshness, reconciliation = build_checks(warehouse)
    selection = dg.AssetSelection.assets(bronze, warehouse) | dg.AssetSelection.checks_for_assets(warehouse)
    refresh_year = dg.define_asset_job("refresh_year", selection=selection,
                                       description="Land one year of every indicator, rebuild the warehouse, run the checks.")

    @dg.schedule(job=refresh_year, cron_schedule="0 7 * * *", execution_timezone=TZ, name="daily_refresh")
    def daily_refresh(context: dg.ScheduleEvaluationContext):
        when = context.scheduled_execution_time.date()
        parts = refresh_year_partitions(when, YEARS.get_partition_keys())
        if not parts:
            return dg.SkipReason(f"no partition for {when.year}: add the year to YEARS")
        # run_key makes the schedule itself idempotent: the same day never launches the same partition twice
        return [dg.RunRequest(run_key=f"{p}-{when.isoformat()}", partition_key=p, tags={"orquestacion/reason": "daily_refresh"}) for p in parts]

    @dg.run_failure_sensor(name="alert_on_failure", default_status=dg.DefaultSensorStatus.RUNNING)
    def alert_on_failure(context: dg.RunFailureSensorContext):
        step_events = context.get_step_failure_events()
        ev = step_events[0] if step_events else context.failure_event
        err = ev.event_specific_data.error if ev.event_specific_data else None
        root = err
        while root is not None and root.cause is not None:     # the useful class is the root cause, not the retry wrapper
            root = root.cause
        deliver(build_alert(run_id=context.dagster_run.run_id, job_name=context.dagster_run.job_name, step_key=ev.step_key,
                            partition=context.dagster_run.tags.get("dagster/partition"),
                            error_type=(root.cls_name if root and root.cls_name else "Failure"), message=(root.message if root else ev.message or "")))

    return dg.Definitions(assets=[bronze, warehouse], asset_checks=[freshness, reconciliation], jobs=[refresh_year], schedules=[daily_refresh],
                          sensors=[alert_on_failure], resources={"lakehouse": lakehouse or Lakehouse()})


defs = build_definitions()
