"""Orchestration tests. They run the real Dagster job in process against the real lakehouse-chile project (dbt + DuckDB),
with a fake clock and scripted source failures. Each test builds its own small warehouse unless stated otherwise."""
import json
import sys
import tempfile
import unittest
from datetime import date, datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import dagster as dg
import duckdb

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from orquestacion import alerts  # noqa: E402
from orquestacion.assets import raw_points, silver_counts  # noqa: E402
from orquestacion.definitions import TZ, build_definitions, refresh_year_partitions  # noqa: E402
from orquestacion.resources import INDICATORS, FixtureTransport, Lakehouse  # noqa: E402

from ingest.sources import SourceError  # noqa: E402

HOLD: dict = {}


class Scripted(Lakehouse):
    """The resource with a controllable transport, clock and dbt hook."""

    def make_transport(self):
        return HOLD["transport"]

    def now(self):
        return HOLD.get("now", datetime(2024, 12, 31, 12, 0, tzinfo=timezone.utc))   # the end of the partition most tests land

    def dbt_build(self):
        hook = HOLD.get("dbt_hook")
        if hook:
            override = hook()
            if override is not None:
                return override
        return super().dbt_build()


class Flaky(FixtureTransport):
    """Fails a scripted number of times for an indicator, then behaves. failures[ind] = n (or None for always)."""

    def __init__(self, failures=None, edit=None):
        super().__init__()
        self.failures, self.edit, self.calls = dict(failures or {}), edit or {}, {}

    def get(self, indicator, year):
        self.calls[(indicator, year)] = self.calls.get((indicator, year), 0) + 1
        if indicator in self.failures:
            left = self.failures[indicator]
            if left is None or left > 0:
                if left is not None:
                    self.failures[indicator] -= 1
                raise SourceError(f"{indicator}: simulated outage")
        raw = super().get(indicator, year)
        if (indicator, year) in self.edit:
            d = json.loads(raw)
            self.edit[(indicator, year)](d)
            raw = json.dumps(d).encode()
        return raw


def run(defs, year, **kw):
    return defs.resolve_job_def("refresh_year").execute_in_process(partition_key=str(year), instance=dg.DagsterInstance.ephemeral(), raise_on_error=False, **kw)


def land_only(defs, year):
    """Backfill step without the warehouse: landing a partition is cheap, building dbt is the slow part (about 8 s of start-up)."""
    return defs.resolve_implicit_global_asset_job_def().execute_in_process(
        asset_selection=[dg.AssetKey("bronze_indicators")], partition_key=str(year), instance=dg.DagsterInstance.ephemeral(), raise_on_error=False)


def meta(result, asset):
    for e in result.get_asset_materialization_events():
        if e.asset_key.to_user_string() == asset:
            return e.materialization.metadata
    return None


def steps(result):
    return {e.step_key: e.event_type_value for e in result.get_step_success_events()} | {e.step_key: "FAILURE" for e in result.get_step_failure_events()}


class Base(unittest.TestCase):
    def setUp(self):
        self._d = tempfile.TemporaryDirectory()
        self.data = Path(self._d.name) / "data"
        HOLD.clear()
        HOLD["transport"] = Flaky()
        self.defs = build_definitions(retry_delay=0.01, max_retries=3, lakehouse=Scripted(data_dir=str(self.data)))

    def tearDown(self):
        self._d.cleanup()

    def bronze_files(self, indicator, year):
        return sorted((self.data / "bronze" / "mindicador" / f"indicator={indicator}" / f"year={year}").glob("*.json"))

    def wh(self):
        return duckdb.connect(str(self.data / "warehouse.duckdb"), read_only=True)


class TestHappyPath(Base):
    def test_a_partition_lands_every_indicator_builds_the_warehouse_and_runs_the_checks(self):
        r = run(self.defs, 2024)
        self.assertTrue(r.success, [(c.check_name, c.metadata) for c in r.get_asset_check_evaluations() if not c.passed])
        self.assertEqual(meta(r, "bronze_indicators")["statuses"].value, {"new": 9})
        self.assertEqual(meta(r, "warehouse")["errors"].value, 0)
        self.assertEqual({c.check_name: c.passed for c in r.get_asset_check_evaluations()}["reconciliation"], True)

    def test_rerunning_a_partition_is_idempotent(self):
        run(self.defs, 2024)
        before = {i: len(self.bronze_files(i, 2024)) for i in INDICATORS}
        con = self.wh()
        first = con.sql("select indicator, obs_date, value, pct_change from fct_indicator_daily order by 1, 2").fetchall()
        con.close()
        r2 = run(self.defs, 2024)
        self.assertEqual(meta(r2, "bronze_indicators")["statuses"].value, {"unchanged": 9})
        self.assertEqual({i: len(self.bronze_files(i, 2024)) for i in INDICATORS}, before)
        con = self.wh()
        self.assertEqual(con.sql("select indicator, obs_date, value, pct_change from fct_indicator_daily order by 1, 2").fetchall(), first)
        con.close()

    def test_a_year_with_no_data_yet_is_information_not_a_failure(self):
        r = run(self.defs, date.today().year + 1)
        self.assertEqual(meta(r, "bronze_indicators")["statuses"].value, {"not_found": 9})


class TestFailures(Base):
    def test_a_transient_outage_is_retried_with_backoff_and_ends_in_one_clean_landing(self):
        HOLD["transport"] = Flaky(failures={"dolar": 2})
        r = run(self.defs, 2024)
        self.assertEqual(meta(r, "bronze_indicators")["attempt"].value, 3)     # failed twice, succeeded on the third attempt
        self.assertEqual(len(self.bronze_files("dolar", 2024)), 1)               # no duplicate landing from the retries
        self.assertEqual(len(self.bronze_files("uf", 2024)), 1)
        self.assertEqual(meta(r, "warehouse")["errors"].value, 0)

    def test_a_permanent_outage_lands_everything_else_skips_the_warehouse_and_the_rerun_finishes_the_job(self):
        HOLD["transport"] = Flaky(failures={"dolar": None})
        r = run(self.defs, 2024)
        self.assertFalse(r.success)
        self.assertEqual(HOLD["transport"].calls[("dolar", 2024)], 4)             # 1 attempt + 3 retries, then it gave up
        self.assertEqual(len(self.bronze_files("dolar", 2024)), 0)
        self.assertTrue(all(len(self.bronze_files(i, 2024)) == 1 for i in INDICATORS if i != "dolar"))
        self.assertIsNone(meta(r, "warehouse"))                                   # never rebuilt on half-landed data
        self.assertFalse((self.data / "warehouse.duckdb").exists())
        HOLD["transport"] = Flaky()                                               # the source is back
        r2 = run(self.defs, 2024)
        self.assertEqual(meta(r2, "bronze_indicators")["statuses"].value, {"new": 1, "unchanged": 8})   # only the missing work was done
        self.assertEqual(meta(r2, "warehouse")["errors"].value, 0)

    def test_a_payload_that_changed_shape_is_quarantined_and_not_retried(self):
        def break_it(d):
            d["serie"][0]["valor"] = "912"                                        # the API starts returning numbers as strings
        HOLD["transport"] = Flaky(edit={("dolar", 2024): break_it})
        r = run(self.defs, 2024)
        self.assertFalse(r.success)
        self.assertEqual(HOLD["transport"].calls[("dolar", 2024)], 1)             # a retry would fail the same way
        self.assertTrue(list((self.data / "bronze" / "_quarantine").glob("dolar_2024_*.json")))
        self.assertEqual(len(self.bronze_files("uf", 2024)), 1)
        self.assertIsNone(meta(r, "warehouse"))
        failure = [e for e in r.get_step_failure_events()][0]
        self.assertIn("quarantined", failure.event_specific_data.error.message)

    def test_a_failing_dbt_build_is_not_retried_and_a_rerun_after_the_fix_works(self):
        calls = []
        HOLD["dbt_hook"] = lambda: (calls.append(1) or {"returncode": 1, "tail": "FAIL 3 unique_combination", "passed": 40, "warned": 0, "errors": 1, "skipped": 5})
        r = run(self.defs, 2024)
        self.assertFalse(r.success)
        self.assertEqual(len(calls), 1)
        HOLD.pop("dbt_hook")
        r2 = run(self.defs, 2024)
        self.assertEqual(meta(r2, "bronze_indicators")["statuses"].value, {"unchanged": 9})     # landing was not repeated
        self.assertEqual(meta(r2, "warehouse")["errors"].value, 0)

    def test_a_crash_after_landing_and_before_the_build_leaves_nothing_inconsistent(self):
        def crash():
            HOLD.pop("dbt_hook")
            raise MemoryError("the worker was killed")
        HOLD["dbt_hook"] = crash
        r = run(self.defs, 2024)
        self.assertFalse(r.success)
        files = {i: len(self.bronze_files(i, 2024)) for i in INDICATORS}
        self.assertEqual(set(files.values()), {1})
        r2 = run(self.defs, 2024)
        self.assertEqual({i: len(self.bronze_files(i, 2024)) for i in INDICATORS}, files)      # no duplicates after the recovery run
        self.assertEqual(meta(r2, "warehouse")["errors"].value, 0)


class TestRevisionsAndChecks(Base):
    def test_a_revised_value_flows_through_to_the_warehouse_and_is_listed(self):
        run(self.defs, 2024)
        day = "2024-03-05"

        def revise(d):
            for row in d["serie"]:
                if row["fecha"].startswith(day):
                    row["valor"] = 912.34
        HOLD["transport"] = Flaky(edit={("dolar", 2024): revise})
        HOLD["now"] = datetime(2025, 1, 7, 12, 0, tzinfo=timezone.utc)
        r = run(self.defs, 2024)
        self.assertEqual(meta(r, "bronze_indicators")["statuses"].value, {"revised": 1, "unchanged": 8})
        con = self.wh()
        self.assertEqual(con.sql(f"select value from silver_indicator_values where indicator='dolar' and obs_date = date '{day}'").fetchall()[0][0], 912.34)
        self.assertEqual(con.sql("select count(*) from silver_value_revisions").fetchall()[0][0], 1)
        con.close()
        self.assertEqual(len(self.bronze_files("dolar", 2024)), 2)

    def test_freshness_fails_the_run_when_the_data_stopped_arriving(self):
        for y in range(2019, 2026):
            self.assertTrue(land_only(self.defs, y).success)
        HOLD["now"] = datetime(2026, 12, 5, 12, 0, tzinfo=timezone.utc)
        ok = run(self.defs, 2026)
        self.assertTrue(ok.success, [(c.check_name, c.metadata) for c in ok.get_asset_check_evaluations() if not c.passed])
        HOLD["now"] = datetime(2027, 2, 1, 12, 0, tzinfo=timezone.utc)       # the same data, seen 8 weeks later: nothing new has come in
        late = run(self.defs, 2026)
        self.assertFalse(late.success)
        stale = [c for c in late.get_asset_check_evaluations() if c.check_name == "freshness"][0].metadata["stale"].value
        self.assertIn("dolar", stale)
        self.assertGreater(stale["dolar"]["age_days"], stale["dolar"]["allowed_days"])

    def test_the_full_backfill_matches_the_lakehouse_numbers_and_reconciles(self):
        HOLD["now"] = datetime(2026, 12, 5, 12, 0, tzinfo=timezone.utc)
        for y in range(2019, 2026):                      # a backfill: land seven partitions...
            self.assertTrue(land_only(self.defs, y).success, y)
        r = run(self.defs, 2026)                          # ...and the last one runs the whole job (warehouse + checks)
        self.assertEqual(meta(r, "warehouse")["errors"].value, 0)
        silver, rejected = silver_counts(self.data)
        self.assertEqual((silver, rejected), (11179, 0))                      # the same number the lakehouse project reports
        self.assertEqual(raw_points(self.data), silver + rejected)

    def test_reconciliation_notices_rows_that_disappear(self):
        run(self.defs, 2024)
        con = duckdb.connect(str(self.data / "warehouse.duckdb"))
        con.sql("delete from silver_indicator_values where indicator = 'uf' and obs_date < date '2024-02-01'")
        con.close()
        silver, rejected = silver_counts(self.data)
        self.assertGreater(raw_points(self.data), silver + rejected)


class TestSchedule(unittest.TestCase):
    YEARS = [str(y) for y in range(2019, 2028)]

    def test_partitions_to_refresh(self):
        self.assertEqual(refresh_year_partitions(date(2026, 6, 15), self.YEARS), ["2026"])
        self.assertEqual(refresh_year_partitions(date(2026, 1, 5), self.YEARS), ["2025", "2026"])     # the closing year is still being revised
        self.assertEqual(refresh_year_partitions(date(2026, 1, 11), self.YEARS), ["2026"])
        self.assertEqual(refresh_year_partitions(date(2030, 6, 1), self.YEARS), [])                  # a year nobody defined

    def test_the_schedule_is_daily_in_chilean_time_and_idempotent_by_run_key(self):
        defs = build_definitions(lakehouse=Lakehouse())
        sched = defs.get_schedule_def("daily_refresh")
        self.assertEqual((sched.cron_schedule, sched.execution_timezone, TZ), ("0 7 * * *", "America/Santiago", "America/Santiago"))
        when = datetime(2026, 1, 5, 7, 0, tzinfo=ZoneInfo(TZ))
        reqs = sched.evaluate_tick(dg.build_schedule_context(scheduled_execution_time=when, repository_def=defs.get_repository_def())).run_requests
        self.assertEqual([(r.partition_key, r.run_key) for r in reqs], [("2025", "2025-2026-01-05"), ("2026", "2026-2026-01-05")])

    def test_the_definitions_are_loadable_and_have_the_failure_sensor(self):
        defs = build_definitions(lakehouse=Lakehouse())
        dg.Definitions.validate_loadable(defs)
        self.assertEqual(defs.get_sensor_def("alert_on_failure").name, "alert_on_failure")


class TestFailureSensor(Base):
    def test_a_failed_run_raises_an_alert_naming_the_step_the_partition_and_the_root_cause(self):
        import os
        HOLD["transport"] = Flaky(failures={"dolar": None})
        alert_file = Path(self._d.name) / "alerts.jsonl"
        os.environ["ORQ_ALERT_FILE"] = str(alert_file)
        os.environ.pop("ALERT_WEBHOOK_URL", None)
        self.addCleanup(os.environ.pop, "ORQ_ALERT_FILE", None)
        inst = dg.DagsterInstance.ephemeral()
        r = self.defs.resolve_job_def("refresh_year").execute_in_process(partition_key="2024", instance=inst, raise_on_error=False)
        self.assertFalse(r.success)
        event = [e for e in r.all_events if e.event_type_value == "PIPELINE_FAILURE"][0]
        ctx = dg.build_run_status_sensor_context(sensor_name="alert_on_failure", dagster_event=event, dagster_instance=inst,
                                                 dagster_run=inst.get_run_by_id(r.run_id)).for_run_failure()
        self.defs.get_sensor_def("alert_on_failure")(ctx)
        alert = json.loads(alert_file.read_text(encoding="utf-8").splitlines()[0])
        self.assertEqual((alert["job"], alert["step"], alert["partition"], alert["error_type"]), ("refresh_year", "bronze_indicators", "2024", "SourceUnavailable"))
        self.assertIn("dolar", alert["message"])


class TestAlerts(unittest.TestCase):
    def test_an_alert_names_what_failed_and_carries_no_data(self):
        a = alerts.build_alert(run_id="r1", job_name="refresh_year", step_key="bronze_indicators", partition="2024", error_type="SourceUnavailable",
                               message="the source did not answer for dolar in 2024\n" + "x" * 1000)
        self.assertEqual({a["job"], a["step"], a["partition"], a["error_type"]}, {"refresh_year", "bronze_indicators", "2024", "SourceUnavailable"})
        self.assertLessEqual(len(a["message"]), 300)
        self.assertNotIn("\n", a["message"])

    def test_alerts_are_written_to_a_file_and_posted_when_a_webhook_is_set(self):
        with tempfile.TemporaryDirectory() as d:
            path, posted = Path(d) / "a" / "alerts.jsonl", []
            a = alerts.build_alert(run_id="r1", job_name="j", step_key="s", partition="2024", error_type="E", message="m")
            alerts.deliver(a, path=path, webhook=None, poster=lambda u, p: posted.append((u, p)))
            self.assertEqual(posted, [])
            alerts.deliver(a, path=path, webhook="http://hook.example", poster=lambda u, p: posted.append((u, p)))
            self.assertEqual(len(posted), 1)
            self.assertEqual(len(path.read_text(encoding="utf-8").splitlines()), 2)

    def test_a_broken_webhook_never_hides_the_original_failure(self):
        with tempfile.TemporaryDirectory() as d:
            def boom(u, p):
                raise OSError("webhook down")
            alerts.deliver(alerts.build_alert(run_id="r", job_name="j", step_key="s", partition=None, error_type="E", message="m"),
                           path=Path(d) / "a.jsonl", webhook="http://x", poster=boom)
            self.assertTrue((Path(d) / "a.jsonl").exists())


if __name__ == "__main__":
    unittest.main()
