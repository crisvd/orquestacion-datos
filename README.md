# orquestacion-datos — Orchestrating the lakehouse with Dagster: partitions, backfills, retries that know what they can fix, idempotent reruns, checks and alerts

![CI](https://github.com/crisvd/orquestacion-datos/actions/workflows/ci.yml/badge.svg)
![Dagster](https://img.shields.io/badge/dagster-1.13-blue)
![Cost](https://img.shields.io/badge/runs%20at-%240-green)

🇪🇸 Resumen en español: [README.es.md](README.es.md)

> Part 2 of 3. Part 1: [lakehouse-chile](https://github.com/crisvd/lakehouse-chile) (the pipeline being orchestrated). Part 3: [calidad-datos-contratos](https://github.com/crisvd/calidad-datos-contratos).

## The problem

Anyone can write a script that runs on a schedule. The questions that separate a pipeline from a script are: *what happens if it runs twice? if it dies halfway? if one source is down and the others are fine? if the source corrects last month's numbers? how do I load three years of history? who finds out when it breaks, and what do they get told?* This project answers them with tests that inject each failure.

```text
 daily_refresh (07:00 America/Santiago)  ──►  refresh_year[partition = current year]  (+ the previous year during the first 10 days of January)
                                                │
      bronze_indicators [partitioned by year] ──┤  lands every indicator for that year (idempotent; keeps what it can; retries source outages)
                                                ▼
      warehouse [dbt build]  ──►  checks (blocking):  freshness · reconciliation
                                                │
      any failed run ──► alert_on_failure sensor ──► alerts.jsonl (+ optional webhook): step, partition, root cause, no data
```

## What the tests prove (each is a fault injected into the real job, running the real dbt project)

| Situation | Behaviour | Test |
|-----------|-----------|------|
| **Run the same partition twice** | Second run lands nothing (`unchanged`) and the warehouse is byte-identical | `test_rerunning_a_partition_is_idempotent` |
| **Source outage that clears** (2 failures, then fine) | Retried with exponential backoff and jitter; ends in **one** landing, no duplicates; the attempt number is recorded | `test_a_transient_outage...` |
| **Source outage that does not clear** | One indicator fails after 4 attempts; the other **eight are landed anyway**; the warehouse is **not rebuilt on half-landed data**; once the source is back the rerun does *only the missing work* (`new: 1, unchanged: 8`) | `test_a_permanent_outage...` |
| **The source changes its payload shape** | Quarantined and **not retried** (a retry fails the same way); the rest lands; a person is alerted | `test_a_payload_that_changed_shape...` |
| **A dbt test fails** | Not retried; the next run after the fix does not repeat the landing | `test_a_failing_dbt_build...` |
| **The worker dies between landing and building** | Nothing inconsistent: the recovery run finds bronze `unchanged` and builds, with no duplicate files | `test_a_crash_after_landing...` |
| **The source revises a past value** | Bronze keeps both versions, the warehouse takes the new value, the revision is listed | `test_a_revised_value...` |
| **The data stops arriving** | The **freshness** check fails *the run* (blocking), so it alerts; the same data is "fresh" a day later and "stale" 8 weeks later | `test_freshness_fails_the_run...` |
| **A backfill of 8 years** | Reproduces the lakehouse project's number exactly (11,179 observations) and reconciles with the raw files | `test_the_full_backfill...` |
| **Rows disappear from silver** | The reconciliation check notices | `test_reconciliation_notices...` |
| **Schedule** | Cron `0 7 * * *` in Chilean time; January also refreshes the closing year; `run_key` makes the schedule itself idempotent | `TestSchedule` |
| **Alerting** | A failed run produces an alert with job, step, partition and **root cause** (`SourceUnavailable`, not the retry wrapper), never the data; a broken webhook never hides the original failure | `TestFailureSensor`, `TestAlerts` |

## Design choices worth defending

- **Retry only what a retry can fix.** Source outages: yes (backoff, bounded). A payload whose shape changed or a failing data test: no, because the second attempt fails identically and only delays the alert.
- **Two layers of retry, deliberately bounded.** The transport retries within a call (seconds); the orchestrator retries the step (minutes). Worst case is 5 × 4 = 20 requests per indicator per run, with growing waits: documented in `docs/DECISIONS.md`, not hidden.
- **Land what you can, then fail.** One bad indicator must not cost the other eight their data; idempotency makes the retry cheap.
- **Checks are *blocking*.** A failed check with `ERROR` severity fails the run, which is what triggers the alert. With non-blocking checks the run is "green" while a check is red, and nobody is told (I saw this happen before changing it).
- **Freshness is separate from completeness.** The lakehouse's completeness mart cannot see data that stopped arriving *at the end*; this check can.
- **Schedules are idempotent by key**, and the January rule exists because the source revises the closing year after it ends.

## Run it (free, local)

```bash
python -m venv .venv && .venv/bin/pip install -r requirements.txt        # Windows: .venv\Scripts\pip
# needs a checkout of lakehouse-chile next to this folder (or LAKEHOUSE_PATH)
python -m unittest discover -s tests                                      # 19 tests, ~2 minutes (each dbt build starts in ~8 s)
dagster definitions validate -m orquestacion.definitions
DAGSTER_HOME=$PWD/.dagster dagster dev -m orquestacion.definitions        # UI at http://127.0.0.1:3000 (assets, partitions, schedule, backfills)
```

In the UI: *Assets → bronze_indicators → Materialize → Launch a backfill* to load every year, then enable the `daily_refresh` schedule and the `alert_on_failure` sensor.

## Limits

- **The tests run the job in process.** The schedule and the sensor are *evaluated* in tests (their logic and output are checked), but I did not leave the Dagster daemon running over days, so behaviours that need it (missed ticks after a restart, backfill daemon throttling) are not demonstrated.
- **Dagster, not Airflow.** Airflow does not run natively on Windows and its Docker stack needs more memory than this machine had; Dagster's asset model also fits this problem. The concepts (idempotency, backfills, retries, SLAs) transfer; the syntax does not. I have not used Airflow here.
- **A single machine and ~11k rows**; the point is behaviour under failure, not throughput.
- The alert goes to a file and an optional webhook: no paging or on-call integration.

## Documentation

[Decisions and findings](docs/DECISIONS.md) · [Runbook](docs/RUNBOOK.md) · [Configuration](docs/CONFIGURATION.md) · [Risk matrix](docs/risk-matrix.md) · [What companies ask](docs/enterprise-qa.md) · [How AI was used](AI-USAGE.md)

## License

MIT
