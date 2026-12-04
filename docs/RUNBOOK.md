# Runbook

An alert names the job, the step, the partition (year) and the root cause. Start there. Run logs (behind the orchestrator's login) hold the detail; alerts never carry data.

## `SourceUnavailable` (step `bronze_indicators`)

**Meaning.** The source did not answer for one or more indicators after the transport's retries *and* three step retries. Everything else for that year **is landed**; the warehouse was **not** rebuilt.
**Check.** Is `mindicador.cl` up? Look at the run's `per_indicator` metadata: which indicators failed, with what detail (`HTTP 5xx`, timeout, gave up after N attempts).
**Do.** Wait and relaunch the same partition: `refresh_year` for that year. It is idempotent: only the missing indicators are fetched (`new: n, unchanged: the rest`). If the outage is long, tell the data consumers the warehouse is as of the last good run. **Owner:** data engineer on duty.

## `Failure: payload failed validation ... quarantined, not retried`

**Meaning.** The source changed the *shape* of a payload (a field renamed or retyped). The raw response is in `data/bronze/_quarantine/` with the reasons; it did not reach silver.
**Do.** Do not retry. Read the quarantine file, adjust `validate_payload` and the staging schema if the change is legitimate, add a fixture, re-run. **Owner:** engineer who owns the source integration; inform consumers if values are missing.

## `Failure: dbt build failed`

**Meaning.** A model or a data test failed; the run's metadata has the tail of the dbt output. Nothing downstream was built.
**Do.** Find the failing test (`unique_combination`, `value_within`, the calendar tests). A failing range test usually means bad source data (look at `silver_rejected_values`); a failing uniqueness test means a modelling change. Fix, then relaunch: landing is `unchanged`, only dbt runs again.

## Blocking check failed: `freshness`

**Meaning.** An indicator's latest observation is older than its allowance (`FRESHNESS_DAYS`): the data stopped arriving, although nothing "failed".
**Check.** `stale` metadata lists indicator, last date, allowed days, age. Is the source late (holiday, publication delay) or broken? Compare with the indicator's publication calendar.
**Do.** If the source is late for a legitimate reason, wait; if it is broken, treat as a source outage. A stale **monthly** series is only a warning (CPI, Imacec and unemployment publish with a lag). **Owner:** data engineer; consumers are told the series is stale.

## Blocking check failed: `reconciliation`

**Meaning.** Raw points in the latest bronze files ≠ silver + rejected: rows were lost or created between layers. Treat as **data integrity**.
**Do.** Stop consumers from using the affected tables, compare per indicator (`raw_points` vs counts), look for a model change or manual edit of the warehouse, rebuild from bronze (`dbt build` is deterministic). Document the cause.

## Routine

| Task | How |
|------|-----|
| Load history | UI: *Assets → bronze_indicators → Launch a backfill* (all years), then materialize `warehouse` |
| Re-run a year | UI or `dagster job execute -j refresh_year --config` with the partition (idempotent) |
| Add a new year | Partitions extend to next year automatically (`YEARS`); add fixtures if testing offline |
| Silence nothing | There is no "mute": fix the cause or change the threshold in code through a reviewed commit |
