# Decisions and findings

## Decisions

| Decision | Why |
|----------|-----|
| **Dagster (assets) over Airflow** | Airflow is not supported natively on Windows and needs a heavy Docker stack; Dagster runs from pip, models data as assets with partitions, checks and lineage, and is testable in process. The operational concepts are the same |
| **Partition by year, not by indicator × year** | A year is the unit the source serves (`/api/{indicator}/{year}`) and the unit that gets revised. One partition lands all nine indicators and reports per-indicator results |
| **The warehouse is *not* partitioned** | dbt rebuilds the whole warehouse deterministically; pretending each year has its own warehouse would be false. A job may mix a partitioned and an unpartitioned asset (verified) |
| **Land everything possible, then fail** | One indicator's outage must not cost the others their data; landing is idempotent so the retry only does the missing work |
| **Retry policy: 3 retries, exponential backoff, jitter, 30 s base** | Outages clear in minutes; jitter avoids synchronised retries |
| **No retry for quarantine or a dbt failure** | Deterministic failures: a retry changes nothing but delays the alert (`allow_retries=False`) |
| **Blocking checks with ERROR severity** | They fail the run, which is the only thing that triggers the failure sensor |
| **WARN severity for stale *monthly* series** | CPI, Imacec and unemployment publish with a lag of 1–2 months; calling that an error would train people to ignore the check |
| **`run_key` per partition and day** | The schedule cannot launch the same work twice |
| **January refreshes the previous year too** | The source revises the closing year's last values after it ends |
| **Alert = what failed, where, root cause; no data** | The data may be personal or confidential; the run logs, behind a login, hold the evidence |
| **Injectable resource (`Lakehouse`)** | Source, clock and dbt can be replaced in tests, which is what makes each fault reproducible |
| **Import the lakehouse project, do not copy it** | One implementation of landing and dbt; this repository only orchestrates |

## Retry layering (worst case, stated rather than hidden)

`HttpTransport` makes up to 5 attempts per request (4 retries) with backoff; the Dagster step retries up to 3 more times (4 attempts) with backoff; so one persistently failing indicator can cost up to 20 requests per run if both layers are exhausted. For a free public API this is bounded and polite (growing waits, `Retry-After` honoured), but it is the number to look at before pointing the pipeline at a service with rate limits that bite.

## Findings

1. **A green run with a red check.** With non-blocking checks, a failing freshness check left the run successful, so the failure sensor never fired: nobody would have been told. Blocking checks fix it.
2. **My first alert said `RetryRequestedFromPolicy` with no step.** That is the retry wrapper, not the cause. The sensor now takes the failing step event and walks to the root cause (`SourceUnavailable`), and a test pins it.
3. **`from __future__ import annotations` breaks Dagster asset signatures:** the context annotation becomes a string and Dagster rejects `dg.AssetExecutionContext`. Removed in those modules.
4. **A test clock produced a real failure in another layer.** Landing data "from the future" relative to the test clock tripped the lakehouse's own `assert_no_values_far_in_the_future` test: a good sign that the layers are wired together, and a reminder that time is an input to test.
5. **The freshness check is a true positive on partial data.** Landing only 2024 and looking from 2026 is stale; that is the design, not a bug (and the test uses a controlled clock).
6. **The test suite was slow (7.7 minutes) because every partition run starts dbt (~8 s).** Backfill steps now land only (`land_only`), and the whole job runs for the last partition: 2 minutes.
7. **Deprecation:** `define_asset_job(partitions_def=...)` is redundant in this Dagster version (partitioning is inferred); removed.

## Not done

Dagster daemon running for days (missed-tick behaviour, real backfill throttling); a multi-process or Kubernetes executor; secrets management for a real source; alert routing to paging; SLAs expressed as Dagster freshness policies in the UI (the check implements the idea); incremental dbt models.
