# What Companies Ask, Require and Need to Understand

| Question | Answer | Honest gap |
|----------|--------|------------|
| What if a job runs twice? | Nothing changes: landing is keyed by content hash and dbt is deterministic (tested) | |
| What if it fails halfway? | Everything that could land is landed; the warehouse is not rebuilt on partial data; the rerun does only the missing work | Not tested under a real executor that kills processes |
| How do we load history? | Backfill of year partitions (8 years reproduce the lakehouse numbers exactly) | Daemon-driven backfill throttling not demonstrated |
| How do you handle late or revised data? | Revisions are kept in bronze and flow to the warehouse and a revisions table; January also refreshes the closing year | |
| How do we know when something is wrong? | A failed run (landing, dbt or a blocking check) raises an alert with step, partition and root cause | The channel is a file and an optional webhook, not paging |
| What about "the data just stopped"? | A freshness check per indicator fails the run | Allowances are set from the publication pattern; they need tuning |
| What do retries do to the source? | Backoff, jitter, `Retry-After`, no retry on 4xx; worst case 20 requests per indicator per run, stated | Rate-limited commercial APIs would need smaller budgets |
| Is it observable? | Dagster UI: lineage, partitions, run history, metadata (statuses, attempts, dbt counts) | No metrics export or dashboards |
| What does it cost? | $0 locally. A hosted Dagster or Airflow adds cost; the concepts are portable, the syntax is not | Not run in the cloud |
| Why not Airflow? | Not supported natively on Windows and heavier here; the asset model of Dagster fits; the operational concepts transfer | I have not used Airflow in this project |
| Who is on call, and what do they do? | `docs/RUNBOOK.md` per alert | No on-call rota is implied |
