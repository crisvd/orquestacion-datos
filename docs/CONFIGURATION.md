# Configuration

| Setting | Where | Default | Effect |
|---------|-------|---------|--------|
| `LAKEHOUSE_PATH` | environment | `../lakehouse-chile` | Checkout of the lakehouse project that is orchestrated |
| `Lakehouse.data_dir` | resource | `data` | Folder with `bronze/` and `warehouse.duckdb` |
| `Lakehouse.source` | resource | `fixtures` | `fixtures` (committed snapshot) or `http` (live API) |
| `retry_delay`, `max_retries` | `build_definitions(...)` | 30 s, 3 | Step retry policy: exponential backoff with jitter; tests use 0.01 s |
| `FRESHNESS_DAYS` | `orquestacion/assets.py` | per indicator (UF 0; UTM 31; USD, EUR, copper, policy rate 5; CPI 75; Imacec and unemployment 110) | Allowed age of the latest observation. Daily series: a long weekend plus a day; monthly series: their publication lag |
| `DAILY` | `orquestacion/assets.py` | uf, dolar, euro, libra_cobre, tpm | A stale daily series is an ERROR; a stale monthly one a WARN |
| `YEARS` | `orquestacion/assets.py` | 2019 to next year | The partitions |
| Schedule | `orquestacion/definitions.py` | `0 7 * * *`, `America/Santiago` | When the daily refresh runs |
| `ORQ_ALERT_FILE` | environment | `alerts/alerts.jsonl` | Where alerts are appended |
| `ALERT_WEBHOOK_URL` | environment | none | Optional Slack/Teams/Discord-compatible incoming webhook (`{"text": ...}`); a failing webhook never hides the original failure |
| `DAGSTER_HOME` | environment | temp | Where the Dagster UI keeps runs and schedule state between sessions |

## Running with the UI

```bash
export DAGSTER_HOME=$PWD/.dagster && mkdir -p $DAGSTER_HOME
dagster dev -m orquestacion.definitions        # http://127.0.0.1:3000
```

Turn on the `daily_refresh` schedule and the `alert_on_failure` sensor in the *Automation* page. For the live API set `Lakehouse(source="http")` in `definitions.py` (or run configuration).

## Tuning notes

- Raising `max_retries` or `retry_delay` makes outages last longer before alerting; see the retry-layering note in `docs/DECISIONS.md` for the worst-case request count.
- Tightening a `FRESHNESS_DAYS` entry makes the check fire on ordinary publication delays: set it from the observed history, not from the ideal.
