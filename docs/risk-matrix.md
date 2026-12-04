# Risk matrix

Scale: L × S (1–5); scores are my judgement.

| # | Risk | L | S | Inherent | Control | Evidence | Residual |
|---|------|--:|--:|---------:|---------|----------|---------:|
| O1 | A rerun duplicates or corrupts data | 4 | 4 | 16 | Idempotent landing (content hash) and deterministic dbt | `test_rerunning_a_partition_is_idempotent` | 2 |
| O2 | One failing source blocks or loses the others | 3 | 4 | 12 | Land everything possible, then fail; rerun does only the missing work | `test_a_permanent_outage...` | 3 |
| O3 | The warehouse is rebuilt on half-landed data | 3 | 4 | 12 | Downstream does not run after a failed upstream | same test | 2 |
| O4 | Retrying hammers a free public API | 3 | 3 | 9 | Backoff with jitter, `Retry-After`, bounded layers (worst case 20 requests per indicator per run), no retry on deterministic failures | DECISIONS | 4 |
| O5 | A run is green while a check is red (nobody is told) | 4 | 4 | 16 | Blocking checks; failure sensor | `test_freshness_fails_the_run...`, `TestFailureSensor` | 3 |
| O6 | The data silently stops arriving | 4 | 4 | 16 | Freshness check per indicator | same | 4 |
| O7 | Alert fatigue (stale monthly series, long weekends) | 3 | 3 | 9 | Allowances per indicator; monthly stale is WARN | `FRESHNESS_DAYS` | 4 |
| O8 | Alerts leak data | 2 | 4 | 8 | Alerts carry job, step, partition and error type only; message truncated | `TestAlerts` | 1 |
| O9 | Alerting channel fails and hides the failure | 2 | 3 | 6 | A failing webhook is swallowed after the file write | `test_a_broken_webhook...` | 1 |
| O10 | Scheduler or sensor misbehave in ways in-process tests cannot show | 3 | 3 | 9 | **Not covered**: the daemon was not run over days | README limits | **9** |
| O11 | The source revises history and reports change | 3 | 3 | 9 | Revisions kept and flowed through | `test_a_revised_value...` | 2 |
| O12 | A schedule launches the same work twice | 2 | 3 | 6 | `run_key` per partition and day | `TestSchedule` | 1 |

**Launch conditions:** run the daemon for a representative period (O10); route alerts to an on-call channel.
