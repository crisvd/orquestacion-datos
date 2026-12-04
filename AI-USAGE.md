# How AI was used in this repository

This project was built in a pair-programming session with an AI assistant (Claude, Anthropic), working from the repository owner's goals; the commit history declares it with `Co-Authored-By` trailers.

**What the AI did:** proposed the design, wrote the assets, checks, schedule, sensor and alerting, wrote the fault-injection tests, ran them against the real lakehouse project and diagnosed what they exposed (a green run with a red check, an alert naming the retry wrapper instead of the cause, a 7.7-minute suite).

**What the owner did:** chose the project and scope (orchestration with backfills and idempotency on top of the lakehouse), the constraints (zero cost, local, public repository) and reviewed the results.

**How correctness is checked, independently of who wrote the code:** each failure mode is injected into the real job and the outcome asserted (idempotent rerun, retries, partial landing, quarantine, crash recovery, revisions, freshness, reconciliation, schedule, alerting). The README states what was not shown: the daemon running over time. If you are evaluating this repository, read `tests/test_orchestration.py` and `docs/DECISIONS.md`, and ask the owner why quarantine is not retried.
