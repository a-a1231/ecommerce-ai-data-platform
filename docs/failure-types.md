# Failure types

**Rule.** A failure is **transient** if the same run could succeed later without anyone changing anything.
It is **permanent** if a human must change code, data, config or access first.

Task 5's failure classifier uses this list: its patterns come from the "How to recognise it" column, and anything it does not match is treated as permanent (alert, no automatic retry).

| Failure | Class | Why | How to recognise it |
|---|---|---|---|
| Glue concurrent runs | transient | Another run of the same job is still going or just ended; the slot frees up by itself. | `ConcurrentRunsExceededException` from `StartJobRun` |
| AWS throttling | transient | The API call rate dropped below the limit a moment later; a retry with backoff works. | `ThrottlingException`, `Rate exceeded`, `TooManyRequestsException` |
| Lake Formation / Glue concurrent modification | transient | Two writers changed the same catalog object at once; the second one succeeds when retried. | `ConcurrentModificationException` |
| Late file | transient | The source is slow; the file shows up on its own. Transient only up to about 2 hours after the expected time, then alert (it has become someone's problem). | Expected landing file missing, freshness check over the SLA (`sla_minutes` in `config/sources/*.json`) |
| Timeout or lost capacity | transient | Spark or Glue lost workers or ran out of time on a busy moment; a rerun usually gets capacity. | Glue run state `TIMEOUT`, `STOPPED` (capacity taken away; the beta retry test stops a run on purpose) or `ERROR` with executor lost / container released messages; `execution_timeout` exceeded |
| Schema change / missing column | permanent | The source changed shape; code or config must be updated, a rerun reads the same file. | `AnalysisException: cannot resolve ...`, `Column ... not found`, renamed or new column in the landing file |
| Critical data quality failure | permanent | The data itself is wrong (for example a half-volume file, duplicate ids, empty keys); someone must fix or reload the data. | Critical rule failed in `_dq_results`; row count far below the usual volume |
| dbt test failure | permanent | A Gold model or its data breaks a test; the model or the data must change. | `dbt build` exit code 1, `Failure in test ...`, `FAIL` in `run_results.json` |
| AccessDenied | permanent | The role lacks a permission or a Lake Formation grant; a person must change access. | `AccessDeniedException`, `AccessDenied`, `Insufficient Lake Formation permission`; `PATH_NOT_FOUND` / `Path does not exist` for an `s3://` path that exists (a denied read looks like this) |
| ExpiredToken | permanent | The sign-in or session expired; a person must log in again (the retry would use the same dead token). | `ExpiredToken`, `ExpiredTokenException`, `The security token included in the request is expired` |
| No space left on device | permanent | Disk is full on the worker or the Airflow host; someone must free space or resize it. | `No space left on device` (`OSError: [Errno 28]`) |

## How retries use this list
`lambdas/classify_failure.py` holds the patterns and `tests/test_classify_failure.py` has one test per way of recognising a failure above. The state machine `edp-<stage>-glue-run` retries a transient failure at most 3 times, after 2, 4 and 8 minutes plus up to 15 s of jitter; a late file is rechecked every 15 minutes for 2 hours. A permanent or unmatched failure sends one `[HIGH]` message at once and is not retried. Retries live only in the state machine (Airflow's retries are 0 for the nightly Bronze and Silver loads).
