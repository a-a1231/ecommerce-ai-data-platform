# P4 recovery: how fast a failed Silver load comes back (12 Dec 2026, beta)

The same transient failure, injected twice on `edp-beta-silver-load` (table `orders`): the Glue run is stopped about 40 s after it starts (the stand-in for lost capacity). All times UTC, read from Step Functions, Glue and the classifier Lambda log.

## (A) Automated: started through `edp-beta-glue-run`, no human

| Time | What |
|---|---|
| 23:43:03 | execution starts, Glue run starts |
| 23:43:46 | stop requested (the injection) |
| **23:44:04** | **Glue marks the run STOPPED: the failure** |
| 23:44:08 | the machine sees it, classifier says transient (`stopped`), retries left 3, wait 128 s |
| 23:46:17 | wait over, Glue run starts again |
| 23:48:59 | Glue run SUCCEEDED |
| **23:49:18** | **execution SUCCEEDED: green** |

**Failure → green: 5 min 14 s, no human.** Of that: 4 s to notice, 128 s deliberate wait (2 min + jitter), 2 min 42 s the rerun itself, 19 s for Step Functions to see the Glue result. No email (the run belongs to the machine).

## (B) By hand: Glue job started directly, restarted by a person

| Time | What |
|---|---|
| 23:49:51 | `aws glue start-job-run` (not through the machine) |
| 23:50:35 | stop requested |
| **23:51:03** | **Glue marks the run STOPPED: the failure** |
| 23:51:39 | the Glue-failed rule invokes the classifier Lambda (36 s after the failure: EventBridge delay) |
| **≈23:51:46** | **`[HIGH]` message published to SNS: the email** (the Lambda finished at 23:51:46) |
| **23:54:59** | **on-call runs `scripts/restart.sh beta silver-load orders`** (from the runbook) |
| 23:57:58 | Glue run SUCCEEDED |
| **23:58:52** | **execution SUCCEEDED: green** |

| Interval | Time |
|---|---|
| failure → email | 43 s |
| email → restart | 3 min 13 s (here: someone already waiting for the email; the part a person adds) |
| restart → green | 3 min 53 s |
| **failure → green** | **7 min 49 s** |

The email time is when SNS got the message; mail delivery after that was not measured.

## Real world

| | By hand (today, before P4) | Automated (P4) |
|---|---|---|
| Failure | 02:00 | 02:00 |
| Noticed | ~09:00, when on-call reads email | 02:00, by the state machine (4 s) |
| Back to green | ~09:00 + the fix + a rerun | ~02:05 (5 min 14 s measured) |
| **Failure → green** | **~7 h + fix time** | **~5 min, no human** |

The 7 h is an estimate (nobody is awake at 02:00 to read email), not a measurement. The B run above is the best case for a person: waiting for the email and running one command. A transient failure that retries by itself never needs the person at all; only permanent failures email, and those need a fix either way. For them the runbook (`docs/runbooks.md`) and `scripts/restart.sh` cut the time after the fix to one command and about 4 minutes.

## What the test found
- A stopped Glue run has state `STOPPED`, which the Glue-failed rule did not match (it listed `FAILED` and `TIMEOUT`), so a run stopped outside the state machine sent no email. The rule now includes `STOPPED`.
- Glue sends the stopped event twice (the rule triggered twice per run); one `[HIGH]` message was published for the direct run.
