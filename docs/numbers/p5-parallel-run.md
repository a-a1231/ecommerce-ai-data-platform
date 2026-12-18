# P5 parallel run: live funnel against batch funnel

`scripts/funnel_reconcile.py`. Stream = latest `day_device` row per New York day and device in `funnel_metrics` (read_committed). Batch = Gold `agg_daily_funnel_by_device` (closed day) or Bronze up to the stream row's window_end (PARTIAL day). PASS = within 0.5%. One section per day; a rerun replaces its section.

## New York day 2026-10-05 (beta): CLOSED

- mobile: latest stream row ends 2026-10-06T04:00:00Z
- web: latest stream row ends 2026-10-06T04:00:00Z

| device | stage | stream | batch | diff | diff % | result | cause |
|---|---|---|---|---|---|---|---|
| mobile | view | 37 | 37 | +0 | +0.00% | PASS | - |
| mobile | add_cart | 9 | 9 | +0 | +0.00% | PASS | - |
| mobile | checkout | 2 | 2 | +0 | +0.00% | PASS | - |
| mobile | order | 2 | 2 | +0 | +0.00% | PASS | - |
| web | view | 31 | 31 | +0 | +0.00% | PASS | - |
| web | add_cart | 7 | 7 | +0 | +0.00% | PASS | - |
| web | checkout | 2 | 2 | +0 | +0.00% | PASS | - |
| web | order | 0 | 0 | +0 | +0.00% | PASS | - |

Bronze rows of this day: 91 (90 distinct event ids; 1 duplicate rows); 12 within 2 minutes of New York midnight; 0 arrived after the watermark.

## New York day 2026-10-06 (beta): PARTIAL

- mobile: latest stream row ends 2026-10-06T04:17:00Z
- web: latest stream row ends 2026-10-06T04:17:00Z

PARTIAL: the daily window has not closed, so the batch side is Bronze counted only up to that window_end.

| device | stage | stream | batch | diff | diff % | result | cause |
|---|---|---|---|---|---|---|---|
| mobile | view | 29 | 29 | +0 | +0.00% | PASS | - |
| mobile | add_cart | 7 | 7 | +0 | +0.00% | PASS | - |
| mobile | checkout | 5 | 5 | +0 | +0.00% | PASS | - |
| mobile | order | 3 | 3 | +0 | +0.00% | PASS | - |
| web | view | 25 | 25 | +0 | +0.00% | PASS | - |
| web | add_cart | 8 | 8 | +0 | +0.00% | PASS | - |
| web | checkout | 5 | 5 | +0 | +0.00% | PASS | - |
| web | order | 5 | 5 | +0 | +0.00% | PASS | - |

Bronze rows of this day: 108 (108 distinct event ids; 0 duplicate rows); 8 within 2 minutes of New York midnight; 0 arrived after the watermark.

## New York day 2026-12-18 (beta): PARTIAL

- mobile: latest stream row ends 2026-12-18T22:22:00Z
- web: latest stream row ends 2026-12-18T22:22:00Z

PARTIAL: the daily window has not closed, so the batch side is Bronze counted only up to that window_end.

| device | stage | stream | batch | diff | diff % | result | cause |
|---|---|---|---|---|---|---|---|
| mobile | view | 158 | 158 | +0 | +0.00% | PASS | - |
| mobile | add_cart | 45 | 46 | -1 | -2.17% | FAIL | 3 session(s) whose add_cart event(s) (3 event(s)) arrived after the watermark; +2 not explained by lateness |
| mobile | checkout | 18 | 18 | +0 | +0.00% | PASS | - |
| mobile | order | 5 | 5 | +0 | +0.00% | PASS | - |
| web | view | 125 | 128 | -3 | -2.34% | FAIL | 5 session(s) whose view event(s) (5 event(s)) arrived after the watermark; +2 not explained by lateness |
| web | add_cart | 25 | 25 | +0 | +0.00% | PASS | - |
| web | checkout | 20 | 20 | +0 | +0.00% | PASS | - |
| web | order | 9 | 10 | -1 | -10.00% | FAIL | 1 session(s) whose order event(s) (1 event(s)) arrived after the watermark |

Bronze rows of this day: 501 (501 distinct event ids; 0 duplicate rows); 0 within 2 minutes of New York midnight; 12 arrived after the watermark.
