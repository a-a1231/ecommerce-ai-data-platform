# Incidents

Real failures the project hit, newest first. One line each; full write-ups come later. Drills (failures injected on purpose) are marked.

| Date (2026) | Title | What happened | Fixed by |
|---|---|---|---|
| 19 Dec | [Drill: bad orders file](2026-12-19-drill-bad-orders-file.md) | Injected bad rows: stopped before the MERGE, but stayed in Bronze; negative amounts alone would have passed | drill; follow-ups open |
| 18 Dec | A semantic-layer sample returned 0 rows | A semantic-layer sample (`semantic/fact_returns.yaml`) filtered on refunds, and no refund is paid yet | #97 |
| 18 Dec | Alerts never arrived | The topic policy refused CloudWatch, and the email subscription had been dropped unconfirmed | #95 |
| 18 Dec | Public IPv4 charge on stopped RDS | Publicly accessible instances kept billed addresses while stopped | public access removed by hand; noted in #87 |
| 14 Dec | A Silver load wiped table descriptions | Iceberg rewrote the table in the Glue Catalog | #58 |
| 13 Dec | Airflow could not wait for Glue runs | The async client cannot read the laptop's sign-in session | #54 |
| 12 Dec | A stopped Glue run sent no alert | The rule did not match state STOPPED | #45 |
| 12 Dec | Deleted orders came back for about 6 hours | The Silver read window's upper bound left out the delete but read the insert | #41 |
| 12 Dec | Airflow AWS credentials expired | Keys copied into the container went stale; containers now read `~/.aws` | #38 |
| 10 Dec | Delete lost a same-time tie | Without `_seq`, an insert could beat the delete | #23 |
| 9 Dec | Iceberg `_file` column clash | Bronze's `_file` column collides with Iceberg's metadata column | #12 |
