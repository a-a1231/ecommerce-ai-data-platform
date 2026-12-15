# Discovery time with and without table search (Day 10, Task 9)

41 questions (eval/search_questions.csv) against the 21 table profiles.

**With search:** read the ranked results top down until the first right table; rank from exact cosine on amazon.titan-embed-text-v2:0 vectors (the Task 7 ranker). **Without search:** browse the 21 tables in catalog order (database, then name: 14 Gold, then 7 Silver) and read each description until the first right table.

**Assumption, not measured: reading one table's description takes 30 s**, the same with and without search. Times below scale with it; the step counts do not.

The search time is measured: wall-clock of the Titan embedding call plus the ranking, per question (median 0.16 s, mean 0.16 s). It leaves out one OpenSearch round trip, because the domain was not running.

| | with search | without search |
|---|---:|---:|
| descriptions read, total | 59 | 384 |
| descriptions read, median | 1 | 10 |
| time, total | 29.6 min | 192.0 min |
| time, median per question | 30.2 s | 300.0 s |
| time, mean per question | 43.3 s | 281.0 s |

Search is faster for 38 of 41 questions.

Questions where browsing is as fast or faster:
- q30 (hard): with 1 step(s) / 30.1 s, without 1 / 30 s: How much did we sell each day?
- q36 (easy): with 1 step(s) / 30.2 s, without 1 / 30 s: Which product categories sell best day by day?
- q37 (hard): with 2 step(s) / 60.1 s, without 1 / 30 s: How many units and how much money did each type of product bring in per day?
