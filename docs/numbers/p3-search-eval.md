# Table search quality (Day 10, Task 7)

41 questions against the 21 table profiles. A question is answered when any of its right tables is in the top k. `vector` = cosine on amazon.titan-embed-text-v2:0 vectors; `bm25` = keyword baseline on the profile text.

| ranker | questions | n | recall@1 | recall@5 | MRR |
|---|---|---:|---:|---:|---:|
| vector | overall | 41 | 0.78 | 0.98 | 0.862 |
| vector | easy | 17 | 0.82 | 0.94 | 0.873 |
| vector | hard | 24 | 0.75 | 1.00 | 0.854 |
| bm25 | overall | 41 | 0.56 | 0.76 | 0.654 |
| bm25 | easy | 17 | 0.71 | 0.94 | 0.812 |
| bm25 | hard | 24 | 0.46 | 0.62 | 0.541 |

Questions the vector search misses in the top 5: 1
- q13 (easy): How much discount did we give on each product sold? -> right edp_beta_silver.order_items;edp_beta_gold.fact_order_items; best right rank 6

## Check against the OpenSearch app

Before scoring, the vector ranker was run on the four questions saved in `p3-search-app.md`
(cosine = 2 * score - 1). The three answerable ones (refund amounts, order cancelled, daily
revenue) gave the same top 5 order and cosines within 0.0001 of OpenSearch: same vectors, so no
stale index. The weather question differs: every table scores about the same (cosine about 0.08)
and Lucene HNSW is approximate on near-ties, so OpenSearch left out `silver.orders`, which exact
cosine ranks first. So the exact-cosine scores here equal the app's for answerable questions and
are an upper bound at most.
