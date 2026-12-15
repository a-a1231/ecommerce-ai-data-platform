# Enrichment accuracy, round 1

269 labelled rows (final_* of review/metadata_review.csv).

| Score | Result |
|---|---|
| business_area (table rows, exact) | 21/21 = 100.0% |
| pii yes/no and pii_kind (column rows, exact) | 247/248 = 99.6% |
| pii yes/no only (for information) | 247/248 = 99.6% |
| description (identical, or the judge says same meaning) | 258/269 = 95.9% |

Descriptions by method: {'identical': 253, 'judge': 16}.
Judge: amazon.nova-lite-v1:0, 16 calls, 2607 input and 539 output tokens, about $0.000286.
