# Enrichment accuracy, round 2

269 labelled rows (final_* of review/metadata_review.csv).

| Score | Result |
|---|---|
| business_area (table rows, exact) | 20/21 = 95.2% |
| pii yes/no and pii_kind (column rows, exact) | 247/248 = 99.6% |
| pii yes/no only (for information) | 247/248 = 99.6% |
| description (identical, or the judge says same meaning) | 221/269 = 82.2% |
| description, strict (identical to the approved text only) | 102/269 = 37.9% |

Descriptions by method: {'identical': 102, 'judge': 167}.
Judge: amazon.nova-pro-v1:0, 169 calls, 38739 input and 5956 output tokens, about $0.050050.
