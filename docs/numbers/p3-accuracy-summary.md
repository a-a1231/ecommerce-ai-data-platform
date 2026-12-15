# P3 Task 4: accuracy of the generated table descriptions

**Decision: keep prompt v1 as the default.** v2 with the glossary did not beat it (below). The
real fix for the cryptic columns is a source data dictionary, not a better prompt.

## Setup

- Labels: the `final_*` columns of `review/metadata_review.csv` (269 rows: 21 table rows, 248
  column rows), reviewed by akshay. 17 rows were corrected, 252 approved as drafted.
- Scorer: `scripts/score_enrichment.py`. business_area and pii (yes/no and kind) are exact matches.
  A description is correct if it equals the approved text; otherwise a judge (Amazon Nova Pro,
  temperature 0, `--judge-model`) says whether the draft means the same. The judge prompt calls a
  draft "different" when it states data facts (a current value, a count, "all empty", "constant")
  that the approved text does not. "Strict" counts only identical texts.
- Round 1: the v1 drafts the reviewer saw (the `draft_*` columns of the sheet).
- Round 2: prompt v2 plus the generic glossary (`config/metadata/glossary.json`), Nova Pro, all 21
  tables, `--force`, written to `s3://edp-beta-silver-496744632397/_metadata/eval/round_2/`. The
  catalog, the review sheet, the review table and the real drafts folder were checked and not
  touched.
- Per-row results: `p3-accuracy-round_1.csv`, `p3-accuracy-round_2.csv` (and `.md` summaries).

## Result

| | Round 1 (v1) | Round 2 (v2 + glossary) |
|---|---|---|
| business_area (21 table rows) | 21/21 = 100% | 20/21 = 95.2% |
| pii yes/no and pii_kind (248 column rows) | 247/248 = 99.6% | 247/248 = 99.6% |
| description, judged (269 rows) | 254/269 = **94.4%** | 221/269 = **82.2%** |
| description, strict (identical text) | 253/269 = 94.1% | 102/269 = 37.9% |
| the 17 corrected rows, description right | 2/17 | 1/17 |
| drafts that wrote "Meaning unclear" | n/a | 0 of 21 |
| judge calls | 16 | 167 (+2 repeats) |

Row by row, round 1 to round 2: description 1 fixed and 34 broken (19 Gold, 15 Silver);
business_area 1 broken (`order_revenue`); pii 1 fixed (`dim_customer.customer_key`) and 1 broken
(`fact_returns.customer_key`).

The 17 corrected rows are 16 whose description the reviewer rewrote and `dim_customer.customer_key`,
whose pii was corrected. Of the 16 rewritten descriptions, round 1 got 1 right (`cust_src_cd`, a
judged "same") and round 2 got 1 right (`total_refunded`). The `customer_key` row is the 17th.

## Read the numbers with this in mind

**Round 1 is anchored.** The labels were made by reviewing the round 1 drafts, and 252 of 269 were
approved as written, so round 1 agrees with its own labels by construction (253 identical). Round 2
writes new wording and is judged against those texts, so 94% against 82% overstates the drop and
the strict score means nothing for round 2. The fair signal is the 17 corrected rows, where v2 did
not help (1 of 16 rewritten descriptions right in both rounds).

## Finding

- **v2 dropped dbt details.** Many of the 34 broken rows are round 2 drafts that leave out detail
  the approved text has (for example "excludes test order lines", "only products not in
  `dim_product`"). The judge's reasons say so. We did not isolate why v2 writes shorter drafts.
- **v2 ignored its own rules.** Rule 1 (no current statistics as facts) still produced "always set
  to 1" (`prod_flg_2`), "always 'beta'" (`dq_history.stage`) and "always empty"
  (`products._dq_reason`). Rule 2 ("Meaning unclear: ...") was never used: 0 of 21 drafts. The model
  wrote a vague guess instead ("Flag indicating a specific customer attribute or status").
- **A glossary cannot give business meanings.** It holds generic word parts (`flg` is flag, `cd` is
  code), and by design nothing about any one column, so `cust_flg_2` stays "a flag". What a
  column means (a marketing opt-in, a gift flag, a promo code) exists only in the source system.
- **The real fix is a source data dictionary:** the meaning of each source column, written by
  whoever owns the source, fed to the model as a fact. Until then the reviewer corrects the cryptic
  columns, which is what the review sheet is for.

## Cost

About **$0.14** for the task: the round 2 enrich run $0.0804 (21 tables, 52.0k tokens in, 12.1k
out, 93 s), scoring round 2 $0.0501 (169 judge calls), re-scoring round 1 with Nova Pro $0.0050,
Nova Lite scoring of round 1 under $0.001. A first scoring attempt of round 2 crashed on a Bedrock
error part-way and is not priced; the judge now retries throttling and marks a failing row as a
judge error instead of stopping.

## Reproduce

```bash
.venv/bin/python scripts/score_enrichment.py --round 1                  # the sheet's drafts
# enrich job (beta), then:
#   --prompt_version v2 --out_prefix _metadata/eval/round_2/ --force true
.venv/bin/python scripts/score_enrichment.py --round 2                  # Nova Pro judge
```
