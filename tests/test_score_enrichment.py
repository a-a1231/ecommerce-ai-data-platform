"""scripts/score_enrichment.py: the three scores, the judge, round N's drafts and the output."""
from __future__ import annotations

import csv
import json
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, "scripts")
import score_enrichment as se  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
T = "edp_beta_silver.orders"


def sheet_row(column="", **kw):
    base = {
        "table": T, "column": column, "draft_description": "draft", "final_description": "draft",
        "draft_business_area": "" if column else "Orders",
        "final_business_area": "" if column else "Orders",
        "draft_pii": "no" if column else "", "final_pii": "no" if column else "",
        "draft_pii_kind": "", "final_pii_kind": "", "flag": "", "decision": "approve",
    }
    base.update(kw)
    return base


def verdict(same, calls=1, tin=100, tout=20, reason="ok"):
    return {"same": same, "reason": reason, "calls": calls, "input_tokens": tin,
            "output_tokens": tout}


def never(*_):
    raise AssertionError("the judge must not be asked")


# ---------- the scores ----------
def test_identical_descriptions_are_correct_without_asking_the_judge():
    rows = [sheet_row(), sheet_row("order_id")]
    results, summary = se.score(rows, se.sheet_drafts(rows), never)
    assert summary["description"] == (2, 2) and summary["judge_calls"] == 0
    assert {r["description_method"] for r in results} == {"identical"}
    assert summary["judge_cost_usd"] == 0


def test_a_different_description_goes_to_the_judge_with_both_texts():
    asked = []

    def fake(table, column, draft, final):
        asked.append((table, column, draft, final))
        return verdict(True, tin=1000, tout=100)

    rows = [sheet_row("status", draft_description="Order state.",
                      final_description="Current status of the order.", decision="fix")]
    results, summary = se.score(rows, se.sheet_drafts(rows), fake)
    assert asked == [(T, "status", "Order state.", "Current status of the order.")]
    assert (results[0]["description_correct"], results[0]["description_method"]) == ("yes", "judge")
    assert summary["description"] == (1, 1) and summary["judge_calls"] == 1
    assert summary["judge_model"] == "amazon.nova-pro-v1:0"  # the default
    assert summary["judge_cost_usd"] == pytest.approx(0.0008 + 0.00032)  # 1k in, 100 out, Pro


def test_a_judge_that_says_different_or_fails_counts_as_wrong():
    rows = [sheet_row("a", draft_description="x", final_description="y"),
            sheet_row("b", draft_description="x", final_description="y")]
    answers = iter([verdict(False, reason="different thing"), verdict(None, calls=2)])
    results, summary = se.score(rows, se.sheet_drafts(rows), lambda *a: next(answers))
    assert [r["description_correct"] for r in results] == ["no", "no"]
    assert [r["description_method"] for r in results] == ["judge", "judge-error"]
    assert summary["description"] == (0, 2) and summary["judge_calls"] == 3


def test_business_area_is_scored_on_table_rows_only_and_exactly():
    rows = [sheet_row(draft_business_area="Orders", final_business_area="Payments"),
            sheet_row("a"), sheet_row("b")]
    _, summary = se.score(rows, se.sheet_drafts(rows), never)
    assert summary["business_area"] == (0, 1)
    other = [sheet_row(), sheet_row("a")]
    assert se.score(other, se.sheet_drafts(other), never)[1]["business_area"] == (1, 1)


def test_pii_needs_both_the_flag_and_the_kind():
    rows = [
        sheet_row("ok_yes", draft_pii="yes", final_pii="yes", draft_pii_kind="email",
                  final_pii_kind="email"),
        sheet_row("wrong_kind", draft_pii="yes", final_pii="yes", draft_pii_kind="name",
                  final_pii_kind="email"),
        sheet_row("missed", draft_pii="no", final_pii="yes", final_pii_kind="customer_id"),
        sheet_row("ok_no"),
        sheet_row(),  # the table row: not part of the pii score
    ]
    results, summary = se.score(rows, se.sheet_drafts(rows), never)
    assert summary["pii"] == (2, 4)  # ok_yes and ok_no
    assert summary["pii_flag_only"] == (3, 4)  # wrong_kind has the right yes/no
    by = {r["column"]: r for r in results}
    assert by["wrong_kind"]["pii_flag_correct"] == "yes" and by["wrong_kind"]["pii_correct"] == "no"
    assert by[""]["pii_correct"] == "" and by["ok_no"]["business_area_correct"] == ""


# ---------- round N: drafts from S3 ----------
DRAFT = {
    "table": T, "table_description": "draft", "business_area": "Orders",
    "columns": [{"name": "order_id", "description": "draft", "pii": "no", "pii_kind": None}],
}


def test_round_drafts_map_the_json_files_to_rows():
    drafts = se.round_drafts([DRAFT])
    assert drafts[(T, "")] == {"description": "draft", "business_area": "Orders", "pii": "",
                               "pii_kind": ""}
    assert drafts[(T, "order_id")]["pii"] == "no" and drafts[(T, "order_id")]["pii_kind"] == ""


def test_a_row_without_a_draft_counts_as_wrong_everywhere():
    rows = [sheet_row(), sheet_row("order_id"), sheet_row("status")]
    results, summary = se.score(rows, se.round_drafts([DRAFT]), never)
    assert summary["description"] == (2, 3) and summary["pii"] == (1, 2)
    assert summary["business_area"] == (1, 1)
    missing = results[2]
    assert (missing["description_method"], missing["description_correct"],
            missing["pii_correct"]) == ("missing", "no", "no")
    nothing = se.score(rows, {}, never)[1]
    assert nothing["description"] == (0, 3) and nothing["business_area"] == (0, 1)


class FakeS3:
    def __init__(self, objects):
        self.objects = objects

    def get_paginator(self, name):
        return SimpleNamespace(paginate=lambda Bucket, Prefix: [{"Contents": [
            {"Key": k} for k in sorted(self.objects) if k.startswith(Prefix)]}])

    def get_object(self, Bucket, Key):  # noqa: N803
        return {"Body": SimpleNamespace(read=lambda: json.dumps(self.objects[Key]).encode())}


def test_round_n_reads_its_own_folder_and_not_the_rejects_or_other_rounds():
    s3 = FakeS3({
        "_metadata/eval/round_2/a.json": {"table": "a"},
        "_metadata/eval/round_2/rejected/b.json": {"table": "b"},
        "_metadata/eval/round_3/c.json": {"table": "c"},
        "_metadata/drafts/d.json": {"table": "d"},
    })
    assert [f["table"] for f in se.read_round(s3, "bucket", 2)] == ["a"]


# ---------- the judge ----------
class FakeBedrock:
    def __init__(self, *answers):
        self.answers, self.calls = list(answers), []

    def converse(self, modelId, messages, inferenceConfig):  # noqa: N803
        self.calls.append((modelId, messages[0]["content"][0]["text"], inferenceConfig))
        text = self.answers.pop(0)
        return {"output": {"message": {"content": [{"text": text}]}},
                "usage": {"inputTokens": 300, "outputTokens": 25}}


def test_the_judge_uses_the_model_it_is_given_at_temperature_zero_and_both_texts():
    bedrock = FakeBedrock('{"same_meaning": true, "reason": "same idea"}')
    got = se.judge(bedrock, "amazon.nova-lite-v1:0", T, "status", "Order state.", "Status.")
    assert got == {"same": True, "reason": "same idea", "calls": 1, "input_tokens": 300,
                   "output_tokens": 25}
    model, prompt, config = bedrock.calls[0]
    assert model == "amazon.nova-lite-v1:0" and config["temperature"] == 0
    assert "DRAFT (written by a model): Order state." in prompt
    assert "APPROVED (written by a person): Status." in prompt and "Column: status" in prompt


def test_the_default_judge_is_nova_pro_and_only_amazon_nova_models_may_judge():
    assert se.DEFAULT_JUDGE == "amazon.nova-pro-v1:0"
    assert sorted(se.JUDGE_PRICE_FILES) == ["amazon.nova-lite-v1:0", "amazon.nova-pro-v1:0"]
    for model, path in se.JUDGE_PRICE_FILES.items():
        assert json.loads(path.read_text())["model_id"] == model  # the price file is its own
    for other in ("anthropic.claude-3-haiku-20240307-v1:0", "amazon.titan-text-express-v1", ""):
        with pytest.raises(ValueError, match="cannot judge"):
            se.judge_price(other)


def test_a_summary_uses_the_price_of_the_judge_it_was_scored_with():
    rows = [sheet_row("a", draft_description="x", final_description="y")]
    lite = se.score(rows, se.sheet_drafts(rows), lambda *a: verdict(True, tin=1000, tout=100),
                    "amazon.nova-lite-v1:0")[1]
    pro = se.score(rows, se.sheet_drafts(rows), lambda *a: verdict(True, tin=1000, tout=100))[1]
    assert lite["judge_model"] == "amazon.nova-lite-v1:0" and pro["judge_model"] == se.DEFAULT_JUDGE
    assert lite["judge_cost_usd"] == pytest.approx(0.000084)
    assert pro["judge_cost_usd"] == pytest.approx(0.00112) and pro["judge_cost_usd"] > 10 * lite[
        "judge_cost_usd"]
    with pytest.raises(ValueError, match="cannot judge"):
        se.score(rows, se.sheet_drafts(rows), lambda *a: verdict(True), "some.other-model")


def test_the_command_takes_a_judge_model_and_refuses_an_unknown_one():
    text = (ROOT / "scripts/score_enrichment.py").read_text()
    assert 'parser.add_argument("--judge-model", default=DEFAULT_JUDGE' in text
    assert "choices=sorted(JUDGE_PRICE_FILES)" in text
    assert "judge(bedrock, args.judge_model" in text


class Throttled(Exception):
    def __init__(self, code="ThrottlingException"):
        super().__init__(code)
        self.response = {"Error": {"Code": code}}


class FlakyBedrock(FakeBedrock):
    """Fails with the given errors first, then answers."""

    def __init__(self, errors, *answers):
        super().__init__(*answers)
        self.errors = list(errors)

    def converse(self, **request):
        if self.errors:
            raise self.errors.pop(0)
        return super().converse(request["modelId"], request["messages"], request["inferenceConfig"])


def test_a_throttled_call_is_tried_again_after_a_wait():
    waits = []
    bedrock = FlakyBedrock([Throttled(), Throttled()], '{"same_meaning": true, "reason": "r"}')
    got = se.judge(bedrock, "m", T, "", "a", "b", sleep=waits.append)
    assert got["same"] is True and waits == [2, 4]


def test_a_call_that_keeps_failing_marks_the_row_and_does_not_stop_the_run():
    bedrock = FlakyBedrock([Throttled()] * 10)
    got = se.judge(bedrock, "m", T, "", "a", "b", sleep=lambda s: None)
    assert got["same"] is None and "ThrottlingException" in got["reason"] and got["calls"] == 0
    assert len(bedrock.errors) == 10 - se.CALL_TRIES
    other = FlakyBedrock([Throttled("AccessDeniedException")])
    got = se.judge(other, "m", T, "", "a", "b", sleep=lambda s: None)
    assert got["same"] is None and "AccessDeniedException" in got["reason"]  # not retried
    assert other.errors == []


def test_a_fenced_answer_is_accepted_and_a_bad_one_is_asked_again_once():
    fenced = FakeBedrock('```json\n{"same_meaning": false, "reason": "r"}\n```')
    assert se.judge(fenced, "m", T, "", "a", "b")["same"] is False
    retry = FakeBedrock("sure!", '{"same_meaning": true, "reason": "r"}')
    got = se.judge(retry, "m", T, "", "a", "b")
    assert got["same"] is True and got["calls"] == 2 and got["input_tokens"] == 600
    hopeless = FakeBedrock("no", '{"same_meaning": "maybe"}')
    got = se.judge(hopeless, "m", T, "", "a", "b")
    assert got["same"] is None and got["calls"] == 2 and "unusable" in got["reason"]


def test_the_judge_prompt_calls_a_draft_with_extra_data_facts_different():
    prompt = se.JUDGE_PROMPT
    assert "Answer false too when the DRAFT states facts about the data" in prompt
    for example in ("a current value", "a count", '"all empty"', '"constant"', "a percentage"):
        assert example in prompt, example
    assert "that the APPROVED text does not state" in prompt
    filled = prompt.format(table=T, column="c", draft="d", final="f")
    assert filled.count("{") == 1 and '"same_meaning": true or false' in filled  # the JSON shape


def test_the_strict_score_counts_only_identical_drafts():
    rows = [sheet_row("a"), sheet_row("b", draft_description="x", final_description="y")]
    _, summary = se.score(rows, se.sheet_drafts(rows), lambda *a: verdict(True))
    assert summary["description"] == (2, 2) and summary["description_strict"] == (1, 2)
    assert "strict" in se.summary_text(1, summary) and "1/2 = 50.0%" in se.summary_text(1, summary)


def test_lite_is_cheaper_than_pro():
    lite = se.judge_price("amazon.nova-lite-v1:0")
    pro = se.judge_price("amazon.nova-pro-v1:0")
    assert lite["usd_per_1k_input_tokens"] < pro["usd_per_1k_input_tokens"]
    assert lite["usd_per_1k_input_tokens"] < lite["usd_per_1k_output_tokens"] < 0.001


# ---------- the output ----------
def test_spot_check_takes_up_to_five_of_each_verdict():
    rows = [sheet_row(f"c{i}", draft_description="x", final_description="y") for i in range(14)]
    answers = iter([verdict(i % 2 == 0, reason=f"r{i}") for i in range(14)])
    results, _ = se.score(rows, se.sheet_drafts(rows), lambda *a: next(answers))
    picked = se.spot_check(results)
    assert [r["description_correct"] for r in picked] == ["yes"] * 5 + ["no"] * 5
    assert "[SAME]" in se.verdict_text(picked[0]) and "[DIFFERENT]" in se.verdict_text(picked[-1])
    few = se.spot_check(results[:3])
    assert len(few) == 3


def test_outputs_are_a_csv_per_row_and_a_summary(tmp_path):
    rows = [sheet_row(), sheet_row("a", draft_description="x", final_description="y")]
    results, summary = se.score(rows, se.sheet_drafts(rows), lambda *a: verdict(True))
    csv_path, md_path = se.write_results(results, summary, 7, tmp_path)
    assert csv_path.name == "p3-accuracy-round_7.csv" and md_path.name == "p3-accuracy-round_7.md"
    back = list(csv.DictReader(csv_path.open(newline="", encoding="utf-8")))
    assert list(back[0]) == se.RESULT_FIELDS and len(back) == 2
    text = md_path.read_text()
    assert "round 7" in text and "2/2 = 100.0%" in text and "1 calls" in text


def test_round_one_on_the_real_sheet_is_the_drafts_the_reviewer_saw():
    with (ROOT / "review/metadata_review.csv").open(newline="", encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))
    asked = []

    def fake(table, column, draft, final):
        asked.append((table, column))
        return verdict(False)

    results, summary = se.score(rows, se.sheet_drafts(rows), fake)
    differing = [r for r in rows
                 if r["draft_description"].strip() != r["final_description"].strip()]
    assert len(rows) == 269 and len(asked) == len(differing) == summary["judge_calls"]
    assert summary["description"] == (269 - len(differing), 269)
    assert summary["business_area"][1] == 21 and summary["pii"][1] == 248
    pii_changed = sum(1 for r in rows if r["column"] and (r["draft_pii"], r["draft_pii_kind"]) != (
        r["final_pii"], r["final_pii_kind"]))
    assert summary["pii"][0] == 248 - pii_changed
