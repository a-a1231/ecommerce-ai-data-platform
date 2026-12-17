"""app/rag.py and app/search_app.py with a fake OpenSearch domain, a fake Bedrock embedding client
and a fake model: no AWS. The retriever wraps scripts/search_index.py, the prompt carries the rules
and the 5 profiles, no hits means no model call, and the page shows the 5 tables then the answer."""
from __future__ import annotations

import io
import json
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from botocore.credentials import Credentials

pytest.importorskip("langchain_core")
pytest.importorskip("langchain_aws")
pytest.importorskip("streamlit")
from langchain_core.messages import AIMessage  # noqa: E402
from langchain_core.runnables import RunnableLambda  # noqa: E402

sys.path.insert(0, "app")
import rag  # noqa: E402

si = rag.si
ROOT = Path(__file__).resolve().parents[1]
CONFIG = {**json.loads((ROOT / "config/metadata/embedding.json").read_text()), "dims": 4}
ENDPOINT = "search-edp-beta-search-abc123.us-east-1.es.amazonaws.com"
CREDS = Credentials("AKIAFAKEFAKEFAKE", "fake-secret-not-real")

NAMES = ["edp_beta_gold.fact_returns", "edp_beta_silver.returns_refunds",
         "edp_beta_gold.fact_payments", "edp_beta_gold.order_revenue", "edp_beta_silver.payments"]


def profile_text(name):
    layer = "gold" if "gold" in name else "silver"
    return (f"Table: {name}\nLayer: {layer}\nBusiness area: Returns\n"
            f"Description: About {name.split('.')[1]}.\nColumns:\n- refund_amount: Refunded USD.")


def hit(rank, name):
    layer = "gold" if "gold" in name else "silver"
    return {"_id": name, "_score": 0.9 - rank / 100,
            "_source": {"id": name, "layer": layer, "business_area": "Returns",
                        "text": profile_text(name)}}


# ---------- fakes ----------
class FakeReply:
    def __init__(self, body):
        self.status, self.body = 200, json.dumps(body).encode()

    def read(self):
        return self.body

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


class FakeDomain:
    def __init__(self, names=NAMES):
        self.names, self.requests = names, []

    def __call__(self, request, timeout):
        body = json.loads(request.data)
        self.requests.append((request.get_method(), request.full_url, body))
        hits = [hit(rank, n) for rank, n in enumerate(self.names, start=1)]
        return FakeReply({"hits": {"hits": hits}})


class FakeBedrock:
    def __init__(self):
        self.requests = []

    def invoke_model(self, **request):
        self.requests.append(request)
        answer = {"embedding": [1.0, 0.0, 0.0, 0.0], "inputTextTokenCount": 4}
        return {"body": io.BytesIO(json.dumps(answer).encode())}


def fake_llm(answer):
    calls = []

    def run(prompt_value):
        calls.append(prompt_value.to_messages())
        return AIMessage(content=answer)

    return RunnableLambda(run), calls


def pipeline(answer="Use edp_beta_gold.fact_returns: it has refund_amount.", names=NAMES):
    domain, bedrock = FakeDomain(names), FakeBedrock()
    llm, calls = fake_llm(answer)
    pipe = rag.Pipeline(si.Client(ENDPOINT, CREDS, opener=domain), bedrock, CONFIG, llm)
    return pipe, domain, bedrock, calls


# ---------- the retriever wraps search_index ----------
def test_the_retriever_goes_through_search_index_with_the_same_embedding_function(monkeypatch):
    seen = {}
    real = si.search_hits

    def spy(*args, **kwargs):
        seen["args"], seen["kwargs"] = args, kwargs
        return real(*args, **kwargs)

    monkeypatch.setattr(si, "search_hits", spy)
    monkeypatch.setattr(si.me, "embed", (embed := MagicMock(wraps=si.me.embed)))
    pipe, domain, bedrock, _ = pipeline()
    retriever = rag.ProfileRetriever(client=pipe.client, bedrock=bedrock, config=CONFIG)
    docs = retriever.invoke("which table has refund amounts")
    assert seen["args"][3] == "which table has refund amounts" and seen["kwargs"]["with_text"]
    embed.assert_called_once()  # scripts/search_index.py's embedding call, nothing else
    (request,) = bedrock.requests
    assert request["modelId"] == "amazon.titan-embed-text-v2:0"
    assert json.loads(request["body"]) == {"inputText": "which table has refund amounts",
                                           "dimensions": 4, "normalize": True}
    (method, url, body), = domain.requests
    assert (method, url.endswith("/table_profiles/_search")) == ("POST", True)
    assert body["size"] == 5 and body["query"]["knn"]["vector"]["k"] == 5
    assert body["_source"] == ["id", "layer", "business_area", "text"]
    assert len(docs) == 5


def test_the_documents_are_the_profiles_in_rank_order_with_their_scores():
    pipe, _, bedrock, _ = pipeline()
    docs = rag.ProfileRetriever(client=pipe.client, bedrock=bedrock, config=CONFIG).invoke("q")
    assert [d.metadata["id"] for d in docs] == NAMES
    assert [d.metadata["rank"] for d in docs] == [1, 2, 3, 4, 5]
    assert docs[0].page_content == profile_text(NAMES[0])
    assert docs[0].metadata == {"rank": 1, "id": NAMES[0], "layer": "gold",
                                "business_area": "Returns", "score": pytest.approx(0.89)}


def test_the_sidebar_filters_become_filters_inside_the_knn_clause():
    pipe, domain, bedrock, _ = pipeline()
    rag.ProfileRetriever(client=pipe.client, bedrock=bedrock, config=CONFIG, layer="gold",
                         area="Returns").invoke("q")
    knn = domain.requests[0][2]["query"]["knn"]["vector"]
    assert knn["filter"] == {"bool": {"filter": [{"term": {"layer": "gold"}},
                                                 {"term": {"business_area": "Returns"}}]}}
    rag.ProfileRetriever(client=pipe.client, bedrock=bedrock, config=CONFIG).invoke("q")
    assert "filter" not in domain.requests[1][2]["query"]["knn"]["vector"]


def test_search_hits_without_text_returns_what_the_script_always_did():
    pipe, domain, bedrock, _ = pipeline()
    hits = si.search_hits(pipe.client, bedrock, CONFIG, "q", 2)
    assert domain.requests[0][2]["_source"] == ["id", "layer", "business_area"]
    assert hits[0] == {"rank": 1, "id": NAMES[0], "layer": "gold", "business_area": "Returns",
                       "score": pytest.approx(0.89), "text": profile_text(NAMES[0])}  # the fake
    assert si.format_hits(hits[:1]) == [" 1  edp_beta_gold.fact_returns  0.8900"]


# ---------- the prompt and the chain ----------
def test_the_model_gets_the_rules_the_question_and_exactly_the_five_profiles():
    pipe, _, _, calls = pipeline()
    result = rag.ask(pipe, "which table has refund amounts")
    (messages,) = calls
    system, human = messages[0].content, messages[1].content
    for rule in ("ONLY from the profiles", "full name", "Gold tables for reporting",
                 "Silver tables for raw records", "exactly: No good match", "Never invent a table"):
        assert rule in system, rule
    assert human.startswith("Question: which table has refund amounts\n\nProfiles:\n[1] (search")
    assert all(profile_text(name) in human for name in NAMES) and human.count("Table: ") == 5
    assert human.index(NAMES[0]) < human.index(NAMES[1]) < human.index(NAMES[4])
    assert result["answer"] == "Use edp_beta_gold.fact_returns: it has refund_amount."
    assert [d.metadata["id"] for d in result["docs"]] == NAMES and result["invented"] == []


def test_the_documents_are_retrieved_once_and_the_model_is_called_once():
    pipe, domain, bedrock, calls = pipeline()
    rag.ask(pipe, "q")
    assert len(domain.requests) == 1 and len(bedrock.requests) == 1 and len(calls) == 1


def test_no_good_match_comes_through_as_the_answer():
    pipe, _, _, _ = pipeline(answer="  No good match\n")
    result = rag.ask(pipe, "weather forecast by city")
    assert result["answer"] == rag.NO_MATCH == "No good match" and result["invented"] == []


def test_with_nothing_retrieved_the_model_is_not_asked():
    pipe, _, _, calls = pipeline(names=[])
    result = rag.ask(pipe, "anything", layer="gold", area="Returns")
    assert result["answer"] == "No good match" and result["docs"] == [] and calls == []


def test_a_table_the_answer_names_that_was_not_retrieved_is_reported():
    pipe, _, _, _ = pipeline(answer="Try edp_beta_gold.fact_returns or edp_beta_gold.fact_weather.")
    assert rag.ask(pipe, "q")["invented"] == ["edp_beta_gold.fact_weather"]
    docs = rag.ProfileRetriever(client=pipe.client, bedrock=pipe.bedrock, config=CONFIG).invoke("q")
    known = "edp_beta_silver.payments and edp_beta_gold.order_revenue."
    assert rag.unknown_tables(known, docs) == []
    assert rag.unknown_tables("No good match", docs) == []


def test_an_empty_question_is_refused_before_anything_is_called():
    pipe, domain, bedrock, calls = pipeline()
    for question in ("", "   ", None):
        with pytest.raises(ValueError, match="empty"):
            rag.ask(pipe, question)
    assert domain.requests == [] and bedrock.requests == [] and calls == []


def test_k_defaults_to_five():
    pipe, domain, _, _ = pipeline()
    rag.ask(pipe, "q")
    assert rag.TOP_K == 5 and domain.requests[0][2]["size"] == 5


def test_table_rows_are_what_the_page_shows():
    pipe, _, _, _ = pipeline()
    rows = rag.table_rows(rag.ask(pipe, "q")["docs"])
    assert rows[0] == {"rank": 1, "table": NAMES[0], "layer": "gold",
                       "business area": "Returns", "score": 0.89}
    assert [r["rank"] for r in rows] == [1, 2, 3, 4, 5]


# ---------- the model ----------
def offline_bedrock():
    """A real bedrock-runtime client with made-up keys: building it calls nothing."""
    import boto3

    return boto3.client("bedrock-runtime", region_name="us-east-1",
                        aws_access_key_id="AKIAFAKEFAKEFAKE", aws_secret_access_key="fake")


def test_nova_lite_at_temperature_zero_is_the_only_model_that_may_be_used():
    llm = rag.make_llm(offline_bedrock())
    assert llm.model_id == "amazon.nova-lite-v1:0" == rag.NOVA_LITE and llm.temperature == 0
    for other in ("amazon.nova-pro-v1:0", "anthropic.claude-3-haiku-20240307-v1:0", ""):
        with pytest.raises(ValueError, match="may not be used"):
            rag.make_llm(offline_bedrock(), other)


def test_the_model_id_matches_the_price_file_the_scorer_uses():
    price = json.loads((ROOT / "config/metadata/nova_lite_price.json").read_text())
    assert price["model_id"] == rag.NOVA_LITE


def test_connect_is_beta_only():
    with pytest.raises(ValueError, match="beta only"):
        rag.connect("gamma")
    with pytest.raises(ValueError, match="beta only"):
        rag.connect("prod")


# ---------- the Streamlit page ----------
@pytest.fixture
def page(monkeypatch):
    """The page with a fake pipeline: the answer to give, and what was asked of the model."""
    import streamlit as st
    from streamlit.testing.v1 import AppTest

    st.cache_resource.clear()

    def make(answer, names=NAMES):
        st.cache_resource.clear()  # the page caches its pipeline; each call here has its own
        pipe, domain, _, calls = pipeline(answer, names)
        monkeypatch.setattr(rag, "connect", lambda stage="beta": pipe)
        app = AppTest.from_file(str(ROOT / "app/search_app.py"), default_timeout=30)
        app.run()
        return app, domain, calls

    yield make
    st.cache_resource.clear()


def ask_page(app, question):
    app.text_input[0].set_value(question)
    app.button[0].click()
    app.run()
    return app


def test_the_page_shows_the_five_tables_with_scores_then_the_answer(page):
    app, domain, calls = page("Use edp_beta_gold.fact_returns for refunds.")
    assert not app.exception and not app.dataframe  # nothing before a question
    ask_page(app, "which table has refund amounts")
    assert not app.exception
    (frame,) = app.dataframe
    assert list(frame.value["table"]) == NAMES and list(frame.value["rank"]) == [1, 2, 3, 4, 5]
    assert list(frame.value["score"])[0] == 0.89
    headers = [h.value for h in app.subheader]
    assert headers == ["Top 5 tables", "Answer"]
    assert any("Use edp_beta_gold.fact_returns for refunds." in m.value for m in app.markdown)
    assert len(calls) == 1 and not app.warning and not app.error


def test_the_sidebar_filters_reach_the_search(page):
    app, domain, _ = page("Use edp_beta_gold.fact_returns.")
    app.sidebar.selectbox[0].select("gold")
    app.sidebar.selectbox[1].select("Returns")
    ask_page(app, "q")
    knn = domain.requests[-1][2]["query"]["knn"]["vector"]
    assert knn["filter"]["bool"]["filter"] == [{"term": {"layer": "gold"}},
                                               {"term": {"business_area": "Returns"}}]


def test_the_page_says_no_good_match_and_warns_about_an_invented_table(page):
    app, _, _ = page("No good match")
    ask_page(app, "weather forecast by city")
    assert any(m.value == "No good match" for m in app.markdown) and not app.warning
    app, _, _ = page("Use edp_beta_gold.fact_weather.")
    ask_page(app, "weather forecast by city")
    assert "edp_beta_gold.fact_weather" in app.warning[0].value


def test_an_empty_question_gets_a_warning_and_no_search(page):
    app, domain, calls = page("x")
    ask_page(app, "   ")
    assert app.warning[0].value == "Type a question first." and domain.requests == [] and not calls


def test_a_missing_domain_is_explained_on_the_page_not_as_a_traceback(monkeypatch, page):
    import streamlit as st

    def broken(stage="beta"):
        raise si.SearchError("cannot read the domain edp-beta-search (ResourceNotFoundException)")

    app, _, _ = page("x")
    st.cache_resource.clear()
    monkeypatch.setattr(rag, "connect", broken)
    ask_page(app, "q")
    assert not app.exception and "search is not available" in app.error[0].value
    assert "ResourceNotFoundException" in app.error[0].value


# ---------- local only, dependencies ----------
def test_the_app_is_bound_to_localhost_without_a_browser_or_usage_stats():
    import tomllib

    config = tomllib.loads((ROOT / ".streamlit/config.toml").read_text())
    assert config["server"] == {"address": "127.0.0.1", "headless": True}
    assert config["browser"] == {"gatherUsageStats": False}


def test_the_app_extra_names_the_three_libraries_and_ci_installs_it():
    import tomllib

    project = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]
    extras = project["optional-dependencies"]
    names = sorted(dep.split(">")[0] for dep in extras["app"])
    assert names == ["langchain-aws", "langchain-core", "streamlit"]
    assert '.[dev,app,ml]' in (ROOT / ".github/workflows/ci.yml").read_text()


def test_the_app_writes_nothing_and_has_no_endpoint_or_secret_in_it():
    for name in ("app/rag.py", "app/search_app.py"):
        text = (ROOT / name).read_text()
        for forbidden in ("amazonaws.com", "AKIA", ".aws/", "put_object", "write_text", "open("):
            assert forbidden not in text, (name, forbidden)
    assert SimpleNamespace  # (keeps the import used when the checks above are edited)
