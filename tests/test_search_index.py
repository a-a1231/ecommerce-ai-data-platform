"""scripts/search_index.py with a fake domain (urllib's opener), fake S3 and fake Bedrock: the
index mapping read from embedding.json, the bulk body, the kNN query and its filters, SigV4
signing, the refusals (stage, space, stale or wrong vectors, a missing domain) and the output."""
from __future__ import annotations

import io
import json
import sys
import urllib.error
from pathlib import Path
from types import SimpleNamespace

import pytest
from botocore.credentials import Credentials

sys.path.insert(0, "scripts")
import search_index as si  # noqa: E402

import metadata_embed as me  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
REAL = json.loads((ROOT / "config/metadata/embedding.json").read_text())
CONFIG = {**REAL, "dims": 4}
CREDS = Credentials("AKIAFAKEFAKEFAKE", "fake-secret-not-real")
ENDPOINT = "search-edp-beta-search-abc123.us-east-1.es.amazonaws.com"


# ---------- fakes ----------
class FakeReply:
    def __init__(self, status, body):
        self.status = status
        self.body = body if isinstance(body, bytes) else json.dumps(body).encode()

    def read(self):
        return self.body

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


class FakeDomain:
    """A urlopen that records requests and answers by (method, path) from a script."""

    def __init__(self, answers):
        self.answers = dict(answers)
        self.calls = []

    def __call__(self, request, timeout):
        path = request.full_url.removeprefix("https://" + ENDPOINT)
        self.calls.append(SimpleNamespace(method=request.get_method(), path=path,
                                          body=request.data, headers=dict(request.header_items())))
        status, body = self.answers[(request.get_method(), path)]
        if status >= 400:
            raise urllib.error.HTTPError(request.full_url, status, "x", {}, io.BytesIO(
                json.dumps(body).encode()))
        return FakeReply(status, body)


def client(answers):
    domain = FakeDomain(answers)
    return si.Client(ENDPOINT, CREDS, opener=domain), domain


def profile(name, layer="gold", area="Orders", dims=4, model=None):
    return {"id": name, "layer": layer, "business_area": area, "text": f"Table: {name}",
            "vector": [0.5] * dims, "fingerprint": "f" * 64,
            "model": model or CONFIG["model_id"], "dims": dims}


class NoSuchKey(Exception):
    pass


class FakeS3:
    def __init__(self, text=None):
        self.text, self.keys = text, []
        self.exceptions = SimpleNamespace(NoSuchKey=NoSuchKey)

    def get_object(self, Bucket, Key):  # noqa: N803 - boto3's names
        self.keys.append((Bucket, Key))
        if self.text is None:
            raise NoSuchKey(Key)
        return {"Body": io.BytesIO(self.text.encode())}


class FakeBedrock:
    def __init__(self, dims=4):
        self.dims, self.requests = dims, []

    def invoke_model(self, **request):
        self.requests.append(request)
        vector = [1.0] + [0.0] * (self.dims - 1)  # length 1
        answer = {"embedding": vector, "inputTextTokenCount": 5}
        return {"body": io.BytesIO(json.dumps(answer).encode())}


# ---------- the index ----------
def test_the_index_reads_dims_and_space_from_the_config_file():
    body = si.index_body(REAL)
    vector = body["mappings"]["properties"]["vector"]
    assert vector["dimension"] == 1024 == REAL["dims"]
    assert vector["method"]["space_type"] == "cosinesimil"  # the config says "cosine"
    assert vector["method"]["name"] == "hnsw" and vector["type"] == "knn_vector"
    assert si.index_body({**REAL, "dims": 512, "space": "l2"})["mappings"]["properties"][
        "vector"]["dimension"] == 512
    assert si.index_body({**REAL, "space": "dot"})["mappings"]["properties"]["vector"][
        "method"]["space_type"] == "innerproduct"


def test_the_index_has_the_agreed_fields_and_one_shard_without_replicas():
    body = si.index_body(CONFIG)
    props = body["mappings"]["properties"]
    assert {k: v["type"] for k, v in props.items()} == {
        "id": "keyword", "layer": "keyword", "business_area": "keyword", "text": "text",
        "vector": "knn_vector"}
    assert body["mappings"]["dynamic"] == "strict"
    assert body["settings"]["index"] == {"knn": True, "number_of_shards": 1,
                                         "number_of_replicas": 0}


def test_an_unknown_space_is_refused():
    with pytest.raises(si.SearchError, match="not one of"):
        si.index_body({**CONFIG, "space": "hamming"})


def test_create_makes_the_index_when_there_is_none():
    http, domain = client({("HEAD", "/table_profiles"): (404, {}),
                           ("PUT", "/table_profiles"): (200, {"acknowledged": True})})
    said = si.cmd_create(http, CONFIG)
    assert [(c.method, c.path) for c in domain.calls] == [("HEAD", "/table_profiles"),
                                                          ("PUT", "/table_profiles")]
    assert json.loads(domain.calls[1].body) == si.index_body(CONFIG)
    assert said == ["created the index table_profiles: 4 dims, cosine (cosinesimil), HNSW"]


def test_create_stops_when_the_index_exists_unless_recreate_is_given():
    answers = {("HEAD", "/table_profiles"): (200, {}), ("DELETE", "/table_profiles"): (200, {}),
               ("PUT", "/table_profiles"): (200, {})}
    http, domain = client(answers)
    with pytest.raises(si.SearchError, match="--recreate"):
        si.cmd_create(http, CONFIG)
    assert [c.method for c in domain.calls] == ["HEAD"]  # nothing deleted, nothing made
    http, domain = client(answers)
    said = si.cmd_create(http, CONFIG, recreate=True)
    assert [c.method for c in domain.calls] == ["HEAD", "DELETE", "PUT"]
    assert said[0] == "deleted the index table_profiles"


# ---------- load ----------
def test_a_document_has_exactly_the_index_fields_and_the_table_name_as_its_id():
    body = si.bulk_body([profile("edp_beta_gold.fact_orders")], CONFIG)
    action, doc = (json.loads(line) for line in body.splitlines())
    assert action == {"index": {"_index": "table_profiles", "_id": "edp_beta_gold.fact_orders"}}
    assert list(doc) == ["id", "layer", "business_area", "text", "vector"]  # no fingerprint/model
    assert body.endswith("\n")


@pytest.mark.parametrize("change, message", [
    ({"model": "amazon.titan-embed-text-v1"}, "embedded with"),
    ({"dims": 8}, "embedded with"),
    ({"vector": [0.1, 0.2]}, "does not have 4 numbers"),
    ({"layer": "bronze"}, "layer"),
    ({"business_area": ""}, "business_area is empty"),
    ({"text": ""}, "text is empty"),
])
def test_a_line_that_does_not_fit_the_config_is_refused_before_anything_is_sent(change, message):
    record = {**profile("edp_beta_gold.fact_orders"), **change}
    with pytest.raises(si.SearchError, match=message):
        si.bulk_body([profile("edp_beta_silver.orders", "silver"), record], CONFIG)


def profiles_text(*names):
    return "".join(json.dumps(profile(n, "silver" if "silver" in n else "gold")) + "\n"
                   for n in names)


def test_load_reads_the_profiles_file_and_indexes_every_line():
    names = ["edp_beta_gold.fact_orders", "edp_beta_silver.orders"]
    s3 = FakeS3(profiles_text(*names))
    http, domain = client({
        ("POST", "/_bulk?refresh=wait_for"): (200, {"errors": False, "items": [
            {"index": {"_id": n, "status": 201}} for n in names]}),
        ("GET", "/table_profiles/_count"): (200, {"count": 2})})
    said = si.cmd_load(http, s3, CONFIG, "edp-beta-silver-496744632397")
    assert s3.keys == [("edp-beta-silver-496744632397", "_metadata/embeddings/profiles.jsonl")]
    bulk = domain.calls[0]
    assert bulk.headers["Content-type"] == "application/x-ndjson"
    assert len(bulk.body.decode().splitlines()) == 4  # an action and a document per table
    assert said == ["indexed 2 documents from s3://edp-beta-silver-496744632397/_metadata/"
                    "embeddings/profiles.jsonl; the index now holds 2"]


def test_load_reports_documents_the_domain_refused():
    s3 = FakeS3(profiles_text("edp_beta_gold.fact_orders"))
    http, _ = client({("POST", "/_bulk?refresh=wait_for"): (200, {"errors": True, "items": [
        {"index": {"_id": "edp_beta_gold.fact_orders", "status": 400,
                   "error": {"type": "mapper_parsing_exception"}}}]})})
    with pytest.raises(si.SearchError, match="1 document.*mapper_parsing_exception"):
        si.cmd_load(http, s3, CONFIG, "b")


def test_load_without_the_file_or_with_an_empty_one_says_what_to_do():
    http, domain = client({})
    with pytest.raises(si.SearchError, match="run the embed job first"):
        si.cmd_load(http, FakeS3(None), CONFIG, "b")
    with pytest.raises(si.SearchError, match="has no lines"):
        si.cmd_load(http, FakeS3(""), CONFIG, "b")
    assert domain.calls == []


# ---------- search ----------
def test_a_search_without_filters_is_a_plain_knn_query():
    body = si.search_body([0.1, 0.2], 5)
    assert body == {"size": 5, "_source": ["id", "layer", "business_area"],
                    "query": {"knn": {"vector": {"vector": [0.1, 0.2], "k": 5}}}}


def test_the_layer_and_area_filters_sit_inside_the_knn_clause():
    knn = si.search_body([0.1], 3, layer="gold", area="Returns")["query"]["knn"]["vector"]
    assert knn["k"] == 3
    assert knn["filter"] == {"bool": {"filter": [{"term": {"layer": "gold"}},
                                                 {"term": {"business_area": "Returns"}}]}}
    only_layer = si.search_body([0.1], 3, layer="silver")["query"]["knn"]["vector"]["filter"]
    assert only_layer == {"bool": {"filter": [{"term": {"layer": "silver"}}]}}


def hit(name, score):
    return {"_id": name, "_score": score, "_source": {"id": name, "layer": "gold",
                                                      "business_area": "Orders"}}


def test_search_embeds_the_question_with_the_titan_settings_and_prints_rank_table_score():
    bedrock = FakeBedrock()
    hits = [hit("edp_beta_gold.fact_returns", 0.91234), hit("edp_beta_silver.returns_refunds", 0.8)]
    http, domain = client({("POST", "/table_profiles/_search"): (200, {"hits": {"hits": hits}})})
    out = si.cmd_search(http, bedrock, CONFIG, "where are refunds?", k=2, layer="gold")
    (request,) = bedrock.requests
    assert request["modelId"] == "amazon.titan-embed-text-v2:0"
    assert json.loads(request["body"]) == {"inputText": "where are refunds?", "dimensions": 4,
                                           "normalize": True}
    sent = json.loads(domain.calls[0].body)
    assert sent["query"]["knn"]["vector"]["vector"] == [1.0, 0.0, 0.0, 0.0] and sent["size"] == 2
    assert out == ['top 2 for "where are refunds?" (layer=gold)',
                   " 1  edp_beta_gold.fact_returns  0.9123",
                   " 2  edp_beta_silver.returns_refunds  0.8000"]


def test_search_with_no_hits_says_so():
    http, _ = client({("POST", "/table_profiles/_search"): (200, {"hits": {"hits": []}})})
    assert si.cmd_search(http, FakeBedrock(), CONFIG, "q")[1:] == ["no hits"]


def test_a_vector_of_the_wrong_size_from_the_model_is_refused_before_the_domain_is_called():
    http, domain = client({})
    with pytest.raises(me.ProfileError, match="not 4"):
        si.cmd_search(http, FakeBedrock(dims=2), CONFIG, "q")
    assert domain.calls == []


# ---------- signing and errors ----------
def test_every_request_is_signed_for_the_es_service_in_us_east_1():
    http, domain = client({("GET", "/table_profiles/_count"): (200, {"count": 3})})
    http.request("GET", "/table_profiles/_count")
    headers = {k.lower(): v for k, v in domain.calls[0].headers.items()}
    assert headers["authorization"].startswith("AWS4-HMAC-SHA256 Credential=AKIAFAKEFAKEFAKE/")
    assert "/us-east-1/es/aws4_request" in headers["authorization"]
    assert "x-amz-date" in headers and "SignedHeaders=" in headers["authorization"]
    assert "fake-secret-not-real" not in json.dumps(domain.calls[0].headers)


def test_the_client_talks_https_to_the_host_only():
    for endpoint in (ENDPOINT, "https://" + ENDPOINT, "http://" + ENDPOINT + "/x"):
        assert si.Client(endpoint, CREDS).base == "https://" + ENDPOINT


def test_an_http_error_becomes_a_search_error_with_the_reason():
    http, _ = client({("GET", "/table_profiles/_count"): (403, {"message": "not allowed"})})
    with pytest.raises(si.SearchError, match="HTTP 403.*not allowed"):
        http.request("GET", "/table_profiles/_count")


class FakeOpenSearch:
    def __init__(self, status=None, error=None):
        self.status, self.error = status, error

    def describe_domain(self, DomainName):  # noqa: N803
        if self.error:
            raise self.error
        return {"DomainStatus": self.status}


def test_the_endpoint_is_looked_up_and_a_missing_or_busy_domain_is_explained():
    assert si.domain_endpoint(FakeOpenSearch({"Endpoint": ENDPOINT}), "edp-beta-search") == ENDPOINT
    for status, message in (({"Processing": True}, "not ready"),
                            ({"Endpoint": ENDPOINT, "Processing": True}, "not ready"),
                            ({"Deleted": True}, "being deleted")):
        with pytest.raises(si.SearchError, match=message):
            si.domain_endpoint(FakeOpenSearch(status), "edp-beta-search")
    gone = Exception("nope")
    gone.response = {"Error": {"Code": "ResourceNotFoundException"}}
    with pytest.raises(si.SearchError, match="ResourceNotFoundException.*deployed"):
        si.domain_endpoint(FakeOpenSearch(error=gone), "edp-beta-search")


# ---------- the command line ----------
def test_only_beta_is_accepted_and_the_filters_are_checked():
    assert si.parse_args(["search", "q"]).stage == "beta"
    for stage in ("gamma", "prod"):
        with pytest.raises(SystemExit):
            si.parse_args(["--stage", stage, "create"])
    with pytest.raises(SystemExit):
        si.parse_args(["search", "q", "--layer", "bronze"])
    with pytest.raises(SystemExit):
        si.parse_args(["search", "q", "--area", "Nonsense"])
    with pytest.raises(SystemExit):
        si.parse_args(["search", "q", "--k", "0"])
    args = si.parse_args(["search", "refunds", "--layer", "gold", "--area", "Sales reporting",
                          "--k", "3"])
    assert (args.question, args.layer, args.area, args.k) == (
        "refunds", "gold", "Sales reporting", 3)


def test_the_script_has_no_endpoint_or_secret_written_in_it():
    text = (ROOT / "scripts/search_index.py").read_text()
    for forbidden in ("amazonaws.com", "AKIA", ".aws/", "edp-gamma", "edp-prod"):
        assert forbidden not in text
    assert "describe_domain" in text and "SigV4Auth" in text  # the endpoint is looked up
