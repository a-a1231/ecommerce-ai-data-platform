"""Index the table profile vectors in OpenSearch and search them (Day 10, Task 5). Beta only.

    .venv/bin/python scripts/search_index.py create [--recreate]
    .venv/bin/python scripts/search_index.py load
    .venv/bin/python scripts/search_index.py search "<question>" [--layer gold] [--area Returns]
                                                       [--k 5]

Runs from the laptop with your AWS credentials; every request to the domain is signed (SigV4,
service es). The domain edp-beta-search (infra/stacks/search.py) must exist; its endpoint is looked
up at run time, never written down. Stage gamma and prod are refused.

  create   index table_profiles: the vector field is a knn_vector with the dimension and space read
           from config/metadata/embedding.json (HNSW, Lucene engine, so a filter is applied inside
           the search), fields id, layer, business_area (keyword) and text (text, for a keyword
           baseline later). One shard, no replica. Stops if the index exists; --recreate deletes it
           first.
  load     reads s3 _metadata/embeddings/profiles.jsonl (glue/metadata_embed.py) and indexes every
           line, with the table name as the document id, so a second load overwrites, never doubles.
           A line whose model or dims differ from the config is refused.
  search   embeds the question with the same Titan model, dims and normalize as the profiles, runs
           a kNN search (top k, optional layer and business area filters) and prints rank, table and
           score. For cosine on the Lucene engine the score is (1 + cosine) / 2.
"""

from __future__ import annotations

import argparse
import json
import sys
import urllib.error
import urllib.request
from pathlib import Path
from urllib.parse import urlparse

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "glue"))
import metadata_embed as me  # noqa: E402  (the profile format, the Titan call and its checks)

CONFIG_PATH = ROOT / "config" / "metadata" / "embedding.json"
AREAS_PATH = ROOT / "config" / "metadata" / "business_areas.json"
INDEX = "table_profiles"
SERVICE = "es"  # the SigV4 service name of an OpenSearch domain
REGION = me.REGION
LAYERS = ("silver", "gold")
SPACE_TYPES = {"cosine": "cosinesimil", "l2": "l2", "dot": "innerproduct"}
DOC_FIELDS = ("id", "layer", "business_area", "text", "vector")
HIT_FIELDS = ("id", "layer", "business_area")  # what a search returns by default
TIMEOUT = 60


def domain_name(stage: str) -> str:
    return f"edp-{stage}-search"  # infra/stacks/search.py


class SearchError(Exception):
    """Something to tell the person running the script, without a traceback."""


# ---------- what is sent ----------
def load_config(path: Path = CONFIG_PATH) -> dict:
    return json.loads(Path(path).read_text())


def space_type(config: dict) -> str:
    try:
        return SPACE_TYPES[config["space"]]
    except KeyError:
        raise SearchError(f"space {config.get('space')!r} in embedding.json is not one of "
                          f"{sorted(SPACE_TYPES)}") from None


def index_body(config: dict) -> dict:
    """The index: one shard and no replica (one node), strict fields, HNSW on the vector."""
    return {
        "settings": {"index": {"knn": True, "number_of_shards": 1, "number_of_replicas": 0}},
        "mappings": {
            "dynamic": "strict",
            "properties": {
                "id": {"type": "keyword"},
                "layer": {"type": "keyword"},
                "business_area": {"type": "keyword"},
                "text": {"type": "text"},
                "vector": {
                    "type": "knn_vector",
                    "dimension": config["dims"],
                    "method": {"name": "hnsw", "space_type": space_type(config),
                               "engine": "lucene",
                               "parameters": {"ef_construction": 128, "m": 16}},
                },
            },
        },
    }


def check_profile(record: dict, config: dict) -> dict:
    """The document for one line of profiles.jsonl; raises SearchError if it does not fit."""
    name = record.get("id", "?")
    if record.get("model") != config["model_id"] or record.get("dims") != config["dims"]:
        raise SearchError(f"{name}: embedded with {record.get('model')} / {record.get('dims')}, "
                          f"the config says {config['model_id']} / {config['dims']}")
    vector = record.get("vector")
    if not isinstance(vector, list) or len(vector) != config["dims"]:
        raise SearchError(f"{name}: the vector does not have {config['dims']} numbers")
    if record.get("layer") not in LAYERS:
        raise SearchError(f"{name}: layer {record.get('layer')!r} is not one of {LAYERS}")
    for field in ("id", "business_area", "text"):
        if not record.get(field):
            raise SearchError(f"{name}: {field} is empty")
    return {field: record[field] for field in DOC_FIELDS}


def bulk_body(records: list, config: dict) -> str:
    """Newline-delimited bulk request: the table name is the document id."""
    lines = []
    for record in records:
        doc = check_profile(record, config)
        lines.append(json.dumps({"index": {"_index": INDEX, "_id": doc["id"]}}))
        lines.append(json.dumps(doc, ensure_ascii=False))
    return "\n".join(lines) + "\n"


def search_body(vector: list, k: int, layer: str | None = None, area: str | None = None,
                source: tuple = HIT_FIELDS) -> dict:
    """kNN query; the filters are inside the knn clause, so k hits come back when k match."""
    knn = {"vector": vector, "k": k}
    filters = []
    if layer:
        filters.append({"term": {"layer": layer}})
    if area:
        filters.append({"term": {"business_area": area}})
    if filters:
        knn["filter"] = {"bool": {"filter": filters}}
    return {"size": k, "_source": list(source), "query": {"knn": {"vector": knn}}}


def format_hits(hits: list) -> list:
    """One line per hit from search_hits: rank, table, score."""
    return [f"{hit['rank']:>2}  {hit['id']}  {hit['score']:.4f}" for hit in hits]


# ---------- talking to the domain ----------
def domain_endpoint(opensearch, name: str) -> str:
    """The domain's endpoint, looked up now. A domain that does not exist or is still being
    created has none."""
    try:
        status = opensearch.describe_domain(DomainName=name)["DomainStatus"]
    except Exception as err:  # noqa: BLE001 - botocore's ResourceNotFoundException and friends
        code = getattr(err, "response", {}).get("Error", {}).get("Code") or type(err).__name__
        raise SearchError(f"cannot read the domain {name} ({code}); is edp-beta-search "
                          f"deployed?") from err
    if status.get("Deleted"):
        raise SearchError(f"the domain {name} is being deleted")
    endpoint = status.get("Endpoint")
    if not endpoint or status.get("Processing"):
        raise SearchError(f"the domain {name} is not ready yet (still being created or changed)")
    return endpoint


class Client:
    """A signed (SigV4) HTTPS client for one domain. `credentials` are frozen botocore
    credentials; `opener` is urllib's urlopen, replaced in tests."""

    def __init__(self, endpoint: str, credentials, region: str = REGION,
                 opener=urllib.request.urlopen):
        self.base = "https://" + urlparse(endpoint if "//" in endpoint else "//" + endpoint).netloc
        self.credentials, self.region, self.opener = credentials, region, opener

    def signed_headers(self, method: str, url: str, data: bytes | None, content_type: str) -> dict:
        from botocore.auth import SigV4Auth
        from botocore.awsrequest import AWSRequest

        request = AWSRequest(method=method, url=url, data=data,
                             headers={"Content-Type": content_type})
        SigV4Auth(self.credentials, SERVICE, self.region).add_auth(request)
        return dict(request.headers.items())

    def request(self, method: str, path: str, body=None, ok=(200, 201),
                content_type: str = "application/json") -> tuple:
        """(status, parsed JSON or {}). A status outside `ok` raises SearchError."""
        url = self.base + path
        data = None
        if body is not None:
            data = (body if isinstance(body, str) else json.dumps(body)).encode("utf-8")
        headers = self.signed_headers(method, url, data, content_type)
        try:
            with self.opener(urllib.request.Request(url, data=data, method=method,
                                                    headers=headers), timeout=TIMEOUT) as reply:
                status, raw = reply.status, reply.read()
        except urllib.error.HTTPError as err:
            status, raw = err.code, err.read()
        text = raw.decode("utf-8", "replace") if raw else ""
        try:
            parsed = json.loads(text) if text else {}
        except ValueError:
            parsed = {"raw": text[:300]}
        if status not in ok:
            raise SearchError(f"{method} {path}: HTTP {status} {json.dumps(parsed)[:400]}")
        return status, parsed


# ---------- the commands ----------
def cmd_create(client: Client, config: dict, recreate: bool = False) -> list:
    status, _ = client.request("HEAD", f"/{INDEX}", ok=(200, 404))
    said = []
    if status == 200:
        if not recreate:
            raise SearchError(f"the index {INDEX} exists; use --recreate to delete it and start "
                              f"again")
        client.request("DELETE", f"/{INDEX}")
        said.append(f"deleted the index {INDEX}")
    client.request("PUT", f"/{INDEX}", index_body(config))
    said.append(f"created the index {INDEX}: {config['dims']} dims, {config['space']} "
                f"({space_type(config)}), HNSW")
    return said


def cmd_load(client: Client, s3, config: dict, bucket: str) -> list:
    key = me.EMBED_PREFIX + me.PROFILES_NAME
    try:
        text = s3.get_object(Bucket=bucket, Key=key)["Body"].read().decode("utf-8")
    except s3.exceptions.NoSuchKey:
        raise SearchError(f"s3://{bucket}/{key} does not exist; run the embed job first") from None
    records = list(me.parse_profiles(text).values())
    if not records:
        raise SearchError(f"s3://{bucket}/{key} has no lines")
    body = bulk_body(records, config)  # every line is checked before anything is sent
    _, reply = client.request("POST", "/_bulk?refresh=wait_for", body,
                              content_type="application/x-ndjson")
    failed = [item["index"] for item in reply.get("items", []) if item["index"].get("error")]
    if reply.get("errors") or failed:
        raise SearchError(f"{len(failed)} document(s) were not indexed: {json.dumps(failed)[:400]}")
    _, count = client.request("GET", f"/{INDEX}/_count")
    return [f"indexed {len(records)} documents from s3://{bucket}/{key}; the index now holds "
            f"{count.get('count')}"]


def search_hits(client: Client, bedrock, config: dict, question: str, k: int = 5,
                layer: str | None = None, area: str | None = None,
                with_text: bool = False) -> list:
    """The top k tables for a question: [{rank, id, layer, business_area, score[, text]}]. The
    question is embedded with the same Titan settings as the profiles (me.embed); the filters are
    applied inside the kNN search. with_text adds the profile text, which app/rag.py gives to the
    model."""
    vector, _ = me.embed(bedrock, config, question)
    source = HIT_FIELDS + (("text",) if with_text else ())
    _, reply = client.request("POST", f"/{INDEX}/_search",
                              search_body(vector, k, layer, area, source))
    return [{"rank": rank, **hit["_source"], "score": hit["_score"]}
            for rank, hit in enumerate(reply.get("hits", {}).get("hits", []), start=1)]


def cmd_search(client: Client, bedrock, config: dict, question: str, k: int = 5,
               layer: str | None = None, area: str | None = None) -> list:
    hits = search_hits(client, bedrock, config, question, k, layer, area)
    filters = ", ".join(f"{n}={v}" for n, v in (("layer", layer), ("area", area)) if v)
    head = f'top {k} for "{question}"' + (f" ({filters})" if filters else "")
    return [head, *(format_hits(hits) or ["no hits"])]


# ---------- the command line ----------
def parse_args(argv=None):
    areas = json.loads(AREAS_PATH.read_text())["business_areas"]
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--stage", default="beta", choices=["beta"],
                        help="beta only: the search domain exists in no other stage")
    sub = parser.add_subparsers(dest="command", required=True)
    create = sub.add_parser("create", help="create the index")
    create.add_argument("--recreate", action="store_true", help="delete the index first")
    sub.add_parser("load", help="index _metadata/embeddings/profiles.jsonl")
    search = sub.add_parser("search", help="kNN search with a question")
    search.add_argument("question")
    search.add_argument("--layer", choices=LAYERS)
    search.add_argument("--area", choices=areas)
    search.add_argument("--k", type=int, default=5)
    args = parser.parse_args(argv)
    if args.command == "search" and not 1 <= args.k <= 100:
        parser.error("--k must be between 1 and 100")
    return args


def main(argv=None) -> int:
    import boto3
    from botocore.config import Config

    args = parse_args(argv)
    config = load_config()
    session = boto3.Session(region_name=REGION)
    try:
        endpoint = domain_endpoint(session.client("opensearch"), domain_name(args.stage))
        credentials = session.get_credentials()
        if credentials is None:
            raise SearchError("no AWS credentials found")
        client = Client(endpoint, credentials.get_frozen_credentials())
        if args.command == "create":
            said = cmd_create(client, config, args.recreate)
        elif args.command == "load":
            said = cmd_load(client, session.client("s3"), config,
                            f"edp-{args.stage}-silver-{me.ACCOUNT}")
        else:
            bedrock = session.client("bedrock-runtime", config=Config(
                retries={"max_attempts": 8, "mode": "adaptive"}))
            said = cmd_search(client, bedrock, config, args.question, args.k, args.layer, args.area)
    except (SearchError, me.ProfileError) as err:
        print(f"error: {err}", file=sys.stderr)
        return 1
    print("\n".join(said))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
