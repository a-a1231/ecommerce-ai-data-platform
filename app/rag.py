"""Ask which table answers a question (Day 10, Task 6): retrieve the table profiles, then let
Amazon Nova Lite answer from them. Runs on the laptop, beta only.

    retriever -> prompt -> Nova Lite (amazon.nova-lite-v1:0, temperature 0) -> answer

  - ProfileRetriever is a LangChain retriever that WRAPS scripts/search_index.py: it calls
    search_index.search_hits, so the question is embedded by the same function, with the same Titan
    settings as the profiles, and sent to the same OpenSearch index (top 5, optional layer and
    business-area filters inside the kNN search). It adds nothing of its own to the search.
  - The prompt rules: answer ONLY from the retrieved profiles; name every table it recommends;
    Gold for reporting, Silver for raw records; if none fits say "No good match"; never invent a
    table. When nothing is retrieved the model is not called at all and the answer is "No good
    match". After the answer, every table name in it is checked against the retrieved ones
    (`invented` lists any that are not).
  - The model comes from langchain-aws (ChatBedrockConverse). Only Amazon Nova Lite may be used.

app/search_app.py is the Streamlit page on top of ask().
"""

from __future__ import annotations

import re
import sys
from dataclasses import dataclass
from operator import itemgetter
from pathlib import Path
from typing import Any

from langchain_core.callbacks import CallbackManagerForRetrieverRun
from langchain_core.documents import Document
from langchain_core.output_parsers import StrOutputParser
from langchain_core.prompts import ChatPromptTemplate
from langchain_core.retrievers import BaseRetriever
from langchain_core.runnables import Runnable, RunnableLambda, RunnableParallel

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import search_index as si  # noqa: E402  (the search: embedding, index name, request signing)

NOVA_LITE = "amazon.nova-lite-v1:0"
ALLOWED_MODELS = (NOVA_LITE,)  # Amazon Nova and Titan only (CLAUDE.md); this app needs Lite only
TOP_K = 5
NO_MATCH = "No good match"
TABLE_NAME = re.compile(r"\bedp_[a-z]+_(?:silver|gold)\.[a-z_][a-z0-9_]*")

SYSTEM_RULES = f"""You help people find the right table in an e-commerce data platform.
You are given a question and the profiles of the {TOP_K} tables a search found for it. Each profile
has the table's full name, its layer, its business area, a description and its columns.

Rules:
1. Answer ONLY from the profiles below. Use nothing else you know.
2. Name every table you recommend by its full name, exactly as written in its profile (for
   example edp_beta_gold.fact_returns), and say in one sentence why it fits.
3. Prefer Gold tables for reporting and analysis. Recommend Silver tables for raw records.
4. If none of the profiles fits the question, answer with exactly: {NO_MATCH}
5. Never invent a table or a column. Mention only tables and columns that appear in the profiles.
6. Keep the answer short: at most four sentences."""

PROMPT = ChatPromptTemplate.from_messages([
    ("system", SYSTEM_RULES),
    ("human", "Question: {question}\n\nProfiles:\n{context}"),
])


# ---------- the retriever ----------
class ProfileRetriever(BaseRetriever):
    """The top k table profiles for a question, from search_index.search_hits. Each Document is
    the profile text; its metadata is rank, id, layer, business_area and score."""

    client: Any  # search_index.Client: a signed connection to the domain
    bedrock: Any  # bedrock-runtime client, for the question's embedding
    config: dict  # config/metadata/embedding.json
    k: int = TOP_K
    layer: str | None = None
    area: str | None = None

    def _get_relevant_documents(self, query: str, *,
                                run_manager: CallbackManagerForRetrieverRun) -> list[Document]:
        hits = si.search_hits(self.client, self.bedrock, self.config, query, self.k,
                              self.layer, self.area, with_text=True)
        return [Document(page_content=hit["text"],
                         metadata={key: hit[key] for key in
                                   ("rank", "id", "layer", "business_area", "score")})
                for hit in hits]


def format_context(docs: list[Document]) -> str:
    """The profiles, in rank order, as the prompt shows them."""
    return "\n\n".join(f"[{doc.metadata['rank']}] (search score {doc.metadata['score']:.4f})\n"
                       f"{doc.page_content}" for doc in docs)


def unknown_tables(answer: str, docs: list[Document]) -> list[str]:
    """Table names in the answer that were not among the retrieved profiles."""
    known = {doc.metadata["id"] for doc in docs}
    return sorted({name for name in TABLE_NAME.findall(answer) if name not in known})


# ---------- the chain ----------
def build_chain(retriever: BaseRetriever, llm: Runnable) -> Runnable:
    """{"question"} -> {"question", "docs", "answer"}. The documents are retrieved once and both
    shown and given to the model."""
    answer_chain = PROMPT | llm | StrOutputParser()

    def answer(inputs: dict) -> str:
        if not inputs["docs"]:
            return NO_MATCH  # nothing to answer from: do not ask the model
        context = format_context(inputs["docs"])
        return answer_chain.invoke({"question": inputs["question"], "context": context}).strip()

    return (RunnableParallel(question=itemgetter("question"),
                             docs=itemgetter("question") | retriever)
            | RunnableParallel(question=itemgetter("question"), docs=itemgetter("docs"),
                               answer=RunnableLambda(answer)))


def make_llm(bedrock, model_id: str = NOVA_LITE) -> Runnable:
    """Nova Lite at temperature 0 through langchain-aws, on the given bedrock-runtime client."""
    if model_id not in ALLOWED_MODELS:
        raise ValueError(f"{model_id!r} may not be used here; allowed: {ALLOWED_MODELS}")
    from langchain_aws import ChatBedrockConverse

    return ChatBedrockConverse(model=model_id, temperature=0, max_tokens=500, client=bedrock)


# ---------- the whole thing ----------
@dataclass
class Pipeline:
    client: Any
    bedrock: Any
    config: dict
    llm: Runnable


def connect(stage: str = "beta") -> Pipeline:
    """Signed connection to the search domain (looked up now), a Bedrock client and Nova Lite.
    Raises search_index.SearchError when the domain does not exist or is not ready."""
    import boto3
    from botocore.config import Config

    if stage != "beta":
        raise ValueError("beta only")
    session = boto3.Session(region_name=si.REGION)
    endpoint = si.domain_endpoint(session.client("opensearch"), si.domain_name(stage))
    credentials = session.get_credentials()
    if credentials is None:
        raise si.SearchError("no AWS credentials found")
    bedrock = session.client("bedrock-runtime", config=Config(
        retries={"max_attempts": 8, "mode": "adaptive"}, read_timeout=120))
    return Pipeline(si.Client(endpoint, credentials.get_frozen_credentials()), bedrock,
                    si.load_config(), make_llm(bedrock))


def ask(pipeline: Pipeline, question: str, layer: str | None = None, area: str | None = None,
        k: int = TOP_K) -> dict:
    """{"question", "docs": [Document], "answer", "invented": [table names not retrieved]}."""
    question = (question or "").strip()
    if not question:
        raise ValueError("the question is empty")
    retriever = ProfileRetriever(client=pipeline.client, bedrock=pipeline.bedrock,
                                 config=pipeline.config, k=k, layer=layer, area=area)
    result = build_chain(retriever, pipeline.llm).invoke({"question": question})
    result["invented"] = unknown_tables(result["answer"], result["docs"])
    return result


def table_rows(docs: list[Document]) -> list[dict]:
    """What the page shows for the retrieved tables."""
    return [{"rank": d.metadata["rank"], "table": d.metadata["id"], "layer": d.metadata["layer"],
             "business area": d.metadata["business_area"], "score": round(d.metadata["score"], 4)}
            for d in docs]
