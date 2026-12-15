"""Which table has it? A local Streamlit page over the table profiles (Day 10, Task 6).

    .venv/bin/pip install -e ".[app]"
    .venv/bin/streamlit run app/search_app.py        # http://localhost:8501, this machine only

You need the search domain (the deploy-search workflow) with the index loaded
(scripts/search_index.py create, load) and your AWS credentials. Type a question: the page shows
the 5 tables the search found with their scores, then Amazon Nova Lite's answer, written only from
those 5 profiles (app/rag.py). The sidebar filters by layer and business area. Beta only; nothing
here is written anywhere.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import streamlit as st

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import rag  # noqa: E402

AREAS = json.loads((HERE.parent / "config" / "metadata" / "business_areas.json").read_text())[
    "business_areas"]
ANY = "any"


@st.cache_resource(ttl=600, show_spinner=False)
def pipeline() -> rag.Pipeline:
    """One connection for ten minutes (credentials and the domain endpoint are looked up again
    after that)."""
    return rag.connect()


st.set_page_config(page_title="Which table has it?", layout="wide")
st.title("Which table has it?")
st.caption("The 5 tables the search finds, then Amazon Nova Lite's answer from those 5 profiles "
           "only. Beta data, this machine only.")

with st.sidebar:
    st.header("Filters")
    layer = st.selectbox("Layer", [ANY, "gold", "silver"])
    area = st.selectbox("Business area", [ANY, *AREAS])
    st.caption("Gold is for reporting, Silver holds the raw records.")

with st.form("ask"):
    question = st.text_input("Your question", placeholder="which table has refund amounts")
    asked = st.form_submit_button("Search")

if asked:
    if not question.strip():
        st.warning("Type a question first.")
    else:
        try:
            with st.spinner("Searching and asking Nova Lite..."):
                result = rag.ask(pipeline(), question, None if layer == ANY else layer,
                                 None if area == ANY else area)
        except rag.si.SearchError as err:
            st.error(f"The search is not available: {err}")
        except Exception as err:  # noqa: BLE001 - show it on the page instead of a traceback
            st.error(f"Something failed: {type(err).__name__}: {err}")
        else:
            st.subheader(f"Top {rag.TOP_K} tables")
            rows = rag.table_rows(result["docs"])
            if rows:
                st.dataframe(rows, hide_index=True, width="stretch")
            else:
                st.info("The search found no tables with these filters.")
            st.subheader("Answer")
            st.markdown(result["answer"])
            if result["invented"]:
                st.warning("The answer names a table that was not among the 5 found: "
                           + ", ".join(result["invented"]) + ". Do not trust it.")
