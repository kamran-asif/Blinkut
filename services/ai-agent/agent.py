"""
Blinkut Flash Sale — Python LangGraph RAG Agentic AI Ops Service.

Optional scale-mode microservice launched via `docker-compose.scale.yml`.
Connects to Gateway telemetry, runs a typed LangGraph StateGraph:
  classify -> retrieve_docs -> fetch_metrics -> synthesize
"""

import os
from typing import TypedDict, List, Dict, Any
import httpx
from fastapi import FastAPI
from pydantic import BaseModel
from langgraph.graph import StateGraph, END

GATEWAY_URL = os.getenv("GATEWAY_URL", "http://gateway:3000").rstrip("/")

DOCS = [
    {"source": "ARCHITECTURE.md#consistency", "text": "Inventory uses strong single-writer consistency per (store_id, product_id) with TTL reservations for zero oversell."},
    {"source": "ARCHITECTURE.md#scaling", "text": "At 10x scale, add Redis 7 for rate limiting/caching, Apache Kafka for partitioned events, and Elasticsearch 8 for catalog/log search."},
    {"source": "docs/events.md#dlq", "text": "Messages failing max_retries move to the Dead-Letter Queue (DLQ) and can be replayed with optional payload patching."},
]


class AgentState(TypedDict):
    question: str
    intent: str
    rag_sources: List[Dict[str, str]]
    telemetry: Dict[str, Any]
    answer: str


def classify(state: AgentState) -> AgentState:
    q = state["question"].lower()
    if "dlq" in q or "poison" in q:
        state["intent"] = "dlq_triage"
    elif "restock" in q or "velocity" in q:
        state["intent"] = "restock_planning"
    elif "scale" in q or "kafka" in q or "redis" in q or "elastic" in q:
        state["intent"] = "scaling_architecture"
    else:
        state["intent"] = "incident_diagnosis"
    return state


def retrieve_docs(state: AgentState) -> AgentState:
    q_words = set(state["question"].lower().split())
    hits = [d for d in DOCS if any(w in d["text"].lower() for w in q_words if len(w) > 2)]
    state["rag_sources"] = hits or DOCS[:2]
    return state


async def fetch_metrics(state: AgentState) -> AgentState:
    async with httpx.AsyncClient(timeout=3.0) as client:
        stats = (await client.get(f"{GATEWAY_URL}/api/broker/stats")).json()
        dlq = (await client.get(f"{GATEWAY_URL}/api/dlq")).json()
    state["telemetry"] = {
        "events_published": stats.get("topics", {}).get("blinkut.events", {}).get("count", 0),
        "dlq_pending": stats.get("dlq_pending", 0),
        "dlq_count": dlq.get("count", 0),
        "reclaimed_total": stats.get("reclaimed_total", 0),
    }
    return state


def synthesize(state: AgentState) -> AgentState:
    t = state["telemetry"]
    sources = ", ".join(s["source"] for s in state["rag_sources"])
    state["answer"] = (
        f"[LangGraph RAG · {state['intent']}] "
        f"Events: {t.get('events_published', 0)}, DLQ pending: {t.get('dlq_pending', 0)}, "
        f"Reclaimed leases: {t.get('reclaimed_total', 0)}. "
        f"Grounded in: {sources}."
    )
    return state


builder = StateGraph(AgentState)
builder.add_node("classify", classify)
builder.add_node("retrieve_docs", retrieve_docs)
builder.add_node("fetch_metrics", fetch_metrics)
builder.add_node("synthesize", synthesize)
builder.set_entry_point("classify")
builder.add_edge("classify", "retrieve_docs")
builder.add_edge("retrieve_docs", "fetch_metrics")
builder.add_edge("fetch_metrics", "synthesize")
builder.add_edge("synthesize", END)
graph = builder.compile()

app = FastAPI(title="Blinkut LangGraph RAG Agent")


class AskRequest(BaseModel):
    question: str


@app.get("/health")
async def health():
    return {"status": "ok", "engine": "langgraph-rag"}


@app.post("/ask")
async def ask(req: AskRequest):
    return await graph.ainvoke(
        {"question": req.question, "intent": "", "rag_sources": [], "telemetry": {}, "answer": ""}
    )
