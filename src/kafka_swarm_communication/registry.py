"""Lightweight registry service — the mesh's system of record.

Mirrors the Agentic Mesh registry (Chapter 9/10): stores the agent roster
(for discovery) and conversation history (so Kafka messages stay small and
receivers fetch context on demand). Pure in-memory demo scaffold — no auth,
no policies, no disk persistence.

Run with:  uv run uvicorn kafka_swarm_communication.registry:app --port 8000
"""
import uuid
from fastapi import FastAPI, HTTPException

from .models import AgentInfo, StoredMessage

app = FastAPI(title="Agentic Mesh Registry")

# name -> AgentInfo
_agents: dict[str, AgentInfo] = {}
# conversation_id -> ordered list of messages
_conversations: dict[str, list[StoredMessage]] = {}


@app.post("/agents/register")
def register_agent(info: AgentInfo) -> dict:
    _agents[info.name] = info
    return {"status": "registered", "name": info.name}


@app.get("/agents")
def list_agents(exclude: str | None = None) -> list[AgentInfo]:
    """Roster for discover_agents(). `exclude` drops the caller itself."""
    return [a for name, a in _agents.items() if name != exclude]


@app.post("/conversations")
def create_conversation() -> dict:
    cid = str(uuid.uuid4())
    _conversations[cid] = []
    return {"conversation_id": cid}


@app.get("/conversations/{cid}")
def get_conversation(cid: str) -> list[StoredMessage]:
    if cid not in _conversations:
        raise HTTPException(404, f"conversation {cid} not found")
    return _conversations[cid]


@app.post("/conversations/{cid}/messages")
def append_message(cid: str, msg: StoredMessage) -> dict:
    # Auto-create on first write so agents needn't pre-register conversations.
    _conversations.setdefault(cid, []).append(msg)
    return {"status": "appended", "count": len(_conversations[cid])}
