"""Lightweight registry service — the mesh's system of record.

Mirrors the Agentic Mesh registry (Chapter 9/10): stores the agent roster (for
discovery) and is the system of record for conversations. Rather than keeping a
hand-fed copy of every message, the registry **owns the persistence**: on
registration it provisions a SQLite checkpoint store for the agent and hands
back the path. The agent's LangGraph checkpointer writes its trajectory there;
the registry reads it back on demand. One file per agent → each agent is the
sole writer of its own store, the registry is a pure reader.

Run with:  uv run uvicorn kafka_swarm_communication.registry:app --port 8000
"""
import os
import sqlite3
import uuid
from pathlib import Path

from fastapi import FastAPI, HTTPException
from langgraph.checkpoint.sqlite import SqliteSaver

from .models import AgentInfo, Goal, StoredMessage, WorkspaceMessage

CHECKPOINT_DIR = Path(os.environ.get("CHECKPOINT_DIR", "data/checkpoints"))

app = FastAPI(title="Agentic Mesh Registry")

# name -> AgentInfo
_agents: dict[str, AgentInfo] = {}
# goal_id -> Goal  (goal-oriented workspace mode)
_goals: dict[str, Goal] = {}
# goal_id -> ordered list of workspace messages
_workspace_messages: dict[str, list[WorkspaceMessage]] = {}


def _store_path(name: str) -> str:
    return str((CHECKPOINT_DIR / f"{name}.sqlite").resolve())


def _read_raw(name: str, cid: str) -> list:
    """The raw LangChain message objects in an agent's checkpoint for a thread.

    A fresh connection per read so the (separate, long-lived) writer's latest
    committed state is always visible — important for the UI polling pattern.
    """
    path = _store_path(name)
    if not os.path.exists(path):
        return []
    conn = sqlite3.connect(path, check_same_thread=False)
    try:
        tup = SqliteSaver(conn).get_tuple({"configurable": {"thread_id": cid}})
    except Exception:
        return []
    finally:
        conn.close()
    return tup.checkpoint.get("channel_values", {}).get("messages", []) if tup else []


def _raw_view(messages: list) -> list[StoredMessage]:
    """Faithful view for observability / a UI: real types and tool_calls kept,
    so a poller can tell 'AI message with content and no tool_calls = done'."""
    out: list[StoredMessage] = []
    for m in messages:
        content = m.content if isinstance(m.content, str) else str(m.content)
        out.append(StoredMessage(
            type=getattr(m, "type", "ai"),
            content=content,
            name=getattr(m, "name", None),
            tool_calls=getattr(m, "tool_calls", None) or None,
            tool_call_id=getattr(m, "tool_call_id", None),
        ))
    return out


def _relay_view(messages: list, source_agent: str) -> list[StoredMessage]:
    """Make an agent's trajectory safe to hand to *another* agent as context.

    A naive dump would include the source's pending tool-call AI messages — the
    receiver's loop would then see hanging tool_calls and refuse to proceed. So
    we keep only the conversational substance:
      * original human messages, unchanged (no name);
      * content-bearing AI messages, rewritten as human messages tagged with the
        source agent's name (tool_calls dropped);
      * everything else (tool messages, empty/pure-tool-call AI, system) skipped.
    """
    out: list[StoredMessage] = []
    for m in messages:
        mtype = getattr(m, "type", None)
        content = m.content if isinstance(m.content, str) else str(m.content)
        if mtype == "human":
            out.append(StoredMessage(type="human", content=content))
        elif mtype == "ai" and content.strip():
            out.append(StoredMessage(type="human", content=content, name=source_agent))
    return out


@app.on_event("startup")
def _startup() -> None:
    CHECKPOINT_DIR.mkdir(parents=True, exist_ok=True)


@app.post("/agents/register")
def register_agent(info: AgentInfo) -> dict:
    _agents[info.name] = info
    return {
        "status": "registered",
        "name": info.name,
        "checkpoint_path": _store_path(info.name),
    }


@app.get("/agents")
def list_agents(exclude: str | None = None) -> list[AgentInfo]:
    """Roster for discover_agents(). `exclude` drops the caller itself."""
    return [a for name, a in _agents.items() if name != exclude]


@app.get("/conversations/{cid}")
def get_conversation(
    cid: str, agent: str | None = None, relay: bool = False
) -> list[StoredMessage]:
    """The conversation's history, read from the checkpoint store(s).

    `agent` → that one agent's store (e.g. the UI polling the entry agent, or a
    collaborator fetching the owner's trajectory). Omitted → union across all.
    `relay=true` → sanitized for handing to *another agent* (AI turns become
    named human messages, tool scaffolding dropped). Default → faithful view for
    a UI/poller (real types + tool_calls preserved).
    """
    names = [agent] if agent else list(_agents)
    out: list[StoredMessage] = []
    for name in names:
        raw = _read_raw(name, cid)
        out.extend(_relay_view(raw, name) if relay else _raw_view(raw))
    return out


# ----- workspaces / goals (goal-oriented collaboration) ------------------- #
@app.post("/goals")
def create_goal(name: str, description: str, workspace_id: str | None = None) -> Goal:
    workspace_id = workspace_id or str(uuid.uuid4())
    goal = Goal(
        workspace_id=workspace_id,
        goal_id=str(uuid.uuid4()),
        name=name,
        description=description,
    )
    _goals[goal.goal_id] = goal
    _workspace_messages[goal.goal_id] = []
    return goal


@app.get("/goals/{goal_id}")
def get_goal(goal_id: str) -> Goal:
    if goal_id not in _goals:
        raise HTTPException(404, f"goal {goal_id} not found")
    return _goals[goal_id]


@app.patch("/goals/{goal_id}/state")
def set_goal_state(goal_id: str, state: str) -> Goal:
    if goal_id not in _goals:
        raise HTTPException(404, f"goal {goal_id} not found")
    _goals[goal_id].state = state
    return _goals[goal_id]


@app.get("/goals/{goal_id}/messages")
def get_workspace_messages(goal_id: str) -> list[WorkspaceMessage]:
    return _workspace_messages.get(goal_id, [])


@app.post("/goals/{goal_id}/messages")
def append_workspace_message(goal_id: str, msg: WorkspaceMessage) -> dict:
    _workspace_messages.setdefault(goal_id, []).append(msg)
    # First message moves a goal from ready -> working.
    if goal_id in _goals and _goals[goal_id].state == "ready":
        _goals[goal_id].state = "working"
    return {"status": "appended", "count": len(_workspace_messages[goal_id])}
