"""Lightweight registry service — the mesh's system of record.

Mirrors the Agentic Mesh registry (Chapter 9/10): stores the agent roster
(for discovery) and conversation history (so Kafka messages stay small and
receivers fetch context on demand). Pure in-memory demo scaffold — no auth,
no policies, no disk persistence.

Run with:  uv run uvicorn kafka_swarm_communication.registry:app --port 8000
"""
import uuid
from fastapi import FastAPI, HTTPException

from .models import AgentInfo, Goal, StoredMessage, WorkspaceMessage

app = FastAPI(title="Agentic Mesh Registry")

# name -> AgentInfo
_agents: dict[str, AgentInfo] = {}
# conversation_id -> ordered list of messages
_conversations: dict[str, list[StoredMessage]] = {}
# goal_id -> Goal
_goals: dict[str, Goal] = {}
# goal_id -> ordered list of workspace messages
_workspace_messages: dict[str, list[WorkspaceMessage]] = {}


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
