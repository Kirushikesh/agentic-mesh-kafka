"""Thin HTTP client agents use to talk to the registry service."""
import os
import httpx

from .models import AgentInfo, Goal, StoredMessage, WorkspaceMessage

REGISTRY_URL = os.environ.get("REGISTRY_URL", "http://localhost:8000")


class RegistryClient:
    def __init__(self, base_url: str = REGISTRY_URL):
        self._http = httpx.Client(base_url=base_url, timeout=10.0)

    def register(self, info: AgentInfo) -> None:
        self._http.post("/agents/register", json=info.model_dump())

    def list_agents(self, exclude: str | None = None) -> list[AgentInfo]:
        params = {"exclude": exclude} if exclude else {}
        resp = self._http.get("/agents", params=params)
        resp.raise_for_status()
        return [AgentInfo(**a) for a in resp.json()]

    def create_conversation(self) -> str:
        resp = self._http.post("/conversations")
        resp.raise_for_status()
        return resp.json()["conversation_id"]

    def get_history(self, cid: str) -> list[StoredMessage]:
        resp = self._http.get(f"/conversations/{cid}")
        resp.raise_for_status()
        return [StoredMessage(**m) for m in resp.json()]

    def append(self, cid: str, msg: StoredMessage) -> None:
        self._http.post(f"/conversations/{cid}/messages", json=msg.model_dump())

    # ----- workspaces / goals -------------------------------------------- #
    def create_goal(self, name: str, description: str) -> Goal:
        resp = self._http.post(
            "/goals", params={"name": name, "description": description}
        )
        resp.raise_for_status()
        return Goal(**resp.json())

    def get_goal(self, goal_id: str) -> Goal:
        resp = self._http.get(f"/goals/{goal_id}")
        resp.raise_for_status()
        return Goal(**resp.json())

    def set_goal_state(self, goal_id: str, state: str) -> None:
        self._http.patch(f"/goals/{goal_id}/state", params={"state": state})

    def get_workspace_messages(self, goal_id: str) -> list[WorkspaceMessage]:
        resp = self._http.get(f"/goals/{goal_id}/messages")
        resp.raise_for_status()
        return [WorkspaceMessage(**m) for m in resp.json()]

    def append_workspace_message(self, goal_id: str, msg: WorkspaceMessage) -> None:
        self._http.post(f"/goals/{goal_id}/messages", json=msg.model_dump())
