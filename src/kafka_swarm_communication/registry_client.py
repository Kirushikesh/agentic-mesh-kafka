"""Thin HTTP client agents use to talk to the registry service."""
import os
import httpx

from .models import AgentInfo, StoredMessage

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
