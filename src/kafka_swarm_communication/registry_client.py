"""Thin HTTP client agents use to talk to the registry service."""
import os
import httpx

from .models import AgentInfo, StoredMessage

REGISTRY_URL = os.environ.get("REGISTRY_URL", "http://localhost:8000")


class RegistryClient:
    def __init__(self, base_url: str = REGISTRY_URL):
        self._http = httpx.Client(base_url=base_url, timeout=10.0)

    def register(self, info: AgentInfo) -> dict:
        """Register and receive the agent's provisioned checkpoint-store path."""
        resp = self._http.post("/agents/register", json=info.model_dump())
        resp.raise_for_status()
        return resp.json()

    def list_agents(self, exclude: str | None = None) -> list[AgentInfo]:
        params = {"exclude": exclude} if exclude else {}
        resp = self._http.get("/agents", params=params)
        resp.raise_for_status()
        return [AgentInfo(**a) for a in resp.json()]

    def get_history(
        self, cid: str, agent: str | None = None, relay: bool = False
    ) -> list[StoredMessage]:
        """Conversation history from the checkpoint store(s). `agent` scopes it to
        one agent's store. `relay=True` returns the sanitized view for handing to
        another agent; default is the faithful view (real types + tool_calls)."""
        params: dict = {}
        if agent:
            params["agent"] = agent
        if relay:
            params["relay"] = "true"
        resp = self._http.get(f"/conversations/{cid}", params=params)
        resp.raise_for_status()
        return [StoredMessage(**m) for m in resp.json()]
