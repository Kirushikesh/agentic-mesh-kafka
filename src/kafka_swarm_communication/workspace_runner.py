"""WorkspaceAgent — goal-oriented collaboration over a shared Kafka topic.

This is the *workspace* counterpart to runner.AgentRunner (task-based, point-to-
point). Faithful to Agentic Mesh Ch. 10 "Workspaces":

  * Many agents subscribe to ONE shared workspace topic (pub/sub fan-out) — each
    agent uses a UNIQUE Kafka consumer group so it receives every message.
  * Messages are scoped by goal_id. There is NO orchestrator.
  * For each incoming message an agent first DECIDES TO RESPOND (LLM relevance
    check), then — only if relevant — does its part and posts the result back via
    the respond_to_workspace behavior.

Loop / message-storm prevention (the book's main caution):
  (a) never react to your own messages (sender-id blocklist);
  (b) an LLM relevance gate that says NO if the agent's slice is already covered;
  (c) a hard per-goal response cap as a deterministic backstop.
"""
from __future__ import annotations

import json
import threading
import uuid
from typing import Callable

from langchain.chat_models import init_chat_model
from langchain.messages import AIMessage, HumanMessage, SystemMessage, ToolMessage

from .kafka_bus import make_consumer, make_producer, publish, workspace_topic
from .models import AgentInfo, Goal, WorkspaceMessage
from .registry_client import RegistryClient

MAX_RESPONSES_PER_GOAL = 1   # backstop: each agent contributes at most once per goal


class WorkspaceAgent:
    def __init__(
        self,
        name: str,
        description: str,
        capabilities: list[str],
        system_prompt: str,
        domain_tools: list[Callable],
        workspace_id: str,
        model: str = "openai:gpt-4o-mini",
    ):
        self.name = name
        self.description = description
        self.capabilities = capabilities
        self.system_prompt = system_prompt
        self.workspace_id = workspace_id
        self.topic = workspace_topic(workspace_id)

        self.registry = RegistryClient()
        self.producer = make_producer()

        self._llm = init_chat_model(model, temperature=0)
        self._tools = {t.name: t for t in domain_tools}
        self._llm_tools = self._llm.bind_tools(domain_tools) if domain_tools else self._llm
        self._responses: dict[str, int] = {}   # goal_id -> count

    # ----- decide to respond -------------------------------------------------
    def _should_respond(self, goal: Goal, history: list[WorkspaceMessage],
                        msg: WorkspaceMessage) -> bool:
        transcript = "\n".join(f"{m.participant_id}: {m.content}" for m in history) or "(empty)"
        decision = self._llm.invoke([
            SystemMessage(
                f"You are {self.name}. {self.description} "
                f"Your capabilities: {', '.join(self.capabilities)}.\n"
                "You are one of several specialist agents subscribed to a shared "
                "workspace, collaborating on a multi-part goal with NO central "
                "coordinator. The goal may ask for several things; each specialist "
                "handles only its own part.\n"
                "Decide: does the goal include a sub-task that falls within YOUR "
                "capability and has NOT yet been provided in the workspace so far? "
                "If yes, you should contribute that part (respond true). If your part "
                "is already covered or the goal needs nothing from you, respond false.\n"
                'Reply with strict JSON: {"respond": true|false, "reason": "..."}'
            ),
            HumanMessage(
                f"GOAL: {goal.name} — {goal.description}\n\n"
                f"WORKSPACE SO FAR:\n{transcript}\n\n"
                f"NEW MESSAGE from {msg.participant_id}: {msg.content}"
            ),
        ])
        try:
            text = decision.content if isinstance(decision.content, str) else str(decision.content)
            verdict = json.loads(text[text.index("{"): text.rindex("}") + 1])
            return bool(verdict.get("respond"))
        except (ValueError, json.JSONDecodeError):
            return "yes" in str(decision.content).lower()[:20]

    # ----- produce a contribution (domain-tool loop) -------------------------
    def _produce(self, goal: Goal, msg: WorkspaceMessage) -> str:
        # A workspace persona derived from capabilities — NOT the task-based
        # orchestrator prompt (which tells some agents to delegate via tools that
        # don't exist here). Each agent contributes only its own slice.
        messages = [
            SystemMessage(
                f"You are {self.name}. {self.description} "
                f"Your capabilities: {', '.join(self.capabilities)}.\n"
                "You are collaborating with other specialist agents in a shared "
                "workspace on a multi-part goal. Contribute ONLY the part that matches "
                "your capability, using your tools. Output just your part as a concise "
                "result. Do NOT address the other parts of the goal (those are handled "
                "by other agents), do NOT add a 'next steps' section, and do NOT "
                "apologize or add filler."
            ),
            HumanMessage(f"GOAL: {goal.name} — {goal.description}\n\nREQUEST: {msg.content}"),
        ]
        # Minimal tool-calling loop (mirrors runner.py's graph, kept inline).
        for _ in range(6):
            ai = self._llm_tools.invoke(messages)
            messages.append(ai)
            if not getattr(ai, "tool_calls", None):
                return ai.content
            for tc in ai.tool_calls:
                tool = self._tools.get(tc["name"])
                result = str(tool.invoke(tc["args"])) if tool else f"Unknown tool {tc['name']}"
                messages.append(ToolMessage(content=result, tool_call_id=tc["id"]))
        return messages[-1].content if isinstance(messages[-1], AIMessage) else ""

    def _respond_to_workspace(self, goal: Goal, content: str) -> None:
        reply = WorkspaceMessage(
            workspace_id=self.workspace_id,
            goal_id=goal.goal_id,
            message_id=str(uuid.uuid4()),
            participant_id=self.name,
            content=content,
        )
        self.registry.append_workspace_message(goal.goal_id, reply)
        publish(self.producer, self.topic, reply)
        print(f"[{self.name}] → posted to workspace (goal {goal.goal_id[:8]})")

    # ----- consume the shared workspace topic --------------------------------
    def _handle(self, msg: WorkspaceMessage) -> None:
        if msg.participant_id == self.name:
            return                                   # (a) ignore own messages
        if self._responses.get(msg.goal_id, 0) >= MAX_RESPONSES_PER_GOAL:
            return                                   # (c) per-goal response cap
        goal = self.registry.get_goal(msg.goal_id)
        if goal.state == "complete":
            return
        history = self.registry.get_workspace_messages(msg.goal_id)
        if not self._should_respond(goal, history, msg):
            print(f"[{self.name}] decided NOT to respond (goal {msg.goal_id[:8]})")
            return
        print(f"[{self.name}] decided to respond (goal {msg.goal_id[:8]})")
        contribution = self._produce(goal, msg)
        self._respond_to_workspace(goal, contribution)
        self._responses[msg.goal_id] = self._responses.get(msg.goal_id, 0) + 1

    def start(self):
        self.registry.register(
            AgentInfo(
                name=self.name,
                description=self.description,
                capabilities=self.capabilities,
                topic=self.topic,
            )
        )
        # Unique consumer group => pub/sub fan-out (every agent gets every message).
        group = f"{self.name}-ws-{uuid.uuid4().hex[:8]}"
        consumer = make_consumer(self.topic, group_id=group)
        print(f"[{self.name}] joined workspace '{self.topic}', listening. Ctrl-C to stop.")
        for record in consumer:
            try:
                self._handle(WorkspaceMessage(**record.value))
            except Exception as e:
                print(f"[{self.name}] ERROR handling workspace message: {e!r}")


def run(agent_name: str, workspace_id: str):
    from .agents import AGENTS
    cfg = AGENTS[agent_name]
    WorkspaceAgent(
        name=cfg["name"],
        description=cfg["description"],
        capabilities=cfg["capabilities"],
        system_prompt=cfg["system_prompt"],
        domain_tools=cfg["domain_tools"],
        workspace_id=workspace_id,
    ).start()
