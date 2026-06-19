"""AgentRunner — glues a LangChain agent to Kafka + the registry.

Design (faithful to Agentic Mesh Ch.9/10), interrupt-based:

  * Each agent owns one Kafka topic (named after the agent).
  * The agent is a `create_agent` graph with an `InMemorySaver` checkpointer.
    `thread_id = conversation_id` — the shared, mesh-wide conversation key.
  * `send_to_agent` is registered with `HumanInTheLoopMiddleware` so that every
    call **interrupts** the graph instead of executing. The "human" answering
    on behalf of the tool is simply another agent replying over Kafka.
  * Flow per turn:  invoke → interrupt(s) → publish a Kafka message per pending
    `send_to_agent` (tagged with the tool_call id = `step_id`) → *forget*.
    When every reply for that batch has arrived, **resume** the graph once with
    one `respond` decision per call (in order). Repeat until the graph finishes.
  * No parked worker thread blocks on a reply: state lives in the checkpointer,
    so the worker is free between turns.
  * Messages on the wire stay small (just the prompt); cross-agent context lives
    in the registry and is fetched when a new task arrives (book: "the first
    thing an agent does is retrieve the conversation history").

The same runner also handles goal-oriented **workspace** mode (Ch.10). The agent
subscribes to its own point-to-point topic *and* any workspace topics; the source
topic of each message is the only switch:

  * Own topic → task delegation as above.
  * Workspace topic → first an LLM **decide-to-respond** gate (structured output)
    over the goal's shared feed; if it elects to respond, the agent runs the same
    create_agent graph and posts its contribution back to the workspace (which is
    its `reply_to`). It may still delegate point-to-point mid-plan.

Context differs by mode. Point-to-point seeds one owner's (sanitized) trajectory,
once, on first contact. Workspace has no single owner: the durable "super-context"
is the goal's shared feed in the registry, so a workspace response runs on a
**fresh thread** (`goal_id:message_id`) seeded with the *full current feed* every
time — the feed is the memory, the checkpoint is just that response's scratch.
"""
from __future__ import annotations

import queue
import sqlite3
import threading
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Callable

from langchain.agents import create_agent
from langchain.agents.middleware import HumanInTheLoopMiddleware, TodoListMiddleware
from langchain.chat_models import init_chat_model
from langchain.messages import AIMessage, AnyMessage, HumanMessage, SystemMessage
from langchain.tools import tool
from langgraph.checkpoint.sqlite import SqliteSaver
from langgraph.types import Command
from pydantic import BaseModel

from .kafka_bus import make_consumer, make_producer, publish, workspace_topic
from .models import AgentInfo, KafkaMessage, WorkspaceMessage
from .registry_client import RegistryClient


class _RespondDecision(BaseModel):
    """Structured verdict from the workspace decide-to-respond gate."""
    respond: bool
    reason: str


@dataclass
class _Origin:
    """Where to send the final answer for a conversation we're working on.
    For a workspace response, goal_id/workspace_id are set and reply_to is the
    workspace topic; the answer is posted back as a workspace contribution."""
    reply_to: str | None
    reply_step_id: str | None
    goal_id: str | None = None
    workspace_id: str | None = None


@dataclass
class _Batch:
    """One outstanding fan-out of delegations awaiting replies (a gather)."""
    config: dict
    order: list[str]                       # step_ids in action-request order
    results: dict[str, str] = field(default_factory=dict)


class AgentRunner:
    def __init__(
        self,
        name: str,
        description: str,
        capabilities: list[str],
        system_prompt: str,
        domain_tools: list[Callable],
        model: str = "openai:gpt-4o-mini",
        workspaces: list[str] | None = None,
    ):
        self.name = name
        self.topic = name
        self.description = description
        self.capabilities = capabilities
        # Workspace topics this agent also subscribes to (goal-oriented mode).
        self._workspace_topics = [workspace_topic(w) for w in (workspaces or [])]

        self.registry = RegistryClient()
        self.producer = make_producer()

        # conversation-scoped bookkeeping, shared between consumer + worker threads
        self._lock = threading.Lock()
        self._origins: dict[str, _Origin] = {}      # conversation_id -> _Origin
        self._batches: dict[str, _Batch] = {}        # conversation_id -> active gather
        self._pending: dict[str, str] = {}           # step_id -> conversation_id
        self._jobs: queue.Queue[tuple[str, object]] = queue.Queue()

        # Register up front so the registry provisions our checkpoint store and
        # hands back its path; our LangGraph checkpointer writes through to it.
        reg = self.registry.register(
            AgentInfo(name=name, description=description,
                      capabilities=capabilities, topic=self.topic)
        )
        conn = sqlite3.connect(reg["checkpoint_path"], check_same_thread=False)
        conn.execute("PRAGMA journal_mode=WAL")  # let the registry read while we write
        checkpointer = SqliteSaver(conn)

        llm = init_chat_model(model, temperature=0)
        self._llm = llm                      # also used for the decide-to-respond gate
        tools = self._build_tools(domain_tools)
        self._agent = create_agent(
            model=llm,
            tools=tools,
            system_prompt=system_prompt,
            middleware=[
                # Gives the agent a write_todos tool + planning prompt for
                # multi-step delegation (todos live in graph state, persisted to
                # the checkpoint; the registry only relays the messages channel).
                TodoListMiddleware(),
                HumanInTheLoopMiddleware(
                    # Every delegation pauses the graph; the reply is supplied as
                    # the tool result via a `respond` decision on resume.
                    interrupt_on={"send_to_agent": {"allowed_decisions": ["respond"]}}
                ),
            ],
            checkpointer=checkpointer,
        )

    # ----- mesh-generic tools ------------------------------------------------
    def _build_tools(self, domain_tools: list[Callable]) -> list[Callable]:
        runner = self

        @tool
        def discover_agents() -> str:
            """List the other agents in the mesh you can delegate to, with their
            capabilities. Call this before send_to_agent to find the right agent."""
            agents = runner.registry.list_agents(exclude=runner.name)
            if not agents:
                return "No other agents are currently available."
            return "\n".join(
                f"- {a.name}: {a.description} (capabilities: {', '.join(a.capabilities)})"
                for a in agents
            )

        @tool
        def send_to_agent(target_agent: str, query: str) -> str:
            """Delegate a sub-task to another agent and get its answer back.
            target_agent must be one of the names from discover_agents().
            query is a small, self-contained instruction for that agent."""
            # Never executed: HITL middleware interrupts and the Kafka reply is
            # supplied as this tool's result on resume.
            return ""

        return [discover_agents, send_to_agent, *domain_tools]

    # ----- driving the graph (one turn at a time) ----------------------------
    @staticmethod
    def _last_tool_calls(messages: list[AnyMessage]) -> list[dict]:
        for m in reversed(messages):
            if isinstance(m, AIMessage) and m.tool_calls:
                return m.tool_calls
        return []

    def _drive(self, cid: str, config: dict, result: dict) -> None:
        """Either fan out the next batch of delegations, or finish the task."""
        if result.get("__interrupt__"):
            # The interrupted calls are exactly the send_to_agent tool calls on
            # the last AIMessage, in order — the same order decisions must follow.
            send_calls = [
                tc for tc in self._last_tool_calls(result["messages"])
                if tc["name"] == "send_to_agent"
            ]
            order = [tc["id"] for tc in send_calls]
            with self._lock:
                self._batches[cid] = _Batch(config=config, order=order)
                for sid in order:
                    self._pending[sid] = cid
            # Publish, then forget — replies wake us via the consumer thread.
            for tc in send_calls:
                target, query, sid = tc["args"]["target_agent"], tc["args"]["query"], tc["id"]
                print(f"[{self.name}] → delegating to {target} (step {sid[:8]}): {query}")
                publish(self.producer, target, KafkaMessage(
                    conversation_id=cid,
                    step_id=sid,
                    owner=self.name,
                    collaborator=target,
                    state="WORKING",
                    prompt=query,
                    reply_to=self.topic,
                ))
            return

        # No interrupt → the turn produced a final answer. The checkpointer has
        # already persisted the full trajectory; no manual bookkeeping needed.
        answer = result["messages"][-1].content
        with self._lock:
            origin = self._origins.pop(cid, None)
        print(f"[{self.name}] task complete (conv {cid[:8]})")
        if origin and origin.goal_id:
            # Workspace contribution: append to the goal feed (the durable
            # super-context) FIRST, then broadcast it on the workspace topic.
            self._post_to_workspace(origin, answer)
        elif origin and origin.reply_to:
            publish(self.producer, origin.reply_to, KafkaMessage(
                conversation_id=cid,
                step_id=origin.reply_step_id,
                owner=self.name,
                collaborator=self.name,
                state="REPLY",
                results=answer,
                complete_timestamp=datetime.now(timezone.utc).isoformat(),
            ))

    def _post_to_workspace(self, origin: _Origin, content: str) -> None:
        """Write a contribution to the goal feed and broadcast it (feed first, so
        any agent that re-engages sees a complete super-context)."""
        mid = str(uuid.uuid4())
        self.registry.append_workspace_message(origin.goal_id, WorkspaceMessage(
            workspace_id=origin.workspace_id or "",
            goal_id=origin.goal_id,
            message_id=mid,
            participant_id=self.name,
            content=content,
        ))
        publish(self.producer, origin.reply_to, KafkaMessage(
            conversation_id=origin.goal_id,
            goal_id=origin.goal_id,
            message_id=mid,
            owner=self.name,
            collaborator=origin.reply_to,
            state="WORKING",
            prompt=content,
            reply_to=origin.reply_to,
            complete_timestamp=datetime.now(timezone.utc).isoformat(),
        ))
        print(f"[{self.name}] → posted to workspace (goal {origin.goal_id[:8]})")

    def _start_task(self, msg: KafkaMessage) -> None:
        cid = msg.conversation_id
        config = {"configurable": {"thread_id": cid}}
        with self._lock:
            self._origins[cid] = _Origin(msg.reply_to, msg.step_id)
        print(f"[{self.name}] new task (conv {cid[:8]}): {msg.prompt}")

        # On first contact with this conversation, fetch the owner's trajectory
        # from the registry as context (book Ch.10). The registry sanitizes it
        # (owner's AI turns relayed as named human messages, no tool scaffolding),
        # so there are no dangling tool_calls. Continuity within our own thread is
        # carried by the checkpointer, so we only seed when our store is empty.
        messages: list[AnyMessage] = []
        if msg.owner and msg.owner != "user":
            seen = self._agent.get_state(config).values.get("messages")
            if not seen:
                for h in self.registry.get_history(cid, agent=msg.owner, relay=True):
                    messages.append(
                        HumanMessage(content=h.content, name=h.name)
                        if h.name else HumanMessage(content=h.content)
                    )
        messages.append(HumanMessage(msg.prompt or ""))

        result = self._agent.invoke({"messages": messages}, config=config)
        self._drive(cid, config, result)

    def _start_workspace_response(self, msg: KafkaMessage, workspace_id: str) -> None:
        """Respond to a workspace message: a fresh thread seeded with the *full*
        current goal feed (the super-context), posting back to the workspace."""
        # Fresh thread per response so re-engagement always reflects the latest
        # feed — no stale private checkpoint, no dedup bookkeeping needed.
        cid = f"{msg.goal_id}:{msg.message_id}"
        config = {"configurable": {"thread_id": cid}}
        with self._lock:
            self._origins[cid] = _Origin(
                reply_to=msg.reply_to, reply_step_id=None,
                goal_id=msg.goal_id, workspace_id=workspace_id,
            )
        print(f"[{self.name}] responding in workspace (goal {msg.goal_id[:8]})")

        # The whole goal feed is the shared context. Each prior post becomes a
        # named human message (the user's stays anonymous); the triggering message
        # is already in the feed (posters append before publishing).
        messages: list[AnyMessage] = []
        seen_ids = set()
        for wm in self.registry.get_workspace_messages(msg.goal_id):
            seen_ids.add(wm.message_id)
            if wm.participant_id == "user":
                messages.append(HumanMessage(content=wm.content))
            else:
                messages.append(HumanMessage(content=wm.content, name=wm.participant_id))
        if msg.message_id not in seen_ids:        # safety against a feed/publish race
            messages.append(HumanMessage(content=msg.prompt or "", name=msg.owner))

        result = self._agent.invoke({"messages": messages}, config=config)
        self._drive(cid, config, result)

    # ----- workspace decide-to-respond ---------------------------------------
    def _handle_workspace(self, msg: KafkaMessage) -> None:
        if msg.owner == self.name:                 # never react to our own posts
            return
        goal = self.registry.get_goal(msg.goal_id)
        if goal.state == "complete":               # closed goals accept nothing
            return
        feed = self.registry.get_workspace_messages(msg.goal_id)
        if not self._should_respond(goal, feed, msg):
            print(f"[{self.name}] decided NOT to respond (goal {msg.goal_id[:8]})")
            return
        self._start_workspace_response(msg, goal.workspace_id)

    def _should_respond(self, goal, feed: list, msg: KafkaMessage) -> bool:
        """LLM relevance gate (structured output): is there a sub-task for *this*
        agent's capability that isn't already covered in the feed?"""
        transcript = "\n".join(f"{m.participant_id}: {m.content}" for m in feed) or "(empty)"
        gate = self._llm.with_structured_output(_RespondDecision)
        try:
            verdict = gate.invoke([
                SystemMessage(
                    f"You are {self.name}. {self.description} "
                    f"Your capabilities: {', '.join(self.capabilities)}.\n"
                    "You are one of several specialist agents subscribed to a shared "
                    "workspace, collaborating on a multi-part goal with NO central "
                    "coordinator. Each specialist handles only its own part.\n"
                    "Decide: does the goal include a sub-task within YOUR capability "
                    "that has NOT yet been provided in the workspace so far? Respond "
                    "true only if you should contribute that part; false if your part "
                    "is already covered or the goal needs nothing from you."
                ),
                HumanMessage(
                    f"GOAL: {goal.name} — {goal.description}\n\n"
                    f"WORKSPACE SO FAR:\n{transcript}\n\n"
                    f"NEW MESSAGE from {msg.owner}: {msg.prompt}"
                ),
            ])
            print(f"[{self.name}] gate: respond={verdict.respond} — {verdict.reason}")
            return verdict.respond
        except Exception as e:
            print(f"[{self.name}] gate error, not responding: {e!r}")
            return False

    def _resume(self, cid: str) -> None:
        with self._lock:
            batch = self._batches.pop(cid)
        decisions = [
            {"type": "respond", "message": batch.results[sid]} for sid in batch.order
        ]
        print(f"[{self.name}] ← all {len(decisions)} repl(y/ies) in (conv {cid[:8]}); resuming")
        result = self._agent.invoke(
            Command(resume={"decisions": decisions}), config=batch.config
        )
        self._drive(cid, batch.config, result)

    # ----- threads -----------------------------------------------------------
    def _consumer_loop(self):
        topics = [self.topic, *self._workspace_topics]
        consumer = make_consumer(*topics, group_id=f"{self.name}-group")
        print(f"[{self.name}] listening on topics {topics}")
        for record in consumer:
            msg = KafkaMessage(**record.value)
            # Source topic is the switch: a workspace topic → decide-to-respond;
            # our own topic → task delegation (or a reply to one of ours).
            if record.topic != self.topic:
                self._jobs.put(("ws", msg))
                continue
            if msg.state == "REPLY" and msg.step_id:
                ready_cid = None
                with self._lock:
                    cid = self._pending.pop(msg.step_id, None)
                    batch = self._batches.get(cid) if cid else None
                    if batch is not None:
                        batch.results[msg.step_id] = msg.results or ""
                        if all(s in batch.results for s in batch.order):
                            ready_cid = cid
                if cid is not None:
                    print(f"[{self.name}] ← reply from {msg.collaborator} (step {msg.step_id[:8]})")
                    if ready_cid is not None:
                        self._jobs.put(("resume", ready_cid))
                    continue
            self._jobs.put(("task", msg))

    def _worker_loop(self):
        while True:
            kind, payload = self._jobs.get()
            try:
                if kind == "task":
                    self._start_task(payload)            # type: ignore[arg-type]
                elif kind == "ws":
                    self._handle_workspace(payload)      # type: ignore[arg-type]
                else:
                    self._resume(payload)                # type: ignore[arg-type]
            except Exception as e:  # keep the agent alive across failures
                print(f"[{self.name}] ERROR ({kind}): {e!r}")

    # ----- lifecycle ---------------------------------------------------------
    def start(self):
        # (Registration + checkpoint-store wiring happened in __init__.)
        threading.Thread(target=self._consumer_loop, daemon=True).start()
        threading.Thread(target=self._worker_loop, daemon=True).start()
        print(f"[{self.name}] registered and running. Ctrl-C to stop.")
        threading.Event().wait()  # block main thread forever
