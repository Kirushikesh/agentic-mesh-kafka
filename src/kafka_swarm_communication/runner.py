"""AgentRunner — glues a LangGraph agent to Kafka + the registry.

Design (faithful to Agentic Mesh Ch.10):
  * Each agent owns one Kafka topic (named after the agent).
  * A *consumer thread* reads that topic and classifies each envelope:
        - REPLY whose step_id matches an outstanding send_to_agent  -> wake the
          blocked worker via a threading.Event (correlation by step_id).
        - otherwise it's a new task            -> hand to the worker queue.
  * A *worker thread* runs tasks one at a time through the LangGraph graph.
  * send_to_agent is executed inside the graph's tool_node, using the LangGraph
    tool_call["id"] as the step_id — the exact correlation key the book describes.
  * Messages on the wire stay small (just the prompt); background context lives
    in the registry and is fetched per task.
"""
from __future__ import annotations

import operator
import queue
import threading
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Annotated, Callable

from typing_extensions import TypedDict

from langchain.chat_models import init_chat_model
from langchain.messages import (
    AIMessage,
    AnyMessage,
    HumanMessage,
    SystemMessage,
    ToolMessage,
)
from langchain.tools import tool
from langgraph.graph import StateGraph, START, END

from .kafka_bus import make_consumer, make_producer, publish
from .models import AgentInfo, KafkaMessage, StoredMessage
from .registry_client import RegistryClient

REPLY_TIMEOUT_S = 120


class _State(TypedDict):
    messages: Annotated[list[AnyMessage], operator.add]


@dataclass
class _TaskCtx:
    conversation_id: str
    interaction_id: str


@dataclass
class _Pending:
    event: threading.Event
    result: str | None = None


class AgentRunner:
    def __init__(
        self,
        name: str,
        description: str,
        capabilities: list[str],
        system_prompt: str,
        domain_tools: list[Callable],
        model: str = "openai:gpt-4o-mini",
    ):
        self.name = name
        self.topic = name
        self.description = description
        self.capabilities = capabilities
        self.system_prompt = system_prompt

        self.registry = RegistryClient()
        self.producer = make_producer()

        self._pending: dict[str, _Pending] = {}
        self._pending_lock = threading.Lock()
        self._tasks: queue.Queue[KafkaMessage] = queue.Queue()
        self._current: _TaskCtx | None = None

        self._model = init_chat_model(model, temperature=0)
        self._build_tools(domain_tools)
        self._graph = self._build_graph()

    # ----- mesh-generic tools ------------------------------------------------
    def _build_tools(self, domain_tools: list[Callable]):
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
            query is a small, self-contained instruction for that agent.
            (Execution is intercepted by the runner — see _tool_node.)"""
            return ""  # real impl lives in _tool_node, keyed on tool_call id

        self._discover = discover_agents
        self._send = send_to_agent
        self._domain_by_name = {t.name: t for t in domain_tools}
        self._all_tools = [discover_agents, send_to_agent, *domain_tools]
        self._model_with_tools = self._model.bind_tools(self._all_tools)

    # ----- graph -------------------------------------------------------------
    def _build_graph(self):
        def llm_call(state: _State):
            msgs = [SystemMessage(self.system_prompt), *state["messages"]]
            return {"messages": [self._model_with_tools.invoke(msgs)]}

        def tool_node(state: _State):
            out: list[ToolMessage] = []
            for tc in state["messages"][-1].tool_calls:
                name, args, tcid = tc["name"], tc["args"], tc["id"]
                if name == "send_to_agent":
                    content = self._delegate(
                        step_id=tcid,
                        target=args["target_agent"],
                        query=args["query"],
                    )
                elif name == "discover_agents":
                    content = self._discover.invoke(args)
                elif name in self._domain_by_name:
                    content = str(self._domain_by_name[name].invoke(args))
                else:
                    content = f"Unknown tool: {name}"
                out.append(ToolMessage(content=content, tool_call_id=tcid))
            return {"messages": out}

        def should_continue(state: _State):
            return "tools" if state["messages"][-1].tool_calls else END

        g = StateGraph(_State)
        g.add_node("llm", llm_call)
        g.add_node("tools", tool_node)
        g.add_edge(START, "llm")
        g.add_conditional_edges("llm", should_continue, ["tools", END])
        g.add_edge("tools", "llm")
        return g.compile()

    # ----- agent-to-agent delegation (blocks on step_id reply) ---------------
    def _delegate(self, step_id: str, target: str, query: str) -> str:
        ctx = self._current
        ev = _Pending(threading.Event())
        with self._pending_lock:
            self._pending[step_id] = ev

        msg = KafkaMessage(
            conversation_id=ctx.conversation_id,
            interaction_id=ctx.interaction_id,
            step_id=step_id,
            owner=self.name,
            collaborator=target,
            state="WORKING",
            prompt=query,
            reply_to=self.topic,
        )
        print(f"[{self.name}] → delegating to {target} (step {step_id[:8]}): {query}")
        publish(self.producer, target, msg)

        if not ev.event.wait(timeout=REPLY_TIMEOUT_S):
            with self._pending_lock:
                self._pending.pop(step_id, None)
            return f"ERROR: timed out waiting for {target} to reply."
        with self._pending_lock:
            self._pending.pop(step_id, None)
        print(f"[{self.name}] ← reply from {target} (step {step_id[:8]})")
        return ev.result or ""

    # ----- threads -----------------------------------------------------------
    def _consumer_loop(self):
        consumer = make_consumer(self.topic, group_id=f"{self.name}-group")
        print(f"[{self.name}] listening on topic '{self.topic}'")
        for record in consumer:
            msg = KafkaMessage(**record.value)
            if msg.state == "REPLY" and msg.step_id:
                with self._pending_lock:
                    pending = self._pending.get(msg.step_id)
                if pending:
                    pending.result = msg.results or ""
                    pending.event.set()
                    continue
            self._tasks.put(msg)

    def _worker_loop(self):
        while True:
            msg = self._tasks.get()
            try:
                self._handle_task(msg)
            except Exception as e:  # keep the agent alive across failures
                print(f"[{self.name}] ERROR handling task: {e!r}")

    def _handle_task(self, msg: KafkaMessage):
        self._current = _TaskCtx(msg.conversation_id, msg.interaction_id)
        print(f"[{self.name}] new task (conv {msg.conversation_id[:8]}): {msg.prompt}")

        # Small message on the wire + background context pulled from the registry.
        history = self.registry.get_history(msg.conversation_id)
        messages: list[AnyMessage] = []
        for h in history:
            if h.type == "human":
                messages.append(HumanMessage(h.content))
            elif h.type == "ai":
                messages.append(AIMessage(h.content))
        messages.append(HumanMessage(msg.prompt or ""))

        result = self._graph.invoke({"messages": messages})
        answer = result["messages"][-1].content

        # Record the exchange so the rest of the mesh shares context.
        self.registry.append(
            msg.conversation_id, StoredMessage(type="ai", content=answer)
        )

        # Reply on the requester's topic, echoing the correlation keys.
        if msg.reply_to:
            reply = KafkaMessage(
                conversation_id=msg.conversation_id,
                interaction_id=msg.interaction_id,
                step_id=msg.step_id,
                owner=msg.owner,
                collaborator=self.name,
                state="REPLY",
                results=answer,
                complete_timestamp=datetime.now(timezone.utc).isoformat(),
            )
            publish(self.producer, msg.reply_to, reply)
        self._current = None

    # ----- lifecycle ---------------------------------------------------------
    def start(self):
        self.registry.register(
            AgentInfo(
                name=self.name,
                description=self.description,
                capabilities=self.capabilities,
                topic=self.topic,
            )
        )
        threading.Thread(target=self._consumer_loop, daemon=True).start()
        threading.Thread(target=self._worker_loop, daemon=True).start()
        print(f"[{self.name}] registered and running. Ctrl-C to stop.")
        threading.Event().wait()  # block main thread forever
