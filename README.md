# Kafka Swarm Communication

A working demonstration of **Kafka-based agent-to-agent communication** in a
swarm (peer-to-peer, no central orchestrator), implementing the *task-based
interaction* pattern from **Chapter 10 ("Interaction Management") of _Agentic
Mesh: The GenAI-Powered Autonomous Agent Ecosystem_** by Eric Broda and David
Broda (O'Reilly).

The book argues that for dynamic agents that start, stop, scale, and relocate,
**event-driven Kafka messaging beats direct HTTP** for agent-to-agent calls.
This project proves that out: four independent LangGraph agents collaborate on a
trip-planning request, talking to each other **only through Kafka topics**.

It demonstrates **both** interaction patterns from the book:

1. **Task-based (point-to-point)** — a user messages one agent; that agent
   orchestrates by delegating sub-tasks to specific agents over their dedicated
   queues. *(See "Task-based mode" below.)*
2. **Goal-oriented (workspace / pub-sub)** — a user posts a goal to a shared
   workspace topic; every agent sees it, independently decides whether its
   capability is relevant, and contributes its slice back — emergent
   coordination with **no orchestrator**. *(See "Workspace mode" below.)*

## The scenario — Weekend Trip Planner

Four independent agents, each its own process listening on its own Kafka topic:

| Agent           | Role (mock tool)                       |
| --------------- | -------------------------------------- |
| `flight_agent`  | Searches flights (entry point)         |
| `hotel_agent`   | Searches hotels                        |
| `event_agent`   | Finds local events / shows             |
| `weather_agent` | Returns the weather forecast           |

A user sends *"Plan a weekend trip from Mumbai to Goa…"* to `flight_agent`. The
flight agent's LLM **decides on its own** to discover the other agents and
delegate the hotel, event, and weather sub-tasks to them over Kafka, then
aggregates everything into one plan. No routing is hardcoded.

## How it maps to the book

| Book concept (Ch. 10)                              | Implementation here                                            |
| -------------------------------------------------- | ------------------------------------------------------------- |
| Each agent has its own **named queue**             | One Kafka topic per agent, named after the agent              |
| Messages are **small**; context lives in registry  | Envelope carries just the prompt; history fetched from registry |
| **Registry** is the system of record               | `registry.py` — a small FastAPI service (roster + history)    |
| Agents **discover** collaborators                  | `discover_agents()` tool → queries the registry               |
| **conversation ID** is the shared key            | `conversation_id` = the LangGraph `thread_id`; carried through every delegation |
| **step ID** correlates each reply                 | `step_id` = the LangGraph `tool_call_id`; replies echo it back |
| Reply routed to the **owner's** queue              | Receiver publishes a `REPLY` to the envelope's `reply_to` topic |
| Event-driven over HTTP (agents are dynamic)        | All A2A traffic flows through Kafka; no agent HTTP endpoints   |

### How async request-reply works (interrupt-based)

The agent is a `create_agent` graph with an `InMemorySaver` checkpointer
(keyed by `thread_id = conversation_id`). `send_to_agent` is wired to
`HumanInTheLoopMiddleware` so that **calling it interrupts the graph** instead
of executing — the "human" answering on behalf of the tool is just another
agent replying over Kafka. Each agent process runs two threads:

- a **consumer thread** that reads the agent's topic: a `REPLY` matching an
  outstanding `step_id` is filed against its conversation; anything else is a
  new task;
- a **worker thread** that drives the graph one turn at a time.

The loop per turn is **interrupt → send → gather → resume**:

1. Invoking the graph runs until the LLM calls `send_to_agent` (one or many in
   a single turn) — the middleware raises **one interrupt** carrying all of
   those calls.
2. The worker publishes one Kafka message per call (tagged with the
   `tool_call_id` as `step_id`) and **forgets** — no thread is parked; the
   graph's state lives in the checkpointer.
3. The consumer thread files each reply by `step_id`. Once **all** replies for
   that batch are in, it enqueues a resume.
4. The worker **resumes once** with one `respond` decision per call (in order),
   feeding each reply back as its tool result. The graph runs on — interrupting
   again for the next batch, or finishing.

The `step_id` is the correlation key that matches each reply to the exact
pending sub-call, so parallel delegations never get mixed up.

## Architecture

```
                ┌─────────────────────────────┐
                │   Registry (FastAPI :8000)   │  roster + conversation history
                └─────────────────────────────┘
                      ▲ register / discover / history
                      │
   user ──Kafka──▶ flight_agent ──Kafka──▶ hotel_agent
   (reply topic) ◀──            ──Kafka──▶ event_agent
                                ──Kafka──▶ weather_agent
                      every arrow is a Kafka topic; replies echo step_id
```

## Prerequisites

- [Podman](https://podman.io/) (+ `podman-compose`) for local Kafka
- [uv](https://docs.astral.sh/uv/) for the Python environment
- An OpenAI API key in `.env`:  `OPENAI_API_KEY=sk-...`

## Running it

First, start Kafka (shared by both modes):

```bash
podman machine start                 # first time only
podman-compose up -d
#    If the kafka container raced ahead of Zookeeper and exited:
#    podman start swarm-kafka
```

### Task-based mode (point-to-point)

```bash
# Start the registry + all four agents (background, logs in ./logs)
./start_swarm.sh

# Send a trip-planning request and watch the swarm collaborate
uv run python -m kafka_swarm_communication.demo
#    or a custom request:
uv run python -m kafka_swarm_communication.demo "Plan a 3-night trip from Delhi to Goa on 2026-08-01"

# Watch the agent-to-agent choreography live:
tail -f logs/flight_agent.log

./stop_swarm.sh          # stops registry + agents
```

### Workspace mode (goal-oriented, pub-sub)

```bash
# Start the registry + all four agents joined to the shared workspace topic
./start_workspace.sh

# Post a goal; every agent self-selects its slice and contributes back
uv run python -m kafka_swarm_communication.workspace_demo
#    or a custom goal:
uv run python -m kafka_swarm_communication.workspace_demo "Plan a beach day in Goa on 2026-08-01"

# Watch an agent decide-to-respond and contribute:
tail -f logs/flight_agent-ws.log

./stop_swarm.sh          # stops registry + agents
```

Inspect topics & messages visually at **http://localhost:8080** (Kafka UI) in
either mode. When finished, `podman-compose down` stops Kafka.

### How workspace mode maps to the book (Ch. 10 "Workspaces")

| Book concept                                       | Implementation here                                          |
| -------------------------------------------------- | ------------------------------------------------------------ |
| Workspace = one **shared queue** many agents join  | One `workspace.<id>` topic; each agent uses a **unique consumer group** for pub/sub fan-out |
| Messages grouped by **goal_id (GID)**              | `WorkspaceMessage` carries `workspace_id` + `goal_id`        |
| Agents **decide to respond** (LLM relevance)       | An LLM gate: "does this goal need *my* capability, not yet covered?" |
| **No orchestrator**; emergent coordination         | Each agent self-selects its slice and posts back in parallel |
| `respond-to-workspace` for results                 | Agent publishes its contribution back to the workspace topic |
| Avoid **message storms / loops**                   | (a) ignore own messages, (b) LLM "already covered" gate, (c) per-goal response cap |
| Goal lifecycle `ready → working → complete`        | Registry tracks goal state; demo client completes on inactivity timeout |

## Project layout

```
src/kafka_swarm_communication/
  models.py            # KafkaMessage envelope, AgentInfo, StoredMessage
  registry.py          # FastAPI registry service (roster + history)
  registry_client.py   # HTTP client agents use to reach the registry
  kafka_bus.py         # Kafka producer/consumer helpers
  runner.py            # AgentRunner: create_agent graph + HITL interrupts + Kafka threads
  workspace_runner.py  # WorkspaceAgent: goal-oriented, decide-to-respond, respond-to-workspace
  agents.py            # The 4 agents and their mock domain tools (shared by both modes)
  run_agent.py         # Launch one agent in task-based mode
  run_workspace_agent.py  # Launch one agent in workspace mode
  demo.py              # Task-based entry point (sends a task, polls the registry until done)
  workspace_demo.py    # Workspace entry point (posts a goal, observes contributions)
docker-compose.yml     # Kafka stack (Zookeeper + broker + Kafka UI)
start_swarm.sh         # Start registry + agents (task-based mode)
start_workspace.sh     # Start registry + agents (workspace mode)
stop_swarm.sh          # Stop registry + agents (either mode)
```

## Notes & non-goals

This is a faithful but minimal demo of the *task-based* and *goal-oriented*
interaction patterns. It deliberately leaves out the rest of the Agentic Mesh:
the interactions server, user alerts, authentication, policy enforcement, and
durable storage beyond the per-agent SQLite checkpoint stores (the goal/workspace
state is in-memory in the registry). The task-based agent build uses
`create_agent` with `HumanInTheLoopMiddleware`: `send_to_agent` interrupts the
graph, the worker does the Kafka round-trip, and the reply is fed back via a
`respond` decision — using the `tool_call_id` as the `step_id` correlation key
and the `conversation_id` as the `thread_id`. The goal-oriented mode instead
broadcasts on a shared workspace topic where each agent independently decides to
respond. In the book, the two patterns **coexist** (an agent can both join
workspaces and delegate point-to-point); this demo keeps each mode separate for
clarity.
