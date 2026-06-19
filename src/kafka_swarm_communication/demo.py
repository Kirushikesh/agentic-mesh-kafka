"""Demo client — acts as the user kicking off a trip-planning request.

There is no user-facing reply queue. The user's message goes to the entry agent
over Kafka, and the client then *polls the registry* — which reads the entry
agent's checkpoint by conversation_id — until the agent produces a final answer
(an AI message with content and no pending tool calls). This is how a real UI
would surface progress: the checkpoint is the conversation, so you just read it.

Usage:
    uv run python -m kafka_swarm_communication.demo
    uv run python -m kafka_swarm_communication.demo "Plan a trip from Delhi to Goa this weekend"
"""
import sys
import time
import uuid

from dotenv import load_dotenv

from .kafka_bus import make_producer, publish
from .models import KafkaMessage
from .registry_client import RegistryClient

load_dotenv()

DEFAULT_QUERY = (
    "Plan a weekend trip from Mumbai to Goa on 2026-06-20 for 2 nights. "
    "I want flights, a hotel, something fun to do in the evening, and tell me "
    "the weather."
)
ENTRY_AGENT = "flight_agent"
POLL_INTERVAL_S = 1.0
TIMEOUT_S = 180


def main():
    query = sys.argv[1] if len(sys.argv) > 1 else DEFAULT_QUERY
    conversation_id = str(uuid.uuid4())
    registry = RegistryClient()

    # The message just goes to the agent's queue — no reply_to, no reply topic.
    task = KafkaMessage(
        conversation_id=conversation_id,
        owner="user",
        collaborator=ENTRY_AGENT,
        state="WORKING",
        prompt=query,
    )
    producer = make_producer()
    print(f"\n[user] → {ENTRY_AGENT} (conv {conversation_id[:8]}): {query}\n")
    publish(producer, ENTRY_AGENT, task)
    print(f"[user] polling {ENTRY_AGENT}'s conversation until it finishes...\n")

    deadline = time.time() + TIMEOUT_S
    seen = 0
    while time.time() < deadline:
        msgs = registry.get_history(conversation_id, agent=ENTRY_AGENT)  # faithful view
        for m in msgs[seen:]:                       # live progress as the checkpoint grows
            if m.type == "ai" and m.tool_calls:
                calls = ", ".join(tc.get("name", "?") for tc in m.tool_calls)
                print(f"  · {ENTRY_AGENT} is calling: {calls}")
            elif m.type == "tool":
                print(f"  · tool result: {m.content[:70].strip()}...")
        seen = len(msgs)

        if msgs and msgs[-1].type == "ai" and msgs[-1].content and not msgs[-1].tool_calls:
            print("\n" + "=" * 70 + "\nFINAL TRIP PLAN\n" + "=" * 70)
            print(msgs[-1].content)
            print("=" * 70)
            return
        time.sleep(POLL_INTERVAL_S)

    print("[user] timed out waiting for the agent to finish.")


if __name__ == "__main__":
    main()
