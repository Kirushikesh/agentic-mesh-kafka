"""Demo client for goal-oriented WORKSPACE collaboration.

The user posts ONE goal to the shared workspace. Every subscribed agent sees it,
independently decides whether its capability is relevant, contributes its slice
back to the workspace, and stays quiet otherwise — emergent coordination with no
orchestrator. The client observes the live feed and, after a period of inactivity,
marks the goal complete and prints the assembled result.

Usage:
    uv run python -m kafka_swarm_communication.workspace_demo
    uv run python -m kafka_swarm_communication.workspace_demo "Plan a beach day in Goa on 2026-08-01"
"""
import json
import sys
import time
import uuid

from dotenv import load_dotenv
from kafka import KafkaConsumer

from .kafka_bus import BOOTSTRAP, WORKSPACE_ID, make_producer, publish, workspace_topic
from .models import WorkspaceMessage
from .registry_client import RegistryClient

load_dotenv()

DEFAULT_GOAL = (
    "Plan a weekend trip to Goa on 2026-06-20 for 2 nights. I want the full "
    "picture: flights from Mumbai, a hotel, an evening event, and the weather."
)
QUIET_SECONDS = 20   # mark the goal complete after this much inactivity


def main():
    goal_text = sys.argv[1] if len(sys.argv) > 1 else DEFAULT_GOAL
    topic = workspace_topic(WORKSPACE_ID)
    registry = RegistryClient()

    goal = registry.create_goal(name="Trip planning", description=goal_text)
    print(f"\n[user] created goal {goal.goal_id[:8]} in workspace '{topic}'")
    print(f"[user] GOAL: {goal_text}\n")

    # Observe the shared workspace feed (unique group, earliest = never miss).
    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=BOOTSTRAP,
        group_id=f"user-ws-{uuid.uuid4().hex[:8]}",
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        consumer_timeout_ms=2000,
    )

    # Post the opening message — broadcast to every agent in the workspace.
    producer = make_producer()
    opening = WorkspaceMessage(
        workspace_id=WORKSPACE_ID,
        goal_id=goal.goal_id,
        message_id=str(uuid.uuid4()),
        participant_id="user",
        content=goal_text,
    )
    registry.append_workspace_message(goal.goal_id, opening)
    publish(producer, topic, opening)
    print("[user] goal posted. Watching agents collaborate...\n")

    contributions: list[WorkspaceMessage] = []
    last_activity = time.time()
    while time.time() - last_activity < QUIET_SECONDS:
        for record in consumer:
            msg = WorkspaceMessage(**record.value)
            if msg.goal_id != goal.goal_id or msg.participant_id == "user":
                continue
            contributions.append(msg)
            last_activity = time.time()
            print(f"  ◀ {msg.participant_id} contributed:\n    "
                  + msg.content.replace("\n", "\n    ") + "\n")
        # consumer_timeout_ms breaks the inner loop every 2s so we can re-check quiet time.

    registry.set_goal_state(goal.goal_id, "complete")
    print("=" * 70)
    print(f"GOAL COMPLETE — {len(contributions)} agent contributions")
    print("=" * 70)
    for c in contributions:
        print(f"\n## {c.participant_id}\n{c.content}")
    print("\n" + "=" * 70)


if __name__ == "__main__":
    main()
