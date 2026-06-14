"""Demo client — acts as the user kicking off a trip-planning request.

Sends a task to flight_agent over Kafka and waits for the final reply on its
own ephemeral reply topic (same request-reply pattern the agents use).

Usage:
    uv run python -m kafka_swarm_communication.demo
    uv run python -m kafka_swarm_communication.demo "Plan a trip from Delhi to Goa this weekend"
"""
import json
import sys
import uuid

from dotenv import load_dotenv
from kafka import KafkaConsumer

from .kafka_bus import BOOTSTRAP, make_producer, publish
from .models import KafkaMessage
from .registry_client import RegistryClient

load_dotenv()

DEFAULT_QUERY = (
    "Plan a weekend trip from Mumbai to Goa on 2026-06-20 for 2 nights. "
    "I want flights, a hotel, something fun to do in the evening, and tell me "
    "the weather."
)


def main():
    query = sys.argv[1] if len(sys.argv) > 1 else DEFAULT_QUERY

    registry = RegistryClient()
    conversation_id = registry.create_conversation()
    reply_topic = f"user-reply-{uuid.uuid4().hex[:8]}"
    step_id = str(uuid.uuid4())

    consumer = KafkaConsumer(
        reply_topic,
        bootstrap_servers=BOOTSTRAP,
        group_id=f"{reply_topic}-group",
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        auto_offset_reset="earliest",  # unique topic → safe, never miss the reply
        enable_auto_commit=True,
        consumer_timeout_ms=180_000,
    )

    task = KafkaMessage(
        conversation_id=conversation_id,
        interaction_id=str(uuid.uuid4()),
        step_id=step_id,
        owner="user",
        collaborator="flight_agent",
        state="WORKING",
        prompt=query,
        reply_to=reply_topic,
    )

    producer = make_producer()
    print(f"\n[user] → flight_agent (conv {conversation_id[:8]}): {query}\n")
    publish(producer, "flight_agent", task)
    print("[user] waiting for the swarm to plan your trip...\n")

    for record in consumer:
        msg = KafkaMessage(**record.value)
        if msg.state == "REPLY" and msg.step_id == step_id:
            print("=" * 70)
            print("FINAL TRIP PLAN")
            print("=" * 70)
            print(msg.results)
            print("=" * 70)
            return
    print("[user] timed out waiting for a reply.")


if __name__ == "__main__":
    main()
