"""Kafka producer/consumer helpers for the swarm.

Each agent owns one topic (named after the agent). Producers publish
KafkaMessage envelopes as JSON; consumers yield decoded envelopes.
"""
import json
import os

from kafka import KafkaConsumer, KafkaProducer

from .models import KafkaMessage

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")

# A workspace is one shared topic many agents subscribe to (pub/sub fan-out),
# in contrast to the per-agent point-to-point topics used for task delegation.
WORKSPACE_ID = "trip-planning"


def workspace_topic(workspace_id: str = WORKSPACE_ID) -> str:
    return f"workspace.{workspace_id}"


def make_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        retries=5,
    )


def publish(producer: KafkaProducer, topic: str, msg: KafkaMessage) -> None:
    producer.send(topic, msg.model_dump())
    producer.flush()


def make_consumer(*topics: str, group_id: str,
                  auto_offset_reset: str = "latest") -> KafkaConsumer:
    """A consumer subscribed to one or more topics. With a per-agent group_id, a
    workspace topic shared by several agents fans out (each distinct group gets
    every message); `record.topic` distinguishes the source on the wire."""
    return KafkaConsumer(
        *topics,
        bootstrap_servers=BOOTSTRAP,
        group_id=group_id,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        auto_offset_reset=auto_offset_reset,
        enable_auto_commit=True,
    )


def consume(consumer: KafkaConsumer):
    """Yield KafkaMessage envelopes off the wire."""
    for record in consumer:
        yield KafkaMessage(**record.value)
