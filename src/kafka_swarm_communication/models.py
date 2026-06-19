from datetime import datetime, timezone
from typing import Optional
from pydantic import BaseModel, Field


class KafkaMessage(BaseModel):
    conversation_id: str                 # = LangGraph thread_id (shared across the mesh)
    step_id: Optional[str] = None       # maps 1:1 to LangGraph tool_call["id"]
    owner: str                           # agent that initiated this interaction
    collaborator: str                    # agent receiving this message
    state: str                           # WORKING | REPLY | PENDING | COMPLETED
    prompt: Optional[str] = None         # the task/query text
    parameters: Optional[dict] = None
    results: Optional[str] = None        # reply content (set on REPLY messages)
    reply_to: Optional[str] = None       # topic to send the reply back to
    # Workspace (goal-oriented pub/sub) fields. Populated only when this envelope
    # rides a workspace topic: owner = participant, prompt = content,
    # conversation_id = goal_id. The workspace itself is identified by the topic
    # and the goal record, so it isn't repeated here. A message is treated as a
    # workspace message by the topic it arrives on, not by these fields.
    goal_id: Optional[str] = None
    message_id: Optional[str] = None
    start_timestamp: str = Field(
        default_factory=lambda: datetime.now(timezone.utc).isoformat()
    )
    complete_timestamp: Optional[str] = None


class AgentInfo(BaseModel):
    name: str
    description: str
    capabilities: list[str]
    topic: str                           # Kafka topic = agent name


class StoredMessage(BaseModel):
    type: str                            # human | ai | tool | system
    content: str
    name: Optional[str] = None           # set to the source agent on relayed context
    tool_calls: Optional[list[dict]] = None
    tool_call_id: Optional[str] = None


# --------------------------------------------------------------------------- #
# Workspace / goal-oriented collaboration (Agentic Mesh Ch. 9 data model)
# --------------------------------------------------------------------------- #
class Goal(BaseModel):
    workspace_id: str
    goal_id: str
    name: str
    description: str
    state: str = "ready"                 # ready | working | complete
    timestamp: str = Field(
        default_factory=lambda: datetime.now(timezone.utc).isoformat()
    )


class WorkspaceMessage(BaseModel):
    """A message broadcast on a workspace topic, scoped to one goal."""
    workspace_id: str
    goal_id: str
    message_id: str
    participant_id: str                  # author: a user or an agent name
    content: str
    interaction_id: Optional[str] = None
    timestamp: str = Field(
        default_factory=lambda: datetime.now(timezone.utc).isoformat()
    )
