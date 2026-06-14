"""Launch a single agent in goal-oriented WORKSPACE mode.

All agents join the same shared workspace topic and self-select work on a goal.

Usage:
    uv run python -m kafka_swarm_communication.run_workspace_agent flight_agent
"""
import sys

from dotenv import load_dotenv

from .agents import AGENTS
from .kafka_bus import WORKSPACE_ID
from .workspace_runner import run

load_dotenv()


def main():
    if len(sys.argv) != 2 or sys.argv[1] not in AGENTS:
        print(f"Usage: run_workspace_agent <{'|'.join(AGENTS)}>")
        sys.exit(1)
    run(sys.argv[1], WORKSPACE_ID)


if __name__ == "__main__":
    main()
