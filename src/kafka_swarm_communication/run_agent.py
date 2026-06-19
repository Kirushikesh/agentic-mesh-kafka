"""Launch a single swarm agent as an independent process.

Usage:
    uv run python -m kafka_swarm_communication.run_agent flight_agent
"""
import sys

from dotenv import load_dotenv

from .agents import AGENTS
from .kafka_bus import WORKSPACE_ID
from .runner import AgentRunner

load_dotenv()


def main():
    if len(sys.argv) != 2 or sys.argv[1] not in AGENTS:
        print(f"Usage: run_agent <{'|'.join(AGENTS)}>")
        sys.exit(1)

    cfg = AGENTS[sys.argv[1]]
    runner = AgentRunner(
        name=cfg["name"],
        description=cfg["description"],
        capabilities=cfg["capabilities"],
        system_prompt=cfg["system_prompt"],
        domain_tools=cfg["domain_tools"],
        # Every agent also joins the default workspace, so the same process serves
        # both point-to-point tasks and goal-oriented collaboration (the two
        # patterns coexist, per Ch.10). Which one runs is decided by the demo you
        # launch — demo.py (task) or workspace_demo.py (goal).
        workspaces=[WORKSPACE_ID],
    )
    runner.start()


if __name__ == "__main__":
    main()
