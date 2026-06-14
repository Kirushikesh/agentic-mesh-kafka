"""Entry point hint. See README.md for the full walkthrough."""


def main():
    print(
        "Kafka Swarm Communication — Agentic Mesh task-based interaction demo\n\n"
        "Quick start:\n"
        "  1. podman-compose up -d          # start Kafka\n"
        "  2. ./start_swarm.sh              # start registry + 4 agents\n"
        "  3. uv run python -m kafka_swarm_communication.demo\n\n"
        "See README.md for details."
    )


if __name__ == "__main__":
    main()
