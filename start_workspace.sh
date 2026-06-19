#!/bin/bash
# Start the registry + all four agents in goal-oriented WORKSPACE mode.
# Logs stream (unbuffered) to logs/<name>-ws.log; PIDs in logs/<name>-ws.pid.
set -e
cd "$(dirname "$0")"
mkdir -p logs

export PYTHONUNBUFFERED=1
AGENTS=(flight_agent hotel_agent event_agent weather_agent)

# Reuse the registry if one is already running; otherwise start it.
if ! curl -s http://localhost:8000/agents >/dev/null 2>&1; then
  echo "Starting registry on :8000..."
  uv run uvicorn kafka_swarm_communication.registry:app --port 8000 --log-level warning \
    > logs/registry.log 2>&1 &
  echo $! > logs/registry.pid
  sleep 4
else
  echo "Registry already running on :8000."
fi

for a in "${AGENTS[@]}"; do
  echo "Starting $a (workspace mode)..."
  uv run python -m kafka_swarm_communication.run_workspace_agent "$a" > "logs/$a-ws.log" 2>&1 &
  echo $! > "logs/$a-ws.pid"
done

echo "Waiting for agents to join the workspace..."
sleep 12
echo
echo "Workspace is up. Post a goal with:"
echo "    uv run python -m kafka_swarm_communication.workspace_demo"
echo "Watch an agent decide & contribute:  tail -f logs/flight_agent-ws.log"
echo "Stop everything with:                ./stop_swarm.sh"
