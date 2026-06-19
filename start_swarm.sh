#!/bin/bash
# Start the registry + all four swarm agents as background processes.
# Logs stream (unbuffered) to logs/<name>.log; PIDs saved to logs/<name>.pid.
set -e
cd "$(dirname "$0")"
mkdir -p logs

export PYTHONUNBUFFERED=1
AGENTS=(flight_agent hotel_agent event_agent weather_agent)

# Clean any previous generation first so we never stack duplicate agents (which
# share consumer groups and steal messages) or collide on the registry's port.
pkill -f "kafka_swarm_communication.run_agent" 2>/dev/null && echo "Cleaned a previous agent generation." || true
pkill -f "kafka_swarm_communication.registry" 2>/dev/null && echo "Cleaned a previous registry." || true
sleep 2

echo "Starting registry on :8000..."
uv run uvicorn kafka_swarm_communication.registry:app --port 8000 --log-level warning \
  > logs/registry.log 2>&1 &
echo $! > logs/registry.pid
sleep 4

for a in "${AGENTS[@]}"; do
  echo "Starting $a..."
  uv run python -m kafka_swarm_communication.run_agent "$a" > "logs/$a.log" 2>&1 &
  echo $! > "logs/$a.pid"
done

echo "Waiting for agents to register..."
sleep 12
echo "Registered agents:"
curl -s http://localhost:8000/agents \
  | uv run python -c "import sys,json; [print(' -', a['name']) for a in json.load(sys.stdin)]"
echo
echo "Swarm is up. Run a request with:"
echo "    uv run python -m kafka_swarm_communication.demo"
echo "Tail the choreography with:  tail -f logs/flight_agent.log"
echo "Stop everything with:        ./stop_swarm.sh"
