#!/bin/bash
# Stop the registry and all swarm agents started by start_swarm.sh.
cd "$(dirname "$0")"
for pidfile in logs/*.pid; do
  [ -e "$pidfile" ] || continue
  pid=$(cat "$pidfile")
  if kill "$pid" 2>/dev/null; then
    echo "Stopped $(basename "$pidfile" .pid) (PID $pid)"
  fi
  rm -f "$pidfile"
done

# Sweep any leaked generations the .pid files don't track. Running start_swarm.sh
# more than once overwrites the .pid files, so an earlier generation would survive
# the loop above — those zombies share consumer groups and silently steal messages.
pkill -f "kafka_swarm_communication.run_agent" 2>/dev/null && echo "Swept leftover agent processes."
pkill -f "kafka_swarm_communication.registry" 2>/dev/null && echo "Swept leftover registry process."

echo "All swarm processes stopped. (Kafka is still running — 'podman-compose down' to stop it.)"
