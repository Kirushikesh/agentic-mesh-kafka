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
echo "All swarm processes stopped. (Kafka is still running — 'podman-compose down' to stop it.)"
