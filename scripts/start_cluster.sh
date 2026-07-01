#!/usr/bin/env bash
set -e
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$SCRIPT_DIR/.."
JAR="$ROOT/build/libs/node.jar"
DATA_DIR="${RAFT_DATA_DIR:-$ROOT/data}"

if [ ! -f "$JAR" ]; then
  echo "node.jar not found at $JAR. Run: ./gradlew nodeJar"
  exit 1
fi

mkdir -p "$DATA_DIR"

IDS=(n1 n2 n3 n4 n5)
P1=8001
P2=8002
P3=8003
P4=8004
P5=8005
PORTS=($P1 $P2 $P3 $P4 $P5)

for i in 0 1 2 3 4; do
  NODE_ID="${IDS[$i]}"
  PORT="${PORTS[$i]}"
  PEERS=""
  for j in 0 1 2 3 4; do
    if [ "$i" != "$j" ]; then
      if [ -n "$PEERS" ]; then
        PEERS="$PEERS,${IDS[$j]}=localhost:${PORTS[$j]}"
      else
        PEERS="${IDS[$j]}=localhost:${PORTS[$j]}"
      fi
    fi
  done

  java -jar "$JAR" \
    --id "$NODE_ID" \
    --port "$PORT" \
    --data-dir "$DATA_DIR" \
    --peers "$PEERS" \
    --fsync "${RAFT_FSYNC:-on}" \
    > "/tmp/raft-$NODE_ID.log" 2>&1 &

  echo "Started $NODE_ID on port $PORT (pid $!)"
done

echo ""
echo "Cluster started. Logs: /tmp/raft-n*.log"
echo "Wait ~1s for leader election..."
sleep 1
echo ""
echo "Checking status..."
java -jar "$ROOT/build/libs/cli.jar" status 2>/dev/null || echo "(cli.jar not found — run ./gradlew cliJar)"
