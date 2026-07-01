#!/bin/bash
# Measures failover time 3 times and averages.
# After each kill, restarts the killed node so cluster stays at 5 nodes.
# Usage: ./scripts/measure_failover.sh [election-timeout-label]

set -e
CLI="java -jar build/libs/cli.jar"
LABEL="${1:-150-300}"
NOW_MS="python3 -c \"import time; print(int(time.time()*1000))\""

TOTAL=0
RUNS=3

for RUN in $(seq 1 $RUNS); do
  echo ""
  echo "--- Run $RUN ---"

  # Warm up + ensure cluster healthy
  for i in $(seq 1 5); do
    RESULT=$($CLI put warmup_$RUN $i 2>&1)
    [[ "$RESULT" == "OK" ]] && break
    sleep 0.3
  done

  LEADER=$($CLI leader 2>/dev/null | grep -v "unknown" | grep "leader=n" | head -1 | sed 's/.*leader=\(n[0-9]*\).*/\1/')
  if [[ -z "$LEADER" ]]; then echo "ERROR: no leader"; exit 1; fi
  echo "Leader: $LEADER"

  KILL_TIME=$(eval $NOW_MS)
  $CLI killNode $LEADER >/dev/null 2>&1
  echo "Killed $LEADER at ${KILL_TIME}ms"

  RECOVERED_TIME=0
  for i in $(seq 1 40); do
    T0=$(eval $NOW_MS)
    RESULT=$($CLI put recovery_${RUN}_$i $i 2>&1)
    T1=$(eval $NOW_MS)
    echo "  attempt $i ($((T1 - T0))ms): $RESULT"
    if [[ "$RESULT" == "OK" ]]; then
      RECOVERED_TIME=$T0
      break
    fi
  done

  if [[ $RECOVERED_TIME -eq 0 ]]; then echo "ERROR: did not recover"; exit 1; fi

  FAILOVER=$((RECOVERED_TIME - KILL_TIME))
  echo "  → Failover: ${FAILOVER}ms"
  TOTAL=$((TOTAL + FAILOVER))

  # Restart killed node
  echo "  Restarting $LEADER..."
  $CLI startNode $LEADER >/dev/null 2>&1
  sleep 2  # let it catch up
done

AVG=$((TOTAL / RUNS))
echo ""
echo "=== Avg failover over $RUNS runs: ${AVG}ms  [label=$LABEL] ==="
echo "CSV_FAILOVER: $AVG"
