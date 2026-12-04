#!/usr/bin/env bash
set -euo pipefail

source "$HOME/IdeaProjects/AssignmentOne/deployment/cluster.env"

CLIENT_THREADS="${CLIENT_THREADS:-256}"
CONSUMER_THREADS="${CONSUMER_THREADS:-10}"
PREFETCH_COUNT="${PREFETCH_COUNT:-50}"
CHANNEL_POOL_SIZE="${CHANNEL_POOL_SIZE:-64}"
BATCH_ACK_SIZE="${BATCH_ACK_SIZE:-1}"
DYNAMIC_SCALING="${DYNAMIC_SCALING:-false}"
TOTAL_SWIPES="${TOTAL_SWIPES:-500000}"

TARGET_HOST="${TARGET_HOST:-$EC1_IP}"

export TOTAL_SWIPES
EXPECTED="$TOTAL_SWIPES"

cd "$PROJECT_ROOT/consumer"

SERVICE="${SERVICE:-skitrak-consumer.service}"
RESULT_ROOT="${RESULT_ROOT:-$PROJECT_ROOT/monitoring/benchmark-results}"
SAMPLE_SEC="${SAMPLE_SEC:-5}"
MAX_DRAIN_SEC="${MAX_DRAIN_SEC:-240}"
ZERO_SAMPLES="${ZERO_SAMPLES:-3}"

for value in "$CLIENT_THREADS" "$CONSUMER_THREADS" \
             "$PREFETCH_COUNT" "$CHANNEL_POOL_SIZE" \
             "$BATCH_ACK_SIZE" "$TOTAL_SWIPES"; do
  [[ "$value" =~ ^[1-9][0-9]*$ ]] || {
    echo "Invalid numeric tuning parameter: $value" >&2
    exit 2
  }
done

[[ "$DYNAMIC_SCALING" == true || "$DYNAMIC_SCALING" == false ]] || exit 2

(( CONSUMER_THREADS >= 10 )) || exit 2
(( PREFETCH_COUNT <= 65535 )) || exit 2
(( TOTAL_SWIPES > 32000 )) || exit 2
(( CLIENT_THREADS <= TOTAL_SWIPES - 32000 )) || exit 2

if (( BATCH_ACK_SIZE > PREFETCH_COUNT )); then
  echo "Batch ACK size cannot exceed prefetch count." >&2
  exit 2
fi
[[ "$EXPECTED" =~ ^[1-9][0-9]*$ ]] || { echo 'EXPECTED must be a positive integer' >&2; exit 2; }
[[ "$SAMPLE_SEC" =~ ^[1-9][0-9]*$ ]] || exit 2
[[ "$MAX_DRAIN_SEC" =~ ^[1-9][0-9]*$ ]] || exit 2
[[ "$ZERO_SAMPLES" =~ ^[1-9][0-9]*$ ]] || exit 2
[[ -r "$SSH_KEY" ]] || { echo "Cannot read SSH_KEY: $SSH_KEY" >&2; exit 2; }

# Synchronize the Mac clock before recording timestamps or starting the test.
echo "Synchronizing Mac clock with time.apple.com..."
sudo sntp -sS time.apple.com
sntp time.apple.com

RUN_ID="$(date +%Y%m%d_%H%M%S)"
RESULT_DIR="$RESULT_ROOT/$RUN_ID"
mkdir -p "$RESULT_ROOT"
mkdir "$RESULT_DIR"  # Refuse to overwrite an existing run.
cat > "$RESULT_DIR/config.txt" <<EOF
CLIENT_THREADS=$CLIENT_THREADS
CONSUMER_THREADS=$CONSUMER_THREADS
PREFETCH_COUNT=$PREFETCH_COUNT
CHANNEL_POOL_SIZE=$CHANNEL_POOL_SIZE
BATCH_ACK_SIZE=$BATCH_ACK_SIZE
DYNAMIC_SCALING=$DYNAMIC_SCALING
TOTAL_SWIPES=$TOTAL_SWIPES
TARGET_HOST=$TARGET_HOST
EOF

cat "$RESULT_DIR/config.txt"
CLIENT_LOG="$RESULT_DIR/client.log"
QUEUE_CSV="$RESULT_DIR/queue-depth.csv"
REPORT="$RESULT_DIR/report.txt"
CONSUMER_JOURNAL="$RESULT_DIR/consumer-journal.log"
SUMMARY_FILE="$RESULT_DIR/consumer-summary.log"
SSH_OPTS=(-i "$SSH_KEY" -o BatchMode=yes -o ConnectTimeout=10)

ssh_consumer() { ssh "${SSH_OPTS[@]}" "$CONSUMER_HOST" "$@"; }
ssh_broker() { ssh "${SSH_OPTS[@]}" "$RABBIT_HOST" "$@"; }

apply_tuning() {
  local host="$1"
  local service="$2"
  shift 2

  local dir="/etc/systemd/system/$service.d"

  {
    printf '[Service]\n'
    printf 'Environment="%s"\n' "$@"
  } | ssh "${SSH_OPTS[@]}" "$host" \
    "sudo -n mkdir -p '$dir' &&
     sudo -n tee '$dir/90-tuning.conf' >/dev/null &&
     sudo -n systemctl daemon-reload"
}

# Sum ready/unacked for all ten resort queues and all ten DLQs.
read_queues() {
  ssh_broker 'sudo -n rabbitmqctl -q list_queues name messages_ready messages_unacknowledged' | \
    awk '
      $1 ~ /^resort\.(10|[1-9])$/ {
        if ($2 !~ /^[0-9]+$/ || $3 !~ /^[0-9]+$/ || seen[$1]++) bad=1
        ready += $2; unacked += $3; resorts++
      }
      $1 ~ /^resort\.(10|[1-9])\.dlq$/ {
        if ($2 !~ /^[0-9]+$/ || $3 !~ /^[0-9]+$/ || seen[$1]++) bad=1
        dead += $2 + $3; dlqs++
      }
      END {
        if (bad || resorts != 10 || dlqs != 10) {
          printf "ERROR: invalid queue data: expected 10 resorts + 10 DLQs, found %d + %d\n", resorts, dlqs > "/dev/stderr"
          exit 1
        }
        printf "%d %d %d\n", ready, unacked, dead
      }'
}

get_invocation_id() {
  ssh_consumer "systemctl show -p InvocationID --value '$SERVICE'" | tr -d '\r\n'
}

assert_same_invocation() {
  local current
  current=$(get_invocation_id) || return 1
  if [[ "$current" != "$INVOCATION_ID" ]]; then
    echo 'ERROR: Consumer JVM changed during benchmark; refusing reset.' >&2
    return 1
  fi
  ssh_consumer "sudo -n systemctl is-active --quiet '$SERVICE'"
}

read_journal() {
  ssh_consumer "sudo -n journalctl --no-pager -o cat _SYSTEMD_INVOCATION_ID=$INVOCATION_ID"
}

# Select the latest completed timing block, never a partial one.
# Require all event counts to match this benchmark before allowing reset.
find_completed_summary() {
  awk -v expected="$EXPECTED" '
    /TIMING_SUMMARY_STARTED/ {
      active=1; stats=""; block=$0 ORS; next
    }
    active {
      block=block $0 ORS
      if ($0 ~ /CONSUMER_(FINAL|INCOMPLETE)_STATS /) stats=$0
      if ($0 ~ /TIMING_SUMMARY_COMPLETED/) {
        pattern="received=" expected " consumed=" expected                 " processed=" expected " aggregationFailures=0$"
        result=(stats ~ pattern ? block : "")
        active=0
      }
    }
    END { if (result != "") printf "%s", result }
  '
}

RESTART_NEEDED=0
CLIENT_PID=''
cleanup() {
  local rc=$?
  trap - EXIT INT TERM
  if [[ -n "$CLIENT_PID" ]] && kill -0 "$CLIENT_PID" 2>/dev/null; then
    kill "$CLIENT_PID" 2>/dev/null || true
    wait "$CLIENT_PID" 2>/dev/null || true
  fi
  if (( RESTART_NEEDED )); then
    echo 'Ensuring Consumer service restarts...'
    ssh_consumer "sudo -n systemctl start '$SERVICE'" || echo 'WARNING: failed to restart Consumer' >&2
  fi
  exit "$rc"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

printf 'timestamp,ready,unacked,dlq\n' > "$QUEUE_CSV"
record_queues() {
  local ready unacked dead status
  status=$(read_queues) || return 1
  read -r ready unacked dead <<< "$status"
  printf '%s,%s,%s,%s\n' "$(date +%Y-%m-%dT%H:%M:%S%z)" "$ready" "$unacked" "$dead" >> "$QUEUE_CSV"
  echo "Queue ready=$ready unacked=$unacked dlq=$dead"
}

# Preflight: avoid inadvertently mixing old data or old run's memory counters.
echo "Run ID: $RUN_ID"
echo "Saving artifacts: $RESULT_DIR"
ssh_consumer "sudo -n systemctl is-active --quiet '$SERVICE'" || {
  echo 'ERROR: Consumer service is not running' >&2; exit 1;
}
queue_status=$(read_queues)
read -r initial_ready initial_unacked initial_dead <<< "$queue_status"
if (( initial_ready != 0 || initial_unacked != 0 || initial_dead != 0 )); then
  echo "ERROR: queues not clean at start: ready=$initial_ready unacked=$initial_unacked dlq=$initial_dead" >&2
  echo 'Investigate existing messages; this script will not purge queues.' >&2
  exit 1
fi
# Establish a fresh JVM baseline: static Aggregator maps and counters start empty.
# Only do this after confirming the broker queues and DLQs contain no messages.
echo "Applying Consumer tuning parameters..."

apply_tuning "$CONSUMER_HOST" "$SERVICE" \
  "CONSUMER_THREADS=$CONSUMER_THREADS" \
  "PREFETCH_COUNT=$PREFETCH_COUNT" \
  "DYNAMIC_SCALING=$DYNAMIC_SCALING" \
  "BATCH_ACK_SIZE=$BATCH_ACK_SIZE"

echo "Applying ingest server tuning parameters..."

for IP in "${SERVERS[@]}"; do
  apply_tuning "${SSH_USER}@${IP}" "skitrak-tomcat.service" \
    "CHANNEL_POOL_SIZE=$CHANNEL_POOL_SIZE"

  ssh "${SSH_OPTS[@]}" "${SSH_USER}@${IP}" \
    "sudo -n systemctl restart skitrak-tomcat.service"

  healthy=false
  for ((i=0; i<30; i++)); do
    if curl -fsS --max-time 5 \
      "http://$IP:8080/ski-servlet/health" >/dev/null; then
      healthy=true
      break
    fi
    sleep 2
  done

  [[ "$healthy" == true ]] || {
    echo "ERROR: Server $IP is not healthy" >&2
    exit 1
  }
done

echo 'Restarting Consumer for a fresh measurement baseline...'
ssh_consumer "sudo -n systemctl restart '$SERVICE'"
ssh_consumer "sudo -n systemctl is-active --quiet '$SERVICE'"
INVOCATION_ID=$(get_invocation_id)
[[ "$INVOCATION_ID" =~ ^[0-9a-fA-F]{32}$ ]] || {
  echo "ERROR: invalid Consumer InvocationID: $INVOCATION_ID" >&2; exit 1;
}
# Type=simple being active does not mean all ten consumers are registered.
startup_ready=false
for ((i=0; i<30; i++)); do
  assert_same_invocation
  startup_logs=$(read_journal)
  if grep -q 'ConsumerPool started:' <<< "$startup_logs"; then
    startup_ready=true
    break
  fi
  sleep 2
done
if [[ "$startup_ready" != true ]]; then
  echo 'ERROR: Consumer startup not confirmed.' >&2
  exit 1
fi
record_queues
startup_line=$(grep 'ConsumerPool started:' \
  <<< "$startup_logs" | tail -1)

echo "$startup_line"

if [[ "$startup_line" != *"maxThreads=$CONSUMER_THREADS,"* ||
      "$startup_line" != *"prefetch=$PREFETCH_COUNT,"* ||
      "$startup_line" != *"batchAckSize=$BATCH_ACK_SIZE" ||
      "$startup_line" != *"dynamicScaling=$DYNAMIC_SCALING,"* ]]; then
  echo "ERROR: Consumer tuning parameters do not match." >&2
  exit 1
fi

echo 'Launching benchmark client...'

mvn compile exec:java \
  -Dexec.mainClass=IngestPath \
  -Dexec.args="$TARGET_HOST $CLIENT_THREADS" \
  > "$CLIENT_LOG" 2>&1 &

CLIENT_PID=$!

while kill -0 "$CLIENT_PID" 2>/dev/null; do
  record_queues || { echo 'ERROR: queue monitoring failed' >&2; exit 1; }
  sleep "$SAMPLE_SEC"
done
set +e
wait "$CLIENT_PID"
client_rc=$?
set -e
CLIENT_PID=''
record_queues
if (( client_rc != 0 )); then
  echo "ERROR: benchmark client exited with code $client_rc" >&2
  exit 1
fi

# IngestPath is expected to run 2 phases (warmup and main).
# It currently prints 'Final successful requests: N, Final failed requests: M'
# and 'Total logical requests: N. Actual HTTP attempts: M'.
read -r http_success http_failed phase_count <<< "$(awk '
  /Final successful requests:/ {
    if (match($0, /Final successful requests: [0-9]+/)) {
      v=substr($0,RSTART,RLENGTH); sub(/.*: /,"",v); success+=v
    }
    if (match($0, /Final failed requests: [0-9]+/)) {
      v=substr($0,RSTART,RLENGTH); sub(/.*: /,"",v); failed+=v
    }
    count++
  }
  END { printf "%d %d %d\n",success,failed,count }
' "$CLIENT_LOG")"
read -r logical_total http_attempts attempt_phases <<< "$(awk '
  /Total logical requests:/ {
    if (match($0,/Total logical requests: [0-9]+/)) {
      v=substr($0,RSTART,RLENGTH); sub(/.*: /,"",v); logical+=v
    }
    if (match($0,/Actual HTTP attempts: [0-9]+/)) {
      v=substr($0,RSTART,RLENGTH); sub(/.*: /,"",v); attempts+=v
    }
    count++
  }
  END { printf "%d %d %d\n",logical,attempts,count }
' "$CLIENT_LOG")"

if (( phase_count != 2 || attempt_phases != 2 )); then
  echo 'ERROR: expected two IngestPath phase summaries (warmup and main).' >&2
  echo 'Check that IngestPath output format has not changed.' >&2
  exit 1
fi
if (( logical_total != EXPECTED )); then
  echo "ERROR: EXPECTED=$EXPECTED, client logical requests=$logical_total" >&2
  exit 1
fi

# IngestPath writes these CSVs into its working directory.
# Archive immediately after the two phase summaries have been validated.
for csv in warmup_metric.csv main_metrics.csv throughput_10s.csv; do
  if [[ -f "$csv" ]]; then
    cp "$csv" "$RESULT_DIR/$csv"
  else
    echo "WARNING: Client CSV not found: $csv" >&2
  fi
done

echo "Client complete: logical=$logical_total 201=$http_success failed=$http_failed attempts=$http_attempts"
echo 'Waiting for resort queues to drain (three consecutive zero samples by default)...'
zero_count=0
drain_start=$SECONDS
while (( SECONDS - drain_start <= MAX_DRAIN_SEC )); do
  queue_status=$(read_queues)
  read -r ready unacked dead <<< "$queue_status"
  printf '%s,%s,%s,%s\n' "$(date +%Y-%m-%dT%H:%M:%S%z)" "$ready" "$unacked" "$dead" >> "$QUEUE_CSV"
  echo "Draining: ready=$ready unacked=$unacked dlq=$dead"
  if (( ready == 0 && unacked == 0 )); then
    zero_count=$((zero_count + 1))
  else
    zero_count=0
  fi
  if (( zero_count >= ZERO_SAMPLES )); then break; fi
  sleep "$SAMPLE_SEC"
done
if (( zero_count < ZERO_SAMPLES )); then
  echo 'ERROR: resort queues did not drain; Consumer will NOT be restarted.' >&2
  exit 1
fi

# Save the live summary before stopping the JVM. Shutdown logs are optional.
echo 'Waiting for complete Consumer timing summary...'
summary_block=''
for ((i=0; i<12; i++)); do
  assert_same_invocation
  read_journal > "$CONSUMER_JOURNAL"
  summary_block=$(find_completed_summary < "$CONSUMER_JOURNAL")
  if [[ -n "$summary_block" ]]; then break; fi
  sleep 5
done
if [[ -z "$summary_block" ]]; then
  echo "ERROR: Complete summary for $EXPECTED events not found." >&2
  echo "Consumer state preserved. Journal: $CONSUMER_JOURNAL" >&2
  exit 1
fi
printf '%s\n' "$summary_block" > "$SUMMARY_FILE"
final_line=$(grep -E 'CONSUMER_(FINAL|INCOMPLETE)_STATS ' "$SUMMARY_FILE" | tail -1)
lag_line=$(grep 'CONSUMER_LAG_SUMMARY' "$SUMMARY_FILE" | tail -1 || true)
echo "$final_line"

extract_num() {
  local line="$1" key="$2"
  printf '%s\n' "$line" | sed -nE "s/.*(^|[[:space:]])${key}=([0-9]+).*/\\2/p"
}
consumer_received="$(extract_num "$final_line" received)"
consumer_consumed="$(extract_num "$final_line" consumed)"
consumer_processed="$(extract_num "$final_line" processed)"
aggregation_failures="$(extract_num "$final_line" aggregationFailures)"
batch_ack_line=$(grep 'BATCH_ACK_METRICS' "$SUMMARY_FILE" | tail -1)

ack_calls="$(extract_num "$batch_ack_line" ackCalls)"
fallback_channels="$(extract_num "$batch_ack_line" fallbackChannels)"

[[ "$ack_calls" =~ ^[0-9]+$ &&
   "$fallback_channels" =~ ^[0-9]+$ ]] || exit 1
[[ "$consumer_received" =~ ^[0-9]+$ && "$consumer_consumed" =~ ^[0-9]+$ && "$consumer_processed" =~ ^[0-9]+$ ]] || {
  echo "ERROR: unable to parse final stats: $final_line" >&2; exit 1;
}
aggregation_failures="${aggregation_failures:-UNKNOWN}"
queue_status=$(read_queues)
read -r final_ready final_unacked final_dead <<< "$queue_status"

# NOTE: Client success + consumer counts alone cannot prove losslessness under
# HTTP retries (SkierServlet assigns a new UUID for each retry), prior JVM state,
# concurrent external producers, or uncertain publisher confirms.
verdict='PASS_BASELINE'
reasons='All isolated no-retry baseline checks passed; producer confirms were not independently collected.'

if (( http_failed != 0 || http_success != EXPECTED || http_attempts != EXPECTED || consumer_received != EXPECTED || consumer_processed != EXPECTED || consumer_consumed != EXPECTED || final_ready != 0 || final_unacked != 0 || final_dead != 0 )) || [[ "$aggregation_failures" != '0' ]]; then
  verdict='INCONCLUSIVE_OR_FAIL'
  reasons='Count mismatch, retry/uncertainty, DLQ, or aggregation errors; inspect logs. No-loss not proven.'
fi

if (( fallback_channels != 0 ||
      ack_calls < 1 ||
      ack_calls > consumer_consumed ||
      (BATCH_ACK_SIZE == 1 && ack_calls != consumer_consumed) )); then
    verdict='INCONCLUSIVE_OR_FAIL'
    reasons="$reasons Invalid ACK metrics or fallback."
fi

# Queue depth peak and average based on samples; see CSV for profile.
read -r peak_ready avg_ready peak_pending avg_pending <<< "$(awk -F, 'NR>1 {n++; s+=$2; if($2>max)max=$2; p=$2+$3; ps+=p; if(p>pmax)pmax=p} END {if(n)printf "%d %.2f %d %.2f\n",max,s/n,pmax,ps/n; else print "0 0 0 0"}' "$QUEUE_CSV")"
{
  echo "SkiTrak Assignment 2 Benchmark Report"
  echo "Run ID: $RUN_ID"
  echo "Consumer Invocation ID: $INVOCATION_ID"
  echo "Result: $verdict"
  echo "Note: $reasons"
  echo "Expected logical swipes (warmup + main): $EXPECTED"
  echo "Client HTTP 201: $http_success"
  echo "Client HTTP failed: $http_failed"
  echo "Client HTTP attempts: $http_attempts"
  echo "Consumer received deliveries: $consumer_received"
  echo "Consumer acknowledged deliveries: $consumer_consumed"
  echo "Consumer ACK calls: $ack_calls"
  echo "Consumer fallback channels: $fallback_channels"
  echo "Consumer unique processed events (JVM): $consumer_processed"
  echo "Aggregation failures: $aggregation_failures"
  echo "RabbitMQ final ready: $final_ready"
  echo "RabbitMQ final unacked: $final_unacked"
  echo "RabbitMQ final DLQ: $final_dead"
  echo "Sampled peak ready depth: $peak_ready"
  echo "Sampled mean ready depth: $avg_ready"
  echo "Sampled peak (ready + unacked): $peak_pending"
  echo "Sampled mean (ready + unacked): $avg_pending"
  echo "Producer confirmed count: NOT AVAILABLE (no cross-EC2 snapshot in current code)"
  echo "Other producer idle check: NOT AVAILABLE (requires isolated benchmark environment or ingestion gate)"
  echo "Consumer lag: ${lag_line:-NOT AVAILABLE}"
  echo "Queue depth CSV: $QUEUE_CSV"
  echo "Client log: $CLIENT_LOG"
  echo "Consumer journal: $CONSUMER_JOURNAL"
  echo "Consumer summary: $SUMMARY_FILE"
} > "$REPORT"
cat "$REPORT"
printf '\nSaved: %s\n' "$RESULT_DIR"
if [[ "$verdict" != 'PASS_BASELINE' ]]; then
  echo 'Benchmark validation failed; Consumer state preserved.' >&2
  exit 1
fi

# Recheck immediately before the destructive in-memory reset.
# All external producers must remain stopped throughout this operation.
assert_same_invocation
queue_status=$(read_queues)
read -r ready unacked dead <<< "$queue_status"
if (( ready != 0 || unacked != 0 || dead != 0 )); then
  echo 'ERROR: queues changed after summary; refusing reset.' >&2
  exit 1
fi

echo 'Restarting Consumer...'
RESTART_NEEDED=1
ssh_consumer "sudo -n systemctl stop '$SERVICE'"
ssh_consumer "sudo -n systemctl start '$SERVICE'"
ssh_consumer "sudo -n systemctl is-active --quiet '$SERVICE'"
RESTART_NEEDED=0
echo 'Consumer JVM restarted. Aggregator state reset.'
echo 'Benchmark completed successfully.'
