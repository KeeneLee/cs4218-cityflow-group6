#!/usr/bin/env bash
# Run one experiment setting for the zone processor and record what the E1/E2
# graphs need: replicas, HPA CPU, kubectl top, Kafka lag and every processor
# log line (wait_ms, duplicate, partition).
#
# AI-assisted boilerplate (Claude): list it in the report's AI disclosure.
#
# Usage, from the repo root in Cloud Shell with the OKE cluster connected:
#   REPLAY_MANIFEST=<replay Job yaml> experiments/run_experiment.sh <pods|hpa> <run-name>
#     <pods>      1, 2, 3 or 6 for that many processor pods with the HPA removed,
#                 or "hpa" to start at 1 pod with k8s/processor-hpa.yaml applied
#     <run-name>  e.g. run1, run2
#
#   E2:  OUT=results/e2 REPLAY_MANIFEST=k8s/replay-burst.yaml experiments/run_experiment.sh 3 run1
#   E1:  OUT=results/e1-r500 REPLAY_MANIFEST=k8s/replay-500.yaml experiments/run_experiment.sh 2 run1
#
# The replay manifest must be a Job using generateName (like k8s/m2-replayer.yaml)
# and give every replay a new run_id, or the processors' duplicate check will
# skip the whole run.
#
# Optional settings (environment variables):
#   OUT=results          where results go
#   NS=cityflow          namespace
#   HPA_MANIFEST=k8s/processor-hpa.yaml
#   SAMPLE_SECONDS=5     how often replicas/HPA are recorded
#   SETTLE_SECONDS=30    wait after changing pods, for the consumer group to rebalance
#   REPLAY_TIMEOUT=1800  longest the replay Job may run
#   CLEAR_TIMEOUT=900    longest to wait after the replay for lag to reach 0
#   POST_SECONDS         keep recording after lag reaches 0 (30, or 240 with hpa
#                        so the scale-down is captured)
#
# Output in $OUT/<pods>-<run-name>/:
#   run.log            what happened, with UTC times
#   meta.env           Unix times of run start, replay start/end, backlog cleared, run end
#   replicas.tsv       ts  spec_replicas  ready_replicas  hpa_cpu_pct  hpa_desired
#   top.tsv            ts  pod  cpu  memory   (kubectl top, about every 15 s)
#   lag.jsonl          lag sampler lines during the run (see experiments/lag_sampler.py)
#   logs/<pod>.jsonl   every processor log line during the run, one file per pod,
#                      kept even for pods the HPA removed
#   replay.log         replayer Job output
#   events.txt, hpa-describe.txt   Kubernetes scaling events
#   a copy of the replay manifest
set -euo pipefail

usage="usage: REPLAY_MANIFEST=<job.yaml> $0 <pods|hpa> <run-name>"
PODS=${1:?$usage}
RUN=${2:?$usage}
: "${REPLAY_MANIFEST:?$usage}"
[[ -f $REPLAY_MANIFEST ]] || { echo "no such file: $REPLAY_MANIFEST" >&2; exit 2; }

NS=${NS:-cityflow}
DEPLOY=zone-processor
SELECTOR=app=zone-processor
HPA_MANIFEST=${HPA_MANIFEST:-k8s/processor-hpa.yaml}
SAMPLE=${SAMPLE_SECONDS:-5}
SETTLE=${SETTLE_SECONDS:-30}
REPLAY_TIMEOUT=${REPLAY_TIMEOUT:-1800}
CLEAR_TIMEOUT=${CLEAR_TIMEOUT:-900}

if [[ $PODS == hpa ]]; then
  POST=${POST_SECONDS:-240}
  [[ -f $HPA_MANIFEST ]] || { echo "no such file: $HPA_MANIFEST" >&2; exit 2; }
elif [[ $PODS =~ ^[1-9][0-9]*$ ]]; then
  POST=${POST_SECONDS:-30}
else
  echo "$usage" >&2; exit 2
fi

DIR=${OUT:-results}/${PODS}-${RUN}
if [[ -e $DIR ]]; then echo "$DIR already exists; use a new run name" >&2; exit 2; fi
mkdir -p "$DIR/logs"

k()   { kubectl -n "$NS" "$@"; }
now() { date +%s.%N; }
since() { awk -v a="$1" -v b="$(now)" 'BEGIN { printf "%.1f", b - a }'; }
log() { echo "[$(date -u +%FT%TZ)] $*" | tee -a "$DIR/run.log"; }
die() { log "ERROR: $*"; exit 1; }

# Newest total_lag the sampler printed in the last 30 s, optionally only from
# samples taken after Unix time $1. Prints nothing if there is none.
latest_lag() {
  local after=${1:-0}
  k logs deploy/lag-sampler --since=30s 2>/dev/null \
    | jq -rR --argjson t "$after" 'fromjson? | select(.total_lag != null and .ts > $t) | .total_lag' \
    | tail -n 1
}

# Wait until exactly $1 processor pods exist (none still terminating) and all are ready.
wait_for_pods() {
  local want=$1 deadline=$((SECONDS + 300)) have ready
  while :; do
    have=$(k get pods -l "$SELECTOR" --no-headers 2>/dev/null | wc -l)
    ready=$(k get deploy "$DEPLOY" -o jsonpath='{.status.readyReplicas}' 2>/dev/null || true)
    ready=${ready:-0}
    if (( have == want && ready == want )); then return 0; fi
    if (( SECONDS > deadline )); then
      die "processor pods did not settle at $want (pods: $have, ready: $ready)"
    fi
    sleep 3
  done
}

# ---- Preflight ---------------------------------------------------------------
command -v jq >/dev/null || die "jq is not installed"
k get deploy "$DEPLOY" >/dev/null 2>&1 || die "deployment $DEPLOY not found in namespace $NS"
k get deploy lag-sampler >/dev/null 2>&1 \
  || die "the lag sampler is not deployed (see experiments/EXPERIMENTS.md, step 2)"
k top pods -l "$SELECTOR" >/dev/null 2>&1 \
  || die "kubectl top does not work, so the HPA cannot read CPU: install metrics-server first"
[[ -n $(latest_lag) ]] \
  || die "the lag sampler printed no lag in the last 30 s: kubectl -n $NS logs deploy/lag-sampler"

log "setting: pods=$PODS run=$RUN replay=$REPLAY_MANIFEST"

# ---- Set the number of processor pods -----------------------------------------
# The HPA is always removed first: while it exists it owns the replica count,
# and right after a busy run its scale-down window would keep extra pods.
k delete hpa "$DEPLOY" --ignore-not-found >/dev/null
if [[ $PODS == hpa ]]; then
  k scale deploy/"$DEPLOY" --replicas=1 >/dev/null
  wait_for_pods 1
  k apply -f "$HPA_MANIFEST" >/dev/null
  log "HPA applied, waiting for its first CPU reading"
  deadline=$((SECONDS + 180))
  until [[ -n $(k get hpa "$DEPLOY" -o jsonpath='{.status.currentMetrics[0].resource.current.averageUtilization}' 2>/dev/null || true) ]]; do
    (( SECONDS > deadline )) && die "the HPA has no CPU reading after 3 minutes: kubectl -n $NS describe hpa $DEPLOY"
    sleep 5
  done
else
  k scale deploy/"$DEPLOY" --replicas="$PODS" >/dev/null
  wait_for_pods "$PODS"
fi

log "pods ready, waiting ${SETTLE}s for the consumer group to rebalance"
sleep "$SETTLE"

# Start from an empty backlog, so the run measures only this replay.
deadline=$((SECONDS + 300))
until [[ $(latest_lag) == 0 ]]; do
  (( SECONDS > deadline )) && die "the group still has lag ($(latest_lag)) before the run; let it drain first"
  sleep "$SAMPLE"
done
log "lag is 0, starting the recorders"

# ---- Recorders (background) ------------------------------------------------
RUN_START=$(now)
START_ISO=$(date -u +%FT%TZ)

record_replicas() {
  set +e
  local spec ready cpu desired
  while :; do
    spec=$(k get deploy "$DEPLOY" -o jsonpath='{.spec.replicas}' 2>/dev/null)
    ready=$(k get deploy "$DEPLOY" -o jsonpath='{.status.readyReplicas}' 2>/dev/null)
    cpu=-; desired=-
    if [[ $PODS == hpa ]]; then
      cpu=$(k get hpa "$DEPLOY" -o jsonpath='{.status.currentMetrics[0].resource.current.averageUtilization}' 2>/dev/null)
      desired=$(k get hpa "$DEPLOY" -o jsonpath='{.status.desiredReplicas}' 2>/dev/null)
    fi
    printf '%s\t%s\t%s\t%s\t%s\n' "$(now)" "${spec:--}" "${ready:-0}" "${cpu:--}" "${desired:--}"
    sleep "$SAMPLE"
  done
}

record_top() {
  set +e
  local ts
  while :; do
    ts=$(now)
    k top pods -l "$SELECTOR" --no-headers 2>/dev/null \
      | awk -v ts="$ts" '{ print ts "\t" $1 "\t" $2 "\t" $3 }'
    sleep 15
  done
}

# Follow the logs of every processor pod that is running during the run,
# including pods the HPA adds later. Each file keeps its lines after the pod
# is removed, which plain "kubectl logs" afterwards would lose.
follow_logs() {
  set +e
  declare -A followed=()
  local pod pids=()
  trap 'kill "${pids[@]}" 2>/dev/null; exit 0' TERM
  while :; do
    for pod in $(k get pods -l "$SELECTOR" --field-selector=status.phase=Running \
                   -o jsonpath='{.items[*].metadata.name}' 2>/dev/null); do
      [[ -n ${followed[$pod]:-} ]] && continue
      followed[$pod]=1
      # kubectl directly, not the k function, so $! is kubectl itself and can be stopped
      kubectl -n "$NS" logs -f "$pod" --since-time="$START_ISO" > "$DIR/logs/$pod.jsonl" 2> "$DIR/logs/$pod.err" &
      pids+=("$!")
    done
    sleep 5 & wait $!
  done
}

printf 'ts\tspec_replicas\tready_replicas\thpa_cpu_pct\thpa_desired\n' > "$DIR/replicas.tsv"
printf 'ts\tpod\tcpu\tmemory\n' > "$DIR/top.tsv"
record_replicas >> "$DIR/replicas.tsv" & REC1=$!
record_top >> "$DIR/top.tsv" & REC2=$!
follow_logs & REC3=$!
stop_recorders() {
  kill "$REC1" "$REC2" "$REC3" 2>/dev/null || true
  wait "$REC1" "$REC2" "$REC3" 2>/dev/null || true
}
trap stop_recorders EXIT

sleep $((SAMPLE * 2))   # a short idle baseline before the load starts

# ---- Replay ------------------------------------------------------------------
REPLAY_START=$(now)
JOB=$(k create -f "$REPLAY_MANIFEST" -o name) || die "could not create the replay Job"
log "replay started: $JOB"
deadline=$((SECONDS + REPLAY_TIMEOUT))
while :; do
  ok=$(k get "$JOB" -o jsonpath='{.status.succeeded}' 2>/dev/null || true)
  bad=$(k get "$JOB" -o jsonpath='{.status.failed}' 2>/dev/null || true)
  if (( ${ok:-0} >= 1 )); then break; fi
  if (( ${bad:-0} >= 1 )); then
    k logs "$JOB" > "$DIR/replay.log" 2>&1 || true
    die "the replay Job failed (see $DIR/replay.log)"
  fi
  (( SECONDS > deadline )) && die "the replay Job did not finish within ${REPLAY_TIMEOUT}s"
  sleep 2
done
REPLAY_END=$(now)
k logs "$JOB" > "$DIR/replay.log" 2>&1 || true
log "replay finished after $(since "$REPLAY_START")s"

# ---- Wait for the backlog to clear ----------------------------------------------
CLEARED=not_cleared
deadline=$((SECONDS + CLEAR_TIMEOUT))
while (( SECONDS < deadline )); do
  if [[ $(latest_lag "$REPLAY_END") == 0 ]]; then
    CLEARED=$(now)
    break
  fi
  sleep "$SAMPLE"
done
if [[ $CLEARED == not_cleared ]]; then
  log "WARNING: lag did not reach 0 within ${CLEAR_TIMEOUT}s after the replay"
else
  log "backlog cleared about $(since "$REPLAY_START")s after the replay started (check lag.jsonl for the exact time)"
fi

log "recording ${POST}s more"
sleep "$POST"
RUN_END=$(now)
stop_recorders
trap - EXIT

# ---- Collect -------------------------------------------------------------------
k logs deploy/lag-sampler --since-time="$START_ISO" > "$DIR/lag.jsonl" 2>/dev/null || log "WARNING: could not read the lag sampler logs"
k describe hpa "$DEPLOY" > "$DIR/hpa-describe.txt" 2>&1 || true
k get events --field-selector involvedObject.name="$DEPLOY" --sort-by=.lastTimestamp > "$DIR/events.txt" 2>&1 || true
cp "$REPLAY_MANIFEST" "$DIR/"

cat > "$DIR/meta.env" <<EOF
PODS=$PODS
RUN=$RUN
REPLAY_MANIFEST=$REPLAY_MANIFEST
REPLAY_JOB=$JOB
RUN_START=$RUN_START
REPLAY_START=$REPLAY_START
REPLAY_END=$REPLAY_END
BACKLOG_CLEARED=$CLEARED
RUN_END=$RUN_END
EOF

events=$(cat "$DIR"/logs/*.jsonl 2>/dev/null | grep -c '"wait_ms"' || true)
dups=$(cat "$DIR"/logs/*.jsonl 2>/dev/null | grep -c '"duplicate": true' || true)
log "processor log lines recorded: ${events:-0} events, ${dups:-0} marked duplicate, from $(ls "$DIR"/logs/*.jsonl 2>/dev/null | wc -l) pods"
for f in "$DIR"/logs/*.err; do
  [[ -s $f ]] && log "WARNING: $(basename "$f" .err): $(head -c 200 "$f")"
done
[[ $PODS == hpa ]] && log "the HPA is still applied; the next fixed-pod run removes it"
log "done: $DIR"
