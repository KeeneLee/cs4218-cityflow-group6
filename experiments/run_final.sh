#!/usr/bin/env bash
set -euo pipefail

phase=${1:?usage: bash experiments/run_final.sh e1|fixed|hpa [output-directory]}
out=${2:-"$HOME/cityflow-results"}
mkdir -p "$out/jobs"
out=$(cd "$out" && pwd)
cd "$(dirname "$0")/.."

make_job() {
    local rate=$1 mode=$2 file=$3
    kubectl create --dry-run=client --validate=false -f k8s/replayer.yaml -o json |
        jq --arg rate "$rate" --arg mode "$mode" --rawfile code experiments/replay_workload.py '
            (.spec.template.spec.containers[] | select(.name == "replayer")) |= (
                .command = ["python", "-u", "-c", $code, $mode]
                | (.env[] | select(.name == "EVENTS_PER_SECOND").value) = $rate
                | (.env[] | select(.name == "DATE").value) = "2025-01-08"
            )' > "$file"
}

run_pair() {
    local pods=$1 destination=$2 job=$3
    for trial in 1 2; do
        OUT="$destination" REPLAY_MANIFEST="$job" bash experiments/run_experiment.sh "$pods" "trial$trial"
        grep -Eq '^BACKLOG_CLEARED=[0-9]' "$destination/$pods-trial$trial/meta.env"
    done
}

case "$phase" in
    e1)
        export SETTLE_SECONDS=5 SAMPLE_SECONDS=2 POST_SECONDS=5 CLEAR_TIMEOUT=3600
        for rate in 200 800 1200 1000 600; do
            job="$out/jobs/job-$rate.json"
            make_job "$rate" fixed "$job"
            run_pair 2 "$out/e1/r$rate" "$job"
        done
        ;;
    fixed)
        export SETTLE_SECONDS=5 SAMPLE_SECONDS=2 POST_SECONDS=5 CLEAR_TIMEOUT=3600
        job="$out/jobs/fixed.json"
        make_job 1200 fixed "$job"
        for pods in 1 3 6; do
            run_pair "$pods" "$out/e2/fixed" "$job"
        done
        ;;
    hpa)
        export SETTLE_SECONDS=10 SAMPLE_SECONDS=3 POST_SECONDS=300 CLEAR_TIMEOUT=1800
        job="$out/jobs/burst.json"
        make_job 1200 burst "$job"
        run_pair hpa "$out/e2/bursts" "$job"
        kubectl -n cityflow delete hpa zone-processor --ignore-not-found
        kubectl -n cityflow scale deployment/zone-processor --replicas=2
        kubectl -n cityflow rollout status deployment/zone-processor --timeout=180s
        ;;
    *) echo "usage: bash experiments/run_final.sh e1|fixed|hpa [output-directory]" >&2; exit 2 ;;
esac
