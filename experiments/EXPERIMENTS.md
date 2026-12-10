# Autoscaling and E1/E2 runs

The [final experiment results](results/README.md) include both trials of each measured setting and the commands to repeat them.

AI-assisted boilerplate (Claude): `k8s/processor-hpa.yaml`, `k8s/lag-sampler.yaml`, `experiments/lag_sampler.py` and `experiments/run_experiment.sh`. List them in the report's AI disclosure. The analysis of the results is ours to write.

Run everything from the repository root in Cloud Shell, with the OKE cluster connected and the node pool at 3 nodes.

## 1. Metrics for the HPA (once)

```bash
kubectl top pods -n cityflow
```

If that says the Metrics API is not available, install metrics-server and wait about a minute for the first numbers:

```bash
kubectl apply -f https://github.com/kubernetes-sigs/metrics-server/releases/latest/download/components.yaml
kubectl -n kube-system rollout status deploy/metrics-server
kubectl top pods -n cityflow
```

## 2. Lag sampler (once)

```bash
kubectl -n cityflow create configmap cityflow-lag-sampler-code --from-file=experiments/lag_sampler.py
kubectl apply -f k8s/lag-sampler.yaml
kubectl -n cityflow logs -f deploy/lag-sampler    # one JSON line every 2 s with total_lag
```

It reads offsets only and never joins the `zone-processor` group, so it takes no partitions from the processors. Leave it running for all runs.

## 3. Smoke test with the 5-trip replay

This checks the HPA, the sampler and the script before the real runs.

```bash
OUT=results/smoke REPLAY_MANIFEST=k8s/m2-replayer.yaml experiments/run_experiment.sh hpa smoke1
```

Check that `run.log` ends with `done`, `logs/` holds 5 events, and `replicas.tsv` has numbers in `hpa_cpu_pct`.

## 4. E2 runs

Needs the rate-controlled replay Job from Qiao, set to a rate above the E1 threshold. Each replay must get a new `run_id`, as `k8s/m2-replayer.yaml` does with the pod name, or the duplicate check skips the whole run.

```bash
export OUT=results/e2 REPLAY_MANIFEST=k8s/<burst-replay>.yaml
for p in 1 2 3 6; do
  for r in run1 run2; do experiments/run_experiment.sh "$p" "$r"; done
done
experiments/run_experiment.sh hpa run1
experiments/run_experiment.sh hpa run2
```

The same script works for E1: two fixed pods and one replay manifest per rate, for example `OUT=results/e1-r500 REPLAY_MANIFEST=k8s/replay-500.yaml experiments/run_experiment.sh 2 run1`.

Each run takes about 1 minute of setup, plus the replay, plus the time for the backlog to clear, plus 30 s (240 s with the HPA, to capture the scale-down). The 1-pod runs build the largest backlog, and the script waits up to 15 minutes (`CLEAR_TIMEOUT`) for it to clear. If a run stops partway, rerun it under a new name such as `run2b`. The script will not overwrite a folder.

## 5. Where the numbers are

Each run writes to `$OUT/<pods>-<run-name>/`:

| What | File |
| --- | --- |
| Replicas over time (and HPA CPU %, desired replicas) | `replicas.tsv` |
| Lag over time, total and per partition | `lag.jsonl` (`total_lag`, `lag`) |
| Consumer throughput | `lag.jsonl`: change in the sum of `committed` divided by the change in `ts` |
| Producer rate | `lag.jsonl`: change in the sum of `end` divided by the change in `ts` |
| Event wait time (for p50/p95/p99) | `logs/<pod>.jsonl`, field `wait_ms` |
| Duplicates after rebalances | `logs/<pod>.jsonl`, `"duplicate": true` |
| Time to clear the backlog | first `lag.jsonl` line after `REPLAY_END` with `total_lag` 0, minus `REPLAY_START` (both in `meta.env`) |
| When and why the HPA scaled | `events.txt`, `hpa-describe.txt` |
| Pod CPU | `top.tsv` |

The script's final line in `run.log` reports how many events the processor logs recorded. Compare it with the number of trips replayed. If many are missing at high rates, the node rotated the container log (10 MiB by default) before it was read.

## If the HPA never scales up

If lag keeps growing while `hpa_cpu_pct` stays below 60, the processors are waiting on the network, not using CPU: each event does a Redis transaction and a synchronous Kafka commit. The HPA only sees CPU, so it will not react. Options:

- Lower the processor's CPU request in `k8s/processor.yaml` so the same use reads as a higher percentage. This is the fallback already in the D2 report.
- Change how often the processor commits offsets. This is core consumer logic, so a team member must write it.

## Afterwards

```bash
kubectl -n cityflow delete hpa zone-processor --ignore-not-found
kubectl -n cityflow scale deploy/zone-processor --replicas=2
kubectl -n cityflow delete deploy lag-sampler      # when all experiments are done
```

Only one experiment should use the cluster at a time. Do not re-apply `k8s/processor.yaml` during an HPA run, because its `replicas: 2` overrides the HPA. Pause the node pool when nobody is working (R9).
