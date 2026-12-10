# CityFlow experiment results

These 18 runs used trips from January 8, 2025. The [run index](runs.csv) lists the producer pod's run ID, counts, throughput, lag and wait percentiles for each recording. The two 1,200 trips/s runs with two pods serve as both an E1 setting and the two-pod E2 comparison.

| Experiment | Processor pods | Input | Trial 1 | Trial 2 |
| --- | ---: | --- | --- | --- |
| E1 | 2 | 200 trips/s | [Download](e1/r200/2-trial1.tar.gz) | [Download](e1/r200/2-trial2.tar.gz) |
| E1 | 2 | 600 trips/s | [Download](e1/r600/2-trial1.tar.gz) | [Download](e1/r600/2-trial2.tar.gz) |
| E1 | 2 | 800 trips/s | [Download](e1/r800/2-trial1.tar.gz) | [Download](e1/r800/2-trial2.tar.gz) |
| E1 | 2 | 1,000 trips/s | [Download](e1/r1000/2-trial1.tar.gz) | [Download](e1/r1000/2-trial2.tar.gz) |
| E1 / E2 | 2 | 1,200 trips/s | [Download](e1/r1200/2-trial1.tar.gz) | [Download](e1/r1200/2-trial2.tar.gz) |
| E2 | 1 | 1,200 trips/s | [Download](e2/fixed/1-trial1.tar.gz) | [Download](e2/fixed/1-trial2.tar.gz) |
| E2 | 3 | 1,200 trips/s | [Download](e2/fixed/3-trial1.tar.gz) | [Download](e2/fixed/3-trial2.tar.gz) |
| E2 | 6 | 1,200 trips/s | [Download](e2/fixed/6-trial1.tar.gz) | [Download](e2/fixed/6-trial2.tar.gz) |
| E2 | HPA, 1–6 | 200 → 1,200 → 200 trips/s | [Download](e2/bursts/hpa-trial1.tar.gz) | [Download](e2/bursts/hpa-trial2.tar.gz) |

Each archive contains one run directory. `logs/<pod>.jsonl` contains one processor record per delivery. `lag.jsonl` contains broker end offsets, committed offsets and lag for all six partitions. `replicas.tsv` records ready and desired replicas, and `top.tsv` records pod CPU and memory. `meta.env` records the Job name and UTC epoch timestamps. Cluster events and runner logs accompany these measurements. Cloud Shell paths are relative and broker addresses in diagnostic lines are replaced with `broker`.

## Check the data

From the repository root, run the following to recreate the index directly from the compressed logs.

```bash
python3 experiments/summarize_results.py > "$HOME/cityflow-runs.csv"
diff experiments/results/runs.csv "$HOME/cityflow-runs.csv"
```

The script matches events to the producer pod and checks each partition's end and committed offset deltas. We recorded 820,000 first deliveries across 18 runs, with no duplicate deliveries within a run. All runs started and ended with zero lag.

Consumer throughput is the change in total committed offsets divided by elapsed seconds between the first and last Kafka samples taken during sending. Wait time runs from producer send to consumer receipt. Each row gives the per-run p50, p95 and p99 in seconds. For combined percentiles, pool first-delivery wait times from both trials of the same setting. Drain time runs from the last send to the first sample with zero lag and the final broker end offsets.

## Repeat the measurements

Run from the repository root in Cloud Shell with the CityFlow processor, Redis, lag sampler and Kubernetes metrics available. The [runner setup](../EXPERIMENTS.md) covers the prerequisites. The replay uses the image, dataset Secret and Kafka settings in [k8s/replayer.yaml](../../k8s/replayer.yaml). Run one experiment at a time on the shared topic.

```bash
bash experiments/run_final.sh e1 "$HOME/cityflow-results"
bash experiments/run_final.sh fixed "$HOME/cityflow-results"
bash experiments/run_final.sh hpa "$HOME/cityflow-results"
```

E1 uses the same first 40,000 trips in pickup-time order at each rate. Both trials ran before moving to the next rate, in the order 200, 800, 1,200, 1,000 and 600. The fixed E2 trials use those same 40,000 trips. HPA is off in the fixed trials.

Each HPA trial uses the first 90,000 trips. The replayer sends 6,000 at 200 trips/s for 30 seconds, 72,000 at 1,200/s for 60 seconds, then 12,000 at 200/s for 60 seconds. Use the send time of event index 6,000 to align lag and replica samples to the start of the burst. Index 78,000 marks the return to 200/s. The runner continues recording for 300 seconds after the backlog clears and restores the processor to two pods after both HPA trials.
