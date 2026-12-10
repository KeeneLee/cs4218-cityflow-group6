# CityFlow | CS 4218/5218, Group 6

CityFlow replays NYC yellow-taxi trips for January 8, 2025 in pickup-time order. Kafka partitions trips by pickup zone. The zone processors count pickups by minute in Redis. A Spark job reads the same day and writes hourly counts, average fares, and the ten most common routes to OCI Object Storage.

## Set up OCI and OKE

Use the course Terraform scaffold with the team's existing state. Copy [project.auto.tfvars](project.auto.tfvars) into the scaffold directory. Set the team-specific values in `terraform.tfvars`, run `terraform init`, `terraform plan`, and `terraform apply`, then use the scaffold's `kubeconfig_command` to connect to OKE. Run the Kubernetes commands below from the repository root.

Use the `cityflow` namespace. On a fresh cluster, create it with `kubectl create namespace cityflow`. Set up the team's private OCIR pull secret `ocir-secret` and the following Secrets in that namespace. Keep credentials and signed links outside Git.

| Secret | Required keys |
| --- | --- |
| `cityflow-kafka-auth` | `BOOTSTRAP`, `KAFKA_USER`, `KAFKA_PASS` for the OCI Streaming pool |
| `cityflow-mapreduce-pars` | `INPUT_PAR_URL` to read `nyc-tlc/yellow_tripdata_2025-01.parquet` and `RESULTS_PAR_URL` to write objects under the results bucket's `/o/` prefix |
| `cityflow-api-auth` | `HOURLY_REPORT_URL` and `ROUTES_REPORT_URL`, each a read link to its own JSON object |

## Images

The manifests reference the team images in OCIR. To rebuild in your own registry, provide a writable repository prefix in `REGISTRY`, log in to that registry, and build the four images below. Set the image paths in the manifests to match your registry. The lag sampler uses the processor image.

```bash
docker buildx build --platform linux/arm64,linux/amd64 --push -t "$REGISTRY/replayer:final" replayer
docker buildx build --platform linux/arm64,linux/amd64 --push -t "$REGISTRY/processor:batch-e1-2ede3ca" processor
docker buildx build --platform linux/arm64,linux/amd64 --push -t "$REGISTRY/mapreduce:final" mapreduce
docker buildx build --platform linux/arm64,linux/amd64 --push -t "$REGISTRY/api:v2" api
```

## Run the system

```bash
kubectl -n cityflow apply -f k8s/config.yaml -f k8s/redis.yaml -f k8s/processor.yaml -f k8s/api.yaml
kubectl -n cityflow rollout status deploy/zone-processor
kubectl create -f k8s/replayer.yaml
kubectl apply -f k8s/30-mapreduce-job.yaml
kubectl -n cityflow logs -f job/cityflow-mapreduce
kubectl -n cityflow port-forward svc/cityflow-api 8081:8080
```

The replayer defaults to 200 trips/s for the full pickup day. The Spark job writes `mapreduce/hourly/2025-01-08.json` and `mapreduce/routes/2025-01-08.json` in `4218-team6-results`. If you add a missing report URL to the API Secret after deployment, restart `deploy/cityflow-api` so its pods load that value. In a second terminal, query the live counts and batch reports.

```bash
curl -fsS http://localhost:8081/zones/live
curl -fsS http://localhost:8081/zones/236
curl -fsS http://localhost:8081/report/hourly | jq '.rows[:3]'
curl -fsS http://localhost:8081/report/routes | jq .
```

## Experiments

Use the [experiment runner](experiments/run_final.sh) and [recording instructions](experiments/results/README.md) to repeat the tests. E1 replayed the same 40,000 trips twice at each of five rates. E2 reused the two 1,200 trips/s runs with two processors, added six fixed-replica runs, and replayed two 90,000-trip bursts with autoscaling. The [run index](experiments/results/runs.csv) lists the 18 separate OKE runs and their archived logs.
