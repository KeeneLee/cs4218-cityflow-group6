# CityFlow CS 4218/5218 Group 6

CityFlow replays NYC yellow-taxi trips into Kafka. Two processors count pickups by zone and minute in Redis. A Spark job writes hourly trip counts and average fares to Object Storage. The API serves both results.

## Build the images

The D2 manifests already point to the team images in OCIR. To rebuild them, run these commands from the repository root with Docker and Buildx.

```bash
docker login ord.ocir.io
REGISTRY=ord.ocir.io/axfjmzzptl5d/4218-team6
docker buildx build --platform linux/arm64 --push -t "$REGISTRY/processor:d2" processor
docker buildx build --platform linux/arm64 --push -t "$REGISTRY/mapreduce:d2" mapreduce
docker buildx build --platform linux/arm64 --push -t "$REGISTRY/api:v2" api
```

The replay Job uses the existing five-trip image by digest. To rebuild it, first prepare `replayer/input/trips.tsv` using the [D1 setup instructions](https://github.com/KeeneLee/cs4218-cityflow-group6/blob/6ce6fd3/README.md#2-prepare-trip-input). Then build it and update the image in `k8s/m2-replayer.yaml` to the new digest.

```bash
docker buildx build --platform linux/arm64 --push -t "$REGISTRY/replayer:d2" replayer
```

## Run on OKE

Use Cloud Shell with the course OKE cluster connected. If needed, create the namespace with `kubectl create namespace cityflow`. The [D1 setup instructions](https://github.com/KeeneLee/cs4218-cityflow-group6/blob/6ce6fd3/README.md#1-provision-oci-resources) cover Terraform and connecting to OKE.

Reuse the team's existing Kubernetes Secrets. For a fresh namespace, set up `ocir-secret` using the course's OCIR setup, then create the following application Secrets before their workloads start.

| Secret | Values |
| --- | --- |
| `cityflow-kafka-auth` | `BOOTSTRAP`, `KAFKA_USER`, `KAFKA_PASS` |
| `cityflow-mapreduce-pars` | `INPUT_PAR_URL` for reading the taxi Parquet file and `RESULTS_PAR_URL` for writing to the results bucket. The results link ends in `/o/`. |
| `cityflow-api-auth` | `HOURLY_REPORT_URL` for reading the JSON object after Spark uploads it. |

Replace `SECRET_NAME` below, enter the required `KEY=value` lines, then press Ctrl+D. Keep the actual values out of Git.

```bash
kubectl -n cityflow create secret generic SECRET_NAME --from-env-file=/dev/stdin
```

### 1. Start Redis and the Kafka processors

```bash
kubectl -n cityflow apply -f k8s/config.yaml -f k8s/redis.yaml -f k8s/processor.yaml
```

### 2. Replay five trips

Run the first command once to load the replay script. Run the second command for each replay.

```bash
kubectl -n cityflow create configmap cityflow-replayer-code --from-file=replayer/replayer.py
kubectl create -f k8s/m2-replayer.yaml
```

Check the pods and processor logs.

```bash
kubectl -n cityflow get pods -o wide
kubectl -n cityflow logs deploy/zone-processor
```

### 3. Run the hourly Spark job

```bash
kubectl apply -f k8s/30-mapreduce-job.yaml
kubectl -n cityflow logs -f job/cityflow-mapreduce
```

The job uploads `mapreduce/hourly/2025-01-08.json` to `4218-team6-results`. To run it again, use a new Job name in the manifest.

### 4. Test the API

After creating the Secret with the hourly report link, deploy the API and keep port forwarding open.

```bash
kubectl apply -f k8s/api.yaml
kubectl -n cityflow port-forward svc/cityflow-api 8081:8080
```

Run these commands in a second terminal.

```bash
curl http://localhost:8081/zones/live
curl http://localhost:8081/report/hourly | jq .
```

## D2 contributions

See [CONTRIBUTIONS.md](CONTRIBUTIONS.md) for each member's work and commits.

