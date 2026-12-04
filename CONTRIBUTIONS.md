# D2 checkpoint contributions

## Qiao Li

- Configured the D2 replay Job in the shared `cityflow` namespace (`1342056`).
- Documented the replay prerequisites and verification commands (`6ce6fd3`).
- Added the MapReduce image repository to the Terraform settings (`91a83d5`).

## Tyler Nguyen

- Built the Kafka zone processor and its two-replica Deployment (`bb25d44`).
- Added duplicate detection and per-minute pickup counts by zone (`bb25d44`).
- Deployed Redis and documented the keys used by the API (`bb25d44`).

## Janie Shin

- Implemented Spark MapReduce for hourly trip counts and average fares (`a76926d`).
- Added the batch Dockerfile and Kubernetes Job manifest (`a76926d`).
- Added JSON output and upload to the OCI results bucket (`a76926d`).

## Mingyeung Wu

- Built the Flask API for live pickup counts and zone history from Redis (`0630326`).
- Added report endpoints that read JSON from Object Storage (`0630326`).
- Added the API Dockerfile, Deployment, Service, and readiness probe (`0630326`).
