# Data Platform

Control plane and web console for managing Spark and Flink jobs on Kubernetes.

## Layout
- `cmd/api`, `internal/api` – Go platform API (`/api/v1`, in-memory store with sample data)
- `web` – React + Vite console (jobs, runs, catalog, compute, SQL editor)
- `deploy/kind`, `deploy/infra`, `deploy/chart` – local cluster, PostgreSQL + S3 storage, Helm chart
- `examples` – verified Spark / Flink example manifests

## Local development
```bash
PORT=18080 go run ./cmd/api            # API
cd web && corepack pnpm install && corepack pnpm dev   # UI on http://127.0.0.1:15173 (proxies /api to :18080)
```
### Artifact uploads (S3)
The Files page stores jars / PySpark / SQL in the `spark-artifacts` bucket. Locally, forward the in-cluster S3 service and pass credentials from the dev secret:
```bash
kubectl -n dp-infra port-forward svc/s3 19000:9000 &
export S3_ENDPOINT=127.0.0.1:19000 S3_BUCKET=spark-artifacts
export S3_ACCESS_KEY=$(kubectl -n dp-infra get secret dp-credentials -o jsonpath='{.data.AWS_ACCESS_KEY_ID}' | base64 -d)
export S3_SECRET_KEY=$(kubectl -n dp-infra get secret dp-credentials -o jsonpath='{.data.AWS_SECRET_ACCESS_KEY}' | base64 -d)
PORT=18080 go run ./cmd/api
```
Without `S3_ENDPOINT` the file endpoints return 503. Set `S3_USE_SSL=true` for AWS S3.

### Running jobs on Kubernetes
Add `K8S_ENABLED=true K8S_NAMESPACE=default K8S_CONTEXT=kind-dataplatform` to the API environment (with the S3 variables above).
The API then turns each job version into a `SparkApplication` / `FlinkDeployment`, downloads the artifact from S3 in an init container, and a reconciler mirrors the cluster status back every 2 s. Instances created this way are real; the seeded sample instances are not touched. Requires the Spark and Flink operators (see `examples/`) and a `dp-s3-credentials` secret, which the API creates from `S3_ACCESS_KEY` / `S3_SECRET_KEY`.
Optional: `K8S_S3_ENDPOINT` (in-cluster S3 URL, default `http://s3.dp-infra.svc.cluster.local:9000`).

Set `API_URL` to point the UI at another API address. The SQL endpoint is a stub until Trino is wired.
