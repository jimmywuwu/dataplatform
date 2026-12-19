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

Set `API_URL` to point the UI at another API address. The SQL endpoint is a stub until Trino is wired.
