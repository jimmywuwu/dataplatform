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
Set `API_URL` to point the UI at another API address. The SQL endpoint is a stub until Trino is wired.
