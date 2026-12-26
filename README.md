# Data Platform

Control plane and web console for managing Spark and Flink jobs on Kubernetes.

## Layout
- `cmd/api`, `internal/api` – Go platform API (`/api/v1`, state in memory, mirrored to `STATE_FILE`)
- `web` – React + Vite console (jobs, runs, catalog, compute, SQL editor)
- `deploy/kind`, `deploy/infra` – local cluster, PostgreSQL + S3 storage
- `deploy/chart`, `deploy/k3s` – Helm chart (API + console + S3) and how to run it on a server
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

### Python jobs (`python-batch`)
One Kubernetes Job runs `python <file.py|.pyz> <args>` in the image from `deploy/python-runtime` (`make python-runtime` builds it and loads it into kind). `conf` entries become environment variables; they are stored and shown in plain text. Put keys in a Kubernetes secret whose name starts with `job-` and list the name under `secrets`; the platform never sees the values:
```bash
kubectl create secret generic job-finance --from-env-file=finance.env   # KEY=value lines; keep this file out of git
```
A failed run is not retried. On timeout the pod is stopped but kept, so its log stays readable. A job can have a cron schedule with a time zone (job page, or `PATCH /api/v1/jobs/{id}` with `schedule` and `timezone`): a run is skipped while the previous one is active, and runs missed while the API was down are made up for once.

Set `API_URL` to point the UI at another API address. The SQL endpoint is a stub until Trino is wired.

## MCP server (let other agents operate jobs)

`cmd/mcp` exposes the platform to any MCP client. It is a thin client of the REST API, so the API's validation and guardrails apply.

| Tool | Kind |
|---|---|
| `list_jobs`, `get_job`, `list_instances`, `get_instance`, `get_logs` (`app` / `submit`), `get_ui_link`, `list_engines`, `list_files` | read |
| `run_job`, `restart_instance`, `trigger_savepoint` | write |
| `stop_instance` | write (marked destructive) |

Environment: `DP_API_URL` (default `http://127.0.0.1:18080`), `DP_PUBLIC_URL` (base for UI links), `DP_API_TOKEN` (optional bearer for the API), `MCP_READ_ONLY=true` or `-read-only` (registers read tools only).

```bash
# local agent over stdio, e.g. Claude Code
claude mcp add dataplatform -- go run ./cmd/mcp            # add -read-only for observe-only access
# remote agents over streamable HTTP (a token of 16+ characters is mandatory)
MCP_TOKEN=$(openssl rand -hex 16) go run ./cmd/mcp -http :18090   # endpoint: /mcp, header: Authorization: Bearer <token>
```

With `API_TOKEN` set, the API and the console require it: as a bearer token (`DP_API_TOKEN` for the MCP server) or as the password in the browser's login prompt. Without it they are open to anyone who can reach the port.

## Deploying
See [deploy/k3s/README.md](deploy/k3s/README.md) for a single server with k3s. API settings for other setups: `STATE_FILE` (without it, jobs are lost on restart), `SEED=false` (no sample data), `API_TOKEN`, `PYTHON_RUNTIME_IMAGE`.
