# Patchwork agent workflow service

Patchwork accepts a public GitHub repository URL and a bug or feature request, investigates it with separate agent stages, waits for a reviewer, then implements, verifies, and opens a draft pull request.

The standalone UI simulator is included at [`index.html`](./index.html) and copied to [`public/index.html`](./public/index.html) for Vercel's static CDN. It does not call the live API. For a real, ephemeral GitHub App flow, deploy [`public/live-demo.html`](./public/live-demo.html) and use the demo API described below.

## Workflow placement

FastAPI is the authenticated control surface. It validates requests, writes the run and a workflow outbox record in one database transaction, and returns `202 Accepted` with a run ID. A separate dispatcher starts Temporal workflows and delivers reviewer decisions from the outbox. Temporal persists progress and holds the human approval wait state.

Agents are separate Temporal activities with typed JSON outputs and stage-specific prompts:

1. **Repo scout** builds a bounded file index and selects relevant files.
2. **Diagnostician** proposes a root cause with evidence and uncertainty.
3. **Planner** prepares a path-scoped plan and test proposal.
4. **Reviewer** approves the current plan hash or asks for a bounded revision.
5. **Implementer** returns a unified diff limited to approved paths.
6. **Verifier** runs on a separate Temporal queue inside a network-isolated container.
7. **GitHub publisher** uses a GitHub App installation token to create a draft PR only after approval and verification.

The planner and implementer never receive GitHub or LiteLLM credentials. Repository text is passed as untrusted data, not as agent instructions. Run events contain stage, actor, trace ID, model alias, and usage metadata; prompts and raw model responses are not copied into the event log. Artifacts are checksummed and stored separately from run state.

The path policy blocks automated changes to CI/workflow definitions and common credential files. Each approved plan is bound to a pinned source commit and a SHA-256 plan hash; the GitHub publisher checks the changed file set against that approved plan again before writing a branch.

## Run locally

Requirements: Python 3.12+, Git, Docker, and the [Temporal CLI](https://docs.temporal.io/cli). The LiteLLM gateway and a GitHub App are needed for a real end-to-end run.

```sh
python -m venv .venv
source .venv/bin/activate
pip install -e '.[worker,local]'
cp .env.api.example .env.api
cp .env.worker.example .env.worker
cp .env.sandbox.example .env.sandbox
```

Edit `.env.api` and set separate random values for `API_BEARER_TOKEN` and `APPROVAL_BEARER_TOKEN`. Edit `.env.worker` with your LiteLLM key/model aliases and GitHub App ID/private key. Keep credentials out of `.env.sandbox`; install the GitHub App on each target repository with **Contents: read/write** and **Pull requests: read/write** permissions.

Build the local sandbox image:

```sh
docker build -f docker/sandbox-python.Dockerfile -t patchwork-python-sandbox:latest .
```

In separate terminals, start Temporal, migrate the database, and run the API, general worker, and sandbox worker:

```sh
temporal server start-dev
PATCHWORK_SETTINGS_FILE=.env.api alembic upgrade head
PATCHWORK_SETTINGS_FILE=.env.api uvicorn app.api:app --host 127.0.0.1 --port 8000
PATCHWORK_SETTINGS_FILE=.env.worker patchwork-worker
PATCHWORK_SETTINGS_FILE=.env.sandbox patchwork-sandbox-worker
```

The default database is a local SQLite file. Use Postgres for multiple API/worker replicas. The sandbox worker uses its own settings file and does not need LiteLLM or GitHub credentials. The agent and sandbox workers must share the same `WORKSPACE_ROOT`; use a shared encrypted volume when placing them on separate hosts. The default sandbox command parses Python source without importing or executing repository code, and fails closed if the repository has no indexed Python files. For meaningful tests, build a trusted sandbox image with the target toolchain and dependencies already installed, then set `SANDBOX_IMAGE` and `SANDBOX_COMMAND` in `.env.sandbox`. The configured command is trusted operator configuration; repository files must never choose it.

## API sketch

Start a run using the requester token:

```sh
curl -X POST http://localhost:8000/v1/runs \
  -H "Authorization: Bearer $API_BEARER_TOKEN" \
  -H "Idempotency-Key: issue-482-attempt-1" \
  -H "Content-Type: application/json" \
  -d '{"repo_url":"https://github.com/acme/payments-api","request":"Prevent duplicate payment creation when clients retry a timed-out request.","request_type":"bug"}'
```

Read the run with `GET /v1/runs/{run_id}`. Once a plan is ready, the response includes `plan_hash`; approve or request a revision with the separate reviewer token:

```sh
curl -X POST "http://localhost:8000/v1/runs/$RUN_ID/approval" \
  -H "Authorization: Bearer $APPROVAL_BEARER_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"decision":"approve","plan_hash":"<64-character-plan-hash>"}'
```

`GET /v1/runs/{run_id}/events` streams run events using Server-Sent Events. `GET /v1/runs/{run_id}/artifacts/{name}` returns an artifact after validating its checksum. `POST /v1/runs/{run_id}/cancel` requests durable workflow cancellation. `/health/live` and `/health/ready` are provided for service checks.

## Configuration and production notes

- `LITELLM_BASE_URL` is the LiteLLM OpenAI-compatible `/v1` base. Durable workflow worker code and the request-scoped demo Function use `LITELLM_API_KEY`; it is never sent to repository code. On Vercel, project environment variables are available to both the Function and Daemon, so use encrypted project secrets and keep application code paths least-privileged. Use separate model aliases and LiteLLM key/team budgets for scout, reasoning, and coding usage.
- For Temporal Cloud or a secured Temporal cluster, configure `TEMPORAL_API_KEY` or the mTLS certificate paths and TLS settings in each process-specific environment. The SDK supports API-key and mTLS client connections. [Temporal client connection options](https://docs.temporal.io/develop/python/client/temporal-client)
- The GitHub App must be installed on the submitted repo. The publisher creates a short-lived installation token, commits approved text changes through GitHub's Git database API, and opens a **draft** PR. Public read access alone is not enough to write a PR.
- The database stores run state and event metadata. Set `ARTIFACT_BACKEND=s3` with an S3 bucket before horizontally scaling; local artifact storage is for one-machine development. Configure bucket lifecycle retention and restricted run-scoped access.
- Set `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` to an OTLP/HTTP collector endpoint to export API and worker spans. Run events remain queryable from the API and can be shipped to a log backend separately.
- For non-Vercel deployments, run the API, general workers, and sandbox workers separately. Production configuration requires Postgres and shared S3-compatible artifact storage. Keep untrusted repository execution in an isolated sandbox with no model or GitHub credentials. Put resource quotas and concurrency limits around each tenant and repository.
- The included bearer-token roles are a starter authentication boundary, not a multi-tenant identity system. Before production exposure, replace them with OIDC/JWT principals and enforce tenant/repository authorization on every read, approval, and cancellation. Require reviewers to be distinct from requesters. Protect Temporal and the database with TLS, private networking, backup, and retention policies.
- Add an evaluation suite and integration tests before production use. The hackathon demo below connects LiteLLM and a GitHub App directly; the durable workflow still requires Temporal, PostgreSQL, and shared artifact storage.

## Hackathon demo without Postgres, Temporal, or S3

`APP_ENV=demo` exposes a separate `/v1/demo` API and disables the normal durable workflow routes. It uses the real LiteLLM gateway and GitHub App to investigate a repository, return a plan, wait for your explicit approval, apply the approved patch, perform static syntax checks, and create a **draft** pull request. The demo API has no application bearer-token prompt; it assumes the request has already passed your verified-user access gate.

The demo does not use a database, Temporal service, or artifact bucket. `DATABASE_URL=sqlite+aiosqlite:///:memory:` is available for local setup, but demo endpoints do not persist run state there. Instead, the plan and approval requests are connected by a short-lived signed token held in the browser page, so approval works across Vercel Function instances without server-side process memory. Repository workspaces are unpacked under `/tmp` and deleted after each request. Artifacts and stage logs are streamed to the page and are not persisted. A page refresh loses the current run; this mode is for a controlled presentation, not production.

For a local presentation, install the local runtime extra, copy the example settings, fill in the LiteLLM and GitHub App values, then start FastAPI:

```sh
python -m venv .venv
source .venv/bin/activate
pip install -e '.[local]'
cp .env.demo.example .env.demo
# Edit .env.demo; generate the state-signing secret with: openssl rand -hex 32
PATCHWORK_SETTINGS_FILE=.env.demo uvicorn app.api:app --host 127.0.0.1 --port 8000
```

With `APP_ENV=demo`, FastAPI serves the live page from `public/` at `http://127.0.0.1:8000/live-demo.html`. In Vercel, protect the deployment with the verified-user access control configured for your project; the demo endpoints rely on that upstream gate.

1. Import this repository into Vercel with the repository root (`.`) as the Root Directory and the FastAPI framework preset. Vercel serves files in `public/` from its CDN, so `/live-demo.html` is available alongside the API.
2. In the Production environment, add the variables from [`.env.demo.example`](./.env.demo.example), including a random `DEMO_STATE_SECRET` of at least 32 characters. Do not paste secrets into Git or the HTML page. Protect the deployment with your verified-user access control; the page has no requester or reviewer token fields.
3. Set `APP_ENV=demo`, `DATABASE_URL=sqlite+aiosqlite:///:memory:`, and `WORKSPACE_ROOT=/tmp/patchwork/workspaces`. The demo checks changed Python, JSON, and TOML syntax in-process; it never executes repository code or claims to run the repository's test suite.
4. Add the LiteLLM base URL, a newly rotated LiteLLM key, and the three model aliases. Add the GitHub App ID and private-key PEM as Vercel encrypted environment variables. Install the app on the demo repository with **Contents: read/write** and **Pull requests: read/write** permissions.
5. Deploy to Production. The existing worker Daemon stays healthy but idles in demo mode; the demo endpoints run directly in the FastAPI Function and do not dispatch Temporal workflows. Daemons currently run only on Production deployments during beta.
6. Open `https://<deployment-domain>/live-demo.html` after signing in through the verified-user gate. Submit a small public Python repository that you control, review the generated plan, approve it, then follow the returned draft PR link.

The demo limits source snapshots to 50 MB compressed / 75 MB unpacked and 3,000 files. Function duration and LiteLLM latency still apply; set `LITELLM_TIMEOUT_SECONDS` to fit the Vercel plan and choose a small repository. Only approve a plan after reviewing its paths and proposed behavior.

## Deploy API and workers on Vercel

The FastAPI API runs as a Vercel Python Function (`pyproject.toml` points to `app.api:app`). The Temporal dispatcher and workflow worker run as the `patchwork-worker` Vercel Daemon configured in [`vercel.toml`](./vercel.toml). The worker uses Vercel Sandbox microVMs for repository verification, and each agent stage can reconstruct its checkout from the pinned Git commit and durable artifacts after a daemon restart. The human plan approval remains a persisted Temporal signal delivered through the database outbox.

The deployment still needs managed services for PostgreSQL, Temporal Cloud, and S3-compatible artifact storage. The API writes the run and outbox record together; the daemon starts the Temporal workflow and delivers approvals, cancellations, and stage work. Keep `SANDBOX_BACKEND=vercel` and set `SANDBOX_TASK_QUEUE` to the same value as `TEMPORAL_TASK_QUEUE` so the daemon handles verification on the same worker queue. The Vercel Sandbox SDK starts a fresh microVM with network access denied, bounded CPU/memory/time, and bounded verification logs. For repositories that need additional test dependencies, build a trusted custom Vercel Sandbox image and set `VERCEL_SANDBOX_IMAGE`; do not install dependencies from an unreviewed repository during a run.

Link this repository to a Vercel project and deploy to production (Daemons are currently production-only):

```sh
npm install --global vercel
vercel link
```

Set these Vercel project environment variables for Production:

- `APP_ENV=production`
- `DATABASE_URL` using the provider's pooled PostgreSQL endpoint and the `postgresql+asyncpg://` SQLAlchemy scheme
- `TEMPORAL_ADDRESS`, `TEMPORAL_NAMESPACE`, `TEMPORAL_API_KEY`, and `TEMPORAL_TLS=true` for Temporal Cloud
- `TEMPORAL_TASK_QUEUE=patchwork-repo-runs` and `SANDBOX_TASK_QUEUE=patchwork-repo-runs`
- `SANDBOX_BACKEND=vercel` and `SANDBOX_COMMAND` (for example, a trusted `pytest -q` command when the image includes the project dependencies)
- `API_BEARER_TOKEN` and a different `APPROVAL_BEARER_TOKEN`, each at least 32 characters
- `ARTIFACT_BACKEND=s3`, `ARTIFACT_S3_BUCKET`, `ARTIFACT_S3_PREFIX`, and the S3-compatible credentials/endpoint settings required by `boto3`
- `LITELLM_BASE_URL`, `LITELLM_API_KEY`, and the three model aliases
- `GITHUB_APP_ID` and `GITHUB_APP_PRIVATE_KEY`

Do not set `PATCHWORK_PROCESS_ROLE` in the project environment. The worker image sets it to `worker`; the Function defaults to `api`. Vercel project environment variables are visible to both the Function and Daemon, so keep all credentials in Vercel's encrypted environment settings and never pass them into a Sandbox or repository process. Sandbox credentials use Vercel's Daemon OIDC identity. Install the GitHub App on each target repository with **Contents: read/write** and **Pull requests: read/write** permissions.

Run the first database migration once, using the production database URL from your secret manager, then deploy:

```sh
PATCHWORK_SETTINGS_FILE=.env.production alembic upgrade head
vercel deploy --prod
```

`/health/ready` checks the API database. It does not require an API-to-Temporal connection because workflow dispatch belongs to the daemon. Check Vercel Function and Daemon logs, the run event stream, Temporal visibility, and the S3 artifacts for an end-to-end run. The SSE connection is bounded by the Function duration; clients should reconnect with `Last-Event-ID` or poll `GET /v1/runs/{id}`. Start with a public repository whose test dependencies are available in the configured trusted Sandbox image. Do not use SQLite or local artifact storage in Vercel because function and daemon filesystems are ephemeral.

Vercel Daemons are currently in public beta and run only in production; one `iad1` instance is configured as a safe starting point. Scale its instance count after configuring Temporal worker capacity and database/S3 quotas. Temporal Cloud, PostgreSQL, S3-compatible storage, LiteLLM, and the GitHub App remain external integrations.

## Current boundary

The `demo` path can create a real GitHub draft PR without Postgres, Temporal, or S3. Its signed approval state, streamed events, and temporary workspaces are ephemeral; verification checks supported file syntax and does not run repository tests. The full durable workflow still requires an authenticated Vercel project, the database migration, PostgreSQL, Temporal Cloud, shared S3-compatible artifact storage, LiteLLM, and an installed GitHub App. Neither path merges a PR automatically.
