# Patchwork agent workflow service

Patchwork accepts a public GitHub repository URL and a bug or feature request, investigates it with separate agent stages, waits for a reviewer, then implements, verifies, and opens a draft pull request.

The existing [`index.html`](./index.html) is a standalone UI simulator. This Python service is the first backend implementation; it does not currently serve that HTML file.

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
pip install -e .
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

- `LITELLM_BASE_URL` is the LiteLLM OpenAI-compatible `/v1` base. `LITELLM_API_KEY` stays on the general worker and is never sent to repository code or the sandbox. Use separate model aliases and LiteLLM key/team budgets for scout, reasoning, and coding usage.
- For Temporal Cloud or a secured Temporal cluster, configure `TEMPORAL_API_KEY` or the mTLS certificate paths and TLS settings in each process-specific environment. The SDK supports API-key and mTLS client connections. [Temporal client connection options](https://docs.temporal.io/develop/python/client/temporal-client)
- The GitHub App must be installed on the submitted repo. The publisher creates a short-lived installation token, commits approved text changes through GitHub's Git database API, and opens a **draft** PR. Public read access alone is not enough to write a PR.
- The database stores run state and event metadata. Set `ARTIFACT_BACKEND=s3` with an S3 bucket before horizontally scaling; local artifact storage is for one-machine development. Configure bucket lifecycle retention and restricted run-scoped access.
- Set `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` to an OTLP/HTTP collector endpoint to export API and worker spans. Run events remain queryable from the API and can be shipped to a log backend separately.
- Deploy the API, general workers, and sandbox workers separately. Production configuration requires Postgres, S3-compatible artifact storage, a digest-pinned sandbox image, and a hardened runtime. Keep the sandbox pool on restricted nodes with no model/GitHub secrets; use gVisor/Kata or an equivalent runtime (`SANDBOX_RUNTIME`). Put resource quotas and concurrency limits around each tenant and repository.
- The included bearer-token roles are a starter authentication boundary, not a multi-tenant identity system. Before production exposure, replace them with OIDC/JWT principals and enforce tenant/repository authorization on every read, approval, and cancellation. Require reviewers to be distinct from requesters. Protect Temporal and the database with TLS, private networking, backup, and retention policies.
- Add an evaluation suite and integration tests before deploying. This initial implementation has not been wired to a live LiteLLM gateway, Temporal service, or GitHub App.

## Current boundary

The service has real API, workflow, persistence, agent-call, sandbox, and GitHub App code paths. It still needs deployment-specific authentication, model aliases, the GitHub App installation, a trusted sandbox image with the repository's test toolchain, and production infrastructure configuration. Until those are set, runs will stop safely at the corresponding integration stage and will not publish an unverified patch.
