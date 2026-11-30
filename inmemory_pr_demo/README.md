# In-memory GitHub PR demo

A small, independent FastAPI project for a human-approved, single-user demo. It does not import the parent application and does not need a database, Temporal, Redis, object storage, or a background worker.

The only external integrations are the configured LiteLLM-compatible endpoint and GitHub. Run one FastAPI process for the full presentation. Run and approval state stays in that process's memory; a short-lived temporary directory holds the repository checkout while a request is active and is deleted afterward.

## What the demo does

1. The presenter selects one of the first ten public repositories available to the personal GitHub App installation, then submits a bug, feature, investigation, or refactor request.
2. FastAPI resolves and pins a source commit, downloads a bounded GitHub archive for that commit, and streams stage progress to the page.
3. Separate Repo Scout, Diagnostician, and Planner calls select evidence, explain a diagnosis, and propose a bounded file plan.
4. The page shows the diagnosis, paths, risks, and verification plan. Implementation pauses until the presenter explicitly approves or requests changes.
5. After approval, an Implementer call proposes a unified diff limited to the approved paths. The service applies the patch and checks its boundaries and supported syntax. It never runs repository code or test commands.
6. The GitHub App writes a branch and opens a draft PR. It does not merge the PR.

Each stage is an independent LiteLLM request, and progress is delivered with Server-Sent Events (SSE) over `fetch`. A small in-memory run record connects the initial plan request to the later approval request.

## Prerequisites

- Python 3.12 or newer
- A LiteLLM-compatible OpenAI API endpoint, API key, and three model aliases
- A GitHub App installed on your personal account with access to the repositories you want in the picker

For repository discovery and PR publishing, grant the GitHub App **Contents: read/write** and **Pull requests: read/write** on the repositories you want to use. The app does not need a webhook for this project. Keep the private key and LiteLLM key in your local `.env`; neither is placed in the browser.

## Run locally

From the repository root:

```sh
cd inmemory_pr_demo
python3 -m venv .venv
source .venv/bin/activate
pip install -e .
cp .env.example .env
```

Edit `.env` with your LiteLLM endpoint/key and model aliases, plus the GitHub App ID and private key.

Set the GitHub private key as a quoted value with line breaks represented by `\n`, for example:

```dotenv
GITHUB_APP_PRIVATE_KEY="-----BEGIN RSA PRIVATE KEY-----\n...key contents...\n-----END RSA PRIVATE KEY-----"
```

Start one server process:

```sh
uvicorn app.main:app --host 127.0.0.1 --port 8000 --workers 1
```

Open [http://127.0.0.1:8000](http://127.0.0.1:8000), select a repository from the dropdown, review the generated plan, then click approve to continue. The picker loads up to ten public repositories accessible to your personal GitHub App installation.

## Run flow and limits

- Only one run can be active at a time. After a PR is created, start a new run from the page.
- Repository picker entries are public repositories accessible to the installed GitHub App, sorted by name and limited to ten. It does not list every public GitHub repository.
- Approval state and run metadata are process-local and expire after four hours. A restart, redeploy, or different process loses them.
- Run exactly one server process. Multiple Uvicorn workers do not share RAM state.
- This project is designed for a local or single persistent-process demo host. A serverless host may route approval to a different process; supporting that reliably would require shared state or a stateless signed approval package.
- The demo API has no authentication because it is intended for localhost and one presenter. Bind to `127.0.0.1` as shown; do not expose it to a public or shared network without adding authentication.
- Repository contents are treated as untrusted input. Selected text is sent to the configured LiteLLM endpoint; repository code is never executed.
- The demo checks patch paths, rejects trailing whitespace in added lines, and checks Python, JSON, and TOML syntax for changed files. It does not require a system Git executable, run repository tests, install dependencies, or build the project.
- Only text unified diffs are supported. The plan is bounded to eight files; generated patches are limited to 500 KB and changed files to 1 MB each.
- Changes to Git metadata, secrets, CI, and workflow configuration are rejected. The presenter should still inspect the plan and resulting draft PR.
- Progress and aggregate LiteLLM token usage are visible in the page. Server logs include run IDs, stage failures, and integration status codes, but not prompt contents or credentials. Artifacts are not persisted.
- Keep the GitHub App limited to the repository used for the demo. The explicit approve button is a workflow gate, not an identity or access-control system.

## API endpoints

- `GET /health` — readiness and demo mode
- `GET /api/repositories` — first ten public repositories available to the App installation
- `POST /api/runs` — SSE stream through planning
- `GET /api/runs/{run_id}` — in-memory run summary
- `POST /api/runs/{run_id}/approval` — SSE stream for request changes or approved implementation and PR creation

Keep the LiteLLM key and GitHub App private key in the server-side `.env`; they are never sent to the browser. The UI has no credential prompts.
