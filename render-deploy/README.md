# ENVISION Render Web Service

Uses the exact approved `dashboard-pro/` UI and original read-only historical queries. No Spark, no production lake writes, no changes to main. Operational tab shows exported snapshots only; controls stay disabled. AQ is derived from verified local cached TARs only when explicitly approved at export; unavailable years remain unavailable. Do not upload raw AQ archives. AI uses original consent-based event explanation; keys are server env only. Shared Basic Auth required for all pages and API routes except `/healthz`. Three AI requests per minute and thirty per UTC day per service process; restart resets in-memory quota. Configure provider-side limits and use a dedicated project key. No anonymous access in this version. Share only with authorized team members.

## Local preparation

Extract the distribution ZIP and run Prepare-N07-Render.ps1. It verifies the final team ZIP and snapshot/audit SHA256, exports a separate data ZIP under Downloads, and stages only `render-deploy/` in a new worktree based on origin/main. Inspect staged files, commit, push `feat/n07-render-web-service`.

## Data

With group and data-source permission, upload only `N07-render-snapshot.zip` to a **private** Hugging Face dataset repository separate from the production lake. Pin the dataset commit (40-char SHA) and ZIP SHA256. Create a fine-grained read-only token limited to this dataset. Never put tokens or the data ZIP in GitHub. Build downloads and verifies exact ZIP and internal file checksums plus known final DB/audit SHA256. `HF_TOKEN` should not grant lake write access.

## Render

New Web Service, existing GitHub repo `phinn-19/environmental-event-bigdata`, branch `feat/n07-render-web-service`, root directory blank, Python runtime. Build: `bash render-deploy/build.sh`. Start: `gunicorn --chdir render-deploy --bind 0.0.0.0:$PORT --workers 1 --threads 4 --timeout 180 'hosted:create_app()'`. Health check: `/healthz`. Environment: `PYTHON_VERSION=3.12.10`, `N07_HF_REPO`, `N07_HF_REVISION`, `N07_SNAPSHOT_SHA256`, `HF_TOKEN`, `N07_VIEW_PASSWORD` (unique 16+ chars), optional `GEMINI_API_KEY`, `GROQ_API_KEY`, `GEMINI_MODEL`, `GROQ_MODEL`. Use default Render HTTPS URL for same-origin checks. Use one worker. Disable auto-deploy until stable. Free instance can sleep, may be slow or too small; evaluate usage before choosing a paid plan. No persistent disk necessary for immutable build snapshot. Refresh data by exporting and pinning a new approved snapshot via deliberate build.

Validation: start app, check 938/945 days and 109155 events, map and filters, approved AQ layers if exported, operational snapshot and AI consent/response. Verify anonymous access denied and POST operation disabled. Actual Render deploy, HF transfer, source permission and real provider calls not yet verified by this package.
