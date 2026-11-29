# Member 3 dashboard

Reads the validated `data/events/events.json` contract. The active session polls the content every 15 seconds by default and reruns on change. It does not call source APIs or automatically call LLM. Synthetic preview is opt-in via `EVENT_DASHBOARD_FIXTURE=1` and prominently labeled. See [runbook](../../docs/MEMBER3_AUTOMATION.md).
