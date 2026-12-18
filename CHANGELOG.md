# Changelog

## 1.0.0 - 2026-12-18

- Initial WebSocket and Server-Sent Events transport test sample for App Service Builder.
- `node:http` server with the `ws` package: `/ws` echo, broadcast, server pings, and uptime on close.
- SSE endpoints `/sse/heartbeat` (comment heartbeats, `retry:`, event ids, `Last-Event-ID` resume)
  and `/sse/silent` (idle-timeout probe).
- Chunked `/api/stream`, `/api/long-poll`, and `/api/connections` diagnostics.
- `scripts/verify.ps1` fast suite plus `-IdleTest` and `-SoakMinutes` characterization modes.
- `node:test` suite and GitHub Actions validation.
