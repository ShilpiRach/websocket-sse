# WebSocket and SSE realtime transport sample for App Service Builder

A small Node.js 24 test fixture that characterizes how App Service Builder handles long-lived
connections: WebSockets, Server-Sent Events (SSE), chunked responses, and long polling.
It uses plain `node:http` plus the [`ws`](https://github.com/websockets/ws) package, with no
frontend build. The browser UI at `/` has buttons and log panes for every test, and
[`scripts/verify.ps1`](scripts/verify.ps1) exercises every feature listed below.

> This is a test sample, not a production template. Its diagnostic endpoints are public and
> unauthenticated. Results here were validated locally (directly and behind a local
> approximation of the Builder proxy path); none of the "Builder expectation" entries below
> have been confirmed on a live App Service Builder app yet.

## Feature test matrix

| Feature | Route | How `verify.ps1` checks it | Builder expectation |
| --- | --- | --- | --- |
| Home page and UI | `/` | 200 and contains "WebSocket and SSE realtime sample is running" | Expected to work |
| Health check | `/api/health` | 200 and `{"status":"ok"}` (also `builder.yaml` `healthCheckPath`) | Expected to work |
| Version | `/api/version` | 200 and `"app":"websocket-sse"`; reports `ws` and Node.js versions | Expected to work |
| Request hook header | `/middleware-check` | Response header `x-builder-apps-proxy: active` | Expected to work |
| Static asset | `/assets/app.js` | 200 and expected content | Expected to work |
| Chunked streaming | `/api/stream` | `HttpClient` + `ResponseHeadersRead`: all 5 chunks, first bytes arrive ≥ 1 s before completion (buffered = FAIL) | Expected to work |
| SSE heartbeat | `/sse/heartbeat?interval=15` | `interval=2`: ≥ 3 `: heartbeat` comments within 8 s; `retry:` and `id:` present | Expected to work |
| SSE `Last-Event-ID` resume | `/sse/heartbeat` | Sends `Last-Event-ID: 41`; first event must be `id: 42` with `resumedFrom: 41` | Expected to work |
| Long poll | `/api/long-poll?wait=30` | `wait=2` holds ≥ 1.8 s and returns `reason: timeout` | Expected to work below 100 s; see hypotheses |
| WebSocket upgrade | `/ws` | `ClientWebSocket` over `ws://` or `wss://` (derived from `-BaseUrl`) receives `welcome` | Untested on Builder |
| WebSocket echo | `/ws` | `{"type":"echo"}` round-trip | Untested on Builder |
| WebSocket broadcast | `/ws` | Second client receives first client's `{"type":"broadcast"}` | Untested on Builder; requires Maximum replicas = 1 |
| WebSocket uptime on close | `/ws` | `{"type":"bye"}` → close code 1000 with reason `uptimeMs=<n>` | Untested on Builder |
| Connection inventory | `/api/connections` | Reports ≥ 2 WebSocket connections while both test clients are open | Requires Maximum replicas = 1 |
| Idle cut of silent SSE | `/sse/silent?after=120` | `-IdleTest`: stream is cut before the second event | Known gap by design (100 s idle timeout) |
| Heartbeat keeps SSE alive | `/sse/heartbeat?interval=15` | `-IdleTest`: stream stays open past `IdleSeconds + 20` | Expected to work |
| Max stream duration / scale-to-zero | `/ws`, `/sse/heartbeat` | `-SoakMinutes N`: reports if and when each connection drops | Untested on Builder (measurement only) |

## Endpoints

| Route | Behavior |
| --- | --- |
| `/ws` | WebSocket. Sends `welcome`; echoes `{"type":"echo","text":…}` (and any non-JSON text); `{"type":"broadcast","text":…}` goes to every connected client and completes pending long polls; `{"type":"bye"}` closes with reason `uptimeMs=<n>`. Sends a protocol ping plus a `server-ping` JSON message every `WS_PING_SECONDS` (default 25, `0` disables); `/ws?ping=<seconds>` overrides it per connection. Uptime is logged and listed in `/api/connections` on every close. |
| `/sse/heartbeat?interval=15&dataInterval=5` | SSE. `retry: 3000`, an immediate `ready` event, a `: heartbeat` comment every `interval` s, and a `tick` data event every `dataInterval` s (default 5, `0` disables). Event ids continue from `Last-Event-ID` (header, or `lastEventId` query) on reconnect. |
| `/sse/silent?after=120` | SSE. Event `first` (`id: 1`), then no bytes for `after` s, then event `second` (`id: 2`) and the stream ends. |
| `/api/stream` | `text/plain` chunked response: 5 chunks 500 ms apart. |
| `/api/long-poll?wait=30` | Holds the request up to `wait` s (0–900), then returns JSON with `reason: "timeout"`. Returns early with `reason: "broadcast"` when a WebSocket client broadcasts. |
| `/api/connections` | In-memory WebSocket, SSE, and long-poll counts with per-connection uptime, plus the last 20 closed connections and their uptime. |

All state is in memory per process. The app trusts nothing from forwarding headers; it only
echoes `X-Forwarded-Host` in the WebSocket `welcome` message for diagnostics. It has no
CSRF/origin-sensitive form posts, so no forwarded-host configuration is needed. The browser UI
derives `wss://` from `https:` pages, so it works behind TLS-terminating proxies.

## Deploy to App Service Builder

[`builder.yaml`](builder.yaml) defines one `web` component: Node.js 24, `npm start`, port 8080,
health check `/api/health`.

- **Portal:** in the [App Service Builder Portal](https://builder.appservice.azure.com/), choose
  **Create**, connect this repository (or your fork) and branch, set visitor sign-in to **Off** so
  `verify.ps1` can reach the app, then **Create and deploy**.
- **Builder CLI:** from a clone, run `builder login`, `builder app create`, then
  `builder app deploy --name <app-name> --subscription <id> --resource-group <rg>`.
  See the [Builder CLI quickstart](https://builder.appservice.azure.com/docs/quickstarts/builder-cli).

**Set Maximum replicas = 1** for the web component. Broadcast and `/api/connections` use
in-memory state; with more than one replica, clients connected to different replicas will not see
each other's broadcasts and counts will be per replica.

## Run locally

```sh
npm ci
npm start                     # http://localhost:8080
WS_PING_SECONDS=10 npm start  # faster WebSocket pings
```

```sh
npm run check   # syntax check
npm test        # node:test suite
```

## `verify.ps1`

Requires PowerShell 7.2+.

```powershell
# Fast suite (~15 s): health, version, hook header, stream timing, SSE, long poll, WebSocket
pwsh -NoProfile -File ./scripts/verify.ps1 -BaseUrl http://localhost:8080

# Idle-timeout proof (adds IdleSeconds + 20 s)
pwsh -NoProfile -File ./scripts/verify.ps1 -BaseUrl <url> -IdleTest [-IdleSeconds 100]

# Soak: keep a WebSocket and a heartbeat SSE stream open for N minutes; report drops
pwsh -NoProfile -File ./scripts/verify.ps1 -BaseUrl <url> -SoakMinutes 40
```

`-IdleTest` opens `/sse/silent?after=<IdleSeconds+20>` and asserts it is cut before the second
event, and concurrently opens `/sse/heartbeat?interval=<h>&dataInterval=0` (heartbeat comments
only) and asserts it survives `IdleSeconds + 20` s. `h` is 15 for the default `-IdleSeconds 100`
and `floor(IdleSeconds / 2)` for shorter local runs. It also prints an `INFO` line for
`/api/long-poll?wait=<IdleSeconds+20>`, which is informational because a long poll sends no
response headers until it completes.

`-SoakMinutes` sends no other requests while it runs, so it also observes scale-to-zero
behavior. It prints a `SOAK` status line every minute and a final result line; drops are reported,
not treated as failures. The fast suite and `-IdleTest` throw on failure; every mode ends with
`All websocket-sse realtime checks passed.` on success.

### Local proxy simulation

Validated locally behind a Builder proxy simulator that rewrites `Host` to an internal name,
sends the public host only in `X-Forwarded-Host`, adds `X-Forwarded-Proto: https`, pipes
responses unbuffered, enforces an idle timeout on HTTP responses, and tunnels WebSocket upgrades.
To prove the idle-test logic quickly, the simulator ran with a 5 s idle timeout and
`verify.ps1 -IdleTest -IdleSeconds 5`. Against the app directly (no idle timeout), the same
command fails with "the stream was NOT cut", confirming the assertion is meaningful.

Simulator limits: it applies the idle timer to HTTP responses only after headers are sent and
does not apply it to WebSocket tunnels, so long-poll and WebSocket idle behavior must be
measured on a real Builder app.

## Builder characterization

Run these against a deployed app (`$url = "https://<your-app-url>"`) with Maximum replicas = 1
and visitor sign-in Off. They are manual; CI runs only the fast suite and `node:test`.

| # | Hypothesis | Command | Expected evidence if true |
| --- | --- | --- | --- |
| 1 | The proxy cuts SSE streams after ~100 s without bytes | `./scripts/verify.ps1 -BaseUrl $url -IdleTest` | `PASS /sse/silent?after=120 was cut after ~100 s …` |
| 2 | Comment heartbeats every 15 s keep SSE alive past the idle timeout | same command | `PASS /sse/heartbeat?interval=15 survived 120 s` |
| 3 | A long poll longer than 100 s is cut (no bytes until it completes) | same command | `INFO /api/long-poll?wait=120` shows a failure or non-200 near 100 s |
| 4 | WebSocket idle behavior matches SSE: pings every 25 s keep it alive, no pings is cut at ~100 s | Browser UI or a client to `/ws?ping=0` vs `/ws`, idle for 3 minutes | `/ws?ping=0` closes near 100 s; `/ws` stays open |
| 5 | The edge caps stream duration at ~35 minutes even with heartbeats | `./scripts/verify.ps1 -BaseUrl $url -SoakMinutes 40` | `SOAK … dropped at ~00:35:xx` for both connections |
| 6 | Scale-to-zero ignores open streams and stops the app after ~5–6 minutes without new requests | same soak; also check `/api/connections` uptime afterwards | Drops near 00:05–00:06 (before the ~35 min cap), and a fresh `/api/connections` shows reset state |
| 7 | In-memory broadcast needs Maximum replicas = 1 | Fast suite with Maximum replicas > 1, repeated | Intermittent failures in "broadcast received by a second client" or `/api/connections` count |

Record each run's exact output, timestamps, app region, and replica settings. If hypotheses 5
and 6 interfere (scale-to-zero ends the soak first), repeat the soak while another client sends a
request to `/api/health` every minute to keep the app awake.

## License

[MIT](LICENSE.md)
