# Contributing to the App Service Builder WebSocket and SSE sample

This project welcomes contributions and suggestions.

## Contributor License Agreement

Most contributions require a Contributor License Agreement (CLA) declaring
that you have the right to grant us the rights to use your contribution.
See [Microsoft Contributor License Agreements](https://cla.opensource.microsoft.com/).
Follow any CLA instructions shown on your pull request.

## Code of Conduct

This project follows the
[Microsoft Open Source Code of Conduct](.github/CODE_OF_CONDUCT.md).

## Issues and feature requests

Search [existing issues](https://github.com/ShilpiRach/websocket-sse/issues)
before opening a new one. Include reproduction steps, expected and actual
behavior, Node.js/npm versions, operating system, and sanitized logs.
When reporting App Service Builder connection behavior, include the exact
`verify.ps1` command and its `PASS`, `SOAK`, or `INFO` output.

Do not include credentials, private environment values, or other sensitive
information. For security concerns, follow [the security policy](SECURITY.md)
instead of opening a public issue.

## Development and pull requests

1. Fork the repository and create a branch for your change.
2. Install locked dependencies with `npm ci --ignore-scripts`.
3. Keep the sample standalone, small, and free of external service dependencies.
4. Every feature listed in the README must stay covered by `scripts/verify.ps1`.
5. Run the checks below and describe the changes and results in your pull request.

```sh
npm run check
npm test
```

For endpoint changes, also run `npm start` and:

```powershell
pwsh -NoProfile -File .\scripts\verify.ps1 -BaseUrl http://localhost:8080
```

Preserve the `/api/health` response and the startup contract in `builder.yaml`.
Local tests do not replace deployment verification when the manifest changes.
Do not commit `node_modules/`, environment files, credentials, or logs.
