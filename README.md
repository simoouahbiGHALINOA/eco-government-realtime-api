# ECO Government Realtime API

A small TypeScript API for publishing public-service availability observations and streaming updates with Server-Sent Events (SSE). The in-memory event log, page sizes, request sizes, and open stream count are bounded; monotonically increasing cursors support replay and detect expired history.

## Run locally

```sh
npm ci
npm run check
npm run lint
npm test
npm run build
npm start
```

The server listens on `127.0.0.1:4174` by default; set `PORT` to change it.

## HTTP API

- `GET /health` — process status, latest cursor, retained observation count, and active streams.
- `GET /observations?after=0&limit=100` — cursor-based page; `limit` is 1–200. Returns `nextCursor`, `latestCursor`, and `hasMore`.
- `POST /observations` — create a public service observation; body is capped at 16 KiB.
- `GET /events?after=0` — SSE stream replaying retained events after the cursor. Reconnect with `Last-Event-ID`.

Example:

```sh
curl -sS -X POST http://127.0.0.1:4174/observations \
  -H 'content-type: application/json' \
  -d '{"serviceId":"permit-desk","serviceName":"Permit desk","status":"limited","waitMinutes":18,"message":"Reduced counter hours"}'
```

Observation fields are `serviceId`, `serviceName`, status (`available`, `limited`, or `closed`), optional `waitMinutes` (0–1,440), and an optional public-facing message (240 characters maximum). The API adds a server timestamp and opaque increasing cursor. It accepts no citizen identifiers or arbitrary extra fields.

The default retained event log is 5,000 observations and concurrent SSE streams are capped at 100. If a cursor predates retained history, REST and SSE requests return `410 cursor_expired` with the oldest and latest available cursors. Oversized pages and future/invalid cursors are rejected.

See [architecture](docs/architecture.md) and the [documentation index](docs/index.html).

## Deployment and scope

This starter has in-memory, process-local state and no authentication, external broker, or durable store. It binds to loopback by default and is not suitable for direct public deployment without an authenticated trusted ingestion boundary, TLS, durable event storage, rate limits, and operational monitoring.
