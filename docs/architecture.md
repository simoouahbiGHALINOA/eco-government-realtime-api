# Architecture

## Observation lifecycle

`POST /observations` validates a strict public-facing schema, appends the normalized observation to an in-memory ring buffer, assigns the next integer cursor, and notifies connected SSE clients. The buffer retains the latest 5,000 observations by default. The API intentionally excludes citizen records and arbitrary properties.

## Cursor and replay semantics

Cursors are monotonically increasing within one process lifetime and are returned in REST pages and as SSE `id` values. Clients can request `GET /observations?after=<cursor>&limit=<1..200>` and reconnect to `GET /events` using either `after` or `Last-Event-ID`. The cursor is exclusive: events returned have `cursor > after`. If retained history no longer covers the requested cursor, the API responds with HTTP 410 and the oldest/latest cursor values so clients can resynchronize from current state.

The page returns `nextCursor` (the last returned cursor, or the supplied cursor when empty) and `hasMore`, allowing clients to page through retained events. Future cursors and invalid numeric query values return 400.

## Bounded streaming

The API permits at most 100 simultaneous streams by default. Each stream has one 20-second heartbeat timer; a slow consumer is disconnected when its response buffer signals backpressure rather than accumulating an unbounded per-client queue. Stream registrations and timers are removed when the connection closes.

## Operational boundaries

State is process-local and lost on restart; cursors reset with the process. The service binds to loopback unless deployed behind an explicit network boundary. Production deployments need authentication, TLS, persistent/brokered event history, rate limiting, and metrics. The API caps incoming observation bodies at 16 KiB and page sizes at 200.

## Validation

`npm run check`, `npm run lint`, `npm test`, and `npm run build` check strict TypeScript, schema validation, bounded cursor retention, paging, and SSE delivery.
