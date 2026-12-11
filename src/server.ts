import { createServer, type IncomingMessage, type Server, type ServerResponse } from "node:http";
import { resolve } from "node:path";
import { pathToFileURL } from "node:url";
import { withPlatform } from "./platform.js";

export const MAX_OBSERVATIONS = 5_000;
export const MAX_SSE_CLIENTS = 100;
export const MAX_PAGE_SIZE = 200;
const MAX_BODY_BYTES = 16_384;
const HEARTBEAT_MS = 20_000;

export type ObservationInput = {
  serviceId: string;
  serviceName: string;
  status: "available" | "limited" | "closed";
  waitMinutes?: number;
  message?: string;
};

export type Observation = ObservationInput & {
  cursor: number;
  observedAt: string;
};

type ApiOptions = {
  maxObservations?: number;
  maxClients?: number;
};

function send(response: ServerResponse, status: number, body: unknown): void {
  response.writeHead(status, { "content-type": "application/json; charset=utf-8", "cache-control": "no-store" });
  response.end(JSON.stringify(body));
}

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function validateObservation(value: unknown): ObservationInput | undefined {
  if (!isObject(value)) return undefined;
  const allowed = new Set(["serviceId", "serviceName", "status", "waitMinutes", "message"]);
  if (Object.keys(value).some((key) => !allowed.has(key))) return undefined;
  if (typeof value.serviceId !== "string" || !/^[A-Za-z0-9][A-Za-z0-9._:-]{0,63}$/.test(value.serviceId)) return undefined;
  if (typeof value.serviceName !== "string" || value.serviceName.trim().length === 0 || value.serviceName.trim().length > 120) return undefined;
  if (value.status !== "available" && value.status !== "limited" && value.status !== "closed") return undefined;
  if (value.waitMinutes !== undefined
    && (!Number.isInteger(value.waitMinutes) || (value.waitMinutes as number) < 0 || (value.waitMinutes as number) > 1_440)) return undefined;
  if (value.message !== undefined
    && (typeof value.message !== "string" || value.message.trim().length > 240)) return undefined;
  return {
    serviceId: value.serviceId,
    serviceName: value.serviceName.trim(),
    status: value.status,
    ...(typeof value.waitMinutes === "number" ? { waitMinutes: value.waitMinutes } : {}),
    ...(typeof value.message === "string" && value.message.trim() ? { message: value.message.trim() } : {}),
  };
}

async function readJson(request: IncomingMessage): Promise<unknown> {
  let body = "";
  for await (const chunk of request) {
    body += chunk.toString();
    if (Buffer.byteLength(body, "utf8") > MAX_BODY_BYTES) {
      throw Object.assign(new Error(`Request body exceeds ${MAX_BODY_BYTES} bytes.`), { status: 413 });
    }
  }
  try {
    return JSON.parse(body) as unknown;
  } catch {
    throw Object.assign(new Error("Request body must be valid JSON."), { status: 400 });
  }
}

function sse(response: ServerResponse, event: Observation): boolean {
  return response.write(`id: ${event.cursor}\nevent: observation\ndata: ${JSON.stringify(event)}\n\n`);
}

export function createApp(options: ApiOptions = {}): Server {
  const maxObservations = options.maxObservations ?? MAX_OBSERVATIONS;
  const maxClients = options.maxClients ?? MAX_SSE_CLIENTS;
  const observations: Observation[] = [];
  const clients = new Set<ServerResponse>();
  let cursor = 0;

  function oldestCursor(): number {
    return observations[0]?.cursor ?? cursor + 1;
  }

  function stream(request: IncomingMessage, response: ServerResponse, after: number): void {
    const oldest = oldestCursor();
    if (after < oldest - 1) {
      return send(response, 410, { error: "cursor_expired", oldestCursor: oldest, latestCursor: cursor });
    }
    if (clients.size >= maxClients) {
      return send(response, 503, { error: "stream_capacity_reached", maxClients });
    }
    response.writeHead(200, {
      "content-type": "text/event-stream; charset=utf-8",
      "cache-control": "no-cache, no-transform",
      connection: "keep-alive",
      "x-accel-buffering": "no",
    });
    response.write(": connected\n\n");
    clients.add(response);
    const close = (): void => {
      clearInterval(heartbeat);
      clients.delete(response);
    };
    const heartbeat = setInterval(() => {
      if (!response.write(": keep-alive\n\n")) response.destroy();
    }, HEARTBEAT_MS);
    heartbeat.unref();
    response.on("close", close);
    for (const event of observations) {
      if (event.cursor > after && !sse(response, event)) {
        response.destroy();
        return;
      }
    }
  }

  const server = createServer(async (request, response) => {
    const url = new URL(request.url ?? "/", "http://localhost");
    if (request.method === "GET" && url.pathname === "/health") {
      return send(response, 200, { status: "ok", service: "eco-government-realtime-api", cursor, observations: observations.length, streams: clients.size });
    }
    if (request.method === "GET" && url.pathname === "/") {
      return send(response, 200, { service: "eco-government-realtime-api", endpoints: ["GET /observations", "POST /observations", "GET /events"] });
    }
    if (request.method === "GET" && url.pathname === "/observations") {
      const afterRaw = url.searchParams.get("after") ?? "0";
      const limitRaw = url.searchParams.get("limit") ?? "100";
      if (!/^\d+$/.test(afterRaw) || !/^\d+$/.test(limitRaw)) {
        return send(response, 400, { error: "invalid_query", message: "after and limit must be non-negative integers." });
      }
      const after = Number(afterRaw);
      const limit = Number(limitRaw);
      if (!Number.isSafeInteger(after) || after > cursor || !Number.isSafeInteger(limit) || limit < 1 || limit > MAX_PAGE_SIZE) {
        return send(response, 400, { error: "invalid_query", message: `after must be a cursor no greater than ${cursor}; limit must be 1-${MAX_PAGE_SIZE}.` });
      }
      const oldest = oldestCursor();
      if (after < oldest - 1) {
        return send(response, 410, { error: "cursor_expired", oldestCursor: oldest, latestCursor: cursor });
      }
      const page = observations.filter((item) => item.cursor > after).slice(0, limit);
      return send(response, 200, {
        observations: page,
        nextCursor: page.at(-1)?.cursor ?? after,
        latestCursor: cursor,
        hasMore: page.length > 0 && observations.some((item) => item.cursor > page[page.length - 1].cursor),
      });
    }
    if (request.method === "GET" && url.pathname === "/events") {
      const rawCursor = request.headers["last-event-id"] ?? url.searchParams.get("after") ?? "0";
      const cursorValue = Array.isArray(rawCursor) ? rawCursor[0] : rawCursor;
      if (!/^\d+$/.test(cursorValue)) {
        return send(response, 400, { error: "invalid_cursor", message: "Provide a non-negative Last-Event-ID or after cursor." });
      }
      const after = Number(cursorValue);
      if (!Number.isSafeInteger(after) || after > cursor) {
        return send(response, 400, { error: "invalid_cursor", message: "Cursor must be a safe integer no greater than the latest cursor." });
      }
      return stream(request, response, after);
    }
    if (request.method === "POST" && url.pathname === "/observations") {
      try {
        const observation = validateObservation(await readJson(request));
        if (!observation) {
          return send(response, 400, {
            error: "invalid_observation",
            message: "Provide serviceId, serviceName, status (available|limited|closed), optional waitMinutes (0-1440), and optional message (max 240 characters).",
          });
        }
        const event: Observation = { ...observation, cursor: ++cursor, observedAt: new Date().toISOString() };
        observations.push(event);
        if (observations.length > maxObservations) observations.splice(0, observations.length - maxObservations);
        for (const client of clients) {
          if (!sse(client, event)) client.destroy();
        }
        return send(response, 201, event);
      } catch (error) {
        const status = typeof error === "object" && error !== null && "status" in error
          ? Number(error.status) : 400;
        return send(response, status, {
          error: status === 413 ? "payload_too_large" : "invalid_request",
          message: error instanceof Error ? error.message : "Invalid request.",
        });
      }
    }
    return send(response, 404, { error: "not_found", message: "Route not found." });
  });
  return withPlatform(server, "eco-government-realtime-api");
}

if (process.argv[1] && import.meta.url === pathToFileURL(resolve(process.argv[1])).href) {
  const port = Number(process.env.PORT ?? 4174);
  const server = createApp();
  server.listen(port, "127.0.0.1", () => console.log(`eco-government-realtime-api listening on http://127.0.0.1:${port}`));
}
