import test from "node:test";
import assert from "node:assert/strict";
import { createApp } from "../dist/server.js";

async function start(app, t) {
  await new Promise((resolve) => app.listen(0, "127.0.0.1", resolve));
  t.after(() => new Promise((resolve, reject) => app.close((error) => error ? reject(error) : resolve())));
  const address = app.address();
  assert.ok(address && typeof address === "object");
  return `http://127.0.0.1:${address.port}`;
}

async function post(base, serviceId, status = "available") {
  return fetch(`${base}/observations`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ serviceId, serviceName: "Permit desk", status, waitMinutes: 12 }),
  });
}

test("accepts public-service observations and returns ordered cursors", async (t) => {
  const base = await start(createApp(), t);
  const first = await post(base, "permits");
  const second = await post(base, "libraries", "limited");
  assert.equal(first.status, 201);
  assert.equal(second.status, 201);
  assert.equal((await first.json()).cursor, 1);
  assert.equal((await second.json()).cursor, 2);
  const page = await fetch(`${base}/observations?after=1&limit=1`);
  assert.equal(page.status, 200);
  const data = await page.json();
  assert.equal(data.observations[0].serviceId, "libraries");
  assert.equal(data.nextCursor, 2);
});

test("bounds retained events and reports expired cursors", async (t) => {
  const base = await start(createApp({ maxObservations: 2 }), t);
  await post(base, "one");
  await post(base, "two");
  await post(base, "three");
  const expired = await fetch(`${base}/observations?after=0`);
  assert.equal(expired.status, 410);
  assert.equal((await expired.json()).oldestCursor, 2);
  const retained = await fetch(`${base}/observations?after=1`);
  assert.equal(retained.status, 200);
  assert.deepEqual((await retained.json()).observations.map((item) => item.cursor), [2, 3]);
});

test("streams observation updates as server-sent events", async (t) => {
  const base = await start(createApp(), t);
  const controller = new AbortController();
  t.after(() => controller.abort());
  const response = await fetch(`${base}/events?after=0`, { signal: controller.signal });
  assert.equal(response.status, 200);
  assert.match(response.headers.get("content-type"), /text\/event-stream/);
  const reader = response.body.getReader();
  const initial = await reader.read();
  assert.match(new TextDecoder().decode(initial.value), /connected/);
  await post(base, "permits");
  let eventText = "";
  while (!eventText.includes("event: observation")) {
    const chunk = await reader.read();
    eventText += new TextDecoder().decode(chunk.value);
  }
  assert.match(eventText, /id: 1/);
  assert.match(eventText, /"serviceId":"permits"/);
  await reader.cancel();
});

test("rejects malformed or oversized observation data", async (t) => {
  const base = await start(createApp(), t);
  const invalid = await post(base, "bad id");
  assert.equal(invalid.status, 400);
  const response = await fetch(`${base}/observations`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ serviceId: "ok", serviceName: "x".repeat(17_000), status: "closed" }),
  });
  assert.equal(response.status, 413);
});
