import assert from "node:assert/strict";
import { after, before, test } from "node:test";
import { WebSocket } from "ws";
import { createRealtimeServer } from "../src/app.js";

let baseUrl;
let server;

before(async () => {
  server = createRealtimeServer({ pingSeconds: 1, log: () => {} });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  baseUrl = `http://127.0.0.1:${server.address().port}`;
});

after(async () => {
  server.realtime.closeAll();
  server.closeAllConnections();
  await new Promise((resolve, reject) => server.close((error) => (error ? reject(error) : resolve())));
});

async function readSse(path, { until, timeoutMs, headers = {} }) {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  const response = await fetch(`${baseUrl}${path}`, { headers, signal: controller.signal });
  assert.match(response.headers.get("content-type"), /text\/event-stream/);
  let text = "";
  try {
    for await (const chunk of response.body.pipeThrough(new TextDecoderStream())) {
      text += chunk;
      if (until(text)) break;
    }
  } catch (error) {
    if (error.name !== "AbortError") throw error;
  } finally {
    clearTimeout(timer);
    controller.abort();
  }
  return text;
}

function openSocket() {
  const ws = new WebSocket(`${baseUrl.replace("http", "ws")}/ws`);
  const queue = [];
  const waiters = [];
  ws.on("message", (data) => {
    const message = JSON.parse(data.toString());
    const index = waiters.findIndex((w) => w.match(message));
    if (index >= 0) waiters.splice(index, 1)[0].resolve(message);
    else queue.push(message);
  });
  ws.next = (match) => {
    const index = queue.findIndex(match);
    if (index >= 0) return Promise.resolve(queue.splice(index, 1)[0]);
    return new Promise((resolve) => waiters.push({ match, resolve }));
  };
  return new Promise((resolve, reject) => {
    ws.once("open", () => resolve(ws));
    ws.once("error", reject);
  });
}

test("serves the home page, health, version, and hook header", async () => {
  const home = await fetch(`${baseUrl}/`);
  assert.equal(home.status, 200);
  assert.match(await home.text(), /WebSocket and SSE realtime sample is running/);
  assert.deepEqual(await fetch(`${baseUrl}/api/health`).then((r) => r.json()), { status: "ok", app: "websocket-sse" });
  const version = await fetch(`${baseUrl}/api/version`).then((r) => r.json());
  assert.equal(version.app, "websocket-sse");
  assert.match(version.framework, /^node:http \+ ws \d+/);
  assert.match(version.runtime, /^v\d+/);
  const check = await fetch(`${baseUrl}/middleware-check`);
  assert.equal(check.headers.get("x-builder-apps-proxy"), "active");
  assert.equal((await fetch(`${baseUrl}/api/missing`)).status, 404);
});

test("streams five chunks over time", async () => {
  const response = await fetch(`${baseUrl}/api/stream`);
  const arrivals = [];
  let text = "";
  for await (const chunk of response.body.pipeThrough(new TextDecoderStream())) {
    arrivals.push(Date.now());
    text += chunk;
  }
  assert.equal(text.trim().split("\n").length, 5);
  assert.ok(arrivals.at(-1) - arrivals[0] >= 1500, "chunks should be spread across ~2 s");
});

test("SSE heartbeat sends comments, ids, retry, and resumes from Last-Event-ID", async () => {
  const text = await readSse("/sse/heartbeat?interval=1&dataInterval=1", {
    headers: { "last-event-id": "41" },
    timeoutMs: 5000,
    until: (t) => (t.match(/^: heartbeat/gm) ?? []).length >= 2 && /event: tick/.test(t),
  });
  assert.match(text, /^retry: 3000$/m);
  assert.match(text, /^id: 42\nevent: ready\ndata: .*"resumedFrom":41/m);
  assert.match(text, /^id: 43\nevent: tick$/m);
  assert.ok((text.match(/^: heartbeat/gm) ?? []).length >= 2);
});

test("SSE silent sends one event, waits, then sends another", async () => {
  const started = Date.now();
  const text = await readSse("/sse/silent?after=1", { timeoutMs: 5000, until: (t) => /event: second/.test(t) });
  assert.match(text, /id: 1\nevent: first/);
  assert.match(text, /id: 2\nevent: second/);
  assert.ok(Date.now() - started >= 900);
});

test("rejects invalid stream parameters", async () => {
  const response = await fetch(`${baseUrl}/sse/heartbeat?interval=0`);
  assert.equal(response.status, 400);
  assert.equal((await response.json()).error, "bad_request");
});

test("long poll holds the request until wait expires", async () => {
  const started = Date.now();
  const body = await fetch(`${baseUrl}/api/long-poll?wait=1`).then((r) => r.json());
  assert.equal(body.reason, "timeout");
  assert.ok(Date.now() - started >= 900);
});

test("WebSocket echoes, broadcasts, pings, tracks connections, and reports uptime on close", async () => {
  const a = await openSocket();
  const b = await openSocket();
  const welcome = await a.next((m) => m.type === "welcome");
  assert.equal(welcome.pingSeconds, 1);

  a.send(JSON.stringify({ type: "echo", text: "hi" }));
  assert.equal((await a.next((m) => m.type === "echo")).text, "hi");

  const longPoll = fetch(`${baseUrl}/api/long-poll?wait=10`).then((r) => r.json());
  await new Promise((resolve) => setTimeout(resolve, 100));
  a.send(JSON.stringify({ type: "broadcast", text: "to all" }));
  const received = await b.next((m) => m.type === "broadcast");
  assert.equal(received.text, "to all");
  assert.equal((await longPoll).reason, "broadcast");

  await a.next((m) => m.type === "server-ping");

  const connections = await fetch(`${baseUrl}/api/connections`).then((r) => r.json());
  assert.equal(connections.websocket.count, 2);
  assert.ok(connections.websocket.connections.every((c) => c.uptimeMs >= 0));

  const closed = new Promise((resolve) => a.once("close", (code, reason) => resolve({ code, reason: reason.toString() })));
  a.send(JSON.stringify({ type: "bye" }));
  const { code, reason } = await closed;
  assert.equal(code, 1000);
  assert.match(reason, /^uptimeMs=\d+$/);
  b.close();
});
