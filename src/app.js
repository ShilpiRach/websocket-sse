import { readFileSync } from "node:fs";
import { createServer } from "node:http";
import { createRequire } from "node:module";
import { WebSocket, WebSocketServer } from "ws";

export const APP_NAME = "websocket-sse";

const wsPackage = createRequire(import.meta.url)("ws/package.json");
const publicDir = new URL("../public/", import.meta.url);
const files = {
  "/": ["index.html", "text/html; charset=utf-8"],
  "/assets/app.js": ["app.js", "text/javascript; charset=utf-8"],
  "/assets/styles.css": ["styles.css", "text/css; charset=utf-8"],
};
const assets = Object.fromEntries(
  Object.entries(files).map(([route, [file, type]]) => [route, { body: readFileSync(new URL(file, publicDir)), type }]),
);

const MAX_CLOSED = 20;
const MAX_TEXT = 1000;

class BadRequest extends Error {}

function intParam(url, name, fallback, min, max) {
  const raw = url.searchParams.get(name);
  if (raw === null || raw === "") return fallback;
  if (!/^\d+$/.test(raw)) throw new BadRequest(`${name} must be a whole number of seconds.`);
  const value = Number(raw);
  if (value < min || value > max) throw new BadRequest(`${name} must be between ${min} and ${max}.`);
  return value;
}

function sendJson(res, status, body) {
  res.writeHead(status, { "content-type": "application/json; charset=utf-8", "cache-control": "no-store" });
  res.end(JSON.stringify(body));
}

/**
 * Creates the HTTP server with the WebSocket endpoint attached.
 * pingSeconds controls the server WebSocket ping cadence (0 disables pings).
 * sseDataSeconds is the default data-event cadence for /sse/heartbeat.
 */
export function createRealtimeServer({ pingSeconds = 25, sseDataSeconds = 5, log = console.log } = {}) {
  const state = { ws: new Map(), sse: new Map(), longPolls: new Set(), recentlyClosed: [], nextId: 1 };

  function recordClosed(entry) {
    state.recentlyClosed.unshift({ ...entry, closedAt: new Date().toISOString() });
    state.recentlyClosed.length = Math.min(state.recentlyClosed.length, MAX_CLOSED);
    log(`${entry.id} closed after ${entry.uptimeMs} ms${entry.code ? ` (code ${entry.code})` : ""}`);
  }

  function snapshot() {
    const now = Date.now();
    const describe = ({ id, path, openedAt, messages, eventsSent }) => ({
      id,
      ...(path ? { path } : {}),
      openedAt: new Date(openedAt).toISOString(),
      uptimeMs: now - openedAt,
      ...(messages !== undefined ? { messages } : {}),
      ...(eventsSent !== undefined ? { eventsSent } : {}),
    });
    return {
      app: APP_NAME,
      websocket: { count: state.ws.size, connections: [...state.ws.values()].map(describe) },
      sse: { count: state.sse.size, connections: [...state.sse.values()].map(describe) },
      longPoll: { count: state.longPolls.size },
      recentlyClosed: state.recentlyClosed,
    };
  }

  function openSse(req, res, url) {
    res.writeHead(200, {
      "content-type": "text/event-stream; charset=utf-8",
      "cache-control": "no-cache, no-transform",
      connection: "keep-alive",
      "x-accel-buffering": "no",
    });
    const conn = { id: `sse-${state.nextId++}`, path: url.pathname, openedAt: Date.now(), eventsSent: 0, res, timers: [] };
    state.sse.set(conn.id, conn);
    res.on("close", () => {
      conn.timers.forEach(clearInterval);
      if (state.sse.delete(conn.id)) recordClosed({ id: conn.id, kind: "sse", path: conn.path, uptimeMs: Date.now() - conn.openedAt });
    });
    return {
      conn,
      write: (text) => !res.writableEnded && res.write(text),
      event(id, type, data) {
        conn.eventsSent += 1;
        this.write(`id: ${id}\nevent: ${type}\ndata: ${JSON.stringify({ ...data, uptimeMs: Date.now() - conn.openedAt, at: new Date().toISOString() })}\n\n`);
      },
      every(seconds, fn) {
        conn.timers.push(setInterval(fn, seconds * 1000));
      },
      after(seconds, fn) {
        conn.timers.push(setTimeout(fn, seconds * 1000));
      },
    };
  }

  function lastEventId(req, url) {
    const raw = req.headers["last-event-id"] ?? url.searchParams.get("lastEventId");
    return /^\d+$/.test(raw ?? "") ? Number(raw) : null;
  }

  const routes = {
    "/": (req, res) => serveAsset(res, "/"),
    "/api/health": (req, res) => sendJson(res, 200, { status: "ok", app: APP_NAME }),
    "/api/version": (req, res) =>
      sendJson(res, 200, {
        app: APP_NAME,
        framework: `node:http + ws ${wsPackage.version}`,
        frameworkVersion: wsPackage.version,
        runtime: process.version,
        wsPingSeconds: pingSeconds,
      }),
    "/middleware-check": (req, res) => {
      res.writeHead(200, { "content-type": "text/plain; charset=utf-8" });
      res.end("Middleware check reached the app.\n");
    },
    "/api/connections": (req, res) => sendJson(res, 200, snapshot()),
    "/api/stream": (req, res) => {
      res.writeHead(200, { "content-type": "text/plain; charset=utf-8", "cache-control": "no-cache, no-transform", "x-accel-buffering": "no" });
      const started = Date.now();
      let n = 0;
      const tick = () => {
        n += 1;
        res.write(`chunk ${n} of 5 at ${Date.now() - started} ms\n`);
        if (n === 5) {
          clearInterval(timer);
          res.end();
        }
      };
      const timer = setInterval(tick, 500);
      res.on("close", () => clearInterval(timer));
      tick();
    },
    "/api/long-poll": (req, res, url) => {
      const wait = intParam(url, "wait", 30, 0, 900);
      const started = Date.now();
      const waiter = {
        finish(reason, extra = {}) {
          clearTimeout(timer);
          state.longPolls.delete(waiter);
          if (!res.writableEnded) sendJson(res, 200, { reason, requestedWaitSeconds: wait, waitedMs: Date.now() - started, ...extra });
        },
      };
      const timer = setTimeout(() => waiter.finish("timeout"), wait * 1000);
      state.longPolls.add(waiter);
      res.on("close", () => {
        clearTimeout(timer);
        state.longPolls.delete(waiter);
      });
    },
    "/sse/heartbeat": (req, res, url) => {
      const interval = intParam(url, "interval", 15, 1, 600);
      const dataInterval = intParam(url, "dataInterval", sseDataSeconds, 0, 600);
      const resumedFrom = lastEventId(req, url);
      let seq = resumedFrom ?? 0;
      const sse = openSse(req, res, url);
      sse.write(`retry: 3000\n: connected ${sse.conn.id} heartbeat=${interval}s data=${dataInterval}s\n\n`);
      sse.event(++seq, "ready", { connection: sse.conn.id, resumedFrom, heartbeatSeconds: interval, dataSeconds: dataInterval });
      sse.every(interval, () => sse.write(`: heartbeat ${new Date().toISOString()}\n\n`));
      if (dataInterval > 0) sse.every(dataInterval, () => sse.event(++seq, "tick", { seq }));
    },
    "/sse/silent": (req, res, url) => {
      const after = intParam(url, "after", 120, 1, 3600);
      const sse = openSse(req, res, url);
      sse.write(`retry: 3000\n`);
      sse.event(1, "first", { silentSeconds: after });
      sse.after(after, () => {
        sse.event(2, "second", { silentSeconds: after });
        res.end();
      });
    },
  };

  function serveAsset(res, route) {
    const asset = assets[route];
    res.writeHead(200, {
      "content-type": asset.type,
      "cache-control": "no-cache",
      ...(route === "/" ? { "content-security-policy": "default-src 'self'; connect-src 'self'; base-uri 'none'; frame-ancestors 'none'" } : {}),
    });
    res.end(asset.body);
  }

  const server = createServer((req, res) => {
    // Request hook: every response carries the proxy marker header checked on /middleware-check.
    res.setHeader("x-builder-apps-proxy", "active");
    const url = new URL(req.url ?? "/", "http://localhost");
    if (req.method !== "GET" && req.method !== "HEAD") {
      res.setHeader("allow", "GET, HEAD");
      return sendJson(res, 405, { error: "method_not_allowed" });
    }
    const handler = routes[url.pathname] ?? (assets[url.pathname] && ((rq, rs) => serveAsset(rs, url.pathname)));
    if (!handler) {
      return url.pathname.startsWith("/api/")
        ? sendJson(res, 404, { error: "not_found" })
        : (res.writeHead(404, { "content-type": "text/plain; charset=utf-8" }), res.end("Page not found\n"));
    }
    try {
      handler(req, res, url);
    } catch (error) {
      if (!(error instanceof BadRequest)) throw error;
      sendJson(res, 400, { error: "bad_request", message: error.message });
    }
  });

  const wss = new WebSocketServer({ noServer: true, maxPayload: 64 * 1024 });

  server.on("upgrade", (req, socket, head) => {
    const url = new URL(req.url ?? "/", "http://localhost");
    if (url.pathname !== "/ws") {
      socket.end("HTTP/1.1 404 Not Found\r\nConnection: close\r\nContent-Length: 0\r\n\r\n");
      return;
    }
    let ping;
    try {
      ping = intParam(url, "ping", pingSeconds, 0, 3600);
    } catch {
      socket.end("HTTP/1.1 400 Bad Request\r\nConnection: close\r\nContent-Length: 0\r\n\r\n");
      return;
    }
    wss.handleUpgrade(req, socket, head, (ws) => onConnection(ws, req, ping));
  });

  function send(ws, message) {
    if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(message));
  }

  function onConnection(ws, req, ping) {
    const conn = { id: `ws-${state.nextId++}`, openedAt: Date.now(), messages: 0, ws };
    state.ws.set(conn.id, conn);
    const uptime = () => Date.now() - conn.openedAt;
    send(ws, { type: "welcome", id: conn.id, pingSeconds: ping, clients: state.ws.size, forwardedHost: req.headers["x-forwarded-host"] ?? null });

    const timer = ping > 0
      ? setInterval(() => {
          if (ws.readyState !== WebSocket.OPEN) return;
          ws.ping();
          send(ws, { type: "server-ping", uptimeMs: uptime() });
        }, ping * 1000)
      : null;

    ws.on("message", (data, isBinary) => {
      conn.messages += 1;
      if (isBinary) return ws.send(data, { binary: true });
      const text = data.toString();
      let message;
      try {
        message = JSON.parse(text);
      } catch {
        message = null;
      }
      if (!message || typeof message !== "object" || typeof message.type !== "string") {
        return send(ws, { type: "echo", text });
      }
      const body = String(message.text ?? "").slice(0, MAX_TEXT);
      switch (message.type) {
        case "echo":
          return send(ws, { type: "echo", text: body });
        case "broadcast": {
          const payload = { type: "broadcast", from: conn.id, text: body, recipients: state.ws.size };
          for (const client of state.ws.values()) send(client.ws, payload);
          for (const waiter of [...state.longPolls]) waiter.finish("broadcast", { from: conn.id, text: body });
          return undefined;
        }
        case "bye":
          return ws.close(1000, `uptimeMs=${uptime()}`);
        default:
          return send(ws, { type: "error", message: `Unknown message type "${message.type}".` });
      }
    });

    ws.on("close", (code) => {
      if (timer) clearInterval(timer);
      if (state.ws.delete(conn.id)) recordClosed({ id: conn.id, kind: "websocket", uptimeMs: uptime(), code });
    });
    ws.on("error", (error) => log(`${conn.id} error: ${error.message}`));
  }

  server.realtime = {
    state,
    snapshot,
    closeAll() {
      for (const { ws } of state.ws.values()) ws.close(1001, "server shutting down");
      for (const { res } of state.sse.values()) res.end();
      for (const waiter of [...state.longPolls]) waiter.finish("shutdown");
      wss.close();
    },
  };
  return server;
}
