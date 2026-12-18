import { createRealtimeServer } from "./app.js";

function envInt(name, fallback, min, max) {
  const raw = process.env[name];
  if (raw === undefined || raw === "") return fallback;
  const value = Number.parseInt(raw, 10);
  if (!Number.isInteger(value) || value < min || value > max) {
    throw new Error(`${name} must be an integer between ${min} and ${max}; received "${raw}".`);
  }
  return value;
}

const port = envInt("PORT", 8080, 1, 65535);
const pingSeconds = envInt("WS_PING_SECONDS", 25, 0, 3600);

const server = createRealtimeServer({ pingSeconds });

server.listen(port, "0.0.0.0", () => {
  console.log(`websocket-sse listening on 0.0.0.0:${port} (WS ping every ${pingSeconds || "never"} s)`);
});

function shutdown(signal) {
  console.log(`${signal} received; closing realtime connections`);
  server.realtime.closeAll();
  server.close((error) => {
    process.exitCode = error ? 1 : 0;
  });
  server.closeIdleConnections();
  setTimeout(() => server.closeAllConnections(), 5000).unref();
}

process.on("SIGTERM", () => shutdown("SIGTERM"));
process.on("SIGINT", () => shutdown("SIGINT"));
