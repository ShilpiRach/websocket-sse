const $ = (id) => document.getElementById(id);
const started = performance.now();

function logTo(id, text) {
  const pane = $(id);
  const seconds = ((performance.now() - started) / 1000).toFixed(1).padStart(7);
  pane.textContent += `[${seconds}s] ${text}\n`;
  pane.scrollTop = pane.scrollHeight;
}

let socket;
function wsSend(type) {
  if (!socket || socket.readyState !== WebSocket.OPEN) return logTo("ws-log", "not connected");
  socket.send(JSON.stringify({ type, text: $("ws-text").value }));
}
$("ws-connect").addEventListener("click", () => {
  if (socket && socket.readyState <= WebSocket.OPEN) return logTo("ws-log", "already connected");
  const url = `${location.protocol === "https:" ? "wss" : "ws"}://${location.host}/ws`;
  const openedAt = performance.now();
  socket = new WebSocket(url);
  socket.addEventListener("open", () => logTo("ws-log", `open ${url}`));
  socket.addEventListener("message", (event) => logTo("ws-log", `recv ${event.data}`));
  socket.addEventListener("close", (event) =>
    logTo("ws-log", `closed code=${event.code} reason="${event.reason}" client-uptime=${Math.round(performance.now() - openedAt)}ms`));
  socket.addEventListener("error", () => logTo("ws-log", "error"));
});
$("ws-echo").addEventListener("click", () => wsSend("echo"));
$("ws-broadcast").addEventListener("click", () => wsSend("broadcast"));
$("ws-bye").addEventListener("click", () => wsSend("bye"));

function watch(source, pane, types) {
  source.addEventListener("open", () => logTo(pane, "open"));
  source.addEventListener("error", () =>
    logTo(pane, source.readyState === EventSource.CLOSED ? "closed" : "connection lost; browser will reconnect with Last-Event-ID"));
  for (const type of types) {
    source.addEventListener(type, (event) => logTo(pane, `${type} id=${event.lastEventId} ${event.data}`));
  }
}

let heartbeat;
$("hb-start").addEventListener("click", () => {
  heartbeat?.close();
  heartbeat = new EventSource(`/sse/heartbeat?interval=${encodeURIComponent($("hb-interval").value)}`);
  watch(heartbeat, "hb-log", ["ready", "tick"]);
  logTo("hb-log", "heartbeat comments are invisible to EventSource; ticks prove liveness");
});
$("hb-stop").addEventListener("click", () => {
  heartbeat?.close();
  logTo("hb-log", "stopped");
});

$("silent-start").addEventListener("click", () => {
  const source = new EventSource(`/sse/silent?after=${encodeURIComponent($("silent-after").value)}`);
  watch(source, "silent-log", ["first"]);
  source.addEventListener("second", (event) => {
    logTo("silent-log", `second id=${event.lastEventId} ${event.data} (stream survived the silence)`);
    source.close();
  });
  source.addEventListener("error", () => source.close());
});

$("stream-start").addEventListener("click", async () => {
  const response = await fetch("/api/stream", { cache: "no-store" });
  const reader = response.body.pipeThrough(new TextDecoderStream()).getReader();
  for (;;) {
    const { value, done } = await reader.read();
    if (done) break;
    logTo("misc-log", `stream: ${value.trim()}`);
  }
  logTo("misc-log", "stream complete");
});

$("lp-start").addEventListener("click", async () => {
  logTo("misc-log", "long poll started");
  try {
    const response = await fetch(`/api/long-poll?wait=${encodeURIComponent($("lp-wait").value)}`, { cache: "no-store" });
    logTo("misc-log", `long poll ${response.status} ${await response.text()}`);
  } catch (error) {
    logTo("misc-log", `long poll failed: ${error.message}`);
  }
});

$("conn-refresh").addEventListener("click", async () => {
  const response = await fetch("/api/connections", { cache: "no-store" });
  logTo("misc-log", JSON.stringify(await response.json(), null, 2));
});
