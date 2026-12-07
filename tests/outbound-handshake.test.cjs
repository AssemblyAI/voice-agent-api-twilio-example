const assert = require("node:assert/strict");
const { spawn } = require("node:child_process");
const http = require("node:http");
const { once } = require("node:events");
const { join } = require("node:path");
const { setTimeout: delay } = require("node:timers/promises");
const test = require("node:test");
const WebSocket = require("ws");

const root = join(__dirname, "..");

async function waitFor(condition, timeout = 3_000) {
  const deadline = Date.now() + timeout;
  while (!condition()) {
    assert.ok(
      Date.now() < deadline,
      "Timed out waiting for the expected event",
    );
    await delay(10);
  }
}

async function freePort() {
  const server = http.createServer();
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const port = server.address().port;
  await new Promise((resolve) => server.close(resolve));
  return port;
}

async function withBridge(mode, run) {
  const mock = http.createServer();
  const agents = new WebSocket.WebSocketServer({ noServer: true });
  const sockets = new Set();
  const callers = [];
  const pending = new Set();
  const sessions = [];
  let upgrades = 0;
  mock.on("connection", (socket) => {
    sockets.add(socket);
    socket.on("close", () => sockets.delete(socket));
  });
  mock.on("upgrade", (req, socket, head) => {
    const ordinal = ++upgrades;
    const accept = () => {
      if (socket.destroyed) return;
      agents.handleUpgrade(req, socket, head, (agent) => {
        const session = { agent, ordinal, updates: [] };
        sessions.push(session);
        agent.on("error", () => {});
        agent.on("message", (data) => {
          const event = JSON.parse(data.toString());
          if (event.type === "session.update") {
            session.updates.push(event.session);
            agent.send(
              JSON.stringify({
                type: "session.ready",
                session_id: `s${ordinal}`,
              }),
            );
          } else if (event.type === "input.audio") {
            agent.send(
              JSON.stringify({ type: "reply.audio", data: event.audio }),
            );
          }
        });
      });
    };
    if (ordinal === 2) {
      if (mode === "hangup" || mode === "stop") {
        socket.on("end", () => socket.destroy());
        socket.resume();
        const timer = setTimeout(() => {
          pending.delete(timer);
          accept();
        }, 2_000);
        pending.add(timer);
        return;
      }
      if (mode === "reset") return socket.destroy();
      if (/^\d+$/.test(mode)) {
        socket.end(`HTTP/1.1 ${mode} Refused\r\nContent-Length: 0\r\n\r\n`);
        return;
      }
    }
    accept();
  });
  mock.listen(0, "127.0.0.1");
  await once(mock, "listening");
  const port = await freePort();
  const child = spawn(
    process.execPath,
    [require.resolve("ts-node/dist/bin.js"), "src/index.ts"],
    {
      cwd: root,
      env: {
        ...process.env,
        ASSEMBLYAI_API_KEY: "local-test-key",
        AAI_AGENT_URL: `ws://127.0.0.1:${mock.address().port}`,
        HOSTNAME: "example.test",
        ENABLE_TOOLS: "false",
        PORT: String(port),
      },
      stdio: ["ignore", "pipe", "pipe"],
    },
  );
  const exited = once(child, "exit");
  let output = "";
  child.stdout.on("data", (data) => {
    output += data;
  });
  child.stderr.on("data", (data) => {
    output += data;
  });
  const health = () => fetch(`http://127.0.0.1:${port}/health`);
  async function call(id) {
    const caller = new WebSocket(`ws://127.0.0.1:${port}/outbound-stream`);
    callers.push(caller);
    caller.on("error", () => {});
    caller.on("close", (code) => {
      caller.closeCode = code;
    });
    await once(caller, "open");
    caller.send(
      JSON.stringify({
        event: "start",
        start: { streamSid: `MZ-${id}`, callSid: `CA-${id}` },
      }),
    );
    return caller;
  }
  const ready = (count) =>
    waitFor(() => (output.match(/\] session.ready\b/g) ?? []).length >= count);
  async function echo(caller, payload) {
    const received = once(caller, "message");
    caller.send(
      JSON.stringify({ event: "media", media: { track: "inbound", payload } }),
    );
    const [data] = await Promise.race([
      received,
      delay(2_000).then(() => {
        throw new Error("Audio was not forwarded");
      }),
    ]);
    assert.equal(JSON.parse(data.toString()).media.payload, payload);
  }
  const alive = () =>
    assert.equal(child.exitCode, null, `Bridge crashed:\n${output}`);
  try {
    await waitFor(
      () => output.includes("Server running") || child.exitCode !== null,
      10_000,
    );
    alive();
    await run({
      child,
      call,
      ready,
      echo,
      health,
      alive,
      output: () => output,
      upgrades: () => upgrades,
      connections: () => sockets.size,
      sessions: () => sessions,
    });
  } finally {
    for (const timer of pending) clearTimeout(timer);
    for (const caller of callers) caller.terminate();
    if (child.exitCode === null && child.signalCode === null)
      child.kill("SIGTERM");
    await exited;
    agents.close();
    const closed = new Promise((resolve) => mock.close(resolve));
    for (const socket of sockets) socket.destroy();
    await closed;
  }
}

for (const mode of [
  "hangup",
  "stop",
  "401",
  "429",
  "503",
  "reset",
  "protocol",
]) {
  test(
    `outbound ${mode} affects only its call`,
    { timeout: 20_000 },
    async () => {
      await withBridge(
        mode,
        async ({
          child,
          call,
          ready,
          echo,
          health,
          alive,
          output,
          upgrades,
          connections,
          sessions,
        }) => {
          const active = await call("active");
          await ready(1);
          await echo(active, "AQID");
          const affected = await call("affected");
          await waitFor(() => upgrades() >= 2 || child.exitCode !== null);
          if (mode === "hangup" || mode === "stop") {
            await delay(300);
            if (mode === "hangup") affected.close();
            else {
              affected.send(JSON.stringify({ event: "stop" }));
              affected.send(JSON.stringify({ event: "stop" }));
            }
            await waitFor(() => connections() === 1 || child.exitCode !== null);
            alive();
            if (mode === "stop") affected.close();
            await delay(1_800);
            alive();
            assert.equal(
              sessions().length,
              1,
              "Abandoned handshake must not open an agent session",
            );
          } else {
            if (mode === "protocol") {
              await ready(2);
              const session = sessions().find((s) => s.ordinal === 2);
              session.agent._socket.write(Buffer.from([0x83, 0x00]));
            }
            await waitFor(
              () =>
                affected.readyState === WebSocket.CLOSED ||
                child.exitCode !== null,
            );
            alive();
            assert.equal(affected.closeCode, 1011);
            assert.match(output(), /aai.error/);
          }
          await waitFor(() => connections() === 1);
          assert.equal((await health()).status, 200);
          assert.equal(active.readyState, WebSocket.OPEN);
          await echo(active, "BAUG");
          const recovery = await call("recovery");
          await ready(mode === "protocol" ? 3 : 2);
          await echo(recovery, "BwgJ");
        },
      );
    },
  );
}

test(
  "successful outbound calls keep their greeting and audio bridge",
  { timeout: 15_000 },
  async () => {
    await withBridge(
      "success",
      async ({ call, ready, echo, health, sessions }) => {
        const caller = await call("success");
        await ready(1);
        const updates = sessions()[0].updates;
        assert.equal(updates.length, 1);
        assert.equal(updates[0].output.voice, "claire");
        assert.equal(updates[0].input.format.encoding, "audio/pcmu");
        assert.match(updates[0].greeting, /Got a moment to chat/);
        await echo(caller, "AQID");
        assert.equal((await health()).status, 200);
      },
    );
  },
);

test(
  "outbound stop followed by hangup after connection cleans up safely",
  { timeout: 15_000 },
  async () => {
    await withBridge(
      "success",
      async ({ call, ready, health, alive, connections }) => {
        const caller = await call("normal-close");
        await ready(1);
        caller.send(JSON.stringify({ event: "stop" }));
        caller.close();
        await waitFor(() => connections() === 0);
        alive();
        assert.equal((await health()).status, 200);
      },
    );
  },
);
