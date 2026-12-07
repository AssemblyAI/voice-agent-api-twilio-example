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
  let upgrades = 0;
  let updates = 0;
  mock.on("connection", (socket) => {
    sockets.add(socket);
    socket.on("close", () => sockets.delete(socket));
  });
  mock.on("upgrade", (req, socket, head) => {
    upgrades++;
    if (upgrades === 2 && mode !== "success") {
      if (mode === "timeout") {
        socket.on("end", () => socket.destroy());
        socket.resume();
        return;
      }
      if (mode === "network") return socket.destroy();
      socket.end(`HTTP/1.1 ${mode} Refused\r\nContent-Length: 0\r\n\r\n`);
      return;
    }
    agents.handleUpgrade(req, socket, head, (agent) => {
      agent.on("error", () => {});
      agent.on("message", (data) => {
        const event = JSON.parse(data.toString());
        if (event.type === "session.update") {
          updates++;
          agent.send(
            JSON.stringify({
              type: "session.ready",
              session_id: `s${upgrades}`,
            }),
          );
        } else if (event.type === "input.audio") {
          agent.send(
            JSON.stringify({ type: "reply.audio", data: event.audio }),
          );
        }
      });
    });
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
        AAI_AGENT_URL:
          mode === "invalid-url"
            ? "not-a-websocket-url"
            : `ws://127.0.0.1:${mock.address().port}`,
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
    const caller = new WebSocket(`ws://127.0.0.1:${port}/media-stream/${id}`);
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
  async function ready(id) {
    await waitFor(() => output.includes(`[${id}] aai.session.ready`));
  }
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
  try {
    await waitFor(
      () => output.includes("Server running") || child.exitCode !== null,
      10_000,
    );
    assert.equal(child.exitCode, null, output);
    await run({
      child,
      call,
      ready,
      echo,
      health,
      output: () => output,
      updates: () => updates,
      connections: () => sockets.size,
    });
  } finally {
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

for (const mode of ["401", "429", "503", "network", "timeout"]) {
  test(
    `inbound ${mode} failure closes only its call and keeps the server running`,
    { timeout: 30_000 },
    async () => {
      await withBridge(
        mode,
        async ({ child, call, ready, echo, health, output, connections }) => {
          const active = await call("active");
          await ready("active");
          await echo(active, "AQID");
          const failed = await call("failed");
          await waitFor(
            () =>
              failed.readyState === WebSocket.CLOSED || child.exitCode !== null,
            15_000,
          );
          assert.equal(child.exitCode, null, `Bridge crashed:\n${output()}`);
          assert.equal(failed.readyState, WebSocket.CLOSED);
          assert.equal(failed.closeCode, 1011);
          await waitFor(() => connections() === 1);
          assert.equal((await health()).status, 200);
          assert.match(
            output(),
            /\[failed\].*(connection failed|connection timeout)/,
          );
          assert.equal(active.readyState, WebSocket.OPEN);
          await echo(active, "BAUG");
          const recovery = await call("recovery");
          await ready("recovery");
          await echo(recovery, "BwgJ");
        },
      );
    },
  );
}

test(
  "successful inbound calls still send the session config and bridge audio",
  { timeout: 15_000 },
  async () => {
    await withBridge(
      "success",
      async ({ call, ready, echo, health, updates }) => {
        const caller = await call("success");
        await ready("success");
        assert.equal(updates(), 1);
        await echo(caller, "AQID");
        assert.equal((await health()).status, 200);
      },
    );
  },
);

test(
  "invalid agent URL closes the inbound call without an unhandled rejection",
  { timeout: 15_000 },
  async () => {
    await withBridge("invalid-url", async ({ child, call, health, output }) => {
      const caller = await call("invalid-url");
      await waitFor(
        () => caller.readyState === WebSocket.CLOSED || child.exitCode !== null,
      );
      assert.equal(child.exitCode, null, output());
      assert.equal(caller.closeCode, 1011);
      assert.equal((await health()).status, 200);
      assert.match(output(), /\[invalid-url\] aai.connection failed/);
    });
  },
);
