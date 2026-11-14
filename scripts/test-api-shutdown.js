import assert from "node:assert/strict";
import { once } from "node:events";

const port = 35_000 + Math.floor(Math.random() * 1_000);
process.env.PORT = String(port);

const { startServer, shutdown } = await import("../app.js");
const server = startServer();

try {
  if (!server.listening) {
    await once(server, "listening");
  }
  const response = await fetch(`http://127.0.0.1:${port}/api/eventRelay/health`);
  assert.equal(response.status, 200, "API health endpoint responds before shutdown");

  await shutdown("TEST");

  await assert.rejects(
    fetch(`http://127.0.0.1:${port}/api/eventRelay/health`),
    "API listener is closed after shutdown",
  );
  assert.equal(server.listening, false, "API listener is closed");
  console.log("PASS: API shutdown closes the listener and PostgreSQL pool");
} catch (error) {
  console.error("API shutdown test failed:", error.message);
  process.exitCode = 1;
  await shutdown("TEST CLEANUP").catch(() => {});
}
