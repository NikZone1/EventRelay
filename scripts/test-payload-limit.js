import assert from "node:assert/strict";
import { createHash, randomBytes, randomUUID } from "node:crypto";
import http from "node:http";
import app from "../app.js";
import { pool } from "../config/db.js";

const testId = randomUUID();
const rawApiKey = `er_test_${randomBytes(24).toString("base64url")}`;
const keyHash = createHash("sha256").update(rawApiKey).digest("hex");
let tenantId;
let server;

try {
  const tenant = await pool.query(
    `INSERT INTO tenants (name) VALUES ($1) RETURNING id`,
    [`payload-limit-${testId}`],
  );
  tenantId = tenant.rows[0].id;
  await pool.query(
    `INSERT INTO api_keys (tenant_id, name, key_prefix, key_hash)
     VALUES ($1, 'payload limit test key', $2, $3)`,
    [tenantId, rawApiKey.slice(0, 16), keyHash],
  );

  server = http.createServer(app);
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const response = await fetch(
    `http://127.0.0.1:${server.address().port}/api/eventRelay/v1/events`,
    {
      method: "POST",
      headers: {
        Authorization: `Bearer ${rawApiKey}`,
        "Content-Type": "application/json",
        "Idempotency-Key": `oversized-${testId}`,
      },
      body: JSON.stringify({
        eventType: `test.large_payload.${testId}`,
        payload: { data: "x".repeat(300 * 1024) },
      }),
    },
  );

  assert.equal(response.status, 413, "Oversized payload is rejected");
  const eventCount = await pool.query(
    "SELECT COUNT(*)::int AS count FROM events WHERE tenant_id = $1",
    [tenantId],
  );
  assert.equal(eventCount.rows[0].count, 0, "Oversized payload creates no event");
  console.log("PASS: isolated oversized payload regression");
} catch (error) {
  console.error("Payload-limit test failed:", error.message);
  process.exitCode = 1;
} finally {
  await new Promise((resolve) => server?.close(resolve));
  if (tenantId) {
    await pool.query("DELETE FROM api_keys WHERE tenant_id = $1", [tenantId]).catch(() => {});
    await pool.query("DELETE FROM tenants WHERE id = $1", [tenantId]).catch(() => {});
  }
  await pool.end();
}
