import assert from "node:assert/strict";
import { createHash, randomBytes, randomUUID } from "node:crypto";
import http from "node:http";
import app from "../app.js";
import { pool } from "../config/db.js";

const testId = randomUUID();
const idempotencyKey = `concurrent-${testId}`;
const rawApiKey = `er_test_${randomBytes(24).toString("base64url")}`;
const keyHash = createHash("sha256").update(rawApiKey).digest("hex");
let tenantId;
let server;

try {
  const tenant = await pool.query(
    `INSERT INTO tenants (name) VALUES ($1) RETURNING id`,
    [`concurrent-events-${testId}`],
  );
  tenantId = tenant.rows[0].id;
  await pool.query(
    `INSERT INTO api_keys (tenant_id, name, key_prefix, key_hash)
     VALUES ($1, 'concurrent events test key', $2, $3)`,
    [tenantId, rawApiKey.slice(0, 16), keyHash],
  );

  server = http.createServer(app);
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const url = `http://127.0.0.1:${server.address().port}/api/eventRelay/v1/events`;
  const body = {
    eventType: `order.created.${testId}`,
    payload: { testId, amount: 499 },
  };

  const responses = await Promise.all(
    Array.from({ length: 10 }, () =>
      fetch(url, {
        method: "POST",
        headers: {
          Authorization: `Bearer ${rawApiKey}`,
          "Content-Type": "application/json",
          "Idempotency-Key": idempotencyKey,
        },
        body: JSON.stringify(body),
      }).then(async (response) => ({
        status: response.status,
        body: await response.json(),
      })),
    ),
  );

  const created = responses.filter((response) => response.status === 201);
  const replays = responses.filter((response) => response.status === 200);
  assert.equal(created.length, 1, "Exactly one concurrent request creates the event");
  assert.equal(replays.length, 9, "All other concurrent requests replay the event");
  assert.equal(
    new Set(responses.map((response) => response.body.data.id)).size,
    1,
    "Concurrent requests return one event ID",
  );

  const counts = await pool.query(
    `SELECT
       (SELECT COUNT(*) FROM events WHERE tenant_id = $1 AND idempotency_key = $2) AS events,
       (SELECT COUNT(*) FROM outbox_events WHERE event_id IN (
          SELECT id FROM events WHERE tenant_id = $1 AND idempotency_key = $2
       )) AS outbox`,
    [tenantId, idempotencyKey],
  );
  assert.equal(Number(counts.rows[0].events), 1, "One event exists in PostgreSQL");
  assert.equal(Number(counts.rows[0].outbox), 1, "One transactional outbox row exists");
  console.log("PASS: isolated concurrent API requests are idempotent");
} catch (error) {
  console.error("Concurrent event test failed:", error.message);
  process.exitCode = 1;
} finally {
  await new Promise((resolve) => server?.close(resolve));
  if (tenantId) {
    await pool.query("DELETE FROM outbox_events WHERE event_id IN (SELECT id FROM events WHERE tenant_id = $1)", [tenantId]).catch(() => {});
    await pool.query("DELETE FROM events WHERE tenant_id = $1", [tenantId]).catch(() => {});
    await pool.query("DELETE FROM api_keys WHERE tenant_id = $1", [tenantId]).catch(() => {});
    await pool.query("DELETE FROM tenants WHERE id = $1", [tenantId]).catch(() => {});
  }
  await pool.end();
}
