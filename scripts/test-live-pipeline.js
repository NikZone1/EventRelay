import assert from "node:assert/strict";
import { createHash, randomBytes, randomUUID } from "node:crypto";
import http from "node:http";
import pg from "pg";
import app from "../app.js";
import { env } from "../config/env.js";
import { pool } from "../config/db.js";
import {
  connectKafkaProducer,
  disconnectKafkaProducer,
  publishMessage,
} from "../config/kafka.js";
import { claimDueDeliveries } from "../models/delivery.js";
import { sendDelivery } from "../services/sendDelivery.js";
import { encryptSecret } from "../services/secret.js";
import { publishOutboxBatch } from "../services/outbox.js";
import {
  runDeliveryWorker,
  stopDeliveryWorker,
} from "../workers/delivery.js";

const { Pool } = pg;
const testId = randomUUID();
const tenantName = `live-pipeline-${testId}`;
const eventType = `test.live.pipeline.${testId}`;
const idempotencyKey = `live-pipeline-${testId}`;
const eventPayload = { testId, source: "live-pipeline-test" };
const rawApiKey = `er_test_${randomBytes(24).toString("base64url")}`;
const apiKeyHash = createHash("sha256").update(rawApiKey).digest("hex");
const apiKeyPrefix = rawApiKey.slice(0, 16);

let tenantId;
let endpointId;
let eventId;
let server;
let workerStarted = false;
let producerConnected = false;

const cleanupPool = new Pool({
  host: env.db.host,
  port: env.db.port,
  database: env.db.name,
  user: env.db.user,
  password: env.db.password,
});

function assertPass(condition, message) {
  assert.ok(condition, message);
  console.log(`PASS: ${message}`);
}

async function waitFor(check, description, timeoutMs = 15_000) {
  const deadline = Date.now() + timeoutMs;

  while (Date.now() < deadline) {
    const result = await check();
    if (result) return result;
    await new Promise((resolve) => setTimeout(resolve, 100));
  }

  throw new Error(`Timed out waiting for ${description}`);
}

async function postEvent(baseUrl, body, key = idempotencyKey) {
  const response = await fetch(`${baseUrl}/api/eventRelay/v1/events`, {
    method: "POST",
    headers: {
      Authorization: `Bearer ${rawApiKey}`,
      "Content-Type": "application/json",
      "Idempotency-Key": key,
    },
    body: JSON.stringify(body),
  });

  return {
    status: response.status,
    body: await response.json(),
  };
}

async function cleanup() {
  if (!tenantId) return;

  await cleanupPool.query("BEGIN");
  try {
    await cleanupPool.query("DELETE FROM deliveries WHERE tenant_id = $1", [tenantId]);
    await cleanupPool.query("DELETE FROM subscriptions WHERE tenant_id = $1", [tenantId]);
    await cleanupPool.query("DELETE FROM endpoints WHERE tenant_id = $1", [tenantId]);
    await cleanupPool.query(
      `DELETE FROM outbox_events
       WHERE event_id IN (SELECT id FROM events WHERE tenant_id = $1)`,
      [tenantId],
    );
    await cleanupPool.query("DELETE FROM events WHERE tenant_id = $1", [tenantId]);
    await cleanupPool.query("DELETE FROM api_keys WHERE tenant_id = $1", [tenantId]);
    await cleanupPool.query("DELETE FROM tenants WHERE id = $1", [tenantId]);
    await cleanupPool.query("COMMIT");
  } catch (error) {
    await cleanupPool.query("ROLLBACK").catch(() => {});
    throw error;
  }
}

try {
  const tenant = await pool.query(
    `INSERT INTO tenants (name) VALUES ($1) RETURNING id`,
    [tenantName],
  );
  tenantId = tenant.rows[0].id;

  await pool.query(
    `INSERT INTO api_keys (tenant_id, name, key_prefix, key_hash)
     VALUES ($1, 'live pipeline test key', $2, $3)`,
    [tenantId, apiKeyPrefix, apiKeyHash],
  );

  const endpoint = await pool.query(
    `INSERT INTO endpoints (tenant_id, url, secret_encrypted)
     VALUES ($1, 'https://example.com/live-pipeline-test', $2)
     RETURNING id`,
    [tenantId, encryptSecret("live-pipeline-secret")],
  );
  endpointId = endpoint.rows[0].id;

  await pool.query(
    `INSERT INTO subscriptions (tenant_id, endpoint_id, event_type)
     VALUES ($1, $2, $3)`,
    [tenantId, endpointId, eventType],
  );

  server = http.createServer(app);
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  const baseUrl = `http://127.0.0.1:${address.port}`;

  const first = await postEvent(baseUrl, {
    eventType,
    payload: eventPayload,
  });
  assertPass(first.status === 201, "API creates the isolated event");
  eventId = first.body.data.id;

  const replay = await postEvent(baseUrl, {
    eventType,
    payload: eventPayload,
  });
  assertPass(replay.status === 200, "API idempotency replay returns success");
  assertPass(
    replay.body.idempotentReplay === true && replay.body.data.id === eventId,
    "Idempotency replay returns the original event",
  );

  const conflict = await postEvent(baseUrl, {
    eventType,
    payload: { ...eventPayload, changed: true },
  });
  assertPass(conflict.status === 409, "Reusing the key with a different payload conflicts");

  const counts = await pool.query(
    `SELECT
       (SELECT COUNT(*) FROM events WHERE id = $1) AS event_count,
       (SELECT COUNT(*) FROM outbox_events WHERE event_id = $1) AS outbox_count`,
    [eventId],
  );
  assertPass(Number(counts.rows[0].event_count) === 1, "Exactly one event is stored");
  assertPass(Number(counts.rows[0].outbox_count) === 1, "Exactly one outbox row is stored");

  await runDeliveryWorker();
  workerStarted = true;

  await connectKafkaProducer();
  producerConnected = true;

  const published = await publishOutboxBatch(pool, {
    batchSize: 10,
    leaseSeconds: 30,
  });
  assertPass(published.published === 1, "Outbox publisher publishes the event to Kafka");

  await waitFor(
    async () => {
      const result = await pool.query(
        `SELECT id, status FROM deliveries
         WHERE tenant_id = $1 AND event_id = $2 AND endpoint_id = $3`,
        [tenantId, eventId, endpointId],
      );
      return result.rows[0] ?? false;
    },
    "Kafka consumer delivery creation",
  );
  assertPass(true, "Kafka consumer creates the PostgreSQL delivery");

  await publishMessage({
    key: tenantId,
    value: { messageVersion: 1, eventId, tenantId },
  });
  await new Promise((resolve) => setTimeout(resolve, 500));

  const duplicateCount = await pool.query(
    `SELECT COUNT(*)::int AS count
     FROM deliveries
     WHERE tenant_id = $1 AND event_id = $2 AND endpoint_id = $3`,
    [tenantId, eventId, endpointId],
  );
  assertPass(
    duplicateCount.rows[0].count === 1,
    "Duplicate Kafka delivery does not create a second logical delivery",
  );

  const workerId = `live-pipeline-sender-${testId}`;
  const claimed = await claimDueDeliveries(pool, {
    workerId,
    batchSize: 1,
    leaseSeconds: 30,
  });
  const delivery = claimed.find((row) => row.event_id === eventId);
  assertPass(Boolean(delivery), "Due delivery is claimable by the sender");

  const sent = await sendDelivery({
    deliveryId: delivery.id,
    workerId,
    httpPost: async () => ({
      statusCode: 200,
      body: "live pipeline accepted",
      headers: {},
    }),
  });
  assertPass(sent.status === "succeeded", "Delivery success is persisted");

  const finalState = await pool.query(
    `SELECT status, response_status, response_body, locked_by
     FROM deliveries WHERE id = $1`,
    [delivery.id],
  );
  assertPass(finalState.rows[0].status === "succeeded", "Final delivery state is succeeded");
  assertPass(finalState.rows[0].response_status === 200, "HTTP response status is persisted");
  assertPass(finalState.rows[0].locked_by === null, "Successful delivery clears its lease");

  await stopDeliveryWorker();
  workerStarted = false;

  console.log("All live pipeline assertions passed.");
} catch (error) {
  console.error("Live pipeline test failed:", error.message);
  process.exitCode = 1;
} finally {
  if (server) {
    await new Promise((resolve) => server.close(resolve));
  }
  if (workerStarted) {
    await stopDeliveryWorker().catch((error) => {
      console.error("Delivery worker cleanup failed:", error.message);
      process.exitCode = 1;
    });
  }
  if (producerConnected) {
    await disconnectKafkaProducer().catch((error) => {
      console.error("Kafka producer cleanup failed:", error.message);
      process.exitCode = 1;
    });
  }
  await cleanup().catch((error) => {
    console.error("Live pipeline cleanup failed:", error.message);
    process.exitCode = 1;
  });
  await cleanupPool.end();
  if (!workerStarted) {
    await pool.end().catch(() => {});
  }
}
