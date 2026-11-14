import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { pool } from "../config/db.js";
import {
  connectKafkaProducer,
  disconnectKafkaProducer,
} from "../config/kafka.js";
import { publishOutboxBatch } from "../services/outbox.js";

const testId = randomUUID();
const eventId = randomUUID();
let tenantId;
let outboxId;
let connected = false;

try {
  const tenant = await pool.query(
    `INSERT INTO tenants (name) VALUES ($1) RETURNING id`,
    [`kafka-failure-recovery-${testId}`],
  );
  tenantId = tenant.rows[0].id;

  await pool.query(
    `INSERT INTO events
       (id, tenant_id, idempotency_key, event_type, payload, request_hash)
     VALUES ($1, $2, $3, 'kafka.failure.recovery.test', '{}'::jsonb, $4)`,
    [eventId, tenantId, `kafka-failure-${testId}`, testId.replaceAll("-", "")],
  );

  const outbox = await pool.query(
    `INSERT INTO outbox_events (event_id) VALUES ($1) RETURNING id`,
    [eventId],
  );
  outboxId = outbox.rows[0].id;

  const unavailable = await publishOutboxBatch(pool, {
    batchSize: 1,
    leaseSeconds: 30,
  });
  assert.equal(unavailable.failed, 1, "Kafka-unavailable publication is recorded as failed");

  const failedState = await pool.query(
    `SELECT published_at, last_error, next_attempt_at > NOW() AS retry_scheduled
     FROM outbox_events WHERE id = $1`,
    [outboxId],
  );
  assert.equal(failedState.rows[0].published_at, null);
  assert.match(failedState.rows[0].last_error, /not connected/i);
  assert.equal(failedState.rows[0].retry_scheduled, true);
  console.log("PASS: Kafka-unavailable publication remains unpublished and scheduled");

  await pool.query(
    `UPDATE outbox_events
     SET next_attempt_at = NOW() - INTERVAL '1 second'
     WHERE id = $1`,
    [outboxId],
  );

  await connectKafkaProducer();
  connected = true;
  const recovered = await publishOutboxBatch(pool, {
    batchSize: 1,
    leaseSeconds: 30,
  });
  assert.equal(recovered.published, 1, "Kafka recovery publishes the retained event");

  const publishedState = await pool.query(
    `SELECT published_at, locked_by, locked_until
     FROM outbox_events WHERE id = $1`,
    [outboxId],
  );
  assert.ok(publishedState.rows[0].published_at);
  assert.equal(publishedState.rows[0].locked_by, null);
  assert.equal(publishedState.rows[0].locked_until, null);
  console.log("PASS: retained outbox event is published after Kafka recovery");
} catch (error) {
  console.error("Kafka failure-recovery test failed:", error.message);
  process.exitCode = 1;
} finally {
  if (connected) {
    await disconnectKafkaProducer().catch((error) => {
      console.error("Kafka disconnect failed:", error.message);
      process.exitCode = 1;
    });
  }
  if (outboxId) {
    await pool.query("DELETE FROM outbox_events WHERE id = $1", [outboxId]).catch(() => {});
  }
  await pool.query("DELETE FROM events WHERE id = $1", [eventId]).catch(() => {});
  if (tenantId) {
    await pool.query("DELETE FROM tenants WHERE id = $1", [tenantId]).catch(() => {});
  }
  await pool.end();
}
