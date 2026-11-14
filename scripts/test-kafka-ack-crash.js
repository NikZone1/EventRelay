import { randomUUID } from "node:crypto";
import { pool } from "../config/db.js";
import {
  connectKafkaProducer,
  disconnectKafkaProducer,
  publishMessage,
} from "../config/kafka.js";
import {
  claimOutboxEvents,
  markOutboxPublished,
} from "../models/outbox.js";

const testId = randomUUID();
const publisherId = `crashed-${testId}`;
const recoveryPublisherId = `recovery-${testId}`;
const eventId = randomUUID();
let tenantId;
let outboxId;
let connected = false;

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

try {
  const tenant = await pool.query(
    `INSERT INTO tenants (name) VALUES ($1) RETURNING id`,
    [`kafka-crash-test-${testId}`],
  );
  tenantId = tenant.rows[0].id;

  await pool.query(
    `INSERT INTO events
       (id, tenant_id, idempotency_key, event_type, payload, request_hash)
     VALUES ($1, $2, $3, 'kafka.crash.test', '{}'::jsonb, $4)`,
    [eventId, tenantId, `kafka-crash-${testId}`, testId.replaceAll("-", "")],
  );

  const outbox = await pool.query(
    `INSERT INTO outbox_events (event_id) VALUES ($1) RETURNING id`,
    [eventId],
  );
  outboxId = outbox.rows[0].id;

  await connectKafkaProducer();
  connected = true;

  const firstBatch = await claimOutboxEvents(pool, {
    publisherId,
    batchSize: 1,
    leaseSeconds: 2,
  });
  if (firstBatch.length !== 1) {
    throw new Error("Could not claim the isolated test outbox record.");
  }

  const firstClaim = firstBatch[0];
  const message = {
    messageVersion: 1,
    eventId: firstClaim.event_id,
    tenantId: firstClaim.tenant_id,
  };

  console.log("Simulating crash after Kafka acknowledgement.");
  await publishMessage({ key: message.tenantId, value: message });
  console.log("First Kafka publish acknowledged; DB update intentionally skipped.");

  await sleep(2_500);

  const recoveryBatch = await claimOutboxEvents(pool, {
    publisherId: recoveryPublisherId,
    batchSize: 1,
    leaseSeconds: 30,
  });
  const recoveryClaim = recoveryBatch.find(
    (row) => String(row.outbox_id) === String(firstClaim.outbox_id),
  );
  if (!recoveryClaim) {
    throw new Error("The expired isolated outbox record was not reclaimed.");
  }

  console.log("Expired lease recovered; publishing the same event again.");
  await publishMessage({ key: message.tenantId, value: message });

  const marked = await markOutboxPublished(pool, {
    outboxId: recoveryClaim.outbox_id,
    publisherId: recoveryPublisherId,
  });
  if (!marked) {
    throw new Error("Could not mark the recovered record as published.");
  }

  console.log("PASS: isolated crash-window duplicate publication recovered safely.");
} catch (error) {
  console.error("Crash-window test failed:", error.message);
  process.exitCode = 1;
} finally {
  try {
    if (outboxId) {
      await pool.query("DELETE FROM outbox_events WHERE id = $1", [outboxId]);
    }
    await pool.query("DELETE FROM events WHERE id = $1", [eventId]);
    if (tenantId) {
      await pool.query("DELETE FROM tenants WHERE id = $1", [tenantId]);
    }
  } catch (error) {
    console.error("Crash-window cleanup failed:", error.message);
    process.exitCode = 1;
  }

  if (connected) {
    await disconnectKafkaProducer().catch((error) => {
      console.error("Kafka disconnect failed:", error.message);
      process.exitCode = 1;
    });
  }

  await pool.query(
    `UPDATE outbox_events
     SET locked_by = NULL, locked_until = NULL
     WHERE locked_by = ANY($1::varchar[])
       AND published_at IS NULL`,
    [[publisherId, recoveryPublisherId]],
  ).catch(() => {});

  await pool.end();
}
