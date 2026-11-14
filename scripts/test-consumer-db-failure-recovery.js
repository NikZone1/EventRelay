import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { pool } from "../config/db.js";
import { createDeliveriesForEvent } from "../services/delivery.js";
import { processDeliveryMessage } from "../services/kafkaMessage.js";
import { encryptSecret } from "../services/secret.js";

const testId = randomUUID().replaceAll("-", "");
const eventId = randomUUID();
const functionName = `test_consumer_failure_${testId}`;
const triggerName = `test_consumer_failure_trigger_${testId}`;
let tenantId;
let endpointId;
let failureTriggerInstalled = false;
let commitCount = 0;

async function removeFailureTrigger() {
  if (!failureTriggerInstalled) return;
  await pool.query(`DROP TRIGGER IF EXISTS ${triggerName} ON deliveries`);
  await pool.query(`DROP FUNCTION IF EXISTS ${functionName}()`);
  failureTriggerInstalled = false;
}

try {
  const tenant = await pool.query(
    `INSERT INTO tenants (name) VALUES ($1) RETURNING id`,
    [`consumer-db-failure-${testId}`],
  );
  tenantId = tenant.rows[0].id;

  await pool.query(
    `INSERT INTO events
       (id, tenant_id, idempotency_key, event_type, payload, request_hash)
     VALUES ($1, $2, $3, 'consumer.db.failure.test', '{}'::jsonb, $4)`,
    [eventId, tenantId, `consumer-db-failure-${testId}`, testId],
  );

  const endpoint = await pool.query(
    `INSERT INTO endpoints (tenant_id, url, secret_encrypted)
     VALUES ($1, 'https://example.com/consumer-db-failure', $2)
     RETURNING id`,
    [tenantId, encryptSecret("consumer-db-failure-secret")],
  );
  endpointId = endpoint.rows[0].id;

  await pool.query(
    `INSERT INTO subscriptions (tenant_id, endpoint_id, event_type)
     VALUES ($1, $2, 'consumer.db.failure.test')`,
    [tenantId, endpointId],
  );

  await pool.query(`
    CREATE FUNCTION ${functionName}()
    RETURNS trigger
    LANGUAGE plpgsql
    AS $body$
    BEGIN
      IF NEW.tenant_id = '${tenantId}'::uuid THEN
        RAISE EXCEPTION 'controlled consumer PostgreSQL failure';
      END IF;
      RETURN NEW;
    END;
    $body$;
  `);
  await pool.query(`
    CREATE TRIGGER ${triggerName}
    BEFORE INSERT ON deliveries
    FOR EACH ROW EXECUTE FUNCTION ${functionName}()
  `);
  failureTriggerInstalled = true;

  const message = {
    offset: "controlled-offset-1",
    key: Buffer.from(tenantId),
    value: Buffer.from(JSON.stringify({
      messageVersion: 1,
      eventId,
      tenantId,
    })),
  };

  await assert.rejects(
    processDeliveryMessage({
      topic: "eventrelay.events",
      partition: 0,
      message,
      createDeliveries: createDeliveriesForEvent,
      publishDeadLetter: async () => {
        throw new Error("Database failure must not be quarantined as an invalid message");
      },
      commitOffset: async () => {
        commitCount += 1;
      },
    }),
    /controlled consumer PostgreSQL failure/,
  );
  assert.equal(commitCount, 0, "Offset is not committed after PostgreSQL failure");
  const failedCount = await pool.query(
    "SELECT COUNT(*)::int AS count FROM deliveries WHERE tenant_id = $1 AND event_id = $2",
    [tenantId, eventId],
  );
  assert.equal(failedCount.rows[0].count, 0, "Failed transaction creates no delivery");
  console.log("PASS: consumer PostgreSQL failure leaves offset uncommitted");

  await removeFailureTrigger();
  await processDeliveryMessage({
    topic: "eventrelay.events",
    partition: 0,
    message,
    createDeliveries: createDeliveriesForEvent,
    publishDeadLetter: async () => {
      throw new Error("Valid recovered message must not be dead-lettered");
    },
    commitOffset: async () => {
      commitCount += 1;
    },
  });
  assert.equal(commitCount, 1, "Offset commits after durable recovery processing");
  const recoveredCount = await pool.query(
    "SELECT COUNT(*)::int AS count FROM deliveries WHERE tenant_id = $1 AND event_id = $2",
    [tenantId, eventId],
  );
  assert.equal(recoveredCount.rows[0].count, 1, "Recovered message creates one delivery");
  console.log("PASS: consumer message processes successfully after PostgreSQL recovery");
} catch (error) {
  console.error("Consumer database failure test failed:", error.message);
  process.exitCode = 1;
} finally {
  await removeFailureTrigger().catch(() => {});
  if (tenantId) {
    await pool.query("DELETE FROM deliveries WHERE tenant_id = $1", [tenantId]).catch(() => {});
    await pool.query("DELETE FROM subscriptions WHERE tenant_id = $1", [tenantId]).catch(() => {});
    await pool.query("DELETE FROM endpoints WHERE tenant_id = $1", [tenantId]).catch(() => {});
    await pool.query("DELETE FROM events WHERE tenant_id = $1", [tenantId]).catch(() => {});
    await pool.query("DELETE FROM tenants WHERE id = $1", [tenantId]).catch(() => {});
  }
  await pool.end();
}
