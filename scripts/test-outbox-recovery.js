import { randomUUID } from "node:crypto";
import { pool } from "../config/db.js";
import { claimOutboxEvents } from "../models/outbox.js";

const testId = randomUUID();
const crashedPublisher = `crashed-${testId}`;
const recoveryPublisher = `recovery-${testId}`;
const eventId = randomUUID();
let tenantId;
let outboxId;

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

try {
  const tenant = await pool.query(
    `INSERT INTO tenants (name) VALUES ($1) RETURNING id`,
    [`outbox-recovery-test-${testId}`],
  );
  tenantId = tenant.rows[0].id;

  await pool.query(
    `INSERT INTO events
       (id, tenant_id, idempotency_key, event_type, payload, request_hash)
     VALUES ($1, $2, $3, 'outbox.recovery.test', '{}'::jsonb, $4)`,
    [eventId, tenantId, `outbox-recovery-${testId}`, testId.replaceAll("-", "")],
  );

  const outbox = await pool.query(
    `INSERT INTO outbox_events (event_id) VALUES ($1) RETURNING id`,
    [eventId],
  );
  outboxId = outbox.rows[0].id;

  const firstClaim = await claimOutboxEvents(pool, {
    publisherId: crashedPublisher,
    batchSize: 1,
    leaseSeconds: 1,
  });
  if (firstClaim.length !== 1) {
    throw new Error("The isolated outbox record was not claimed");
  }

  await sleep(1_200);

  const recovered = await claimOutboxEvents(pool, {
    publisherId: recoveryPublisher,
    batchSize: 1,
    leaseSeconds: 30,
  });
  if (!recovered.some((row) => String(row.outbox_id) === String(outboxId))) {
    throw new Error("The expired isolated outbox lease was not recovered");
  }

  console.log("PASS: isolated outbox lease recovery succeeded.");
} catch (error) {
  console.error("Outbox recovery test failed:", error.message);
  process.exitCode = 1;
} finally {
  await pool.query(
    `UPDATE outbox_events
     SET locked_by = NULL, locked_until = NULL
     WHERE locked_by = ANY($1::varchar[])`,
    [[crashedPublisher, recoveryPublisher]],
  ).catch(() => {});
  if (outboxId) {
    await pool.query("DELETE FROM outbox_events WHERE id = $1", [outboxId]);
  }
  await pool.query("DELETE FROM events WHERE id = $1", [eventId]).catch(() => {});
  if (tenantId) {
    await pool.query("DELETE FROM tenants WHERE id = $1", [tenantId]).catch(() => {});
  }
  await pool.end();
}
