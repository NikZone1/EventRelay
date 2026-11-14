import { randomUUID } from "node:crypto";
import { pool } from "../config/db.js";
import { claimOutboxEvents } from "../models/outbox.js";

const testId = randomUUID();
const publisherA = `publisher-a-${testId}`;
const publisherB = `publisher-b-${testId}`;
const eventIds = [randomUUID(), randomUUID()];
let tenantId;

try {
  const tenant = await pool.query(
    `INSERT INTO tenants (name) VALUES ($1) RETURNING id`,
    [`outbox-concurrency-test-${testId}`],
  );
  tenantId = tenant.rows[0].id;

  for (const [index, eventId] of eventIds.entries()) {
    await pool.query(
      `INSERT INTO events
         (id, tenant_id, idempotency_key, event_type, payload, request_hash)
       VALUES ($1, $2, $3, 'outbox.concurrent.test', '{}'::jsonb, $4)`,
      [eventId, tenantId, `outbox-concurrent-${testId}-${index}`, `${testId}${index}`],
    );
    await pool.query(
      `INSERT INTO outbox_events (event_id) VALUES ($1)`,
      [eventId],
    );
  }

  const [claimsA, claimsB] = await Promise.all([
    claimOutboxEvents(pool, {
      publisherId: publisherA,
      batchSize: 2,
      leaseSeconds: 60,
    }),
    claimOutboxEvents(pool, {
      publisherId: publisherB,
      batchSize: 2,
      leaseSeconds: 60,
    }),
  ]);

  const idsA = new Set(claimsA.map((row) => String(row.outbox_id)));
  const overlap = claimsB.filter((row) => idsA.has(String(row.outbox_id)));
  if (overlap.length > 0 || claimsA.length + claimsB.length !== 2) {
    throw new Error(
      `Concurrent claims overlapped or lost records: A=${claimsA.length}, B=${claimsB.length}, overlap=${overlap.length}`,
    );
  }

  console.log("PASS: isolated concurrent publishers claimed each outbox record once.");
} catch (error) {
  console.error("Concurrent outbox claim test failed:", error.message);
  process.exitCode = 1;
} finally {
  await pool.query(
    `UPDATE outbox_events
     SET locked_by = NULL, locked_until = NULL
     WHERE locked_by = ANY($1::varchar[])`,
    [[publisherA, publisherB]],
  ).catch(() => {});
  if (tenantId) {
    await pool.query("DELETE FROM outbox_events WHERE event_id = ANY($1::uuid[])", [eventIds]).catch(() => {});
    await pool.query("DELETE FROM events WHERE id = ANY($1::uuid[])", [eventIds]).catch(() => {});
    await pool.query("DELETE FROM tenants WHERE id = $1", [tenantId]).catch(() => {});
  }
  await pool.end();
}
