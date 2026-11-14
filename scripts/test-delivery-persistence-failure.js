import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { pool } from "../config/db.js";
import { encryptSecret } from "../services/secret.js";
import { sendDelivery } from "../services/sendDelivery.js";
import {
  runDeliverySender,
  stopDeliverySender,
} from "../workers/deliverySender.js";

const tenantIdResult = await pool.query("SELECT id FROM tenants LIMIT 1");
if (tenantIdResult.rowCount !== 1) {
  console.error("Delivery persistence test failed: a tenant is required");
  await pool.end();
  process.exit(1);
}

const tenantId = tenantIdResult.rows[0].id;

const existingDue = await pool.query(
  `SELECT COUNT(*)::int AS count
   FROM deliveries d
   JOIN endpoints ep
     ON ep.id = d.endpoint_id
    AND ep.tenant_id = d.tenant_id
   WHERE d.status IN ('pending', 'retrying')
     AND d.next_attempt_at <= NOW()
     AND ep.status = 'active'
     AND ep.secret_encrypted LIKE 'v1:%:%:%'`,
);

if (existingDue.rows[0].count > 0) {
  console.error(
    "Delivery persistence test requires no unrelated due deliveries; " +
      `${existingDue.rows[0].count} found`,
  );
  await pool.end();
  process.exit(1);
}

const eventId = randomUUID();
const endpointId = randomUUID();
const deliveryId = randomUUID();
const persistenceCause = Object.assign(
  new Error("simulated PostgreSQL unavailable during completion"),
  { code: "ECONNREFUSED" },
);

let senderPromise;
let firstError;
let stateAfterPersistenceError;
let sendCalls = 0;
let timeoutHandle;

const successfulHttpPost = async () => ({
  statusCode: 200,
  body: "accepted",
  headers: {},
});

try {
  await pool.query(
    `INSERT INTO events
       (id, tenant_id, idempotency_key, event_type, payload, request_hash)
     VALUES ($1, $2, $3, 'delivery.persistence.test', '{}'::jsonb, $4)`,
    [
      eventId,
      tenantId,
      `delivery-persistence-${eventId}`,
      eventId.replaceAll("-", ""),
    ],
  );

  await pool.query(
    `INSERT INTO endpoints
       (id, tenant_id, url, secret_encrypted, status)
     VALUES ($1, $2, 'https://example.com/persistence-test', $3, 'active')`,
    [endpointId, tenantId, encryptSecret("persistence-test-secret")],
  );

  await pool.query(
    `INSERT INTO deliveries (id, tenant_id, event_id, endpoint_id)
     VALUES ($1, $2, $3, $4)`,
    [deliveryId, tenantId, eventId, endpointId],
  );

  const sendWithPersistenceFailure = async ({ deliveryId: claimedId, workerId: claimedWorkerId }) => {
    sendCalls += 1;

    if (sendCalls === 1) {
      try {
        await sendDelivery({
          deliveryId: claimedId,
          workerId: claimedWorkerId,
          httpPost: successfulHttpPost,
          completeDeliveryFn: async () => {
            throw persistenceCause;
          },
        });
      } catch (error) {
        firstError = error;
        stateAfterPersistenceError = await pool.query(
          `SELECT status, response_status, last_error, dead_at, locked_by
           FROM deliveries
           WHERE id = $1`,
          [deliveryId],
        );
        throw error;
      }
    }

    const result = await sendDelivery({
      deliveryId: claimedId,
      workerId: claimedWorkerId,
      httpPost: successfulHttpPost,
    });
    stopDeliverySender();
    return result;
  };

  senderPromise = runDeliverySender({
    batchSize: 1,
    leaseSeconds: 1,
    pollIntervalMs: 25,
    sendDeliveryFn: sendWithPersistenceFailure,
  });

  const timeout = new Promise((_, reject) => {
    timeoutHandle = setTimeout(
      () => reject(new Error("delivery recovery test timed out")),
      8_000,
    );
  });

  await Promise.race([senderPromise, timeout]);

  assert.equal(
    firstError?.code,
    "DELIVERY_PERSISTENCE_ERROR",
    "completion persistence failures receive a dedicated code",
  );
  assert.equal(
    firstError?.cause,
    persistenceCause,
    "the original PostgreSQL error is preserved as cause",
  );
  assert.equal(
    stateAfterPersistenceError?.rows[0]?.status,
    "processing",
    "persistence failure leaves the delivery processing for lease recovery",
  );
  assert.equal(
    stateAfterPersistenceError?.rows[0]?.response_status,
    null,
    "persistence failure does not write a response status",
  );
  assert.equal(
    stateAfterPersistenceError?.rows[0]?.dead_at,
    null,
    "persistence failure does not dead-letter the delivery",
  );

  const finalState = await pool.query(
    `SELECT status, attempt_count, response_status, response_body,
            last_error, failure_code, dead_at, locked_by, locked_until
     FROM deliveries
     WHERE id = $1`,
    [deliveryId],
  );
  const delivery = finalState.rows[0];

  assert.equal(sendCalls, 2, "the delivery is recovered after lease expiry");
  assert.equal(delivery.status, "succeeded", "recovered delivery succeeds");
  assert.equal(delivery.attempt_count, 2, "recovery increments the attempt count");
  assert.equal(delivery.response_status, 200, "recovery persists the HTTP response");
  assert.equal(delivery.response_body, "accepted");
  assert.equal(delivery.dead_at, null, "recovered delivery is not dead-lettered");
  assert.equal(delivery.locked_by, null, "successful recovery clears the lease");
  console.log("PASS: successful webhook survives completion persistence failure and lease recovery");
} catch (error) {
  console.error("Delivery persistence regression test failed:", error.message);
  process.exitCode = 1;
  stopDeliverySender();
  await senderPromise?.catch(() => {});
} finally {
  clearTimeout(timeoutHandle);
  try {
    await pool.query("DELETE FROM deliveries WHERE id = $1", [deliveryId]);
    await pool.query("DELETE FROM endpoints WHERE id = $1", [endpointId]);
    await pool.query("DELETE FROM events WHERE id = $1", [eventId]);
  } catch (error) {
    console.error("Delivery persistence test cleanup failed:", error.message);
    process.exitCode = 1;
  }
  await pool.end();
}
