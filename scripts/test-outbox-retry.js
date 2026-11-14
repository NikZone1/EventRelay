import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { pool } from "../config/db.js";
import { claimOutboxEvents, markOutboxPublished } from "../models/outbox.js";
import {
  calculateOutboxRetryDelayMs,
  OUTBOX_RETRY_INITIAL_DELAY_MS,
  OUTBOX_RETRY_MAX_DELAY_MS,
  publishOutboxBatch,
} from "../services/outbox.js";

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const publisherId = `outbox-retry-test-${randomUUID()}`;
const recoveryPublisherId = `outbox-recovery-test-${randomUUID()}`;
const eventId = randomUUID();
let outboxId;
let tenantId;

async function createTestOutboxRecord() {
  const tenant = await pool.query("SELECT id FROM tenants LIMIT 1");
  if (tenant.rowCount !== 1) {
    throw new Error("A tenant is required for the outbox retry test");
  }

  tenantId = tenant.rows[0].id;
  await pool.query(
    `INSERT INTO events
       (id, tenant_id, idempotency_key, event_type, payload, request_hash)
     VALUES ($1, $2, $3, 'outbox.retry.test', '{}'::jsonb, $4)`,
    [eventId, tenantId, `outbox-retry-${eventId}`, eventId.replaceAll("-", "")],
  );

  const result = await pool.query(
    `INSERT INTO outbox_events (event_id, next_attempt_at)
     VALUES ($1, NULL)
     RETURNING id`,
    [eventId],
  );
  outboxId = result.rows[0].id;
}

async function readOutbox() {
  const result = await pool.query(
    `SELECT published_at, attempts, locked_by, locked_until,
            next_attempt_at, last_error,
            next_attempt_at > NOW() AS scheduled_in_future
     FROM outbox_events
     WHERE id = $1`,
    [outboxId],
  );
  return result.rows[0];
}

try {
  assert.equal(
    calculateOutboxRetryDelayMs(1, () => 0),
    0,
    "full jitter can select the lower bound",
  );
  assert.equal(
    calculateOutboxRetryDelayMs(1, () => 0.999999),
    OUTBOX_RETRY_INITIAL_DELAY_MS - 1,
    "first retry cap is five seconds",
  );
  assert.equal(
    calculateOutboxRetryDelayMs(20, () => 0.999999),
    OUTBOX_RETRY_MAX_DELAY_MS - 1,
    "retry cap is fifteen minutes",
  );
  console.log("PASS: outbox backoff uses full jitter and the configured bounds");

  await createTestOutboxRecord();

  const claimed = await claimOutboxEvents(pool, {
    publisherId,
    batchSize: 1,
    leaseSeconds: 30,
  });
  assert.equal(claimed.length, 1, "a NULL schedule is immediately due");

  const failed = await publishOutboxBatch(pool, {
    batchSize: 1,
    leaseSeconds: 30,
    publish: async () => {
      throw new Error("Kafka unavailable");
    },
    random: () => 0.5,
  });
  assert.equal(failed.failed, 0, "the test record is already leased");

  await pool.query(
    `UPDATE outbox_events
     SET locked_by = NULL, locked_until = NULL
     WHERE id = $1`,
    [outboxId],
  );

  const failedPublish = await publishOutboxBatch(pool, {
    batchSize: 1,
    leaseSeconds: 30,
    publish: async () => {
      throw new Error("Kafka unavailable");
    },
    random: () => 0.5,
  });
  assert.equal(failedPublish.failed, 1, "failed Kafka publication is counted");
  let state = await readOutbox();
  assert.equal(state.published_at, null, "failed publication stays unpublished");
  assert.equal(state.locked_by, null, "failed publication releases its lease");
  assert.equal(state.scheduled_in_future, true, "failed publication is rescheduled");
  console.log("PASS: failed publishing is retained and scheduled for retry");

  const tooEarly = await claimOutboxEvents(pool, {
    publisherId,
    batchSize: 1,
    leaseSeconds: 30,
  });
  assert.equal(tooEarly.length, 0, "future retry is not claimed early");

  await pool.query(
    `UPDATE outbox_events SET next_attempt_at = NOW() - INTERVAL '1 second' WHERE id = $1`,
    [outboxId],
  );
  const due = await claimOutboxEvents(pool, {
    publisherId,
    batchSize: 1,
    leaseSeconds: 1,
  });
  assert.equal(due.length, 1, "due retry is claimable");
  await sleep(1_200);
  const recovered = await claimOutboxEvents(pool, {
    publisherId: recoveryPublisherId,
    batchSize: 1,
    leaseSeconds: 30,
  });
  assert.equal(recovered.length, 1, "expired lease is recoverable");
  console.log("PASS: due filtering and lease recovery are preserved");

  await pool.query(
    `UPDATE outbox_events SET locked_by = NULL, locked_until = NULL,
            next_attempt_at = NOW() - INTERVAL '1 second'
     WHERE id = $1`,
    [outboxId],
  );
  const markFailingDb = {
    query(text, params) {
      if (text.includes("SET published_at = NOW()")) {
        return Promise.reject(new Error("PostgreSQL mark failure"));
      }
      return pool.query(text, params);
    },
  };
  const duplicateWindow = await publishOutboxBatch(markFailingDb, {
    batchSize: 1,
    leaseSeconds: 30,
    publish: async () => ({ acknowledged: true }),
    random: () => 0,
  });
  assert.equal(duplicateWindow.published, 0, "mark failure cannot report published");
  assert.equal(duplicateWindow.failed, 1, "mark failure is retried");
  state = await readOutbox();
  assert.equal(state.published_at, null, "mark failure leaves the event unpublished");
  assert.equal(state.scheduled_in_future, false, "zero-jitter retry is immediately due");
  assert.match(state.last_error, /PostgreSQL mark failure/);
  console.log("PASS: Kafka acknowledgement followed by mark failure remains at-least-once");
} catch (error) {
  console.error("Outbox retry tests failed:", error.message);
  process.exitCode = 1;
} finally {
  try {
    if (outboxId) {
      await pool.query("DELETE FROM outbox_events WHERE id = $1", [outboxId]);
    }
    await pool.query("DELETE FROM events WHERE id = $1", [eventId]);
  } catch (error) {
    console.error("Outbox retry test cleanup failed:", error.message);
    process.exitCode = 1;
  }
  await pool.end();
}
