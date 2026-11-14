
import { randomUUID } from "node:crypto";
import {
  claimOutboxEvents,
  markOutboxPublished,
  releaseOutboxClaim,
} from "../models/outbox.js";
import { publishMessage as defaultPublishMessage } from "../config/kafka.js";

export const OUTBOX_RETRY_INITIAL_DELAY_MS = 5_000;
export const OUTBOX_RETRY_MAX_DELAY_MS = 15 * 60 * 1_000;

export function calculateOutboxRetryDelayMs(attempts, random = Math.random) {
  if (!Number.isSafeInteger(attempts) || attempts < 1) {
    throw new Error("attempts must be a positive safe integer");
  }

  if (typeof random !== "function") {
    throw new Error("random must be a function");
  }

  const randomValue = random();
  if (!(randomValue >= 0 && randomValue < 1)) {
    throw new Error("random must return a value between 0 and 1");
  }

  const exponentialCap = Math.min(
    OUTBOX_RETRY_MAX_DELAY_MS,
    OUTBOX_RETRY_INITIAL_DELAY_MS * 2 ** (attempts - 1),
  );

  return Math.floor(randomValue * exponentialCap);
}

export async function publishOutboxBatch(
  db,
  {
    batchSize = 10,
    leaseSeconds = 30,
    publish = defaultPublishMessage,
    random = Math.random,
  } = {}
) {
  const publisherId = `publisher-${randomUUID()}`;

  const records = await claimOutboxEvents(db, {
    publisherId,
    batchSize,
    leaseSeconds,
  });

  let published = 0;
  let failed = 0;
  let claimLost = 0;

  for (const record of records) {
    try {
      await publish({
        key: record.tenant_id,
        value: {
          messageVersion: 1,
          eventId: record.event_id,
          tenantId: record.tenant_id,
        },
      });

      const marked = await markOutboxPublished(db, {
        outboxId: record.outbox_id,
        publisherId,
      });

      if (!marked) {
        claimLost += 1;
        console.error(
          `Kafka accepted event ${record.event_id}, but the outbox claim was lost before marking it published. It may be published again.`
        );
        continue;
      }

      published += 1;
    } catch (error) {
      failed += 1;

      try {
        await releaseOutboxClaim(db, {
          outboxId: record.outbox_id,
          publisherId,
          error: error.message,
          retryDelayMs: calculateOutboxRetryDelayMs(record.attempts, random),
        });
      } catch (releaseError) {
        console.error(
          `Failed to release outbox record ${record.outbox_id}:`,
          releaseError.message
        );
      }

      console.error(
        `Failed to publish outbox record ${record.outbox_id}:`,
        error.message
      );
    }
  }

  return {
    claimed: records.length,
    published,
    failed,
    claimLost,
  };
}
