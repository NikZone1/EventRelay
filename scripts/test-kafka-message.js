
import assert from "node:assert/strict";
import {
  parseEventMessage,
  processDeliveryMessage,
} from "../services/kafkaMessage.js";

const validMessage = {
  messageVersion: 1,
  eventId: "550e8400-e29b-41d4-a716-446655440000",
  tenantId: "550e8400-e29b-41d4-a716-446655440001",
};

const topic = "eventrelay.events";
const partition = 0;

function createMessage(value) {
  return {
    offset: "10",
    key: Buffer.from(validMessage.tenantId),
    value: Buffer.from(value),
  };
}

// 1. Valid message parsing
const parsed = parseEventMessage(
  Buffer.from(JSON.stringify(validMessage))
);

assert.deepEqual(parsed, validMessage);
console.log("PASS: Valid Kafka message");

// 2. Invalid JSON
assert.throws(
  () => parseEventMessage(Buffer.from("{invalid-json")),
  { code: "INVALID_JSON" }
);
console.log("PASS: Invalid JSON rejected");

// 3. Missing fields
assert.throws(
  () => parseEventMessage(Buffer.from("{}")),
  { code: "INVALID_EVENT_MESSAGE" }
);
console.log("PASS: Missing fields rejected");

// 4. Unsupported version
assert.throws(
  () => parseEventMessage(
    Buffer.from(
      JSON.stringify({
        ...validMessage,
        messageVersion: 2,
      })
    )
  ),
  { code: "INVALID_EVENT_MESSAGE" }
);
console.log("PASS: Unsupported version rejected");

// 5. Invalid event ID type
assert.throws(
  () => parseEventMessage(
    Buffer.from(
      JSON.stringify({
        ...validMessage,
        eventId: 123,
      })
    )
  ),
  { code: "INVALID_EVENT_MESSAGE" }
);
console.log("PASS: Invalid event ID type rejected");

// 6. Invalid UUID
assert.throws(
  () => parseEventMessage(
    Buffer.from(
      JSON.stringify({
        ...validMessage,
        eventId: "not-a-uuid",
      })
    )
  ),
  { code: "INVALID_UUID" }
);
console.log("PASS: Invalid UUID rejected");

// 7. Array payload
assert.throws(
  () => parseEventMessage(
    Buffer.from(JSON.stringify([validMessage]))
  ),
  { code: "INVALID_EVENT_MESSAGE" }
);
console.log("PASS: Array payload rejected");

// 8. Successful processing: database before offset commit
{
  const calls = [];

  const result = await processDeliveryMessage({
    topic,
    partition,
    message: createMessage(JSON.stringify(validMessage)),

    createDeliveries: async () => {
      calls.push("database");
      return { created: 2 };
    },

    publishDeadLetter: async () => {
      calls.push("dlq");
    },

    commitOffset: async () => {
      calls.push("commit");
    },
  });

  assert.deepEqual(calls, ["database", "commit"]);
  assert.equal(result.status, "processed");

  console.log("PASS: Database processing precedes offset commit");
}

// 9. Invalid JSON: DLT before commit
{
  const calls = [];

  const result = await processDeliveryMessage({
    topic,
    partition,
    message: createMessage("{invalid-json"),

    createDeliveries: async () => {
      throw new Error("Should not be called");
    },

    publishDeadLetter: async () => {
      calls.push("dlq");
    },

    commitOffset: async () => {
      calls.push("commit");
    },
  });

  assert.deepEqual(calls, ["dlq", "commit"]);
  assert.equal(result.status, "dead_lettered");

  console.log("PASS: Invalid message quarantined before commit");
}

// 10. Missing event: DLT before commit
{
  const calls = [];

  const result = await processDeliveryMessage({
    topic,
    partition,
    message: createMessage(JSON.stringify(validMessage)),

    createDeliveries: async () => {
      const error = new Error("Event not found");
      error.code = "EVENT_NOT_FOUND";
      throw error;
    },

    publishDeadLetter: async () => {
      calls.push("dlq");
    },

    commitOffset: async () => {
      calls.push("commit");
    },
  });

  assert.deepEqual(calls, ["dlq", "commit"]);
  assert.equal(result.status, "dead_lettered");

  console.log("PASS: Missing event quarantined before commit");
}

// 11. Database failure: no commit
{
  let committed = false;

  await assert.rejects(
    processDeliveryMessage({
      topic,
      partition,
      message: createMessage(JSON.stringify(validMessage)),

      createDeliveries: async () => {
        throw new Error("Database unavailable");
      },

      publishDeadLetter: async () => {
        throw new Error("Should not be called");
      },

      commitOffset: async () => {
        committed = true;
      },
    }),
    /Database unavailable/
  );

  assert.equal(committed, false);

  console.log("PASS: Database failure leaves offset uncommitted");
}

// 12. DLT failure: no commit
{
  let committed = false;

  await assert.rejects(
    processDeliveryMessage({
      topic,
      partition,
      message: createMessage("{invalid-json"),

      createDeliveries: async () => {
        throw new Error("Should not be called");
      },

      publishDeadLetter: async () => {
        throw new Error("DLT unavailable");
      },

      commitOffset: async () => {
        committed = true;
      },
    }),
    /DLT unavailable/
  );

  assert.equal(committed, false);

  console.log("PASS: DLT failure leaves offset uncommitted");
}

console.log("\nAll Kafka consumer tests passed.");
