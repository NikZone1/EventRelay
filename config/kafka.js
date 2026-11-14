
import { Kafka, logLevel } from "kafkajs";
import { env } from "./env.js";

const kafka = new Kafka({
  clientId: "eventrelay-api",
  brokers: env.kafka.brokers,
  logLevel: logLevel.ERROR,
});

const producer = kafka.producer({
  idempotent: true,
  maxInFlightRequests: 5,
});

let isConnected = false;

export async function connectKafkaProducer() {
  if (isConnected) return;

  await producer.connect();
  isConnected = true;

  console.log("Kafka producer connected");
}

export async function publishMessage({
  topic = env.kafka.topic,
  key,
  value,
}) {
  if (!isConnected) {
    throw new Error("Kafka producer is not connected");
  }

  return producer.send({
    topic,
    acks: -1,
    messages: [
      {
        key,
        value: JSON.stringify(value),
      },
    ],
  });
}

export async function publishDeadLetterMessage({
  sourceTopic,
  partition,
  offset,
  key,
  originalValue,
  errorCode,
  errorMessage,
}) {
  if (!isConnected) {
    throw new Error("Kafka producer is not connected");
  }

  const deadLetterMessage = {
    deadLetterVersion: 1,
    source: {
      topic: sourceTopic,
      partition,
      offset,
    },
    originalKey: key?.toString() ?? null,
    originalValueBase64: originalValue
      ? Buffer.from(originalValue).toString("base64")
      : null,
    error: {
      code: errorCode,
      message: errorMessage,
    },
    failedAt: new Date().toISOString(),
  };

  return producer.send({
    topic: env.kafka.deadLetterTopic,
    acks: -1,
    messages: [
      {
        key: key?.toString() ?? null,
        value: JSON.stringify(deadLetterMessage),
      },
    ],
  });
}

export async function disconnectKafkaProducer() {
  if (!isConnected) return;

  try {
    await producer.disconnect();
  } finally {
    isConnected = false;
  }
}
