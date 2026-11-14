
import "dotenv/config";

const kafkaTopic = process.env.KAFKA_TOPIC || "eventrelay.events";

export const env = {
  port: Number(process.env.PORT) || 3000,

  db: {
    host: process.env.DB_HOST || "localhost",
    port: Number(process.env.DB_PORT) || 5432,
    name: process.env.DB_NAME || "eventrelay",
    user: process.env.DB_USER || "postgres",
    password: process.env.DB_PASSWORD,
  },

  kafka: {
    brokers: (process.env.KAFKA_BROKERS || "localhost:9092")
      .split(",")
      .map((broker) => broker.trim()),
    topic: kafkaTopic,
    deadLetterTopic:
      process.env.KAFKA_DLQ_TOPIC || `${kafkaTopic}.dlq`,
  },

  webhookEncryptionKey: process.env.WEBHOOK_ENCRYPTION_KEY,
};

export function validateRuntimeConfig() {
  if (!env.kafka.brokers.length || env.kafka.brokers.some((broker) => !broker)) {
    throw new Error("KAFKA_BROKERS must contain at least one broker");
  }

  if (!env.kafka.topic || !env.kafka.deadLetterTopic) {
    throw new Error("KAFKA_TOPIC and KAFKA_DLQ_TOPIC are required");
  }

  if (!env.webhookEncryptionKey) {
    throw new Error("WEBHOOK_ENCRYPTION_KEY is required");
  }

  const encodedKey = env.webhookEncryptionKey.trim();
  if (
    encodedKey.length % 4 !== 0 ||
    !/^[A-Za-z0-9+/]*={0,2}$/.test(encodedKey)
  ) {
    throw new Error("WEBHOOK_ENCRYPTION_KEY must be valid base64");
  }

  const key = Buffer.from(encodedKey, "base64");

  if (key.length !== 32) {
    throw new Error("WEBHOOK_ENCRYPTION_KEY must decode to exactly 32 bytes");
  }
}
