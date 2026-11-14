
import { Kafka, logLevel } from "kafkajs";
import { env } from "../config/env.js";
import { pool } from "../config/db.js";
import {
  connectKafkaProducer,
  disconnectKafkaProducer,
  publishDeadLetterMessage,
} from "../config/kafka.js";
import { createDeliveriesForEvent } from "../services/delivery.js";
import { processDeliveryMessage } from "../services/kafkaMessage.js";

const kafka = new Kafka({
  clientId: "eventrelay-delivery-worker",
  brokers: env.kafka.brokers,
  logLevel: logLevel.ERROR,
});

const consumer = kafka.consumer({
  groupId: "eventrelay-delivery-workers-v2",
});

let connected = false;
let producerConnected = false;
let stopping = false;

async function commitMessageOffset({ topic, partition, offset }) {
  await consumer.commitOffsets([
    {
      topic,
      partition,
      offset: (BigInt(offset) + 1n).toString(),
    },
  ]);
}

export async function runDeliveryWorker() {
  if (connected || producerConnected) {
    throw new Error("Delivery worker is already running");
  }

  stopping = false;

  try {
    await connectKafkaProducer();
    producerConnected = true;

    await consumer.connect();
    connected = true;

    await consumer.subscribe({
      topic: env.kafka.topic,
      fromBeginning: false,
    });

    console.log("Delivery worker subscribed to", env.kafka.topic);

    await consumer.run({
      autoCommit: false,

      eachMessage: async ({ topic, partition, message }) => {
        if (stopping) return;

        const result = await processDeliveryMessage({
          topic,
          partition,
          message,

          createDeliveries: createDeliveriesForEvent,

          publishDeadLetter: publishDeadLetterMessage,

          commitOffset: commitMessageOffset,
        });

        console.log("Kafka message processed:", result);
      },
    });
  } catch (error) {
    if (connected) {
      await consumer.disconnect().catch(() => {});
      connected = false;
    }

    if (producerConnected) {
      await disconnectKafkaProducer().catch(() => {});
      producerConnected = false;
    }

    throw error;
  }
}

export async function stopDeliveryWorker() {
  stopping = true;

  if (connected) {
    await consumer.stop();
    await consumer.disconnect();
    connected = false;
  }

  if (producerConnected) {
    await disconnectKafkaProducer();
    producerConnected = false;
  }

  await pool.end();

  console.log("Delivery worker stopped");
}
