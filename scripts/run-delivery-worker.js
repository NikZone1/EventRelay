
import { runDeliveryWorker, stopDeliveryWorker } from "../workers/delivery.js";
import { validateRuntimeConfig } from "../config/env.js";

let shuttingDown = false;

async function shutdown(signal) {
  if (shuttingDown) return;
  shuttingDown = true;

  console.log(`Received ${signal}. Shutting down delivery worker...`);

  try {
    await stopDeliveryWorker();
    process.exitCode = 0;
  } catch (error) {
    console.error("Delivery worker shutdown failed:", error.message);
    process.exitCode = 1;
  }
}

process.once("SIGINT", () => void shutdown("SIGINT"));
process.once("SIGTERM", () => void shutdown("SIGTERM"));

let configurationValid = true;

try {
  validateRuntimeConfig();
} catch (error) {
  console.error("Delivery worker configuration invalid:", error.message);
  process.exitCode = 1;
  configurationValid = false;
}

if (configurationValid) {
  runDeliveryWorker().catch(async (error) => {
    console.error("Delivery worker failed:", error);
    await shutdown("startup failure");
    process.exitCode = 1;
  });
}
