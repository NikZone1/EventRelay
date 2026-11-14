import express from "express";
import { pathToFileURL } from "node:url";
import apiRoutes from "./routes/index.js";
import { env, validateRuntimeConfig } from "./config/env.js";
import { pool } from "./config/db.js";

const app = express();

app.use(express.json({ limit: "256kb" }));


// Health check
app.get("/api/eventRelay/health", (req, res) => {
  res.status(200).json({
    status: "ok",
    service: "EventRelay",
  });
});

// Main API routes
app.use("/api/eventRelay", apiRoutes);



app.use((err, req, res, next) => {
  if (err.type === "entity.too.large") {
    return res.status(413).json({
      error: "Payload too large",
      message: "Request body must not exceed 256 KB.",
    });
  }

  if (err instanceof SyntaxError && err.status === 400 && "body" in err) {
    return res.status(400).json({
      error: "Invalid JSON",
      message: "Request body must contain valid JSON.",
    });
  }

  next(err);
});

export default app;

let server = null;
let shuttingDown = false;

function startServer() {
  if (server) return server;

  validateRuntimeConfig();
  server = app.listen(env.port, () => {
    console.log(`EventRelay running on port ${env.port}`);
  });

  process.once("SIGINT", () => void shutdown("SIGINT"));
  process.once("SIGTERM", () => void shutdown("SIGTERM"));

  return server;
}

async function shutdown(signal) {
  if (shuttingDown) return;
  shuttingDown = true;

  console.log(`Received ${signal}. Shutting down API server...`);

  if (server?.listening) {
    const closeServer = new Promise((resolve, reject) => {
      server.close((error) => {
        if (error) reject(error);
        else resolve();
      });
    });
    const timeout = new Promise((_, reject) => {
      setTimeout(
        () => reject(new Error("API server shutdown timed out")),
        10_000,
      ).unref();
    });

    try {
      await Promise.race([closeServer, timeout]);
    } catch (error) {
      console.error("API server listener shutdown failed:", error.message);
      process.exitCode = 1;
    }
  }

  try {
    await pool.end();
  } catch (error) {
    console.error("PostgreSQL pool shutdown failed:", error.message);
    process.exitCode = 1;
  }
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  startServer();
}

export { server, shutdown, startServer };
