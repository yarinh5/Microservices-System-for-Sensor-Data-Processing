const Redis = require("ioredis");
const db = require("./db");

const redisUrl = process.env.REDIS_URL || "redis://localhost:6379";
const redis = new Redis(redisUrl);

const PROCESSED_STREAM = "sensor:processed";
const ALERTS_STREAM = "sensor:alerts";
const GROUP = "storage-group";
const CONSUMER = process.env.HOSTNAME || `storage-${Math.random().toString(16).slice(2)}`;

async function ensureGroup(stream, group) {
  try {
    await redis.xgroup("CREATE", stream, group, "$", "MKSTREAM");
    // eslint-disable-next-line no-console
    console.log(`Created group ${group} on ${stream}`);
  } catch (err) {
    const msg = String(err || "");
    if (!msg.includes("BUSYGROUP")) {
      // eslint-disable-next-line no-console
      console.error("xgroup create error:", err);
    }
  }
}

async function startConsumer() {
  await ensureGroup(PROCESSED_STREAM, GROUP);
  await ensureGroup(ALERTS_STREAM, GROUP);
  // eslint-disable-next-line no-console
  console.log("Storage consumer started.");

  // eslint-disable-next-line no-constant-condition
  while (true) {
    try {
      const resp = await redis.xreadgroup(
        "GROUP",
        GROUP,
        CONSUMER,
        "BLOCK",
        5000,
        "COUNT",
        50,
        "STREAMS",
        PROCESSED_STREAM,
        ALERTS_STREAM,
        ">",
        ">"
      );
      if (!resp) continue;
      for (const [stream, messages] of resp) {
        for (const [id, fields] of messages) {
          try {
            const idx = fields.findIndex((k) => k === "data");
            if (idx === -1 || idx === fields.length - 1) {
              await redis.xack(stream, GROUP, id);
              continue;
            }
            const payloadStr = fields[idx + 1];
            const obj = JSON.parse(payloadStr);
            if (stream === PROCESSED_STREAM) {
              await db.insertReading(obj);
            } else if (stream === ALERTS_STREAM) {
              await db.insertAlert(obj);
            }
            await redis.xack(stream, GROUP, id);
          } catch (err) {
            // eslint-disable-next-line no-console
            console.error("Error storing message:", err);
            // Acknowledge to avoid blocking; consider DLQ in prod
            await redis.xack(stream, GROUP, id);
          }
        }
      }
    } catch (err) {
      // eslint-disable-next-line no-console
      console.error("xreadgroup storage error:", err);
      await new Promise((r) => setTimeout(r, 1000));
    }
  }
}

module.exports = { startConsumer };


