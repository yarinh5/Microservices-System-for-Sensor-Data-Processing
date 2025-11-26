const Redis = require("ioredis");

const redisUrl = process.env.REDIS_URL || "redis://localhost:6379";
const redis = new Redis(redisUrl);

const INGEST_STREAM = "sensor:ingest";
const PROCESSED_STREAM = "sensor:processed";
const ALERTS_STREAM = "sensor:alerts";
const GROUP = "processor-group";
const CONSUMER = process.env.HOSTNAME || `processor-${Math.random().toString(16).slice(2)}`;

const TEMP_ALERT_THRESHOLD = Number(process.env.TEMP_ALERT_THRESHOLD || 70);
const SPEED_ALERT_THRESHOLD = Number(process.env.SPEED_ALERT_THRESHOLD || 150);
const GEOFENCE = {
  latMin: Number(process.env.GEOFENCE_LAT_MIN || 31),
  latMax: Number(process.env.GEOFENCE_LAT_MAX || 33),
  lngMin: Number(process.env.GEOFENCE_LNG_MIN || 34),
  lngMax: Number(process.env.GEOFENCE_LNG_MAX || 36),
};

const movingTempHistoryBySensor = new Map(); // sensorId -> number[]
const MOVING_AVG_WINDOW = 5;

async function ensureStreamGroup(stream, group) {
  try {
    // MKSTREAM ensures stream exists even if empty
    await redis.xgroup("CREATE", stream, group, "$", "MKSTREAM");
    // eslint-disable-next-line no-console
    console.log(`Created group ${group} on ${stream}`);
  } catch (err) {
    const msg = String(err || "");
    if (msg.includes("BUSYGROUP")) {
      // already exists
      return;
    }
    // eslint-disable-next-line no-console
    console.error("xgroup create error:", err);
  }
}

function computeMovingAverage(sensorId, temperature) {
  const arr = movingTempHistoryBySensor.get(sensorId) || [];
  arr.push(temperature);
  while (arr.length > MOVING_AVG_WINDOW) {
    arr.shift();
  }
  movingTempHistoryBySensor.set(sensorId, arr);
  const sum = arr.reduce((acc, v) => acc + v, 0);
  return Number((sum / arr.length).toFixed(2));
}

function detectAlerts(reading, temperatureAvg) {
  const alerts = [];
  if (reading.temperature >= TEMP_ALERT_THRESHOLD) {
    alerts.push({
      type: "HIGH_TEMP",
      message: `Temperature ${reading.temperature}°C >= ${TEMP_ALERT_THRESHOLD}`,
    });
  }
  if (reading.speed >= SPEED_ALERT_THRESHOLD) {
    alerts.push({
      type: "HIGH_SPEED",
      message: `Speed ${reading.speed} >= ${SPEED_ALERT_THRESHOLD}`,
    });
  }
  const { lat, lng } = reading.location || {};
  if (
    typeof lat === "number" &&
    typeof lng === "number" &&
    (lat < GEOFENCE.latMin || lat > GEOFENCE.latMax || lng < GEOFENCE.lngMin || lng > GEOFENCE.lngMax)
  ) {
    alerts.push({
      type: "GEOFENCE_BREACH",
      message: `Location ${lat.toFixed(5)}, ${lng.toFixed(5)} outside geofence`,
    });
  }
  // Example: sudden spike detection using average
  if (Math.abs(reading.temperature - temperatureAvg) > 15) {
    alerts.push({
      type: "TEMP_SPIKE",
      message: `Temperature spike vs avg: ${reading.temperature} vs ${temperatureAvg}`,
    });
  }
  return alerts;
}

async function processEntry(entryId, fields) {
  // fields is like ["data", "...json..."]
  const idx = fields.findIndex((k) => k === "data");
  if (idx === -1 || idx === fields.length - 1) return;
  const payloadStr = fields[idx + 1];
  let reading;
  try {
    reading = JSON.parse(payloadStr);
  } catch {
    return;
  }
  const temperatureAvg = computeMovingAverage(reading.sensorId, reading.temperature);
  const processed = {
    ...reading,
    temperatureAvg,
    processedAt: new Date().toISOString(),
  };
  // Publish processed
  await redis.xadd(PROCESSED_STREAM, "*", "data", JSON.stringify(processed));
  // Alerts
  const alerts = detectAlerts(reading, temperatureAvg);
  if (alerts.length > 0) {
    const pipeline = redis.pipeline();
    for (const alert of alerts) {
      const alertEvent = {
        sensorId: reading.sensorId,
        type: alert.type,
        message: alert.message,
        readingTimestamp: reading.timestamp,
        createdAt: new Date().toISOString(),
      };
      pipeline.xadd(ALERTS_STREAM, "*", "data", JSON.stringify(alertEvent));
    }
    await pipeline.exec();
  }
}

async function startProcessing() {
  await ensureStreamGroup(INGEST_STREAM, GROUP);
  // eslint-disable-next-line no-console
  console.log("Processing service started.");

  // Main loop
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
        20,
        "STREAMS",
        INGEST_STREAM,
        ">"
      );
      if (!resp) {
        continue;
      }
      // resp = [[stream, [[id, [fields...]], ...]]]
      for (const [, messages] of resp) {
        for (const [id, fields] of messages) {
          try {
            await processEntry(id, fields);
            await redis.xack(INGEST_STREAM, GROUP, id);
          } catch (err) {
            // eslint-disable-next-line no-console
            console.error("Error processing entry", id, err);
            // Acknowledge to avoid blocking; in production use DLQ/retry
            await redis.xack(INGEST_STREAM, GROUP, id);
          }
        }
      }
    } catch (err) {
      // eslint-disable-next-line no-console
      console.error("xreadgroup error:", err);
      await new Promise((r) => setTimeout(r, 1000));
    }
  }
}

module.exports = { startProcessing };


