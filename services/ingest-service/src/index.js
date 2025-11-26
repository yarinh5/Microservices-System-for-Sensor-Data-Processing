const express = require("express");
const cors = require("cors");
const redis = require("./redis");

const app = express();
app.use(express.json({ limit: "1mb" }));
app.use(cors());

const port = Number(process.env.PORT || 3001);
const INGEST_STREAM = "sensor:ingest";

app.get("/health", async (req, res) => {
  try {
    await redis.ping();
    res.json({ status: "ok" });
  } catch (err) {
    res.status(500).json({ status: "error", error: String(err) });
  }
});

function validateReading(payload) {
  const errors = [];
  if (!payload || typeof payload !== "object") {
    errors.push("Body must be a JSON object.");
    return errors;
  }
  if (!payload.sensorId || typeof payload.sensorId !== "string") {
    errors.push("sensorId is required and must be a string.");
  }
  const t = payload.temperature;
  if (typeof t !== "number" || Number.isNaN(t) || t < -50 || t > 150) {
    errors.push("temperature must be a number in [-50, 150].");
  }
  const s = payload.speed;
  if (typeof s !== "number" || Number.isNaN(s) || s < 0 || s > 300) {
    errors.push("speed must be a number in [0, 300].");
  }
  const loc = payload.location;
  if (
    !loc ||
    typeof loc !== "object" ||
    typeof loc.lat !== "number" ||
    typeof loc.lng !== "number" ||
    loc.lat < -90 ||
    loc.lat > 90 ||
    loc.lng < -180 ||
    loc.lng > 180
  ) {
    errors.push("location must be an object with valid lat/lng.");
  }
  if (payload.timestamp != null) {
    const ts = new Date(payload.timestamp).getTime();
    if (!Number.isFinite(ts)) {
      errors.push("timestamp must be ISO string or milliseconds since epoch.");
    }
  }
  return errors;
}

app.post("/api/readings", async (req, res) => {
  const payload = req.body;
  const errors = validateReading(payload);
  if (errors.length > 0) {
    return res.status(400).json({ ok: false, errors });
  }
  const reading = {
    sensorId: payload.sensorId,
    temperature: payload.temperature,
    speed: payload.speed,
    location: payload.location,
    timestamp:
      payload.timestamp != null ? new Date(payload.timestamp).toISOString() : new Date().toISOString(),
  };
  try {
    await redis.xadd(INGEST_STREAM, "*", "data", JSON.stringify(reading));
    res.status(202).json({ ok: true, enqueued: true });
  } catch (err) {
    res.status(500).json({ ok: false, error: String(err) });
  }
});

app.post("/api/generate", async (req, res) => {
  const sensors = Number(req.body?.sensors ?? 3);
  const count = Number(req.body?.count ?? 50);
  const latBase = Number(req.body?.latBase ?? 32.07);
  const lngBase = Number(req.body?.lngBase ?? 34.79);
  const jitter = Number(req.body?.jitter ?? 0.01);
  const now = Date.now();

  if (!Number.isFinite(sensors) || sensors < 1 || sensors > 1000) {
    return res.status(400).json({ ok: false, error: "sensors must be 1..1000" });
  }
  if (!Number.isFinite(count) || count < 1 || count > 100000) {
    return res.status(400).json({ ok: false, error: "count must be 1..100000" });
  }

  const toAdd = [];
  for (let i = 0; i < count; i += 1) {
    const sensorId = `sensor-${(i % sensors) + 1}`;
    const temperature = 15 + Math.random() * 30 + Math.sin(i / 10) * 5;
    const speed = Math.max(0, 60 + Math.sin(i / 7) * 10 + Math.random() * 5);
    const location = {
      lat: latBase + (Math.random() - 0.5) * jitter,
      lng: lngBase + (Math.random() - 0.5) * jitter,
    };
    const reading = {
      sensorId,
      temperature: Number(temperature.toFixed(2)),
      speed: Number(speed.toFixed(2)),
      location,
      timestamp: new Date(now + i * 1000).toISOString(),
    };
    toAdd.push(["data", JSON.stringify(reading)]);
  }
  try {
    // Batch XADD (pipeline)
    const pipeline = redis.pipeline();
    for (const fields of toAdd) {
      pipeline.xadd(INGEST_STREAM, "*", ...fields);
    }
    await pipeline.exec();
    res.json({ ok: true, enqueued: toAdd.length });
  } catch (err) {
    res.status(500).json({ ok: false, error: String(err) });
  }
});

app.listen(port, () => {
  // eslint-disable-next-line no-console
  console.log(`Ingest service listening on :${port}`);
});


