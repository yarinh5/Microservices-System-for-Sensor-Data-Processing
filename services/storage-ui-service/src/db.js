const { Pool } = require("pg");

const pool = new Pool({
  host: process.env.PGHOST || "localhost",
  port: Number(process.env.PGPORT || 5432),
  user: process.env.PGUSER || "sensor",
  password: process.env.PGPASSWORD || "sensorpwd",
  database: process.env.PGDATABASE || "sensordb",
  max: 10,
  idleTimeoutMillis: 30000,
});

async function init() {
  await pool.query(`
    CREATE TABLE IF NOT EXISTS readings (
      id BIGSERIAL PRIMARY KEY,
      sensor_id TEXT NOT NULL,
      temperature DOUBLE PRECISION NOT NULL,
      speed DOUBLE PRECISION NOT NULL,
      lat DOUBLE PRECISION NOT NULL,
      lng DOUBLE PRECISION NOT NULL,
      reading_timestamp TIMESTAMPTZ NOT NULL,
      temperature_avg DOUBLE PRECISION,
      created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    );
  `);
  await pool.query(`
    CREATE INDEX IF NOT EXISTS idx_readings_sensor_time
    ON readings (sensor_id, reading_timestamp DESC);
  `);
  await pool.query(`
    CREATE TABLE IF NOT EXISTS alerts (
      id BIGSERIAL PRIMARY KEY,
      sensor_id TEXT NOT NULL,
      alert_type TEXT NOT NULL,
      message TEXT NOT NULL,
      reading_timestamp TIMESTAMPTZ,
      created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    );
  `);
  await pool.query(`
    CREATE INDEX IF NOT EXISTS idx_alerts_sensor_time
    ON alerts (sensor_id, created_at DESC);
  `);
}

async function insertReading(r) {
  await pool.query(
    `
    INSERT INTO readings
      (sensor_id, temperature, speed, lat, lng, reading_timestamp, temperature_avg)
    VALUES ($1, $2, $3, $4, $5, $6, $7)
  `,
    [
      r.sensorId,
      r.temperature,
      r.speed,
      r.location.lat,
      r.location.lng,
      new Date(r.timestamp),
      r.temperatureAvg ?? null,
    ]
  );
}

async function insertAlert(a) {
  await pool.query(
    `
    INSERT INTO alerts
      (sensor_id, alert_type, message, reading_timestamp)
    VALUES ($1, $2, $3, $4)
  `,
    [a.sensorId, a.type, a.message, a.readingTimestamp ? new Date(a.readingTimestamp) : null]
  );
}

async function listReadings(limit = 100) {
  const { rows } = await pool.query(
    `
      SELECT id, sensor_id AS "sensorId", temperature, speed, lat, lng,
             reading_timestamp AS "timestamp", temperature_avg AS "temperatureAvg", created_at AS "createdAt"
      FROM readings
      ORDER BY id DESC
      LIMIT $1
    `,
    [limit]
  );
  return rows;
}

async function listAlerts(limit = 100) {
  const { rows } = await pool.query(
    `
      SELECT id, sensor_id AS "sensorId", alert_type AS "type", message,
             reading_timestamp AS "readingTimestamp", created_at AS "createdAt"
      FROM alerts
      ORDER BY id DESC
      LIMIT $1
    `,
    [limit]
  );
  return rows;
}

async function stats() {
  const [{ rows: r1 }, { rows: r2 }] = await Promise.all([
    pool.query("SELECT COUNT(*)::int AS count FROM readings"),
    pool.query("SELECT COUNT(*)::int AS count FROM alerts"),
  ]);
  return { readings: r1[0].count, alerts: r2[0].count };
}

module.exports = { init, insertReading, insertAlert, listReadings, listAlerts, stats, pool };


