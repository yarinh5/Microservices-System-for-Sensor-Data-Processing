const path = require("path");
const express = require("express");
const db = require("./db");
const { startConsumer } = require("./consumer");

const port = Number(process.env.PORT || 3003);

async function main() {
  await db.init();
  startConsumer().catch((err) => {
    // eslint-disable-next-line no-console
    console.error("Consumer failed:", err);
    process.exit(1);
  });

  const app = express();
  app.use(express.json());

  app.get("/api/health", async (req, res) => {
    try {
      const s = await db.stats();
      res.json({ status: "ok", stats: s });
    } catch (err) {
      res.status(500).json({ status: "error", error: String(err) });
    }
  });

  app.get("/api/readings", async (req, res) => {
    const limit = Math.min(500, Math.max(1, Number(req.query.limit || 100)));
    try {
      const data = await db.listReadings(limit);
      res.json({ data });
    } catch (err) {
      res.status(500).json({ error: String(err) });
    }
  });

  app.get("/api/alerts", async (req, res) => {
    const limit = Math.min(500, Math.max(1, Number(req.query.limit || 100)));
    try {
      const data = await db.listAlerts(limit);
      res.json({ data });
    } catch (err) {
      res.status(500).json({ error: String(err) });
    }
  });

  app.get("/api/stats", async (req, res) => {
    try {
      const s = await db.stats();
      res.json(s);
    } catch (err) {
      res.status(500).json({ error: String(err) });
    }
  });

  app.use(express.static(path.join(__dirname, "..", "public")));

  app.listen(port, () => {
    // eslint-disable-next-line no-console
    console.log(`Storage+UI service listening on :${port}`);
  });
}

main().catch((err) => {
  // eslint-disable-next-line no-console
  console.error("Startup error:", err);
  process.exit(1);
});


