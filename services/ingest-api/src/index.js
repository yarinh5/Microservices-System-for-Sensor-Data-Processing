import express from "express";
import cors from "cors";
import morgan from "morgan";
import amqplib from "amqplib";

const PORT = Number(process.env.PORT || 8081);
const RABBITMQ_URL = process.env.RABBITMQ_URL || "amqp://localhost:5672";
const RAW_QUEUE = "raw_readings";

const app = express();
app.use(cors());
app.use(express.json());
app.use(morgan("dev"));

let amqpConnection = null;
let amqpChannel = null;

async function connectRabbitMQWithRetry() {
	console.log(`[ingest-api] Connecting to RabbitMQ at ${RABBITMQ_URL} ...`);
	const maxDelayMs = 10000;
	let attempt = 0;
	while (!amqpChannel) {
		try {
			amqpConnection = await amqplib.connect(RABBITMQ_URL);
			amqpConnection.on("error", (err) => {
				console.error("[ingest-api] RabbitMQ connection error:", err);
				amqpChannel = null;
			});
			amqpConnection.on("close", () => {
				console.error("[ingest-api] RabbitMQ connection closed");
				amqpChannel = null;
			});
			amqpChannel = await amqpConnection.createChannel();
			await amqpChannel.assertQueue(RAW_QUEUE, { durable: true });
			console.log("[ingest-api] Connected to RabbitMQ and queue asserted");
			break;
		} catch (err) {
			attempt += 1;
			const delay = Math.min(500 * attempt, maxDelayMs);
			console.error(`[ingest-api] RabbitMQ connect failed (attempt ${attempt}):`, err.message);
			console.log(`[ingest-api] Retrying in ${delay}ms ...`);
			await new Promise((r) => setTimeout(r, delay));
		}
	}
}

function validateNumber(value, name) {
	const num = Number(value);
	if (Number.isNaN(num) || !Number.isFinite(num)) {
		throw new Error(`Invalid ${name}`);
	}
	return num;
}

app.get("/health", (_req, res) => {
	res.json({ status: "ok" });
});

app.post("/api/sensors/:sensorId/readings", async (req, res) => {
	try {
		if (!amqpChannel) {
			return res.status(503).json({ error: "Message bus not ready" });
		}
		const sensorId = String(req.params.sensorId);
		const { temperature, speed, latitude, longitude, timestamp } = req.body || {};

		const reading = {
			sensorId,
			temperature: validateNumber(temperature, "temperature"),
			speed: validateNumber(speed, "speed"),
			latitude: validateNumber(latitude, "latitude"),
			longitude: validateNumber(longitude, "longitude"),
			timestamp: timestamp ? new Date(timestamp).toISOString() : new Date().toISOString()
		};

		const sent = amqpChannel.sendToQueue(
			RAW_QUEUE,
			Buffer.from(JSON.stringify(reading)),
			{ persistent: true, contentType: "application/json" }
		);
		if (!sent) {
			return res.status(500).json({ error: "Failed to enqueue message" });
		}
		return res.status(202).json({ status: "accepted", reading });
	} catch (err) {
		return res.status(400).json({ error: err.message });
	}
});

app.listen(PORT, async () => {
	await connectRabbitMQWithRetry();
	console.log(`[ingest-api] Listening on port ${PORT}`);
});


