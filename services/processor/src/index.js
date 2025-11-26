import amqplib from "amqplib";

const RABBITMQ_URL = process.env.RABBITMQ_URL || "amqp://localhost:5672";
const RAW_QUEUE = "raw_readings";
const PROCESSED_QUEUE = "processed_readings";
const MOVING_AVG_WINDOW = 5;

let amqpConnection = null;
let channel = null;

async function connectRabbitMQWithRetry() {
	console.log(`[processor] Connecting to RabbitMQ at ${RABBITMQ_URL} ...`);
	const maxDelayMs = 10000;
	let attempt = 0;
	while (!channel) {
		try {
			amqpConnection = await amqplib.connect(RABBITMQ_URL);
			amqpConnection.on("error", (err) => {
				console.error("[processor] RabbitMQ connection error:", err);
				channel = null;
			});
			amqpConnection.on("close", () => {
				console.error("[processor] RabbitMQ connection closed");
				channel = null;
			});
			channel = await amqpConnection.createChannel();
			await channel.assertQueue(RAW_QUEUE, { durable: true });
			await channel.assertQueue(PROCESSED_QUEUE, { durable: true });
			console.log("[processor] Connected and queues asserted");
			break;
		} catch (err) {
			attempt += 1;
			const delay = Math.min(500 * attempt, maxDelayMs);
			console.error(`[processor] RabbitMQ connect failed (attempt ${attempt}):`, err.message);
			console.log(`[processor] Retrying in ${delay}ms ...`);
			await new Promise((r) => setTimeout(r, delay));
		}
	}
}

const tempWindowsBySensor = new Map(); // sensorId -> number[]

function updateMovingAverage(sensorId, temperature) {
	const arr = tempWindowsBySensor.get(sensorId) || [];
	arr.push(temperature);
	while (arr.length > MOVING_AVG_WINDOW) {
		arr.shift();
	}
	tempWindowsBySensor.set(sensorId, arr);
	const sum = arr.reduce((a, b) => a + b, 0);
	return sum / arr.length;
}

function processReading(reading) {
	const { sensorId, temperature, speed, latitude, longitude, timestamp } = reading;
	const avgTemperature = updateMovingAverage(sensorId, Number(temperature));
	const overheat = Number(temperature) > 50;
	const overspeed = Number(speed) > 120;
	return {
		sensorId,
		temperature: Number(temperature),
		speed: Number(speed),
		latitude: Number(latitude),
		longitude: Number(longitude),
		timestamp,
		avgTemperature,
		overheat,
		overspeed
	};
}

async function startConsumer() {
	await connectRabbitMQWithRetry();
	channel.prefetch(20);
	console.log("[processor] Waiting for messages...");
	channel.consume(
		RAW_QUEUE,
		async (msg) => {
			if (!msg) return;
			try {
				const body = msg.content.toString();
				const reading = JSON.parse(body);
				const processed = processReading(reading);
				channel.sendToQueue(
					PROCESSED_QUEUE,
					Buffer.from(JSON.stringify(processed)),
					{ persistent: true, contentType: "application/json" }
				);
				channel.ack(msg);
			} catch (err) {
				console.error("[processor] Failed processing message:", err);
				// Move on, ack to prevent poison pill locking
				channel.ack(msg);
			}
		},
		{ noAck: false }
	);
}

startConsumer().catch((e) => {
	console.error("[processor] Fatal error:", e);
	process.exit(1);
});


