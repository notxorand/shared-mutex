import { MutexClient, type RoutingMode } from './sdk.js';

// ---- Simple runnable example ----
//
// Usage:
//   MUTEX_HANDLER_URL=http://127.0.0.1:8787 CONSUMER_ID=consumer-a MUTEX_KEY=orders:42 npx tsx src/example.ts
//
// Open a second terminal with a different CONSUMER_ID to see queueing behavior.
//
const MUTEX_HANDLER_URL = process.env.MUTEX_HANDLER_URL ?? 'http://127.0.0.1:8787';
const CONSUMER_ID =
	process.env.CONSUMER_ID ?? `consumer-${Math.floor(Math.random() * 10_000)}`;
const MUTEX_KEY = process.env.MUTEX_KEY ?? 'global';
const ROUTING_MODE = (process.env.ROUTING_MODE as RoutingMode | undefined) ?? 'direct';
const SHARD_COUNT = Number.parseInt(process.env.SHARD_COUNT ?? '16', 10);

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

async function main() {
	console.log(
		`[${CONSUMER_ID}] connecting to ${MUTEX_HANDLER_URL} mutex=${MUTEX_KEY} mode=${ROUTING_MODE}`,
	);

	let holding = false;

	const client = new MutexClient(MUTEX_HANDLER_URL, {
		consumerId: CONSUMER_ID,
		mutexKey: MUTEX_KEY,
		routingMode: ROUTING_MODE,
		shardCount: SHARD_COUNT,
	});

	client.on('open', () => {
		console.log(`[${CONSUMER_ID}] connected`);
		client.requestLock();
		console.log(`[${CONSUMER_ID}] requested lock`);
	});

	client.on('state', (msg) => {
		console.log(
			`[${CONSUMER_ID}] state: mutex=${msg.mutexKey} active=${msg.activeConsumerId ?? 'none'} queue=[${msg.queue.join(', ')}] lease=${msg.leaseVersion}`,
		);
	});

	client.on('queueUpdated', (msg) => {
		console.log(
			`[${CONSUMER_ID}] queue updated: mutex=${msg.mutexKey} active=${msg.activeConsumerId ?? 'none'} queue=[${msg.queue.join(', ')}] lease=${msg.leaseVersion}`,
		);
	});

	client.on('lockGranted', async ({ consumerId, leaseVersion }) => {
		if (consumerId !== CONSUMER_ID || holding) return;

		holding = true;
		console.log(
			`[${CONSUMER_ID}] lock granted -> entering critical section with lease=${leaseVersion}`,
		);

		await sleep(5_000);

		console.log(`[${CONSUMER_ID}] leaving critical section -> releasing lock`);
		client.releaseLock();
		holding = false;

		await sleep(2_000);
		client.requestLock();
		console.log(`[${CONSUMER_ID}] requested lock again`);
	});

	client.on('lockReleased', (msg) => {
		console.log(
			`[${CONSUMER_ID}] lock released: mutex=${msg.mutexKey} owner=${msg.consumerId} reason=${msg.reason}`,
		);
	});

	client.on('serverError', (message) => {
		console.error(`[${CONSUMER_ID}] server error: ${message}`);
	});

	client.on('error', (err) => {
		console.error(`[${CONSUMER_ID}] socket error`, err);
	});

	client.on('close', (ev) => {
		console.log(`[${CONSUMER_ID}] disconnected code=${ev.code} reason=${ev.reason}`);
	});

	client.connect();

	process.on('SIGINT', () => {
		console.log(`\n[${CONSUMER_ID}] stopping`);
		process.exit(0);
	});
}

void main();
