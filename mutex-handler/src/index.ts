import { DurableObject } from 'cloudflare:workers';

type Env = {
	DIRECT_MUTEX_DO: DurableObjectNamespace<DirectMutexDurableObject>;
	SHARDED_MUTEX_DO: DurableObjectNamespace<ShardedMutexDurableObject>;
};

type ReleaseReason = 'release_request' | 'disconnect' | 'heartbeat_timeout';

type ClientToServerMessage =
	| { type: 'register'; consumerId: string }
	| { type: 'request_lock' }
	| { type: 'release_lock' }
	| { type: 'pong' };

type ServerToClientMessage =
	| {
			type: 'state';
			mutexKey: string;
			activeConsumerId: string | null;
			queue: string[];
			isYouActive: boolean;
			leaseVersion: number;
	  }
	| {
			type: 'lock_granted';
			mutexKey: string;
			consumerId: string;
			leaseVersion: number;
	  }
	| {
			type: 'lock_released';
			mutexKey: string;
			consumerId: string;
			reason: ReleaseReason;
	  }
	| {
			type: 'queue_updated';
			mutexKey: string;
			activeConsumerId: string | null;
			queue: string[];
			leaseVersion: number;
	  }
	| {
			type: 'ping';
			mutexKey: string;
			ts: number;
	  }
	| {
			type: 'error';
			message: string;
	  };

type MutexState = {
	mutexKey: string;
	activeConsumerId: string | null;
	queue: string[];
	leaseVersion: number;
};

type DirectAttachment = {
	mutexKey: string;
	consumerId: string | null;
};

type ShardedAttachment = {
	mutexKey: string;
	consumerId: string | null;
};

const DIRECT_STORAGE_KEY = 'mutex-state-v2';
const SHARD_STORAGE_PREFIX = 'mutex:';
const HEARTBEAT_INTERVAL_MS = 5_000;
const HEARTBEAT_TIMEOUT_MS = 15_000;
const DEFAULT_SHARD_COUNT = 16;

function json(data: unknown, status = 200): Response {
	return new Response(JSON.stringify(data, null, 2), {
		status,
		headers: { 'content-type': 'application/json' },
	});
}

function parseMutexKey(request: Request): string | null {
	const url = new URL(request.url);
	const mutexKey = url.searchParams.get('mutexKey')?.trim();
	return mutexKey || null;
}

function parseShardCount(url: URL): number {
	const raw = url.searchParams.get('shards');
	if (!raw) return DEFAULT_SHARD_COUNT;

	const parsed = Number.parseInt(raw, 10);
	if (!Number.isFinite(parsed) || parsed < 1) {
		return DEFAULT_SHARD_COUNT;
	}

	return parsed;
}

function hashString(input: string): number {
	let hash = 2166136261;
	for (let i = 0; i < input.length; i += 1) {
		hash ^= input.charCodeAt(i);
		hash = Math.imul(hash, 16777619);
	}
	return hash >>> 0;
}

function createInitialState(mutexKey: string): MutexState {
	return {
		mutexKey,
		activeConsumerId: null,
		queue: [],
		leaseVersion: 0,
	};
}

function isIdle(state: MutexState): boolean {
	return !state.activeConsumerId && state.queue.length === 0;
}

function withActiveFlag(state: MutexState, consumerId: string | null): ServerToClientMessage {
	return {
		type: 'state',
		mutexKey: state.mutexKey,
		activeConsumerId: state.activeConsumerId,
		queue: [...state.queue],
		isYouActive: !!consumerId && state.activeConsumerId === consumerId,
		leaseVersion: state.leaseVersion,
	};
}

function queueUpdatedMessage(state: MutexState): ServerToClientMessage {
	return {
		type: 'queue_updated',
		mutexKey: state.mutexKey,
		activeConsumerId: state.activeConsumerId,
		queue: [...state.queue],
		leaseVersion: state.leaseVersion,
	};
}

function requestLock(state: MutexState, consumerId: string): ServerToClientMessage[] {
	if (state.activeConsumerId === consumerId) {
		return [];
	}

	if (state.queue.includes(consumerId)) {
		return [];
	}

	if (!state.activeConsumerId) {
		state.activeConsumerId = consumerId;
		state.leaseVersion += 1;
		return [
			{
				type: 'lock_granted',
				mutexKey: state.mutexKey,
				consumerId,
				leaseVersion: state.leaseVersion,
			},
		];
	}

	state.queue.push(consumerId);
	return [];
}

function releaseLockIfOwner(
	state: MutexState,
	consumerId: string,
	isConnected: (queuedConsumerId: string) => boolean,
	reason: ReleaseReason,
): ServerToClientMessage[] {
	if (state.activeConsumerId !== consumerId) {
		const before = state.queue.length;
		state.queue = state.queue.filter((queuedId) => queuedId !== consumerId);
		return before === state.queue.length ? [] : [queueUpdatedMessage(state)];
	}

	return forceReleaseActive(state, isConnected, reason);
}

function forceReleaseActive(
	state: MutexState,
	isConnected: (queuedConsumerId: string) => boolean,
	reason: ReleaseReason,
): ServerToClientMessage[] {
	const previousOwner = state.activeConsumerId;
	if (!previousOwner) {
		return [];
	}

	const messages: ServerToClientMessage[] = [
		{
			type: 'lock_released',
			mutexKey: state.mutexKey,
			consumerId: previousOwner,
			reason,
		},
	];

	state.activeConsumerId = null;

	while (state.queue.length > 0) {
		const next = state.queue.shift()!;
		if (!isConnected(next)) {
			continue;
		}

		state.activeConsumerId = next;
		state.leaseVersion += 1;
		messages.push({
			type: 'lock_granted',
			mutexKey: state.mutexKey,
			consumerId: next,
			leaseVersion: state.leaseVersion,
		});
		break;
	}

	return messages;
}

function decodeMessage(message: string | ArrayBuffer): ClientToServerMessage | null {
	const text = typeof message === 'string' ? message : new TextDecoder().decode(message);
	try {
		return JSON.parse(text) as ClientToServerMessage;
	} catch {
		return null;
	}
}

class DirectMutexDurableObject extends DurableObject {
	private sessions = new Map<WebSocket, { consumerId: string | null }>();
	private socketByConsumer = new Map<string, WebSocket>();
	private lastPongByConsumer = new Map<string, number>();
	private state: MutexState | null = null;
	private heartbeatTimer: ReturnType<typeof setInterval> | null = null;
	private readonly initialized: Promise<void>;

	constructor(state: DurableObjectState, env: Env) {
		super(state, env);
		this.initialized = this.loadState();
		this.ctx.blockConcurrencyWhile(async () => {
			await this.initialized;
			this.restoreWebSockets();
			this.ensureHeartbeatTimer();
		});
	}

	private async loadState(): Promise<void> {
		const saved = await this.ctx.storage.get<MutexState>(DIRECT_STORAGE_KEY);
		this.state = saved ?? null;
	}

	private async persistState(): Promise<void> {
		if (!this.state) return;

		if (isIdle(this.state)) {
			await this.ctx.storage.delete(DIRECT_STORAGE_KEY);
			return;
		}

		await this.ctx.storage.put(DIRECT_STORAGE_KEY, this.state);
	}

	private restoreWebSockets(): void {
		for (const ws of this.ctx.getWebSockets()) {
			const attachment = ws.deserializeAttachment() as DirectAttachment | null;
			const mutexKey = attachment?.mutexKey;
			if (!mutexKey) {
				continue;
			}

			if (!this.state) {
				this.state = createInitialState(mutexKey);
			}

			const consumerId = attachment?.consumerId ?? null;
			this.sessions.set(ws, { consumerId });
			if (consumerId) {
				this.socketByConsumer.set(consumerId, ws);
				this.lastPongByConsumer.set(consumerId, Date.now());
			}
		}
	}

	private ensureHeartbeatTimer(): void {
		if (this.heartbeatTimer || this.sessions.size === 0) return;
		this.heartbeatTimer = setInterval(() => {
			void this.heartbeatTick();
		}, HEARTBEAT_INTERVAL_MS);
	}

	private stopHeartbeatTimerIfIdle(): void {
		if (this.sessions.size > 0) return;
		if (!this.heartbeatTimer) return;
		clearInterval(this.heartbeatTimer);
		this.heartbeatTimer = null;
	}

	override async fetch(request: Request): Promise<Response> {
		await this.initialized;
		const mutexKey = parseMutexKey(request);
		if (!mutexKey) {
			return json({ error: 'mutexKey is required' }, 400);
		}

		if (!this.state) {
			this.state = createInitialState(mutexKey);
		} else if (!this.state.mutexKey) {
			this.state.mutexKey = mutexKey;
		}

		if (request.headers.get('Upgrade') !== 'websocket') {
			return new Response('Expected websocket', { status: 426 });
		}

		const pair = new WebSocketPair();
		const client = pair[0];
		const server = pair[1];

		this.ctx.acceptWebSocket(server);
		this.sessions.set(server, { consumerId: null });
		server.serializeAttachment({ mutexKey, consumerId: null } satisfies DirectAttachment);
		this.ensureHeartbeatTimer();

		return new Response(null, { status: 101, webSocket: client });
	}

	override webSocketMessage(ws: WebSocket, message: string | ArrayBuffer): void {
		void this.handleWebSocketMessage(ws, message);
	}

	override webSocketClose(ws: WebSocket): void {
		void this.handleSocketClose(ws);
	}

	override webSocketError(ws: WebSocket): void {
		void this.handleSocketClose(ws);
	}

	private async handleWebSocketMessage(ws: WebSocket, message: string | ArrayBuffer): Promise<void> {
		const session = this.sessions.get(ws);
		const state = this.state;
		if (!session || !state) return;

		const parsed = decodeMessage(message);
		if (!parsed) {
			this.safeSend(ws, { type: 'error', message: 'Invalid JSON payload' });
			return;
		}

		switch (parsed.type) {
			case 'register': {
				const consumerId = parsed.consumerId.trim();
				if (!consumerId) {
					this.safeSend(ws, { type: 'error', message: 'consumerId is required' });
					return;
				}

				const existing = this.socketByConsumer.get(consumerId);
				if (existing && existing !== ws) {
					this.safeSend(existing, {
						type: 'error',
						message: 'Disconnected due to duplicate consumerId registration',
					});
					this.disconnectSocket(existing);
				}

				session.consumerId = consumerId;
				this.socketByConsumer.set(consumerId, ws);
				this.lastPongByConsumer.set(consumerId, Date.now());
				ws.serializeAttachment({ mutexKey: state.mutexKey, consumerId } satisfies DirectAttachment);

				this.safeSend(ws, withActiveFlag(state, consumerId));
				this.broadcast(queueUpdatedMessage(state));
				return;
			}

			case 'request_lock': {
				if (!session.consumerId) {
					this.safeSend(ws, { type: 'error', message: 'Must register before requesting lock' });
					return;
				}

				const messages = requestLock(state, session.consumerId);
				this.lastPongByConsumer.set(session.consumerId, Date.now());
				await this.persistState();
				this.broadcastMany(messages);
				this.broadcast(queueUpdatedMessage(state));
				return;
			}

			case 'release_lock': {
				if (!session.consumerId) {
					this.safeSend(ws, { type: 'error', message: 'Must register before releasing lock' });
					return;
				}

				const messages = releaseLockIfOwner(
					state,
					session.consumerId,
					(consumerId) => this.socketByConsumer.has(consumerId),
					'release_request',
				);
				await this.persistState();
				this.broadcastMany(messages);
				this.broadcast(queueUpdatedMessage(state));
				return;
			}

			case 'pong': {
				if (!session.consumerId) {
					this.safeSend(ws, { type: 'error', message: 'Must register before sending pong' });
					return;
				}

				this.lastPongByConsumer.set(session.consumerId, Date.now());
				return;
			}
		}
	}

	private async handleSocketClose(ws: WebSocket): Promise<void> {
		const session = this.sessions.get(ws);
		const state = this.state;
		if (!session || !state) return;

		this.sessions.delete(ws);
		const consumerId = session.consumerId;
		if (consumerId) {
			if (this.socketByConsumer.get(consumerId) === ws) {
				this.socketByConsumer.delete(consumerId);
			}
			this.lastPongByConsumer.delete(consumerId);

			const messages = releaseLockIfOwner(
				state,
				consumerId,
				(nextConsumerId) => this.socketByConsumer.has(nextConsumerId),
				'disconnect',
			);
			await this.persistState();
			this.broadcastMany(messages);
			this.broadcast(queueUpdatedMessage(state));
		}

		this.stopHeartbeatTimerIfIdle();
	}

	private async heartbeatTick(): Promise<void> {
		const state = this.state;
		if (!state?.activeConsumerId) return;

		const activeConsumerId = state.activeConsumerId;
		const activeSocket = this.socketByConsumer.get(activeConsumerId);
		if (!activeSocket) {
			const messages = forceReleaseActive(
				state,
				(nextConsumerId) => this.socketByConsumer.has(nextConsumerId),
				'disconnect',
			);
			await this.persistState();
			this.broadcastMany(messages);
			this.broadcast(queueUpdatedMessage(state));
			return;
		}

		const now = Date.now();
		const lastPong = this.lastPongByConsumer.get(activeConsumerId) ?? 0;
		if (now - lastPong > HEARTBEAT_TIMEOUT_MS) {
			const messages = forceReleaseActive(
				state,
				(nextConsumerId) => this.socketByConsumer.has(nextConsumerId),
				'heartbeat_timeout',
			);
			await this.persistState();
			this.broadcastMany(messages);
			this.broadcast(queueUpdatedMessage(state));
			return;
		}

		this.safeSend(activeSocket, { type: 'ping', mutexKey: state.mutexKey, ts: now });
	}

	private broadcastMany(messages: ServerToClientMessage[]): void {
		for (const message of messages) {
			this.broadcast(message);
		}
	}

	private broadcast(message: ServerToClientMessage): void {
		const jsonPayload = JSON.stringify(message);
		for (const ws of this.sessions.keys()) {
			try {
				ws.send(jsonPayload);
			} catch {
				this.disconnectSocket(ws);
			}
		}
	}

	private safeSend(ws: WebSocket, message: ServerToClientMessage): void {
		try {
			ws.send(JSON.stringify(message));
		} catch {
			this.disconnectSocket(ws);
		}
	}

	private disconnectSocket(ws: WebSocket): void {
		try {
			ws.close(1011, 'Server disconnect');
		} catch {
			// no-op
		}
	}
}

class ShardedMutexDurableObject extends DurableObject {
	private mutexStateByKey = new Map<string, MutexState>();
	private sessions = new Map<WebSocket, ShardedAttachment>();
	private socketByMutexAndConsumer = new Map<string, WebSocket>();
	private lastPongByMutexAndConsumer = new Map<string, number>();
	private heartbeatTimer: ReturnType<typeof setInterval> | null = null;
	private readonly initialized: Promise<void>;

	constructor(state: DurableObjectState, env: Env) {
		super(state, env);
		this.initialized = this.loadState();
		this.ctx.blockConcurrencyWhile(async () => {
			await this.initialized;
			this.restoreWebSockets();
			this.ensureHeartbeatTimer();
		});
	}

	private compositeKey(mutexKey: string, consumerId: string): string {
		return `${mutexKey}::${consumerId}`;
	}

	private async loadState(): Promise<void> {
		const stored = await this.ctx.storage.list<MutexState>({ prefix: SHARD_STORAGE_PREFIX });
		for (const [storageKey, mutexState] of stored) {
			const mutexKey = storageKey.slice(SHARD_STORAGE_PREFIX.length);
			this.mutexStateByKey.set(mutexKey, {
				...mutexState,
				mutexKey,
				queue: [...mutexState.queue],
			});
		}
	}

	private async persistMutexState(state: MutexState): Promise<void> {
		const storageKey = `${SHARD_STORAGE_PREFIX}${state.mutexKey}`;
		if (isIdle(state)) {
			await this.ctx.storage.delete(storageKey);
			this.mutexStateByKey.delete(state.mutexKey);
			return;
		}

		await this.ctx.storage.put(storageKey, state);
	}

	private getOrCreateState(mutexKey: string): MutexState {
		const existing = this.mutexStateByKey.get(mutexKey);
		if (existing) return existing;

		const created = createInitialState(mutexKey);
		this.mutexStateByKey.set(mutexKey, created);
		return created;
	}

	private restoreWebSockets(): void {
		for (const ws of this.ctx.getWebSockets()) {
			const attachment = ws.deserializeAttachment() as ShardedAttachment | null;
			const mutexKey = attachment?.mutexKey;
			if (!mutexKey) {
				continue;
			}

			const consumerId = attachment.consumerId ?? null;
			this.sessions.set(ws, { mutexKey, consumerId });
			this.getOrCreateState(mutexKey);
			if (consumerId) {
				this.socketByMutexAndConsumer.set(this.compositeKey(mutexKey, consumerId), ws);
				this.lastPongByMutexAndConsumer.set(this.compositeKey(mutexKey, consumerId), Date.now());
			}
		}
	}

	private ensureHeartbeatTimer(): void {
		if (this.heartbeatTimer || this.sessions.size === 0) return;
		this.heartbeatTimer = setInterval(() => {
			void this.heartbeatTick();
		}, HEARTBEAT_INTERVAL_MS);
	}

	private stopHeartbeatTimerIfIdle(): void {
		if (this.sessions.size > 0) return;
		if (!this.heartbeatTimer) return;
		clearInterval(this.heartbeatTimer);
		this.heartbeatTimer = null;
	}

	override async fetch(request: Request): Promise<Response> {
		await this.initialized;

		const mutexKey = parseMutexKey(request);
		if (!mutexKey) {
			return json({ error: 'mutexKey is required' }, 400);
		}

		if (request.headers.get('Upgrade') !== 'websocket') {
			return new Response('Expected websocket', { status: 426 });
		}

		const pair = new WebSocketPair();
		const client = pair[0];
		const server = pair[1];

		this.ctx.acceptWebSocket(server);
		this.sessions.set(server, { mutexKey, consumerId: null });
		server.serializeAttachment({ mutexKey, consumerId: null } satisfies ShardedAttachment);
		this.getOrCreateState(mutexKey);
		this.ensureHeartbeatTimer();

		return new Response(null, { status: 101, webSocket: client });
	}

	override webSocketMessage(ws: WebSocket, message: string | ArrayBuffer): void {
		void this.handleWebSocketMessage(ws, message);
	}

	override webSocketClose(ws: WebSocket): void {
		void this.handleSocketClose(ws);
	}

	override webSocketError(ws: WebSocket): void {
		void this.handleSocketClose(ws);
	}

	private async handleWebSocketMessage(ws: WebSocket, message: string | ArrayBuffer): Promise<void> {
		const session = this.sessions.get(ws);
		if (!session) return;

		const state = this.getOrCreateState(session.mutexKey);
		const parsed = decodeMessage(message);
		if (!parsed) {
			this.safeSend(ws, { type: 'error', message: 'Invalid JSON payload' });
			return;
		}

		switch (parsed.type) {
			case 'register': {
				const consumerId = parsed.consumerId.trim();
				if (!consumerId) {
					this.safeSend(ws, { type: 'error', message: 'consumerId is required' });
					return;
				}

				const key = this.compositeKey(session.mutexKey, consumerId);
				const existing = this.socketByMutexAndConsumer.get(key);
				if (existing && existing !== ws) {
					this.safeSend(existing, {
						type: 'error',
						message: 'Disconnected due to duplicate consumerId registration',
					});
					this.disconnectSocket(existing);
				}

				session.consumerId = consumerId;
				this.socketByMutexAndConsumer.set(key, ws);
				this.lastPongByMutexAndConsumer.set(key, Date.now());
				ws.serializeAttachment({ mutexKey: session.mutexKey, consumerId } satisfies ShardedAttachment);

				this.safeSend(ws, withActiveFlag(state, consumerId));
				this.broadcastToMutex(session.mutexKey, queueUpdatedMessage(state));
				return;
			}

			case 'request_lock': {
				if (!session.consumerId) {
					this.safeSend(ws, { type: 'error', message: 'Must register before requesting lock' });
					return;
				}

				const key = this.compositeKey(session.mutexKey, session.consumerId);
				this.lastPongByMutexAndConsumer.set(key, Date.now());
				const messages = requestLock(state, session.consumerId);
				await this.persistMutexState(state);
				this.broadcastManyToMutex(session.mutexKey, messages);
				this.broadcastToMutex(session.mutexKey, queueUpdatedMessage(state));
				return;
			}

			case 'release_lock': {
				if (!session.consumerId) {
					this.safeSend(ws, { type: 'error', message: 'Must register before releasing lock' });
					return;
				}

				const messages = releaseLockIfOwner(
					state,
					session.consumerId,
					(consumerId) => this.socketByMutexAndConsumer.has(this.compositeKey(session.mutexKey, consumerId)),
					'release_request',
				);
				await this.persistMutexState(state);
				this.broadcastManyToMutex(session.mutexKey, messages);
				this.broadcastToMutex(session.mutexKey, queueUpdatedMessage(state));
				return;
			}

			case 'pong': {
				if (!session.consumerId) {
					this.safeSend(ws, { type: 'error', message: 'Must register before sending pong' });
					return;
				}

				this.lastPongByMutexAndConsumer.set(
					this.compositeKey(session.mutexKey, session.consumerId),
					Date.now(),
				);
				return;
			}
		}
	}

	private async handleSocketClose(ws: WebSocket): Promise<void> {
		const session = this.sessions.get(ws);
		if (!session) return;

		this.sessions.delete(ws);
		const { mutexKey, consumerId } = session;
		if (consumerId) {
			const compositeKey = this.compositeKey(mutexKey, consumerId);
			if (this.socketByMutexAndConsumer.get(compositeKey) === ws) {
				this.socketByMutexAndConsumer.delete(compositeKey);
			}
			this.lastPongByMutexAndConsumer.delete(compositeKey);

			const state = this.getOrCreateState(mutexKey);
			const messages = releaseLockIfOwner(
				state,
				consumerId,
				(nextConsumerId) => this.socketByMutexAndConsumer.has(this.compositeKey(mutexKey, nextConsumerId)),
				'disconnect',
			);
			await this.persistMutexState(state);
			this.broadcastManyToMutex(mutexKey, messages);
			this.broadcastToMutex(mutexKey, queueUpdatedMessage(state));
		}

		this.stopHeartbeatTimerIfIdle();
	}

	private async heartbeatTick(): Promise<void> {
		const now = Date.now();

		for (const state of this.mutexStateByKey.values()) {
			const activeConsumerId = state.activeConsumerId;
			if (!activeConsumerId) {
				continue;
			}

			const compositeKey = this.compositeKey(state.mutexKey, activeConsumerId);
			const activeSocket = this.socketByMutexAndConsumer.get(compositeKey);
			if (!activeSocket) {
				const messages = forceReleaseActive(
					state,
					(nextConsumerId) =>
						this.socketByMutexAndConsumer.has(this.compositeKey(state.mutexKey, nextConsumerId)),
					'disconnect',
				);
				await this.persistMutexState(state);
				this.broadcastManyToMutex(state.mutexKey, messages);
				this.broadcastToMutex(state.mutexKey, queueUpdatedMessage(state));
				continue;
			}

			const lastPong = this.lastPongByMutexAndConsumer.get(compositeKey) ?? 0;
			if (now - lastPong > HEARTBEAT_TIMEOUT_MS) {
				const messages = forceReleaseActive(
					state,
					(nextConsumerId) =>
						this.socketByMutexAndConsumer.has(this.compositeKey(state.mutexKey, nextConsumerId)),
					'heartbeat_timeout',
				);
				await this.persistMutexState(state);
				this.broadcastManyToMutex(state.mutexKey, messages);
				this.broadcastToMutex(state.mutexKey, queueUpdatedMessage(state));
				continue;
			}

			this.safeSend(activeSocket, { type: 'ping', mutexKey: state.mutexKey, ts: now });
		}
	}

	private broadcastManyToMutex(mutexKey: string, messages: ServerToClientMessage[]): void {
		for (const message of messages) {
			this.broadcastToMutex(mutexKey, message);
		}
	}

	private broadcastToMutex(mutexKey: string, message: ServerToClientMessage): void {
		const payload = JSON.stringify(message);
		for (const [ws, attachment] of this.sessions) {
			if (attachment.mutexKey !== mutexKey) continue;
			try {
				ws.send(payload);
			} catch {
				this.disconnectSocket(ws);
			}
		}
	}

	private safeSend(ws: WebSocket, message: ServerToClientMessage): void {
		try {
			ws.send(JSON.stringify(message));
		} catch {
			this.disconnectSocket(ws);
		}
	}

	private disconnectSocket(ws: WebSocket): void {
		try {
			ws.close(1011, 'Server disconnect');
		} catch {
			// no-op
		}
	}
}

export { DirectMutexDurableObject, ShardedMutexDurableObject };

export default {
	async fetch(request: Request, env: Env): Promise<Response> {
		const url = new URL(request.url);

		if (url.pathname === '/health') {
			return json({ ok: true, modes: ['direct', 'sharded'] });
		}

		if (url.pathname !== '/direct/ws' && url.pathname !== '/sharded/ws' && url.pathname !== '/ws') {
			return new Response('Not found', { status: 404 });
		}

		const mutexKey = parseMutexKey(request);
		if (!mutexKey) {
			return json({ error: 'mutexKey is required' }, 400);
		}

		if (request.headers.get('Upgrade') !== 'websocket') {
			return new Response('Expected websocket', { status: 426 });
		}

		if (url.pathname === '/sharded/ws') {
			const shardCount = parseShardCount(url);
			const shardId = hashString(mutexKey) % shardCount;
			const durableObjectId = env.SHARDED_MUTEX_DO.idFromName(`shard-${shardId}`);
			return env.SHARDED_MUTEX_DO.get(durableObjectId).fetch(request);
		}

		const durableObjectId = env.DIRECT_MUTEX_DO.idFromName(mutexKey);
		return env.DIRECT_MUTEX_DO.get(durableObjectId).fetch(request);
	},
} satisfies ExportedHandler<Env>;
