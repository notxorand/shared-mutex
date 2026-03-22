export type ReleaseReason = 'release_request' | 'disconnect' | 'heartbeat_timeout';

export type ClientToServerMessage =
	| { type: 'register'; consumerId: string }
	| { type: 'request_lock' }
	| { type: 'release_lock' }
	| { type: 'pong' };

export type ServerToClientMessage =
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

export type MutexState = {
	mutexKey: string;
	activeConsumerId: string | null;
	queue: string[];
	isYouActive: boolean;
	leaseVersion: number;
};

export type RoutingMode = 'direct' | 'sharded';

export type MutexClientEvents = {
	open: () => void;
	close: (ev: CloseEvent) => void;
	error: (ev: Event) => void;
	state: (state: MutexState) => void;
	lockGranted: (payload: { mutexKey: string; consumerId: string; leaseVersion: number }) => void;
	lockReleased: (payload: { mutexKey: string; consumerId: string; reason: ReleaseReason }) => void;
	queueUpdated: (payload: {
		mutexKey: string;
		activeConsumerId: string | null;
		queue: string[];
		leaseVersion: number;
	}) => void;
	serverError: (message: string) => void;
};

export type MutexClientOptions = {
	consumerId: string;
	mutexKey?: string;
	roomName?: string;
	routingMode?: RoutingMode;
	shardCount?: number;
	autoReconnect?: boolean;
	reconnectDelayMs?: number;
};

type EventMap = Record<string, Set<(...args: any[]) => void>>;

export class MutexClient {
	private readonly baseHttpUrl: string;
	private readonly consumerId: string;
	private readonly mutexKey: string;
	private readonly routingMode: RoutingMode;
	private readonly shardCount: number;
	private readonly autoReconnect: boolean;
	private readonly reconnectDelayMs: number;

	private ws: WebSocket | null = null;
	private manuallyClosed = false;
	private reconnectTimer: ReturnType<typeof setTimeout> | null = null;

	private _activeConsumerId: string | null = null;
	private _queue: string[] = [];
	private _isYouActive = false;
	private _leaseVersion = 0;

	private readonly listeners: EventMap = {
		open: new Set(),
		close: new Set(),
		error: new Set(),
		state: new Set(),
		lockGranted: new Set(),
		lockReleased: new Set(),
		queueUpdated: new Set(),
		serverError: new Set(),
	};

	constructor(baseHttpUrl: string, options: MutexClientOptions) {
		if (!baseHttpUrl) throw new Error('baseHttpUrl is required');
		if (!options?.consumerId?.trim()) throw new Error('consumerId is required');

		const mutexKey = options.mutexKey?.trim() || options.roomName?.trim();
		if (!mutexKey) throw new Error('mutexKey is required');

		this.baseHttpUrl = baseHttpUrl.replace(/\/+$/, '');
		this.consumerId = options.consumerId.trim();
		this.mutexKey = mutexKey;
		this.routingMode = options.routingMode ?? 'direct';
		this.shardCount = Math.max(1, options.shardCount ?? 16);
		this.autoReconnect = options.autoReconnect ?? true;
		this.reconnectDelayMs = options.reconnectDelayMs ?? 1_000;
	}

	get activeConsumerId(): string | null {
		return this._activeConsumerId;
	}

	get queue(): string[] {
		return [...this._queue];
	}

	get isYouActive(): boolean {
		return this._isYouActive;
	}

	get leaseVersion(): number {
		return this._leaseVersion;
	}

	get isConnected(): boolean {
		return this.ws?.readyState === WebSocket.OPEN;
	}

	on<K extends keyof MutexClientEvents>(event: K, listener: MutexClientEvents[K]): () => void {
		this.listeners[event].add(listener as (...args: any[]) => void);
		return () => this.off(event, listener);
	}

	off<K extends keyof MutexClientEvents>(event: K, listener: MutexClientEvents[K]): void {
		this.listeners[event].delete(listener as (...args: any[]) => void);
	}

	connect(): void {
		this.manuallyClosed = false;
		this.clearReconnectTimer();

		if (this.ws && (this.ws.readyState === WebSocket.OPEN || this.ws.readyState === WebSocket.CONNECTING)) {
			return;
		}

		this.ws = new WebSocket(this.buildWebSocketUrl());

		this.ws.addEventListener('open', () => {
			this.send({ type: 'register', consumerId: this.consumerId });
			this.emit('open');
		});

		this.ws.addEventListener('message', (ev) => {
			this.handleMessage(ev.data);
		});

		this.ws.addEventListener('error', (ev) => {
			this.emit('error', ev);
		});

		this.ws.addEventListener('close', (ev) => {
			this.emit('close', ev);
			this.ws = null;

			if (!this.manuallyClosed && this.autoReconnect) {
				this.scheduleReconnect();
			}
		});
	}

	disconnect(code = 1000, reason = 'Client disconnect'): void {
		this.manuallyClosed = true;
		this.clearReconnectTimer();
		if (this.ws) {
			try {
				this.ws.close(code, reason);
			} catch {
				// no-op
			}
		}
		this.ws = null;
	}

	requestLock(): void {
		this.send({ type: 'request_lock' });
	}

	releaseLock(): void {
		this.send({ type: 'release_lock' });
	}

	private buildWebSocketUrl(): string {
		const url = new URL(this.baseHttpUrl);
		url.protocol = url.protocol === 'https:' ? 'wss:' : 'ws:';
		url.pathname = this.routingMode === 'sharded' ? '/sharded/ws' : '/direct/ws';
		url.searchParams.set('mutexKey', this.mutexKey);
		if (this.routingMode === 'sharded') {
			url.searchParams.set('shards', String(this.shardCount));
		}
		return url.toString();
	}

	private handleMessage(rawData: unknown): void {
		const text = typeof rawData === 'string' ? rawData : String(rawData);

		let message: ServerToClientMessage;
		try {
			message = JSON.parse(text) as ServerToClientMessage;
		} catch {
			this.emit('serverError', `Invalid JSON from server: ${text}`);
			return;
		}

		switch (message.type) {
			case 'ping': {
				this.send({ type: 'pong' });
				return;
			}

			case 'state': {
				this._activeConsumerId = message.activeConsumerId;
				this._queue = [...message.queue];
				this._isYouActive = message.isYouActive;
				this._leaseVersion = message.leaseVersion;
				this.emit('state', {
					mutexKey: message.mutexKey,
					activeConsumerId: this._activeConsumerId,
					queue: [...this._queue],
					isYouActive: this._isYouActive,
					leaseVersion: this._leaseVersion,
				});
				return;
			}

			case 'lock_granted': {
				this._activeConsumerId = message.consumerId;
				this._isYouActive = message.consumerId === this.consumerId;
				this._queue = this._queue.filter((consumerId) => consumerId !== message.consumerId);
				this._leaseVersion = message.leaseVersion;
				this.emit('lockGranted', {
					mutexKey: message.mutexKey,
					consumerId: message.consumerId,
					leaseVersion: message.leaseVersion,
				});
				return;
			}

			case 'lock_released': {
				if (this._activeConsumerId === message.consumerId) {
					this._activeConsumerId = null;
					this._isYouActive = false;
				}
				this.emit('lockReleased', {
					mutexKey: message.mutexKey,
					consumerId: message.consumerId,
					reason: message.reason,
				});
				return;
			}

			case 'queue_updated': {
				this._activeConsumerId = message.activeConsumerId;
				this._queue = [...message.queue];
				this._isYouActive = this._activeConsumerId === this.consumerId;
				this._leaseVersion = message.leaseVersion;
				this.emit('queueUpdated', {
					mutexKey: message.mutexKey,
					activeConsumerId: this._activeConsumerId,
					queue: [...this._queue],
					leaseVersion: this._leaseVersion,
				});
				return;
			}

			case 'error': {
				this.emit('serverError', message.message);
				return;
			}
		}
	}

	private scheduleReconnect(): void {
		this.clearReconnectTimer();
		this.reconnectTimer = setTimeout(() => {
			this.connect();
		}, this.reconnectDelayMs);
	}

	private clearReconnectTimer(): void {
		if (!this.reconnectTimer) return;
		clearTimeout(this.reconnectTimer);
		this.reconnectTimer = null;
	}

	private send(message: ClientToServerMessage): void {
		if (!this.ws || this.ws.readyState !== WebSocket.OPEN) {
			throw new Error(`WebSocket is not open for mutex "${this.mutexKey}"`);
		}
		this.ws.send(JSON.stringify(message));
	}

	private emit(event: string, ...args: any[]): void {
		for (const listener of this.listeners[event] ?? []) {
			listener(...args);
		}
	}
}
