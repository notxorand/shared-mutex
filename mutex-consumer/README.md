# mutex-consumer

TypeScript SDK and example client for connecting to the shared mutex handler over WebSocket.

## What it provides

+ `MutexClient` SDK
+ typed client/server message shapes
+ automatic heartbeat handling with `ping -> pong`
+ reconnect support
+ support for direct and sharded handler endpoints
+ access to `leaseVersion` for fenced lock usage

## Install

```sh
npm install
npm run build
```

## SDK usage

```ts
import { MutexClient } from './src/sdk.js';

const client = new MutexClient('http://127.0.0.1:8787', {
  consumerId: 'consumer-a',
  mutexKey: 'orders:42',
  routingMode: 'direct',
});

client.on('open', () => {
  client.requestLock();
});

client.on('lockGranted', ({ consumerId, leaseVersion }) => {
  console.log('lock granted to:', consumerId, 'lease:', leaseVersion);
});

client.on('queueUpdated', ({ activeConsumerId, queue, leaseVersion }) => {
  console.log('active:', activeConsumerId, 'queue:', queue, 'lease:', leaseVersion);
});

client.connect();
```

## Client options

+ `consumerId: string`
+ `mutexKey?: string`
+ `roomName?: string`
+ `routingMode?: 'direct' | 'sharded'`
+ `shardCount?: number`
+ `autoReconnect?: boolean`
+ `reconnectDelayMs?: number`

`roomName` is kept as a compatibility alias for `mutexKey`, but new code should use `mutexKey`.

## Endpoints expected by the SDK

Direct:

+ `/direct/ws?mutexKey=orders:42`

Sharded:

+ `/sharded/ws?mutexKey=orders:42&shards=32`

The SDK builds the path from `routingMode`, `mutexKey`, and `shardCount`.

## Message protocol

Client to server:

```json
{ "type": "register", "consumerId": "consumer-a" }
{ "type": "request_lock" }
{ "type": "release_lock" }
{ "type": "pong" }
```

Server to client:

```json
{ "type": "state", "mutexKey": "orders:42", "activeConsumerId": "consumer-a", "queue": [], "isYouActive": true, "leaseVersion": 3 }
{ "type": "queue_updated", "mutexKey": "orders:42", "activeConsumerId": "consumer-a", "queue": ["consumer-b"], "leaseVersion": 3 }
{ "type": "lock_granted", "mutexKey": "orders:42", "consumerId": "consumer-a", "leaseVersion": 3 }
{ "type": "lock_released", "mutexKey": "orders:42", "consumerId": "consumer-a", "reason": "release_request" }
{ "type": "ping", "mutexKey": "orders:42", "ts": 1730000000000 }
{ "type": "error", "message": "..." }
```

## Events

+ `open`
+ `close`
+ `error`
+ `state`
+ `queueUpdated`
+ `lockGranted`
+ `lockReleased`
+ `serverError`

## Example script

Run the example against a handler worker:

```sh
MUTEX_HANDLER_URL="http://127.0.0.1:8787" \
CONSUMER_ID="consumer-a" \
MUTEX_KEY="orders:42" \
ROUTING_MODE="direct" \
npm run start
```

To test queueing, run multiple clients with the same `MUTEX_KEY` and different `CONSUMER_ID` values.

## Notes

+ `consumerId` should be unique per running client
+ after a heartbeat timeout, consumers should assume the lock is no longer held
