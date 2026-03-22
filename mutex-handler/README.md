# mutex-handler

Cloudflare Worker and Durable Object implementation for shared mutex coordination.

## Responsibilities

+ accept consumer WebSocket connections
+ register consumers per mutex
+ grant a single active lock holder
+ maintain FIFO wait queues
+ send heartbeat pings to the active holder
+ release the lock on disconnect or heartbeat timeout
+ increment `leaseVersion` on each successful acquisition

## Modes implemented

This project contains two mutex handler Durable Object styles:

+ `DirectMutexDurableObject`
  One Durable Object instance per mutex key.
+ `ShardedMutexDurableObject`
  One Durable Object instance manages many mutex keys, with isolated state per key.

## Worker endpoints

+ `GET /health`
+ `GET /direct/ws?mutexKey=orders:42`
+ `GET /sharded/ws?mutexKey=orders:42&shards=32`
+ `GET /ws?mutexKey=orders:42`

`/ws` currently routes by mutex key inside this worker. Explicit direct and sharded endpoints are available when you want to target one mode directly.

## Per-mutex state

Each mutex maintains:

+ `activeConsumerId`
+ FIFO `queue`
+ `leaseVersion`
+ heartbeat timestamps for connected consumers

For the sharded handler, this state is isolated per `mutexKey` even though many keys may share one Durable Object instance.

## WebSocket protocol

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

## Local development

```sh
npm install
npm run dev
```

If Durable Object bindings change, regenerate Worker types with:

```sh
npm run cf-typegen
```

Note: `leaseVersion` is not yet being passed down to resources behind mutexes as there is no resource right now. also the mechanism for doing so is not yet settled but could be a message queue or anything else that don't need 1:1 connection between the handler and the resource
