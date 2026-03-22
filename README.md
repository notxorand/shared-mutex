# Shared Mutex

## Components

+ Mutex Handler
+ Consumers
+ Deadlock Analyser

### Mutex Handler

+ connection to consumers via websocket
+ holds active consumer
+ pings active consumer and assumes release of lock on heartbeat timeout
+ holds list of requesting consumers in order
+ informs all consumer when lock is released for next requesting consumer on list
+ syncs with analysers on lock/release

### Consumers

+ connects to mutex handler
+ requests/releases lock
+ assumes release of lock on heartbeat timeout
+ attempts reconnect in order to respond to heartbeat

### Deadlock Analyser

+ holds data on mutexes
+ receives updates from handlers on lock/releases
+ alerts handlers about locked holders

## Tech Stack

+ Durable Object - Mutex Handler
+ Workers - Deadlock Analyser, Consumer routing

## Scaling Approach

The important distinction is:

+ How many mutex keys the system can support overall
+ How many mutex keys a single Durable Object instance should manage

### Basic Approach

Use the mutex key itself to route to Durable Objects.

+ `mutexKey -> DurableObject.idFromName(mutexKey) -> one DO instance for that mutex`
+ each mutex gets its own single-threaded coordinator
+ Cloudflare automatically spreads different mutex keys across many DO instances

This is the cleanest model because:

+ correctness is simplest
+ there is no contention between unrelated mutexes
+ hot mutexes do not block cold mutexes
+ scaling happens naturally as the keyspace grows

#### Why Not One Giant Durable Object

Putting many mutexes into one DO sounds attractive because it reduces object count, but it creates a hard bottleneck:

+ one event loop processes all mutex activity for that shard
+ one hot mutex can delay all other mutexes in the same instance
+ memory grows with number of active queues, websocket sessions, and heartbeat state
+ recovery and cold start become more expensive as state accumulates

### Multiplexing Approach

If object count or connection overhead becomes a concern, we use sharded mutex handlers:

+ `mutexKey -> map(mutexKey) % N -> shard DO`
+ each shard DO manages many mutexes
+ each mutex inside the shard has isolated state

Per-mutex state inside a shard should look roughly like:

+ `activeConsumerId`
+ FIFO wait queue
+ `lastPongByConsumer`
+ websocket/session references for only connected consumers of that mutex
+ optional fencing token / lease version

This gives us controlled multiplexing, but only within bounded shards.

#### State Management Inside a Shard

+ in-memory state only for active or recently active mutexes
+ persistent storage only for mutexes with queued waiters or an active owner
+ eviction of idle mutex state after a short TTL
+ deletion of storage records when a mutex becomes fully idle

This keeps shard memory proportional to live contention, not total mutex count.

### Hybrid Strategy

A practical hybrid design should look like:

+ default: many mutexes per shard DO
+ hot keys: promote specific mutexes to dedicated DOs
+ cold keys: keep only minimal or no persistent state when idle

It provides us with: 

+ low overhead for cold mutexes
+ isolation for hot mutexes
+ predictable operational scaling

### Routing Model

Use a lightweight Worker as the entrypoint.

Responsibilities:

+ accept client requests or websocket upgrades
+ compute the target shard from `mutexKey`
+ forward the request to the correct DO
+ optionally maintain a routing table for promoted hot keys

Routing can be:

+ direct by key: best for simplest correctness
+ mapped to shard: best for bounded fan-in

Note: for a hybrid system, it might be preferrable to use a separate worker as the router

### Heartbeats and Connections

+ heartbeat is per active mutex, over scans over many idle mutexes
+ if a shard manages many mutexes, heartbeat scheduling should be sparse and targeted

### Correctness Upgrade Strategy

Each consumer should assume they no longer own the lock after a timed interval, but in a case where they still intend to operate (maybe consumer is blocked from reconnecting or assuming release by its current task) on a given resource we could block them via some form of monotonic counter called a `leaseVersion`:

+ each successful acquisition increments `leaseVersion`
+ the holder receives that version
+ downstream protected resources reject operations with stale versions
