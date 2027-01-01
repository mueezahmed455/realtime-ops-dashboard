# realtime-ops-dashboard

[![CI](https://github.com/mueezahmed455/realtime-ops-dashboard/actions/workflows/ci.yml/badge.svg)](https://github.com/mueezahmed455/realtime-ops-dashboard/actions/workflows/ci.yml)

Headless real-time event core written in Node v24 native erasable TypeScript with zero external dependencies.

## Scope

This repository implements the headless real-time event broker, SSE replay buffer (`Last-Event-ID`), optimistic state store with rollback on server reject, and jittered reconnect controller. A Next.js UI and Redis Pub/Sub backend are planned future adapters and are not included here.

## Requirements

- Node.js >= 24

## Commands

```sh
npm test
npm run demo
```

## Modules

- `src/broker.ts`: `EventBroker` (topic pub/sub, monotonic event IDs, bounded per-topic ring buffer, `replayFrom(topic, lastEventId)`) and `formatSSE(event, pretty?)`. `gap` is `true` only when at least one event on `topic` with `id > lastEventId` has been evicted from the ring buffer.
- `src/optimistic.ts`: `OptimisticStore<T>` applying optimistic mutations locally, reconciling `ack(txId, serverState?)`, and rolling back `reject(txId)` while replaying remaining pending mutations over confirmed state.
- `src/reconnect.ts`: `ReconnectController` state machine (`connected -> reconnecting -> disconnected`) with bounded exponential backoff, injectable RNG for deterministic jitter, `maxRetries`, `onConnected()`, and `reset()`.
- `src/demo.ts`: runnable walkthrough of broker replay/gap detection, SSE framing, optimistic rollback, and reconnect backoff.

## License

MIT — Copyright (c) 2027 Mueez Ahmed
