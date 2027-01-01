import { EventBroker, formatSSE } from './broker.ts';
import { OptimisticStore } from './optimistic.ts';
import { ReconnectController } from './reconnect.ts';

const broker = new EventBroker({ bufferSize: 3 });
const unsubscribe = broker.subscribe<{ service: string; status: string }>('incidents', (ev) => {
  console.log(`[live] #${ev.id} ${ev.event}: ${ev.data.service} -> ${ev.data.status}`);
});

const e1 = broker.publish('incidents', 'status', { service: 'api', status: 'degraded' });
const e2 = broker.publish('incidents', 'status', { service: 'api', status: 'recovering' });
broker.publish('incidents', 'status', { service: 'worker', status: 'healthy' });
unsubscribe();

console.log('\n[sse frame]');
process.stdout.write(formatSSE(e2, true));

const cleanReplay = broker.replayFrom('incidents', e1.id);
console.log(`[replay from #${e1.id}] count=${cleanReplay.events.length} gap=${cleanReplay.gap}`);

broker.publish('incidents', 'status', { service: 'db', status: 'failover' });
broker.publish('incidents', 'status', { service: 'db', status: 'healthy' });
const gapReplay = broker.replayFrom('incidents', e1.id);
console.log(
  `[replay after eviction from #${e1.id}] count=${gapReplay.events.length} gap=${gapReplay.gap} earliest=${gapReplay.earliestAvailableId}`,
);

const store = new OptimisticStore({ activeAlerts: 2, acknowledged: 1 });
store.apply('tx-1', (s) => ({ ...s, acknowledged: s.acknowledged + 1 }));
store.apply('tx-2', (s) => ({ ...s, activeAlerts: s.activeAlerts + 1 }));
console.log('\n[optimistic] applied tx-1 & tx-2:', store.getState());
store.reject('tx-1');
console.log('[optimistic] rejected tx-1 (tx-2 preserved):', store.getState());
store.ack('tx-2', { activeAlerts: 3, acknowledged: 1 });
console.log('[optimistic] acked tx-2:', store.getState(), 'pending:', store.getPendingIds());

let seed = 42;
const deterministicRandom = () => {
  seed = (seed * 1664525 + 1013904223) % 2 ** 32;
  return seed / 2 ** 32;
};

const reconnect = new ReconnectController({
  baseDelayMs: 200,
  maxDelayMs: 1000,
  factor: 2,
  maxRetries: 4,
  jitterRatio: 0.2,
  random: deterministicRandom,
});

console.log(`\n[reconnect] initial=${reconnect.state}`);
for (let i = 0; i < 5; i++) {
  const decision = reconnect.nextAttempt();
  console.log(
    `[reconnect] step=${i + 1} state=${decision.state} allowed=${decision.allowed} delayMs=${decision.delayMs}`,
  );
}
reconnect.reset();
console.log(`[reconnect] after reset: state=${reconnect.state} attempts=${reconnect.attempts}`);
