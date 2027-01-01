import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { EventBroker, formatSSE } from '../src/broker.ts';
import { OptimisticStore } from '../src/optimistic.ts';
import { ReconnectController } from '../src/reconnect.ts';

describe('EventBroker', () => {
  it('fans out events to multiple subscribers and isolates topics', () => {
    const broker = new EventBroker();
    const seenA: number[] = [];
    const seenB: number[] = [];
    const seenOther: number[] = [];

    const unsubA = broker.subscribe('orders', (ev) => seenA.push(ev.id));
    broker.subscribe('orders', (ev) => seenB.push(ev.id));
    broker.subscribe('alerts', (ev) => seenOther.push(ev.id));

    const first = broker.publish('orders', 'created', { id: 'o1' });
    const alert = broker.publish('alerts', 'warn', { msg: 'cpu' });
    unsubA();
    const second = broker.publish('orders', 'updated', { id: 'o1' });

    assert.equal(first.id, 1);
    assert.equal(alert.id, 2);
    assert.equal(second.id, 3);
    assert.deepEqual(seenA, [1]);
    assert.deepEqual(seenB, [1, 3]);
    assert.deepEqual(seenOther, [2]);
  });

  it('isolates subscriber errors during fan-out without swallowing them', () => {
    const broker = new EventBroker();
    const seen: number[] = [];

    broker.subscribe('ops', () => {
      throw new Error('bad-1');
    });
    broker.subscribe('ops', (ev) => seen.push(ev.id));

    assert.throws(() => broker.publish('ops', 'tick', { n: 1 }), /bad-1/);
    assert.deepEqual(seen, [1]);

    broker.subscribe('ops', () => {
      throw new Error('bad-2');
    });
    assert.throws(
      () => broker.publish('ops', 'tick', { n: 2 }),
      (err: unknown) =>
        err instanceof AggregateError && err.errors.length === 2,
    );
    assert.deepEqual(seen, [1, 2]);
  });

  it('replays exactly from Last-Event-ID without gaps while buffered', () => {
    const broker = new EventBroker({ bufferSize: 4 });
    const e1 = broker.publish('ops', 'tick', { n: 1 });
    const e2 = broker.publish('ops', 'tick', { n: 2 });
    const e3 = broker.publish('ops', 'tick', { n: 3 });

    const from1 = broker.replayFrom('ops', e1.id);
    assert.equal(from1.gap, false);
    assert.equal(from1.earliestAvailableId, e1.id);
    assert.equal(from1.latestId, e3.id);
    assert.deepEqual(
      from1.events.map((e) => e.id),
      [e2.id, e3.id],
    );

    const upToDate = broker.replayFrom('ops', e3.id);
    assert.equal(upToDate.gap, false);
    assert.deepEqual(upToDate.events, []);

    const unknownTopic = broker.replayFrom('missing', 0);
    assert.deepEqual(unknownTopic, {
      events: [],
      gap: false,
      earliestAvailableId: null,
      latestId: 0,
    });
  });

  it('flags gap only when an event newer than lastEventId was evicted', () => {
    const broker = new EventBroker({ bufferSize: 3 });
    const e1 = broker.publish('ops', 'tick', 1);
    const e2 = broker.publish('ops', 'tick', 2);
    broker.publish('other', 'noise', 99);
    const e3 = broker.publish('ops', 'tick', 3);
    const e4 = broker.publish('ops', 'tick', 4);
    const e5 = broker.publish('ops', 'tick', 5);

    // Buffer holds [e3, e4, e5]; last evicted on 'ops' is e2.
    const missed = broker.replayFrom('ops', e1.id);
    assert.equal(missed.gap, true);
    assert.equal(missed.earliestAvailableId, e3.id);
    assert.equal(missed.latestId, e5.id);
    assert.deepEqual(
      missed.events.map((e) => e.id),
      [e3.id, e4.id, e5.id],
    );

    // Client already saw e2, so e3..e5 are contiguous on 'ops' with no loss.
    const exactBoundary = broker.replayFrom('ops', e2.id);
    assert.equal(exactBoundary.gap, false);
    assert.deepEqual(
      exactBoundary.events.map((e) => e.id),
      [e3.id, e4.id, e5.id],
    );
  });

  it('validates broker inputs explicitly', () => {
    assert.throws(() => new EventBroker({ bufferSize: 0 }), RangeError);
    const broker = new EventBroker();
    assert.throws(() => broker.publish('', 'ev', {}), RangeError);
    assert.throws(() => broker.publish('ops', 'bad\nname', {}), RangeError);
    assert.throws(() => broker.replayFrom('ops', -1), RangeError);
    assert.throws(() => broker.replayFrom('ops', 1.5), RangeError);
  });

  it('formats SSE frames including multi-line JSON and CRLF strings', () => {
    const jsonFrame = formatSSE(
      { id: 7, topic: 'ops', event: 'snapshot', data: { ok: true, count: 3 }, timestamp: 0 },
      true,
    );
    assert.equal(
      jsonFrame,
      'id: 7\nevent: snapshot\ndata: {\ndata:   "ok": true,\ndata:   "count": 3\ndata: }\n\n',
    );

    const textFrame = formatSSE({
      id: 8,
      topic: 'ops',
      event: 'log',
      data: 'line1\r\nline2\nline3',
      timestamp: 0,
    });
    assert.equal(textFrame, 'id: 8\nevent: log\ndata: line1\ndata: line2\ndata: line3\n\n');

    const nullFrame = formatSSE({
      id: 9,
      topic: 'ops',
      event: 'ping',
      data: undefined,
      timestamp: 0,
    });
    assert.equal(nullFrame, 'id: 9\nevent: ping\ndata: null\n\n');

    assert.throws(
      () => formatSSE({ id: 1, topic: 'ops', event: 'x\ny', data: 1, timestamp: 0 }),
      RangeError,
    );
  });
});

describe('OptimisticStore', () => {
  it('applies optimistic mutations immediately and reconciles ack', () => {
    const store = new OptimisticStore(10);
    store.apply('t1', (n) => n + 5);
    store.apply('t2', (n) => n + 3);
    assert.equal(store.getState(), 18);
    assert.equal(store.getConfirmedState(), 10);
    assert.deepEqual(store.getPendingIds(), ['t1', 't2']);

    // Server reconciles t1 with an authoritative value (e.g. concurrent edit brought it to 14).
    store.ack('t1', 14);
    assert.equal(store.getConfirmedState(), 14);
    assert.equal(store.getState(), 17);
    assert.deepEqual(store.getPendingIds(), ['t2']);

    // Ack without serverState advances confirmed state using the transaction's mutator.
    store.ack('t2');
    assert.equal(store.getConfirmedState(), 17);
    assert.equal(store.getState(), 17);
    assert.deepEqual(store.getPendingIds(), []);
  });

  it('handles falsy serverState on ack', () => {
    const store = new OptimisticStore(5);
    store.apply('t1', (n) => n - 5);
    store.ack('t1', 0);
    assert.equal(store.getConfirmedState(), 0);
    assert.equal(store.getState(), 0);
  });

  it('rolls back rejected transaction while preserving subsequent pending edits', () => {
    const store = new OptimisticStore<{ items: string[] }>({ items: ['a'] });
    store.apply('add-b', (s) => ({ items: [...s.items, 'b'] }));
    store.apply('add-c', (s) => ({ items: [...s.items, 'c'] }));
    store.apply('add-d', (s) => ({ items: [...s.items, 'd'] }));

    assert.deepEqual(store.getState().items, ['a', 'b', 'c', 'd']);
    store.reject('add-b');
    assert.deepEqual(store.getConfirmedState().items, ['a']);
    assert.deepEqual(store.getState().items, ['a', 'c', 'd']);
    assert.deepEqual(store.getPendingIds(), ['add-c', 'add-d']);
  });

  it('throws explicitly on duplicate/unknown txIds and keeps state intact on mutator error', () => {
    const store = new OptimisticStore(1);
    store.apply('t1', (n) => n + 1);
    assert.throws(() => store.apply('t1', (n) => n + 2), /Duplicate/);
    assert.throws(() => store.ack('missing'), /Unknown/);
    assert.throws(() => store.reject('missing'), /Unknown/);
    assert.throws(
      () =>
        store.apply('boom', () => {
          throw new Error('fail');
        }),
      /fail/,
    );
    assert.equal(store.getState(), 2);
    assert.deepEqual(store.getPendingIds(), ['t1']);
  });
});

describe('ReconnectController', () => {
  it('transitions connected -> reconnecting -> disconnected with bounded exponential backoff', () => {
    const samples = [0.0, 0.5, 1.0, 0.9];
    let i = 0;
    const ctrl = new ReconnectController({
      baseDelayMs: 100,
      maxDelayMs: 350,
      factor: 2,
      maxRetries: 4,
      jitterRatio: 0.2,
      random: () => samples[i++],
    });

    assert.equal(ctrl.state, 'connected');
    assert.equal(ctrl.attempts, 0);

    // exp=100, jitter=-20 -> 80
    assert.deepEqual(ctrl.nextAttempt(), {
      allowed: true,
      attempt: 1,
      delayMs: 80,
      state: 'reconnecting',
    });
    // exp=200, jitter=0 -> 200
    assert.deepEqual(ctrl.nextAttempt(), {
      allowed: true,
      attempt: 2,
      delayMs: 200,
      state: 'reconnecting',
    });
    // exp=350 (capped), jitter=+70 -> capped back to 350
    assert.deepEqual(ctrl.nextAttempt(), {
      allowed: true,
      attempt: 3,
      delayMs: 350,
      state: 'reconnecting',
    });
    // exp=350 (capped), clamped to 350
    assert.deepEqual(ctrl.nextAttempt(), {
      allowed: true,
      attempt: 4,
      delayMs: 350,
      state: 'reconnecting',
    });
    assert.deepEqual(ctrl.nextAttempt(), {
      allowed: false,
      attempt: 4,
      delayMs: null,
      state: 'disconnected',
    });
    assert.equal(ctrl.state, 'disconnected');

    ctrl.reset();
    assert.equal(ctrl.state, 'connected');
    assert.equal(ctrl.attempts, 0);
  });

  it('disconnects immediately when maxRetries is 0 and rejects invalid options', () => {
    const ctrl = new ReconnectController({ maxRetries: 0 });
    assert.deepEqual(ctrl.nextAttempt(), {
      allowed: false,
      attempt: 0,
      delayMs: null,
      state: 'disconnected',
    });

    assert.throws(() => new ReconnectController({ baseDelayMs: -1 }), RangeError);
    assert.throws(() => new ReconnectController({ baseDelayMs: 500, maxDelayMs: 100 }), RangeError);
    assert.throws(() => new ReconnectController({ factor: 0.5 }), RangeError);
    assert.throws(() => new ReconnectController({ maxRetries: -1 }), RangeError);
    assert.throws(() => new ReconnectController({ jitterRatio: 1.5 }), RangeError);
  });
});
