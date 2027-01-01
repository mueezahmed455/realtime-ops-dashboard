export interface BrokerEvent<T = unknown> {
  id: number;
  topic: string;
  event: string;
  data: T;
  timestamp: number;
}

export interface ReplayResult<T = unknown> {
  events: BrokerEvent<T>[];
  gap: boolean;
  earliestAvailableId: number | null;
  latestId: number;
}

export type EventListener<T = unknown> = (event: BrokerEvent<T>) => void;

export interface BrokerOptions {
  bufferSize?: number;
}

interface TopicState {
  buffer: (BrokerEvent | undefined)[];
  head: number;
  count: number;
  // Highest event ID evicted from this topic; any lastEventId below this missed at least one event.
  lastEvictedId: number;
  latestId: number;
  listeners: Set<EventListener>;
}

export function formatSSE(event: BrokerEvent, pretty = false): string {
  if (!Number.isInteger(event.id) || event.id < 0) {
    throw new RangeError('SSE event id must be a non-negative integer');
  }
  if (/[\r\n]/.test(event.event)) {
    throw new RangeError('SSE event name must not contain line breaks');
  }
  const payload =
    typeof event.data === 'string'
      ? event.data
      : JSON.stringify(event.data ?? null, null, pretty ? 2 : undefined);
  const lines = [
    `id: ${event.id}`,
    `event: ${event.event}`,
    ...payload.split(/\r\n|\r|\n/).map((line) => `data: ${line}`),
  ];
  return `${lines.join('\n')}\n\n`;
}

export class EventBroker {
  private readonly bufferSize: number;
  private readonly topics = new Map<string, TopicState>();
  private nextId = 1;

  constructor(options: BrokerOptions = {}) {
    const bufferSize = options.bufferSize ?? 100;
    if (!Number.isInteger(bufferSize) || bufferSize <= 0) {
      throw new RangeError('bufferSize must be a positive integer');
    }
    this.bufferSize = bufferSize;
  }

  private getOrCreateTopic(topic: string): TopicState {
    let state = this.topics.get(topic);
    if (!state) {
      state = {
        buffer: new Array<BrokerEvent | undefined>(this.bufferSize),
        head: 0,
        count: 0,
        lastEvictedId: 0,
        latestId: 0,
        listeners: new Set(),
      };
      this.topics.set(topic, state);
    }
    return state;
  }

  publish<T>(topic: string, eventName: string, data: T): BrokerEvent<T> {
    if (!topic) {
      throw new RangeError('topic must be a non-empty string');
    }
    if (!eventName || /[\r\n]/.test(eventName)) {
      throw new RangeError('eventName must be non-empty and contain no line breaks');
    }
    const state = this.getOrCreateTopic(topic);
    const event: BrokerEvent<T> = {
      id: this.nextId++,
      topic,
      event: eventName,
      data,
      timestamp: Date.now(),
    };

    if (state.count === this.bufferSize) {
      const evicted = state.buffer[state.head];
      if (evicted) {
        state.lastEvictedId = evicted.id;
      }
      state.buffer[state.head] = event;
      state.head = (state.head + 1) % this.bufferSize;
    } else {
      const tail = (state.head + state.count) % this.bufferSize;
      state.buffer[tail] = event;
      state.count++;
    }
    state.latestId = event.id;

    const errors: unknown[] = [];
    for (const listener of [...state.listeners]) {
      try {
        listener(event);
      } catch (err) {
        errors.push(err);
      }
    }
    if (errors.length === 1) {
      throw errors[0];
    }
    if (errors.length > 1) {
      throw new AggregateError(errors, 'Multiple broker subscribers threw during publish');
    }
    return event;
  }

  subscribe<T = unknown>(topic: string, listener: EventListener<T>): () => void {
    if (!topic) {
      throw new RangeError('topic must be a non-empty string');
    }
    const state = this.getOrCreateTopic(topic);
    const wrapped = listener as EventListener;
    state.listeners.add(wrapped);
    return () => {
      state.listeners.delete(wrapped);
    };
  }

  replayFrom<T = unknown>(topic: string, lastEventId: number): ReplayResult<T> {
    if (!Number.isInteger(lastEventId) || lastEventId < 0) {
      throw new RangeError('lastEventId must be a non-negative integer');
    }
    const state = this.topics.get(topic);
    if (!state || state.count === 0) {
      return { events: [], gap: false, earliestAvailableId: null, latestId: 0 };
    }

    const earliest = state.buffer[state.head]!;
    const events: BrokerEvent<T>[] = [];
    for (let i = 0; i < state.count; i++) {
      const item = state.buffer[(state.head + i) % this.bufferSize] as BrokerEvent<T>;
      if (item.id > lastEventId) {
        events.push(item);
      }
    }

    return {
      events,
      gap: lastEventId < state.lastEvictedId,
      earliestAvailableId: earliest.id,
      latestId: state.latestId,
    };
  }
}
