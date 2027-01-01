interface PendingTx<T> {
  id: string;
  apply: (state: T) => T;
}

export class OptimisticStore<T> {
  private confirmed: T;
  private current: T;
  private pending: PendingTx<T>[] = [];

  constructor(initialState: T) {
    this.confirmed = initialState;
    this.current = initialState;
  }

  getState(): T {
    return this.current;
  }

  getConfirmedState(): T {
    return this.confirmed;
  }

  getPendingIds(): string[] {
    return this.pending.map((tx) => tx.id);
  }

  apply(txId: string, mutate: (state: T) => T): T {
    if (!txId) {
      throw new RangeError('txId must be a non-empty string');
    }
    if (this.pending.some((tx) => tx.id === txId)) {
      throw new Error(`Duplicate pending transaction: ${txId}`);
    }
    const next = mutate(this.current);
    this.pending.push({ id: txId, apply: mutate });
    this.current = next;
    return next;
  }

  ack(txId: string, serverState?: T): T {
    const index = this.pending.findIndex((tx) => tx.id === txId);
    if (index === -1) {
      throw new Error(`Unknown pending transaction: ${txId}`);
    }
    const tx = this.pending[index];
    const remaining = this.pending.filter((_, i) => i !== index);
    const nextConfirmed = serverState !== undefined ? serverState : tx.apply(this.confirmed);
    const nextCurrent = this.replay(nextConfirmed, remaining);
    this.confirmed = nextConfirmed;
    this.pending = remaining;
    this.current = nextCurrent;
    return nextCurrent;
  }

  reject(txId: string): T {
    const index = this.pending.findIndex((tx) => tx.id === txId);
    if (index === -1) {
      throw new Error(`Unknown pending transaction: ${txId}`);
    }
    const remaining = this.pending.filter((_, i) => i !== index);
    const nextCurrent = this.replay(this.confirmed, remaining);
    this.pending = remaining;
    this.current = nextCurrent;
    return nextCurrent;
  }

  private replay(base: T, queue: PendingTx<T>[]): T {
    let state = base;
    for (const tx of queue) {
      state = tx.apply(state);
    }
    return state;
  }
}
