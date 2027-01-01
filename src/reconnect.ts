export type ConnectionState = 'connected' | 'reconnecting' | 'disconnected';

export interface ReconnectOptions {
  baseDelayMs?: number;
  maxDelayMs?: number;
  factor?: number;
  maxRetries?: number;
  jitterRatio?: number;
  random?: () => number;
}

export type ReconnectDecision =
  | { allowed: true; attempt: number; delayMs: number; state: 'reconnecting' }
  | { allowed: false; attempt: number; delayMs: null; state: 'disconnected' };

export class ReconnectController {
  private readonly baseDelayMs: number;
  private readonly maxDelayMs: number;
  private readonly factor: number;
  private readonly maxRetries: number;
  private readonly jitterRatio: number;
  private readonly random: () => number;
  private currentState: ConnectionState = 'connected';
  private retryCount = 0;

  constructor(options: ReconnectOptions = {}) {
    const baseDelayMs = options.baseDelayMs ?? 250;
    const maxDelayMs = options.maxDelayMs ?? 10_000;
    const factor = options.factor ?? 2;
    const maxRetries = options.maxRetries ?? 5;
    const jitterRatio = options.jitterRatio ?? 0.2;
    const random = options.random ?? Math.random;

    if (!Number.isFinite(baseDelayMs) || baseDelayMs < 0) {
      throw new RangeError('baseDelayMs must be a non-negative finite number');
    }
    if (!Number.isFinite(maxDelayMs) || maxDelayMs < baseDelayMs) {
      throw new RangeError('maxDelayMs must be a finite number >= baseDelayMs');
    }
    if (!Number.isFinite(factor) || factor < 1) {
      throw new RangeError('factor must be a finite number >= 1');
    }
    if (!Number.isInteger(maxRetries) || maxRetries < 0) {
      throw new RangeError('maxRetries must be a non-negative integer');
    }
    if (!Number.isFinite(jitterRatio) || jitterRatio < 0 || jitterRatio > 1) {
      throw new RangeError('jitterRatio must be between 0 and 1');
    }

    this.baseDelayMs = baseDelayMs;
    this.maxDelayMs = maxDelayMs;
    this.factor = factor;
    this.maxRetries = maxRetries;
    this.jitterRatio = jitterRatio;
    this.random = random;
  }

  get state(): ConnectionState {
    return this.currentState;
  }

  get attempts(): number {
    return this.retryCount;
  }

  nextAttempt(): ReconnectDecision {
    if (this.retryCount >= this.maxRetries) {
      this.currentState = 'disconnected';
      return {
        allowed: false,
        attempt: this.retryCount,
        delayMs: null,
        state: 'disconnected',
      };
    }

    const exp = Math.min(this.maxDelayMs, this.baseDelayMs * this.factor ** this.retryCount);
    const spread = exp * this.jitterRatio;
    const jitter = (this.random() * 2 - 1) * spread;
    const delayMs = Math.max(0, Math.min(this.maxDelayMs, Math.round(exp + jitter)));

    this.retryCount++;
    this.currentState = 'reconnecting';
    return {
      allowed: true,
      attempt: this.retryCount,
      delayMs,
      state: 'reconnecting',
    };
  }

  onConnected(): void {
    this.reset();
  }

  reset(): void {
    this.currentState = 'connected';
    this.retryCount = 0;
  }
}
