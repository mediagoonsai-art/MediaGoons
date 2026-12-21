// Layer 6 — AGENTS: the common lifecycle every stage worker shares.
//
// Pattern: sequential pipeline of single-purpose workers, decoupled by the file queue, with a
// supervisor (orchestrator/) owning start/stop/restart. Each worker:
//   claim → process → hand off to next stage
//   RetryableError  → back to its stage with retry_at + attempts++  (→ DLQ after maxAttempts)
//   any other Error → straight to 99_failed with error_message      (poison clip, don't loop on it)
import { config } from "../core/config.js";
import { createLogger, RetryableError, type Logger } from "../core/logger.js";
import type { Stage } from "../core/schema.js";
import type { Bundle, FileQueue } from "../queue/fileQueue.js";

export interface AgentStats {
  processed: number;
  failed: number;
  retried: number;
  lastActivity?: string;
  running: boolean;
}

export interface Agent {
  readonly name: string;
  start(): Promise<void>; // resolves when the agent stops
  stop(): void;
  stats(): AgentStats;
}

export abstract class StageWorker implements Agent {
  abstract readonly name: string;
  abstract readonly input: Stage;
  abstract readonly output: Stage;
  protected log!: Logger;
  private running = false;
  private s: AgentStats = { processed: 0, failed: 0, retried: 0, running: false };

  constructor(protected queue: FileQueue, protected pollMs = config.pollMs) {}

  /** Do this agent's one job on the claimed bundle. Mutate bundle.job and write files into bundle.dir. */
  protected abstract process(b: Bundle): Promise<void>;

  stats() {
    return { ...this.s, running: this.running };
  }
  stop() {
    this.running = false;
  }

  async start() {
    this.log = createLogger(this.name);
    this.running = true;
    this.log.info("started", { input: this.input, output: this.output });
    while (this.running) {
      const worked = await this.tick();
      if (!worked) await sleep(this.pollMs);
    }
    this.log.info("stopped");
  }

  /** Process at most one bundle. Returns true if it did any work (exported for tests). */
  async tick(): Promise<boolean> {
    if (!this.log) this.log = createLogger(this.name);
    const b = await this.queue.claim(this.input, this.name);
    if (!b) return false;
    const t0 = Date.now();
    const id = b.job.clip_id;
    try {
      await this.process(b);
      b.job.attempts = 0;
      b.job.retry_at = undefined;
      b.job.history.push({ agent: this.name, stage: this.output, at: new Date().toISOString(), ms: Date.now() - t0 });
      await this.queue.advance(b, this.output);
      this.s.processed++;
      this.log.info("done", { clip_id: id, ms: Date.now() - t0, next: this.output });
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      const isRetry = err instanceof RetryableError;
      if (!isRetry || err.countsAsAttempt) b.job.attempts += 1;
      if (isRetry && b.job.attempts < config.maxAttempts) {
        b.job.retry_at = new Date(Date.now() + (err as RetryableError).retryAfterMs).toISOString();
        b.job.history.push({ agent: this.name, stage: this.input, at: new Date().toISOString(), note: `retry: ${msg}` });
        await this.queue.release(b);
        this.s.retried++;
        this.log.warn("retry scheduled", { clip_id: id, error: msg, retry_at: b.job.retry_at });
      } else {
        b.job.error_message = `[${this.name}] ${msg}`;
        b.job.failed_stage = this.input;
        b.job.history.push({ agent: this.name, stage: "99_failed", at: new Date().toISOString(), note: msg });
        await this.queue.advance(b, "99_failed");
        this.s.failed++;
        this.log.error("moved to dead-letter queue", { clip_id: id, error: msg });
      }
    }
    this.s.lastActivity = new Date().toISOString();
    return true;
  }
}

export const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
