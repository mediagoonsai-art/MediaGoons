// Layer 7 — ORCHESTRATION: the supervisor. It doesn't route clips (the queue does that); it owns
// agent lifecycles: crash recovery at boot, restarting a dead agent with backoff, a status heartbeat,
// and graceful shutdown so no clip is left half-claimed.
import { config } from "../core/config.js";
import { createLogger } from "../core/logger.js";
import { FileQueue } from "../queue/fileQueue.js";
import type { Agent } from "../agents/base.js";
import { sleep } from "../agents/base.js";

export class Supervisor {
  private log = createLogger("supervisor");
  private stopping = false;
  private heartbeat?: NodeJS.Timeout;

  private janitor?: NodeJS.Timeout;

  constructor(
    public queue: FileQueue,
    private agents: Agent[],
    private opts = { heartbeatMs: 15_000, maxRestarts: 5, stableMs: 10 * 60_000, janitorMs: 60 * 60_000 },
  ) {}

  async run(): Promise<void> {
    await this.queue.init();
    const recovered = await this.queue.recoverOrphans();
    if (recovered) this.log.warn("recovered orphaned clips from a previous crash", { recovered });
    this.log.info("starting pipeline", { agents: this.agents.map((a) => a.name), queue: config.queueRoot, dryRun: config.dryRun });

    const onSignal = () => this.shutdown();
    process.once("SIGINT", onSignal);
    process.once("SIGTERM", onSignal);
    this.heartbeat = setInterval(() => void this.status(), this.opts.heartbeatMs);
    const clean = async () => {
      const freed = await this.queue.prune(config.retentionDays).catch(() => 0);
      if (freed) this.log.info("pruned old clip videos", { mb: Math.round(freed / 1e6), olderThanDays: config.retentionDays });
    };
    void clean();
    this.janitor = setInterval(() => void clean(), this.opts.janitorMs);

    await Promise.all(this.agents.map((a) => this.supervise(a)));
    clearInterval(this.heartbeat);
    clearInterval(this.janitor);
    process.off("SIGINT", onSignal);
    process.off("SIGTERM", onSignal);
  }

  /**
   * Keep one agent alive: restart on crash with exponential backoff. The restart budget only counts
   * crashes that happen close together — an agent that ran stably for `stableMs` gets a fresh budget,
   * so a few blips spread over a 12-hour stream can't take it down for good.
   */
  private async supervise(a: Agent) {
    let restarts = 0;
    while (!this.stopping) {
      const startedAt = Date.now();
      try {
        await a.start();
        return; // clean exit (stopped, or Scout's sources ended)
      } catch (e) {
        if (Date.now() - startedAt > this.opts.stableMs) restarts = 0;
        restarts++;
        this.log.error("agent crashed", { agent: a.name, error: String(e), restarts });
        if (restarts > this.opts.maxRestarts) {
          this.log.error("agent exceeded restart budget; leaving it down", { agent: a.name });
          return;
        }
        await sleep(Math.min(30_000, 1000 * 2 ** restarts));
      }
    }
  }

  async status() {
    const counts = await this.queue.counts();
    this.log.info("heartbeat", { queue: counts, agents: Object.fromEntries(this.agents.map((a) => [a.name, a.stats()])) });
    return counts;
  }

  shutdown() {
    if (this.stopping) return;
    this.stopping = true;
    this.log.info("shutting down — agents will finish their current clip");
    for (const a of this.agents) a.stop();
  }
}
