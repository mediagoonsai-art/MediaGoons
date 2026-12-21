// Layer 1 — CORE: structured JSON-lines logging so every agent's output is greppable by clip_id.
type Level = "debug" | "info" | "warn" | "error";
const order: Record<Level, number> = { debug: 10, info: 20, warn: 30, error: 40 };
const min = order[(process.env.MG_LOG_LEVEL as Level) ?? "info"] ?? 20;

export function createLogger(component: string) {
  const log = (level: Level, msg: string, fields: Record<string, unknown> = {}) => {
    if (order[level] < min) return;
    const line = JSON.stringify({ t: new Date().toISOString(), level, component, msg, ...fields });
    (level === "error" ? console.error : console.log)(line);
  };
  return {
    debug: (m: string, f?: Record<string, unknown>) => log("debug", m, f),
    info: (m: string, f?: Record<string, unknown>) => log("info", m, f),
    warn: (m: string, f?: Record<string, unknown>) => log("warn", m, f),
    error: (m: string, f?: Record<string, unknown>) => log("error", m, f),
  };
}
export type Logger = ReturnType<typeof createLogger>;

/** Errors an agent can throw to say "try again later" rather than "this clip is broken". */
export class RetryableError extends Error {
  /** countsAsAttempt=false for "wait your turn" errors (platform caps) that say nothing about the clip itself. */
  constructor(message: string, public retryAfterMs = 60_000, public countsAsAttempt = true) {
    super(message);
    this.name = "RetryableError";
  }
}
