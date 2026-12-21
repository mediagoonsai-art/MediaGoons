// Layer 1 — CORE: one place for every tunable. Values come from env, with the spec's defaults.
import path from "node:path";

const num = (k: string, d: number) => (process.env[k] ? Number(process.env[k]) : d);

export const config = {
  queueRoot: path.resolve(process.env.MG_QUEUE_ROOT ?? "./queue"),
  dryRun: (process.env.MG_DRY_RUN ?? "true") !== "false", // never post for real unless explicitly turned off
  pollMs: num("MG_POLL_MS", 1000),
  maxAttempts: num("MG_MAX_ATTEMPTS", 3),
  maxPublishDelayHours: num("MG_MAX_PUBLISH_DELAY_H", 6), // older than this = moment has passed, don't post
  retentionDays: num("MG_RETENTION_DAYS", 7), // published/failed videos deleted after this; job.json kept
  keepRaw: process.env.MG_KEEP_RAW === "true", // raw.mp4 deleted once a clip is edited unless set

  scout: {
    threshold: num("MG_VIRALITY_THRESHOLD", 75), // spec: export clips >= 75/100
    // spec section 2, "Suggested Starting Weights" — must sum to 1
    weights: {
      chat_velocity: 0.3,
      audio_peak: 0.2,
      early_engagement: 0.2,
      visual_chaos: 0.15,
      face_reaction: 0.15,
    },
    chatWindowSec: 300, // 5-minute rolling baseline
    cooldownSec: num("MG_SCOUT_COOLDOWN", 45), // don't fire twice for the same moment
    // Chat reacts a few seconds AFTER the moment (viewers have to see it first). Each signal's peak
    // over this trailing window is combined, so a scream at t and a chat spike at t+4 count together.
    reactionWindowSec: num("MG_REACTION_WINDOW_SEC", 10),
    // Clips per day across all sources. Default stays under TikTok's ~15 posts/day/account.
    dailyBudget: num("MG_DAILY_CLIP_BUDGET", 12),
    // As the budget is used up, the threshold rises linearly from `threshold` to this.
    thresholdCeiling: num("MG_THRESHOLD_CEILING", 92),
  },

  editor: {
    width: 1080,
    height: 1920,
    fps: 30,
    hookWithinSec: 1.5,
  },

  limits: {
    youtube: { insertsPerDay: 100, unitsPerDay: 10_000 },
    tiktok: { initPerMin: 6, postsPerDayPerAccount: 15, unauditedMaxUsers: 5 },
    backoffMinutes: [30, 60, 120], // spec: TikTok retry backoff
  },
} as const;

export type Config = typeof config;
