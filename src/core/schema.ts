// Layer 1 — CORE: the job.json contract every agent reads and appends to.
// Agents never talk to each other directly; this schema IS the interface.
import { z } from "zod";

export const STAGES = ["01_raw", "02_edited", "03_ready", "04_published", "99_failed"] as const;
export type Stage = (typeof STAGES)[number];

export const SignalScores = z.object({
  chat_velocity: z.number().min(0).max(100),
  audio_peak: z.number().min(0).max(100),
  early_engagement: z.number().min(0).max(100),
  visual_chaos: z.number().min(0).max(100),
  face_reaction: z.number().min(0).max(100),
});
export type SignalScores = z.infer<typeof SignalScores>;

export const HistoryEntry = z.object({
  agent: z.string(),
  stage: z.enum(STAGES),
  at: z.string(),
  ms: z.number().optional(),
  note: z.string().optional(),
});

export const Job = z.object({
  clip_id: z.string().regex(/^mg_\d{8}_\d{3,}$/),
  status: z.enum(STAGES),
  attempts: z.number().int().default(0),
  retry_at: z.string().optional(), // set on RetryableError; agents skip the job until then
  source: z.object({
    platform: z.enum(["twitch", "youtube", "kick", "file"]),
    streamer: z.string(),
    game: z.string().optional(),
    stream_url: z.string().optional(),
    detected_at: z.string(),
    clip_start_sec: z.number().optional(),
    clip_end_sec: z.number().optional(),
    peak_offset_sec: z.number().optional(), // where in raw.mp4 the detected moment is
  }),
  scores: SignalScores.extend({ total: z.number().min(0).max(100) }),
  tags: z.array(z.string()).default([]), // vibe/chaos tags from Scout for Agent 3
  output: z
    .object({
      duration_sec: z.number().optional(),
      format: z.string().optional(),
      transcript: z.string().optional(),
      hook_title: z.string().optional(),
      title_youtube: z.string().max(70).optional(),
      caption_tiktok: z.string().max(2200).optional(),
      caption_instagram: z.string().optional(),
      hashtags: z.record(z.string(), z.array(z.string())).optional(),
    })
    .default({}),
  publishing: z
    .object({
      youtube_id: z.string().nullable().default(null),
      tiktok_publish_id: z.string().nullable().default(null),
      instagram_id: z.string().nullable().default(null),
      published_at: z.string().nullable().default(null),
      latency_minutes: z.number().nullable().default(null),
    })
    .default({}),
  history: z.array(HistoryEntry).default([]),
  error_message: z.string().optional(),
  failed_stage: z.enum(STAGES).optional(),
});
export type Job = z.infer<typeof Job>;

let seq = 0;
export function newClipId(d = new Date()): string {
  const ymd = d.toISOString().slice(0, 10).replace(/-/g, "");
  seq = (seq + 1) % 1000;
  // time-of-day millis + per-process counter → unique across restarts, matches spec shape mg_YYYYMMDD_NNN…
  const tod = String(d.getTime() % 86_400_000).padStart(8, "0");
  return `mg_${ymd}_${tod}${String(seq).padStart(3, "0")}`;
}
