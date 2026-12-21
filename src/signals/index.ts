// Layer 3 — SIGNALS: the 5-signal detector, as pure functions with no I/O.
// Keeping them pure means you can unit-test, back-test on recorded VODs and retune weights
// without touching the agents. Each returns 0–100.
import type { SignalScores } from "../core/schema.js";

const clamp = (x: number) => Math.max(0, Math.min(100, x));
/** Maps "how many times above baseline" to 0–100: 1× → 0, 2× → 50, 4× → 75, 10× → 90. */
export const ratioToScore = (ratio: number) => (ratio <= 1 ? 0 : clamp(100 * (1 - 1 / ratio)));

// ---- 1. Chat reaction velocity (30%) ---------------------------------------------------------
export interface ChatMessage {
  t: number; // seconds
  text: string;
}
export const HYPE = ["pog", "poggers", "kekw", "lul", "omg", "clip it", "clip that", "no way", "wtf", "😂", "💀", "🔥", "w", "insane"];

export function chatVelocity(msgs: ChatMessage[], now: number, burstSec = 10, baselineSec = 300): number {
  const inWindow = (from: number) => msgs.filter((m) => m.t > now - from && m.t <= now);
  const burst = inWindow(burstSec);
  const base = inWindow(baselineSec);
  const burstRate = burst.length / burstSec;
  const baseRate = Math.max(base.length / baselineSec, 0.05); // floor so a quiet chat doesn't divide by ~0
  const hypeShare = burst.length ? burst.filter((m) => isHype(m.text)).length / burst.length : 0;
  return clamp(ratioToScore(burstRate / baseRate) * (0.8 + 0.4 * hypeShare));
}
export function isHype(text: string) {
  const t = ` ${text.toLowerCase()} `;
  return HYPE.some((k) => t.includes(` ${k} `) || (k.length > 2 && t.includes(k))) || /([A-Z]{4,})|(!{3,})/.test(text);
}

// ---- 2. Audio volume / dB peaks (20%) --------------------------------------------------------
/** samples: loudness in dBFS per ~100ms. Compares the recent peak to the rolling median. */
export function audioPeak(dbfs: number[], recent = 20): number {
  if (dbfs.length < recent + 5) return 0;
  const base = median(dbfs.slice(0, -recent));
  const peak = Math.max(...dbfs.slice(-recent));
  const jumpDb = peak - base; // +6 dB ≈ twice as loud
  return clamp((jumpDb / 18) * 100); // +18 dB jump or more → 100
}

// ---- 3. Early engagement velocity (20%) ------------------------------------------------------
/** Views/min of a fresh clip (first 2–10 min) vs other clips from the same stream window. */
export function earlyEngagement(clipViewsPerMin: number, peerViewsPerMin: number[]): number {
  if (!peerViewsPerMin.length) return clipViewsPerMin > 0 ? 50 : 0;
  return ratioToScore(clipViewsPerMin / Math.max(median(peerViewsPerMin), 0.1));
}

// ---- 4. Visual chaos & gameplay intensity (15%) ----------------------------------------------
/** frameDiffs: mean abs pixel delta per frame (0–255). sceneCuts: cuts in the window. */
export function visualChaos(frameDiffs: number[], sceneCuts: number, windowSec: number): number {
  if (!frameDiffs.length) return 0;
  const motion = clamp((mean(frameDiffs) / 40) * 100); // ~40 avg delta = very busy screen
  const cutsPerSec = sceneCuts / Math.max(windowSec, 1);
  const cuts = clamp(cutsPerSec * 100);
  // silence-to-chaos: last third much busier than first third
  const third = Math.max(1, Math.floor(frameDiffs.length / 3));
  const jump = ratioToScore(mean(frameDiffs.slice(-third)) / Math.max(mean(frameDiffs.slice(0, third)), 1));
  return clamp(0.5 * motion + 0.2 * cuts + 0.3 * jump);
}

// ---- 5. Streamer facial expression (15%) -----------------------------------------------------
/** landmarkDelta: per-frame normalised face-landmark movement (0–1), e.g. from MediaPipe Face Mesh.
 *  expression: optional classifier probabilities for surprise/anger/laughter (0–1). */
export function faceReaction(landmarkDelta: number[], expression?: { surprise?: number; anger?: number; laugh?: number }): number {
  if (!landmarkDelta.length) return 0;
  const movement = clamp((Math.max(...landmarkDelta) / 0.15) * 100);
  const expr = expression ? Math.max(expression.surprise ?? 0, expression.anger ?? 0, expression.laugh ?? 0) * 100 : movement;
  return clamp(0.5 * movement + 0.5 * expr);
}

// ---- Composite -------------------------------------------------------------------------------
/**
 * Weighted mean over the signals the source can actually measure. If a source has no facecam model,
 * the face weight is shared out over the others instead of silently capping the score at 85.
 */
export function composite(s: SignalScores, w: Record<keyof SignalScores, number>, available?: (keyof SignalScores)[]): number {
  const keys = (available ?? (Object.keys(w) as (keyof SignalScores)[])).filter((k) => w[k] > 0);
  const sum = keys.reduce((a, k) => a + w[k], 0);
  if (!sum) return 0;
  return Math.round(keys.reduce((t, k) => t + s[k] * (w[k] / sum), 0));
}

/** Simple tags for Agent 3, derived from which signals fired. */
export function vibeTags(s: SignalScores): string[] {
  const tags: string[] = [];
  if (s.chat_velocity >= 80) tags.push("chat_explosion");
  if (s.audio_peak >= 80) tags.push("screaming");
  if (s.visual_chaos >= 80) tags.push("chaos");
  if (s.face_reaction >= 80) tags.push("big_reaction");
  if (s.early_engagement >= 80) tags.push("already_trending");
  return tags;
}

function mean(xs: number[]) {
  return xs.reduce((a, b) => a + b, 0) / (xs.length || 1);
}
function median(xs: number[]) {
  const s = [...xs].sort((a, b) => a - b);
  const m = Math.floor(s.length / 2);
  return s.length % 2 ? s[m] : (s[m - 1] + s[m]) / 2;
}
