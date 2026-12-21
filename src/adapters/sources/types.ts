// Layer 4 — ADAPTERS (input side). A StreamSource turns a live stream into raw signal data
// and can cut a clip around a moment. Scout only ever sees this interface.
import type { ChatMessage } from "../../signals/index.js";

/**
 * One step of stream time. Signals a source can't measure are left undefined and Scout
 * scores over the rest. All times are STREAM time in seconds (not wall clock), so clips
 * stay in sync with chat even after hours of buffering drift.
 */
export interface SignalWindow {
  now: number; // stream time at the end of this window
  windowSec: number;
  chat?: ChatMessage[]; // last ≥5 minutes
  audioDbfs?: number[]; // ~10 samples/sec, rolling history (≥ a few minutes)
  frameDiffs?: number[]; // per-frame motion in this window, 0–255 scale
  sceneCuts?: number;
  faceLandmarkDelta?: number[];
  expression?: { surprise?: number; anger?: number; laugh?: number };
  clipViewsPerMin?: number; // fastest-growing viewer-made clip from the last 10 min
  peerClipViewsPerMin?: number[];
}

export type SourceState = "starting" | "live" | "stalled" | "offline" | "ended";

export interface StreamSource {
  readonly id: string;
  readonly platform: "twitch" | "youtube" | "kick" | "file";
  readonly streamer: string;
  readonly game?: string;
  readonly url?: string;
  start(): Promise<void>;
  stop(): Promise<void>;
  /** Next unseen window, or null if no new data yet. Sources queue windows so none are skipped. */
  sample(): Promise<SignalWindow | null>;
  /** Write an mp4 covering [at - before, at + after] (waits for the future part) and return it. */
  captureClip(at: number, beforeSec: number, afterSec: number): Promise<{ path: string; startSec: number; endSec: number }>;
  readonly state: SourceState;
  readonly ended: boolean;
}
