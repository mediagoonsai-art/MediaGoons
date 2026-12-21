// Agent 1 — SCOUT (detection & selection). The only producer: watches StreamSources, scores
// every window with the 5 signals and exports a bundle to 01_raw when total ≥ the live threshold.
//
// Long-stream behaviour:
//   • daily budget — the threshold rises as the day's clip budget is used, so a 12-hour stream
//     spends its posts on the best moments instead of the first ones (and never outruns platform caps)
//   • captures run in the background, so waiting for the 10s after a peak never pauses scoring
//   • a source that dies or goes offline is logged once per state change, not once per second
import fs from "node:fs/promises";
import path from "node:path";
import { config } from "../core/config.js";
import { createLogger, type Logger } from "../core/logger.js";
import { newClipId, type Job, type SignalScores } from "../core/schema.js";
import * as sig from "../signals/index.js";
import type { FileQueue } from "../queue/fileQueue.js";
import type { SignalWindow, SourceState, StreamSource } from "../adapters/sources/types.js";
import { sleep, type Agent, type AgentStats } from "./base.js";

export function scoreWindow(w: SignalWindow): { scores: SignalScores; available: (keyof SignalScores)[] } {
  const available: (keyof SignalScores)[] = [];
  const use = (k: keyof SignalScores, ok: boolean, f: () => number) => {
    if (!ok) return 0;
    available.push(k);
    return Math.round(f());
  };
  const scores: SignalScores = {
    chat_velocity: use("chat_velocity", !!w.chat, () => sig.chatVelocity(w.chat!, w.now)),
    audio_peak: use("audio_peak", !!w.audioDbfs?.length, () => sig.audioPeak(w.audioDbfs!)),
    early_engagement: use("early_engagement", w.peerClipViewsPerMin !== undefined, () =>
      w.clipViewsPerMin === undefined ? 0 : sig.earlyEngagement(w.clipViewsPerMin, w.peerClipViewsPerMin!),
    ),
    visual_chaos: use("visual_chaos", !!w.frameDiffs?.length, () => sig.visualChaos(w.frameDiffs!, w.sceneCuts ?? 0, w.windowSec)),
    face_reaction: use("face_reaction", !!w.faceLandmarkDelta?.length, () => sig.faceReaction(w.faceLandmarkDelta!, w.expression)),
  };
  return { scores, available };
}

/** Persisted per-day export counter, so restarting mid-stream doesn't reset the budget. */
export class ClipBudget {
  private file: string;
  constructor(root: string, private budget = config.scout.dailyBudget) {
    this.file = path.join(root, ".state", "scout_budget.json");
  }
  private today() {
    return new Date().toISOString().slice(0, 10);
  }
  async used(): Promise<number> {
    const s = JSON.parse(await fs.readFile(this.file, "utf8").catch(() => "{}"));
    return s.day === this.today() ? s.count : 0;
  }
  async spend() {
    const n = (await this.used()) + 1;
    await fs.mkdir(path.dirname(this.file), { recursive: true });
    await fs.writeFile(this.file, JSON.stringify({ day: this.today(), count: n }));
  }
  /** Threshold rises linearly from the base to the ceiling as the budget is spent; Infinity once it's gone. */
  async threshold(): Promise<number> {
    const used = await this.used();
    if (used >= this.budget) return Infinity;
    const { threshold: lo, thresholdCeiling: hi } = config.scout;
    return Math.round(lo + (hi - lo) * (used / this.budget));
  }
}

export class ScoutAgent implements Agent {
  readonly name = "scout";
  private running = false;
  private log: Logger = createLogger("scout");
  private s: AgentStats = { processed: 0, failed: 0, retried: 0, running: false };
  private lastFire = new Map<string, number>(); // source id → stream time of last export
  private lastState = new Map<string, SourceState>();
  private captures = new Set<Promise<unknown>>();
  private recent = new Map<string, { t: number; s: SignalScores }[]>(); // per-source trailing scores
  private budget: ClipBudget;

  constructor(
    private queue: FileQueue,
    private sources: StreamSource[],
    private opts = { beforeSec: 20, afterSec: 10, idleMs: config.pollMs },
  ) {
    this.budget = new ClipBudget(queue.root);
  }

  stats() {
    return { ...this.s, running: this.running };
  }
  stop() {
    this.running = false;
  }

  async start() {
    this.running = true;
    await Promise.all(this.sources.map((s) => s.start()));
    this.log.info("watching", { sources: this.sources.map((s) => s.streamer), threshold: await this.budget.threshold(), dailyBudget: config.scout.dailyBudget });
    while (this.running && this.sources.some((s) => !s.ended)) {
      let gotData = false;
      for (const src of this.sources.filter((s) => !s.ended)) {
        this.noteState(src);
        try {
          const w = await src.sample();
          if (!w) continue;
          gotData = true;
          await this.evaluate(src, w);
        } catch (e) {
          this.s.failed++;
          this.log.error("source error", { source: src.id, error: String(e) });
        }
      }
      if (!gotData) await sleep(this.opts.idleMs); // only idle when every source is caught up
    }
    await Promise.allSettled([...this.captures]); // let in-flight captures finish
    await Promise.all(this.sources.map((s) => s.stop()));
    this.running = false;
    this.log.info("all sources ended");
  }

  private noteState(src: StreamSource) {
    if (this.lastState.get(src.id) === src.state) return;
    this.lastState.set(src.id, src.state);
    this.log.info("source state", { source: src.id, streamer: src.streamer, state: src.state });
  }

  /** Score a window; if it qualifies, start a background capture. Returns the capture promise (for tests). */
  async evaluate(src: StreamSource, w: SignalWindow): Promise<Promise<Job | null> | null> {
    const { scores: now, available } = scoreWindow(w);
    const hist = (this.recent.get(src.id) ?? []).filter((h) => h.t > w.now - config.scout.reactionWindowSec);
    hist.push({ t: w.now, s: now });
    this.recent.set(src.id, hist);
    // each signal's best value inside the reaction window
    const scores = { ...now };
    for (const k of Object.keys(scores) as (keyof SignalScores)[]) scores[k] = Math.max(...hist.map((h) => h.s[k]));
    // the moment itself = where the on-stream signals (audio/visual/face) peaked, not where chat caught up
    const onStream = (s: SignalScores) => s.audio_peak + s.visual_chaos + s.face_reaction;
    const peakVal = Math.max(...hist.map((h) => onStream(h.s)));
    const at = hist.find((h) => onStream(h.s) >= 0.9 * peakVal)!.t; // earliest near-peak window = start of the moment
    const total = sig.composite(scores, config.scout.weights, available);
    const threshold = await this.budget.threshold();
    this.log.debug("window", { source: src.id, t: w.now, at, total, threshold, ...scores });
    if (total < threshold) return null;
    const last = this.lastFire.get(src.id);
    if (last !== undefined && at - last < config.scout.cooldownSec) return null; // same moment, already clipped
    this.lastFire.set(src.id, at);
    await this.budget.spend(); // reserve now so parallel moments can't overspend

    const p = this.export(src, at, scores, total).catch((e) => {
      this.s.failed++;
      this.log.error("capture failed", { source: src.id, at, error: String(e) });
      return null;
    });
    this.captures.add(p);
    void p.finally(() => this.captures.delete(p));
    return p;
  }

  private async export(src: StreamSource, at: number, scores: SignalScores, total: number): Promise<Job> {
    const detectedAt = new Date().toISOString(); // latency is measured from detection, not from capture end
    const clip = await src.captureClip(at, this.opts.beforeSec, this.opts.afterSec);
    const job: Job = {
      clip_id: newClipId(),
      status: "01_raw",
      attempts: 0,
      source: {
        platform: src.platform,
        streamer: src.streamer,
        game: src.game,
        stream_url: src.url,
        detected_at: detectedAt,
        clip_start_sec: clip.startSec,
        clip_end_sec: clip.endSec,
        peak_offset_sec: Math.max(0, at - clip.startSec),
      },
      scores: { total, ...scores },
      tags: sig.vibeTags(scores),
      output: {},
      publishing: { youtube_id: null, tiktok_publish_id: null, instagram_id: null, published_at: null, latency_minutes: null },
      history: [{ agent: this.name, stage: "01_raw", at: new Date().toISOString(), note: `stream t=${at.toFixed(1)}s` }],
    };
    await this.queue.publishNew(job, { "raw.mp4": clip.path });
    this.s.processed++;
    this.s.lastActivity = new Date().toISOString();
    this.log.info("clip exported", { clip_id: job.clip_id, streamer: src.streamer, total, tags: job.tags, budgetUsed: await this.budget.used() });
    return job;
  }
}
