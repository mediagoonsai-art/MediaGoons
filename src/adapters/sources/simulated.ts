// Simulated stream for demos and tests: calm baseline with scripted "hype moments".
// Clips are generated with ffmpeg test patterns (16:9 + tone) so Editor has real video to cut.
import { execFile } from "node:child_process";
import { promisify } from "node:util";
import os from "node:os";
import path from "node:path";
import type { SignalWindow, SourceState, StreamSource } from "./types.js";
import type { ChatMessage } from "../../signals/index.js";

const run = promisify(execFile);

export class SimulatedSource implements StreamSource {
  readonly platform = "twitch" as const;
  readonly url: string;
  ended = false;
  get state(): SourceState {
    return this.ended ? "ended" : "live";
  }
  private t = 0;
  private chat: ChatMessage[] = [];
  private audio: number[] = [];

  constructor(
    readonly id: string,
    readonly streamer: string,
    readonly game = "Just Chatting",
    private hypeAt: number[] = [400, 760], // stream-seconds where something big happens
    private lengthSec = 900,
    private stepSec = 5, // each sample() advances the fake clock this much
  ) {
    this.url = `sim://${streamer}`;
  }

  async start() {}
  async stop() {
    this.ended = true;
  }

  private hypeLevel(t: number) {
    return Math.max(0, ...this.hypeAt.map((h) => (Math.abs(t - h) < 15 ? 1 - Math.abs(t - h) / 15 : 0)));
  }

  async sample(): Promise<SignalWindow | null> {
    if (this.ended) return null;
    const from = this.t;
    this.t += this.stepSec;
    if (this.t >= this.lengthSec) this.ended = true;
    for (let s = from; s < this.t; s += 0.1) {
      const h = this.hypeLevel(s);
      if (Math.random() < 0.08 + h * 2.5) this.chat.push({ t: s, text: h > 0.3 ? pick(["KEKW", "NO WAY", "clip it", "💀💀", "OMG"]) : pick(["hi", "lol", "gg", "nice"]) });
      this.audio.push(-30 + Math.random() * 3 + h * 24);
    }
    this.chat = this.chat.filter((m) => m.t > this.t - 300);
    this.audio = this.audio.slice(-3000);
    const h = this.hypeLevel(this.t);
    return {
      now: this.t,
      chat: this.chat,
      audioDbfs: this.audio,
      frameDiffs: Array.from({ length: 30 }, (_, i) => 6 + Math.random() * 4 + (i > 20 ? h * 45 : h * 10)),
      sceneCuts: Math.round(h * 4),
      windowSec: this.stepSec,
      faceLandmarkDelta: Array.from({ length: 30 }, () => 0.01 + h * 0.17 * Math.random()),
      expression: { surprise: h * 0.9, laugh: h * 0.6 },
      clipViewsPerMin: h > 0.5 ? 40 * h : undefined,
      peerClipViewsPerMin: [6, 9, 12, 5],
    };
  }

  async captureClip(at: number, before: number, after: number) {
    const out = path.join(os.tmpdir(), `mg_sim_${this.id}_${Date.now()}.mp4`);
    const dur = before + after;
    await run("ffmpeg", [
      "-y", "-loglevel", "error",
      "-f", "lavfi", "-i", `testsrc2=size=1920x1080:rate=30:duration=${dur}`,
      "-f", "lavfi", "-i", `sine=frequency=440:duration=${dur}`,
      "-c:v", "libx264", "-preset", "veryfast", "-pix_fmt", "yuv420p", "-c:a", "aac", "-shortest", out,
    ]);
    return { path: out, startSec: at - before, endSec: at + after };
  }
}

const pick = <T>(xs: T[]) => xs[Math.floor(Math.random() * xs.length)];
