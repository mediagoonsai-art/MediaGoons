// Replay a recorded stream (a downloaded VOD) through exactly the same buffer/analysis code as live.
// Use it to back-test thresholds and check long-run behaviour on 2–3 hour recordings before going live.
//
//   MG_SOURCES=file:/path/vod.mp4                    (as fast as the machine allows, with backpressure)
//   MG_SOURCES=file:/path/vod.mp4|/path/chat.json    (+ chat replay)
//   MG_REPLAY_RATE=1                                 (real time; 4 = 4× speed)
//
// Chat log formats: TwitchDownloader JSON ({comments:[{content_offset_seconds, message:{body}}]})
// or JSON lines ({"t": seconds, "text": "..."} per line).
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { config } from "../../core/config.js";
import type { ChatMessage } from "../../signals/index.js";
import { MediaBuffer } from "./mediaBuffer.js";
import type { SignalWindow, SourceState, StreamSource } from "./types.js";
import { createLogger } from "../../core/logger.js";
import { execFile } from "node:child_process";
import { promisify } from "node:util";

const log = createLogger("replay");
const probeDuration = async (f: string) =>
  Number((await promisify(execFile)("ffprobe", ["-v", "error", "-show_entries", "format=duration", "-of", "csv=p=0", f])).stdout.trim());

export class ReplaySource implements StreamSource {
  readonly platform = "file" as const;
  private buffer: MediaBuffer;
  private chat: ChatMessage[] = [];
  private chatIdx = 0; // first message not yet older than the 5-min window
  private started = false;
  private stopped = false;
  private resumes = 0;
  private duration = 0;

  constructor(
    readonly id: string,
    private file: string,
    private chatLog?: string,
    readonly streamer = path.basename(file).replace(/\.[^.]+$/, ""),
    readonly game?: string,
    private rate = Number(process.env.MG_REPLAY_RATE ?? 0),
  ) {
    this.buffer = new MediaBuffer(path.join(config.queueRoot, ".buffer", id));
  }

  get url() {
    return `file://${this.file}`;
  }
  get state(): SourceState {
    if (this.stopped || (this.started && this.buffer.drained && !this.shouldResume())) return "ended";
    return this.started ? "live" : "starting";
  }
  get ended() {
    return this.state === "ended";
  }

  async start() {
    if (this.chatLog) this.chat = await loadChat(this.chatLog);
    this.duration = await probeDuration(this.file);
    await this.ingestFrom(0);
    this.started = true;
  }

  private ingestFrom(sec: number) {
    const seek = sec > 0 ? ["-ss", sec.toFixed(3)] : [];
    return this.buffer.startIngest([...(this.rate > 0 ? ["-readrate", String(this.rate)] : []), ...seek, "-i", this.file], undefined, true);
  }

  /** Ingest died before the end of the file (killed, crashed): pick up where it stopped, up to 5 times. */
  private shouldResume() {
    return !this.stopped && !this.buffer.lastExitClean && this.buffer.latestEnd < this.duration - 5 && this.resumes < 5;
  }

  async stop() {
    this.stopped = true;
    await this.buffer.close();
  }

  async sample(): Promise<SignalWindow | null> {
    if (this.started && this.buffer.drained && this.shouldResume()) {
      this.resumes++;
      log.warn("ingest died mid-file, resuming", { at: this.buffer.latestEnd, resumes: this.resumes });
      await this.ingestFrom(this.buffer.latestEnd);
    }
    const w = this.buffer.nextWindow();
    if (!w) return null;
    while (this.chatIdx < this.chat.length && this.chat[this.chatIdx].t <= w.now - 300) this.chatIdx++;
    const window: ChatMessage[] = [];
    for (let i = this.chatIdx; i < this.chat.length && this.chat[i].t <= w.now; i++) window.push(this.chat[i]);
    return { ...w, chat: this.chatLog ? window : undefined };
  }

  async captureClip(at: number, before: number, after: number) {
    return this.buffer.capture(at, before, after, path.join(os.tmpdir(), `mg_${this.id}_${Date.now()}.mp4`));
  }

  debug() {
    return { bufferedSegments: this.buffer.bufferedSegments, backlog: this.buffer.backlog };
  }
}

export async function loadChat(file: string): Promise<ChatMessage[]> {
  const text = await fs.readFile(file, "utf8");
  let msgs: ChatMessage[];
  try {
    const j = JSON.parse(text) as { comments?: { content_offset_seconds: number; message: { body: string } }[] };
    if (!j.comments) throw new Error("not TwitchDownloader format");
    msgs = j.comments.map((c) => ({ t: c.content_offset_seconds, text: c.message.body }));
  } catch {
    msgs = text.split("\n").filter(Boolean).map((l) => JSON.parse(l) as ChatMessage);
  }
  return msgs.sort((a, b) => a.t - b.t);
}
