// Live Twitch source.
//
//   streamlink --stdout twitch.tv/<login> best  ─pipe─▶  MediaBuffer (segments + audio/motion analysis)
//   TwitchChat (IRC, anonymous)                     ─▶  chat lines placed on the stream timeline
//   Helix (optional)                                ─▶  live status, game name, viewer-clip engagement
//
// State machine for long sessions:
//   starting → live ⇄ stalled (no new video for stallSec; ad break / buffering)
//   stalled too long (stallKillSec) → ingest killed and restarted
//   streamlink exits (stream ended, network drop) → offline → retry every offlineRetrySec
//   offline longer than offlineEndMin (0 = never) → ended
// Each ingest restart is a new buffer epoch: stream time keeps counting up, clips never splice across the gap.
import { spawn } from "node:child_process";
import os from "node:os";
import path from "node:path";
import { config } from "../../core/config.js";
import { createLogger } from "../../core/logger.js";
import type { ChatMessage } from "../../signals/index.js";
import { MediaBuffer } from "./mediaBuffer.js";
import { TwitchChat, type ChatLine } from "./twitchChat.js";
import { EngagementTracker, Helix } from "./helix.js";
import type { SignalWindow, SourceState, StreamSource } from "./types.js";

const num = (k: string, d: number) => (process.env[k] ? Number(process.env[k]) : d);

export interface TwitchOptions {
  quality: string;
  offlineRetrySec: number;
  stallSec: number;
  stallKillSec: number;
  offlineEndMin: number;
  chatShiftSec: number; // + moves chat later on the stream timeline, if your measured delay differs
  helixPollSec: number;
}

export const defaultTwitchOptions = (): TwitchOptions => ({
  quality: process.env.MG_TWITCH_QUALITY ?? "1080p60,1080p,936p60,720p60,720p,best",
  offlineRetrySec: num("MG_OFFLINE_RETRY_SEC", 60),
  stallSec: num("MG_STALL_SEC", 20),
  stallKillSec: num("MG_STALL_KILL_SEC", 90),
  offlineEndMin: num("MG_OFFLINE_END_MIN", 0),
  chatShiftSec: num("MG_CHAT_SHIFT_SEC", 0),
  helixPollSec: 60,
});

export class TwitchSource implements StreamSource {
  readonly platform = "twitch" as const;
  game?: string;
  state: SourceState = "starting";
  private log;
  private buffer: MediaBuffer;
  private chat: TwitchChat;
  private chatLines: ChatLine[] = [];
  private helix = Helix.fromEnv();
  private engagement = new EngagementTracker();
  private broadcasterId?: string;
  private stopped = false;
  private offlineSince?: number;
  private timers: NodeJS.Timeout[] = [];
  private loop?: Promise<void>;

  constructor(readonly id: string, readonly streamer: string, private opts: TwitchOptions = defaultTwitchOptions()) {
    this.log = createLogger(`twitch:${streamer}`);
    this.buffer = new MediaBuffer(path.join(config.queueRoot, ".buffer", id));
    this.chat = new TwitchChat(streamer, (l) => this.chatLines.push(l));
  }

  get url() {
    return `https://twitch.tv/${this.streamer}`;
  }
  get ended() {
    return this.state === "ended";
  }

  async start() {
    this.chat.connect();
    this.loop = this.ingestLoop();
    this.timers.push(setInterval(() => this.watchdog(), 5000));
    if (this.helix) {
      this.broadcasterId = await this.helix.userId(this.streamer).catch((e) => (this.log.warn("helix lookup failed", { error: String(e) }), undefined));
      const poll = () => void this.pollHelix();
      poll();
      this.timers.push(setInterval(poll, this.opts.helixPollSec * 1000));
    }
  }

  async stop() {
    this.stopped = true;
    this.timers.forEach(clearInterval);
    this.chat.close();
    await this.buffer.close();
    await this.loop;
    this.state = "ended";
  }

  /** Keep (re)starting streamlink → ffmpeg until stopped. */
  private async ingestLoop() {
    while (!this.stopped) {
      const extra = (process.env.MG_STREAMLINK_ARGS ?? "").split(" ").filter(Boolean); // e.g. --twitch-api-header for your own auth
      const sl = spawn("streamlink", ["--stdout", "--loglevel", "warning", "--twitch-supported-codecs", "h264", "--stream-timeout", "60", ...extra, `twitch.tv/${this.streamer}`, this.opts.quality], {
        stdio: ["ignore", "pipe", "pipe"],
      });
      let err = "";
      sl.stderr.on("data", (d) => (err = (err + d).slice(-1000)));
      const spawnFailed = new Promise<boolean>((r) => {
        sl.once("error", (e) => (this.log.error("could not start streamlink — is it installed? (pip install streamlink)", { error: String(e) }), r(true)));
        sl.once("spawn", () => r(false));
      });
      if (await spawnFailed) {
        await sleep(this.opts.offlineRetrySec * 1000);
        continue;
      }
      await this.buffer.startIngest(["-i", "pipe:0"], sl);
      await new Promise((r) => sl.once("exit", r));
      await this.buffer.stopIngest();
      if (this.stopped) break;
      if (this.state !== "offline") {
        this.offlineSince = Date.now();
        this.state = "offline";
        this.log.info("stream offline or dropped", { streamlink: err.trim().split("\n").at(-1) });
      }
      if (this.opts.offlineEndMin > 0 && Date.now() - (this.offlineSince ?? Date.now()) > this.opts.offlineEndMin * 60_000) {
        this.state = "ended";
        break;
      }
      await sleep(this.opts.offlineRetrySec * 1000);
    }
  }

  private watchdog() {
    if (this.stopped || !this.buffer.ingestRunning) return;
    const quietMs = Date.now() - (this.buffer.lastSegmentAt || Date.now());
    if (this.buffer.lastSegmentAt && quietMs < this.opts.stallSec * 1000) {
      this.state = "live";
      this.offlineSince = undefined;
    } else if (this.buffer.lastSegmentAt && quietMs > this.opts.stallKillSec * 1000) {
      this.log.warn("stalled too long, restarting ingest", { quietSec: Math.round(quietMs / 1000) });
      void this.buffer.stopIngest();
    } else if (this.buffer.lastSegmentAt) this.state = "stalled";
    // trim chat history by wall clock (keep 10 min)
    const cut = Date.now() - 10 * 60_000;
    if (this.chatLines.length && this.chatLines[0].wallMs < cut) this.chatLines = this.chatLines.filter((l) => l.wallMs >= cut);
  }

  private async pollHelix() {
    if (!this.helix) return;
    try {
      const info = await this.helix.stream(this.streamer);
      if (info.game) this.game = info.game;
      if (this.broadcasterId && info.live) this.engagement.update(await this.helix.recentClips(this.broadcasterId, Date.now() - 60 * 60_000));
    } catch (e) {
      this.log.warn("helix poll failed", { error: String(e) });
    }
  }

  async sample(): Promise<SignalWindow | null> {
    const w = this.buffer.nextWindow();
    if (!w) return null;
    const off = this.buffer.wallOffsetMs ?? 0;
    const chat: ChatMessage[] = [];
    for (const l of this.chatLines) {
      const t = (l.wallMs - off) / 1000 + this.opts.chatShiftSec;
      if (t > w.now - 300 && t <= w.now) chat.push({ t, text: l.text });
    }
    const eng = this.helix && this.broadcasterId ? this.engagement.current() : undefined;
    return { ...w, chat, ...(eng ?? {}) };
  }

  async captureClip(at: number, before: number, after: number) {
    return this.buffer.capture(at, before, after, path.join(os.tmpdir(), `mg_${this.id}_${Date.now()}.mp4`));
  }

  /** For status output / tests. */
  debug() {
    return { state: this.state, chatConnected: this.chat.connected, chatReconnects: this.chat.reconnects, bufferedSegments: this.buffer.bufferedSegments, ingestRestarts: this.buffer.ingestExits };
  }
}

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
