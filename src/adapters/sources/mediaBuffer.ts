// Rolling media buffer shared by the live Twitch source and the replay (file) source.
//
//   ingest ffmpeg  ──▶  <dir>/e<epoch>/seg_000123.ts  + segments.csv (one line per finished segment)
//   poll csv       ──▶  analyse each new segment (loudness every 100ms, per-frame motion, scene cuts)
//   sample()       ──▶  one SignalWindow per segment, in order, none skipped
//   captureClip()  ──▶  wait for the after-part, concat the covering segments (stream copy, ~instant)
//   cleanup        ──▶  delete segments older than bufferSec behind what Scout has consumed (unless pinned)
//
// "Epochs": every time ingest restarts (stream dropped, went offline and came back) a new epoch folder
// starts and stream time continues from where the last one ended, so time never jumps backwards.
// Clips never span two epochs (that would splice across a gap).
import { spawn, execFile, type ChildProcess } from "node:child_process";
import { promisify } from "node:util";
import fs from "node:fs/promises";
import path from "node:path";
import { createLogger } from "../../core/logger.js";
import type { SignalWindow } from "./types.js";

const run = promisify(execFile);
const log = createLogger("media-buffer");

interface Segment {
  file: string;
  epoch: number;
  start: number; // stream time
  end: number;
  wallDone: number; // ms, when we saw it finish
}

export interface BufferOptions {
  segmentSec: number;
  bufferSec: number; // how much history to keep behind Scout
  audioHistory: number; // loudness samples kept (10/sec)
  maxBacklog: number; // file mode: pause ingest when this many segments are waiting
}

export class MediaBuffer {
  private segments: Segment[] = [];
  private toAnalyse: Segment[] = [];
  private windows: SignalWindow[] = [];
  private audio: number[] = [];
  private pinned = new Map<string, number>();
  private epoch = -1;
  private timeBase = 0;
  private csvOffset = 0;
  private ingest?: ChildProcess;
  private feeder?: ChildProcess;
  private pollTimer?: NodeJS.Timeout;
  private analysing = false;
  private paused = false;
  private consumedUpTo = 0;
  /** wall-clock ms minus stream-time ms, smoothed. Used to place chat messages on the stream timeline. */
  wallOffsetMs?: number;
  lastSegmentAt = 0; // wall ms of the most recent finished segment
  ingestRunning = false;
  ingestExits = 0;
  lastExitClean = true; // false if the last ingest died from a signal or error

  constructor(
    readonly dir: string,
    private opts: BufferOptions = { segmentSec: 2, bufferSec: 180, audioHistory: 3000, maxBacklog: 30 },
  ) {}

  get latestEnd() {
    return this.segments.at(-1)?.end ?? this.timeBase;
  }
  get backlog() {
    return this.toAnalyse.length + this.windows.length;
  }
  get bufferedSegments() {
    return this.segments.length;
  }

  /**
   * Start a new ingest epoch. `input` are ffmpeg input args (e.g. ["-readrate","4","-i",file]),
   * or ["-i","pipe:0"] with `feeder` being a process (streamlink) whose stdout is the stream.
   */
  async startIngest(input: string[], feeder?: ChildProcess, pausable = false) {
    this.epoch += 1;
    this.timeBase = this.latestEnd;
    this.csvOffset = 0;
    const edir = this.epochDir();
    await fs.mkdir(edir, { recursive: true });
    const args = [
      "-hide_banner", "-loglevel", "error", "-nostdin",
      ...input,
      "-map", "0:v:0", "-map", "0:a:0?", "-c", "copy",
      "-f", "segment", "-segment_time", String(this.opts.segmentSec), "-reset_timestamps", "1",
      "-segment_list", path.join(edir, "segments.csv"), "-segment_list_type", "csv",
      path.join(edir, "seg_%06d.ts"),
    ];
    const ff = spawn("ffmpeg", args, { stdio: [feeder ? "pipe" : "ignore", "ignore", "pipe"] });
    if (feeder?.stdout && ff.stdin) {
      feeder.stdout.pipe(ff.stdin);
      ff.stdin.on("error", () => {}); // EPIPE when ffmpeg exits first
      feeder.on("exit", () => ff.stdin?.end());
    }
    this.ingest = ff;
    this.feeder = feeder;
    this.ingestRunning = true;
    let stderr = "";
    ff.stderr?.on("data", (d) => (stderr = (stderr + d).slice(-2000)));
    ff.on("exit", (code, signal) => {
      this.ingestExits += 1;
      this.lastExitClean = code === 0 && !signal;
      if (code || signal) log.warn("ingest exited", { code, signal, stderr: stderr.trim().slice(-500) });
      // read the final segment(s) BEFORE reporting stopped, or a replay could look "drained" too early
      void this.pollCsv().finally(() => (this.ingestRunning = false));
    });
    if (!this.pollTimer) {
      this.pollTimer = setInterval(() => void this.tick(pausable), 500);
      this.pollTimer.unref(); // never keep the process alive on its own
    }
  }

  async stopIngest() {
    this.feeder?.kill("SIGTERM");
    if (this.ingest && this.ingestRunning) {
      if (this.paused) this.ingest.kill("SIGCONT");
      this.ingest.kill("SIGTERM");
      await new Promise((r) => this.ingest!.once("exit", r));
      while (this.ingestRunning) await sleep(50);
    }
  }

  async close() {
    await this.stopIngest();
    clearInterval(this.pollTimer);
    this.pollTimer = undefined;
  }

  /** Next analysed window, or null. Advances the "consumed" mark used for cleanup. */
  nextWindow(): SignalWindow | null {
    const w = this.windows.shift() ?? null;
    if (w) this.consumedUpTo = w.now;
    return w;
  }

  /** True once ingest has stopped and every finished segment has been analysed and consumed. */
  get drained() {
    return !this.ingestRunning && !this.analysing && this.toAnalyse.length === 0 && this.windows.length === 0;
  }

  private epochDir(e = this.epoch) {
    return path.join(this.dir, `e${e}`);
  }

  private async tick(pausable: boolean) {
    await this.pollCsv();
    void this.analyse();
    await this.cleanup();
    // Backpressure for replays: SIGSTOP ffmpeg while the analyser/Scout catch up, so a 3-hour VOD
    // doesn't get dumped to disk in five minutes. Never used live (pausing would desync).
    if (pausable && this.ingest && this.ingestRunning) {
      const over = this.backlog > this.opts.maxBacklog;
      if (over && !this.paused) (this.ingest.kill("SIGSTOP"), (this.paused = true));
      else if (!over && this.paused) (this.ingest.kill("SIGCONT"), (this.paused = false));
    }
  }

  private async pollCsv() {
    const csv = path.join(this.epochDir(), "segments.csv");
    let text: string;
    try {
      const fh = await fs.open(csv, "r");
      const { size } = await fh.stat();
      if (size <= this.csvOffset) return void (await fh.close());
      const buf = Buffer.alloc(size - this.csvOffset);
      await fh.read(buf, 0, buf.length, this.csvOffset);
      await fh.close();
      text = buf.toString("utf8");
      const lastNl = text.lastIndexOf("\n");
      if (lastNl < 0) return;
      text = text.slice(0, lastNl + 1);
      this.csvOffset += Buffer.byteLength(text);
    } catch {
      return;
    }
    const now = Date.now();
    for (const line of text.split("\n").filter(Boolean)) {
      const [file, s, e] = line.split(",");
      const seg: Segment = { file: path.join(this.epochDir(), file), epoch: this.epoch, start: this.timeBase + Number(s), end: this.timeBase + Number(e), wallDone: now };
      this.segments.push(seg);
      this.toAnalyse.push(seg);
      this.lastSegmentAt = now;
      const off = now - seg.end * 1000;
      this.wallOffsetMs = this.wallOffsetMs === undefined ? off : 0.9 * this.wallOffsetMs + 0.1 * off;
    }
  }

  private async analyse() {
    if (this.analysing) return;
    this.analysing = true;
    try {
      while (this.toAnalyse.length) {
        const seg = this.toAnalyse[0];
        const w = await analyseSegment(seg.file, seg.end, seg.end - seg.start).catch((e) => {
          log.warn("segment analysis failed", { file: seg.file, error: String(e) });
          return null;
        });
        this.toAnalyse.shift();
        if (!w) continue;
        this.audio.push(...w.audio);
        if (this.audio.length > this.opts.audioHistory) this.audio.splice(0, this.audio.length - this.opts.audioHistory);
        this.windows.push({ now: seg.end, windowSec: seg.end - seg.start, audioDbfs: w.audio.length ? [...this.audio] : undefined, frameDiffs: w.frameDiffs, sceneCuts: w.sceneCuts });
      }
    } finally {
      this.analysing = false;
    }
  }

  private async cleanup() {
    const keepFrom = Math.min(this.consumedUpTo, this.toAnalyse[0]?.start ?? Infinity) - this.opts.bufferSec;
    while (this.segments.length && this.segments[0].end < keepFrom && !this.pinned.has(this.segments[0].file)) {
      const seg = this.segments.shift()!;
      await fs.rm(seg.file, { force: true });
    }
    // remove finished epoch folders once their segments are gone
    const live = new Set(this.segments.map((s) => s.epoch));
    for (const name of await fs.readdir(this.dir).catch(() => [] as string[])) {
      const e = Number(name.slice(1));
      if (name.startsWith("e") && e < this.epoch && !live.has(e)) await fs.rm(path.join(this.dir, name), { recursive: true, force: true });
    }
  }

  /**
   * Cut [at-before, at+after] into one mp4. Waits (up to waitMs) for the after-part to exist;
   * if the stream drops first, returns what it has. Never spans epochs.
   */
  async capture(at: number, before: number, after: number, outFile: string, waitMs = (after + 30) * 1000) {
    const deadline = Date.now() + waitMs;
    const epochOfAt = this.segments.find((s) => s.end >= at)?.epoch ?? this.epoch;
    while (this.latestEnd < at + after && Date.now() < deadline && this.ingestRunning && this.epoch === epochOfAt) await sleep(250);
    const segs = this.segments.filter((s) => s.epoch === epochOfAt && s.end > at - before && s.start < at + after);
    if (!segs.length) throw new Error(`no buffered video around t=${at.toFixed(1)}s (buffer starts at ${this.segments[0]?.start ?? "∅"})`);
    for (const s of segs) this.pinned.set(s.file, (this.pinned.get(s.file) ?? 0) + 1);
    try {
      const list = `${outFile}.txt`;
      await fs.writeFile(list, segs.map((s) => `file '${s.file.replace(/'/g, "'\\''")}'`).join("\n"));
      await run("ffmpeg", ["-hide_banner", "-loglevel", "error", "-y", "-f", "concat", "-safe", "0", "-i", list, "-c", "copy", "-bsf:a", "aac_adtstoasc", "-movflags", "+faststart", outFile]);
      await fs.rm(list, { force: true });
      return { path: outFile, startSec: segs[0].start, endSec: segs.at(-1)!.end };
    } finally {
      for (const s of segs) {
        const n = (this.pinned.get(s.file) ?? 1) - 1;
        if (n) this.pinned.set(s.file, n);
        else this.pinned.delete(s.file);
      }
    }
  }
}

/** One ffmpeg pass over a 2s segment: RMS loudness per 100ms + per-frame scene score at 5fps. */
export async function analyseSegment(file: string, _end: number, _dur: number) {
  const tmp = `${file}.analysis`;
  const aFile = `${tmp}.a.txt`;
  const vFile = `${tmp}.v.txt`;
  const esc = (p: string) => p.replace(/\\/g, "/").replace(/:/g, "\\\\:").replace(/'/g, "\\\\'");
  const { stdout: streams } = await run("ffprobe", ["-v", "error", "-show_entries", "stream=codec_type", "-of", "csv=p=0", file]);
  const hasAudio = streams.includes("audio");
  const graph = [
    hasAudio ? `[0:a]aresample=48000,asetnsamples=n=4800:p=0,astats=metadata=1:reset=1:measure_overall=RMS_level:measure_perchannel=none,ametadata=print:key=lavfi.astats.Overall.RMS_level:file='${esc(aFile)}'` : "",
    `[0:v]fps=5,scale=160:90,select='gte(scene\\,0)',metadata=print:key=lavfi.scene_score:file='${esc(vFile)}'`,
  ].filter(Boolean).join(";");
  await run("ffmpeg", ["-hide_banner", "-loglevel", "error", "-i", file, "-filter_complex", graph, "-f", "null", "-"]);
  const vals = async (f: string, key: string) =>
    (await fs.readFile(f, "utf8").catch(() => ""))
      .split("\n")
      .filter((l) => l.startsWith(key))
      .map((l) => Number(l.split("=")[1]))
      .map((n) => (Number.isFinite(n) ? n : -90)); // silence reports -inf
  const audio = hasAudio ? await vals(aFile, "lavfi.astats.Overall.RMS_level") : [];
  const scene = await vals(vFile, "lavfi.scene_score");
  await Promise.all([fs.rm(aFile, { force: true }), fs.rm(vFile, { force: true })]);
  return { audio, frameDiffs: scene.map((s) => Math.min(255, s * 255)), sceneCuts: scene.filter((s) => s > 0.3).length };
}

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
