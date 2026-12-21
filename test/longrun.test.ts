// Long-stream behaviour: budgets, retries, supervisor, retention, chat reconnects, buffer/replay.
import { test } from "node:test";
import assert from "node:assert/strict";
import os from "node:os";
import path from "node:path";
import fs from "node:fs/promises";
import { execFile } from "node:child_process";
import { promisify } from "node:util";
import { WebSocketServer, type WebSocket as WsSocket } from "ws";
import { config } from "../src/core/config.js";
import { RetryableError } from "../src/core/logger.js";
import { newClipId, type Job } from "../src/core/schema.js";
import { composite } from "../src/signals/index.js";
import { FileQueue } from "../src/queue/fileQueue.js";
import { StageWorker } from "../src/agents/base.js";
import { ClipBudget, ScoutAgent } from "../src/agents/scout.js";
import { PublisherAgent } from "../src/agents/publisher.js";
import { Supervisor } from "../src/orchestrator/supervisor.js";
import { TwitchChat } from "../src/adapters/sources/twitchChat.js";
import { MediaBuffer } from "../src/adapters/sources/mediaBuffer.js";
import { ReplaySource } from "../src/adapters/sources/replay.js";
import type { Agent } from "../src/agents/base.js";

const run = promisify(execFile);
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const tmp = (p: string) => fs.mkdtemp(path.join(os.tmpdir(), p));
const tmpQueue = async () => {
  const q = new FileQueue(await tmp("mgq-"));
  await q.init();
  return q;
};
const job = (over: Partial<Job["source"]> = {}): Job => ({
  clip_id: newClipId(),
  status: "01_raw",
  attempts: 0,
  source: { platform: "twitch", streamer: "t", detected_at: new Date().toISOString(), ...over },
  scores: { total: 80, chat_velocity: 80, audio_peak: 80, early_engagement: 80, visual_chaos: 80, face_reaction: 80 },
  tags: [],
  output: {},
  publishing: { youtube_id: null, tiktok_publish_id: null, instagram_id: null, published_at: null, latency_minutes: null },
  history: [],
});

// ---- scoring & budget -------------------------------------------------------------------------
test("missing signals are left out of the composite instead of capping it", () => {
  const s = { chat_velocity: 90, audio_peak: 90, early_engagement: 0, visual_chaos: 90, face_reaction: 0 };
  assert.ok(composite(s, config.scout.weights) < 75); // fixed weights: a perfect live moment can't pass
  assert.equal(composite(s, config.scout.weights, ["chat_velocity", "audio_peak", "visual_chaos"]), 90);
});

test("daily budget raises the threshold and then stops exports", async () => {
  const b = new ClipBudget(await tmp("mgb-"), 4);
  assert.equal(await b.threshold(), config.scout.threshold);
  await b.spend();
  await b.spend();
  const mid = await b.threshold();
  assert.ok(mid > config.scout.threshold && mid < config.scout.thresholdCeiling);
  await b.spend();
  await b.spend();
  assert.equal(await b.threshold(), Infinity);
});

// ---- retries & staleness ----------------------------------------------------------------------
class CapHit extends StageWorker {
  name = "cap";
  input = "01_raw" as const;
  output = "02_edited" as const;
  protected async process() {
    throw new RetryableError("daily cap", 0, false);
  }
}
test("platform-cap retries never push a clip into the dead-letter queue", async () => {
  const q = await tmpQueue();
  await q.publishNew(job());
  const w = new CapHit(q, 1);
  for (let i = 0; i < config.maxAttempts + 3; i++) await w.tick();
  const c = await q.counts();
  assert.equal(c["99_failed"], 0);
  assert.equal(c["01_raw"], 1);
});

test("publisher refuses clips older than the first-mover window", async () => {
  const q = await tmpQueue();
  const old = job({ detected_at: new Date(Date.now() - (config.maxPublishDelayHours + 1) * 3_600_000).toISOString() });
  old.status = "03_ready";
  await q.publishNew(old, { "edited.mp4": Buffer.from("x") });
  await new PublisherAgent(q, []).tick();
  const [f] = await q.list("99_failed");
  assert.match(f.error_message ?? "", /stale/);
});

// ---- supervisor -------------------------------------------------------------------------------
test("restart budget resets after a stable run, so spread-out crashes don't kill an agent", async () => {
  let runs = 0;
  let stopped = false;
  const flaky: Agent = {
    name: "flaky",
    stats: () => ({ processed: 0, failed: 0, retried: 0, running: !stopped }),
    stop: () => void (stopped = true),
    async start() {
      runs++;
      if (runs > 6) return; // clean exit ends the test
      await sleep(30); // "stable" for longer than stableMs below
      throw new Error("blip");
    },
  };
  const q = await tmpQueue();
  const sup = new Supervisor(q, [flaky], { heartbeatMs: 60_000, maxRestarts: 2, stableMs: 20, janitorMs: 60_000 });
  // backoff is 1s·2^restarts; with the reset it stays at ~2s per crash
  await sup.run();
  assert.equal(runs, 7); // 6 crashes survived with maxRestarts=2
});

// ---- retention --------------------------------------------------------------------------------
test("prune deletes old videos but keeps job.json for analytics", async () => {
  const q = await tmpQueue();
  const j = job({ detected_at: new Date(Date.now() - 10 * 86_400_000).toISOString() });
  j.status = "04_published";
  const dir = await q.publishNew(j, { "edited.mp4": Buffer.alloc(1000) });
  assert.equal(await q.prune(7), 1000);
  assert.deepEqual(await fs.readdir(dir), ["job.json"]);
});

// ---- Twitch chat survives disconnects ---------------------------------------------------------
test("chat client answers PING, obeys RECONNECT, and recovers from a dead socket", async () => {
  const wss = new WebSocketServer({ port: 0 });
  const port = (wss.address() as { port: number }).port;
  const sockets: WsSocket[] = [];
  let ignorePings = false;
  const got: string[] = [];
  const pongs: string[] = [];
  wss.on("connection", (s) => {
    sockets.push(s);
    s.on("message", (m) => {
      const line = String(m);
      if (line.startsWith("NICK")) s.send(":tmi.twitch.tv 001 justinfan :Welcome\r\n");
      if (line.startsWith("JOIN")) s.send(":u!u@u.tmi.twitch.tv PRIVMSG #chan :hello " + sockets.length + "\r\n");
      if (line.startsWith("PONG")) pongs.push(line);
      if (line.startsWith("PING") && !ignorePings) s.send(":tmi.twitch.tv PONG tmi.twitch.tv :mg-keepalive\r\n");
    });
  });
  const chat = new TwitchChat("chan", (l) => got.push(l.text), `ws://127.0.0.1:${port}`, { pingEveryMs: 150, pongTimeoutMs: 100, maxBackoffMs: 50 });
  chat.connect();
  try {
  await sleep(150);
  sockets[0].send("PING :tmi.twitch.tv\r\n");
  await sleep(50);
  assert.equal(pongs.length, 1, "answered server PING");

  sockets[0].send(":tmi.twitch.tv RECONNECT\r\n"); // maintenance restart
  await sleep(400);
  assert.equal(sockets.length, 2, "reconnected after RECONNECT");

  sockets[1].terminate(); // network drop
  await sleep(400);
  assert.equal(sockets.length, 3, "reconnected after a drop");

  ignorePings = true; // half-open socket: connected but nothing comes back
  await sleep(600);
  assert.ok(sockets.length >= 4, "watchdog caught the dead socket");
  ignorePings = false;
  await sleep(300);
  assert.ok(chat.connected);
  assert.ok(got.includes("hello 1") && got.includes("hello 3"));
  } finally {
    chat.close();
    for (const s of sockets) s.terminate();
    wss.close();
  }
});

// ---- media buffer: epochs, cleanup, captures --------------------------------------------------
async function makeVideo(file: string, seconds: number, loudAt?: number) {
  const vol = loudAt === undefined ? "0.15" : `if(between(t,${loudAt},${loudAt + 4}),6,0.15)`;
  await run("ffmpeg", ["-y", "-loglevel", "error", "-f", "lavfi", "-i", `testsrc2=size=320x180:rate=15:duration=${seconds}`, "-f", "lavfi", "-i", `sine=frequency=220:sample_rate=48000:duration=${seconds},volume='${vol}':eval=frame`, "-c:v", "libx264", "-preset", "ultrafast", "-g", "30", "-pix_fmt", "yuv420p", "-c:a", "aac", file]);
}
async function drainWindows(buf: MediaBuffer, untilEnd: () => boolean) {
  const ws = [];
  while (!untilEnd()) {
    const w = buf.nextWindow();
    if (w) ws.push(w);
    else await sleep(100);
  }
  return ws;
}

test("buffer: restarts continue stream time, cleanup bounds disk, clips never span a restart", async () => {
  const dir = await tmp("mgbuf-");
  const v = path.join(dir, "in.mp4");
  await makeVideo(v, 40, 20);
  const buf = new MediaBuffer(path.join(dir, "buf"), { segmentSec: 2, bufferSec: 10, audioHistory: 3000, maxBacklog: 10 });

  try {
  await buf.startIngest(["-i", v], undefined, true);
  let ws = await drainWindows(buf, () => buf.drained);
  const end1 = ws.at(-1)!.now;
  assert.ok(end1 > 38 && end1 < 42, `epoch 1 ends ~40s (${end1})`);
  const loud = ws.reduce((a, b) => (Math.max(...(b.audioDbfs ?? [-99]).slice(-20)) > Math.max(...(a.audioDbfs ?? [-99]).slice(-20)) ? b : a));
  assert.ok(loud.now >= 20 && loud.now <= 26, `loudest window at the loud part (${loud.now})`);
  await sleep(700); // cleanup runs on the buffer's next 500ms tick
  assert.ok(buf.bufferedSegments <= 8, `old segments deleted (${buf.bufferedSegments} kept)`);

  await buf.startIngest(["-i", v], undefined, true); // "stream came back"
  ws = await drainWindows(buf, () => buf.drained);
  assert.ok(ws[0].now > end1, "stream time keeps counting up after a restart");

  const end2 = ws.at(-1)!.now;
  await assert.rejects(buf.capture(end1 + 5, 4, 4, path.join(dir, "gone.mp4")), /no buffered video/, "moments older than bufferSec are gone");
  // a moment whose "before" part reaches back past the restart: clip must stop at the epoch boundary
  const clip = await buf.capture(end2 - 6, 4, 4, path.join(dir, "clip.mp4"));
  assert.ok(clip.startSec >= end1, "clip stays inside the second epoch");
  const { stdout } = await run("ffprobe", ["-v", "error", "-show_entries", "format=duration", "-of", "csv=p=0", clip.path]);
  assert.ok(Number(stdout) >= 7 && Number(stdout) <= 11, `clip length ~8s (${stdout.trim()})`);
  } finally {
    await buf.close();
  }
});

test("replay: Scout finds the loud + chat-burst moment in a recording and nowhere else", async () => {
  const dir = await tmp("mgrep-");
  const v = path.join(dir, "vod.mp4");
  await makeVideo(v, 120, 70);
  const chat = Array.from({ length: 120 }, (_, i) => ({ t: i + 0.5, text: "hi" }));
  for (let i = 0; i < 120; i++) chat.push({ t: 70 + i / 20, text: "KEKW" });
  await fs.writeFile(path.join(dir, "chat.jsonl"), chat.sort((a, b) => a.t - b.t).map((c) => JSON.stringify(c)).join("\n"));

  const q = new FileQueue(path.join(dir, "queue"));
  await q.init();
  const src = new ReplaySource("r", v, path.join(dir, "chat.jsonl"));
  (src as unknown as { buffer: MediaBuffer }).buffer = new MediaBuffer(path.join(dir, "buf"));
  const scout = new ScoutAgent(q, [src], { beforeSec: 20, afterSec: 10, idleMs: 100 });
  await scout.start();
  const jobs = await q.list("01_raw");
  assert.equal(jobs.length, 1, `one clip (${jobs.map((j) => j.history[0].note).join(", ")})`);
  const at = Number(/t=([\d.]+)/.exec(jobs[0].history[0].note!)![1]);
  assert.ok(at >= 70 && at <= 78, `detected at the moment (${at})`);
  assert.ok(Math.abs((jobs[0].source.peak_offset_sec ?? 0) - 20) <= 2.5, "peak sits ~20s into raw.mp4");
});

test("replay resumes where it stopped if ffmpeg is killed mid-file", async () => {
  const dir = await tmp("mgres-");
  const v = path.join(dir, "vod.mp4");
  await makeVideo(v, 60);
  const src = new ReplaySource("k", v, undefined, "k", undefined, 2); // 2× speed so we can kill it midway
  (src as unknown as { buffer: MediaBuffer }).buffer = new MediaBuffer(path.join(dir, "buf"));
  await src.start();
  const buf = (src as unknown as { buffer: MediaBuffer }).buffer;
  const ends: number[] = [];
  let killed = false;
  while (!src.ended) {
    const w = await src.sample();
    if (w) ends.push(w.now);
    else await sleep(100);
    if (!killed && buf.latestEnd > 15) {
      killed = true;
      (buf as unknown as { ingest: { kill(s: string): void } }).ingest.kill("SIGKILL");
    }
  }
  await src.stop();
  assert.ok(killed);
  assert.ok(ends.at(-1)! > 57, `reached the end of the file (${ends.at(-1)})`);
  assert.ok(ends.every((t, i) => i === 0 || t > ends[i - 1]), "stream time never goes backwards");
});

test("a scream followed 4s later by a chat spike counts as one moment, clipped at the scream", async () => {
  const q = await tmpQueue();
  const captured: number[] = [];
  const src = {
    id: "s", platform: "twitch", streamer: "s", state: "live", ended: false,
    start: async () => {}, stop: async () => {}, sample: async () => null,
    captureClip: async (at: number) => (captured.push(at), { path: await writeTmp(), startSec: at - 20, endSec: at + 10 }),
  } as unknown as import("../src/adapters/sources/types.js").StreamSource;
  const writeTmp = async () => {
    const f = path.join(await tmp("mgv-"), "c.mp4");
    await fs.writeFile(f, "x");
    return f;
  };
  const quietChat = Array.from({ length: 300 }, (_, i) => ({ t: i, text: "hi" }));
  const burst = Array.from({ length: 60 }, (_, i) => ({ t: 304 + i / 10, text: "KEKW" }));
  const audio = (loud: boolean) => [...Array(200).fill(-30), ...Array(20).fill(loud ? -10 : -30)];
  const scout = new ScoutAgent(q, [src], { beforeSec: 20, afterSec: 10, idleMs: 10 });
  const win = (now: number, loud: boolean, chat = quietChat) => ({ now, windowSec: 2, chat, audioDbfs: audio(loud), frameDiffs: [10, 10], sceneCuts: 0 });
  assert.equal(await scout.evaluate(src, win(300, false)), null);
  assert.equal(await scout.evaluate(src, win(302, true)), null); // scream alone: not enough
  assert.equal(await scout.evaluate(src, win(304, false)), null);
  const p = await scout.evaluate(src, win(310, false, [...quietChat, ...burst])); // chat catches up
  assert.ok(p, "exported once chat reacted");
  await p;
  assert.equal(captured[0], 302, "clip centred on the scream, not the chat reaction");
});
