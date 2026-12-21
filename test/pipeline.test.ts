import { test } from "node:test";
import assert from "node:assert/strict";
import os from "node:os";
import path from "node:path";
import fs from "node:fs/promises";
import { FileQueue } from "../src/queue/fileQueue.js";
import { composite, ratioToScore, chatVelocity } from "../src/signals/index.js";
import { config } from "../src/core/config.js";
import { RetryableError } from "../src/core/logger.js";
import { StageWorker } from "../src/agents/base.js";
import { newClipId, type Job } from "../src/core/schema.js";
import { enforceRules } from "../src/adapters/llm/metadataWriter.js";
import { buildFilter } from "../src/media/vertical.js";

const job = (): Job => ({
  clip_id: newClipId(),
  status: "01_raw",
  attempts: 0,
  source: { platform: "twitch", streamer: "t", detected_at: new Date().toISOString() },
  scores: { total: 80, chat_velocity: 80, audio_peak: 80, early_engagement: 80, visual_chaos: 80, face_reaction: 80 },
  tags: [],
  output: {},
  publishing: { youtube_id: null, tiktok_publish_id: null, instagram_id: null, published_at: null, latency_minutes: null },
  history: [],
});
const tmpQueue = async () => {
  const q = new FileQueue(await fs.mkdtemp(path.join(os.tmpdir(), "mgq-")));
  await q.init();
  return q;
};

test("weights sum to 1 and composite is a weighted mean", () => {
  const w = config.scout.weights;
  assert.equal(Math.round(Object.values(w).reduce((a, b) => a + b, 0) * 100), 100);
  assert.equal(composite({ chat_velocity: 100, audio_peak: 0, early_engagement: 0, visual_chaos: 0, face_reaction: 0 }, w), 30);
});

test("ratioToScore maps baseline to 0 and spikes upward", () => {
  assert.equal(ratioToScore(1), 0);
  assert.equal(ratioToScore(2), 50);
  assert.ok(ratioToScore(10) >= 90);
});

test("chat burst scores higher than steady chat", () => {
  const steady = Array.from({ length: 300 }, (_, i) => ({ t: i, text: "hi" }));
  const burst = [...steady, ...Array.from({ length: 80 }, (_, i) => ({ t: 290 + i / 8, text: "KEKW" }))];
  assert.ok(chatVelocity(burst, 300) > chatVelocity(steady, 300) + 40);
});

test("claim is exclusive: two workers, one bundle, one winner", async () => {
  const q = await tmpQueue();
  await q.publishNew(job());
  const [a, b] = await Promise.all([q.claim("01_raw", "w1"), q.claim("01_raw", "w2")]);
  assert.equal([a, b].filter(Boolean).length, 1);
});

test("orphans in .processing are recovered to their stage", async () => {
  const q = await tmpQueue();
  await q.publishNew(job());
  assert.ok(await q.claim("01_raw", "editor")); // ...and then the process "crashes"
  assert.equal(await q.recoverOrphans(), 1);
  assert.equal((await q.counts())["01_raw"], 1);
});

class Flaky extends StageWorker {
  name = "flaky";
  input = "01_raw" as const;
  output = "02_edited" as const;
  constructor(q: FileQueue, private err: Error) {
    super(q, 1);
  }
  protected async process() {
    throw this.err;
  }
}

test("retryable errors go back to the stage, then to the DLQ after maxAttempts", async () => {
  const q = await tmpQueue();
  await q.publishNew(job());
  const w = new Flaky(q, new RetryableError("rate limit", 0));
  for (let i = 0; i < config.maxAttempts; i++) await w.tick();
  const failed = await q.list("99_failed");
  assert.equal(failed.length, 1);
  assert.match(failed[0].error_message ?? "", /rate limit/);
  assert.equal(failed[0].failed_stage, "01_raw");
});

test("hard errors go straight to the DLQ", async () => {
  const q = await tmpQueue();
  await q.publishNew(job());
  await new Flaky(q, new Error("corrupt video")).tick();
  assert.equal((await q.counts())["99_failed"], 1);
});

test("metadata rules are enforced per platform", () => {
  const m = enforceRules({
    hook_title: "one two three four five six seven eight",
    title_youtube: "x".repeat(120),
    caption_tiktok: "y",
    caption_instagram: "line one\nline two",
    hashtags: { youtube: ["a", "b", "c", "d", "e", "f"], tiktok: ["a"], instagram: ["#a", "a"] },
  });
  assert.equal(m.hook_title.split(" ").length, 6);
  assert.ok(m.title_youtube.length < 70);
  assert.equal(m.hashtags.youtube.length, 5);
  assert.deepEqual(m.hashtags.instagram, ["#a"]);
  assert.equal(m.caption_instagram, "line one");
});

test("split layout stacks facecam over gameplay at 1080x1920", () => {
  const f = buildFilter({ input: "", output: "", width: 1080, height: 1920, fps: 30, startSec: 0, durationSec: 10, facecam: { x: 0.7, y: 0.7, w: 0.3, h: 0.3 } });
  assert.match(f, /vstack=inputs=2/);
  assert.match(f, /scale=1080:672/); // 35% facecam
  assert.match(f, /crop=1080:1248/);
});

test("quota ledger survives parallel reservations and enforces caps", async () => {
  const { QuotaLedger } = await import("../src/adapters/platforms/index.js");
  const l = new QuotaLedger(await fs.mkdtemp(path.join(os.tmpdir(), "mgl-")));
  const results = await Promise.allSettled(Array.from({ length: 12 }, () => l.reserve("x", { perDay: 10 })));
  assert.equal(results.filter((r) => r.status === "fulfilled").length, 10);
  assert.ok(results.filter((r) => r.status === "rejected").every((r) => (r as PromiseRejectedResult).reason instanceof RetryableError));
});
