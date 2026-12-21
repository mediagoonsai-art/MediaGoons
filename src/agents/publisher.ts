// Agent 4 — MULTI-PLATFORM PUBLISHER. 03_ready → 04_published.
// Uploads to every enabled platform in parallel. Partial success is remembered in job.json, so a
// retry only re-attempts the platforms that haven't got the clip yet (no double-posting).
import path from "node:path";
import { RetryableError } from "../core/logger.js";
import { config } from "../core/config.js";
import { StageWorker } from "./base.js";
import type { Bundle } from "../queue/fileQueue.js";
import { defaultPlatforms, type Platform, type PlatformName } from "../adapters/platforms/index.js";

const FIELD: Record<PlatformName, "youtube_id" | "tiktok_publish_id" | "instagram_id"> = {
  youtube: "youtube_id",
  tiktok: "tiktok_publish_id",
  instagram: "instagram_id",
};

export class PublisherAgent extends StageWorker {
  readonly name = "publisher";
  readonly input = "03_ready" as const;
  readonly output = "04_published" as const;
  constructor(queue: ConstructorParameters<typeof StageWorker>[0], private platforms: Platform[] = defaultPlatforms()) {
    super(queue);
  }

  protected async process(b: Bundle) {
    const ageH = (Date.now() - Date.parse(b.job.source.detected_at)) / 3_600_000;
    const alreadyPartlyPosted = Object.values(FIELD).some((f) => b.job.publishing[f]);
    if (ageH > config.maxPublishDelayHours && !alreadyPartlyPosted)
      throw new Error(`stale: detected ${ageH.toFixed(1)}h ago (> ${config.maxPublishDelayHours}h) — first-mover window has passed`);
    const video = path.join(b.dir, "edited.mp4");
    const todo = this.platforms.filter((p) => !b.job.publishing[FIELD[p.name]]);
    const results = await Promise.allSettled(todo.map((p) => p.upload(b.job, video)));

    const errors: string[] = [];
    let retryAfter = 0;
    let allRetryable = true;
    results.forEach((r, i) => {
      const p = todo[i];
      if (r.status === "fulfilled") b.job.publishing[FIELD[p.name]] = r.value.id;
      else {
        errors.push(`${p.name}: ${r.reason?.message ?? r.reason}`);
        if (r.reason instanceof RetryableError) retryAfter = Math.max(retryAfter, r.reason.retryAfterMs);
        else allRetryable = false;
      }
    });
    await this.queue.save(b); // persist partial success before deciding what to do

    if (errors.length) {
      const msg = errors.join(" | ");
      throw allRetryable ? new RetryableError(msg, retryAfter) : new Error(msg);
    }

    const now = new Date();
    b.job.publishing.published_at = now.toISOString();
    // Headline speed-to-market metric from the spec: published_at − detected_at
    b.job.publishing.latency_minutes = Math.round(((now.getTime() - Date.parse(b.job.source.detected_at)) / 60_000) * 10) / 10;
  }
}
