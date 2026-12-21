// Agent 3 — HOOK, CAPTION & METADATA. 02_edited → 03_ready.
import { RetryableError } from "../core/logger.js";
import { StageWorker } from "./base.js";
import type { Bundle } from "../queue/fileQueue.js";
import { defaultWriter, type MetadataWriter } from "../adapters/llm/metadataWriter.js";

export class MetadataAgent extends StageWorker {
  readonly name = "metadata";
  readonly input = "02_edited" as const;
  readonly output = "03_ready" as const;
  constructor(queue: ConstructorParameters<typeof StageWorker>[0], private writer: MetadataWriter = defaultWriter()) {
    super(queue);
  }

  protected async process(b: Bundle) {
    let m;
    try {
      m = await this.writer.write(b.job);
    } catch (e) {
      // LLM outages / rate limits are temporary; a bad clip isn't the cause.
      throw new RetryableError(`metadata writer failed: ${(e as Error).message}`, 2 * 60_000);
    }
    Object.assign(b.job.output, {
      hook_title: m.hook_title,
      title_youtube: m.title_youtube,
      caption_tiktok: `${m.caption_tiktok} ${m.hashtags.tiktok.join(" ")}`.slice(0, 2200),
      caption_instagram: `${m.caption_instagram}\n\n${m.hashtags.instagram.join(" ")}`,
      hashtags: m.hashtags,
    });
    // TODO: burn hook_title as a 3–6 word overlay for the first ~2s (drawtext) — kept here, not in
    // Editor, so the title can be A/B tested without re-cutting the clip.
  }
}
