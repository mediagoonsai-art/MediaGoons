// Agent 2 — RETENTION EDITOR. 01_raw → 02_edited.
// Horizontal raw.mp4 → 1080×1920 edited.mp4 with hook trim, split layout and word-level subtitles.
import path from "node:path";
import fs from "node:fs/promises";
import { config } from "../core/config.js";
import { StageWorker } from "./base.js";
import type { Bundle } from "../queue/fileQueue.js";
import { defaultTranscriber, type Transcriber } from "../adapters/llm/transcriber.js";
import { probeDuration, renderVertical, writeAss, type Rect } from "../media/vertical.js";

/** Per-streamer facecam position (fractions of the frame). Fill in for your test channels. */
const FACECAMS: Record<string, Rect> = {
  // example_streamer: { x: 0.72, y: 0.68, w: 0.28, h: 0.32 },
};

export class EditorAgent extends StageWorker {
  readonly name = "editor";
  readonly input = "01_raw" as const;
  readonly output = "02_edited" as const;
  constructor(queue: ConstructorParameters<typeof StageWorker>[0], private transcriber: Transcriber = defaultTranscriber()) {
    super(queue);
  }

  protected async process(b: Bundle) {
    const raw = path.join(b.dir, "raw.mp4");
    const total = await probeDuration(raw);

    // Hook loop: start so the detected moment lands inside the first 1.5s.
    const peak = b.job.source.peak_offset_sec ?? 0;
    const start = Math.max(0, peak - config.editor.hookWithinSec);
    const duration = Math.min(60, total - start);

    const words = await this.transcriber.transcribe(raw);
    let ass: string | undefined;
    if (words.length) {
      ass = path.join(b.dir, "subs.ass");
      await writeAss(words, ass, start, config.editor.width, config.editor.height);
    }

    const facecam = FACECAMS[b.job.source.streamer];
    await renderVertical({
      input: raw,
      output: path.join(b.dir, "edited.mp4"),
      width: config.editor.width,
      height: config.editor.height,
      fps: config.editor.fps,
      startSec: start,
      durationSec: duration,
      facecam,
      subtitlesAss: ass,
    });
    // TODO pacing cuts: 1.05× zoompan on audio peaks + silencedetect-based trims; loop-back ending.

    b.job.output.duration_sec = Math.round(duration * 10) / 10;
    b.job.output.format = facecam ? "9:16_split_face_gameplay" : "9:16_blur_fill";
    b.job.output.transcript = words.map((w) => w.text).join(" ") || undefined;
    if (!config.keepRaw) await fs.rm(raw, { force: true }); // ~10–40 MB per clip; edited.mp4 is what ships
  }
}
