// Layer 5 — MEDIA: pure ffmpeg work for Agent 2. No queue or job knowledge in here.
import { execFile } from "node:child_process";
import { promisify } from "node:util";
import fs from "node:fs/promises";
import type { Word } from "../adapters/llm/transcriber.js";

const run = promisify(execFile);

/** Crop rectangles as fractions of the source frame (0–1). */
export interface Rect {
  x: number;
  y: number;
  w: number;
  h: number;
}

export interface VerticalOptions {
  input: string;
  output: string;
  width: number; // 1080
  height: number; // 1920
  fps: number;
  startSec: number; // hook trim
  durationSec: number;
  facecam?: Rect; // if set → split layout (facecam top, gameplay bottom)
  gameplay?: Rect; // default: centre crop
  subtitlesAss?: string;
}

/** Builds the ffmpeg -filter_complex graph. Exported so it can be unit-tested without running ffmpeg. */
export function buildFilter(o: VerticalOptions): string {
  const W = o.width;
  const H = o.height;
  const crop = (r: Rect) => `crop=iw*${r.w}:ih*${r.h}:iw*${r.x}:ih*${r.y}`;
  const sub = o.subtitlesAss ? `,subtitles='${o.subtitlesAss.replace(/'/g, "\\'")}'` : "";
  if (o.facecam) {
    const camH = Math.round(H * 0.35);
    const gameH = H - camH;
    const game = o.gameplay ?? { x: 0.2, y: 0, w: 0.6, h: 1 };
    return [
      `[0:v]${crop(o.facecam)},scale=${W}:${camH}:force_original_aspect_ratio=increase,crop=${W}:${camH}[cam]`,
      `[0:v]${crop(game)},scale=${W}:${gameH}:force_original_aspect_ratio=increase,crop=${W}:${gameH}[game]`,
      `[cam][game]vstack=inputs=2,fps=${o.fps},setsar=1${sub}[v]`,
    ].join(";");
  }
  // No facecam: blurred full-frame background + sharp centred gameplay (the standard "letterbox fill").
  return [
    `[0:v]split=2[bgsrc][fgsrc]`,
    `[bgsrc]scale=${W / 4}:${H / 4}:force_original_aspect_ratio=increase,crop=${W / 4}:${H / 4},boxblur=10:2,scale=${W}:${H}[bg]`,
    `[fgsrc]scale=${W}:-2[fg]`,
    `[bg][fg]overlay=(W-w)/2:(H-h)/2,fps=${o.fps},setsar=1${sub}[v]`,
  ].join(";");
}

export async function renderVertical(o: VerticalOptions): Promise<void> {
  await run("ffmpeg", [
    "-y", "-loglevel", "error",
    "-ss", String(o.startSec), "-i", o.input, "-t", String(o.durationSec),
    "-filter_complex", buildFilter(o),
    "-map", "[v]", "-map", "0:a?",
    "-c:v", "libx264", "-preset", "veryfast", "-crf", "21", "-pix_fmt", "yuv420p",
    "-c:a", "aac", "-b:a", "160k", "-movflags", "+faststart",
    o.output,
  ]);
}

export async function probeDuration(file: string): Promise<number> {
  const { stdout } = await run("ffprobe", ["-v", "error", "-show_entries", "format=duration", "-of", "csv=p=0", file]);
  return Number(stdout.trim());
}

/**
 * Word-level burned-in subtitles as an .ass file, kept inside platform safe zones:
 * bottom margin clears the caption/username block, right margin clears the like/comment/share icons.
 */
export async function writeAss(words: Word[], file: string, offsetSec: number, W = 1080, H = 1920) {
  const ts = (s: number) => {
    s = Math.max(0, s);
    const h = Math.floor(s / 3600), m = Math.floor((s % 3600) / 60), sec = (s % 60).toFixed(2).padStart(5, "0");
    return `${h}:${String(m).padStart(2, "0")}:${sec}`;
  };
  const header = `[Script Info]
ScriptType: v4.00+
PlayResX: ${W}
PlayResY: ${H}

[V4+ Styles]
Format: Name, Fontname, Fontsize, PrimaryColour, SecondaryColour, OutlineColour, BackColour, Bold, Italic, Underline, StrikeOut, ScaleX, ScaleY, Spacing, Angle, BorderStyle, Outline, Shadow, Alignment, MarginL, MarginR, MarginV, Encoding
Style: Word,Arial Black,96,&H00FFFFFF,&H0000FFFF,&H00000000,&H64000000,1,0,0,0,100,100,0,0,1,6,2,2,80,180,560,1

[Events]
Format: Layer, Start, End, Style, Name, MarginL, MarginR, MarginV, Effect, Text
`;
  const lines = words
    .filter((w) => w.end > offsetSec)
    .map((w) => `Dialogue: 0,${ts(w.start - offsetSec)},${ts(w.end - offsetSec)},Word,,0,0,0,,${w.text.toUpperCase().replace(/[{}]/g, "")}`);
  await fs.writeFile(file, header + lines.join("\n") + "\n");
}
