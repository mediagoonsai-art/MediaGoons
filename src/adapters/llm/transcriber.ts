// Word-level speech-to-text for Agent 2's subtitles. Uses whisper.cpp if it's on PATH
// (MG_WHISPER_BIN + MG_WHISPER_MODEL), otherwise returns no words and Editor skips subtitles.
import { execFile } from "node:child_process";
import { promisify } from "node:util";
import fs from "node:fs/promises";

const run = promisify(execFile);

export interface Word {
  start: number;
  end: number;
  text: string;
}
export interface Transcriber {
  transcribe(wavOrMp4: string): Promise<Word[]>;
}

export class NullTranscriber implements Transcriber {
  async transcribe(): Promise<Word[]> {
    return [];
  }
}

export class WhisperCpp implements Transcriber {
  constructor(private bin: string, private model: string) {}
  async transcribe(input: string): Promise<Word[]> {
    const wav = `${input}.16k.wav`;
    await run("ffmpeg", ["-y", "-loglevel", "error", "-i", input, "-ar", "16000", "-ac", "1", wav]);
    // -ml 1 = one word per segment, -oj = JSON output next to the input
    await run(this.bin, ["-m", this.model, "-f", wav, "-ml", "1", "-oj", "-of", wav]);
    const data = JSON.parse(await fs.readFile(`${wav}.json`, "utf8")) as { transcription: { offsets: { from: number; to: number }; text: string }[] };
    return data.transcription
      .map((s) => ({ start: s.offsets.from / 1000, end: s.offsets.to / 1000, text: s.text.trim() }))
      .filter((w) => w.text);
  }
}

export function defaultTranscriber(): Transcriber {
  const { MG_WHISPER_BIN: bin, MG_WHISPER_MODEL: model } = process.env;
  return bin && model ? new WhisperCpp(bin, model) : new NullTranscriber();
}
