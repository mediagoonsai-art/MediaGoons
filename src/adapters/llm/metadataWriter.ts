// Adapter for Agent 3's "brain". Template writer works offline; Claude writer is used when
// ANTHROPIC_API_KEY is set. Either way, output is validated against the platform rules below.
import type { Job } from "../../core/schema.js";

export interface PlatformMetadata {
  hook_title: string; // 3–6 word on-screen hook
  title_youtube: string; // < 70 chars
  caption_tiktok: string; // ≤ 2200 chars
  caption_instagram: string; // punchy one-liner
  hashtags: { youtube: string[]; tiktok: string[]; instagram: string[] }; // 3–5 / 4–6 / 5–8
}

export interface MetadataWriter {
  write(job: Job): Promise<PlatformMetadata>;
}

export const RULES = {
  hookWords: [3, 6],
  youtubeTitleMax: 70,
  tiktokCaptionMax: 2200,
  tags: { youtube: [3, 5], tiktok: [4, 6], instagram: [5, 8] },
} as const;

/** Clamp whatever the writer produced to the spec's per-platform limits. */
export function enforceRules(m: PlatformMetadata): PlatformMetadata {
  const words = m.hook_title.split(/\s+/).filter(Boolean).slice(0, RULES.hookWords[1]);
  const norm = (xs: string[], max: number) => [...new Set(xs.map((t) => "#" + t.replace(/^#/, "").replace(/\s+/g, "")))].slice(0, max);
  return {
    hook_title: words.join(" "),
    title_youtube: m.title_youtube.slice(0, RULES.youtubeTitleMax - 1),
    caption_tiktok: m.caption_tiktok.slice(0, RULES.tiktokCaptionMax),
    caption_instagram: m.caption_instagram.split("\n")[0],
    hashtags: {
      youtube: norm(m.hashtags.youtube, RULES.tags.youtube[1]),
      tiktok: norm(m.hashtags.tiktok, RULES.tags.tiktok[1]),
      instagram: norm(m.hashtags.instagram, RULES.tags.instagram[1]),
    },
  };
}

const HOOKS: Record<string, string[]> = {
  chat_explosion: ["Chat completely lost it", "Nobody expected this moment"],
  screaming: ["He was NOT ready", "The scream says everything"],
  chaos: ["This went sideways fast", "Pure chaos, zero warning"],
  big_reaction: ["His face says it all", "Watch his reaction"],
  already_trending: ["Everyone is clipping this", "The clip everyone shared"],
};

export class TemplateWriter implements MetadataWriter {
  async write(job: Job): Promise<PlatformMetadata> {
    const tag = job.tags[0] ?? "chat_explosion";
    const hook = (HOOKS[tag] ?? HOOKS.chat_explosion)[job.clip_id.length % 2];
    const s = job.source.streamer;
    const game = (job.source.game ?? "gaming").toLowerCase().replace(/[^a-z0-9]/g, "");
    const base = ["gaming", "twitchclips", s, game];
    return enforceRules({
      hook_title: hook,
      title_youtube: `${s}: ${hook}?! 😳`,
      caption_tiktok: `${hook} 💀 would you have survived this?`,
      caption_instagram: `${hook} 😳`,
      hashtags: {
        youtube: [...base, "shorts"],
        tiktok: [...base, "fyp", "clips"],
        instagram: [...base, "reels", "streamer", "viral", "funny"],
      },
    });
  }
}

export class ClaudeWriter implements MetadataWriter {
  constructor(private apiKey: string, private model = process.env.MG_LLM_MODEL ?? "claude-haiku-5-5") {}

  async write(job: Job): Promise<PlatformMetadata> {
    const prompt = `You write metadata for short-form gaming clips. Return ONLY JSON matching:
{"hook_title": string (3-6 words, curiosity gap), "title_youtube": string (<70 chars, SEO), "caption_tiktok": string (conversational),
 "caption_instagram": string (punchy one-liner), "hashtags": {"youtube": [3-5], "tiktok": [4-6], "instagram": [5-8]}}
Streamer: ${job.source.streamer}
Game: ${job.source.game ?? "unknown"}
Vibe tags: ${job.tags.join(", ") || "none"}
Signal scores: ${JSON.stringify(job.scores)}
Transcript: ${(job.output.transcript ?? "").slice(0, 1500) || "(none)"}`;
    const res = await fetch("https://api.anthropic.com/v1/messages", {
      method: "POST",
      headers: { "x-api-key": this.apiKey, "anthropic-version": "2023-06-01", "content-type": "application/json" },
      body: JSON.stringify({ model: this.model, max_tokens: 600, messages: [{ role: "user", content: prompt }] }),
    });
    if (!res.ok) throw new Error(`LLM ${res.status}: ${await res.text()}`);
    const data = (await res.json()) as { content: { type: string; text?: string }[] };
    const text = data.content.find((c) => c.type === "text")?.text ?? "";
    const json = text.slice(text.indexOf("{"), text.lastIndexOf("}") + 1);
    return enforceRules(JSON.parse(json));
  }
}

export function defaultWriter(): MetadataWriter {
  return process.env.ANTHROPIC_API_KEY ? new ClaudeWriter(process.env.ANTHROPIC_API_KEY) : new TemplateWriter();
}
