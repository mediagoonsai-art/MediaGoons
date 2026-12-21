// Adapters (output side): one Platform per network, all behind the same interface, plus a
// persisted quota ledger so Publisher never fires a call the platform will reject.
//
// Encodes spec section 3:
//   YouTube  – 100 videos.insert/day; thumbnail/playlist/metadata = 50 units each from 10,000/day pool;
//              never blind-retry 403 quotaExceeded (wait for midnight Pacific).
//   TikTok   – unaudited apps: max 5 users/24h and posts forced to SELF_ONLY; 6 init req/min per token;
//              ~15 posts/day/account; back off 30/60/120 min on cap errors.
import fs from "node:fs/promises";
import path from "node:path";
import { config } from "../../core/config.js";
import { RetryableError } from "../../core/logger.js";
import type { Job } from "../../core/schema.js";

export type PlatformName = "youtube" | "tiktok" | "instagram";

export interface UploadResult {
  id: string;
  url?: string;
}

export interface Platform {
  readonly name: PlatformName;
  upload(job: Job, videoPath: string): Promise<UploadResult>;
}

// ---- Quota ledger -----------------------------------------------------------------------------
type Ledger = Record<string, { day: string; count: number; units: number; minute: string; perMin: number }>;

export class QuotaLedger {
  private file: string;
  constructor(root = config.queueRoot) {
    this.file = path.join(root, ".state", "quota.json");
  }
  private async load(): Promise<Ledger> {
    return JSON.parse(await fs.readFile(this.file, "utf8").catch(() => "{}"));
  }
  private async saveL(l: Ledger) {
    await fs.mkdir(path.dirname(this.file), { recursive: true });
    const tmp = `${this.file}.${process.pid}.tmp`;
    await fs.writeFile(tmp, JSON.stringify(l, null, 2));
    await fs.rename(tmp, this.file); // atomic: readers never see half a file
  }
  private lock: Promise<unknown> = Promise.resolve();
  /** Reserve capacity or throw RetryableError with how long to wait. Calls are serialised (read-modify-write). */
  reserve(key: string, o: { perDay?: number; units?: number; unitsPerDay?: number; perMin?: number; tz?: string }): Promise<void> {
    const next = this.lock.then(() => this.reserveUnlocked(key, o));
    this.lock = next.catch(() => {});
    return next;
  }
  private async reserveUnlocked(key: string, o: { perDay?: number; units?: number; unitsPerDay?: number; perMin?: number; tz?: string }) {
    const l = await this.load();
    const day = dayKey(o.tz);
    const minute = new Date().toISOString().slice(0, 16);
    const e = l[key]?.day === day ? l[key] : { day, count: 0, units: 0, minute, perMin: 0 };
    if (e.minute !== minute) Object.assign(e, { minute, perMin: 0 });
    if (o.perDay !== undefined && e.count >= o.perDay) throw new RetryableError(`${key}: daily cap ${o.perDay} reached`, msUntilMidnight(o.tz), false);
    if (o.unitsPerDay !== undefined && e.units + (o.units ?? 0) > o.unitsPerDay) throw new RetryableError(`${key}: unit pool exhausted`, msUntilMidnight(o.tz), false);
    if (o.perMin !== undefined && e.perMin >= o.perMin) throw new RetryableError(`${key}: ${o.perMin}/min rate limit`, 61_000, false);
    e.count += 1;
    e.units += o.units ?? 0;
    e.perMin += 1;
    l[key] = e;
    await this.saveL(l);
  }
}

function dayKey(tz = "UTC") {
  return new Intl.DateTimeFormat("en-CA", { timeZone: tz }).format(new Date());
}
function msUntilMidnight(tz = "UTC") {
  const now = new Date();
  const parts = Object.fromEntries(new Intl.DateTimeFormat("en-GB", { timeZone: tz, hour: "numeric", minute: "numeric", hourCycle: "h23" }).formatToParts(now).map((p) => [p.type, p.value]));
  return ((23 - Number(parts.hour)) * 60 + (60 - Number(parts.minute))) * 60_000;
}

// ---- YouTube ----------------------------------------------------------------------------------
export class YouTube implements Platform {
  readonly name = "youtube";
  constructor(private ledger: QuotaLedger, private dryRun = config.dryRun) {}
  async upload(job: Job, videoPath: string): Promise<UploadResult> {
    // videos.insert has its own 100/day bucket; the optional thumbnail call costs 50 units of the 10k pool.
    await this.ledger.reserve("youtube:insert", { perDay: config.limits.youtube.insertsPerDay, tz: "America/Los_Angeles" });
    await this.ledger.reserve("youtube:units", { units: 50, unitsPerDay: config.limits.youtube.unitsPerDay, tz: "America/Los_Angeles" });
    if (this.dryRun) return fake("yt");
    // TODO real: googleapis youtube.videos.insert({ part: ["snippet","status"], requestBody: { snippet: { title, description, tags },
    //   status: { privacyStatus: "public", selfDeclaredMadeForKids: false } }, media: { body: fs.createReadStream(videoPath) } })
    // On 403 quotaExceeded → throw new RetryableError(..., msUntilMidnight("America/Los_Angeles")) — NEVER retry immediately.
    void videoPath;
    throw new Error("YouTube live upload not wired yet (set MG_DRY_RUN=true)");
  }
}

// ---- TikTok -----------------------------------------------------------------------------------
export class TikTok implements Platform {
  readonly name = "tiktok";
  constructor(private ledger: QuotaLedger, private audited = process.env.MG_TIKTOK_AUDITED === "true", private dryRun = config.dryRun) {}
  async upload(job: Job, videoPath: string): Promise<UploadResult> {
    await this.ledger.reserve("tiktok:init", { perMin: config.limits.tiktok.initPerMin });
    await this.ledger.reserve(`tiktok:posts:${job.source.streamer}`, { perDay: config.limits.tiktok.postsPerDayPerAccount });
    const privacy = this.audited ? "PUBLIC_TO_EVERYONE" : "SELF_ONLY"; // unaudited apps are forced private
    if (this.dryRun) return { ...fake("tt"), url: `privacy=${privacy}` };
    // TODO real: POST https://open.tiktokapis.com/v2/post/publish/video/init/ with post_info { title, privacy_level }
    //   and source_info { source: "FILE_UPLOAD", video_size, chunk_size, total_chunk_count }, then PUT chunks to upload_url.
    // On spam_risk_too_many_posts / rate_limit_exceeded → RetryableError with backoff from config.limits.backoffMinutes[attempt].
    void videoPath;
    throw new Error("TikTok live upload not wired yet (set MG_DRY_RUN=true)");
  }
}

// ---- Instagram Reels --------------------------------------------------------------------------
export class Instagram implements Platform {
  readonly name = "instagram";
  constructor(private ledger: QuotaLedger, private dryRun = config.dryRun) {}
  async upload(job: Job, videoPath: string): Promise<UploadResult> {
    // Content Publishing API allows a limited number of API-published posts per 24h per account; check
    // GET /{ig-user-id}/content_publishing_limit before posting and keep this cap in sync with it.
    await this.ledger.reserve(`instagram:posts:${job.source.streamer}`, { perDay: Number(process.env.MG_IG_DAILY_CAP ?? 25) });
    if (this.dryRun) return fake("ig");
    // TODO real: POST /{ig-user-id}/media { media_type: "REELS", video_url (must be a public URL), caption }
    //   → poll container status_code until FINISHED → POST /{ig-user-id}/media_publish { creation_id }
    void videoPath;
    throw new Error("Instagram live upload not wired yet (set MG_DRY_RUN=true)");
  }
}

function fake(prefix: string): UploadResult {
  return { id: `dry_${prefix}_${Math.random().toString(36).slice(2, 10)}` };
}

export function defaultPlatforms(ledger = new QuotaLedger()): Platform[] {
  const enabled = (process.env.MG_PLATFORMS ?? "youtube,tiktok,instagram").split(",");
  const all: Platform[] = [new YouTube(ledger), new TikTok(ledger), new Instagram(ledger)];
  return all.filter((p) => enabled.includes(p.name));
}
