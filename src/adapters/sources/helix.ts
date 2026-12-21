// Optional Twitch Helix API client (set TWITCH_CLIENT_ID + TWITCH_CLIENT_SECRET).
// Gives Scout: live/offline status, current game name, and viewer-made clip views (early-engagement signal).
// Uses an app access token (client credentials) and fetches a new one on 401, so it lasts indefinitely.
import { createLogger } from "../../core/logger.js";

const log = createLogger("helix");

export interface StreamInfo {
  live: boolean;
  game?: string;
  startedAt?: string;
}
export interface ClipStat {
  id: string;
  views: number;
  createdAt: string;
}

export class Helix {
  private token?: string;
  constructor(private clientId: string, private secret: string) {}

  static fromEnv(): Helix | undefined {
    const { TWITCH_CLIENT_ID: id, TWITCH_CLIENT_SECRET: secret } = process.env;
    return id && secret ? new Helix(id, secret) : undefined;
  }

  private async auth() {
    const res = await fetch("https://id.twitch.tv/oauth2/token", {
      method: "POST",
      body: new URLSearchParams({ client_id: this.clientId, client_secret: this.secret, grant_type: "client_credentials" }),
    });
    if (!res.ok) throw new Error(`helix auth ${res.status}`);
    this.token = ((await res.json()) as { access_token: string }).access_token;
  }

  private async get<T>(pathAndQuery: string, retried = false): Promise<T> {
    if (!this.token) await this.auth();
    const res = await fetch(`https://api.twitch.tv/helix/${pathAndQuery}`, {
      headers: { "Client-Id": this.clientId, Authorization: `Bearer ${this.token}` },
    });
    if (res.status === 401 && !retried) {
      this.token = undefined; // expired → new token, try once more
      return this.get(pathAndQuery, true);
    }
    if (!res.ok) throw new Error(`helix ${pathAndQuery.split("?")[0]} ${res.status}`);
    return (await res.json()) as T;
  }

  async userId(login: string): Promise<string> {
    const r = await this.get<{ data: { id: string }[] }>(`users?login=${encodeURIComponent(login)}`);
    if (!r.data[0]) throw new Error(`no Twitch user "${login}"`);
    return r.data[0].id;
  }

  async stream(login: string): Promise<StreamInfo> {
    const r = await this.get<{ data: { game_name: string; started_at: string }[] }>(`streams?user_login=${encodeURIComponent(login)}`);
    return r.data[0] ? { live: true, game: r.data[0].game_name, startedAt: r.data[0].started_at } : { live: false };
  }

  async recentClips(broadcasterId: string, sinceMs: number): Promise<ClipStat[]> {
    const started = new Date(sinceMs).toISOString();
    const r = await this.get<{ data: { id: string; view_count: number; created_at: string }[] }>(
      `clips?broadcaster_id=${broadcasterId}&started_at=${started}&first=50`,
    );
    return r.data.map((c) => ({ id: c.id, views: c.view_count, createdAt: c.created_at }));
  }
}

/** Turns successive clip polls into views/min for the newest clip vs its peers. */
export class EngagementTracker {
  private seen = new Map<string, { firstViews: number; firstAt: number; created: number; vpm: number }>();

  update(clips: ClipStat[], now = Date.now()) {
    for (const c of clips) {
      const created = Date.parse(c.createdAt);
      const prev = this.seen.get(c.id);
      if (!prev) this.seen.set(c.id, { firstViews: c.views, firstAt: now, created, vpm: c.views / Math.max(1, (now - created) / 60_000) });
      else prev.vpm = c.views / Math.max(1, (now - created) / 60_000);
    }
    for (const [id, c] of this.seen) if (now - c.created > 60 * 60_000) this.seen.delete(id); // keep an hour
  }

  /** Fastest clip made in the last 10 min, plus everyone else's rates as the baseline. */
  current(now = Date.now()): { clipViewsPerMin?: number; peerClipViewsPerMin: number[] } {
    const all = [...this.seen.values()];
    const fresh = all.filter((c) => now - c.created <= 10 * 60_000).sort((a, b) => b.vpm - a.vpm)[0];
    return { clipViewsPerMin: fresh?.vpm, peerClipViewsPerMin: all.filter((c) => c !== fresh).map((c) => c.vpm) };
  }
}

export { log as helixLog };
