# Media Goons — Phase 1 pipeline

Four agents that turn livestream moments into posted Shorts/TikToks/Reels: **Scout → Editor → Metadata → Publisher**, joined by a crash-safe file queue.

```bash
npm install
npm run demo        # simulated stream → 2 clips detected, cut to 9:16, captioned, "published" (dry run)
npm run status      # queue counts, published clips with latency, failures
npm test            # 21 tests incl. long-run behaviour (reconnects, restarts, cleanup, budgets)
npm run typecheck
```
Needs Node 22+ and ffmpeg on PATH (+ `pip install streamlink` for live Twitch). Nothing posts for real until `MG_DRY_RUN=false`.

### Live Twitch
```bash
MG_SOURCES=twitch:somestreamer npm run dev           # runs until Ctrl-C; waits through offline periods
# optional: TWITCH_CLIENT_ID / TWITCH_CLIENT_SECRET → game name + viewer-clip engagement signal
```

### Test on a recording first
```bash
MG_SOURCES="file:/path/vod.mp4|/path/chat.json" npm run dev   # same buffer + analysis code as live, runs to the end
MG_REPLAY_RATE=1 ...                                         # real time instead of as-fast-as-possible
```
Chat logs: TwitchDownloader JSON or JSON lines `{"t": seconds, "text": "..."}`.

## Architecture: 7 layers

Each layer may only import from layers **below** it. That's what keeps the agents swappable and the core testable.

```
 7  orchestrator/   Supervisor: boot-time crash recovery, restart-with-backoff, heartbeat, graceful stop
 6  agents/         StageWorker base + Scout, Editor, Metadata, Publisher  (one job each)
 5  media/          ffmpeg graph builder: 9:16 split/blur-fill, hook trim, safe-zone subtitles (.ass)
 4  adapters/       sources/ (Twitch live, Replay, Simulated — all on a shared MediaBuffer)  llm/ (Template | Claude, whisper.cpp)  platforms/ (YT, TikTok, IG + quota ledger)
 3  signals/        5 pure scoring functions + weighted composite + vibe tags
 2  queue/          FileQueue: atomic publish / claim / advance / DLQ / orphan recovery
 1  core/           job.json schema (zod), config (weights, thresholds, API caps), logger, RetryableError
```
Platform uploads are dry-run stubs with the real API calls written out as TODOs.

### Why this shape (pattern choices)

| Decision | Choice | Reason |
|---|---|---|
| Orchestration pattern | **Sequential pipeline** for clip flow, **supervisor** for lifecycle only | The task order is fixed (detect→edit→caption→post), so a router/LLM supervisor deciding "who's next" adds latency and cost for nothing. The supervisor handles what pipelines are bad at: restarts, retries, health. |
| Agent communication | **Shared state document** (`job.json`) via a queue, never agent-to-agent calls | Agents can't break each other; each stage can be rerun on its own; a clip's whole history is in one file. |
| Queue | Folder per stage, folder per clip, `rename()` for every transition | `rename` is atomic on one filesystem, so a clip is always in exactly one stage and two workers can't claim the same one. Swappable later for Redis/BullMQ/SQS behind the same methods. |
| Failure | `RetryableError` → back to stage with `retry_at`; anything else → `99_failed` | Rate limits shouldn't kill a clip; a corrupt video shouldn't loop forever. `npx tsx src/cli.ts retry-failed` requeues the DLQ. |
| Publishing | Per-platform IDs saved after each upload; retries skip platforms already done | No double-posting when YouTube succeeds and TikTok hits its cap. |
| AI calls | Behind interfaces with an offline fallback | Pipeline runs and tests pass with no API keys; Claude/Whisper slot in by env var. |

### Data flow

```
StreamSource ──sample()──▶ Scout ──score ≥ 75──▶ queue/01_raw/<clip_id>/{job.json, raw.mp4}
                                                     │ claim (rename → .processing/editor)
                                                     ▼
                                Editor ──▶ queue/02_edited/<clip_id>/{…, edited.mp4, subs.ass}
                                                     ▼
                              Metadata ──▶ queue/03_ready/<clip_id>/  (titles, captions, hashtags in job.json)
                                                     ▼
                             Publisher ──▶ queue/04_published/<clip_id>/  (ids, published_at, latency_minutes)
                     any stage, hard error ──▶ queue/99_failed/<clip_id>/ (error_message, failed_stage)
```

## Long-stream behaviour

| Risk on an 8–12h stream | What handles it |
|---|---|
| More good moments than platforms allow | **Daily clip budget** (`MG_DAILY_CLIP_BUDGET`, default 12): threshold rises 75→92 as it's spent, so later clips must be better. Persisted, survives restarts. |
| Platform caps (TikTok ~15/day, YouTube ~66–100) | Cap errors wait for the reset **without** counting as a failed attempt; Publisher drops clips older than `MG_MAX_PUBLISH_DELAY_H` (6h) — the first-mover window has passed. |
| Chat disconnects | IRC client answers PINGs, obeys `RECONNECT`, sends its own keepalive PING (no PONG in 15s = dead socket), backoff 1→30s. |
| Ad breaks / buffering / stream drops | Watchdog: no video for 20s = `stalled`, 90s = ingest restarted. streamlink exit = `offline`, retried every 60s. Each restart is a new buffer epoch: stream time keeps counting, clips never splice across a gap. |
| Disk | Rolling 3-min segment buffer (deleted behind Scout unless a capture is using them); `raw.mp4` deleted after editing; published videos pruned after `MG_RETENTION_DAYS` (7), job.json kept. |
| Memory | All history bounded: 5 min chat, 5 min audio, 10 s score history. Flat ~220 MB RSS over a 2h replay. |
| Agent crashes | Supervisor restart budget resets after 10 min of stable running, so blips spread over a day can't kill an agent. |
| Chat lags the moment by ~2–5 s | Scout combines each signal's peak over a 10s reaction window and clips at the on-stream moment (scream/chaos), not at chat's reaction. |
| Twitch HEVC/AV1 "enhanced broadcasting" | streamlink asks for h264 only. |

## Config (env)

| Var | Default | |
|---|---|---|
| `MG_DRY_RUN` | `true` | `false` to really post |
| `MG_VIRALITY_THRESHOLD` | `75` | Scout export threshold |
| `MG_SOURCES` | `sim:example_streamer` | comma list: `sim:<name>`, `twitch:<login>`, `file:<video>[\|<chat>]` |
| `MG_DAILY_CLIP_BUDGET` | `12` | clips/day across all sources |
| `MG_OFFLINE_END_MIN` | `0` | stop watching after N min offline (0 = wait for next stream) |
| `MG_CHAT_SHIFT_SEC` | `0` | nudge chat timing if your measured delay differs |
| `MG_STREAMLINK_ARGS` | – | extra streamlink args, e.g. `--twitch-api-header` |
| `TWITCH_CLIENT_ID`, `TWITCH_CLIENT_SECRET` | – | Helix: game name + clip engagement |
| `MG_PLATFORMS` | `youtube,tiktok,instagram` | |
| `ANTHROPIC_API_KEY` | – | switches Agent 3 from templates to Claude |
| `MG_WHISPER_BIN`, `MG_WHISPER_MODEL` | – | whisper.cpp for word-level subtitles |
| `MG_TIKTOK_AUDITED` | `false` | unaudited apps post `SELF_ONLY` |

Signal weights live in `src/core/config.ts` (30/20/20/15/15 from the spec).

## Build order from here

1. **Point it at a real channel** for an hour; back-test the threshold and weights on 2–3 downloaded VODs + chat logs with the replay source. Check `MG_CHAT_SHIFT_SEC` against a moment you can see.
2. **Facecam positions** per test channel (`FACECAMS` in `agents/editor.ts`) → split layout.
3. **whisper.cpp** for subtitles; hook-title overlay; pacing zooms.
4. **YouTube upload** (OAuth, quota-aware) → TikTok (stays private until audit) → Instagram.
5. Analytics job: pull 3s-hold / watch % back into `job.json` to compare against manual edits (Phase 1 key metric).

Known limits: no live face-tracking signal yet (its weight is shared across the others); the quota ledger lock is per process (run one Publisher, or move it to SQLite/Redis before scaling out); the queue assumes one machine/filesystem; the budget is linear, not time-of-day aware.
