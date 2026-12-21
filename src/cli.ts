// Entry point.
//   npm run demo      → simulated stream through all 4 agents, then exits with a report
//   npm run dev       → long-running pipeline (MG_SOURCES=sim:streamer1,sim:streamer2 for now)
//   npm run status    → queue counts + latest published/failed clips
//   tsx src/cli.ts retry-failed → move 99_failed clips back to the stage they failed in
import fs from "node:fs/promises";
import path from "node:path";
import { config } from "./core/config.js";
import { FileQueue } from "./queue/fileQueue.js";
import { Supervisor } from "./orchestrator/supervisor.js";
import { ScoutAgent } from "./agents/scout.js";
import { EditorAgent } from "./agents/editor.js";
import { MetadataAgent } from "./agents/metadata.js";
import { PublisherAgent } from "./agents/publisher.js";
import { sleep } from "./agents/base.js";
import { SimulatedSource } from "./adapters/sources/simulated.js";
import { TwitchSource } from "./adapters/sources/twitch.js";
import { ReplaySource } from "./adapters/sources/replay.js";
import type { StreamSource } from "./adapters/sources/types.js";

/** MG_SOURCES: comma list of sim:<name> | twitch:<login> | file:<video>[|<chat log>] */
function sourcesFromEnv(): StreamSource[] {
  return (process.env.MG_SOURCES ?? "sim:example_streamer").split(",").map((spec, i): StreamSource => {
    const kind = spec.slice(0, spec.indexOf(":"));
    const arg = spec.slice(spec.indexOf(":") + 1);
    if (kind === "twitch") return new TwitchSource(`src${i}_${arg}`, arg);
    if (kind === "file") {
      const [video, chat] = arg.split("|");
      return new ReplaySource(`src${i}`, video, chat);
    }
    return new SimulatedSource(`src${i}`, arg);
  });
}

function buildPipeline(queue: FileQueue, sources: StreamSource[], idleMs = config.pollMs) {
  const scout = new ScoutAgent(queue, sources, { beforeSec: 20, afterSec: 10, idleMs });
  const workers = [new EditorAgent(queue), new MetadataAgent(queue), new PublisherAgent(queue)];
  return { scout, workers, all: [scout, ...workers] };
}

async function demo() {
  const queue = new FileQueue(config.queueRoot);
  const sources = [new SimulatedSource("demo", "example_streamer", "Valorant", [120, 260], 300, 5)];
  await runToCompletion(queue, sources, 20);
}

/** Run until every source has ended and every clip has left the pipeline (sim + replay). */
async function runToCompletion(queue: FileQueue, sources: StreamSource[], idleMs = config.pollMs) {
  const { scout, workers, all } = buildPipeline(queue, sources, idleMs);
  const sup = new Supervisor(queue, all, { heartbeatMs: 15_000, maxRestarts: 2, stableMs: 600_000, janitorMs: 3_600_000 });
  const running = sup.run();
  await sleep(500); // let the supervisor boot
  for (;;) {
    const c = await queue.counts();
    if (!scout.stats().running && c["01_raw"] + c["02_edited"] + c["03_ready"] + c.in_flight === 0) break;
    if (!scout.stats().running && c.in_flight === 0) {
      // clips parked on a far-off retry (e.g. a platform cap until midnight) shouldn't hold the run open
      const waiting = [...(await queue.list("01_raw")), ...(await queue.list("02_edited")), ...(await queue.list("03_ready"))];
      if (waiting.every((j) => j.retry_at && Date.parse(j.retry_at) - Date.now() > 5 * 60_000)) {
        console.log(`${waiting.length} clip(s) parked until their retry time; run again later to publish them.`);
        break;
      }
    }
    await sleep(500);
  }
  for (const w of workers) w.stop();
  await running;
  await status();
}

async function status() {
  const queue = new FileQueue(config.queueRoot);
  console.log("\nQueue:", await queue.counts());
  for (const j of await queue.list("04_published"))
    console.log(`  ✅ ${j.clip_id}  score ${j.scores.total}  "${j.output.hook_title}"  ${j.output.duration_sec}s  latency ${j.publishing.latency_minutes} min  yt=${j.publishing.youtube_id}`);
  for (const j of await queue.list("99_failed")) console.log(`  ❌ ${j.clip_id}  ${j.error_message}`);
}

async function retryFailed() {
  const queue = new FileQueue(config.queueRoot);
  const dir = queue.stageDir("99_failed");
  for (const j of await queue.list("99_failed")) {
    const stage = j.failed_stage ?? "01_raw";
    const file = path.join(dir, j.clip_id, "job.json");
    await fs.writeFile(file, JSON.stringify({ ...j, status: stage, attempts: 0, retry_at: undefined, error_message: undefined }, null, 2));
    await fs.rename(path.join(dir, j.clip_id), path.join(queue.stageDir(stage), j.clip_id));
    console.log(`requeued ${j.clip_id} → ${stage}`);
  }
}

const cmd = process.argv[2] ?? "demo";
const commands: Record<string, () => Promise<void>> = {
  demo,
  status,
  "retry-failed": retryFailed,
  run: async () => {
    const queue = new FileQueue(config.queueRoot);
    const sources = sourcesFromEnv();
    // live sources run until Ctrl-C; replays/sims run to the end of the recording, then report
    if (sources.some((s) => s.platform === "twitch")) await new Supervisor(queue, buildPipeline(queue, sources).all).run();
    else await runToCompletion(queue, sources);
  },
};
const main = commands[cmd];
if (!main) {
  console.error(`unknown command "${cmd}" (demo | run | status | retry-failed)`);
  process.exit(1);
}
main().catch((e) => {
  console.error(e);
  process.exit(1);
});
