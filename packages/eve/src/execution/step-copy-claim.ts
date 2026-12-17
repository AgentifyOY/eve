import { createHash } from "node:crypto";

/** The part of a Workflow World's streams a step copy's claim uses. */
export interface ClaimStreams {
  write(runId: string, name: string, chunk: string | Uint8Array): Promise<void>;
  getChunks(
    runId: string,
    name: string,
    options?: { readonly limit?: number },
  ): Promise<{ readonly data: readonly { readonly data: Uint8Array }[] }>;
}

/**
 * Whether this copy of a step attempt is the first to claim it. Each copy appends a token of its
 * own to the attempt's claim stream, then reads the stream's first chunk. A stream's chunks have
 * one order for every reader, so all copies read the same first token and exactly one finds its
 * own, however their calls interleave.
 */
export async function claimFirstCopy(
  streams: ClaimStreams,
  runId: string,
  name: string,
): Promise<boolean> {
  const token = crypto.randomUUID();
  await streams.write(runId, name, token);
  const [first] = (await streams.getChunks(runId, name, { limit: 1 })).data;
  if (first === undefined) throw new Error("A step copy's claim was written but not read back.");
  return new TextDecoder().decode(first.data) === token;
}

/**
 * The claim stream of attempt `attempt` of step `stepId` in run `runId`, named as Workflow names a
 * run's own streams so every World stores it.
 */
export function stepClaimStreamName(runId: string, stepId: string, attempt: number): string {
  const namespace = Buffer.from(`eve.step-claim:${stepId}:${attempt}`, "utf-8").toString(
    "base64url",
  );
  return `${runId.replace("wrun_", "strm_")}_user_${namespace}`;
}

/** What {@link runOnce} found: whether this caller ran it, and the value the one run returned. */
export interface RunOnceResult {
  readonly ran: boolean;
  readonly value: string;
}

/** A once stream holds a claim, a release and a result per caller; more is a caller flooding it. */
const MAX_ONCE_CHUNKS = 256;

/**
 * Runs `run` once across every caller that asks with stream `name`, however their calls
 * interleave, and gives each caller the value the one run returned. Callers append claims to the
 * stream; the first claim not released runs. A run that throws releases its claim, so a caller
 * still waiting takes over: a failed run is not a result. A caller that waits `waitMs` without a
 * result throws {@link RunOnceWaitError}.
 */
export async function runOnce(
  streams: ClaimStreams,
  runId: string,
  name: string,
  run: () => Promise<string>,
  options: { readonly waitMs: number; readonly pollMs: number },
): Promise<RunOnceResult> {
  const append = (chunk: OnceChunk) => streams.write(runId, name, JSON.stringify(chunk));
  const claim = async () => {
    const id = crypto.randomUUID();
    await append({ claim: id });
    return id;
  };
  let me = await claim();
  const deadline = Date.now() + options.waitMs;
  for (;;) {
    const { data } = await streams.getChunks(runId, name, { limit: MAX_ONCE_CHUNKS });
    if (data.length >= MAX_ONCE_CHUNKS) throw new Error(`Once stream "${name}" is full.`);
    const state = readOnceStream(data.map((chunk) => new TextDecoder().decode(chunk.data)));
    if (state.value !== undefined) return { ran: false, value: state.value };
    if (state.owner === me) {
      let value: string;
      try {
        value = await run();
      } catch (error) {
        await append({ release: me });
        throw error;
      }
      await append({ done: me, value });
      return { ran: true, value };
    }
    // Every claim so far, this caller's too, was released by a run that failed: claim again.
    if (state.owner === undefined) {
      me = await claim();
      continue;
    }
    if (Date.now() >= deadline) throw new RunOnceWaitError(name);
    await new Promise((resolve) => setTimeout(resolve, options.pollMs));
  }
}

/** A caller of {@link runOnce} waited for another caller's run and got no result in time. */
export class RunOnceWaitError extends Error {
  constructor(name: string) {
    super(`Waited for the run claimed on once stream "${name}" without a result.`);
    this.name = "RunOnceWaitError";
  }
}

type OnceChunk =
  | { readonly claim: string }
  | { readonly release: string }
  | { readonly done: string; readonly value: string };

function readOnceStream(chunks: readonly string[]): {
  readonly owner?: string;
  readonly value?: string;
} {
  let owner: string | undefined;
  for (const text of chunks) {
    const chunk = JSON.parse(text) as Partial<
      Record<"claim" | "release" | "done" | "value", string>
    >;
    if (chunk.done !== undefined) return { value: chunk.value ?? "" };
    if (chunk.claim !== undefined) owner ??= chunk.claim;
    else if (chunk.release !== undefined && chunk.release === owner) owner = undefined;
  }
  return { owner };
}

/** A once stream on run `runId`, named for `key` as Workflow names a run's own streams. */
export function onceStreamName(runId: string, key: string): string {
  const digest = createHash("sha256").update(key).digest("base64url");
  return `${runId.replace("wrun_", "strm_")}_user_${Buffer.from(`eve.once:${digest}`, "utf-8").toString("base64url")}`;
}
