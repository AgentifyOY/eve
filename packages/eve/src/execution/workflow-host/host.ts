import { getStepMetadata, getWorkflowMetadata } from "#compiled/@workflow/core/index.js";
import { RunExpiredError } from "#compiled/@workflow/errors/index.js";
import type { DeliverHookPayload } from "#channel/types.js";
import { CLAIMED_STEP_WAIT_MS, installDurableHost, type DurableHost } from "#execution/hosts.js";
import type { AuthorizationCallbackPayload } from "#execution/session-inbox/inbox.js";
import type { SessionLineStore } from "#execution/session-line-store.js";
import { resumeSignInCallback } from "#execution/session-inbox/owner.js";
import { resumeSessionInbox } from "#execution/session-inbox/resume.js";
import { resolveWorkflowCallbackBaseUrl } from "#execution/workflow-callback-url.js";
import { createWorkflowRuntime } from "#execution/workflow-runtime.js";
import {
  claimFirstCopy,
  onceStreamName,
  runOnce,
  stepClaimStreamName,
} from "#execution/step-copy-claim.js";
import {
  findConnectionEventOwner,
  retireConnectionEventOwner,
  startConnectionEventOwner,
} from "#runtime/connections/events/owner.js";
import { cancelRun, getRun, getWorld, resumeHook } from "#internal/workflow/runtime.js";

// Workflow as this realm's durable host: the hooks, runs and session streams no host here holds
// live on Workflow, and its steps are retried. It's installed with the code that runs on Workflow:
// its builtin steps, which every Workflow step bundle registers (`internal/workflow/builtins.ts`),
// and `createWorkflowRuntime`.

/** Each session's stream is the readable of the run that started it. */
const workflowLineStore: SessionLineStore = {
  readable: (sessionId, startIndex) => getRun(sessionId).getReadable({ startIndex }),
  async tail(sessionId) {
    // The readable is never consumed; cancel it so the unread source does not linger.
    const readable = getRun(sessionId).getReadable();
    try {
      const [, tailIndex] = await Promise.all([
        workflowLineStore.assertReadable(sessionId),
        readable.getTailIndex(),
      ]);
      return tailIndex;
    } finally {
      await readable.cancel().catch(() => {});
    }
  },
  // Cheaper than `tail`, whose lookup on the local world opens every chunk file.
  async assertReadable(sessionId) {
    const world = await getWorld();
    const run = await world.runs.get(sessionId, { resolveData: "none" });
    // Purging can leave chunk records behind; their count does not imply readable data.
    if (run.expiredAt !== undefined && run.expiredAt.getTime() <= Date.now()) {
      throw new RunExpiredError(
        "Session history is no longer available.",
        sessionId,
        run.status,
        run.expiredAt,
      );
    }
  },
};

/** Workflow's host. Its step metadata names the attempt; outside a step there's none. */
export const workflowHost: DurableHost = {
  name: "workflow",
  deliver: async (to, payload) => {
    if ("hook" in to) await resumeHook(to.hook, payload);
    else if ("session" in to) await resumeSessionInbox(to.session, payload as DeliverHookPayload);
    else await resumeSignInCallback(to.signIn, payload as AuthorizationCallbackPayload);
  },
  runStatus: async (runId) => await getRun(runId).status,
  cancelRun: async (runId, reason) => {
    await cancelRun(await getWorld(), runId, { cancelReason: reason });
  },
  lineStore: workflowLineStore,
  // Both modules import this one back, so each member reads its binding when it's called.
  createRuntime: (input) => createWorkflowRuntime(input),
  connectionEvents: {
    // Each watch is a run on the current deployment.
    start: (binding, bundle, signal) => startConnectionEventOwner(binding, bundle, signal),
    find: (bindingId) => findConnectionEventOwner(bindingId),
    retire: (bindingId) => retireConnectionEventOwner(bindingId),
  },
  callbackBaseUrl() {
    try {
      const { url } = getWorkflowMetadata();
      return typeof url === "string" ? resolveWorkflowCallbackBaseUrl(url) : undefined;
    } catch (error) {
      // Outside a workflow or step there's no run to call back; anything else is a real failure.
      if (error instanceof Error && error.name === "NotInWorkflowOrStepContextError") {
        return undefined;
      }
      throw error;
    }
  },
  stepAttempt() {
    return currentStep()?.attempt;
  },
  async claimStepCopy() {
    const step = currentStep();
    if (step === undefined) return true;
    const runId = getWorkflowMetadata().workflowRunId;
    return await claimFirstCopy(
      (await getWorld()).streams,
      runId,
      stepClaimStreamName(runId, step.stepId, step.attempt),
    );
  },
  async onceInStep(label, run) {
    const step = currentStep();
    if (step === undefined) return await run();
    const runId = getWorkflowMetadata().workflowRunId;
    // Two sends in one copy can share a label; the nth ask in one copy is the nth in the other.
    const asks = onceAsksInStep.get(step) ?? new Map<string, number>();
    onceAsksInStep.set(step, asks);
    const nth = asks.get(label) ?? 0;
    asks.set(label, nth + 1);
    const name = onceStreamName(runId, `step:${step.stepId}:${step.attempt}:${label}:${nth}`);
    const once = await runOnce((await getWorld()).streams, runId, name, run, {
      pollMs: ONCE_POLL_MS,
      waitMs: ONCE_IN_STEP_WAIT_MS,
    });
    return once.value;
  },
  async onceForHook(token, key, run) {
    const world = await getWorld();
    const hook = await world.hooks.getByToken(token).catch(() => undefined);
    // No hook, nothing to resume: `run` reports that as it would without this.
    if (hook === undefined) {
      await run();
      return true;
    }
    const name = onceStreamName(hook.runId, `hook:${token}:${key}`);
    const once = await runOnce(
      world.streams,
      hook.runId,
      name,
      async () => {
        await run();
        return "";
      },
      { pollMs: ONCE_POLL_MS, waitMs: ONCE_FOR_HOOK_WAIT_MS },
    );
    return once.ran;
  },
  async awaitClaimedStep() {
    const step = currentStep();
    if (step === undefined) return;
    const runId = getWorkflowMetadata().workflowRunId;
    const world = await getWorld();
    const deadline = Date.now() + CLAIMED_STEP_WAIT_MS;
    while (Date.now() < deadline) {
      const stored = await world.steps.get(runId, step.stepId, { resolveData: "none" });
      if (stored.status !== "running" || stored.attempt !== step.attempt) return;
      await new Promise((resolve) => setTimeout(resolve, CLAIMED_STEP_POLL_MS));
    }
  },
};

const CLAIMED_STEP_POLL_MS = 1_000;
/** Per running copy (Workflow makes one step metadata object per execution): asks per label. */
const onceAsksInStep = new WeakMap<object, Map<string, number>>();
const ONCE_POLL_MS = 250;
/** As long as a copy that lost a session step's claim waits for the winner's lines. */
const ONCE_IN_STEP_WAIT_MS = 5 * 60_000;
/** A request stays well inside an HTTP timeout; one that gives up is told to send again. */
const ONCE_FOR_HOOK_WAIT_MS = 10_000;

function currentStep(): ReturnType<typeof getStepMetadata> | undefined {
  try {
    return getStepMetadata();
  } catch (error) {
    if (error instanceof Error && error.name === "NotInStepContextError") return undefined;
    throw error;
  }
}

/** Makes Workflow this realm's durable host. */
export function installWorkflowHost(): void {
  installDurableHost(workflowHost);
}
