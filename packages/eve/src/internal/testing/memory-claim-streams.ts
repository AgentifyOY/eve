import type { ClaimStreams } from "#execution/step-copy-claim.js";

/** A World's ordered streams in memory, each call yielding first so two copies interleave. */
export function memoryClaimStreams(): ClaimStreams {
  const streams = new Map<string, Uint8Array[]>();
  return {
    async write(_runId, name, chunk) {
      await new Promise((resolve) => setImmediate(resolve));
      const bytes = typeof chunk === "string" ? new TextEncoder().encode(chunk) : chunk;
      streams.set(name, [...(streams.get(name) ?? []), bytes]);
    },
    async getChunks(_runId, name, options) {
      await new Promise((resolve) => setImmediate(resolve));
      const chunks = (streams.get(name) ?? []).slice(0, options?.limit);
      return { data: chunks.map((data) => ({ data })) };
    },
  };
}
