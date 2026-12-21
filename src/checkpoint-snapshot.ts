import { isJsonSafeValue } from "./evidence.js";
import { fail } from "./run-errors.js";
import type { WorkflowRunCheckpoint, WorkflowRunError } from "./types.js";

function invalidSnapshot(nodeId: string): WorkflowRunError {
  return fail(
    "invalid-checkpoint",
    `Checkpoint data for node ${nodeId} must be cloneable and JSON-safe.`,
    { nodeId },
  );
}

/** Stage the entire checkpoint before publishing it or restoring any results. */
export function snapshotCheckpoint(
  checkpoint: WorkflowRunCheckpoint,
): WorkflowRunCheckpoint | WorkflowRunError {
  let nodeId = checkpoint.waiting.nodeId;
  try {
    if (!isJsonSafeValue(checkpoint.waiting)) return invalidSnapshot(nodeId);
    const waiting = structuredClone(checkpoint.waiting);
    const completed: WorkflowRunCheckpoint["completed"] = {};
    for (const [id, result] of Object.entries(checkpoint.completed)) {
      nodeId = id;
      if (!isJsonSafeValue(result)) return invalidSnapshot(id);
      completed[id] = structuredClone(result);
    }
    return { ...checkpoint, waiting, completed };
  } catch {
    // A proxy can look like plain JSON but still fail structured cloning.
    return invalidSnapshot(nodeId);
  }
}
