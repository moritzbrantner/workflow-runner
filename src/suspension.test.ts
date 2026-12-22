import { test } from "bun:test";
import assert from "node:assert/strict";

import { createWorkflowRunner } from "./index.js";
import type { ExecutableWorkflow, WorkflowRunCheckpoint } from "./types.js";

const port = (id: string) => ({ id, type: { kind: "any" } });
const edge = (id: string, source: string, sourcePort: string, target: string) => ({
  id,
  sourceNodeId: source,
  sourcePortId: sourcePort,
  targetNodeId: target,
  targetPortId: "in",
});

const approvalWorkflow: ExecutableWorkflow = {
  format: "@moritzbrantner/workflow/compiled",
  version: 1,
  nodes: [
    { id: "draft", kind: "custom.draft", outputs: [port("value")] },
    {
      id: "review",
      kind: "custom.approval",
      inputs: [port("in")],
      outputs: [port("approved"), port("rejected")],
    },
    { id: "publish", kind: "custom.publish", inputs: [port("in")], outputs: [port("result")] },
    { id: "discard", kind: "custom.discard", inputs: [port("in")], outputs: [port("result")] },
  ],
  edges: [
    edge("e1", "draft", "value", "review"),
    edge("e2", "review", "approved", "publish"),
    edge("e3", "review", "rejected", "discard"),
  ],
  order: ["draft", "review", "publish", "discard"],
};

function createApprovalRunner() {
  const calls: Record<string, number> = {};
  const count = (kind: string) => {
    calls[kind] = (calls[kind] ?? 0) + 1;
  };
  const runner = createWorkflowRunner({
    executors: {
      "custom.draft": () => {
        count("draft");
        return { outputs: { value: "release notes" } };
      },
      "custom.approval": ({ inputs, resume }) => {
        count("approval");
        if (!resume) {
          return { suspend: { taskId: "review-1", request: { approve: inputs.in } } };
        }
        const { decision } = resume.response as { decision: "approve" | "reject" };
        return {
          outputs: decision === "approve" ? { approved: inputs.in } : { rejected: inputs.in },
        };
      },
      "custom.publish": ({ inputs }) => {
        count("publish");
        return { outputs: { result: `published ${String(inputs.in)}` } };
      },
      "custom.discard": () => {
        count("discard");
        return { outputs: { result: "discarded" } };
      },
    },
  });
  return { runner, calls };
}

async function suspend(runner: ReturnType<typeof createWorkflowRunner>, runId = "run-1") {
  const result = await runner.dispatch({ runId, workflow: approvalWorkflow });
  assert.equal(result.status, "suspended");
  if (result.status !== "suspended") {
    throw new Error("expected suspension");
  }
  // The checkpoint must survive durable JSON storage unchanged.
  const stored = JSON.parse(JSON.stringify(result.checkpoint)) as WorkflowRunCheckpoint;
  assert.deepEqual(stored, result.checkpoint);
  return { result, checkpoint: stored };
}

test("suspends at a waiting node with a JSON-safe checkpoint", async () => {
  const { runner, calls } = createApprovalRunner();
  const { result, checkpoint } = await suspend(runner);

  assert.equal(checkpoint.runId, "run-1");
  assert.match(checkpoint.workflowDigest, /^sha256:[0-9a-f]{64}$/);
  assert.deepEqual(checkpoint.waiting, {
    nodeId: "review",
    taskId: "review-1",
    request: { approve: "release notes" },
    attempt: 1,
  });
  assert.deepEqual(Object.keys(checkpoint.completed), ["draft"]);
  assert.deepEqual(calls, { draft: 1, approval: 1 });
  assert.deepEqual(result.events.map((event) => event.type).slice(-2), [
    "node.suspended",
    "run.suspended",
  ]);
});

test("resumes the same run on approval without re-running completed nodes", async () => {
  const { runner, calls } = createApprovalRunner();
  const { checkpoint } = await suspend(runner);

  const resumed = await runner.dispatch({
    runId: "run-1",
    workflow: approvalWorkflow,
    resume: { checkpoint, response: { decision: "approve" } },
  });

  assert.equal(resumed.status, "succeeded");
  assert.deepEqual(calls, { draft: 1, approval: 2, publish: 1 });
  assert.equal(resumed.nodeResults.discard?.status, "skipped");
  if (resumed.status === "succeeded") {
    assert.equal(resumed.output, "published release notes");
  }
  assert.equal(resumed.events[0]?.type, "run.resumed");
});

test("routes a rejection through its declared branch", async () => {
  const { runner, calls } = createApprovalRunner();
  const { checkpoint } = await suspend(runner);

  const resumed = await runner.dispatch({
    runId: "run-1",
    workflow: approvalWorkflow,
    resume: { checkpoint, response: { decision: "reject" } },
  });

  assert.equal(resumed.status, "succeeded");
  assert.equal(resumed.nodeResults.publish?.status, "skipped");
  assert.equal(calls.discard, 1);
  assert.equal(calls.publish, undefined);
});

test("rejects a checkpoint for another run or workflow before any executor runs", async () => {
  const { runner, calls } = createApprovalRunner();
  const { checkpoint } = await suspend(runner);
  const changed: ExecutableWorkflow = {
    ...approvalWorkflow,
    nodes: approvalWorkflow.nodes.map((node) =>
      node.id === "publish" ? Object.assign({}, node, { data: { channel: "other" } }) : node,
    ),
  };

  for (const request of [
    { runId: "run-2", workflow: approvalWorkflow },
    { runId: "run-1", workflow: changed },
  ]) {
    const result = await runner.dispatch({
      ...request,
      resume: { checkpoint, response: { decision: "approve" } },
    });
    assert.equal(result.status, "failed");
    if (result.status === "failed") {
      assert.equal(result.error.code, "invalid-checkpoint");
    }
  }
  assert.deepEqual(calls, { draft: 1, approval: 1 });
});

test("a completed stream cannot become a resumable checkpoint", async () => {
  const streamPort = (id: string) => ({ ...port(id), payload: { mode: "streamed" as const } });
  const workflow: ExecutableWorkflow = {
    format: approvalWorkflow.format,
    version: 1,
    nodes: [
      { id: "stream", kind: "produce", outputs: [streamPort("value")] },
      { id: "wait", kind: "review", inputs: [streamPort("in")] },
    ],
    edges: [edge("input", "stream", "value", "wait")],
    order: ["stream", "wait"],
  };
  let closed = false;
  async function* generate() {
    try {
      yield 1;
      yield 2;
    } finally {
      closed = true;
    }
  }
  const runner = createWorkflowRunner({
    streamQueueCapacity: 1,
    executors: {
      produce: () => ({ outputs: { value: generate() } }),
      review: async ({ inputs }) => {
        for await (const chunk of inputs.in as AsyncIterable<number>) {
          assert.equal(chunk, 1);
          break;
        }
        return { suspend: { taskId: "check" } };
      },
    },
  });
  const result = await runner.dispatch({ runId: "streaming", workflow });
  assert.equal(closed, true);
  assert.equal(result.status, "failed");
  if (result.status !== "failed") return;
  assert.equal(result.error.code, "invalid-checkpoint");
  assert.equal(result.error.nodeId, "stream");
  assert.equal(result.nodeResults.stream?.status, "succeeded");
  assert.equal("checkpoint" in result, false);
  assert.deepEqual(
    result.events.map((event) => event.type),
    [
      "run.started",
      "node.started",
      "node.succeeded",
      "node.started",
      "node.suspended",
      "run.failed",
    ],
  );
});

test("checkpoint capture rejects values that cannot be replayed as JSON", async () => {
  const stream = {
    async *[Symbol.asyncIterator]() {
      yield 1;
    },
  };
  await Promise.all(
    [stream, () => 1, 1n, new Proxy({}, {})].map(async (value) => {
      const runner = createWorkflowRunner({
        executors: {
          "custom.draft": () => ({ outputs: { value } }),
          "custom.approval": () => ({ suspend: { taskId: "pending" } }),
        },
      });
      const result = await runner.dispatch({ runId: "invalid", workflow: approvalWorkflow });
      assert.equal(result.status, "failed");
      if (result.status !== "failed") return;
      assert.equal(result.error.code, "invalid-checkpoint");
      assert.equal(result.error.nodeId, "draft");
      assert.equal(result.events.at(-1)?.type, "run.failed");
      assert.ok(!result.events.some((event) => event.type === "run.suspended"));
    }),
  );
});

test("checkpoint capture snapshots the waiting request and rejects an unsafe one", async () => {
  const request: { choice: unknown } = { choice: "original" };
  const runner = createWorkflowRunner({
    executors: {
      "custom.draft": () => ({ outputs: { value: "draft" } }),
      "custom.approval": () => ({ suspend: { taskId: "pending", request } }),
    },
  });
  const result = await runner.dispatch({ runId: "original", workflow: approvalWorkflow });
  assert.equal(result.status, "suspended");
  if (result.status !== "suspended") return;
  request.choice = 1n;
  assert.deepEqual(result.checkpoint.waiting.request, { choice: "original" });
  const bad = await runner.dispatch({ runId: "bad", workflow: approvalWorkflow });
  assert.equal(bad.status === "failed" && bad.error.code, "invalid-checkpoint");
  assert.equal(bad.status === "failed" && bad.error.nodeId, "review");
});

test("resume rejects an uncloneable completed value before executing any node", async () => {
  const { runner, calls } = createApprovalRunner();
  const { checkpoint } = await suspend(runner);
  checkpoint.completed.draft!.outputs.value = () => "not replayable";
  const result = await runner.dispatch({
    runId: checkpoint.runId,
    workflow: approvalWorkflow,
    resume: { checkpoint, response: {} },
  });
  assert.equal(result.status === "failed" && result.error.code, "invalid-checkpoint");
  assert.deepEqual(
    result.events.map((event) => event.type),
    ["run.failed"],
  );
  assert.deepEqual(calls, { draft: 1, approval: 1 });
});

/** A waiting step beside an independent node that is still running when the wait begins. */
const parallelWaitWorkflow: ExecutableWorkflow = {
  format: "@moritzbrantner/workflow/compiled",
  version: 1,
  nodes: [
    { id: "review", kind: "custom.wait" },
    { id: "charge", kind: "custom.charge" },
  ],
  edges: [],
  order: ["review", "charge"],
};

const settleSoon = () => new Promise((resolve) => setImmediate(resolve));

test("a node that fails beside a waiting step fails the run instead of re-running on resume", async () => {
  const runner = createWorkflowRunner({
    executors: {
      "custom.wait": () => ({ suspend: { taskId: "review" } }),
      "custom.charge": async () => {
        await settleSoon();
        throw new Error("card declined");
      },
    },
  });
  const result = await runner.dispatch({ runId: "parallel", workflow: parallelWaitWorkflow });

  assert.equal(result.status, "failed");
  assert.equal(result.status === "failed" && result.error.nodeId, "charge");
  assert.equal(
    result.events.some((event) => event.type === "run.suspended"),
    false,
  );
});

test("cancelling while a waiting step lets other nodes finish cancels the run", async () => {
  const controller = new AbortController();
  const runner = createWorkflowRunner({
    executors: {
      "custom.wait": () => ({ suspend: { taskId: "review" } }),
      "custom.charge": async ({ signal }) => {
        await settleSoon();
        controller.abort(new Error("stop"));
        signal.throwIfAborted();
        return {};
      },
    },
  });
  const result = await runner.dispatch({
    runId: "parallel",
    workflow: parallelWaitWorkflow,
    signal: controller.signal,
  });

  assert.equal(result.status, "cancelled");
});
