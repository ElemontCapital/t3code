import * as Path from "effect/Path";
import * as CodexSampleUsage from "../../usage/CodexSampleUsage.ts";
import { ServerConfig } from "../../config.ts";
import * as ServerSettings from "../../serverSettings.ts";
import { historyResponseItems } from "@t3tools/provider-core/server/handoffBudget";
import { recordCodexSteers } from "./CodexSteerReceipts.ts";
import {
  makeProviderTextDeltaCoalescer,
  type ProviderTextDeltaUpdate,
} from "./ProviderTextDeltaCoalescer.ts";
import {
  CheckpointId,
  EnvironmentId,
  MessageId,
  NodeId,
  ProviderSessionId,
  ProviderThreadId,
  ProviderTurnId,
  RunAttemptId,
  RunId,
  ScheduledTaskId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import type {
  OrchestrationV2ProviderThread,
  OrchestrationV2ProviderTurn,
  OrchestrationV2RuntimeRequest,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ProviderApprovalDecision } from "@t3tools/contracts/providerPolicy";
import { ProviderSetupError } from "@t3tools/contracts/providerSetup";
import type { ServerProviderModel } from "@t3tools/contracts/server";
import { CodexSettings, ServerSettingsError } from "@t3tools/contracts/settings";
import { assert, describe, it } from "@effect/vitest";
import * as CodexClient from "effect-codex-app-server/client";
import * as CodexError from "effect-codex-app-server/errors";
import * as CodexReplay from "effect-codex-app-server/replay";
import * as CodexSchema from "effect-codex-app-server/schema";
import * as Cause from "effect/Cause";
import * as Digest from "effect/crypto/Digest";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as Layer from "effect/Layer";
import * as Logger from "effect/Logger";
import * as Option from "effect/Option";
import * as Predicate from "effect/Predicate";
import * as Queue from "effect/Queue";
import * as Ref from "effect/Ref";
import * as Scheduler from "effect/Scheduler";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";
import * as AdapterHarness from "@t3tools/provider-testing/adapterHarness";
import { makeProviderFailure } from "@t3tools/provider-core/server/failure";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import type * as ProviderContinuationRequests from "@t3tools/provider-core/server/ProviderContinuationRequests";
import * as ProviderEventLoggers from "@t3tools/provider-core/server/ProviderEventLoggers";
import { PROMPT_SUGGESTION_INSTRUCTION } from "@t3tools/provider-core/server/promptSuggestion";
import { MCP_APP_OUTPUT_KEY, readMcpAppReference } from "@t3tools/shared/mcpApp";

import { resolveAttachmentPath, resolveAttachmentPathById } from "../../attachmentStore.ts";
import * as PortScanner from "../../preview/PortScanner.ts";
import { isCodexAudio } from "../../provider/CodexAudio.ts";
import soundWire from "../../provider/testFixtures/codexSoundWire.json" with { type: "json" };
import * as ModelManifest from "../../provider/ModelManifest.ts";
import { resolveProviderCompatibility } from "../../provider/providerCompatibility.ts";
import * as ProviderReplayHarness from "../../../testkit/ProviderReplayHarness.ts";
import { CODEX_DEFAULT_INSTANCE_ID, CODEX_DRIVER_KIND } from "./CodexAdapterSupport.ts";
import * as CodexAdapter from "./CodexAdapter.ts";
import {
  codexRpcError,
  codexTransportError,
  makeFakeCodexClient,
  type FakeCodexClientController,
  type FakeCodexClientOptions,
} from "./CodexFakeClient.ts";

const layerAdapterTest = Layer.merge(AdapterHarness.testLayer(), ServerSettings.layerTest());
const isProviderAdapterEventStreamError = Schema.is(
  ProviderAdapter.ProviderAdapterEventStreamError,
);
const encodeUnknownJson = Schema.encodeUnknownSync(Schema.fromJsonString(Schema.Unknown));
const decodeTurnCompletedNotification = Schema.decodeEffect(
  CodexSchema.V2TurnCompletedNotification,
);

const NOT_STARTED_AFTER_EXIT =
  "The provider could not start this turn: the provider process exited with code 17. Check the server logs for the provider's output, then retry the turn.";

describe("CodexAdapter context usage", () => {
  it("uses the current context rather than cumulative processed tokens", () => {
    const usage = CodexAdapter.codexProviderTurnTokenUsage(
      {
        total: {
          totalTokens: 180_000,
          inputTokens: 160_000,
          cachedInputTokens: 20_000,
          outputTokens: 20_000,
          reasoningOutputTokens: 5_000,
        },
        last: {
          totalTokens: 50_000,
          inputTokens: 45_000,
          cachedInputTokens: 10_000,
          outputTokens: 5_000,
          reasoningOutputTokens: 1_000,
        },
        modelContextWindow: 200_000,
      },
      "2026-08-29T00:00:00.000Z",
    );

    assert.deepEqual(usage, {
      usedTokens: 50_000,
      maxTokens: 200_000,
      inputTokens: 45_000,
      cachedInputTokens: 10_000,
      outputTokens: 5_000,
      reasoningOutputTokens: 1_000,
      updatedAt: "2026-08-29T00:00:00.000Z",
    });
  });
});

describe("CodexAdapter steer receipts", () => {
  it("acknowledges a delegated completion without replacing the last prompt for Tab", () => {
    const threadId = ThreadId.make("parent");
    const runId = RunId.make("run");
    const messageId = MessageId.make("completion");
    const followUp = AdapterHarness.turnMessage("Use the smaller change.", {
      messageId: MessageId.make("follow-up"),
    });
    const turn: Parameters<typeof recordCodexSteers>[0] = {
      subagent: null,
      input: { threadId, runId, message: AdapterHarness.turnMessage("Work.") },
      lastRecordedSteer: followUp,
      pendingSteers: new Map([
        [
          messageId,
          {
            update: {
              type: "steer.updated",
              driver: CODEX_DRIVER_KIND,
              threadId,
              runId,
              messageId,
              status: "pending",
            },
            message: {
              ...AdapterHarness.turnMessage("Task finished.", {
                messageId,
                createdBy: "agent",
                creationSource: "server",
              }),
              delegatedCompletion: {
                parentRunId: runId,
                generation: 1,
                taskIds: [NodeId.make("task")],
              },
            },
          },
        ],
      ]),
    };
    assert.equal(recordCodexSteers(turn, messageId)[0]?.status, "completed");
    assert.equal(turn.lastRecordedSteer, followUp);
    assert.deepEqual(recordCodexSteers(turn, messageId), []);
  });

  it("only the replacement prompt's own receipt consumes its pending steers, once", () => {
    const messageId = MessageId.make("replacement");
    const carriedSteerMessageIds = [MessageId.make("one"), MessageId.make("two")];
    const turn = {
      subagent: null,
      input: {
        threadId: ThreadId.make("thread"),
        runId: RunId.make("run"),
        message: {
          messageId,
          carriedSteerMessageIds,
          text: "one\n\ntwo\n\nreplace",
          attachments: [],
          createdBy: "user",
          creationSource: "web",
        },
      },
    } as const;
    assert.deepEqual(recordCodexSteers({ ...turn, subagent: {} }, messageId), []);
    assert.deepEqual(recordCodexSteers(turn, "another-message"), []);
    assert.deepEqual(recordCodexSteers(turn, null), []);
    assert.deepEqual(
      recordCodexSteers(turn, messageId).map((event) => [event.messageId, event.status]),
      [
        ["one", "completed"],
        ["two", "completed"],
      ],
    );
    assert.deepEqual(recordCodexSteers(turn, messageId), []);
  });
});

describe("CodexAdapter assistant message streaming", () => {
  it.effect("flushes buffered text synchronously before item and turn completion", () =>
    Effect.gen(function* () {
      const updates = yield* Ref.make<ReadonlyArray<ProviderTextDeltaUpdate>>([]);
      const coalescer = yield* makeProviderTextDeltaCoalescer({
        flushIntervalMs: 50,
        emit: (update) => Ref.update(updates, (current) => [...current, update]),
      });

      yield* coalescer.append({ turnId: "turn-1", itemId: "message-1", delta: "item final" });
      const completedText = yield* coalescer.complete({
        turnId: "turn-1",
        itemId: "message-1",
      });
      yield* coalescer.append({ turnId: "turn-1", itemId: "message-2", delta: "turn final" });
      yield* coalescer.flushTurn("turn-1");

      assert.equal(completedText, "item final");
      assert.deepEqual(yield* Ref.get(updates), [
        { turnId: "turn-1", itemId: "message-1", text: "item final", completed: true },
        { turnId: "turn-1", itemId: "message-2", text: "turn final", completed: true },
      ]);
      yield* Effect.yieldNow;
      yield* TestClock.adjust("50 millis");
      yield* Effect.yieldNow;
      assert.equal((yield* Ref.get(updates)).length, 2);
    }),
  );
});

describe("CodexAdapter runtime policy", () => {
  it.effect.each([false, true])(
    "selects native collaboration modes without prompt overrides with hasT3Mcp=%s",
    (hasT3Mcp) =>
      Effect.gen(function* () {
        for (const interactionMode of ["plan", "default"] as const) {
          for (const reasoningEffort of [undefined, "high"] as const) {
            const params = yield* CodexAdapter.buildCodexTurnStartParams({
              nativeThreadId: "native-mode-switch",
              codexInput: [{ type: "text", text: "test" }],
              runtimePolicy: { runtimeMode: "full-access", interactionMode, cwd: null },
              modelSelection: {
                instanceId: ProviderInstanceId.make("codex"),
                model: "gpt-5.4",
                ...(reasoningEffort === undefined
                  ? {}
                  : { options: [{ id: "reasoningEffort", value: reasoningEffort }] }),
              },
              ...(hasT3Mcp === undefined ? {} : { hasT3Mcp }),
            });

            assert.deepEqual(params.collaborationMode, {
              mode: interactionMode,
              settings: {
                model: "gpt-5.4",
                ...(reasoningEffort === undefined ? {} : { reasoning_effort: reasoningEffort }),
              },
            });
            assert.equal(params.effort, reasoningEffort);
            // Some Responses providers reject `detailed`; `auto` is the most detailed a model supports.
            assert.equal(params.summary, "auto");
            assert.equal(params.additionalContext !== undefined, hasT3Mcp === true);
          }
        }
      }),
  );

  it.effect("derives concrete Codex turn policies from every T3 runtime mode", () =>
    Effect.gen(function* () {
      const build = (
        runtimeMode: "approval-required" | "auto-accept-edits" | "auto" | "full-access",
      ) =>
        CodexAdapter.buildCodexTurnStartParams({
          nativeThreadId: `native-${runtimeMode}`,
          codexInput: [{ type: "text", text: "test" }],
          runtimePolicy: {
            runtimeMode,
            interactionMode: "default",
            cwd: null,
          },
          modelSelection: {
            instanceId: ProviderInstanceId.make("codex"),
            model: "gpt-5.4",
          },
        });

      const approvalRequired = yield* build("approval-required");
      const autoAcceptEdits = yield* build("auto-accept-edits");
      const auto = yield* build("auto");
      const fullAccess = yield* build("full-access");

      assert.equal(approvalRequired.approvalPolicy, "untrusted");
      assert.equal(approvalRequired.approvalsReviewer, "user");
      assert.equal(approvalRequired.sandboxPolicy?.type, "readOnly");
      assert.equal(autoAcceptEdits.approvalPolicy, "on-request");
      assert.equal(autoAcceptEdits.approvalsReviewer, "user");
      assert.equal(autoAcceptEdits.sandboxPolicy?.type, "workspaceWrite");
      assert.equal(auto.approvalPolicy, "on-request");
      assert.equal(auto.approvalsReviewer, "auto_review");
      assert.equal(auto.sandboxPolicy?.type, "workspaceWrite");
      assert.deepEqual(fullAccess.approvalPolicy, {
        granular: {
          mcp_elicitations: true,
          request_permissions: false,
          rules: false,
          sandbox_approval: false,
          skill_approval: false,
        },
      });
      assert.equal(fullAccess.approvalsReviewer, "user");
      assert.equal(fullAccess.sandboxPolicy?.type, "dangerFullAccess");
    }),
  );

  it.effect("grants a multi-folder thread's other folders only to a writable sandbox", () =>
    Effect.gen(function* () {
      const workspace = {
        folders: [{ name: "api", path: "/work/api", isGitRepository: true }],
        extraRoots: ["/work/api"],
      };
      const build = (runtimeMode: "approval-required" | "auto-accept-edits" | "full-access") =>
        CodexAdapter.buildCodexTurnStartParams({
          nativeThreadId: `native-workspace-${runtimeMode}`,
          codexInput: [{ type: "text", text: "test" }],
          runtimePolicy: { runtimeMode, interactionMode: "default", cwd: "/work/app", workspace },
          modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5.4" },
          hasT3Mcp: false,
        });

      const autoAcceptEdits = yield* build("auto-accept-edits");
      assert.deepEqual(autoAcceptEdits.sandboxPolicy, {
        type: "workspaceWrite",
        writableRoots: ["/work/api"],
      });
      assert.deepEqual((yield* build("approval-required")).sandboxPolicy, { type: "readOnly" });
      assert.deepEqual((yield* build("full-access")).sandboxPolicy, { type: "dangerFullAccess" });
      // The folder list reaches the model without T3 Code's MCP tools.
      assert.deepEqual(Object.keys(autoAcceptEdits.additionalContext ?? {}), ["t3_code_workspace"]);
      assert.include(
        autoAcceptEdits.additionalContext?.["t3_code_workspace"]?.value,
        "- api (Git repository): /work/api",
      );
    }),
  );

  it.effect("sends MCP app model context as untrusted Codex context", () =>
    Effect.gen(function* () {
      const policy = { runtimeMode: "full-access", interactionMode: "default", cwd: null } as const;
      const modelSelection = { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5.4" };
      const appContext = [{ key: "mcp_app_todos_list_todos_item-1", text: "Filtered to overdue" }];
      const alone = yield* CodexAdapter.buildCodexTurnStartParams({
        nativeThreadId: "native-app-context",
        codexInput: [{ type: "text", text: "what's on my list?" }],
        runtimePolicy: policy,
        modelSelection,
        appContext,
      });
      assert.deepEqual(alone.additionalContext, {
        "mcp_app_todos_list_todos_item-1": { kind: "untrusted", value: "Filtered to overdue" },
      });
      const withT3 = yield* CodexAdapter.buildCodexTurnStartParams({
        nativeThreadId: "native-app-context",
        codexInput: [{ type: "text", text: "what's on my list?" }],
        runtimePolicy: policy,
        modelSelection,
        hasT3Mcp: true,
        appContext,
      });
      assert.deepEqual(withT3.additionalContext?.["mcp_app_todos_list_todos_item-1"], {
        kind: "untrusted",
        value: "Filtered to overdue",
      });
      assert.isDefined(withT3.additionalContext?.["t3_code_runtime"]);
    }),
  );
});

describe("CodexAdapter native protocol logging", () => {
  it.effect("logs decoded app-server frames once with credentials redacted", () =>
    Effect.gen(function* () {
      const writes: Array<{
        readonly event: unknown;
        readonly threadId: ThreadId | null;
      }> = [];
      const logger: ProviderEventLoggers.EventNdjsonLogger = {
        filePath: "/tmp/events.log",
        write: (event, threadId) =>
          Effect.sync(() => {
            writes.push({ event, threadId });
          }),
        close: () => Effect.void,
      };
      const threadId = ThreadId.make("thread-1");
      const providerSessionId = ProviderSessionId.make("provider-session-1");
      const protocolLogger = CodexAdapter.makeCodexAppServerProtocolLogger({
        nativeEventLogger: logger,
        providerSessionId,
      });

      assert.notEqual(protocolLogger, undefined);
      if (protocolLogger === undefined) {
        return;
      }

      const startThread = (requestId: number, appThreadId: string, nativeThreadId: string) =>
        Effect.gen(function* () {
          yield* protocolLogger({
            direction: "outgoing",
            stage: "decoded",
            payload: {
              id: requestId,
              method: "thread/start",
              params: { config: { "shell_environment_policy.set.T3CODE_THREAD_ID": appThreadId } },
            },
          });
          yield* protocolLogger({
            direction: "incoming",
            stage: "decoded",
            payload: { id: requestId, result: { thread: { id: nativeThreadId } } },
          });
        });
      yield* startThread(1, "thread-1", "native-1");
      yield* startThread(2, "thread-2", "native-2");
      yield* protocolLogger({
        direction: "outgoing",
        stage: "decoded",
        payload: { id: 3, method: "turn/start", params: { threadId: "native-2" } },
      });
      yield* protocolLogger({
        direction: "incoming",
        stage: "decoded",
        payload: { id: 3, result: { turn: { id: "turn-2" } } },
      });
      yield* protocolLogger({
        direction: "incoming",
        stage: "decoded",
        payload: { id: 4, result: { userAgent: "codex/1.0.0" } },
      });
      assert.deepEqual(
        writes.splice(0).map((write) => write.threadId),
        ["thread-1", "thread-1", "thread-2", "thread-2", "thread-2", "thread-2", null],
      );

      yield* protocolLogger({
        direction: "incoming",
        stage: "decoded",
        payload: {
          method: "thread/event",
          params: {
            threadId: "native-1",
            id: "evt-1",
            http_headers: {
              Authorization: "Bearer secret-codex-token",
              "X-Access-Key": "secret-access-key",
            },
            env: { AWS_ACCESS_KEY_ID: "secret-aws-key" },
            _meta: { "openai/downloadUrl": "signed-link" },
            usage: { inputTokens: 12, outputTokens: 8, totalTokens: 20 },
          },
        },
      });
      yield* protocolLogger({
        direction: "incoming",
        stage: "raw",
        payload:
          '{"method":"thread/event","params":{"http_headers":{"Authorization":"Bearer secret-codex-token"}}}\n',
      });

      assert.equal(writes.length, 1);
      assert.equal(writes[0]?.threadId, threadId);
      assert.deepEqual(writes[0]?.event, {
        provider: "codex",
        protocol: "codex.app-server",
        kind: "protocol",
        providerSessionId,
        event: {
          direction: "incoming",
          stage: "decoded",
          payload: {
            method: "thread/event",
            params: {
              threadId: "native-1",
              id: "evt-1",
              // A user MCP server's variables are hidden whatever they're called.
              http_headers: { Authorization: "[REDACTED]", "X-Access-Key": "[REDACTED]" },
              env: { AWS_ACCESS_KEY_ID: "[REDACTED]" },
              _meta: { "openai/downloadUrl": "[REDACTED]" },
              usage: { inputTokens: 12, outputTokens: 8, totalTokens: 20 },
            },
          },
        },
      });
    }),
  );
});

describe("CodexAdapter rollback mapping", () => {
  it.effect("derives native rollback count from durable provider turns", () =>
    Effect.gen(function* () {
      const now = yield* DateTime.now;
      const providerThreadId = ProviderThreadId.make("provider-thread-codex-rollback");
      const providerThread: OrchestrationV2ProviderThread = {
        id: providerThreadId,
        driver: CODEX_DRIVER_KIND,
        providerInstanceId: ProviderInstanceId.make("codex"),
        providerSessionId: ProviderSessionId.make("provider-session-codex-rollback"),
        appThreadId: ThreadId.make("thread-codex-rollback"),
        ownerNodeId: null,
        nativeThreadRef: {
          driver: CODEX_DRIVER_KIND,
          nativeId: "native-thread-codex-rollback",
          strength: "strong",
        },
        nativeConversationHeadRef: null,
        status: "idle",
        firstRunOrdinal: 1,
        lastRunOrdinal: 3,
        handoffIds: [],
        forkedFrom: null,
        createdAt: now,
        updatedAt: now,
      };
      const providerTurn = (
        id: string,
        ordinal: number,
        status: OrchestrationV2ProviderTurn["status"],
      ): OrchestrationV2ProviderTurn => ({
        id: ProviderTurnId.make(id),
        providerThreadId,
        nodeId: NodeId.make(`node-${id}`),
        runAttemptId: RunAttemptId.make(`run-attempt-${id}`),
        nativeTurnRef: {
          driver: CODEX_DRIVER_KIND,
          nativeId: `native-${id}`,
          strength: "strong",
        },
        ordinal,
        status,
        startedAt: now,
        completedAt: status === "running" || status === "pending" ? null : now,
      });
      const firstTurn = providerTurn("provider-turn-first", 1, "completed");
      const secondTurn = providerTurn("provider-turn-second", 2, "completed");
      const runningTurn = providerTurn("provider-turn-running", 3, "running");
      const interruptedTurn = providerTurn("provider-turn-interrupted", 4, "interrupted");
      const goalCommandTurn = {
        ...providerTurn("provider-turn-goal-command", 5, "completed"),
        nativeTurnRef: null,
      };

      const numTurns = yield* CodexAdapter.resolveCodexRollbackTurnCount({
        providerThread,
        target: {
          type: "provider_turn",
          checkpointId: CheckpointId.make("checkpoint-first"),
          appRunOrdinal: 1,
          providerTurn: firstTurn,
        },
        providerThreadTurns: [goalCommandTurn, interruptedTurn, runningTurn, secondTurn, firstTurn],
      });

      assert.equal(numTurns, 2);
    }),
  );
});

describe("CodexAdapter fork boundary", () => {
  const providerThreadId = ProviderThreadId.make("provider-thread-codex-fork-boundary");
  const makeProviderThread = (now: DateTime.Utc): OrchestrationV2ProviderThread => ({
    id: providerThreadId,
    driver: CODEX_DRIVER_KIND,
    providerInstanceId: ProviderInstanceId.make("codex"),
    providerSessionId: ProviderSessionId.make("provider-session-codex-fork-boundary"),
    appThreadId: ThreadId.make("thread-codex-fork-boundary"),
    ownerNodeId: null,
    nativeThreadRef: {
      driver: CODEX_DRIVER_KIND,
      nativeId: "native-thread-codex-fork-boundary",
      strength: "strong",
    },
    nativeConversationHeadRef: null,
    status: "idle",
    firstRunOrdinal: 1,
    lastRunOrdinal: 2,
    handoffIds: [],
    forkedFrom: null,
    createdAt: now,
    updatedAt: now,
  });
  const makeProviderTurn = (
    id: string,
    ordinal: number,
    nativeId: string | null,
    now: DateTime.Utc,
  ): OrchestrationV2ProviderTurn => ({
    id: ProviderTurnId.make(id),
    providerThreadId,
    nodeId: NodeId.make(`node-${id}`),
    runAttemptId: RunAttemptId.make(`run-attempt-${id}`),
    nativeTurnRef:
      nativeId === null
        ? { driver: CODEX_DRIVER_KIND, nativeId: null, strength: "none" }
        : { driver: CODEX_DRIVER_KIND, nativeId, strength: "strong" },
    ordinal,
    status: "completed",
    startedAt: now,
    completedAt: now,
  });

  it.effect("resolves the selected provider turn to an inclusive native fork boundary", () =>
    Effect.gen(function* () {
      const now = yield* DateTime.now;
      const firstTurn = makeProviderTurn("provider-turn-first", 1, "native-turn-first", now);
      const secondTurn = makeProviderTurn("provider-turn-second", 2, "native-turn-second", now);

      const boundary = yield* CodexAdapter.resolveCodexForkBoundary({
        sourceProviderThread: makeProviderThread(now),
        sourceProviderTurns: [firstTurn, secondTurn],
        providerTurnId: firstTurn.id,
        targetThreadId: ThreadId.make("thread-codex-fork-target"),
      });

      assert.deepEqual(boundary, {
        lastTurnId: "native-turn-first",
        rollbackTurnCount: 0,
      });
    }),
  );

  it.effect("keeps the rollback-count fallback when the boundary turn lacks a native id", () =>
    Effect.gen(function* () {
      const now = yield* DateTime.now;
      const firstTurn = makeProviderTurn("provider-turn-first", 1, null, now);
      const secondTurn = makeProviderTurn("provider-turn-second", 2, "native-turn-second", now);

      const boundary = yield* CodexAdapter.resolveCodexForkBoundary({
        sourceProviderThread: makeProviderThread(now),
        sourceProviderTurns: [firstTurn, secondTurn],
        providerTurnId: firstTurn.id,
        targetThreadId: ThreadId.make("thread-codex-fork-target"),
      });

      assert.deepEqual(boundary, { lastTurnId: undefined, rollbackTurnCount: 1 });
    }),
  );
});

const DEFAULT_CODEX_SETTINGS = Schema.decodeSync(CodexSettings)({});
const CHATGPT_SHARING_LIMIT_MESSAGE =
  "stream disconnected before completion: The ChatGPT user has reached their Subscription Sharing usage limit. Ask the user to try again after their usage limit resets or use an API key instead.";
const CODEX_TEST_MODEL_SELECTION = {
  instanceId: CODEX_DEFAULT_INSTANCE_ID,
  model: "gpt-5.4",
} satisfies ModelSelection;
const CODEX_TEST_RUNTIME_POLICY = ProviderAdapter.ProviderAdapterRuntimePolicy.make({
  runtimeMode: "full-access",
  interactionMode: "default",
  cwd: "/workspace",
});
const T3_THREAD_ENV_KEY = "shell_environment_policy.set.T3CODE_THREAD_ID";
const threadEnvOf = (params: unknown) =>
  Predicate.hasProperty(params, "config") && Predicate.hasProperty(params.config, T3_THREAD_ENV_KEY)
    ? params.config[T3_THREAD_ENV_KEY]
    : undefined;

const makeSourceTurn = (input: {
  readonly id: string;
  readonly ordinal: number;
  readonly nativeId: string | null;
  readonly providerThreadId: ProviderThreadId;
  readonly now: DateTime.Utc;
}): OrchestrationV2ProviderTurn => ({
  id: ProviderTurnId.make(input.id),
  providerThreadId: input.providerThreadId,
  nodeId: NodeId.make(`node-${input.id}`),
  runAttemptId: RunAttemptId.make(`run-attempt-${input.id}`),
  nativeTurnRef:
    input.nativeId === null
      ? { driver: CODEX_DRIVER_KIND, nativeId: null, strength: "none" }
      : { driver: CODEX_DRIVER_KIND, nativeId: input.nativeId, strength: "strong" },
  ordinal: input.ordinal,
  status: "completed",
  startedAt: input.now,
  completedAt: input.now,
});

const assistantMessages = (harness: AdapterHarness.AdapterHarness) =>
  harness.eventsOf("message.updated").filter((event) => event.message.role === "assistant");

const deriveCodexTurnId = (nativeTurnId: string) =>
  Effect.map(IdAllocator.IdAllocatorV2, (allocator) =>
    allocator.derive.providerTurn({
      driver: CODEX_DRIVER_KIND,
      nativeTurnId,
    }),
  );

const openCodexHarness = Effect.fn("CodexAdapter.test.openCodexHarness")(function* (
  options: {
    readonly scenario?: string;
    readonly client?: FakeCodexClientOptions;
    readonly windowsShellThreads?: Effect.Effect<ReadonlyArray<string>>;
    readonly compatibility?: CodexAdapter.CodexAdapterOptions["compatibility"];
    readonly onUsageLimits?: CodexAdapter.CodexAdapterOptions["onUsageLimits"];
    readonly models?: CodexAdapter.CodexAdapterOptions["models"];
    readonly sampleUsage?: CodexAdapter.CodexAdapterOptions["sampleUsage"];
    readonly promptSuggestions?: Effect.Effect<boolean>;
    readonly backgroundCompaction?: Effect.Effect<boolean>;
    readonly attachmentsDir?: string;
    readonly runtimePolicy?: Partial<ProviderAdapter.ProviderAdapterRuntimePolicy>;
    readonly ensureThread?: boolean;
    readonly hasAgentServerForThreads?: CodexAdapter.CodexAdapterOptions["hasAgentServerForThreads"];
  } = {},
) {
  const scenario = options.scenario ?? "codex-test";
  const fake = yield* makeFakeCodexClient(options.client);
  const continuationRequests: Array<ProviderContinuationRequests.ProviderContinuationRequest> = [];
  const commandStopWatchers: Array<PortScanner.AgentCommandStopWatcher> = [];
  const continuationSignal =
    yield* Queue.unbounded<ProviderContinuationRequests.ProviderContinuationRequest>();
  const baseServerConfig = yield* ProviderReplayHarness.makeReplayServerConfig(scenario).pipe(
    Effect.orDie,
  );
  const serverConfig = options.attachmentsDir
    ? { ...baseServerConfig, attachmentsDir: options.attachmentsDir }
    : baseServerConfig;
  const adapter = yield* CodexAdapter.makeCodexAdapter({
    instanceId: CODEX_DEFAULT_INSTANCE_ID,
    settings: DEFAULT_CODEX_SETTINGS,
    environment: {},
    clientFactory: {
      open: () =>
        Effect.succeed(
          options.windowsShellThreads === undefined
            ? fake.client
            : { ...fake.client, windowsShellThreads: options.windowsShellThreads },
        ),
    },
    ...(options.compatibility === undefined ? {} : { compatibility: options.compatibility }),
    ...(options.onUsageLimits === undefined ? {} : { onUsageLimits: options.onUsageLimits }),
    ...(options.models === undefined ? {} : { models: options.models }),
    digest: yield* Digest.Digest,
    fileSystem: yield* FileSystem.FileSystem,
    idAllocator: yield* IdAllocator.IdAllocatorV2,
    serverConfig,
    sampleUsage:
      options.sampleUsage ??
      (yield* CodexSampleUsage.CodexSampleUsage.pipe(
        Effect.provide(CodexSampleUsage.layer),
        Effect.provideService(ServerConfig, serverConfig),
      )),
    continuationRequests: {
      offer: (request) =>
        Effect.sync(() => {
          continuationRequests.push(request);
        }).pipe(Effect.andThen(Queue.offer(continuationSignal, request)), Effect.asVoid),
    },
    watchCommandStops: (watcher) =>
      Effect.sync(() => {
        commandStopWatchers.push(watcher);
      }),
    ...(options.hasAgentServerForThreads === undefined
      ? {}
      : { hasAgentServerForThreads: options.hasAgentServerForThreads }),
  });
  const harness = yield* AdapterHarness.open(adapter, {
    threadId: ThreadId.make(`thread-${scenario}`),
    providerSessionId: ProviderSessionId.make(`provider-session-${scenario}`),
    modelSelection: CODEX_TEST_MODEL_SELECTION,
    runtimePolicy: { ...CODEX_TEST_RUNTIME_POLICY, ...options.runtimePolicy },
    promptSuggestions: options.promptSuggestions ?? Effect.succeed(false),
    backgroundCompaction: options.backgroundCompaction ?? Effect.succeed(false),
  });
  const thread =
    options.ensureThread === false
      ? undefined
      : yield* harness.ensureThread({
          threadId: harness.defaultThreadId,
          modelSelection: CODEX_TEST_MODEL_SELECTION,
          runtimePolicy: { ...CODEX_TEST_RUNTIME_POLICY, ...options.runtimePolicy },
        });
  const hasPendingBackgroundWork =
    harness.session.hasPendingBackgroundWork ?? Effect.succeed(false);
  return {
    adapter,
    harness,
    thread: thread!,
    controller: fake.controller,
    serverConfig,
    continuationRequests,
    continuationSignal,
    commandStopWatchers,
    hasPendingBackgroundWork,
    nativeThreadId: () =>
      thread?.currentProviderThread().nativeThreadRef?.nativeId ?? "fake-codex-thread-1",
  };
});

const activeThreadRead = {
  thread: { historyMode: "paginated", status: { type: "active", activeFlags: [] } },
};

// Recovery after a lost turn/start first waits for its turn/started.
const pastSettle = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
  effect.pipe(
    Effect.forkChild({ startImmediately: true }),
    Effect.tap(() => TestClock.adjust("3 seconds")),
    Effect.flatMap(Fiber.join),
  );

const objective = "Ship the feature";
const codexGoal = (threadId: string, status: string, tokensUsed = 0) => ({
  threadId,
  objective,
  status,
  tokenBudget: null,
  tokensUsed,
  timeUsedSeconds: 3,
  createdAt: 1_782_622_440,
  updatedAt: 1_782_622_450,
});

describe("CodexAdapter session lifecycle & initialize", () => {
  it.effect("keeps the shared Windows job alive only while a thread's shell worker remains", () =>
    Effect.gen(function* () {
      const workers = yield* Ref.make<ReadonlyArray<string>>([]);
      const { thread, nativeThreadId, hasPendingBackgroundWork } = yield* openCodexHarness({
        windowsShellThreads: Ref.get(workers),
      });
      yield* thread.turn("start a worker");
      yield* Ref.set(workers, ["another-runtime"]);
      assert.isFalse(yield* hasPendingBackgroundWork);
      yield* Ref.set(workers, [nativeThreadId()]);
      assert.isTrue(yield* hasPendingBackgroundWork);
      yield* Ref.set(workers, []);
      assert.isFalse(yield* hasPendingBackgroundWork);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("retires the shared session when the idle app-server process exits", () =>
    Effect.gen(function* () {
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: "idle-process-exit",
      });
      const { terminal } = yield* thread.turn("work");
      assert.equal(terminal.status, "completed");

      yield* controller.crash(
        new CodexError.CodexAppServerProcessExitedError({ code: 17, pid: 52 }),
      );
      const streamExit = yield* harness.awaitStreamExit();
      assert.isTrue(
        Exit.isFailure(streamExit) &&
          isProviderAdapterEventStreamError(Cause.squash(streamExit.cause)),
        "the session manager must receive process death so it can retire the shared process",
      );
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("sends one initialize when two threads start on a fresh session at once", () =>
    Effect.gen(function* () {
      const initializeAwaiting = yield* Deferred.make<void>();
      const releaseInitialize = yield* Deferred.make<void>();
      const { harness, controller } = yield* openCodexHarness({
        scenario: "concurrent-initialize",
        ensureThread: false,
        client: {
          onRequest: (method, _params, _ctrl, fallback) =>
            method === "initialize"
              ? Deferred.succeed(initializeAwaiting, undefined).pipe(
                  Effect.andThen(Deferred.await(releaseInitialize)),
                  Effect.andThen(fallback()),
                )
              : fallback(),
        },
      });

      const first = yield* harness
        .ensureThread({ threadId: ThreadId.make("thread-concurrent-1") })
        .pipe(Effect.forkChild({ startImmediately: true }));
      yield* Deferred.await(initializeAwaiting);
      const second = yield* harness
        .ensureThread({ threadId: ThreadId.make("thread-concurrent-2") })
        .pipe(Effect.forkChild({ startImmediately: true }));
      yield* Deferred.succeed(releaseInitialize, undefined);

      const threads = [yield* Fiber.join(first), yield* Fiber.join(second)];
      assert.lengthOf(
        controller.requests().filter((request) => request.method === "initialize"),
        1,
      );
      assert.sameMembers(
        threads.map((item) => item.currentProviderThread().nativeThreadRef?.nativeId),
        ["fake-codex-thread-1", "fake-codex-thread-2"],
      );
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("refuses to open a session on a Codex version marked broken", () =>
    Effect.gen(function* () {
      const failure = yield* openCodexHarness({
        scenario: "broken-version",
        ensureThread: false,
        client: {
          userAgent: "T3 Code/0.144.3 (Mac OS 15.5.0; x86_64) unknown (T3 Code; 0.1.5)",
        },
        compatibility: (version) =>
          Effect.succeed(
            resolveProviderCompatibility(
              ModelManifest.BUNDLED_MODEL_MANIFEST.compatibility,
              CODEX_DRIVER_KIND,
              version,
            ),
          ),
      }).pipe(Effect.flip);

      assert.instanceOf(failure, ProviderAdapter.ProviderAdapterOpenSessionError);
      assert.instanceOf(failure.cause, ProviderSetupError);
      assert.equal(
        failure.cause.message,
        "Codex 0.144.3 does not work with this T3 Code release. Update Codex to >=0.159.0, then retry.",
      );
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  const failedOnDeadline = (exit: Exit.Exit<unknown, unknown>): boolean => {
    if (!Exit.isFailure(exit)) return false;
    let error: unknown = Cause.squash(exit.cause);
    while (Predicate.hasProperty(error, "cause")) {
      if (Predicate.isTagged(error, "CodexAppServerUnresponsiveError")) return true;
      error = error.cause;
    }
    return Predicate.isTagged(error, "CodexAppServerUnresponsiveError");
  };

  // regression: #24300 a wedged shared app-server left thread/start pending and stayed ready
  it.effect("fails and retires a shared app-server that never answers thread/start", () =>
    Effect.gen(function* () {
      const sent = yield* Deferred.make<void>();
      const { harness } = yield* openCodexHarness({
        scenario: "thread-start-unanswered",
        ensureThread: false,
        client: {
          onRequest: (method, _params, _ctrl, fallback) =>
            method === "thread/loaded/list"
              ? Effect.never
              : method === "thread/start"
                ? Deferred.succeed(sent, undefined).pipe(Effect.andThen(Effect.never))
                : fallback(),
        },
      });
      const ensured = yield* harness
        .ensureThread({ threadId: ThreadId.make("thread-unanswered") })
        .pipe(
          Effect.exit,
          Effect.timeoutOption("5 minutes"),
          Effect.forkChild({ startImmediately: true }),
        );
      yield* Deferred.await(sent);
      yield* TestClock.adjust("5 minutes");

      const settled = yield* Fiber.join(ensured);
      assert.isTrue(Option.isSome(settled) && failedOnDeadline(settled.value));
      const retired = yield* harness.awaitStreamExit();
      assert.isTrue(Exit.isFailure(retired));
      const refused = yield* Effect.exit(
        harness.ensureThread({ threadId: ThreadId.make("thread-after-retire") }),
      );
      const refusal = Exit.isFailure(refused) ? Cause.squash(refused.cause) : undefined;
      assert.isTrue(
        Predicate.hasProperty(refusal, "cause") &&
          Predicate.isTagged(refusal.cause, "CodexAppServerRetiredError"),
      );
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  // regression: #24300 a stopped shared app-server left a loaded thread's next turn pending forever
  it.effect.each(["config/read", "turn/start"] as const)(
    "fails a turn whose %s the shared app-server never answers",
    (hungMethod) =>
      Effect.gen(function* () {
        const sent = yield* Deferred.make<void>();
        let configReadCount = 0;
        const { harness, thread } = yield* openCodexHarness({
          scenario: `turn-start-unanswered-${hungMethod}`,
          client: {
            onRequest: (method, _params, _ctrl, fallback) => {
              if (method === "thread/loaded/list") return Effect.never;
              if (method === "config/read") {
                configReadCount += 1;
                if (hungMethod === "config/read" && configReadCount >= 2) {
                  return Deferred.succeed(sent, undefined).pipe(Effect.andThen(Effect.never));
                }
              }
              if (method === "turn/start" && hungMethod === "turn/start") {
                return Deferred.succeed(sent, undefined).pipe(Effect.andThen(Effect.never));
              }
              return fallback();
            },
          },
        });
        const outcome = yield* thread
          .startTurn("Hello")
          .pipe(
            Effect.exit,
            Effect.timeoutOption("5 minutes"),
            Effect.forkChild({ startImmediately: true }),
          );
        yield* Deferred.await(sent);
        yield* TestClock.adjust("5 minutes");
        const settled = yield* Fiber.join(outcome);
        assert.isTrue(Option.isSome(settled) && failedOnDeadline(settled.value));
        assert.isTrue(Exit.isFailure(yield* harness.awaitStreamExit()));
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  /** Passes time while the fake app-server keeps sending, as a busy one does. */
  const passBusyTime = (controller: FakeCodexClientController, seconds: number) =>
    Effect.gen(function* () {
      for (let passed = 0; passed < seconds; passed += 30) {
        yield* TestClock.adjust("30 seconds");
        yield* controller.emitNotification("thread/status/changed", {
          threadId: "another-thread",
          status: { type: "idle" },
        });
      }
    });

  // regression: one slow request on a busy shared app-server ended every thread's turn
  it.effect.each(["busy", "quiet"] as const)(
    "waits past the deadline for a turn/start a %s app-server answers late",
    (activity) =>
      Effect.gen(function* () {
        const sent = yield* Deferred.make<void>();
        const answer = yield* Deferred.make<void>();
        const { thread, controller } = yield* openCodexHarness({
          scenario: `turn-start-late-${activity}`,
          client: {
            // A quiet app-server, running only quiet tools, still answers what it is asked.
            onRequest: (method, _params, _ctrl, fallback) =>
              method === "turn/start"
                ? Deferred.succeed(sent, undefined).pipe(
                    Effect.andThen(Deferred.await(answer)),
                    Effect.andThen(fallback()),
                  )
                : fallback(),
          },
        });
        const turn = yield* thread.turn("Hello").pipe(Effect.forkChild({ startImmediately: true }));
        yield* Deferred.await(sent);
        yield* activity === "busy" ? passBusyTime(controller, 300) : TestClock.adjust("5 minutes");
        yield* Deferred.succeed(answer, undefined);

        const { terminal } = yield* Fiber.join(turn);
        assert.equal(terminal.status, "completed");
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  // Timers run before input, so a message already there when a window ends must still count.
  it.effect("reads what arrived before calling an app-server silent", () =>
    Effect.gen(function* () {
      const sent = yield* Deferred.make<void>();
      const answer = yield* Deferred.make<void>();
      const { thread, controller } = yield* openCodexHarness({
        scenario: "turn-start-read-grace",
        client: {
          onRequest: (method, _params, _ctrl, fallback) =>
            method === "thread/loaded/list"
              ? Effect.never
              : method === "turn/start"
                ? Deferred.succeed(sent, undefined).pipe(
                    Effect.andThen(Deferred.await(answer)),
                    Effect.andThen(fallback()),
                  )
                : fallback(),
        },
      });
      const turn = yield* thread.turn("Hello").pipe(Effect.forkChild({ startImmediately: true }));
      yield* Deferred.await(sent);
      yield* TestClock.adjust("2 minutes");
      yield* controller.emitNotification("thread/status/changed", {
        threadId: "another-thread",
        status: { type: "idle" },
      });
      yield* TestClock.adjust("10 seconds");
      yield* Deferred.succeed(answer, undefined);

      const { terminal } = yield* Fiber.join(turn);
      assert.equal(terminal.status, "completed");
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each([
    { state: "streaming", handling: undefined, minutes: 10 },
    { state: "busy in notification handlers", handling: "item/completed", minutes: 10 },
    { state: "stuck in one notification handler", handling: "item/completed", minutes: 4 },
    { state: "only refusing as overloaded", handling: undefined, minutes: 2 },
  ])(
    "retires an app-server $state without answering a turn/start after $minutes minutes",
    ({ state, handling, minutes }) =>
      Effect.gen(function* () {
        const sent = yield* Deferred.make<void>();
        const stuck = minutes < 10;
        const { harness, thread, controller } = yield* openCodexHarness({
          scenario: `turn-start-limit-${state.replaceAll(" ", "-")}`,
          client: {
            handling: () => handling,
            onRequest: (method, _params, _ctrl, fallback) =>
              // A handler that never returns also keeps the client from reading probe answers.
              stuck && method === "thread/loaded/list"
                ? minutes === 2
                  ? Effect.fail(codexRpcError(method, -32001, "Server overloaded; retry later."))
                  : Effect.never
                : method === "turn/start"
                  ? Deferred.succeed(sent, undefined).pipe(Effect.andThen(Effect.never))
                  : fallback(),
          },
        });
        const outcome = yield* thread
          .startTurn("Hello")
          .pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
        yield* Deferred.await(sent);
        const pass = (seconds: number) =>
          stuck ? TestClock.adjust(`${seconds} seconds`) : passBusyTime(controller, seconds);

        yield* pass(minutes * 60 - 30);
        assert.isUndefined(outcome.pollUnsafe());
        yield* pass(60);
        const settled = yield* Fiber.join(outcome);
        assert.isTrue(failedOnDeadline(settled));
        assert.include(
          Exit.isFailure(settled) ? Cause.pretty(settled.cause) : "",
          `within ${minutes} minutes`,
        );
        assert.isTrue(Exit.isFailure(yield* harness.awaitStreamExit()));
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  // Codex handles a thread's requests in order: a stopped run's turn would start as the next run's.
  it.effect.each(["before", "after"] as const)(
    "ends a stopped run's turn before the next one, turn/started %s its answer",
    (order) =>
      Effect.gen(function* () {
        const firstSent = yield* Deferred.make<void>();
        const answerFirst = yield* Deferred.make<void>();
        const interrupted = yield* Deferred.make<string>();
        let turnStarts = 0;
        const { thread, controller, nativeThreadId, harness } = yield* openCodexHarness({
          scenario: `stopped-start-resend-${order}`,
          client: {
            onRequest: (method, params, ctrl, fallback) => {
              if (method === "turn/start" && (turnStarts += 1) === 1) {
                return Deferred.succeed(firstSent, undefined).pipe(
                  Effect.andThen(Deferred.await(answerFirst)),
                  Effect.as({
                    turn: {
                      id: "stopped-turn",
                      items: [],
                      itemsView: "notLoaded",
                      status: "inProgress",
                      error: null,
                      startedAt: order === "after" ? null : 1_782_622_440,
                      completedAt: null,
                      durationMs: null,
                    },
                  }),
                );
              }
              if (method === "turn/interrupt") {
                const { threadId, turnId } = params as {
                  readonly threadId: string;
                  readonly turnId: string;
                };
                return Deferred.succeed(interrupted, turnId).pipe(
                  Effect.andThen(
                    ctrl.schedule(ctrl.completeTurn({ threadId, turnId, status: "interrupted" })),
                  ),
                  Effect.as({}),
                );
              }
              return fallback();
            },
          },
        });
        const first = yield* thread
          .startTurn("First")
          .pipe(Effect.forkChild({ startImmediately: true }));
        yield* Deferred.await(firstSent);
        yield* Fiber.interrupt(first);
        const second = yield* thread
          .turn("Second")
          .pipe(Effect.forkChild({ startImmediately: true }));
        yield* TestClock.adjust("3 minutes");
        assert.equal(turnStarts, 1, "the next turn/start must wait for the stopped one");

        const startStopped = controller.emitTurnStarted({
          threadId: nativeThreadId(),
          turnId: "stopped-turn",
        });
        if (order === "before") yield* startStopped;
        yield* Deferred.succeed(answerFirst, undefined);
        if (order === "after") {
          // A queued turn takes no interrupt until it starts.
          yield* TestClock.adjust("1 second");
          assert.isFalse(yield* Deferred.isDone(interrupted));
          yield* startStopped;
        }

        assert.equal(yield* Deferred.await(interrupted), "stopped-turn");
        const { terminal } = yield* Fiber.join(second);
        assert.equal(terminal.status, "completed");
        assert.equal(turnStarts, 2);
        assert.isUndefined(harness.terminals().find((event) => event.status === "failed"));
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  // The session's idle release asks this, and a cold resume can outlast its 2 minutes.
  it.effect("counts a thread/resume as pending work until Codex answers it", () =>
    Effect.gen(function* () {
      const sent = yield* Deferred.make<void>();
      const answer = yield* Deferred.make<void>();
      const { harness, thread, hasPendingBackgroundWork } = yield* openCodexHarness({
        scenario: "resume-stays-pending",
        client: {
          onRequest: (method, _params, _ctrl, fallback) =>
            method === "thread/resume"
              ? Deferred.succeed(sent, undefined).pipe(
                  Effect.andThen(Deferred.await(answer)),
                  Effect.andThen(fallback()),
                )
              : fallback(),
        },
      });
      assert.isFalse(yield* hasPendingBackgroundWork);
      const resuming = yield* harness.session
        .resumeThread({ providerThread: thread.currentProviderThread() })
        .pipe(Effect.forkChild({ startImmediately: true }));
      yield* Deferred.await(sent);
      yield* TestClock.adjust("3 minutes");
      assert.isTrue(yield* hasPendingBackgroundWork);
      // Stop leaves Codex resuming, so T3 keeps waiting.
      yield* Fiber.interrupt(resuming);
      assert.isTrue(yield* hasPendingBackgroundWork);
      const pendingForThread = harness.session.hasPendingBackgroundWorkForThread!(
        thread.currentProviderThread(),
      );
      assert.isTrue(yield* pendingForThread);
      yield* Deferred.succeed(answer, undefined);
      yield* TestClock.adjust("1 second");
      assert.isFalse(yield* hasPendingBackgroundWork);
      assert.isFalse(yield* pendingForThread);
      yield* thread.turn("After the resume");
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  /** A second thread whose turn keeps running until the test completes it. */
  const makeBusyThread = () => {
    const busy = { threadId: "", turnId: "" };
    const onTurnStart: NonNullable<FakeCodexClientOptions["onTurnStart"]> = ({
      threadId,
      turnId,
      controller,
    }) =>
      threadId === busy.threadId
        ? Effect.sync(() => {
            busy.turnId = turnId;
          })
        : controller.emitTextTurn({ threadId, turnId, text: "Done" });
    const start = Effect.fnUntraced(function* (
      harness: Effect.Success<ReturnType<typeof openCodexHarness>>["harness"],
    ) {
      const other = yield* harness.ensureThread({ threadId: ThreadId.make("thread-busy") });
      busy.threadId = other.currentProviderThread().nativeThreadRef!.nativeId!;
      yield* other.startTurn("Keep working.");
      yield* TestClock.adjust("1 second");
      return other;
    });
    return { busy, onTurnStart, start };
  };

  it.effect.each(["nothing else runs", "another thread has a turn"] as const)(
    "handles a thread/resume nobody waits for once %s",
    (others) =>
      Effect.gen(function* () {
        const sent = yield* Deferred.make<void>();
        const answer = yield* Deferred.make<void>();
        const busyThread = makeBusyThread();
        const { harness, thread, controller, hasPendingBackgroundWork } = yield* openCodexHarness({
          scenario: `resume-abandoned-${others.replaceAll(" ", "-")}`,
          client: {
            onTurnStart: busyThread.onTurnStart,
            onRequest: (method, _params, _ctrl, fallback) =>
              method === "thread/resume"
                ? Deferred.succeed(sent, undefined).pipe(
                    Effect.andThen(Deferred.await(answer)),
                    Effect.andThen(fallback()),
                  )
                : fallback(),
          },
        });
        const busy = others === "another thread has a turn";
        const other = busy ? yield* busyThread.start(harness) : undefined;
        const resuming = yield* harness.session
          .resumeThread({ providerThread: thread.currentProviderThread() })
          .pipe(Effect.forkChild({ startImmediately: true }));
        yield* Deferred.await(sent);
        yield* Fiber.interrupt(resuming);
        const renamed = (name = "Renamed while resuming") =>
          controller
            .requests()
            .some(
              (request) =>
                request.method === "thread/name/set" &&
                (request.params as { readonly name: string }).name === name,
            );
        yield* thread.applyTitle("Renamed while resuming");
        yield* passBusyTime(controller, 540);
        assert.isFalse(renamed());
        assert.isTrue(yield* hasPendingBackgroundWork);

        yield* passBusyTime(controller, 150);
        if (busy) {
          // The app-server stays, and the request no longer holds up idle release. Codex would
          // hold a rename behind it, and that thread's later requests too, so renames still wait.
          assert.isFalse(yield* hasPendingBackgroundWork);
          yield* other!.applyTitle("Renamed healthy");
          yield* TestClock.adjust("1 second");
          assert.isFalse(renamed());
          assert.isFalse(renamed("Renamed healthy"));
          yield* harness.ensureThread({ threadId: ThreadId.make("thread-still-served") });
          yield* Deferred.succeed(answer, undefined);
          yield* TestClock.adjust("1 second");
          assert.isTrue(renamed());
          assert.isTrue(renamed("Renamed healthy"));
        } else {
          assert.isTrue(Exit.isFailure(yield* harness.awaitStreamExit()));
        }
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  // Reloading an unloaded thread resumes it too, and a rename waits for every resume.
  it.effect("keeps watching a reload's thread/resume after its MCP call is cancelled", () =>
    Effect.gen(function* () {
      const sent = yield* Deferred.make<void>();
      const answer = yield* Deferred.make<void>();
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: "cancelled-mcp-reload",
        client: {
          onRequest: (method, params, _ctrl, fallback) => {
            if (method === "mcpServerStatus/list") {
              const { threadId } = params as { readonly threadId: string };
              return Effect.fail(codexRpcError(method, -32600, `thread not found: ${threadId}`));
            }
            return method === "thread/resume"
              ? Deferred.succeed(sent, undefined).pipe(
                  Effect.andThen(Deferred.await(answer)),
                  Effect.andThen(fallback()),
                )
              : fallback();
          },
        },
      });
      const pending = Effect.suspend(() =>
        harness.session.hasPendingBackgroundWorkForThread!(thread.currentProviderThread()),
      );
      const renamed = () =>
        controller.requests().some(({ method }) => method === "thread/name/set");
      const listing = yield* harness.session
        .mcpApps!.listTools({ providerThread: thread.currentProviderThread(), server: "docs" })
        .pipe(Effect.forkChild({ startImmediately: true }));
      yield* Deferred.await(sent);
      yield* Fiber.interrupt(listing);
      assert.isTrue(yield* pending);
      yield* thread.applyTitle("Renamed while resuming");
      yield* TestClock.adjust("1 second");
      assert.isFalse(renamed());

      yield* Deferred.succeed(answer, undefined);
      yield* TestClock.adjust("1 second");
      assert.isTrue(renamed());
      assert.isFalse(yield* pending);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  /** Answers the first turn/start only once released, as a queued turn that then starts. */
  const slowFirstTurn = (input: {
    readonly sent: Deferred.Deferred<void>;
    readonly answer: Deferred.Deferred<void>;
    readonly interrupted: Deferred.Deferred<string>;
    readonly silent?: boolean;
    // Codex answers without announcing the turn, so only the answer can register it.
    readonly unannounced?: boolean;
    // turn/started arrives before the answer rather than after it.
    readonly announcedFirst?: boolean;
  }): NonNullable<FakeCodexClientOptions["onRequest"]> => {
    let turnStarts = 0;
    return (method, params, ctrl, fallback) => {
      if (input.silent === true && method === "thread/loaded/list") return Effect.never;
      if (method === "turn/start" && (turnStarts += 1) === 1) {
        const { threadId } = params as { readonly threadId: string };
        return Deferred.succeed(input.sent, undefined).pipe(
          Effect.andThen(Deferred.await(input.answer)),
          Effect.andThen(
            input.unannounced === true
              ? Effect.void
              : input.announcedFirst === true
                ? ctrl.emitTurnStarted({ threadId, turnId: "slow-turn" })
                : ctrl.schedule(ctrl.emitTurnStarted({ threadId, turnId: "slow-turn" })),
          ),
          Effect.as({
            turn: {
              id: "slow-turn",
              items: [],
              itemsView: "notLoaded",
              status: "inProgress",
              error: null,
              startedAt: input.unannounced === true ? 1 : null,
              completedAt: null,
              durationMs: null,
            },
          }),
        );
      }
      if (method === "turn/interrupt") {
        const { threadId, turnId } = params as {
          readonly threadId: string;
          readonly turnId: string;
        };
        return Deferred.succeed(input.interrupted, turnId).pipe(
          Effect.andThen(
            ctrl.schedule(ctrl.completeTurn({ threadId, turnId, status: "interrupted" })),
          ),
          Effect.as({}),
        );
      }
      return fallback();
    };
  };
  const makeSlowTurn = Effect.gen(function* () {
    return {
      sent: yield* Deferred.make<void>(),
      answer: yield* Deferred.make<void>(),
      interrupted: yield* Deferred.make<string>(),
    };
  });

  // Unloading a thread queues behind its turn/start and then drops the turn it starts.
  it.effect("keeps a stopped thread loaded and ends its turn once Codex answers", () =>
    Effect.gen(function* () {
      const slow = yield* makeSlowTurn;
      const { harness, thread } = yield* openCodexHarness({
        scenario: "stopped-start-answered",
        client: { onRequest: slowFirstTurn(slow) },
      });
      const pending = Effect.suspend(() =>
        harness.session.hasPendingBackgroundWorkForThread!(thread.currentProviderThread()),
      );
      const starting = yield* thread
        .startTurn("Run a command.")
        .pipe(Effect.forkChild({ startImmediately: true }));
      yield* Deferred.await(slow.sent);
      yield* Fiber.interrupt(starting);
      yield* TestClock.adjust("3 minutes");
      assert.isTrue(yield* pending);

      yield* Deferred.succeed(slow.answer, undefined);
      assert.equal(yield* Deferred.await(slow.interrupted), "slow-turn");
      const terminal = yield* harness.awaitEventOf("turn.terminal");
      assert.equal(terminal.status, "interrupted");
      assert.isFalse(yield* pending);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  // A compaction claims the thread's next turn, so a stopped turn must not be taken for it.
  it.effect("ends a stopped run's turn before compacting", () =>
    Effect.gen(function* () {
      const slow = yield* makeSlowTurn;
      const { thread, controller } = yield* openCodexHarness({
        scenario: "stopped-start-compact",
        client: { onRequest: slowFirstTurn(slow) },
      });
      const compactSent = () =>
        controller.requests().some(({ method }) => method === "thread/compact/start");
      const starting = yield* thread
        .startTurn("Run a command.")
        .pipe(Effect.forkChild({ startImmediately: true }));
      yield* Deferred.await(slow.sent);
      yield* Fiber.interrupt(starting);
      const compacting = yield* thread.compact().pipe(Effect.forkChild({ startImmediately: true }));
      yield* TestClock.adjust("3 minutes");
      assert.isFalse(compactSent());

      yield* Deferred.succeed(slow.answer, undefined);
      yield* Deferred.await(slow.interrupted);
      yield* Fiber.join(compacting);
      assert.isTrue(compactSent());
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  // Stop ends the wait, so the time limit must not end every other thread's turn.
  it.effect("keeps the app-server for a stopped turn/start while another thread works", () =>
    Effect.gen(function* () {
      const slow = yield* makeSlowTurn;
      const busyThread = makeBusyThread();
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: "stopped-start-past-limit",
        client: { onRequest: slowFirstTurn(slow), onTurnStart: busyThread.onTurnStart },
      });
      const starting = yield* thread
        .startTurn("Run a command.")
        .pipe(Effect.forkChild({ startImmediately: true }));
      yield* Deferred.await(slow.sent);
      yield* Fiber.interrupt(starting);
      yield* busyThread.start(harness);
      yield* passBusyTime(controller, 660);
      yield* harness.ensureThread({ threadId: ThreadId.make("thread-still-served") });

      // The next start on the stuck thread fails alone.
      const next = yield* thread
        .startTurn("Again")
        .pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
      yield* passBusyTime(controller, 630);
      const settled = yield* Fiber.join(next);
      assert.include(
        Exit.isFailure(settled) ? Cause.pretty(settled.cause) : "",
        "did not answer turn/start within 10 minutes",
      );
      yield* harness.ensureThread({ threadId: ThreadId.make("thread-served-after") });

      // Only a new app-server frees the thread, so one comes once the other turn ends.
      yield* controller.completeTurn({ ...busyThread.busy, status: "completed" });
      yield* passBusyTime(controller, 90);
      assert.isTrue(Exit.isFailure(yield* harness.awaitStreamExit()));
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each([1, 2])(
    "restarts an idle app-server when %i stopped turn/starts stay unanswered",
    (count) =>
      Effect.gen(function* () {
        const sent = yield* Queue.unbounded<void>();
        const { harness, thread, controller } = yield* openCodexHarness({
          scenario: `stopped-starts-unanswered-${count}`,
          client: {
            onRequest: (method, _params, _ctrl, fallback) =>
              method === "turn/start"
                ? Queue.offer(sent, undefined).pipe(Effect.andThen(Effect.never))
                : fallback(),
          },
        });
        const threads = [thread];
        if (count === 2) {
          threads.push(yield* harness.ensureThread({ threadId: ThreadId.make("thread-second") }));
        }
        for (const stuck of threads) {
          const starting = yield* stuck
            .startTurn("Run a command.")
            .pipe(Effect.forkChild({ startImmediately: true }));
          yield* Queue.take(sent);
          yield* Fiber.interrupt(starting);
        }
        yield* passBusyTime(controller, 660);
        assert.isTrue(Exit.isFailure(yield* harness.awaitStreamExit()));
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  // Another thread's call is work even before Codex has a turn for it.
  it.effect.each([
    "thread/start",
    "config/read",
    "thread/fork",
    "turn/start",
    "thread/resume",
  ] as const)("does not restart the app-server while another thread waits on %s", (held) =>
    Effect.gen(function* () {
      const slow = yield* makeSlowTurn;
      const sent = yield* Deferred.make<void>();
      const release = yield* Deferred.make<void>();
      let hold = false;
      const answerSlow = slowFirstTurn(slow);
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: `other-thread-waits-${held.replaceAll("/", "-")}`,
        client: {
          onRequest: (method, params, ctrl, fallback) =>
            hold && method === held
              ? Deferred.succeed(sent, undefined).pipe(
                  Effect.andThen(Deferred.await(release)),
                  Effect.andThen(fallback()),
                )
              : answerSlow(method, params, ctrl, fallback),
        },
      });
      const source = yield* harness.ensureThread({ threadId: ThreadId.make("thread-source") });
      const starting = yield* thread
        .startTurn("Run a command.")
        .pipe(Effect.forkChild({ startImmediately: true }));
      yield* Deferred.await(slow.sent);
      yield* Fiber.interrupt(starting);
      yield* source.turn("Something to fork.");
      yield* passBusyTime(controller, 570);

      hold = true;
      const calls = {
        "thread/start": () =>
          Effect.asVoid(harness.ensureThread({ threadId: ThreadId.make("thread-waiting") })),
        "config/read": () =>
          Effect.asVoid(harness.ensureThread({ threadId: ThreadId.make("thread-waiting") })),
        "thread/fork": () =>
          Effect.asVoid(
            harness.session.forkThread({
              sourceProviderThread: source.currentProviderThread(),
              targetThreadId: ThreadId.make("thread-forked"),
            }),
          ),
        "turn/start": () => Effect.asVoid(source.startTurn("Another one.")),
        "thread/resume": () =>
          Effect.asVoid(
            harness.session.resumeThread({ providerThread: source.currentProviderThread() }),
          ),
      };
      const other = yield* calls[held]().pipe(Effect.forkChild({ startImmediately: true }));
      yield* Deferred.await(sent);
      yield* passBusyTime(controller, 90);
      hold = false;
      yield* harness.ensureThread({ threadId: ThreadId.make("thread-still-served") });
      yield* Deferred.succeed(release, undefined);
      yield* Fiber.join(other);
      // With that call over, the unanswered turn/start gets its new app-server.
      yield* passBusyTime(controller, 120);
      assert.isTrue(Exit.isFailure(yield* harness.awaitStreamExit()));
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each([
    // T3 holds the run for 5 seconds, then asks Codex to pause the goal for up to 10. The check
    // at 10 minutes lands in one or the other.
    { phase: "held", start: 28, wait: 3 },
    { phase: "being paused", start: 20, wait: 12 },
  ])("does not restart the app-server while another thread's goal run is $phase", (timing) =>
    Effect.gen(function* () {
      const slow = yield* makeSlowTurn;
      const answerSlow = slowFirstTurn(slow);
      let goalThreadId = "";
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: `goal-past-limit-${timing.phase.replaceAll(" ", "-")}`,
        client: {
          onRequest: (method, params, ctrl, fallback) =>
            method === "thread/goal/set"
              ? Effect.never
              : answerSlow(method, params, ctrl, fallback),
          // The goal stays active after its turn, and Codex has not started the next one.
          onTurnStart: ({ threadId, turnId, controller }) =>
            (threadId === goalThreadId
              ? controller.emitGoalUpdated({ threadId, turnId, status: "active" })
              : Effect.void
            ).pipe(
              Effect.andThen(controller.completeTurn({ threadId, turnId, status: "completed" })),
            ),
        },
      });
      const goal = yield* harness.ensureThread({ threadId: ThreadId.make("thread-goal") });
      goalThreadId = goal.currentProviderThread().nativeThreadRef!.nativeId!;
      const starting = yield* thread
        .startTurn("Run a command.")
        .pipe(Effect.forkChild({ startImmediately: true }));
      yield* Deferred.await(slow.sent);
      yield* Fiber.interrupt(starting);
      yield* passBusyTime(controller, 570);
      yield* TestClock.adjust(`${timing.start} seconds`);
      yield* goal.startTurn("Work toward the goal.");
      yield* TestClock.adjust(`${timing.wait} seconds`);
      assert.isEmpty(harness.terminals());
      yield* harness.ensureThread({ threadId: ThreadId.make("thread-still-served") });
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("does not restart the app-server while another thread has a shell at work", () =>
    Effect.gen(function* () {
      const slow = yield* makeSlowTurn;
      const workers = yield* Ref.make<ReadonlyArray<string>>([]);
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: "shell-past-limit",
        windowsShellThreads: Ref.get(workers),
        client: { onRequest: slowFirstTurn(slow) },
      });
      const other = yield* harness.ensureThread({ threadId: ThreadId.make("thread-shell") });
      yield* Ref.set(workers, [other.currentProviderThread().nativeThreadRef!.nativeId!]);
      const starting = yield* thread
        .startTurn("Run a command.")
        .pipe(Effect.forkChild({ startImmediately: true }));
      yield* Deferred.await(slow.sent);
      yield* Fiber.interrupt(starting);
      yield* passBusyTime(controller, 660);
      yield* harness.ensureThread({ threadId: ThreadId.make("thread-still-served") });
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("does not restart the app-server while another thread's retry is being sent", () =>
    Effect.gen(function* () {
      const slow = yield* makeSlowTurn;
      const retried = yield* Deferred.make<void>();
      const release = yield* Deferred.make<void>();
      const answerSlow = slowFirstTurn(slow);
      let turnStarts = 0;
      let failing = { threadId: "", turnId: "" };
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: "retry-past-limit",
        client: {
          onTurnStart: ({ threadId, turnId }) =>
            Effect.sync(() => {
              failing = { threadId, turnId };
            }),
          onRequest: (method, params, ctrl, fallback) => {
            if (method === "turn/start" && (turnStarts += 1) === 3) {
              return Deferred.succeed(retried, undefined).pipe(
                Effect.andThen(Deferred.await(release)),
                Effect.andThen(fallback()),
              );
            }
            return answerSlow(method, params, ctrl, fallback);
          },
        },
      });
      const other = yield* harness.ensureThread({ threadId: ThreadId.make("thread-retrying") });
      const starting = yield* thread
        .startTurn("Run a command.")
        .pipe(Effect.forkChild({ startImmediately: true }));
      yield* Deferred.await(slow.sent);
      yield* Fiber.interrupt(starting);
      yield* other.startTurn("Keep working.");
      yield* passBusyTime(controller, 540);
      yield* controller.completeTurn({
        ...failing,
        status: "failed",
        error: {
          message: "Selected model is at capacity.",
          codexErrorInfo: "serverOverloaded",
        },
      });
      yield* passBusyTime(controller, 30);
      yield* Deferred.await(retried);
      yield* passBusyTime(controller, 90);
      yield* harness.ensureThread({ threadId: ThreadId.make("thread-still-served") });
      yield* Deferred.succeed(release, undefined);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  // Codex queues the pause behind the thread's stopped turn/start.
  it.effect("pauses a restart load's goal only after the stopped turn/start is answered", () =>
    Effect.gen(function* () {
      const slow = yield* makeSlowTurn;
      const answerSlow = slowFirstTurn(slow);
      const { harness, thread, controller, nativeThreadId } = yield* openCodexHarness({
        scenario: "restart-load-pause-queued",
        client: {
          onRequest: (method, params, ctrl, fallback) => {
            const { threadId } = params as { readonly threadId: string };
            if (method === "thread/goal/get") {
              return Effect.succeed({ goal: codexGoal(threadId, "active", 10) });
            }
            if (method === "thread/goal/set") {
              return Effect.succeed({ goal: codexGoal(threadId, "paused", 10) });
            }
            return answerSlow(method, params, ctrl, fallback);
          },
        },
      });
      const restartRunId = RunId.make("run-restart-continuation");
      yield* thread.resume({ restartContinuationRunId: restartRunId });
      yield* controller.emitGoalUpdated({ threadId: nativeThreadId(), status: "active" });
      const starting = yield* thread
        .startTurn("Continue where you left off.", {
          runId: restartRunId,
          restartContinuationOfRunId: RunId.make("run-before-restart"),
        })
        .pipe(Effect.forkChild({ startImmediately: true }));
      yield* Deferred.await(slow.sent);
      yield* Fiber.interrupt(starting);
      const paused = () => controller.requests().some(({ method }) => method === "thread/goal/set");
      const ending = yield* harness.session.endRestartLoad!({
        providerThread: thread.currentProviderThread(),
        runId: restartRunId,
      }).pipe(Effect.forkChild({ startImmediately: true }));
      yield* TestClock.adjust("1 minute");
      assert.isFalse(paused());
      // Settling the run must not wait for Codex.
      assert.isDefined(ending.pollUnsafe());
      yield* Deferred.succeed(slow.answer, undefined);
      yield* Fiber.join(ending);
      yield* TestClock.adjust("1 second");
      assert.isTrue(paused());
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each(["turn/start", "thread/resume"] as const)(
    "fails only the caller of a %s nobody answers while another thread works",
    (method) =>
      Effect.gen(function* () {
        const sent = yield* Deferred.make<void>();
        const answer = yield* Deferred.make<void>();
        const busyThread = makeBusyThread();
        let held = false;
        const { harness, thread, controller } = yield* openCodexHarness({
          scenario: `caller-past-limit-${method.replace("/", "-")}`,
          client: {
            // No turn ends by itself, so a late one is still there to end.
            onTurnStart: () => Effect.void,
            onRequest: (requested, _params, _ctrl, fallback) => {
              if (requested !== method || held) return fallback();
              held = true;
              return Deferred.succeed(sent, undefined).pipe(
                Effect.andThen(Deferred.await(answer)),
                Effect.andThen(fallback()),
              );
            },
          },
        });
        // The busy thread's own turn/start must not be the one held back.
        held = true;
        yield* busyThread.start(harness);
        held = false;
        const call =
          method === "turn/start"
            ? Effect.asVoid(thread.startTurn("Run a command."))
            : Effect.asVoid(
                harness.session.resumeThread({ providerThread: thread.currentProviderThread() }),
              );
        const waiting = yield* call.pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
        yield* Deferred.await(sent);
        yield* passBusyTime(controller, 660);
        const exit = waiting.pollUnsafe();
        assert.isDefined(exit);
        const settled = yield* Fiber.join(waiting);
        assert.include(
          Exit.isFailure(settled) ? Cause.pretty(settled.cause) : "",
          `did not answer ${method} within 10 minutes`,
        );
        yield* harness.ensureThread({ threadId: ThreadId.make("thread-still-served") });
        const interrupted = () =>
          controller.requests().some((request) => request.method === "turn/interrupt");
        yield* Deferred.succeed(answer, undefined);
        yield* TestClock.adjust("1 second");
        // The late turn belongs to a run that failed, so T3 ends it.
        assert.equal(interrupted(), method === "turn/start");
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  /** A stopped turn whose interrupt Codex treats as given, never reporting the turn's end. */
  const stopTurnThatNeverEnds = Effect.fnUntraced(function* (
    scenario: string,
    interrupt: (method: string) => Effect.Effect<unknown, CodexError.CodexAppServerError>,
    onTurnStart?: FakeCodexClientOptions["onTurnStart"],
    onRequest?: NonNullable<FakeCodexClientOptions["onRequest"]>,
    hasAgentServerForThreads?: CodexAdapter.CodexAdapterOptions["hasAgentServerForThreads"],
  ) {
    const slow = yield* makeSlowTurn;
    const answerSlow = slowFirstTurn(slow);
    const opened = yield* openCodexHarness({
      scenario,
      ...(hasAgentServerForThreads === undefined ? {} : { hasAgentServerForThreads }),
      client: {
        ...(onTurnStart === undefined ? {} : { onTurnStart }),
        onRequest: (method, params, ctrl, fallback) =>
          method === "turn/interrupt"
            ? Deferred.succeed(slow.interrupted, "slow-turn").pipe(
                Effect.andThen(interrupt(method)),
              )
            : (onRequest?.(method, params, ctrl, (...args) =>
                answerSlow(method, params, ctrl, () => fallback(...args)),
              ) ?? answerSlow(method, params, ctrl, fallback)),
      },
    });
    const starting = yield* opened.thread
      .startTurn("Run a command.")
      .pipe(Effect.forkChild({ startImmediately: true }));
    yield* Deferred.await(slow.sent);
    yield* Fiber.interrupt(starting);
    yield* Deferred.succeed(slow.answer, undefined);
    yield* Deferred.await(slow.interrupted);
    yield* TestClock.adjust("1 second");
    const pending = Effect.suspend(() =>
      opened.harness.session.hasPendingBackgroundWorkForThread!(
        opened.thread.currentProviderThread(),
      ),
    );
    return { ...opened, slow, pending };
  });

  it.effect("starts the next turn when Codex answered the interrupt but never ended the turn", () =>
    Effect.gen(function* () {
      const { thread, harness } = yield* stopTurnThatNeverEnds("orphan-acknowledged", () =>
        Effect.succeed({}),
      );
      const next = yield* thread.turn("Again").pipe(Effect.forkChild({ startImmediately: true }));
      yield* TestClock.adjust("150 seconds");
      const { terminal } = yield* Fiber.join(next);
      assert.equal(terminal.status, "completed");
      const stopped = harness
        .eventsOf("provider_turn.updated")
        .findLast(({ providerTurn }) => providerTurn.nativeTurnRef?.nativeId === "slow-turn");
      assert.equal(stopped?.providerTurn.status, "interrupted");
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("tells the user when Codex adds the next message to that turn", () =>
    Effect.gen(function* () {
      let starts = 0;
      const { thread } = yield* stopTurnThatNeverEnds(
        "orphan-acknowledged-joined",
        () => Effect.succeed({}),
        undefined,
        (method, _params, _ctrl, fallback) =>
          method === "turn/start" && (starts += 1) === 2
            ? Effect.succeed({
                turn: {
                  id: "slow-turn",
                  items: [],
                  itemsView: "notLoaded",
                  status: "inProgress",
                  error: null,
                  startedAt: null,
                  completedAt: null,
                  durationMs: null,
                },
              })
            : fallback(),
      );
      const next = yield* thread
        .startTurn("Again")
        .pipe(Effect.flip, Effect.forkChild({ startImmediately: true }));
      yield* TestClock.adjust("150 seconds");
      assert.equal(
        makeProviderFailure({ cause: yield* Fiber.join(next) }).message,
        "Codex added this to a turn that was already being stopped. Try again.",
      );
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("waits out a second orphan turn before compacting", () =>
    Effect.gen(function* () {
      const { thread, controller, nativeThreadId } = yield* stopTurnThatNeverEnds(
        "orphan-second-before-compact",
        () => Effect.never,
        undefined,
        (method, params, _ctrl, fallback) =>
          method === "thread/goal/set"
            ? Effect.succeed({
                goal: codexGoal((params as { readonly threadId: string }).threadId, "paused"),
              })
            : fallback(),
      );
      const compactSent = () =>
        controller.requests().some(({ method }) => method === "thread/compact/start");
      const compacting = yield* thread.compact().pipe(Effect.forkChild({ startImmediately: true }));
      yield* TestClock.adjust("1 second");
      const threadId = nativeThreadId();
      yield* controller.emitGoalUpdated({ threadId, status: "active" });
      // A goal turn shows the stopped one has ended, and takes its place in the same step.
      yield* controller.emitTurnStarted({ threadId, turnId: "goal-turn" });
      yield* TestClock.adjust("1 second");
      assert.isFalse(compactSent());
      yield* controller.completeTurn({ threadId, turnId: "goal-turn", status: "interrupted" });
      yield* Fiber.join(compacting);
      assert.isTrue(compactSent());
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each([
    { others: "nothing else runs", command: false },
    { others: "nothing else runs", command: true },
    { others: "another thread has a turn", command: false },
    { others: "another thread has a turn", command: true },
  ])(
    "frees a thread whose stopped turn ignores its interrupt once $others, command $command",
    ({ others, command }) =>
      Effect.gen(function* () {
        const busyThread = makeBusyThread();
        const { harness, thread, controller, pending, hasPendingBackgroundWork, nativeThreadId } =
          yield* stopTurnThatNeverEnds(
            `orphan-ignored-${others.replaceAll(" ", "-")}-${command}`,
            () => Effect.never,
            busyThread.onTurnStart,
          );
        // A hung command is a likely reason for an interrupt to go unanswered.
        if (command) {
          yield* controller.emitCommand({
            threadId: nativeThreadId(),
            turnId: "slow-turn",
            id: "hung-command",
            command: "sleep 999999",
            processId: "4242",
            status: "inProgress",
          });
        }
        const busy = others === "another thread has a turn";
        if (busy) yield* busyThread.start(harness);
        const next = yield* thread
          .startTurn("Again")
          .pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
        yield* passBusyTime(controller, 150);
        const settled = yield* Fiber.join(next);
        const failure = Exit.isFailure(settled)
          ? makeProviderFailure({ cause: settled.cause }).message
          : "";
        if (!busy) {
          assert.include(failure, "did not answer turn/interrupt within 2 minutes");
          assert.isTrue(Exit.isFailure(yield* harness.awaitStreamExit()));
          return;
        }
        assert.include(failure, "did not report the end of the previous turn");
        assert.isTrue(yield* pending);
        yield* passBusyTime(controller, 480);
        // Past the request limit it no longer holds up idle release or unload.
        assert.isFalse(yield* pending);
        yield* controller.completeTurn({ ...busyThread.busy, status: "completed" });
        yield* TestClock.adjust("1 second");
        assert.isFalse(yield* hasPendingBackgroundWork);
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("frees a thread although another thread's stopped turn still has a command", () =>
    Effect.gen(function* () {
      const busyThread = makeBusyThread();
      const { harness, thread, controller } = yield* stopTurnThatNeverEnds(
        "orphan-beside-stopped-command",
        () => Effect.never,
        busyThread.onTurnStart,
      );
      const other = yield* busyThread.start(harness);
      yield* controller.emitCommand({
        ...busyThread.busy,
        id: "hung-command",
        command: "sleep 999999",
        processId: "4242",
        status: "inProgress",
      });
      // The user stops that turn too, so nothing the app-server still runs is wanted.
      const running = harness
        .eventsOf("provider_turn.updated")
        .findLast(
          ({ providerTurn }) => providerTurn.nativeTurnRef?.nativeId === busyThread.busy.turnId,
        );
      yield* harness.session
        .interruptTurn({
          providerThread: other.currentProviderThread(),
          providerTurnId: running!.providerTurn.id,
        })
        .pipe(Effect.ignore, Effect.forkChild({ startImmediately: true }));
      const next = yield* thread
        .startTurn("Again")
        .pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
      yield* passBusyTime(controller, 150);
      const settled = yield* Fiber.join(next);
      assert.include(
        Exit.isFailure(settled) ? Cause.pretty(settled.cause) : "",
        "did not answer turn/interrupt within 2 minutes",
      );
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each([
    { answer: "failed", code: -32_603, message: "Not interrupted.", ended: false },
    {
      answer: "refused for another turn",
      code: -32_600,
      message: "expected active turn id slow-turn but found other-turn",
      ended: false,
    },
    {
      answer: "refused while shutting down",
      code: -32_600,
      message: "thread runtime is no longer accepting interrupts",
      ended: false,
    },
    { answer: "moot", code: -32_600, message: "no active turn to interrupt", ended: true },
    {
      answer: "for a thread not loaded",
      code: -32_600,
      message: "thread not found: fake-codex-thread-1",
      ended: true,
    },
  ])("unload keeps a stopped turn's guard unless its interrupt is $answer", (given) =>
    Effect.gen(function* () {
      const { code, message, ended } = given;
      const { harness, thread, pending } = yield* stopTurnThatNeverEnds(
        `orphan-unload-${given.answer.replaceAll(" ", "-")}`,
        (method) => Effect.fail(codexRpcError(method, code, message)),
      );
      yield* harness.session.unloadThread!({ providerThread: thread.currentProviderThread() });
      assert.equal(yield* pending, !ended);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  // The session manager gives an unload 10 seconds.
  it.effect("unloads within the manager's time while the interrupt is unanswered", () =>
    Effect.gen(function* () {
      const { harness, thread, controller, pending } = yield* stopTurnThatNeverEnds(
        "orphan-unload-unanswered",
        () => Effect.never,
      );
      const unload = yield* harness.session.unloadThread!({
        providerThread: thread.currentProviderThread(),
      }).pipe(Effect.forkChild({ startImmediately: true }));
      yield* TestClock.adjust("3 seconds");
      assert.isDefined(unload.pollUnsafe());
      yield* Fiber.join(unload);
      assert.isTrue(controller.requests().some(({ method }) => method === "thread/unsubscribe"));
      assert.isTrue(yield* pending);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("unload keeps a turn that appeared after it began", () =>
    Effect.gen(function* () {
      const slow = yield* makeSlowTurn;
      const unsubscribing = yield* Deferred.make<void>();
      const unsubscribed = yield* Deferred.make<void>();
      const answerSlow = slowFirstTurn(slow);
      const { harness, thread } = yield* openCodexHarness({
        scenario: "orphan-during-unload",
        client: {
          onRequest: (method, params, ctrl, fallback) => {
            if (method === "turn/interrupt") {
              return Deferred.succeed(slow.interrupted, "slow-turn").pipe(
                Effect.andThen(Effect.never),
              );
            }
            if (method === "thread/unsubscribe") {
              return Deferred.succeed(unsubscribing, undefined).pipe(
                Effect.andThen(Deferred.await(unsubscribed)),
                Effect.andThen(fallback()),
              );
            }
            return answerSlow(method, params, ctrl, fallback);
          },
        },
      });
      const starting = yield* thread
        .startTurn("Run a command.")
        .pipe(Effect.forkChild({ startImmediately: true }));
      yield* Deferred.await(slow.sent);
      yield* Fiber.interrupt(starting);
      const unload = yield* harness.session.unloadThread!({
        providerThread: thread.currentProviderThread(),
      }).pipe(Effect.forkChild({ startImmediately: true }));
      yield* Deferred.await(unsubscribing);
      yield* Deferred.succeed(slow.answer, undefined);
      yield* Deferred.await(slow.interrupted);
      yield* Deferred.succeed(unsubscribed, undefined);
      yield* Fiber.join(unload);
      assert.isTrue(
        yield* harness.session.hasPendingBackgroundWorkForThread!(thread.currentProviderThread()),
      );
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("fails a resume queued behind another when the session closes", () =>
    Effect.gen(function* () {
      const sent = yield* Deferred.make<void>();
      const session = yield* Scope.make();
      const { harness, thread } = yield* openCodexHarness({
        scenario: "closed-while-queued",
        client: {
          onRequest: (method, _params, _ctrl, fallback) =>
            method === "thread/resume"
              ? Deferred.succeed(sent, undefined).pipe(Effect.andThen(Effect.never))
              : fallback(),
        },
      }).pipe(Scope.provide(session));
      const resume = harness.session.resumeThread({
        providerThread: thread.currentProviderThread(),
      });
      const first = yield* resume.pipe(Effect.forkChild({ startImmediately: true }));
      yield* Deferred.await(sent);
      yield* Fiber.interrupt(first);
      const queued = yield* resume.pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
      yield* TestClock.adjust("1 second");
      yield* Scope.close(session, Exit.void);
      const exit = yield* Fiber.join(queued);
      assert.include(
        Exit.isFailure(exit) ? Cause.pretty(exit.cause) : "",
        "CodexAppServerRetiredError",
      );
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("holds a thread's next resume behind an unarchive nobody waits for", () =>
    Effect.gen(function* () {
      const sent = yield* Deferred.make<void>();
      const unarchived = yield* Deferred.make<void>();
      let resumes = 0;
      const { harness, thread } = yield* openCodexHarness({
        scenario: "unarchive-abandoned",
        client: {
          onRequest: (method, _params, _ctrl, fallback) => {
            if (method === "thread/unarchive") {
              return Deferred.succeed(sent, undefined).pipe(
                Effect.andThen(Deferred.await(unarchived)),
                Effect.andThen(fallback()),
              );
            }
            if (method === "thread/resume" && (resumes += 1) === 1) {
              return Effect.fail(codexRpcError(method, -32_600, "session abc is archived"));
            }
            return fallback();
          },
        },
      });
      const resume = harness.session.resumeThread({
        providerThread: thread.currentProviderThread(),
      });
      const first = yield* resume.pipe(Effect.forkChild({ startImmediately: true }));
      yield* Deferred.await(sent);
      yield* Fiber.interrupt(first);
      const next = yield* resume.pipe(Effect.forkChild({ startImmediately: true }));
      yield* TestClock.adjust("3 minutes");
      assert.equal(resumes, 1);
      yield* Deferred.succeed(unarchived, undefined);
      yield* Fiber.join(next);
      assert.equal(resumes, 2);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  // A capacity failure is retried on its own, which would put the stopped prompt back.
  it.effect.each([
    "before its answer",
    "after being announced before Stop",
    "while it is interrupted",
  ] as const)("never retries a stopped turn that fails on capacity %s", (when) =>
    Effect.gen(function* () {
      const slow = yield* makeSlowTurn;
      const answerSlow = slowFirstTurn(slow);
      const failOnCapacity = (ctrl: FakeCodexClientController, threadId: string) =>
        ctrl.completeTurn({
          threadId,
          turnId: "slow-turn",
          status: "failed",
          error: {
            message: "Selected model is at capacity.",
            codexErrorInfo: "serverOverloaded",
          },
        });
      const { harness, thread, controller, nativeThreadId } = yield* openCodexHarness({
        scenario: `stopped-start-capacity-${when.replaceAll(" ", "-")}`,
        client: {
          onRequest: (method, params, ctrl, fallback) => {
            if (method === "turn/interrupt" && when === "while it is interrupted") {
              const { threadId } = params as { readonly threadId: string };
              return Deferred.succeed(slow.interrupted, "slow-turn").pipe(
                Effect.andThen(ctrl.schedule(failOnCapacity(ctrl, threadId))),
                Effect.as({}),
              );
            }
            return answerSlow(method, params, ctrl, fallback);
          },
        },
      });
      const turnStarts = () =>
        controller.requests().filter(({ method }) => method === "turn/start").length;
      const starting = yield* thread
        .startTurn("Run a command.")
        .pipe(Effect.forkChild({ startImmediately: true }));
      yield* Deferred.await(slow.sent);
      const announce = controller.emitTurnStarted({
        threadId: nativeThreadId(),
        turnId: "slow-turn",
      });
      if (when === "after being announced before Stop") yield* announce;
      yield* Fiber.interrupt(starting);
      if (when !== "while it is interrupted") {
        if (when === "before its answer") yield* announce;
        yield* failOnCapacity(controller, nativeThreadId()).pipe(
          Effect.forkScoped({ startImmediately: true }),
        );
        // The retry backoff ends before Codex answers.
        yield* TestClock.adjust("10 seconds");
        assert.equal(turnStarts(), 1);
      }
      const next = yield* thread.turn("Again").pipe(Effect.forkChild({ startImmediately: true }));
      yield* Deferred.succeed(slow.answer, undefined);
      const { terminal } = yield* Fiber.join(next);
      assert.equal(terminal.status, "completed");
      yield* TestClock.adjust("2 minutes");
      assert.equal(turnStarts(), 2);
      const stopped = harness
        .eventsOf("provider_turn.updated")
        .findLast(({ providerTurn }) => providerTurn.nativeTurnRef?.nativeId === "slow-turn");
      assert.equal(stopped?.providerTurn.status, "interrupted");
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  // Only a rejection says no turn started; an unreadable answer may follow an accepted one.
  it.effect.each([
    "rejected",
    "unreadable",
    "undecodable",
    "unreadable after turn/started",
    "unreadable before turn/started",
  ] as const)("starts the next turn after a stopped one only when it is safe: %s", (answered) =>
    Effect.gen(function* () {
      const slow = yield* makeSlowTurn;
      const answerSlow = slowFirstTurn(slow);
      let turnStartCount = 0;
      const unnamed = answered === "unreadable" || answered === "undecodable";
      // The production client's own error for an answer it cannot decode.
      const undecodable = yield* Effect.gen(function* () {
        const client = yield* CodexClient.CodexAppServerClient;
        return yield* client.request("turn/start", { threadId: "t", input: [] }).pipe(Effect.flip);
      }).pipe(
        Effect.provide(
          CodexReplay.layerReplay({
            provider: "codex",
            protocol: "codex.app-server",
            version: "test",
            scenario: "undecodable-turn-start",
            entries: [
              {
                type: "expect_outbound",
                frame: { id: 1, method: "turn/start", params: { threadId: "t", input: [] } },
              },
              { type: "emit_inbound", frame: { id: 1, result: {} } },
            ],
          }),
        ),
        Effect.scoped,
      );
      const { harness, thread, controller, nativeThreadId } = yield* openCodexHarness({
        scenario: `stopped-start-${answered.replaceAll(/[ /]/g, "-")}`,
        client: {
          onRequest: (method, params, ctrl, fallback) => {
            if (method === "turn/interrupt") return answerSlow(method, params, ctrl, fallback);
            if (method === "thread/read") return Effect.succeed(activeThreadRead);
            if (method !== "turn/start" || (turnStartCount += 1) !== 1) return fallback();
            return Deferred.succeed(slow.sent, undefined).pipe(
              Effect.andThen(Deferred.await(slow.answer)),
              Effect.andThen(
                Effect.fail(
                  answered === "rejected"
                    ? codexRpcError(method, -32_603, "Start failed")
                    : answered === "undecodable"
                      ? undecodable
                      : new CodexError.CodexAppServerProtocolParseError({
                          operation: "decode-response-payload",
                          method,
                        }),
                ),
              ),
            );
          },
        },
      });
      const starting = yield* thread
        .startTurn("Run a command.")
        .pipe(Effect.forkChild({ startImmediately: true }));
      yield* Deferred.await(slow.sent);
      yield* Fiber.interrupt(starting);
      if (answered === "unreadable after turn/started") {
        yield* controller.emitTurnStarted({ threadId: nativeThreadId(), turnId: "slow-turn" });
      }
      yield* Deferred.succeed(slow.answer, undefined);
      yield* TestClock.adjust("1 second");
      if (answered === "unreadable before turn/started") {
        yield* controller.emitTurnStarted({ threadId: nativeThreadId(), turnId: "slow-turn" });
        assert.equal(yield* Deferred.await(slow.interrupted), "slow-turn");
        yield* TestClock.adjust("1 second");
      }
      if (unnamed) {
        // It must stay idle, so the unload that frees the thread can happen.
        assert.isFalse(
          yield* harness.session.hasPendingBackgroundWorkForThread!(thread.currentProviderThread()),
        );
      }
      const next = yield* pastSettle(thread.turn("Again").pipe(Effect.exit));

      assert.isTrue(Exit.isSuccess(next));
      assert.equal(turnStartCount, 2);
      if (unnamed) {
        // Whatever the thread runs was stopped first, without naming a turn.
        assert.equal(yield* Deferred.await(slow.interrupted), "");
      }
      if (answered === "unreadable after turn/started") {
        assert.equal(yield* Deferred.await(slow.interrupted), "slow-turn");
      }
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  // Yielding at every step lets Stop land at each point between the answer and the registration.
  // Codex answers with no start time and announces the turn around the answer; the unannounced
  // case leaves only the answer to register it.
  it.effect.each(["unannounced", "announced after", "announced before"] as const)(
    "ends a stopped turn wherever Stop lands after Codex answers (%s)",
    (order) =>
      Effect.gen(function* () {
        const limit = 600;
        let stopped = 0;
        while (stopped < limit) {
          const landed = yield* Effect.gen(function* () {
            const slow = yield* makeSlowTurn;
            const { harness, thread } = yield* openCodexHarness({
              scenario: `stop-after-answer-${order.replaceAll(" ", "-")}-${stopped}`,
              client: {
                onRequest: slowFirstTurn({
                  ...slow,
                  unannounced: order === "unannounced",
                  announcedFirst: order === "announced before",
                }),
              },
            });
            const starting = yield* thread
              .startTurn("Run a command.")
              .pipe(
                Effect.provideService(Scheduler.MaxOpsBeforeYield, 1),
                Effect.forkChild({ startImmediately: true }),
              );
            yield* Deferred.await(slow.sent);
            yield* Deferred.succeed(slow.answer, undefined);
            for (let passed = 0; passed < stopped; passed += 1) yield* Effect.yieldNow;
            if (starting.pollUnsafe() !== undefined) return false;
            yield* Fiber.interrupt(starting);
            yield* TestClock.adjust("1 second");
            const registrations = () =>
              new Set(
                harness.eventsOf("provider_turn.updated").map((event) => event.providerTurn.id),
              );
            // A Stop the adapter holds leaves the thread pending until the turn ends. Otherwise
            // T3 had adopted the turn first, and the run's usual interrupt ends it.
            if (
              !(yield* Deferred.isDone(slow.interrupted)) &&
              !(yield* harness.session.hasPendingBackgroundWorkForThread!(
                thread.currentProviderThread(),
              ))
            ) {
              const [adopted] = registrations();
              assert.isDefined(adopted, `Stop lost the turn after ${stopped} yields`);
              yield* harness.session.interruptTurn({
                providerThread: thread.currentProviderThread(),
                providerTurnId: adopted!,
              });
            }
            assert.equal(yield* Deferred.await(slow.interrupted), "slow-turn");
            yield* harness.awaitEventOf("turn.terminal", () => true);
            assert.equal(registrations().size, 1);
            assert.deepEqual(
              harness.eventsOf("provider_turn.updated").map((event) => event.providerTurn.status),
              ["running", "interrupted"],
              `registered twice after ${stopped} yields`,
            );
            assert.deepEqual(
              harness.terminals().map((event) => event.status),
              ["interrupted"],
            );
            yield* thread.turn("Again");
            return true;
          }).pipe(Effect.scoped, Effect.provide(layerAdapterTest));
          if (!landed) break;
          stopped += 1;
        }
        // The sweep began while the start was in progress and ran until it had finished.
        assert.isAbove(stopped, 0);
        assert.isBelow(stopped, limit);
      }),
  );

  // Codex queues a thread's requests, so the reload T3 sends before the next turn would wait.
  it.effect.each(["answered", "never answered"] as const)(
    "holds a thread's next load behind a stopped turn/start that is %s",
    (outcome) =>
      Effect.gen(function* () {
        const slow = yield* makeSlowTurn;
        let busyThreadId = "";
        const { harness, thread, controller } = yield* openCodexHarness({
          scenario: `stopped-start-reload-${outcome.replaceAll(" ", "-")}`,
          client: {
            onRequest: slowFirstTurn(slow),
            onTurnStart: ({ threadId, turnId, controller }) =>
              threadId === busyThreadId
                ? Effect.void
                : controller.emitTextTurn({ threadId, turnId, text: "Done" }),
          },
        });
        const starting = yield* thread
          .startTurn("Run a command.")
          .pipe(Effect.forkChild({ startImmediately: true }));
        yield* Deferred.await(slow.sent);
        yield* Fiber.interrupt(starting);
        const busy = yield* harness.ensureThread({ threadId: ThreadId.make("thread-busy") });
        busyThreadId = busy.currentProviderThread().nativeThreadRef!.nativeId!;
        yield* busy.startTurn("Long task");

        const resumes = () =>
          controller.requests().filter(({ method }) => method === "thread/resume").length;
        const reload = yield* harness.session
          .resumeThread({ providerThread: thread.currentProviderThread() })
          .pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
        yield* passBusyTime(controller, 300);
        assert.equal(resumes(), 0);

        if (outcome === "answered") {
          yield* Deferred.succeed(slow.answer, undefined);
          assert.isTrue(Exit.isSuccess(yield* Fiber.join(reload)));
          assert.equal(resumes(), 1);
          return;
        }
        yield* passBusyTime(controller, 330);
        const settled = yield* Fiber.join(reload);
        assert.include(
          Exit.isFailure(settled) ? Cause.pretty(settled.cause) : "",
          "did not answer turn/start within 10 minutes",
        );
        assert.equal(resumes(), 0);
        // The other thread's turn goes on.
        yield* harness.ensureThread({ threadId: ThreadId.make("thread-still-served") });
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("holds a resume behind one its caller stopped waiting for", () =>
    Effect.gen(function* () {
      const sent = yield* Deferred.make<void>();
      const answer = yield* Deferred.make<void>();
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: "resume-behind-abandoned",
        client: {
          onRequest: (method, _params, _ctrl, fallback) =>
            method === "thread/resume"
              ? Deferred.succeed(sent, undefined).pipe(
                  Effect.andThen(Deferred.await(answer)),
                  Effect.andThen(fallback()),
                )
              : fallback(),
        },
      });
      const resume = harness.session.resumeThread({
        providerThread: thread.currentProviderThread(),
      });
      const resumes = () =>
        controller.requests().filter(({ method }) => method === "thread/resume").length;
      const first = yield* resume.pipe(Effect.forkChild({ startImmediately: true }));
      yield* Deferred.await(sent);
      yield* Fiber.interrupt(first);
      const second = yield* resume.pipe(Effect.forkChild({ startImmediately: true }));
      yield* passBusyTime(controller, 300);
      assert.equal(resumes(), 1);
      yield* Deferred.succeed(answer, undefined);
      yield* Fiber.join(second);
      assert.equal(resumes(), 2);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  // Unsubscribing leaves a turn running, so T3 may not forget one it has not seen end.
  it.effect.each(["answered", "unanswered"] as const)(
    "keeps a stopped turn until Codex ends it when its interrupt is %s",
    (interrupt) =>
      Effect.gen(function* () {
        const slow = yield* makeSlowTurn;
        const answerSlow = slowFirstTurn(slow);
        const { harness, thread, controller } = yield* openCodexHarness({
          scenario: `stopped-turn-unended-${interrupt}`,
          client: {
            onRequest: (method, params, ctrl, fallback) =>
              method === "turn/interrupt"
                ? interrupt === "answered"
                  ? Effect.succeed({})
                  : Effect.never
                : answerSlow(method, params, ctrl, fallback),
          },
        });
        const interrupts = () =>
          controller.requests().filter(({ method }) => method === "turn/interrupt").length;
        const pendingForThread = harness.session.hasPendingBackgroundWorkForThread!(
          thread.currentProviderThread(),
        );
        const starting = yield* thread
          .startTurn("Run a command.")
          .pipe(Effect.forkChild({ startImmediately: true }));
        yield* Deferred.await(slow.sent);
        yield* Fiber.interrupt(starting);
        yield* Deferred.succeed(slow.answer, undefined);
        yield* TestClock.adjust("1 second");
        // Codex has not reported the turn's end.
        assert.isTrue(yield* pendingForThread);
        assert.isTrue(yield* harness.session.hasPendingBackgroundWork!);
        // The Stop's own interrupt.
        assert.equal(interrupts(), 1);

        const unload = yield* harness.session.unloadThread!({
          providerThread: thread.currentProviderThread(),
        }).pipe(Effect.forkChild({ startImmediately: true }));
        yield* TestClock.adjust("15 seconds");
        yield* Fiber.join(unload);
        // An answered interrupt means the turn is over, so the unload sends no second one.
        assert.equal(interrupts(), interrupt === "answered" ? 1 : 2);
        assert.equal(yield* pendingForThread, interrupt === "unanswered");
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("leaves an earlier turn alone when a stopped turn/start is answered with it", () =>
    Effect.gen(function* () {
      const sent = yield* Deferred.make<void>();
      const answer = yield* Deferred.make<void>();
      let earlierTurnId = "";
      let turnStarts = 0;
      const { harness, thread, controller, nativeThreadId } = yield* openCodexHarness({
        scenario: "stopped-start-joins-earlier-turn",
        client: {
          onTurnStart: ({ turnId }) =>
            Effect.sync(() => {
              earlierTurnId ||= turnId;
            }),
          onRequest: (method, _params, _ctrl, fallback) =>
            method === "turn/start" && (turnStarts += 1) === 2
              ? Deferred.succeed(sent, undefined).pipe(
                  Effect.andThen(Deferred.await(answer)),
                  Effect.andThen(
                    Effect.suspend(() =>
                      Effect.succeed({
                        turn: {
                          id: earlierTurnId,
                          items: [],
                          itemsView: "notLoaded",
                          status: "inProgress",
                          error: null,
                          startedAt: null,
                          completedAt: null,
                          durationMs: null,
                        },
                      }),
                    ),
                  ),
                )
              : fallback(),
        },
      });
      yield* thread.startTurn("First");
      yield* TestClock.adjust("1 second");
      const starting = yield* thread
        .startTurn("Second")
        .pipe(Effect.forkChild({ startImmediately: true }));
      yield* Deferred.await(sent);
      yield* controller.completeTurn({
        threadId: nativeThreadId(),
        turnId: earlierTurnId,
        status: "completed",
      });
      yield* TestClock.adjust("1 second");
      const before = harness.eventsOf("provider_turn.updated").length;
      yield* Fiber.interrupt(starting);
      yield* Deferred.succeed(answer, undefined);
      yield* TestClock.adjust("1 second");
      assert.equal(harness.eventsOf("provider_turn.updated").length, before);
      assert.isFalse(
        yield* harness.session.hasPendingBackgroundWorkForThread!(thread.currentProviderThread()),
      );
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("keeps watching the resume that reads a subagent's model after giving up on it", () =>
    Effect.gen(function* () {
      const answer = yield* Deferred.make<void>();
      const renameSent = yield* Deferred.make<void>();
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: "subagent-model-resume",
        client: {
          onTurnStart: ({ threadId, turnId, controller }) =>
            controller
              .emitSubagentStarted({
                parentThreadId: threadId,
                parentTurnId: turnId,
                childThreadId: "slow-child",
                childTurnId: "slow-child-turn",
              })
              .pipe(
                Effect.andThen(controller.completeTurn({ threadId, turnId, status: "completed" })),
              ),
          onRequest: (method, params, _ctrl, fallback) => {
            const { threadId } = (params ?? {}) as { readonly threadId?: string };
            if (method === "thread/name/set" && (params as { name: string }).name === "New title") {
              return Deferred.succeed(renameSent, undefined).pipe(Effect.andThen(fallback()));
            }
            if (threadId !== "slow-child") return fallback();
            if (method === "thread/read") return Effect.succeed({ thread: { id: threadId } });
            return method === "thread/resume"
              ? Deferred.await(answer).pipe(Effect.andThen(fallback()))
              : fallback();
          },
        },
      });
      yield* thread.turn("Spawn a child.");
      yield* TestClock.adjust("10 seconds");
      assert.equal(
        controller.requests().filter(({ method }) => method === "thread/resume").length,
        1,
      );
      // Codex is still resuming, so a rename waits for it.
      const other = yield* harness.ensureThread({ threadId: ThreadId.make("thread-other") });
      yield* other.applyTitle("New title");
      assert.isFalse(yield* Deferred.isDone(renameSent));
      yield* Deferred.succeed(answer, undefined);
      yield* Deferred.await(renameSent);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("asks an overloaded app-server again before calling it silent", () =>
    Effect.gen(function* () {
      const sent = yield* Deferred.make<void>();
      const answer = yield* Deferred.make<void>();
      let probes = 0;
      const { thread } = yield* openCodexHarness({
        scenario: "overloaded-once",
        client: {
          onRequest: (method, _params, _ctrl, fallback) => {
            if (method === "thread/loaded/list" && (probes += 1) === 1) {
              return Effect.fail(codexRpcError(method, -32001, "Server overloaded; retry later."));
            }
            if (method !== "turn/start") return fallback();
            return Deferred.succeed(sent, undefined).pipe(
              Effect.andThen(Deferred.await(answer)),
              Effect.andThen(fallback()),
            );
          },
        },
      });
      const turn = yield* thread.turn("Hello").pipe(Effect.forkChild({ startImmediately: true }));
      yield* Deferred.await(sent);
      yield* TestClock.adjust("130 seconds");
      yield* Deferred.succeed(answer, undefined);
      assert.equal((yield* Fiber.join(turn)).terminal.status, "completed");
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("gives up each probe for an unanswered request before it sends the next", () =>
    Effect.gen(function* () {
      const slow = yield* makeSlowTurn;
      const answerSlow = slowFirstTurn(slow);
      let outstanding = 0;
      let most = 0;
      let probes = 0;
      const { thread, controller } = yield* openCodexHarness({
        scenario: "unanswered-probes",
        client: {
          onRequest: (method, params, ctrl, fallback) =>
            method === "thread/loaded/list"
              ? Effect.suspend(() => {
                  probes += 1;
                  most = Math.max(most, ++outstanding);
                  return Effect.never;
                }).pipe(Effect.ensuring(Effect.sync(() => outstanding--)))
              : answerSlow(method, params, ctrl, fallback),
        },
      });
      const starting = yield* thread
        .startTurn("Run a command.")
        .pipe(Effect.forkChild({ startImmediately: true }));
      yield* Deferred.await(slow.sent);
      yield* Fiber.interrupt(starting);
      yield* passBusyTime(controller, 240);
      const first = probes;
      yield* passBusyTime(controller, 240);
      assert.equal(most, 1);
      // One a minute: four in each four minutes.
      assert.deepEqual([first, probes - first], [4, 4]);
      yield* Deferred.succeed(slow.answer, undefined);
      yield* passBusyTime(controller, 60);
      const sentByThen = probes;
      yield* passBusyTime(controller, 600);
      assert.equal(probes, sentByThen);
      assert.equal(outstanding, 0);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("takes no later turn for a stopped run once its thread is unloaded", () =>
    Effect.gen(function* () {
      const slow = yield* makeSlowTurn;
      const answerSlow = slowFirstTurn(slow);
      const { harness, thread, controller, nativeThreadId } = yield* openCodexHarness({
        scenario: "stopped-start-unloaded",
        client: {
          onRequest: (method, params, ctrl, fallback) =>
            method === "turn/start"
              ? Deferred.succeed(slow.sent, undefined).pipe(
                  Effect.andThen(Deferred.await(slow.answer)),
                  Effect.andThen(
                    Effect.fail(
                      new CodexError.CodexAppServerProtocolParseError({
                        operation: "decode-response-payload",
                        method,
                      }),
                    ),
                  ),
                )
              : answerSlow(method, params, ctrl, fallback),
        },
      });
      const starting = yield* thread
        .startTurn("Run a command.")
        .pipe(Effect.forkChild({ startImmediately: true }));
      yield* Deferred.await(slow.sent);
      yield* Fiber.interrupt(starting);
      yield* Deferred.succeed(slow.answer, undefined);
      yield* TestClock.adjust("1 second");
      const threadId = nativeThreadId();
      yield* harness.session.unloadThread!({ providerThread: thread.currentProviderThread() });
      yield* controller.emitTurnStarted({ threadId, turnId: "later-turn" });
      yield* TestClock.adjust("1 second");
      assert.isEmpty(harness.eventsOf("provider_turn.updated"));
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  // Codex confirms T3's interrupt before the turn is over, and can add a prompt to it until then.
  it.effect.each([
    "gets its own turn while the ended one is reported",
    "joins the ended one, which is reported before the answer",
    "joins the ended one, which is never reported",
    "is stopped after it joined the ended one",
  ] as const)("a message sent after T3 ended a turn early: it %s", (how) =>
    Effect.gen(function* () {
      const answer = yield* Deferred.make<void>();
      const joined = yield* Deferred.make<void>();
      const own = how === "gets its own turn while the ended one is reported";
      const interrupts: Array<string> = [];
      let starts = 0;
      const { harness, thread } = yield* openCodexHarness({
        scenario: `ended-early-${how.replaceAll(/[ ,]+/g, "-")}`,
        client: {
          onRequest: (method, params, ctrl, fallback) => {
            const { threadId, turnId } = params as {
              readonly threadId: string;
              readonly turnId?: string;
            };
            if (method === "turn/interrupt") {
              interrupts.push(turnId!);
              return Effect.succeed({});
            }
            if (method !== "turn/start") return fallback();
            starts += 1;
            // Later messages are answered as usual.
            if (starts > 2) return fallback();
            const old = { threadId, turnId: "ended-turn" };
            const oldAnswer = Effect.succeed({
              turn: {
                id: old.turnId,
                items: [],
                itemsView: "notLoaded",
                status: "inProgress",
                error: null,
                startedAt: null,
                completedAt: null,
                durationMs: null,
              },
            });
            if (starts === 1) return Deferred.await(answer).pipe(Effect.andThen(oldAnswer));
            if (how === "is stopped after it joined the ended one") {
              return Deferred.await(joined).pipe(Effect.andThen(oldAnswer));
            }
            if (how === "joins the ended one, which is never reported") return oldAnswer;
            return ctrl
              .emitTurnStarted(old)
              .pipe(
                Effect.andThen(ctrl.completeTurn({ ...old, status: "interrupted" })),
                Effect.andThen(own ? fallback() : oldAnswer),
              );
          },
        },
      });
      const starting = yield* thread
        .startTurn("Run a command.")
        .pipe(Effect.forkChild({ startImmediately: true }));
      yield* TestClock.adjust("1 second");
      yield* harness.session.unloadThread!({ providerThread: thread.currentProviderThread() });
      yield* Deferred.succeed(answer, undefined);
      yield* TestClock.adjust("10 seconds");
      yield* Fiber.join(starting);
      const terminals = () => harness.eventsOf("turn.terminal").map(({ status }) => status);
      assert.deepEqual(terminals(), ["interrupted"]);
      if (own) {
        assert.equal((yield* thread.turn("Go on.")).terminal.status, "completed");
        assert.lengthOf(terminals(), 2);
        return;
      }
      const next = yield* thread
        .startTurn("Go on.")
        .pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
      yield* TestClock.adjust("1 second");
      if (how === "is stopped after it joined the ended one") {
        yield* Fiber.interrupt(next);
        yield* Deferred.succeed(joined, undefined);
        yield* TestClock.adjust("1 second");
      } else {
        const failure = yield* Fiber.join(next);
        assert.equal(
          Exit.isFailure(failure) ? makeProviderFailure({ cause: failure.cause }).message : "",
          "Codex added this to a turn that was already being stopped. Try again.",
        );
      }
      assert.notInclude(interrupts, "ended-turn");
      // Nothing is left for a later message to wait for.
      assert.equal((yield* thread.turn("Again.")).terminal.status, "completed");
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each(["during the offer", "during config/read", "during thread/goal/get"] as const)(
    "sends no message whose thread is unloaded %s",
    (when) =>
      Effect.gen(function* () {
        const reading = yield* Deferred.make<void>();
        const read = yield* Deferred.make<void>();
        let hanging = false;
        let offers = 0;
        const { harness, thread, controller } = yield* openCodexHarness({
          scenario: `unloaded-${when.replaceAll(/[ /]/g, "-")}`,
          client: {
            onRequest: (method, params, _ctrl, fallback) => {
              const { threadId } = params as { readonly threadId: string };
              if (method === "thread/goal/set") {
                return Effect.succeed({ goal: codexGoal(threadId, "paused") });
              }
              return hanging && when.endsWith(method)
                ? Deferred.succeed(reading, undefined).pipe(
                    Effect.andThen(Deferred.await(read)),
                    Effect.andThen(fallback()),
                  )
                : fallback();
            },
          },
        });
        const unload = harness.session.unloadThread!({
          providerThread: thread.currentProviderThread(),
        }).pipe(Effect.orDie);
        hanging = when !== "during the offer";
        const starting = yield* thread
          .startTurn(when === "during thread/goal/get" ? "/goal ship it" : "Run a command.", {
            onPromptOffer: Effect.suspend(() => {
              offers += 1;
              return when === "during the offer" ? unload : Effect.void;
            }),
          })
          .pipe(Effect.flip, Effect.forkChild({ startImmediately: true }));
        if (hanging) {
          yield* Deferred.await(reading);
          yield* unload;
          yield* Deferred.succeed(read, undefined);
        }
        const failure = yield* Fiber.join(starting);
        assert.equal(
          makeProviderFailure({ cause: failure }).message,
          "T3 unloaded this thread before this turn started. Try again.",
        );
        // The agent got nothing, so history staged for the message is sent with the next one.
        assert.isTrue(
          Predicate.hasProperty(failure, "cause") &&
            Predicate.hasProperty(failure.cause, "refusedBeforePrompt") &&
            failure.cause.refusedBeforePrompt,
        );
        assert.equal(offers, hanging ? 0 : 1);
        const sent = controller.requests().map(({ method }) => method);
        assert.notInclude(sent, "turn/start");
        assert.notInclude(sent, "turn/interrupt");
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("sends no compaction whose thread is unloaded while it waits", () =>
    Effect.gen(function* () {
      const sent = yield* Deferred.make<void>();
      const answer = yield* Deferred.make<void>();
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: "unloaded-before-compaction",
        client: {
          onRequest: (method, _params, _ctrl, fallback) =>
            method === "turn/start"
              ? Deferred.succeed(sent, undefined).pipe(
                  Effect.andThen(Deferred.await(answer)),
                  Effect.andThen(fallback()),
                )
              : fallback(),
        },
      });
      const starting = yield* thread
        .startTurn("Run a command.")
        .pipe(Effect.forkChild({ startImmediately: true }));
      yield* Deferred.await(sent);
      yield* Fiber.interrupt(starting);
      const compacting = yield* thread
        .compact()
        .pipe(Effect.flip, Effect.forkChild({ startImmediately: true }));
      yield* TestClock.adjust("1 second");
      yield* harness.session.unloadThread!({ providerThread: thread.currentProviderThread() }).pipe(
        Effect.forkChild({ startImmediately: true }),
      );
      yield* Deferred.succeed(answer, undefined);
      yield* TestClock.adjust("10 seconds");
      assert.equal(
        makeProviderFailure({ cause: yield* Fiber.join(compacting) }).message,
        "T3 unloaded this thread before Codex compacted it. Compact it again.",
      );
      assert.isFalse(controller.requests().some(({ method }) => method === "thread/compact/start"));
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each([false, true])(
    "retries a turn that failed on capacity unless its thread was unloaded meanwhile: %s",
    (unloaded) =>
      Effect.gen(function* () {
        let starts = 0;
        const { harness, thread } = yield* openCodexHarness({
          scenario: `unloaded-before-retry-${unloaded}`,
          client: {
            onTurnStart: ({ threadId, turnId, controller }) =>
              (starts += 1) === 1
                ? controller.completeTurn({
                    threadId,
                    turnId,
                    status: "failed",
                    error: {
                      message: "Selected model is at capacity.",
                      codexErrorInfo: "serverOverloaded",
                    },
                  })
                : controller.completeTurn({ threadId, turnId, status: "completed" }),
          },
        });
        const turn = yield* thread.startTurn("Run a command.");
        yield* harness.awaitEventOf(
          "turn_item.updated",
          (e) => e.turnItem.type === "error" && e.turnItem.status === "running",
        );
        if (unloaded) {
          yield* harness.session.unloadThread!({ providerThread: thread.currentProviderThread() });
        }
        yield* TestClock.adjust("10 seconds");
        assert.equal((yield* turn.awaitTerminal()).status, unloaded ? "failed" : "completed");
        assert.equal(starts, unloaded ? 1 : 2);
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each(["closes", "is unloaded", "waits too long"] as const)(
    "reports history as unsent when its thread's queue %s first",
    (how) =>
      Effect.gen(function* () {
        const busyThread = makeBusyThread();
        const sent = yield* Deferred.make<void>();
        const answer = yield* Deferred.make<void>();
        const session = yield* Scope.make();
        const { harness, thread, controller } = yield* openCodexHarness({
          scenario: `unsent-history-${how.replaceAll(" ", "-")}`,
          client: {
            onTurnStart: busyThread.onTurnStart,
            onRequest: (method, _params, _ctrl, fallback) =>
              method === "thread/resume"
                ? Deferred.succeed(sent, undefined).pipe(
                    Effect.andThen(Deferred.await(answer)),
                    Effect.andThen(fallback()),
                  )
                : fallback(),
          },
        }).pipe(Scope.provide(session));
        yield* busyThread.start(harness);
        const resuming = yield* thread.resume().pipe(Effect.forkChild({ startImmediately: true }));
        yield* Deferred.await(sent);
        yield* Fiber.interrupt(resuming);
        const injecting = yield* harness.session.injectHistory!({
          providerThread: thread.currentProviderThread(),
          context: "Historical conversation",
          messages: [],
        }).pipe(Effect.flip, Effect.forkChild({ startImmediately: true }));
        yield* TestClock.adjust("1 second");
        if (how === "closes") yield* Scope.close(session, Exit.void);
        else if (how === "waits too long") yield* passBusyTime(controller, 660);
        else {
          yield* harness.session.unloadThread!({
            providerThread: thread.currentProviderThread(),
          }).pipe(Effect.forkChild({ startImmediately: true }));
          yield* Deferred.succeed(answer, undefined);
          yield* TestClock.adjust("10 seconds");
        }
        const failure = yield* Fiber.join(injecting);
        assert.isTrue(
          Predicate.hasProperty(failure, "cause") &&
            Predicate.isTagged(failure.cause, "CodexRequestNotSentError"),
        );
        assert.match(
          makeProviderFailure({ cause: failure }).message,
          how === "is unloaded"
            ? /^T3 unloaded this thread before this turn started\. Try again\.$/
            : /^Codex did not start this turn\. Codex app-server .+ Try again\.$/,
        );
        assert.isFalse(
          controller.requests().some(({ method }) => method === "thread/inject_items"),
        );
        if (how !== "closes") yield* Scope.close(session, Exit.void);
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("sends no tool call that waited behind a resume when the session closes", () =>
    Effect.gen(function* () {
      const sent = yield* Deferred.make<void>();
      const session = yield* Scope.make();
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: "closed-before-tool-call",
        client: {
          onRequest: (method, _params, _ctrl, fallback) =>
            method === "thread/resume"
              ? Deferred.succeed(sent, undefined).pipe(Effect.andThen(Effect.never))
              : fallback(),
        },
      }).pipe(Scope.provide(session));
      yield* thread.resume().pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
      yield* Deferred.await(sent);
      const calling = yield* harness.session
        .mcpApps!.callTool({
          providerThread: thread.currentProviderThread(),
          server: "docs",
          tool: "search",
          arguments: {},
        })
        .pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
      yield* TestClock.adjust("1 second");
      yield* Scope.close(session, Exit.void);
      assert.isTrue(Exit.isFailure(yield* Fiber.join(calling)));
      assert.isFalse(controller.requests().some(({ method }) => method === "mcpServer/tool/call"));
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each(["is overloaded", "was retired", "session has closed"] as const)(
    "reports history as unsent when the app-server %s",
    (how) =>
      Effect.gen(function* () {
        const session = yield* Scope.make();
        const { harness, thread, controller } = yield* openCodexHarness({
          scenario: `refused-history-${how.replaceAll(" ", "-")}`,
          client: {
            onRequest: (method, _params, _ctrl, fallback) =>
              method === "thread/inject_items"
                ? Effect.fail(codexRpcError(method, -32001, "Server overloaded; retry later."))
                : how === "was retired" &&
                    (method === "thread/loaded/list" || method === "thread/resume")
                  ? Effect.never
                  : fallback(),
          },
        }).pipe(Scope.provide(session));
        if (how === "was retired") {
          yield* thread.resume().pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
          yield* TestClock.adjust("5 minutes");
          assert.isTrue(Exit.isFailure(yield* harness.awaitStreamExit()));
        }
        if (how === "session has closed") yield* Scope.close(session, Exit.void);
        let sending = false;
        const failure = yield* harness.session.injectHistory!({
          providerThread: thread.currentProviderThread(),
          context: "Historical conversation",
          messages: [],
          onSend: () => {
            sending = true;
          },
        }).pipe(Effect.flip);
        assert.isTrue(
          Predicate.hasProperty(failure, "cause") &&
            Predicate.isTagged(failure.cause, "CodexRequestNotSentError"),
        );
        assert.equal(sending, how === "is overloaded");
        assert.equal(
          makeProviderFailure({ cause: failure }).message,
          how === "is overloaded"
            ? "Codex did not start this turn, because it was overloaded. Try again."
            : "Codex did not start this turn. Codex app-server was retired and accepts no new work. Try again.",
        );
        assert.equal(
          controller.requests().some(({ method }) => method === "thread/inject_items"),
          how === "is overloaded",
        );
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each(["closes", "crashes"] as const)(
    "lets a resume be tried again when the session %s during its config read",
    (how) =>
      Effect.gen(function* () {
        const reading = yield* Deferred.make<void>();
        const failed = yield* Deferred.make<never, CodexError.CodexAppServerError>();
        let hold = false;
        const session = yield* Scope.make();
        const { harness, thread, controller } = yield* openCodexHarness({
          scenario: `config-read-${how}`,
          client: {
            onRequest: (method, _params, _ctrl, fallback) =>
              hold && method === "config/read"
                ? Deferred.succeed(reading, undefined).pipe(Effect.andThen(Deferred.await(failed)))
                : fallback(),
          },
        }).pipe(Scope.provide(session));
        hold = true;
        const resuming = yield* harness.session
          .resumeThread({ providerThread: thread.currentProviderThread() })
          .pipe(Effect.flip, Effect.forkChild({ startImmediately: true }));
        yield* Deferred.await(reading);
        if (how === "closes") yield* Scope.close(session, Exit.void);
        else {
          const exited = new CodexError.CodexAppServerProcessExitedError({ code: 17, pid: 52 });
          yield* controller.crash(exited);
          yield* Deferred.fail(failed, exited);
        }
        const failure = yield* Fiber.join(resuming);
        assert.isTrue(
          Predicate.hasProperty(failure, "cause") &&
            Predicate.isTagged(failure.cause, "CodexAppServerRetiredError"),
        );
        assert.isFalse(controller.requests().some(({ method }) => method === "thread/resume"));
        if (how !== "closes") yield* Scope.close(session, Exit.void);
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each([
    { what: "a message", how: "closes", during: "config/read" },
    { what: "a message", how: "crashes", during: "config/read" },
    { what: "a message", how: "closes", during: "thread/unsubscribe" },
    { what: "a message", how: "crashes", during: "thread/unsubscribe" },
    { what: "a message", how: "crashes", during: "thread/resume" },
    { what: "a message", how: "disconnects", during: "thread/resume" },
    { what: "a message", how: "crashes", during: "thread/unarchive" },
    { what: "a wake", how: "closes", during: "thread/goal/get" },
    { what: "a wake", how: "crashes", during: "thread/goal/get" },
    { what: "a continued run", how: "closes", during: "config/read" },
    { what: "a continued run", how: "crashes", during: "config/read" },
    { what: "/goal pause", how: "closes", during: "thread/goal/get" },
    { what: "/goal pause", how: "crashes", during: "thread/goal/get" },
  ] as const)(
    "says the turn did not start when the session $how during the $during before $what",
    ({ what, how, during }) =>
      Effect.gen(function* () {
        const reached = yield* Deferred.make<void>();
        const failed = yield* Deferred.make<never, CodexError.CodexAppServerError>();
        let hold = false;
        let offers = 0;
        const session = yield* Scope.make();
        const { harness, thread, controller } = yield* openCodexHarness({
          scenario: `${what}-${how}-${during}`.replaceAll(/\W+/gu, "-"),
          // Changing it makes the next turn start reload the thread.
          backgroundCompaction: Effect.sync(
            () =>
              hold && ["thread/unsubscribe", "thread/resume", "thread/unarchive"].includes(during),
          ),
          client: {
            onRequest: (method, _params, _ctrl, fallback) =>
              hold && method === during
                ? Deferred.succeed(reached, undefined).pipe(Effect.andThen(Deferred.await(failed)))
                : hold && method === "thread/resume"
                  ? Effect.fail(codexRpcError(method, -32600, "session x is archived"))
                  : fallback(),
          },
        }).pipe(Scope.provide(session));
        const first = yield* thread.turn("First");
        const started = controller
          .requests()
          .filter(({ method }) => method === "turn/start").length;
        hold = true;
        const input: ProviderAdapter.ProviderAdapterTurnInput = {
          ...first.turn.input,
          message: {
            ...first.turn.input.message,
            messageId: MessageId.make("message-second"),
            text: what === "/goal pause" ? what : "Hello",
          },
          runId: RunId.make("run-second"),
          attemptId: RunAttemptId.make("attempt-second"),
          rootNodeId: NodeId.make("node-second"),
          runOrdinal: 2,
          providerTurnOrdinal: 2,
          providerThread: {
            ...thread.currentProviderThread(),
            ...(what === "a wake"
              ? {
                  goal: {
                    objective: "Ship it",
                    status: "paused" as const,
                    tokensUsed: 10,
                    tokenBudget: null,
                    timeUsedSeconds: 3,
                    resumeOnWake: true as const,
                  },
                }
              : {}),
          },
          onPromptOffer: Effect.sync(() => void (offers += 1)),
        };
        const { message, ...turnInput } = input;
        const starting = yield* (
          what === "a continued run"
            ? harness.session.resumeTurn!({ ...turnInput, messageId: message.messageId })
            : harness.session.startTurn(input)
        ).pipe(Effect.flip, Effect.forkChild({ startImmediately: true }));
        yield* Deferred.await(reached);
        if (how === "closes") yield* Scope.close(session, Exit.void);
        else {
          const ended =
            how === "crashes"
              ? new CodexError.CodexAppServerProcessExitedError({ code: 17, pid: 52 })
              : new CodexError.CodexAppServerInputStreamEndedError({});
          yield* controller.crash(ended);
          yield* Deferred.fail(failed, ended);
        }
        const failure = makeProviderFailure({ cause: yield* Fiber.join(starting) });
        if (how === "crashes") {
          assert.equal(failure.message, NOT_STARTED_AFTER_EXIT);
          assert.equal(failure.code, "process_exited");
        } else {
          assert.match(
            failure.message,
            /^Codex did not start this turn\. Codex app-server .+ Try again\.$/,
          );
        }
        assert.equal(offers, 0);
        assert.lengthOf(
          controller.requests().filter(({ method }) => method === "turn/start"),
          started,
        );
        if (how === "crashes") yield* Scope.close(session, Exit.void);
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each([
    { text: "/compact", how: "closes" },
    { text: "/goal pause", how: "closes" },
    { text: "Hello", how: "crashes" },
    { text: "/compact", how: "crashes" },
    { text: "/goal pause", how: "crashes" },
    { text: "history", how: "crashes" },
    { text: "Hello", how: "gets unreadable output" },
  ] as const)(
    "says the turn did not start when the session $how before a waiting $text",
    ({ text, how }) =>
      Effect.gen(function* () {
        const sent = yield* Deferred.make<void>();
        const failed = yield* Deferred.make<never, CodexError.CodexAppServerError>();
        const session = yield* Scope.make();
        const { harness, thread, controller } = yield* openCodexHarness({
          scenario: `${how}-before-${text}`.replace(/\W+/gu, "-"),
          client: {
            onRequest: (method, _params, _ctrl, fallback) =>
              method === "thread/resume"
                ? Deferred.succeed(sent, undefined).pipe(Effect.andThen(Deferred.await(failed)))
                : fallback(),
          },
        }).pipe(Scope.provide(session));
        const resuming = yield* harness.session
          .resumeThread({ providerThread: thread.currentProviderThread() })
          .pipe(Effect.forkChild({ startImmediately: true }));
        yield* Deferred.await(sent);
        yield* Fiber.interrupt(resuming);
        const waiting = yield* Effect.asVoid<unknown, ProviderAdapter.ProviderAdapterError, never>(
          text === "/compact"
            ? thread.compact()
            : text === "history"
              ? harness.session.injectHistory!({
                  providerThread: thread.currentProviderThread(),
                  context: "Historical conversation",
                  messages: [],
                })
              : thread.startTurn(text),
        ).pipe(Effect.flip, Effect.forkChild({ startImmediately: true }));
        yield* TestClock.adjust("1 second");
        if (how !== "closes") {
          const ended =
            how === "crashes"
              ? new CodexError.CodexAppServerProcessExitedError({ code: 17, pid: 52 })
              : new CodexError.CodexAppServerProtocolParseError({
                  operation: "decode-wire-message",
                });
          yield* controller.crash(ended);
          yield* Deferred.fail(failed, ended);
        } else yield* Scope.close(session, Exit.void);
        const failure = makeProviderFailure({ cause: yield* Fiber.join(waiting) });
        assert.equal(
          failure.message,
          {
            closes:
              "Codex did not start this turn. Codex app-server closed before it answered. Try again.",
            crashes: NOT_STARTED_AFTER_EXIT,
            "gets unreadable output":
              "Codex did not start this turn. Codex app-server stopped. Try again.",
          }[how],
        );
        assert.equal(failure.code, how === "crashes" ? "process_exited" : null);
        if (how !== "closes") yield* Scope.close(session, Exit.void);
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each([
    { text: "Hello", how: "closes" },
    { text: "Hello", how: "crashes" },
    { text: "/compact", how: "closes" },
    { text: "/compact", how: "crashes" },
  ] as const)("ends the wait of $text for a stopped turn when the session $how", ({ text, how }) =>
    Effect.gen(function* () {
      const session = yield* Scope.make();
      const { thread, controller } = yield* stopTurnThatNeverEnds(
        `orphan-${how}-${text.replace("/", "")}`,
        () => Effect.succeed({}),
      ).pipe(Scope.provide(session));
      const sends = () =>
        controller
          .requests()
          .filter(({ method }) => method === "turn/start" || method === "thread/compact/start")
          .length;
      const before = sends();
      const waiting = yield* Effect.asVoid(
        text === "/compact" ? thread.compact() : thread.startTurn(text),
      ).pipe(Effect.flip, Effect.forkChild({ startImmediately: true }));
      yield* TestClock.adjust("1 second");
      assert.isUndefined(waiting.pollUnsafe());
      yield* how === "closes"
        ? Scope.close(session, Exit.void)
        : controller.crash(new CodexError.CodexAppServerProcessExitedError({ code: 17, pid: 52 }));
      yield* TestClock.adjust("1 second");
      assert.isDefined(waiting.pollUnsafe());
      assert.equal(
        makeProviderFailure({ cause: yield* Fiber.join(waiting) }).message,
        how === "crashes"
          ? NOT_STARTED_AFTER_EXIT
          : "Codex did not start this turn. Codex app-server closed before it answered. Try again.",
      );
      assert.equal(sends(), before);
      if (how === "crashes") yield* Scope.close(session, Exit.void);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("fails a message when the session closes before the exit status is known", () =>
    Effect.gen(function* () {
      const session = yield* Scope.make();
      const { thread, controller } = yield* openCodexHarness({
        scenario: "closed-before-exit-status",
      }).pipe(Scope.provide(session));
      yield* controller.endOutput;
      const starting = yield* thread
        .startTurn("Hello")
        .pipe(Effect.flip, Effect.forkChild({ startImmediately: true }));
      yield* Scope.close(session, Exit.void);
      yield* TestClock.adjust("1 second");
      assert.isDefined(starting.pollUnsafe());
      assert.match(
        makeProviderFailure({ cause: yield* Fiber.join(starting) }).message,
        /^Codex did not start this turn\. .+ Try again\.$/,
      );
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each([
    { what: "Hello", refused: "turn/start" },
    { what: "a continued run", refused: "turn/start" },
    { what: "/goal Ship it", refused: "turn/start" },
    { what: "/goal resume", refused: "turn/start" },
    { what: "/compact", refused: "thread/compact/start" },
    { what: "/goal pause", refused: "thread/goal/set" },
    { what: "/goal clear", refused: "thread/goal/clear" },
  ])(
    "says the turn did not start when Codex is too overloaded to take $what",
    ({ what, refused }) =>
      Effect.gen(function* () {
        let overloaded = false;
        const goalOf = (params: unknown) => ({
          goal: codexGoal((params as { readonly threadId: string }).threadId, "paused"),
        });
        const { harness, thread, controller } = yield* openCodexHarness({
          scenario: `overloaded-${what}-${refused}`.replace(/\W+/gu, "-"),
          client: {
            onTurnStart: ({ threadId, turnId, controller }) =>
              controller.completeTurn({ threadId, turnId, status: "completed" }),
            onRequest: (method, params, _ctrl, fallback) =>
              overloaded && method === refused
                ? Effect.fail(codexRpcError(method, -32001, "Server overloaded; retry later."))
                : method === "thread/goal/get" || method === "thread/goal/set"
                  ? Effect.succeed(goalOf(params))
                  : fallback(),
          },
        });
        const { message, ...first } = (yield* thread.turn("First")).turn.input;
        overloaded = true;
        const failure = yield* Effect.asVoid<unknown, ProviderAdapter.ProviderAdapterError, never>(
          what === "/compact"
            ? thread.compact()
            : what === "a continued run"
              ? harness.session.resumeTurn!({ ...first, messageId: message.messageId })
              : thread.startTurn(what),
        ).pipe(Effect.flip);
        assert.isTrue(
          Predicate.hasProperty(failure, "cause") &&
            Predicate.isTagged(failure.cause, "CodexRequestNotSentError"),
        );
        assert.equal(
          makeProviderFailure({ cause: failure }).message,
          "Codex did not start this turn, because it was overloaded. Try again.",
        );
        // The goal is set before its first turn starts.
        assert.equal(
          controller.requests().filter(({ method }) => method === "thread/goal/set").length,
          what === "/goal Ship it" || what === "/goal pause" ? 1 : 0,
        );
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("sends no compaction when the app-server ends as its last wait does", () =>
    Effect.gen(function* () {
      const interrupted = yield* Deferred.make<void>();
      const { thread, controller, nativeThreadId } = yield* openCodexHarness({
        scenario: "ended-as-compaction-wait-ends",
        client: {
          onRequest: (method, params, ctrl, fallback) => {
            if (method === "turn/start") {
              return Effect.fail(
                new CodexError.CodexAppServerProtocolParseError({
                  operation: "decode-response-payload",
                  method,
                }),
              );
            }
            if (method !== "turn/interrupt") return fallback();
            const turn = params as { readonly threadId: string; readonly turnId: string };
            return Deferred.succeed(interrupted, undefined).pipe(
              Effect.andThen(ctrl.schedule(ctrl.completeTurn({ ...turn, status: "interrupted" }))),
              Effect.as({}),
            );
          },
        },
      });
      // Codex may run the turn of a start whose answer T3 cannot read.
      assert.isTrue(Exit.isFailure(yield* thread.startTurn("Hello").pipe(Effect.exit)));
      const compacting = yield* thread
        .compact()
        .pipe(Effect.flip, Effect.forkChild({ startImmediately: true }));
      yield* TestClock.adjust("1 second");
      yield* controller.emitTurnStarted({ threadId: nativeThreadId(), turnId: "lost-turn" });
      yield* Deferred.await(interrupted);
      yield* TestClock.adjust("500 millis");
      assert.isUndefined(compacting.pollUnsafe());
      yield* controller.crash(
        new CodexError.CodexAppServerProcessExitedError({ code: 17, pid: 52 }),
      );
      yield* TestClock.adjust("1 second");
      assert.equal(
        makeProviderFailure({ cause: yield* Fiber.join(compacting) }).message,
        NOT_STARTED_AFTER_EXIT,
      );
      assert.isFalse(controller.requests().some(({ method }) => method === "thread/compact/start"));
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each([
    { what: "steer", during: "a capacity retry", how: "closes" },
    { what: "steer", during: "a capacity retry", how: "crashes" },
    { what: "steer", during: "a goal between turns", how: "closes" },
    { what: "steer", during: "a goal between turns", how: "crashes" },
    { what: "Stop", during: "a turn Codex has not started", how: "closes" },
    { what: "Stop", during: "a turn Codex has not started", how: "crashes" },
  ] as const)("ends the wait of a $what during $during when the session $how", (test) =>
    Effect.gen(function* () {
      const { what, during, how } = test;
      const session = yield* Scope.make();
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: `${what}-${during}-${how}`.replace(/\W+/gu, "-"),
        client: {
          onTurnStart: ({ threadId, turnId, controller }) =>
            during === "a capacity retry"
              ? controller.completeTurn({
                  threadId,
                  turnId,
                  status: "failed",
                  error: {
                    message: "Selected model is at capacity.",
                    codexErrorInfo: "serverOverloaded",
                  },
                })
              : controller
                  .emitGoalUpdated({ threadId, turnId, status: "active", tokensUsed: 10 })
                  .pipe(
                    Effect.andThen(
                      controller.completeTurn({ threadId, turnId, status: "completed" }),
                    ),
                    Effect.andThen(
                      controller.emitGoalUpdated({ threadId, status: "active", tokensUsed: 11 }),
                    ),
                  ),
          onRequest: (method, _params, _ctrl, fallback) =>
            method === "turn/start" && what === "Stop"
              ? Effect.succeed({
                  turn: {
                    id: "queued-turn",
                    items: [],
                    itemsView: "notLoaded",
                    status: "inProgress",
                    error: null,
                    startedAt: null,
                    completedAt: null,
                    durationMs: null,
                  },
                })
              : fallback(),
        },
      }).pipe(Scope.provide(session));
      const turn = yield* thread.startTurn("Work.");
      if (during === "a capacity retry") {
        yield* harness.awaitEventOf(
          "turn_item.updated",
          (event) => event.turnItem.type === "error" && event.turnItem.status === "running",
        );
      } else if (during === "a goal between turns") {
        yield* harness.awaitEventOf(
          "provider_thread.updated",
          (event) => event.providerThread.goal?.tokensUsed === 11,
        );
      }
      const waiting = yield* (
        what === "Stop"
          ? turn.interrupt().pipe(Effect.asVoid, Effect.exit)
          : turn.steer("Hurry up.").pipe(Effect.asVoid, Effect.exit)
      ).pipe(Effect.forkChild({ startImmediately: true }));
      yield* TestClock.adjust("100 millis");
      assert.isUndefined(waiting.pollUnsafe());
      yield* how === "closes"
        ? Scope.close(session, Exit.void)
        : controller.crash(new CodexError.CodexAppServerProcessExitedError({ code: 17, pid: 52 }));
      yield* TestClock.adjust("500 millis");
      assert.isDefined(waiting.pollUnsafe());
      assert.isTrue(Exit.isFailure(yield* Fiber.join(waiting)));
      if (how === "crashes") yield* Scope.close(session, Exit.void);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each([
    { what: "Stop", how: "closes" },
    { what: "Stop", how: "crashes" },
    { what: "unload after Stop", how: "closes" },
    { what: "unload after Stop", how: "crashes" },
  ] as const)("ends a $what during a retry's turn/start when the session $how", ({ what, how }) =>
    Effect.gen(function* () {
      let starts = 0;
      const retried = yield* Deferred.make<void>();
      const session = yield* Scope.make();
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: `${what}-in-retry-${how}`.replaceAll(" ", "-"),
        client: {
          onTurnStart: ({ threadId, turnId, controller }) =>
            controller.completeTurn({
              threadId,
              turnId,
              status: "failed",
              error: {
                message: "Selected model is at capacity.",
                codexErrorInfo: "serverOverloaded",
              },
            }),
          onRequest: (method, _params, _ctrl, fallback) =>
            method === "turn/start" && (starts += 1) === 2
              ? Deferred.succeed(retried, undefined).pipe(Effect.andThen(Effect.never))
              : fallback(),
        },
      }).pipe(Scope.provide(session));
      const turn = yield* thread.startTurn("Work.");
      yield* harness.awaitEventOf(
        "turn_item.updated",
        (event) => event.turnItem.type === "error" && event.turnItem.status === "running",
      );
      yield* TestClock.adjust("5 seconds");
      yield* Deferred.await(retried);
      const stopping = yield* turn
        .interrupt()
        .pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
      const unloading =
        what === "Stop"
          ? undefined
          : yield* harness.session.unloadThread!({
              providerThread: thread.currentProviderThread(),
            }).pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
      if (what === "Stop") {
        yield* TestClock.adjust("100 millis");
        assert.isUndefined(stopping.pollUnsafe());
      }
      yield* how === "closes"
        ? Scope.close(session, Exit.void)
        : controller.crash(new CodexError.CodexAppServerProcessExitedError({ code: 17, pid: 52 }));
      yield* TestClock.adjust("500 millis");
      assert.isDefined((unloading ?? stopping).pollUnsafe());
      // The retry never started a turn, so there is nothing left to stop.
      if (how === "crashes") {
        assert.isTrue(Exit.isSuccess(yield* Fiber.join(stopping)));
        yield* Scope.close(session, Exit.void);
      }
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("lets a resume that was never sent be tried again after the session closes", () =>
    Effect.gen(function* () {
      const sent = yield* Deferred.make<void>();
      const session = yield* Scope.make();
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: "closed-before-resuming",
        client: {
          onRequest: (method, _params, _ctrl, fallback) =>
            method === "thread/inject_items"
              ? Deferred.succeed(sent, undefined).pipe(Effect.andThen(Effect.never))
              : fallback(),
        },
      }).pipe(Scope.provide(session));
      const providerThread = thread.currentProviderThread();
      const injecting = yield* harness.session.injectHistory!({
        providerThread,
        context: "History",
        messages: [],
      }).pipe(Effect.forkChild({ startImmediately: true }));
      yield* Deferred.await(sent);
      yield* Fiber.interrupt(injecting);
      const resuming = yield* harness.session
        .resumeThread({ providerThread })
        .pipe(Effect.flip, Effect.forkChild({ startImmediately: true }));
      yield* TestClock.adjust("1 second");
      yield* Scope.close(session, Exit.void);
      const failure = yield* Fiber.join(resuming);
      assert.isTrue(
        Predicate.hasProperty(failure, "cause") &&
          Predicate.isTagged(failure.cause, "CodexAppServerRetiredError"),
      );
      assert.isFalse(controller.requests().some(({ method }) => method === "thread/resume"));
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  // Its caller was not cancelled, so it must see a failure.
  it.effect("fails a resume still waiting when the session closes", () =>
    Effect.gen(function* () {
      const sent = yield* Deferred.make<void>();
      const session = yield* Scope.make();
      const { harness, thread } = yield* openCodexHarness({
        scenario: "closed-while-resuming",
        client: {
          onRequest: (method, _params, _ctrl, fallback) =>
            method === "thread/resume"
              ? Deferred.succeed(sent, undefined).pipe(Effect.andThen(Effect.never))
              : fallback(),
        },
      }).pipe(Scope.provide(session));
      const resuming = yield* harness.session
        .resumeThread({ providerThread: thread.currentProviderThread() })
        .pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
      yield* Deferred.await(sent);
      yield* Scope.close(session, Exit.void);
      const exit = yield* Fiber.join(resuming);
      // Codex may have loaded the thread, so this must not read as a resume that failed.
      const failure = Exit.isFailure(exit) ? Cause.squash(exit.cause) : undefined;
      assert.isTrue(
        Predicate.hasProperty(failure, "cause") &&
          Predicate.isTagged(failure.cause, "CodexAppServerClosedError"),
      );
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("ends a turn Codex announced but whose turn/start it never answers", () =>
    Effect.gen(function* () {
      const announced = yield* Deferred.make<void>();
      const { thread, controller } = yield* openCodexHarness({
        scenario: "announced-then-stopped",
        client: {
          onRequest: (method, params, ctrl, fallback) =>
            method === "turn/start"
              ? ctrl
                  .emitTurnStarted({
                    threadId: (params as { readonly threadId: string }).threadId,
                    turnId: "announced-turn",
                  })
                  .pipe(
                    Effect.andThen(Deferred.succeed(announced, undefined)),
                    Effect.andThen(Effect.never),
                  )
              : fallback(),
        },
      });
      const starting = yield* thread
        .startTurn("Run a command.")
        .pipe(Effect.forkChild({ startImmediately: true }));
      yield* Deferred.await(announced);
      yield* TestClock.adjust("1 second");
      yield* Fiber.interrupt(starting);
      yield* TestClock.adjust("1 second");
      assert.deepEqual(
        controller
          .requests()
          .filter(({ method }) => method === "turn/interrupt")
          .map(({ params }) => (params as { readonly turnId: string }).turnId),
        ["announced-turn"],
      );
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("does not restart the app-server under another thread's listening dev server", () =>
    Effect.gen(function* () {
      const slow = yield* makeSlowTurn;
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: "dev-server-past-limit",
        hasAgentServerForThreads: (threadIds) =>
          Effect.succeed(threadIds.has(ThreadId.make("thread-server"))),
        client: { onRequest: slowFirstTurn(slow) },
      });
      yield* harness.ensureThread({ threadId: ThreadId.make("thread-server") });
      const starting = yield* thread
        .startTurn("Run a command.")
        .pipe(Effect.forkChild({ startImmediately: true }));
      yield* Deferred.await(slow.sent);
      yield* Fiber.interrupt(starting);
      yield* passBusyTime(controller, 660);
      yield* harness.ensureThread({ threadId: ThreadId.make("thread-still-served") });
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("ends the wait for a stopped turn/start when the session closes at once", () =>
    Effect.gen(function* () {
      const slow = yield* makeSlowTurn;
      const session = yield* Scope.make();
      const { harness, thread } = yield* openCodexHarness({
        scenario: "closed-right-after-stop",
        client: { onRequest: slowFirstTurn(slow) },
      }).pipe(Scope.provide(session));
      const starting = yield* thread
        .startTurn("Run a command.")
        .pipe(Effect.forkChild({ startImmediately: true }));
      yield* Deferred.await(slow.sent);
      yield* Fiber.interrupt(starting);
      const queued = yield* harness.session
        .resumeThread({ providerThread: thread.currentProviderThread() })
        .pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
      yield* Scope.close(session, Exit.void);
      const exit = yield* Fiber.join(queued);
      assert.include(
        Exit.isFailure(exit) ? Cause.pretty(exit.cause) : "",
        "CodexAppServerRetiredError",
      );
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("keeps watching a fork's thread/unarchive after the fork is cancelled", () =>
    Effect.gen(function* () {
      const sent = yield* Deferred.make<void>();
      const answer = yield* Deferred.make<void>();
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: "cancelled-fork-unarchive",
        client: {
          onRequest: (method, params, _ctrl, fallback) => {
            const id =
              (params as { readonly threadId?: string })?.threadId ?? "fake-codex-thread-1";
            if (method === "thread/fork") {
              return Effect.fail(codexRpcError(method, -32600, `session ${id} is archived`));
            }
            if (method === "thread/unarchive") {
              return Deferred.succeed(sent, undefined).pipe(
                Effect.andThen(Deferred.await(answer)),
                Effect.andThen(fallback()),
              );
            }
            return fallback();
          },
        },
      });
      const turn = makeSourceTurn({
        id: "provider-turn-first",
        ordinal: 1,
        nativeId: "native-turn-first",
        providerThreadId: thread.currentProviderThread().id,
        now: yield* DateTime.now,
      });
      const forking = yield* thread
        .fork({
          sourceProviderTurns: [turn],
          providerTurnId: turn.id,
          targetThreadId: ThreadId.make("thread-cancelled-fork-target"),
        })
        .pipe(Effect.forkChild({ startImmediately: true }));
      yield* Deferred.await(sent);
      yield* Fiber.interrupt(forking);
      const resumes = () =>
        controller.requests().filter(({ method }) => method === "thread/resume").length;
      const before = resumes();
      const resuming = yield* harness.session
        .resumeThread({ providerThread: thread.currentProviderThread() })
        .pipe(Effect.forkChild({ startImmediately: true }));
      yield* TestClock.adjust("1 second");
      // Codex would queue it behind the unarchive, where it could not fail on its own.
      assert.equal(resumes(), before);
      yield* Deferred.succeed(answer, undefined);
      yield* Fiber.join(resuming);
      assert.equal(resumes(), before + 1);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("restarts a silent app-server with two requests overdue on it", () =>
    Effect.gen(function* () {
      const { harness, controller } = yield* openCodexHarness({
        scenario: "two-overdue",
        ensureThread: false,
        client: {
          onRequest: (method, _params, _ctrl, fallback) =>
            method === "thread/start" || method === "thread/loaded/list"
              ? Effect.never
              : fallback(),
        },
      });
      const open = (id: string) =>
        harness
          .ensureThread({ threadId: ThreadId.make(id) })
          .pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
      const first = yield* open("thread-first");
      const second = yield* open("thread-second");
      yield* TestClock.adjust("150 seconds");
      for (const waiting of [first, second]) {
        assert.isTrue(Exit.isFailure(yield* Fiber.join(waiting)));
      }
      assert.isTrue(Exit.isFailure(yield* harness.awaitStreamExit()));
      // Each overdue request sends its own probe.
      assert.equal(
        controller.requests().filter(({ method }) => method === "thread/loaded/list").length,
        2,
      );
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("retires a silent app-server even after the turn/start was stopped", () =>
    Effect.gen(function* () {
      const slow = yield* makeSlowTurn;
      const { harness, thread } = yield* openCodexHarness({
        scenario: "stopped-start-silent",
        client: { onRequest: slowFirstTurn({ ...slow, silent: true }) },
      });
      const starting = yield* thread
        .startTurn("Run a command.")
        .pipe(Effect.forkChild({ startImmediately: true }));
      yield* Deferred.await(slow.sent);
      yield* Fiber.interrupt(starting);
      yield* TestClock.adjust("5 minutes");
      assert.isTrue(Exit.isFailure(yield* harness.awaitStreamExit()));
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  const watchExit = (harness: Effect.Success<ReturnType<typeof openCodexHarness>>["harness"]) =>
    harness.awaitStreamExit().pipe(Effect.forkChild({ startImmediately: true }));

  /** A turn/start that is never answered, once `stuck.on` is set. */
  const makeStuckStarts = () => {
    const stuck = { on: false };
    const onRequest: NonNullable<FakeCodexClientOptions["onRequest"]> = (
      method,
      _params,
      _ctrl,
      fallback,
    ) => (stuck.on && method === "turn/start" ? Effect.never : fallback());
    return { stuck, onRequest };
  };

  /** Starts a turn that Codex never answers and stops it, so T3 only watches the request. */
  const stopStuckStart = Effect.fnUntraced(function* (
    thread: Effect.Success<ReturnType<typeof openCodexHarness>>["thread"],
  ) {
    const starting = yield* thread
      .startTurn("Run a command.")
      .pipe(Effect.forkChild({ startImmediately: true }));
    yield* TestClock.adjust("1 second");
    yield* Fiber.interrupt(starting);
  });

  it.effect("restarts once two staggered callers are stuck on the same request", () =>
    Effect.gen(function* () {
      const { harness, controller } = yield* openCodexHarness({
        scenario: "two-stuck-callers",
        ensureThread: false,
        client: {
          onRequest: (method, _params, _ctrl, fallback) =>
            method === "config/read" ? Effect.never : fallback(),
        },
      });
      const open = (id: string) =>
        harness
          .ensureThread({ threadId: ThreadId.make(id) })
          .pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
      const exited = yield* watchExit(harness);
      yield* open("thread-first");
      yield* passBusyTime(controller, 300);
      yield* open("thread-second");
      yield* passBusyTime(controller, 330);
      // The second caller has waited past the request deadline, so it is not other work.
      assert.isDefined(exited.pollUnsafe());
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("restarts for a request its caller gave up on once other work ends", () =>
    Effect.gen(function* () {
      const busyThread = makeBusyThread();
      let hold = false;
      const { harness, controller } = yield* openCodexHarness({
        scenario: "given-up-then-idle",
        client: {
          onTurnStart: busyThread.onTurnStart,
          onRequest: (method, _params, _ctrl, fallback) =>
            hold && method === "thread/start" ? Effect.never : fallback(),
        },
      });
      yield* busyThread.start(harness);
      hold = true;
      const exited = yield* watchExit(harness);
      const waiting = yield* harness
        .ensureThread({ threadId: ThreadId.make("thread-waiting") })
        .pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
      yield* passBusyTime(controller, 660);
      assert.isDefined(waiting.pollUnsafe());
      assert.isUndefined(exited.pollUnsafe());
      yield* controller.completeTurn({ ...busyThread.busy, status: "completed" });
      yield* passBusyTime(controller, 120);
      assert.isDefined(exited.pollUnsafe());
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each(["dev server", "dev server while reopening", "command", "shell worker"] as const)(
    "lets a thread's own %s go with the app-server that is stuck for it",
    (leftover) =>
      Effect.gen(function* () {
        const scenario = `own-${leftover.replaceAll(" ", "-")}`;
        const workers = yield* Ref.make<ReadonlyArray<string>>([]);
        const { stuck, onRequest } = makeStuckStarts();
        let reopening = false;
        let first = { threadId: "", turnId: "" };
        const { harness, thread, controller, nativeThreadId, hasPendingBackgroundWork } =
          yield* openCodexHarness({
            scenario,
            windowsShellThreads: Ref.get(workers),
            hasAgentServerForThreads: (threadIds) =>
              Effect.succeed(
                leftover.startsWith("dev server") &&
                  threadIds.has(ThreadId.make(`thread-${scenario}`)),
              ),
            client: {
              onRequest: (method, params, ctrl, fallback) =>
                // T3 drops a finished turn's command unless Codex still lists its process.
                method === "thread/backgroundTerminals/list" && leftover === "command"
                  ? Effect.succeed({ data: [{ processId: "1" }], nextCursor: null })
                  : reopening && method === "thread/start"
                    ? Effect.never
                    : onRequest(method, params, ctrl, fallback),
              onTurnStart: (turn) =>
                Effect.sync(() => {
                  first = { threadId: turn.threadId, turnId: turn.turnId };
                }),
            },
          });
        yield* thread.startTurn("Leave something running.");
        yield* TestClock.adjust("1 second");
        if (leftover === "command") {
          yield* controller.emitCommand({
            ...first,
            id: "own-command",
            command: "npm run dev",
            status: "inProgress",
            processId: "1",
          });
        }
        yield* controller.completeTurn({ ...first, status: "completed" });
        yield* harness.awaitEventOf("turn.terminal");
        if (leftover === "shell worker") yield* Ref.set(workers, [nativeThreadId()]);
        if (leftover === "command" || leftover === "shell worker") {
          yield* TestClock.adjust("1 second");
          assert.isTrue(yield* hasPendingBackgroundWork);
        }
        const exited = yield* watchExit(harness);
        if (leftover === "dev server while reopening") {
          reopening = true;
          yield* harness
            .ensureThread({ threadId: ThreadId.make(`thread-${scenario}`) })
            .pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
        } else {
          stuck.on = true;
          yield* stopStuckStart(thread);
        }
        yield* passBusyTime(controller, 660);
        assert.isDefined(exited.pollUnsafe());
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("checks again for work that started while it looked for dev servers", () =>
    Effect.gen(function* () {
      const scanning = yield* Deferred.make<void>();
      const scanned = yield* Deferred.make<void>();
      const { stuck, onRequest } = makeStuckStarts();
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: "work-during-scan",
        hasAgentServerForThreads: () =>
          Deferred.succeed(scanning, undefined).pipe(
            Effect.andThen(Deferred.await(scanned)),
            Effect.as(false),
          ),
        client: { onRequest, onTurnStart: () => Effect.void },
      });
      const other = yield* harness.ensureThread({ threadId: ThreadId.make("thread-other") });
      stuck.on = true;
      yield* stopStuckStart(thread);
      const exited = yield* watchExit(harness);
      yield* passBusyTime(controller, 600);
      yield* Deferred.await(scanning);
      stuck.on = false;
      yield* other.startTurn("Another one.");
      yield* Deferred.succeed(scanned, undefined);
      yield* TestClock.adjust("1 second");
      assert.isUndefined(exited.pollUnsafe());
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("keeps an announced turn running when its turn/start answer never comes", () =>
    Effect.gen(function* () {
      const busyThread = makeBusyThread();
      const { harness, thread, controller, hasPendingBackgroundWork } = yield* openCodexHarness({
        scenario: "announced-never-answered",
        client: {
          onTurnStart: busyThread.onTurnStart,
          onRequest: (method, params, ctrl, fallback) => {
            const { threadId } = params as { readonly threadId: string };
            return method === "turn/start" && threadId !== busyThread.busy.threadId
              ? ctrl
                  .emitTurnStarted({ threadId, turnId: "announced-turn" })
                  .pipe(Effect.andThen(Effect.never))
              : fallback();
          },
        },
      });
      yield* busyThread.start(harness);
      const starting = yield* thread
        .startTurn("Run a command.")
        .pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
      yield* passBusyTime(controller, 660);
      const exit = starting.pollUnsafe();
      assert.isDefined(exit);
      assert.isTrue(Exit.isSuccess(yield* Fiber.join(starting)));
      assert.isEmpty(controller.requests().filter(({ method }) => method === "turn/interrupt"));
      yield* controller.completeTurn({
        threadId: thread.currentProviderThread().nativeThreadRef!.nativeId!,
        turnId: "announced-turn",
        status: "completed",
      });
      assert.equal((yield* harness.awaitEventOf("turn.terminal")).status, "completed");
      // Nobody waits for the answer any more, so it does not keep the session from being idle.
      yield* passBusyTime(controller, 90);
      assert.isFalse(yield* hasPendingBackgroundWork);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("reports a stopped turn that completes before its interrupt as interrupted", () =>
    Effect.gen(function* () {
      const { stuck, onRequest } = makeStuckStarts();
      const { harness, thread, controller, nativeThreadId } = yield* openCodexHarness({
        scenario: "completed-before-interrupt",
        client: { onRequest },
      });
      stuck.on = true;
      yield* stopStuckStart(thread);
      const turn = { threadId: nativeThreadId(), turnId: "late-turn" };
      yield* controller
        .emitTurnStarted(turn)
        .pipe(Effect.andThen(controller.completeTurn({ ...turn, status: "completed" })));
      assert.equal((yield* harness.awaitEventOf("turn.terminal")).status, "interrupted");
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each(["unanswered", "unreadable"] as const)(
    "does not take a subagent's turn for a stopped turn whose answer is %s",
    (answer) =>
      Effect.gen(function* () {
        const announced = yield* Deferred.make<void>();
        const failed = yield* Deferred.make<void>();
        const { thread, controller } = yield* openCodexHarness({
          scenario: `parent-done-child-running-${answer}`,
          client: {
            onRequest: (method, params, ctrl, fallback) => {
              const { threadId } = params as { readonly threadId: string };
              if (method !== "turn/start") return fallback();
              return ctrl.emitTurnStarted({ threadId, turnId: "parent-turn" }).pipe(
                Effect.andThen(
                  ctrl.emitSubagentStarted({
                    parentThreadId: threadId,
                    parentTurnId: "parent-turn",
                    childThreadId: "native-child",
                    childTurnId: "child-turn",
                  }),
                ),
                Effect.andThen(
                  ctrl.completeTurn({ threadId, turnId: "parent-turn", status: "completed" }),
                ),
                Effect.andThen(Deferred.succeed(announced, undefined)),
                Effect.andThen(Deferred.await(failed)),
                Effect.andThen(
                  Effect.fail(
                    new CodexError.CodexAppServerProtocolParseError({
                      operation: "decode-response-payload",
                      method,
                    }),
                  ),
                ),
              );
            },
          },
        });
        const starting = yield* thread
          .startTurn("Spawn a child.")
          .pipe(Effect.forkChild({ startImmediately: true }));
        yield* Deferred.await(announced);
        yield* TestClock.adjust("1 second");
        yield* Fiber.interrupt(starting);
        if (answer === "unreadable") yield* Deferred.succeed(failed, undefined);
        yield* TestClock.adjust("1 second");
        assert.isEmpty(controller.requests().filter(({ method }) => method === "turn/interrupt"));
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("counts a call as working again from its last answer", () =>
    Effect.gen(function* () {
      const config = yield* Deferred.make<void>();
      const { stuck, onRequest } = makeStuckStarts();
      let hold = false;
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: "progress-past-limit",
        client: {
          onRequest: (method, params, ctrl, fallback) =>
            hold && method === "config/read"
              ? Deferred.await(config).pipe(Effect.andThen(fallback()))
              : hold && method === "thread/start"
                ? Effect.never
                : onRequest(method, params, ctrl, fallback),
        },
      });
      stuck.on = true;
      yield* stopStuckStart(thread);
      yield* passBusyTime(controller, 30);
      hold = true;
      const exited = yield* watchExit(harness);
      yield* harness
        .ensureThread({ threadId: ThreadId.make("thread-slow") })
        .pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
      yield* passBusyTime(controller, 540);
      yield* Deferred.succeed(config, undefined);
      // The call is more than 10 minutes old, but its thread/start was sent 2 minutes ago.
      yield* passBusyTime(controller, 120);
      assert.isUndefined(exited.pollUnsafe());
      yield* passBusyTime(controller, 90);
      assert.isDefined(exited.pollUnsafe());
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("counts an MCP tool call as work for as long as the tool runs", () =>
    Effect.gen(function* () {
      const release = yield* Deferred.make<void>();
      const { stuck, onRequest } = makeStuckStarts();
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: "long-tool-call",
        client: {
          onRequest: (method, params, ctrl, fallback) =>
            method === "mcpServer/tool/call"
              ? Deferred.await(release).pipe(Effect.as({ content: [] }))
              : onRequest(method, params, ctrl, fallback),
        },
      });
      const other = yield* harness.ensureThread({ threadId: ThreadId.make("thread-tool") });
      stuck.on = true;
      yield* stopStuckStart(thread);
      const exited = yield* watchExit(harness);
      const calling = yield* harness.session
        .mcpApps!.callTool({
          providerThread: other.currentProviderThread(),
          server: "docs",
          tool: "search",
          arguments: {},
        })
        .pipe(Effect.forkChild({ startImmediately: true }));
      yield* passBusyTime(controller, 660);
      assert.isUndefined(exited.pollUnsafe());
      yield* Deferred.succeed(release, undefined);
      yield* Fiber.join(calling);
      yield* passBusyTime(controller, 90);
      assert.isDefined(exited.pollUnsafe());
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("does not count a message waiting on its thread's queue past the deadline", () =>
    Effect.gen(function* () {
      const { stuck, onRequest } = makeStuckStarts();
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: "waiting-on-queue",
        client: { onRequest },
      });
      stuck.on = true;
      yield* stopStuckStart(thread);
      const exited = yield* watchExit(harness);
      yield* passBusyTime(controller, 300);
      yield* thread
        .startTurn("Are you there?")
        .pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
      yield* passBusyTime(controller, 330);
      assert.isDefined(exited.pollUnsafe());
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("does not count a message waiting on a turn that has long not ended", () =>
    Effect.gen(function* () {
      const { stuck, onRequest } = makeStuckStarts();
      const { harness, thread, controller } = yield* stopTurnThatNeverEnds(
        "waiting-on-old-orphan",
        () => Effect.never,
        undefined,
        (method, params, ctrl, fallback) =>
          stuck.on && method === "turn/start"
            ? onRequest(method, params, ctrl, fallback)
            : fallback(),
      );
      const other = yield* harness.ensureThread({ threadId: ThreadId.make("thread-other") });
      stuck.on = true;
      yield* stopStuckStart(other);
      const exited = yield* watchExit(harness);
      yield* passBusyTime(controller, 570);
      yield* thread
        .startTurn("Are you there?")
        .pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
      // The other thread's check falls while this message waits.
      yield* passBusyTime(controller, 60);
      assert.isDefined(exited.pollUnsafe());
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each(["thread/goal/get", "thread/goal/set", "thread/read"] as const)(
    "holds a thread's queue behind a %s nobody waits for",
    (held) =>
      Effect.gen(function* () {
        const busyThread = makeBusyThread();
        const { harness, thread, controller, nativeThreadId } = yield* openCodexHarness({
          scenario: `abandoned-${held.replaceAll("/", "-")}`,
          client: {
            onTurnStart: busyThread.onTurnStart,
            onRequest: (method, params, _ctrl, fallback) => {
              if (method === held) return Effect.never;
              const { threadId } = params as { readonly threadId: string };
              if (method === "thread/goal/get") {
                return Effect.succeed({ goal: codexGoal(threadId, "active") });
              }
              // Reading the thread is how a tool call reloads one Codex unloaded.
              if (method === "mcpServer/tool/call") {
                return Effect.fail(codexRpcError(method, -32600, `thread not found: ${threadId}`));
              }
              return fallback();
            },
          },
        });
        yield* busyThread.start(harness);
        const restartRunId = RunId.make("run-restart-continuation");
        yield* thread.resume({ restartContinuationRunId: restartRunId });
        const caller = yield* (
          held === "thread/read"
            ? Effect.asVoid(
                harness.session.mcpApps!.callTool({
                  providerThread: thread.currentProviderThread(),
                  server: "docs",
                  tool: "search",
                  arguments: {},
                }),
              )
            : harness.session.endRestartLoad!({
                providerThread: thread.currentProviderThread(),
                runId: restartRunId,
              })
        ).pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
        yield* passBusyTime(controller, 150);
        // Settling a run waits for its goal pause no longer than the request deadline.
        if (held !== "thread/read") assert.isDefined(caller.pollUnsafe());
        // Past the limit the request is given up on, and Codex still queues the thread behind it.
        yield* passBusyTime(controller, 570);
        yield* harness.session
          .forkThread({
            sourceProviderThread: thread.currentProviderThread(),
            targetThreadId: ThreadId.make("thread-forked"),
          })
          .pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
        yield* TestClock.adjust("1 second");
        assert.isTrue(controller.requests().some(({ method }) => method === held));
        assert.isEmpty(
          controller
            .requests()
            .filter(
              ({ method, params }) =>
                method === "thread/fork" &&
                (params as { readonly threadId: string }).threadId === nativeThreadId(),
            ),
        );
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("settles a run only once its goal is paused", () =>
    Effect.gen(function* () {
      const { harness, thread } = yield* openCodexHarness({
        scenario: "settle-after-pause",
        client: {
          onRequest: (method, params, _ctrl, fallback) => {
            const { threadId } = params as { readonly threadId: string };
            if (method === "thread/goal/get") {
              return Effect.succeed({ goal: codexGoal(threadId, "active") });
            }
            return method === "thread/goal/set"
              ? Effect.sleep("30 seconds").pipe(Effect.as({ goal: codexGoal(threadId, "paused") }))
              : fallback();
          },
        },
      });
      const restartRunId = RunId.make("run-restart-continuation");
      yield* thread.resume({ restartContinuationRunId: restartRunId });
      const ending = yield* harness.session.endRestartLoad!({
        providerThread: thread.currentProviderThread(),
        runId: restartRunId,
      }).pipe(Effect.forkChild({ startImmediately: true }));
      yield* TestClock.adjust("10 seconds");
      assert.isUndefined(ending.pollUnsafe());
      yield* TestClock.adjust("30 seconds");
      assert.isDefined(ending.pollUnsafe());
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each(["waits for the queue", "reads the goal"] as const)(
    "keeps a resume's goal updates back while an earlier pause that %s gives up",
    (pause) =>
      Effect.gen(function* () {
        const slow = yield* makeSlowTurn;
        const release = yield* Deferred.make<void>();
        const goalRead = yield* Deferred.make<void>();
        const answerSlow = slowFirstTurn(slow);
        let resumes = 0;
        const { harness, thread, controller, nativeThreadId } = yield* openCodexHarness({
          scenario: "pause-behind-resume",
          client: {
            onRequest: (method, params, ctrl, fallback) =>
              method === "thread/goal/get"
                ? Deferred.await(goalRead).pipe(Effect.as({ goal: null }))
                : method === "thread/resume" && (resumes += 1) === 2
                  ? ctrl
                      .emitGoalUpdated({
                        threadId: (params as { readonly threadId: string }).threadId,
                        status: "complete",
                      })
                      .pipe(Effect.andThen(Deferred.await(release)), Effect.andThen(fallback()))
                  : answerSlow(method, params, ctrl, fallback),
          },
        });
        const restartRunId = RunId.make("run-restart-continuation");
        yield* thread.resume({ restartContinuationRunId: restartRunId });
        // With the goal reported, the pause reads nothing and waits for a stopped turn/start.
        // Unreported, and with no turn on the load, it reads the goal.
        if (pause === "waits for the queue") {
          yield* controller.emitGoalUpdated({ threadId: nativeThreadId(), status: "active" });
          const starting = yield* thread
            .startTurn("Continue where you left off.", {
              runId: restartRunId,
              restartContinuationOfRunId: RunId.make("run-before-restart"),
            })
            .pipe(Effect.forkChild({ startImmediately: true }));
          yield* Deferred.await(slow.sent);
          yield* Fiber.interrupt(starting);
        }
        yield* harness.session.endRestartLoad!({
          providerThread: thread.currentProviderThread(),
          runId: restartRunId,
        }).pipe(Effect.forkChild({ startImmediately: true }));
        // The pause is now waiting for the stopped turn/start.
        yield* TestClock.adjust("1 second");
        const resuming = yield* harness.session
          .resumeThread({
            providerThread: thread.currentProviderThread(),
            restartContinuationRunId: RunId.make("run-next"),
          })
          .pipe(Effect.forkChild({ startImmediately: true }));
        yield* Deferred.succeed(slow.answer, undefined);
        yield* Deferred.succeed(goalRead, undefined);
        yield* TestClock.adjust("1 second");
        const published = () =>
          harness
            .eventsOf("provider_thread.updated")
            .some((event) => event.providerThread.goal?.status === "complete");
        assert.equal(resumes, 2);
        assert.isFalse(published());
        yield* Deferred.succeed(release, undefined);
        yield* Fiber.join(resuming);
        yield* TestClock.adjust("1 second");
        assert.isTrue(published());
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each([
    "thread/fork",
    "thread/read",
    "rollback",
    "thread/inject_items",
    "thread/settings/update",
    "turn/steer",
    "mcpServer/tool/call",
    "mcpServer/resource/read",
  ] as const)("sends no %s into a thread queue that a request holds up", (held) =>
    Effect.gen(function* () {
      const answer = yield* Deferred.make<void>();
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: `queued-${held.replaceAll("/", "-")}`,
        client: {
          onTurnStart: () => Effect.void,
          onRequest: (method, _params, _ctrl, fallback) =>
            method === "thread/resume"
              ? Deferred.await(answer).pipe(Effect.andThen(fallback()))
              : fallback(),
        },
      });
      const turn = yield* thread.startTurn("Run a command.");
      yield* TestClock.adjust("1 second");
      const resuming = yield* harness.session
        .resumeThread({ providerThread: thread.currentProviderThread() })
        .pipe(Effect.forkChild({ startImmediately: true }));
      yield* TestClock.adjust("1 second");
      yield* Fiber.interrupt(resuming);
      const providerThread = thread.currentProviderThread();
      const rootTurn = makeSourceTurn({
        id: "provider-turn-root",
        ordinal: 1,
        nativeId: "fake-codex-turn-1",
        providerThreadId: providerThread.id,
        now: yield* DateTime.now,
      });
      const calls = {
        "thread/fork": () =>
          Effect.asVoid(
            harness.session.forkThread({
              sourceProviderThread: providerThread,
              targetThreadId: ThreadId.make("thread-forked"),
            }),
          ),
        "thread/read": () => Effect.asVoid(harness.session.readThreadSnapshot({ providerThread })),
        rollback: () =>
          Effect.asVoid(
            thread.rollback(
              { type: "thread_start", checkpointId: CheckpointId.make("cp-1"), appRunOrdinal: 0 },
              [rootTurn],
            ),
          ),
        "thread/inject_items": () =>
          Effect.asVoid(
            harness.session.injectHistory!({
              providerThread,
              context: "Historical conversation",
              messages: [],
            }),
          ),
        "thread/settings/update": () =>
          harness.session.applyModelSelection!({
            providerThread,
            modelSelection: {
              ...CODEX_TEST_MODEL_SELECTION,
              options: [{ id: "serviceTier", value: "fast" }],
            },
          }),
        "turn/steer": () => Effect.asVoid(turn.steer("Hurry up.")),
        "mcpServer/tool/call": () =>
          Effect.asVoid(
            harness.session.mcpApps!.callTool({
              providerThread,
              server: "docs",
              tool: "search",
              arguments: {},
            }),
          ),
        "mcpServer/resource/read": () =>
          Effect.asVoid(
            harness.session.mcpApps!.readResource({
              providerThread,
              server: "docs",
              uri: "docs://index",
            }),
          ),
      };
      // With no turn list to go by, a rollback reads the thread.
      const request = held === "rollback" ? "thread/read" : held;
      const sent = () => controller.requests().some(({ method }) => method === request);
      yield* calls[held]().pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
      yield* TestClock.adjust("1 second");
      assert.isFalse(sent());
      yield* Deferred.succeed(answer, undefined);
      yield* TestClock.adjust("1 second");
      assert.isTrue(sent());
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  // A caller that stops waiting leaves the request in Codex's queue for its thread.
  it.effect.each([
    "thread/unsubscribe",
    "thread/archive",
    "thread/read",
    "thread/fork",
    "thread/settings/update",
    "turn/steer",
    "thread/compact/start",
    "thread/goal/get",
    "thread/goal/clear",
    "thread/inject_items",
  ] as const)("holds the thread behind a %s its caller stops waiting for", (held) =>
    Effect.gen(function* () {
      const answer = yield* Deferred.make<void>();
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: `left-${held.replaceAll("/", "-")}`,
        client: {
          // A steer needs a turn that is still running.
          ...(held === "turn/steer" ? { onTurnStart: () => Effect.void } : {}),
          onRequest: (method, params, _ctrl, fallback) => {
            if (method === held) return Deferred.await(answer).pipe(Effect.andThen(fallback()));
            const { threadId } = params as { readonly threadId: string };
            return method === "thread/goal/get"
              ? Effect.succeed({ goal: codexGoal(threadId, "paused") })
              : fallback();
          },
        },
      });
      const turn =
        held === "turn/steer"
          ? yield* thread.startTurn("Run a command.")
          : (yield* thread.turn("Finish.")).turn;
      yield* TestClock.adjust("1 second");
      const providerThread = thread.currentProviderThread();
      const calls = {
        "thread/unsubscribe": () =>
          Effect.asVoid(harness.session.unloadThread!({ providerThread })),
        "thread/archive": () =>
          Effect.asVoid(harness.session.unloadThread!({ providerThread, archive: true })),
        "thread/read": () => Effect.asVoid(harness.session.readThreadSnapshot({ providerThread })),
        "thread/fork": () =>
          Effect.asVoid(
            harness.session.forkThread({
              sourceProviderThread: providerThread,
              targetThreadId: ThreadId.make("thread-forked"),
            }),
          ),
        "thread/settings/update": () =>
          harness.session.applyModelSelection!({
            providerThread,
            modelSelection: {
              ...CODEX_TEST_MODEL_SELECTION,
              options: [{ id: "serviceTier", value: "fast" }],
            },
          }),
        "turn/steer": () => Effect.asVoid(turn.steer("Hurry up.")),
        "thread/compact/start": () => Effect.asVoid(thread.compact()),
        "thread/goal/get": () => Effect.asVoid(thread.startTurn("/goal")),
        "thread/goal/clear": () => Effect.asVoid(thread.startTurn("/goal clear")),
        "thread/inject_items": () =>
          Effect.asVoid(
            harness.session.injectHistory!({ providerThread, context: "History", messages: [] }),
          ),
      };
      const caller = yield* calls[held]().pipe(
        Effect.exit,
        Effect.forkChild({ startImmediately: true }),
      );
      yield* TestClock.adjust("1 second");
      assert.isTrue(controller.requests().some(({ method }) => method === held));
      yield* Fiber.interrupt(caller);
      const before = controller.requests().length;
      const resumed = () =>
        controller
          .requests()
          .slice(before)
          .some(({ method }) => method === "thread/resume");
      yield* harness.session
        .resumeThread({ providerThread })
        .pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
      yield* TestClock.adjust("1 second");
      assert.isFalse(resumed());
      yield* Deferred.succeed(answer, undefined);
      yield* TestClock.adjust("1 second");
      assert.isTrue(resumed());
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  // v0.1.18 did not time these: failing one would abandon work under way, or have it sent again.
  it.effect.each([
    "turn/steer",
    "thread/compact/start",
    "thread/goal/set",
    "thread/read",
    "thread/fork",
    "thread/inject_items",
  ] as const)("waits for a %s past the request limit", (held) =>
    Effect.gen(function* () {
      const answer = yield* Deferred.make<void>();
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: `waits-for-${held.replaceAll("/", "-")}`,
        client: {
          // A steer needs a running turn; a goal is activated once its turn runs.
          ...(held === "turn/steer" || held === "thread/goal/set"
            ? { onTurnStart: () => Effect.void }
            : {}),
          onRequest: (method, params, _ctrl, fallback) => {
            const { threadId, status } = params as {
              readonly threadId: string;
              readonly status?: string;
            };
            if (method === "thread/goal/get") {
              return Effect.succeed({ goal: codexGoal(threadId, "paused") });
            }
            if (method === "thread/goal/set") {
              const result = {
                goal: codexGoal(threadId, status === "active" ? "active" : "paused"),
              };
              return held === method && status === "active"
                ? Deferred.await(answer).pipe(Effect.as(result))
                : Effect.succeed(result);
            }
            return method === held
              ? Deferred.await(answer).pipe(Effect.andThen(fallback()))
              : fallback();
          },
        },
      });
      const turn =
        held === "turn/steer"
          ? yield* thread.startTurn("Run a command.")
          : held === "thread/goal/set"
            ? undefined
            : (yield* thread.turn("Finish.")).turn;
      const providerThread = () => thread.currentProviderThread();
      const calls = {
        "turn/steer": () => Effect.asVoid(turn!.steer("Hurry up.")),
        "thread/compact/start": () => Effect.asVoid(thread.compact()),
        "thread/goal/set": () => Effect.asVoid(thread.startTurn("/goal resume")),
        "thread/read": () =>
          Effect.asVoid(harness.session.readThreadSnapshot({ providerThread: providerThread() })),
        "thread/inject_items": () =>
          Effect.asVoid(
            harness.session.injectHistory!({
              providerThread: providerThread(),
              context: "History",
              messages: [],
            }),
          ),
        "thread/fork": () =>
          Effect.asVoid(
            harness.session.forkThread({
              sourceProviderThread: providerThread(),
              targetThreadId: ThreadId.make("thread-forked"),
            }),
          ),
      };
      const caller = yield* calls[held]().pipe(
        Effect.exit,
        Effect.forkChild({ startImmediately: true }),
      );
      yield* passBusyTime(controller, 900);
      assert.isTrue(controller.requests().some(({ method }) => method === held));
      assert.isUndefined(caller.pollUnsafe());
      yield* Deferred.succeed(answer, undefined);
      yield* TestClock.adjust("3 seconds");
      assert.isTrue(Exit.isSuccess(yield* Fiber.join(caller)));
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("interrupts an orphan goal turn whose pause Codex never answers", () =>
    Effect.gen(function* () {
      const interrupted = yield* Deferred.make<void>();
      const { thread, controller, hasPendingBackgroundWork } = yield* openCodexHarness({
        scenario: "goal-turn-pause-unanswered",
        client: {
          onRequest: (method, params, ctrl, fallback) => {
            const p = params as { readonly threadId?: string };
            if (method === "thread/resume") {
              return ctrl
                .schedule(
                  Effect.gen(function* () {
                    yield* ctrl.emitGoalUpdated({ threadId: p.threadId!, status: "active" });
                    yield* ctrl.emitTurnStarted({ threadId: p.threadId!, turnId: "orphan-turn" });
                  }),
                )
                .pipe(Effect.as({ thread: { id: p.threadId!, updatedAt: 1_782_622_450 } }));
            }
            if (method === "thread/goal/set") return Effect.never;
            if (method === "turn/interrupt") {
              return Deferred.succeed(interrupted, undefined).pipe(
                Effect.andThen(
                  ctrl.schedule(
                    ctrl.completeTurn({
                      threadId: p.threadId!,
                      turnId: "orphan-turn",
                      status: "interrupted",
                    }),
                  ),
                ),
                Effect.as({}),
              );
            }
            return fallback();
          },
        },
      });
      yield* thread.resume();
      yield* passBusyTime(controller, 660);
      assert.isTrue(yield* Deferred.isDone(interrupted));
      assert.isFalse(yield* hasPendingBackgroundWork);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("restarts a silent app-server that leaves a history injection unanswered", () =>
    Effect.gen(function* () {
      const { harness, thread } = yield* openCodexHarness({
        scenario: "silent-injection",
        client: {
          onRequest: (method, _params, _ctrl, fallback) =>
            method === "thread/inject_items" || method === "thread/loaded/list"
              ? Effect.never
              : fallback(),
        },
      });
      const exited = yield* watchExit(harness);
      yield* harness.session.injectHistory!({
        providerThread: thread.currentProviderThread(),
        context: "History",
        messages: [],
      }).pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
      yield* TestClock.adjust("3 minutes");
      assert.isDefined(exited.pollUnsafe());
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  // Its caller may never leave, and the session must not stay busy for good on its account.
  it.effect.each([
    "turn/steer",
    "thread/settings/update",
    "thread/read",
    "thread/inject_items",
  ] as const)("lets the session go idle while a %s is still waited for", (held) =>
    Effect.gen(function* () {
      const { harness, thread, controller, nativeThreadId, hasPendingBackgroundWork } =
        yield* openCodexHarness({
          scenario: `idle-behind-${held.replaceAll("/", "-")}`,
          client: {
            ...(held === "turn/steer" ? { onTurnStart: () => Effect.void } : {}),
            onRequest: (method, _params, _ctrl, fallback) =>
              method === held ? Effect.never : fallback(),
          },
        });
      const turn =
        held === "turn/steer"
          ? yield* thread.startTurn("Run a command.")
          : (yield* thread.turn("Finish.")).turn;
      yield* TestClock.adjust("1 second");
      const providerThread = thread.currentProviderThread();
      const calls = {
        "turn/steer": () => Effect.asVoid(turn.steer("Hurry up.")),
        "thread/settings/update": () =>
          harness.session.applyModelSelection!({
            providerThread,
            modelSelection: {
              ...CODEX_TEST_MODEL_SELECTION,
              options: [{ id: "serviceTier", value: "fast" }],
            },
          }),
        "thread/read": () => Effect.asVoid(harness.session.readThreadSnapshot({ providerThread })),
        "thread/inject_items": () =>
          Effect.asVoid(
            harness.session.injectHistory!({ providerThread, context: "History", messages: [] }),
          ),
      };
      const caller = yield* calls[held]().pipe(
        Effect.exit,
        Effect.forkChild({ startImmediately: true }),
      );
      yield* TestClock.adjust("1 second");
      assert.isTrue(yield* hasPendingBackgroundWork);
      if (held === "turn/steer") {
        yield* controller.completeTurn({
          threadId: nativeThreadId(),
          turnId: "fake-codex-turn-1",
          status: "completed",
        });
      }
      yield* passBusyTime(controller, 900);
      assert.isFalse(yield* hasPendingBackgroundWork);
      assert.isUndefined(caller.pollUnsafe());
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("reads a thread as idle once its stopped turn/start passes the limit", () =>
    Effect.gen(function* () {
      const { stuck, onRequest } = makeStuckStarts();
      const busyThread = makeBusyThread();
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: "stopped-start-overdue",
        client: { onTurnStart: busyThread.onTurnStart, onRequest },
      });
      // Another thread's work keeps the app-server.
      yield* busyThread.start(harness);
      stuck.on = true;
      yield* stopStuckStart(thread);
      const pending = () =>
        harness.session.hasPendingBackgroundWorkForThread!(thread.currentProviderThread());
      assert.isTrue(yield* pending());
      yield* passBusyTime(controller, 660);
      assert.isFalse(yield* pending());
      // Codex has not answered it, so the next start still waits.
      const starts = () =>
        controller.requests().filter(({ method }) => method === "turn/start").length;
      const sent = starts();
      yield* thread
        .startTurn("Again")
        .pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
      yield* TestClock.adjust("1 second");
      assert.equal(starts(), sent);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  // Codex queues the unsubscribe behind the start, so it can run before the turn is announced.
  it.effect.each([
    "it was stopped",
    "it was stopped, before the limit",
    "it was stopped, and the unload finishes",
    "it failed at the limit",
  ] as const)("ends a turn that starts after an unload was sent, when %s", (how) =>
    Effect.gen(function* () {
      const answer = yield* Deferred.make<void>();
      const interrupts: Array<string> = [];
      const busyThread = makeBusyThread();
      let stuck = false;
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: `unloaded-start-${how.replaceAll(/[ ,]+/g, "-")}`,
        client: {
          onTurnStart: busyThread.onTurnStart,
          onRequest: (method, params, _ctrl, fallback) => {
            const { threadId, turnId } = params as {
              readonly threadId: string;
              readonly turnId?: string;
            };
            if (threadId === busyThread.busy.threadId || !stuck) return fallback();
            if (method === "turn/start") {
              return Deferred.await(answer).pipe(
                Effect.as({
                  turn: {
                    id: "late-turn",
                    items: [],
                    itemsView: "notLoaded",
                    status: "inProgress",
                    error: null,
                    startedAt: null,
                    completedAt: null,
                    durationMs: null,
                  },
                }),
              );
            }
            if (method === "thread/unsubscribe") {
              return Deferred.await(answer).pipe(Effect.andThen(fallback()));
            }
            if (method === "thread/read") {
              return Effect.succeed({ thread: { status: { type: "active", activeFlags: [] } } });
            }
            if (method === "turn/interrupt") {
              interrupts.push(turnId!);
              return Effect.succeed({});
            }
            return fallback();
          },
        },
      });
      yield* busyThread.start(harness);
      stuck = true;
      const starting = yield* thread
        .startTurn("Run a command.")
        .pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
      yield* TestClock.adjust("1 second");
      if (how !== "it failed at the limit") yield* Fiber.interrupt(starting);
      if (how !== "it was stopped, before the limit") yield* passBusyTime(controller, 660);
      const unload = yield* harness.session.unloadThread!({
        providerThread: thread.currentProviderThread(),
      }).pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
      // The session manager gives an unload 10 seconds.
      if (how !== "it was stopped, and the unload finishes") {
        yield* TestClock.adjust("10 seconds");
        yield* Fiber.interrupt(unload);
      }
      yield* Deferred.succeed(answer, undefined);
      yield* TestClock.adjust("10 seconds");
      assert.include(interrupts, "");
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each([
    "its caller still waits, and the unload times out",
    "its caller still waits, and the unload finishes",
    "it was answered just before the unload",
    "it is announced after the unload, before the answer",
    "it was stopped, and is announced after the unload",
  ] as const)("ends an unannounced turn of an unloaded thread when %s", (how) =>
    Effect.gen(function* () {
      const answer = yield* Deferred.make<void>();
      const interrupts: Array<string> = [];
      const stopped = how === "it was stopped, and is announced after the unload";
      const { harness, thread, controller, nativeThreadId } = yield* openCodexHarness({
        scenario: `unannounced-unload-${how.replaceAll(/[ ,]+/g, "-")}`,
        client: {
          onRequest: (method, params, _ctrl, fallback) => {
            const { turnId } = params as { readonly turnId?: string };
            if (method === "turn/start") {
              return Deferred.await(answer).pipe(
                Effect.as({
                  turn: {
                    id: "unannounced-turn",
                    items: [],
                    itemsView: "notLoaded",
                    status: "inProgress",
                    error: null,
                    startedAt: null,
                    completedAt: null,
                    durationMs: null,
                  },
                }),
              );
            }
            if (method === "thread/unsubscribe") {
              return Deferred.await(answer).pipe(Effect.andThen(fallback()));
            }
            if (method === "turn/interrupt") {
              interrupts.push(turnId!);
              return Effect.succeed({});
            }
            return fallback();
          },
        },
      });
      if (how === "it was answered just before the unload") {
        yield* Deferred.succeed(answer, undefined);
      }
      const starting = yield* thread
        .startTurn("Run a command.")
        .pipe(Effect.forkChild({ startImmediately: true }));
      yield* TestClock.adjust("1 second");
      if (stopped) yield* Fiber.interrupt(starting);
      const unload = yield* harness.session.unloadThread!({
        providerThread: thread.currentProviderThread(),
      }).pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
      if (stopped || how === "its caller still waits, and the unload times out") {
        yield* TestClock.adjust("10 seconds");
        yield* Fiber.interrupt(unload);
      }
      if (stopped || how === "it is announced after the unload, before the answer") {
        yield* controller.emitTurnStarted({
          threadId: nativeThreadId(),
          turnId: "unannounced-turn",
        });
        yield* TestClock.adjust("1 second");
      }
      yield* Deferred.succeed(answer, undefined);
      yield* TestClock.adjust("10 seconds");
      if (!stopped) yield* Fiber.join(starting);
      assert.include(interrupts, "");
      assert.equal(harness.eventsOf("turn.terminal").at(-1)?.status, "interrupted");
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each([
    { codex: "refuses it", message: "thread is shutting down", confirmed: false },
    { codex: "says no turn runs", message: "no active turn to interrupt", confirmed: true },
  ])("checks an unloaded turn again when Codex $codex", ({ message, confirmed }) =>
    Effect.gen(function* () {
      const answer = yield* Deferred.make<void>();
      const interrupts: Array<string> = [];
      let turnStarts = 0;
      const { harness, thread } = yield* openCodexHarness({
        scenario: `unconfirmed-unload-${confirmed}`,
        client: {
          onRequest: (method, params, _ctrl, fallback) => {
            const { turnId } = params as { readonly turnId?: string };
            if (method === "turn/start" && (turnStarts += 1) === 1) {
              return Deferred.await(answer).pipe(
                Effect.as({
                  turn: {
                    id: "unconfirmed-turn",
                    items: [],
                    itemsView: "notLoaded",
                    status: "inProgress",
                    error: null,
                    startedAt: null,
                    completedAt: null,
                    durationMs: null,
                  },
                }),
              );
            }
            if (method === "thread/unsubscribe") {
              return Deferred.await(answer).pipe(Effect.andThen(fallback()));
            }
            if (method === "thread/read") return Effect.succeed(activeThreadRead);
            if (method === "turn/interrupt") {
              interrupts.push(turnId!);
              return Effect.fail(codexRpcError(method, -32600, message));
            }
            return fallback();
          },
        },
      });
      const starting = yield* thread
        .startTurn("Run a command.")
        .pipe(Effect.forkChild({ startImmediately: true }));
      yield* TestClock.adjust("1 second");
      yield* harness.session.unloadThread!({ providerThread: thread.currentProviderThread() }).pipe(
        Effect.exit,
        Effect.forkChild({ startImmediately: true }),
      );
      yield* Deferred.succeed(answer, undefined);
      yield* TestClock.adjust("10 seconds");
      const turn = yield* Fiber.join(starting);
      const ended = yield* turn.awaitTerminal();
      assert.equal(ended.status, confirmed ? "interrupted" : "failed");
      assert.equal(
        ended.failure?.message,
        confirmed
          ? undefined
          : "Codex did not confirm that this turn stopped. Check the thread, then try again.",
      );
      const next = yield* thread
        .startTurn("Again")
        .pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
      yield* TestClock.adjust("10 seconds");
      // Codex refuses again, so an unconfirmed turn still keeps the next start back.
      assert.equal(Exit.isSuccess(yield* Fiber.join(next)), confirmed);
      assert.equal(turnStarts, confirmed ? 2 : 1);
      assert.deepEqual(interrupts, confirmed ? [""] : ["", ""]);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each([
    "the old turn is reported after the next start",
    "the next start joins the old turn",
    "the next start joins a stopped turn never announced",
    "the old turn is reported and refused again while the next start checks",
    "the next start already waits",
    "the next start already waits and is refused too",
    "a compaction already waits",
    "the old turn had completed",
  ] as const)("guards after a refused interrupt when %s", (how) =>
    Effect.gen(function* () {
      const answer = yield* Deferred.make<void>();
      const refusal = yield* Deferred.make<void>();
      const nextAnswer = yield* Deferred.make<void>();
      const interrupts: Array<string> = [];
      let turnStarts = 0;
      let offers = 0;
      const reported =
        how === "the old turn is reported and refused again while the next start checks";
      const refused = how === "the next start already waits and is refused too";
      const waits =
        refused || how === "the next start already waits" || how === "a compaction already waits";
      const joins =
        reported ||
        how === "the next start joins the old turn" ||
        how === "the next start joins a stopped turn never announced";
      const started = (id: string) => ({
        turn: {
          id,
          items: [],
          itemsView: "notLoaded" as const,
          status: "inProgress" as const,
          error: null,
          startedAt: null,
          completedAt: null,
          durationMs: null,
        },
      });
      const { harness, thread, controller, nativeThreadId } = yield* openCodexHarness({
        scenario: `refused-interrupt-${how.replaceAll(" ", "-")}`,
        client: {
          onRequest: (method, params, _ctrl, fallback) => {
            const { turnId } = params as { readonly turnId?: string };
            if (method === "turn/start") {
              turnStarts += 1;
              if (turnStarts === 1) {
                return Deferred.await(answer).pipe(Effect.as(started("old-turn")));
              }
              return Deferred.await(nextAnswer).pipe(
                Effect.as(started(joins ? "old-turn" : "new-turn")),
              );
            }
            if (method === "thread/unsubscribe") {
              return Deferred.await(answer).pipe(Effect.andThen(fallback()));
            }
            if (method === "thread/read") return Effect.succeed(activeThreadRead);
            if (method === "turn/interrupt") {
              interrupts.push(turnId!);
              if (interrupts.length > (reported || refused ? 2 : 1)) return Effect.succeed({});
              return Deferred.await(refusal).pipe(
                Effect.andThen(
                  Effect.fail(codexRpcError(method, -32600, "thread is shutting down")),
                ),
              );
            }
            return fallback();
          },
        },
      });
      const starting = yield* thread
        .startTurn("Run a command.")
        .pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
      yield* TestClock.adjust("5 seconds");
      if (waits || reported || how === "the next start joins a stopped turn never announced") {
        yield* Fiber.interrupt(starting);
      }
      const unload = yield* harness.session.unloadThread!({
        providerThread: thread.currentProviderThread(),
      }).pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
      if (waits || reported) {
        yield* TestClock.adjust("10 seconds");
        yield* Fiber.interrupt(unload);
      }
      if (waits) {
        yield* controller.emitTurnStarted({ threadId: nativeThreadId(), turnId: "old-turn" });
        yield* TestClock.adjust("1 second");
      }
      yield* Deferred.succeed(answer, undefined);
      yield* TestClock.adjust("1 second");
      if (waits) {
        const sent = controller.requests().length;
        yield* (
          how === "a compaction already waits"
            ? thread.compact()
            : thread.startTurn("Again", {
                onPromptOffer: Effect.sync(() => {
                  offers += 1;
                }),
              })
        ).pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
        yield* TestClock.adjust("1 second");
        yield* Deferred.succeed(refusal, undefined);
        yield* TestClock.adjust("10 seconds");
        assert.deepEqual(
          controller
            .requests()
            .slice(sent)
            .map(({ method }) => method)
            .filter((method) => method !== "config/read"),
          [
            "thread/read",
            "turn/interrupt",
            ...(refused
              ? []
              : [how === "a compaction already waits" ? "thread/compact/start" : "turn/start"]),
          ],
        );
        // A prompt is offered only once nothing can hold its start back.
        assert.equal(offers, how === "the next start already waits" ? 1 : 0);
        return;
      }
      if (how === "the old turn had completed") {
        yield* controller.completeTurn({
          threadId: nativeThreadId(),
          turnId: "old-turn",
          status: "completed",
        });
        yield* TestClock.adjust("1 second");
      }
      yield* Deferred.succeed(refusal, undefined);
      yield* TestClock.adjust("10 seconds");
      const before = controller.requests().length;
      const next = yield* thread
        .startTurn("Again")
        .pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
      if (reported) {
        yield* TestClock.adjust("1 second");
        yield* controller.emitTurnStarted({ threadId: nativeThreadId(), turnId: "old-turn" });
      }
      yield* TestClock.adjust("10 seconds");
      assert.equal(turnStarts, 2);
      if (reported) {
        assert.deepEqual(
          controller
            .requests()
            .slice(before)
            .map(({ method }) => method)
            .filter((method) => method !== "config/read"),
          ["turn/interrupt", "thread/read", "turn/interrupt", "turn/start"],
        );
      }
      if (how === "the old turn had completed") {
        assert.notInclude(
          controller
            .requests()
            .slice(before)
            .map(({ method }) => method),
          "thread/read",
        );
        assert.deepEqual(interrupts, [""]);
        return;
      }
      if (how === "the old turn is reported after the next start") {
        yield* controller.emitTurnStarted({
          threadId: nativeThreadId(),
          turnId: "old-turn",
          startedAt: 1,
        });
        yield* TestClock.adjust("1 second");
        assert.deepEqual(interrupts, ["", "", "old-turn"]);
        return;
      }
      yield* Deferred.succeed(nextAnswer, undefined);
      yield* TestClock.adjust("10 seconds");
      const exit = yield* Fiber.join(next);
      assert.include(Exit.isFailure(exit) ? Cause.pretty(exit.cause) : "", "already being stopped");
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("stops watching a stopped turn/start once its thread is unloaded", () =>
    Effect.gen(function* () {
      const { stuck, onRequest } = makeStuckStarts();
      const { harness, thread, controller, hasPendingBackgroundWork } = yield* openCodexHarness({
        scenario: "stopped-start-forgotten",
        client: { onRequest },
      });
      stuck.on = true;
      yield* stopStuckStart(thread);
      assert.isTrue(yield* hasPendingBackgroundWork);
      yield* harness.session.unloadThread!({ providerThread: thread.currentProviderThread() });
      assert.isFalse(yield* hasPendingBackgroundWork);
      const exited = yield* watchExit(harness);
      yield* passBusyTime(controller, 660);
      assert.isUndefined(exited.pollUnsafe());
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("holds the queue of a turn it kept, without restarting under it", () =>
    Effect.gen(function* () {
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: "kept-turn-queue",
        client: {
          onRequest: (method, params, ctrl, fallback) => {
            const { threadId } = params as { readonly threadId: string };
            return method === "turn/start"
              ? ctrl
                  .emitTurnStarted({ threadId, turnId: "announced-turn" })
                  .pipe(Effect.andThen(Effect.never))
              : fallback();
          },
        },
      });
      const starting = yield* thread
        .startTurn("Run a command.")
        .pipe(Effect.forkChild({ startImmediately: true }));
      yield* passBusyTime(controller, 660);
      const turn = yield* Fiber.join(starting);
      const exited = yield* watchExit(harness);
      const steering = yield* turn
        .steer("Hurry up.")
        .pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
      yield* passBusyTime(controller, 660);
      assert.isTrue(Exit.isFailure(yield* Fiber.join(steering)));
      assert.isEmpty(controller.requests().filter(({ method }) => method === "turn/steer"));
      // The turn still runs, so failing the message is all T3 does.
      assert.isUndefined(exited.pollUnsafe());
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each(["alone", "with a subagent still running"] as const)(
    "succeeds a start whose announced turn ended before the request limit, %s",
    (turnEnds) =>
      Effect.gen(function* () {
        const { harness, thread, controller } = yield* openCodexHarness({
          scenario: `announced-completed-never-answered-${turnEnds.replaceAll(" ", "-")}`,
          client: {
            onRequest: (method, params, ctrl, fallback) => {
              const { threadId } = params as { readonly threadId: string };
              const turn = { threadId, turnId: "announced-turn" };
              return method === "turn/start"
                ? ctrl.emitTurnStarted(turn).pipe(
                    Effect.andThen(
                      turnEnds === "alone"
                        ? Effect.void
                        : ctrl.emitSubagentStarted({
                            parentThreadId: threadId,
                            parentTurnId: turn.turnId,
                            childThreadId: "native-child",
                            childTurnId: "child-turn",
                          }),
                    ),
                    Effect.andThen(ctrl.completeTurn({ ...turn, status: "completed" })),
                    Effect.andThen(Effect.never),
                  )
                : fallback();
            },
          },
        });
        const starting = yield* thread
          .startTurn("Run a command.")
          .pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
        assert.equal((yield* harness.awaitEventOf("turn.terminal")).status, "completed");
        yield* passBusyTime(controller, 660);
        assert.isTrue(Exit.isSuccess(yield* Fiber.join(starting)));
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each(["after", "before", "just after", "just before"] as const)(
    "counts a tool call sent %s its thread's stuck request only if Codex can run it",
    (sent) =>
      Effect.gen(function* () {
        const { stuck, onRequest } = makeStuckStarts();
        const { harness, thread, controller } = yield* openCodexHarness({
          scenario: `tool-call-${sent.replace(" ", "-")}-stuck-start`,
          client: {
            onRequest: (method, params, ctrl, fallback) =>
              method === "mcpServer/tool/call"
                ? Effect.never
                : onRequest(method, params, ctrl, fallback),
          },
        });
        stuck.on = true;
        const call = harness.session
          .mcpApps!.callTool({
            providerThread: thread.currentProviderThread(),
            server: "docs",
            tool: "search",
            arguments: {},
          })
          .pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
        const start = thread
          .startTurn("Run a command.")
          .pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
        const after = sent.endsWith("after");
        yield* after ? start : call;
        // Sent in the same millisecond, only the order they went out in tells them apart.
        if (!sent.startsWith("just")) yield* TestClock.adjust("1 second");
        yield* after ? call : start;
        const exited = yield* watchExit(harness);
        yield* passBusyTime(controller, 660);
        // Codex runs a thread's requests in order, so the later tool call never started.
        assert.equal(exited.pollUnsafe() !== undefined, after);
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("forgets a thread's given-up requests once it is unloaded", () =>
    Effect.gen(function* () {
      let answer = false;
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: "given-up-resume-forgotten",
        client: {
          onRequest: (method, _params, _ctrl, fallback) =>
            method === "thread/resume" && !answer ? Effect.never : fallback(),
        },
      });
      const resume = harness.session
        .resumeThread({ providerThread: thread.currentProviderThread() })
        .pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
      const resuming = yield* resume;
      yield* TestClock.adjust("1 second");
      yield* Fiber.interrupt(resuming);
      yield* harness.session.unloadThread!({ providerThread: thread.currentProviderThread() });
      answer = true;
      const again = yield* resume;
      yield* TestClock.adjust("1 second");
      const exit = again.pollUnsafe();
      assert.isDefined(exit);
      assert.isTrue(Exit.isSuccess(yield* Fiber.join(again)));
      const exited = yield* watchExit(harness);
      yield* passBusyTime(controller, 660);
      assert.isUndefined(exited.pollUnsafe());
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("steers the turn that runs once the thread's queue is free", () =>
    Effect.gen(function* () {
      const answer = yield* Deferred.make<void>();
      let turnId = "";
      const { harness, thread, controller, nativeThreadId } = yield* openCodexHarness({
        scenario: "steer-after-queue",
        client: {
          onTurnStart: (started) =>
            Effect.sync(() => {
              turnId = started.turnId;
            }),
          onRequest: (method, _params, _ctrl, fallback) =>
            method === "thread/resume"
              ? Deferred.await(answer).pipe(Effect.andThen(fallback()))
              : fallback(),
        },
      });
      const turn = yield* thread.startTurn("Run a command.");
      const resuming = yield* harness.session
        .resumeThread({ providerThread: thread.currentProviderThread() })
        .pipe(Effect.forkChild({ startImmediately: true }));
      yield* TestClock.adjust("1 second");
      yield* Fiber.interrupt(resuming);
      const steering = yield* turn
        .steer("Hurry up.")
        .pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
      yield* TestClock.adjust("1 second");
      yield* controller.completeTurn({ threadId: nativeThreadId(), turnId, status: "completed" });
      yield* harness.awaitEventOf("turn.terminal");
      yield* Deferred.succeed(answer, undefined);
      yield* TestClock.adjust("1 second");
      assert.isTrue(Exit.isFailure(yield* Fiber.join(steering)));
      assert.isEmpty(controller.requests().filter(({ method }) => method === "turn/steer"));
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each(["goes on", "ends"] as const)(
    "sends no steer behind a request given up on while it was prepared, when the turn %s",
    (turnState) =>
      Effect.gen(function* () {
        const skills = yield* Deferred.make<void>();
        const answer = yield* Deferred.make<void>();
        let turnId = "";
        const { harness, thread, controller, nativeThreadId } = yield* openCodexHarness({
          scenario: `queue-taken-during-steer-${turnState.replaceAll(" ", "-")}`,
          client: {
            onTurnStart: (started) =>
              Effect.sync(() => {
                turnId = started.turnId;
              }),
            onRequest: (method, _params, _ctrl, fallback) => {
              if (method === "thread/resume") {
                return Deferred.await(answer).pipe(Effect.andThen(fallback()));
              }
              if (method === "skills/list") {
                return Deferred.await(skills).pipe(Effect.as({ data: [] }));
              }
              return fallback();
            },
          },
        });
        const sent = (request: string) =>
          controller.requests().some(({ method }) => method === request);
        const turn = yield* thread.startTurn("Run a command.");
        yield* TestClock.adjust("1 second");
        const steering = yield* turn
          .steer("Use $deploy too.", {
            modelSelection: {
              ...CODEX_TEST_MODEL_SELECTION,
              options: [{ id: "serviceTier", value: "fast" }],
            },
          })
          .pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
        yield* TestClock.adjust("1 second");
        const resuming = yield* harness.session
          .resumeThread({ providerThread: thread.currentProviderThread() })
          .pipe(Effect.forkChild({ startImmediately: true }));
        yield* TestClock.adjust("1 second");
        yield* Fiber.interrupt(resuming);
        yield* Deferred.succeed(skills, undefined);
        yield* TestClock.adjust("1 second");
        assert.isTrue(sent("skills/list"));
        assert.isFalse(sent("thread/settings/update"));
        assert.isFalse(sent("turn/steer"));
        if (turnState === "ends") {
          yield* controller.completeTurn({
            threadId: nativeThreadId(),
            turnId,
            status: "completed",
          });
          yield* harness.awaitEventOf("turn.terminal");
        }
        yield* Deferred.succeed(answer, undefined);
        yield* TestClock.adjust("1 second");
        assert.equal(Exit.isSuccess(yield* Fiber.join(steering)), turnState === "goes on");
        assert.equal(sent("turn/steer"), turnState === "goes on");
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each([
    "context restore",
    "goal pause for an expired continuation",
    "goal pause asked for while the goal was read",
    "tool call, the request still being waited for",
    "capture of an app's resource",
  ] as const)("sends a %s only once the requests ahead of it are answered", (kind) =>
    Effect.gen(function* () {
      const renamed = yield* Deferred.make<void>();
      const goalRead = yield* Deferred.make<void>();
      let turnId = "";
      const { harness, thread, controller, nativeThreadId } = yield* openCodexHarness({
        scenario: `sent-after-${kind.replaceAll(/[ ,]+/g, "-")}`,
        client: {
          userAgent: "T3 Code/0.156.1",
          onTurnStart: (started) =>
            Effect.sync(() => {
              turnId = started.turnId;
            }),
          onRequest: (method, params, _ctrl, fallback) => {
            const { threadId, name } = params as {
              readonly threadId: string;
              readonly name?: string;
            };
            if (method === "thread/name/set" && name === "New title") {
              return Deferred.await(renamed).pipe(Effect.as({}));
            }
            if (method === "thread/goal/get") {
              return Deferred.await(goalRead).pipe(
                Effect.as({ goal: codexGoal(threadId, "active") }),
              );
            }
            if (method === "thread/goal/set") {
              return Effect.succeed({ goal: codexGoal(threadId, "paused") });
            }
            if (method === "mcpServer/tool/call") return Effect.succeed({ content: [] });
            return fallback();
          },
        },
      });
      const sent = {
        "context restore": "thread/inject_items",
        "goal pause for an expired continuation": "thread/goal/set",
        "goal pause asked for while the goal was read": "thread/goal/set",
        "tool call, the request still being waited for": "mcpServer/tool/call",
        "capture of an app's resource": "mcpServer/resource/read",
      }[kind];
      const wasSent = () => controller.requests().some(({ method }) => method === sent);
      yield* (yield* McpProviderSessions.McpProviderSessions).set({
        environmentId: EnvironmentId.make("test"),
        threadId: thread.threadId,
        providerSessionId: "context-session",
        providerInstanceId: ProviderInstanceId.make("codex"),
        endpoint: "http://127.0.0.1:43123/mcp",
        authorizationHeader: "Bearer test",
        browserToolsAvailable: true,
      });
      const command = kind === "goal pause asked for while the goal was read";
      if (command) {
        yield* thread.startTurn("/goal pause").pipe(Effect.forkChild({ startImmediately: true }));
      } else {
        yield* thread.startTurn("Run a command.");
      }
      yield* TestClock.adjust("1 second");
      yield* thread.applyTitle("New title").pipe(Effect.forkChild({ startImmediately: true }));
      let call: Fiber.Fiber<Exit.Exit<unknown, unknown>> | undefined;
      if (kind === "tool call, the request still being waited for") {
        yield* TestClock.adjust("1 second");
        call = yield* harness.session
          .mcpApps!.callTool({
            providerThread: thread.currentProviderThread(),
            server: "docs",
            tool: "search",
            arguments: {},
          })
          .pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
        yield* TestClock.adjust("1 second");
        assert.isFalse(wasSent());
      }
      // The rename's caller gives up on it.
      yield* TestClock.adjust("15 seconds");
      const threadId = nativeThreadId();
      if (command) {
        yield* Deferred.succeed(goalRead, undefined);
      } else if (kind !== "tool call, the request still being waited for") {
        if (kind === "context restore") {
          yield* controller.emitItem({
            phase: "completed",
            threadId,
            turnId,
            item: { type: "contextCompaction", id: "compact-context" },
          });
        } else if (kind === "capture of an app's resource") {
          yield* controller.emitItem({
            phase: "completed",
            threadId,
            turnId,
            item: {
              type: "mcpToolCall",
              id: "mcp-weather-call",
              server: "weather",
              tool: "get_weather",
              arguments: {},
              mcpAppResourceUri: "ui://weather/forecast",
              status: "completed",
              result: { content: [{ type: "text", text: "Sunny" }] },
            },
          });
        } else {
          yield* controller.emitGoalUpdated({ threadId, turnId, status: "active" });
        }
        yield* controller.completeTurn({ threadId, turnId, status: "completed" });
      }
      // A capture is given 20 seconds.
      yield* TestClock.adjust(kind === "capture of an app's resource" ? "2 seconds" : "2 minutes");
      assert.isFalse(wasSent());
      yield* Deferred.succeed(renamed, undefined);
      yield* TestClock.adjust("15 seconds");
      assert.isTrue(wasSent());
      if (call !== undefined) assert.isTrue(Exit.isSuccess(yield* Fiber.join(call)));
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("sends no pause for a completed goal's turn after the goal hold expired", () =>
    Effect.gen(function* () {
      const renamed = yield* Deferred.make<void>();
      let turnId = "";
      const { thread, controller, nativeThreadId } = yield* openCodexHarness({
        scenario: "orphan-pause-after-expired-hold",
        client: {
          userAgent: "T3 Code/0.156.1",
          onTurnStart: (started) =>
            Effect.sync(() => {
              turnId = started.turnId;
            }),
          onRequest: (method, params, _ctrl, fallback) => {
            const { threadId, name } = params as {
              readonly threadId: string;
              readonly name?: string;
            };
            if (method === "thread/name/set" && name === "New title") {
              return Deferred.await(renamed).pipe(Effect.as({}));
            }
            if (method === "thread/goal/set") {
              return Effect.succeed({ goal: codexGoal(threadId, "paused") });
            }
            if (method === "turn/interrupt") return Effect.succeed({});
            return fallback();
          },
        },
      });
      const sent = (request: string) =>
        controller.requests().some(({ method }) => method === request);
      yield* thread.startTurn("Run a command.");
      yield* TestClock.adjust("1 second");
      const threadId = nativeThreadId();
      yield* thread.applyTitle("New title").pipe(Effect.forkChild({ startImmediately: true }));
      yield* TestClock.adjust("15 seconds");
      yield* controller.emitGoalUpdated({ threadId, turnId, status: "active" });
      yield* controller.completeTurn({ threadId, turnId, status: "completed" });
      // The hold expires after 5 seconds and counts as a stop for the next 10.
      yield* TestClock.adjust("7 seconds");
      yield* controller.emitTurnStarted({ threadId, turnId: "orphan-turn" });
      yield* TestClock.adjust("1 second");
      yield* controller.emitGoalUpdated({ threadId, status: "complete" });
      yield* TestClock.adjust("1 second");
      yield* Deferred.succeed(renamed, undefined);
      yield* TestClock.adjust("15 seconds");
      assert.isFalse(sent("thread/goal/set"));
      assert.isTrue(sent("turn/interrupt"));
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each(["closing", "archived"] as const)(
    "retries a %s thread's resume only once the requests ahead are answered",
    (state) =>
      Effect.gen(function* () {
        const rejected = yield* Deferred.make<void>();
        const injected = yield* Deferred.make<void>();
        let resumes = 0;
        const { harness, thread, controller } = yield* openCodexHarness({
          scenario: `${state}-resume-behind-held-request`,
          client: {
            onRequest: (method, params, _ctrl, fallback) => {
              if (method === "thread/unarchive") return Effect.succeed({});
              if (method === "thread/inject_items") {
                return Deferred.await(injected).pipe(Effect.as({}));
              }
              if (method !== "thread/resume" || (resumes += 1) > 1) return fallback();
              const { threadId } = params as { readonly threadId: string };
              return Deferred.await(rejected).pipe(
                Effect.andThen(
                  Effect.fail(
                    codexRpcError(
                      method,
                      -32600,
                      state === "closing"
                        ? `thread ${threadId} is closing`
                        : `session ${threadId} is archived`,
                    ),
                  ),
                ),
              );
            },
          },
        });
        const unarchived = () =>
          controller.requests().some(({ method }) => method === "thread/unarchive");
        const providerThread = thread.currentProviderThread();
        const resuming = yield* harness.session
          .resumeThread({ providerThread })
          .pipe(Effect.forkChild({ startImmediately: true }));
        yield* TestClock.adjust("1 second");
        const injecting = yield* harness.session.injectHistory!({
          providerThread,
          context: "History",
          messages: [],
        }).pipe(Effect.forkChild({ startImmediately: true }));
        yield* TestClock.adjust("1 second");
        yield* Fiber.interrupt(injecting);
        yield* Deferred.succeed(rejected, undefined);
        yield* TestClock.adjust("15 seconds");
        assert.equal(resumes, 1);
        assert.isFalse(unarchived());
        yield* Deferred.succeed(injected, undefined);
        yield* TestClock.adjust("1 second");
        assert.equal(resumes, 2);
        assert.equal(unarchived(), state === "archived");
        yield* Fiber.join(resuming);
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("fails a tool call ten minutes after the request ahead of it was given up", () =>
    Effect.gen(function* () {
      const busyThread = makeBusyThread();
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: "tool-call-behind-held-thread",
        client: {
          userAgent: "T3 Code/0.156.1",
          onTurnStart: busyThread.onTurnStart,
          onRequest: (method, params, _ctrl, fallback) => {
            const { name } = params as { readonly name?: string };
            return method === "thread/name/set" && name === "New title" ? Effect.never : fallback();
          },
        },
      });
      // Another thread's turn keeps the app-server from being restarted.
      yield* busyThread.start(harness);
      yield* thread.startTurn("Run a command.");
      yield* TestClock.adjust("1 second");
      yield* thread.applyTitle("New title").pipe(Effect.forkChild({ startImmediately: true }));
      yield* TestClock.adjust("1 second");
      const call = yield* harness.session
        .mcpApps!.callTool({
          providerThread: thread.currentProviderThread(),
          server: "docs",
          tool: "search",
          arguments: {},
        })
        .pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
      yield* passBusyTime(controller, 690);
      const exit = call.pollUnsafe();
      assert.isDefined(exit);
      assert.isTrue(Exit.isFailure(yield* Fiber.join(call)));
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each(["is still active", "was paused meanwhile"] as const)(
    "sends an orphan goal turn's delayed pause when the goal %s",
    (goalState) =>
      Effect.gen(function* () {
        const renamed = yield* Deferred.make<void>();
        const { thread, controller, nativeThreadId } = yield* openCodexHarness({
          scenario: `orphan-pause-${goalState.replaceAll(" ", "-")}`,
          client: {
            userAgent: "T3 Code/0.156.1",
            onRequest: (method, params, _ctrl, fallback) => {
              const { threadId, name } = params as {
                readonly threadId: string;
                readonly name?: string;
              };
              if (method === "thread/name/set" && name === "New title") {
                return Deferred.await(renamed).pipe(Effect.as({}));
              }
              if (method === "thread/goal/set") {
                return Effect.succeed({ goal: codexGoal(threadId, "paused") });
              }
              if (method === "turn/interrupt") return Effect.succeed({});
              return fallback();
            },
          },
        });
        const sent = (request: string) =>
          controller.requests().some(({ method }) => method === request);
        yield* thread.turn("Run a command.");
        const threadId = nativeThreadId();
        yield* thread.applyTitle("New title").pipe(Effect.forkChild({ startImmediately: true }));
        yield* TestClock.adjust("15 seconds");
        yield* controller.emitGoalUpdated({ threadId, status: "active" });
        yield* controller.emitTurnStarted({ threadId, turnId: "orphan-turn" });
        yield* TestClock.adjust("1 second");
        if (goalState === "was paused meanwhile") {
          yield* controller.emitGoalUpdated({ threadId, status: "paused" });
          yield* TestClock.adjust("1 second");
        }
        assert.isFalse(sent("thread/goal/set"));
        yield* Deferred.succeed(renamed, undefined);
        yield* TestClock.adjust("1 second");
        assert.equal(
          sent("thread/goal/set"),
          goalState === "is still active",
          controller
            .requests()
            .map(({ method }) => method)
            .join(),
        );
        assert.isTrue(sent("turn/interrupt"));
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  // Each of these stops waiting on a time limit, and Codex still holds the thread's queue for it.
  it.effect.each([
    { gaveUp: "a goal pause by Stop", held: "thread/goal/set" },
    { gaveUp: "an expired goal pause", held: "thread/goal/set" },
    { gaveUp: "a rename", held: "thread/name/set" },
    { gaveUp: "a context restore", held: "thread/inject_items" },
    { gaveUp: "a terminal termination", held: "thread/backgroundTerminals/terminate" },
    { gaveUp: "a terminal check", held: "thread/backgroundTerminals/list" },
    { gaveUp: "an exited command check", held: "thread/backgroundTerminals/list" },
  ] as const)("sends no resume behind $gaveUp nobody waits for", ({ gaveUp, held }) =>
    Effect.gen(function* () {
      const answer = yield* Deferred.make<void>();
      let terminateSent = false;
      const { harness, thread, controller, nativeThreadId } = yield* openCodexHarness({
        scenario: `queue-held-by-${gaveUp.replaceAll(" ", "-")}`,
        client: {
          userAgent: "T3 Code/0.156.1",
          onTurnStart: ({ threadId, turnId, controller }) =>
            Effect.gen(function* () {
              if (gaveUp === "a context restore") {
                yield* controller.emitItem({
                  phase: "completed",
                  threadId,
                  turnId,
                  item: { type: "contextCompaction", id: "compact-context" },
                });
                yield* controller.completeTurn({ threadId, turnId, status: "completed" });
              }
              if (gaveUp === "an expired goal pause") {
                yield* controller.emitGoalUpdated({ threadId, turnId, status: "active" });
                yield* controller.completeTurn({ threadId, turnId, status: "completed" });
              }
              if (gaveUp.startsWith("a terminal") || gaveUp === "an exited command check") {
                yield* controller.emitCommand({
                  threadId,
                  turnId,
                  id: "running-command",
                  command: "sleep 999999",
                  processId: "4242",
                  status: "inProgress",
                });
                yield* controller.completeTurn({ threadId, turnId, status: "completed" });
              }
            }),
          onRequest: (method, params, _ctrl, fallback) => {
            const live = Effect.succeed({ data: [{ processId: "4242" }], nextCursor: null });
            if (
              method === "thread/backgroundTerminals/terminate" &&
              gaveUp === "a terminal check"
            ) {
              terminateSent = true;
              return Effect.succeed({ terminated: false });
            }
            // A command whose terminal Codex still lists stays running after its turn.
            if (method === "thread/backgroundTerminals/list") {
              if (gaveUp === "a terminal termination") return live;
              if (gaveUp === "a terminal check" && !terminateSent) return live;
            }
            if (method !== held) return fallback();
            const { threadId, name } = params as {
              readonly threadId: string;
              readonly name?: string;
            };
            // The turn's start names the thread too.
            if (held === "thread/name/set" && name !== "New title") return fallback();
            return Deferred.await(answer).pipe(
              Effect.as(
                held === "thread/goal/set"
                  ? { goal: codexGoal(threadId, "paused", 10) }
                  : held === "thread/backgroundTerminals/list"
                    ? { data: [], nextCursor: null }
                    : held === "thread/backgroundTerminals/terminate"
                      ? { terminated: true }
                      : {},
              ),
            );
          },
        },
      });
      yield* (yield* McpProviderSessions.McpProviderSessions).set({
        environmentId: EnvironmentId.make("test"),
        threadId: thread.threadId,
        providerSessionId: "context-session",
        providerInstanceId: ProviderInstanceId.make("codex"),
        endpoint: "http://127.0.0.1:43123/mcp",
        authorizationHeader: "Bearer test",
        browserToolsAvailable: true,
      });
      const turn = yield* thread.startTurn("Run a command.");
      yield* TestClock.adjust("1 second");
      if (gaveUp === "a rename") {
        yield* thread.applyTitle("New title").pipe(Effect.forkChild({ startImmediately: true }));
      }
      if (gaveUp === "a goal pause by Stop") {
        yield* controller.emitGoalUpdated({ threadId: nativeThreadId(), status: "active" });
        yield* TestClock.adjust("1 second");
      }
      if (gaveUp === "a goal pause by Stop" || gaveUp.startsWith("a terminal")) {
        const providerTurnId = yield* turn.providerTurnId;
        assert.isDefined(providerTurnId);
        yield* harness.session
          .interruptTurn({
            providerThread: thread.currentProviderThread(),
            providerTurnId: providerTurnId!,
            requestRuntimeRestart: true,
          })
          .pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
      }
      yield* TestClock.adjust("30 seconds");
      assert.isTrue(controller.requests().some(({ method }) => method === held));
      // Neither check calls the thread idle, so it is not unloaded behind the held request.
      assert.isTrue(yield* harness.session.hasPendingBackgroundWork!);
      assert.isTrue(
        yield* harness.session.hasPendingBackgroundWorkForThread!(thread.currentProviderThread()),
      );
      const before = controller.requests().length;
      const resumed = () =>
        controller
          .requests()
          .slice(before)
          .some(({ method }) => method === "thread/resume");
      yield* harness.session
        .resumeThread({ providerThread: thread.currentProviderThread() })
        .pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
      yield* TestClock.adjust("1 second");
      assert.isFalse(resumed());
      yield* Deferred.succeed(answer, undefined);
      yield* TestClock.adjust("1 second");
      assert.isTrue(resumed());
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("sends no turn/start behind a request given up on while the prompt was offered", () =>
    Effect.gen(function* () {
      const offered = yield* Deferred.make<void>();
      const answer = yield* Deferred.make<void>();
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: "queue-taken-during-offer",
        client: {
          onRequest: (method, _params, _ctrl, fallback) =>
            method === "thread/resume"
              ? Deferred.await(answer).pipe(Effect.andThen(fallback()))
              : fallback(),
        },
      });
      const started = () => controller.requests().some(({ method }) => method === "turn/start");
      const starting = yield* thread
        .startTurn("Run a command.", { onPromptOffer: Deferred.await(offered) })
        .pipe(Effect.forkChild({ startImmediately: true }));
      yield* TestClock.adjust("1 second");
      const resuming = yield* harness.session
        .resumeThread({ providerThread: thread.currentProviderThread() })
        .pipe(Effect.forkChild({ startImmediately: true }));
      yield* TestClock.adjust("1 second");
      yield* Fiber.interrupt(resuming);
      yield* Deferred.succeed(offered, undefined);
      yield* TestClock.adjust("1 second");
      assert.isFalse(started());
      yield* Deferred.succeed(answer, undefined);
      yield* Fiber.join(starting);
      assert.isTrue(started());
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("compacts behind a request given up on while an orphan turn ended", () =>
    Effect.gen(function* () {
      const answer = yield* Deferred.make<void>();
      let holdResume = false;
      const { harness, thread, controller, nativeThreadId } = yield* stopTurnThatNeverEnds(
        "queue-taken-before-compact",
        () => Effect.never,
        undefined,
        (method, _params, _ctrl, fallback) =>
          method === "thread/resume" && holdResume
            ? Deferred.await(answer).pipe(Effect.andThen(fallback()))
            : fallback(),
      );
      const compacted = () =>
        controller.requests().some(({ method }) => method === "thread/compact/start");
      const compacting = yield* thread.compact().pipe(Effect.forkChild({ startImmediately: true }));
      yield* TestClock.adjust("1 second");
      holdResume = true;
      const resuming = yield* harness.session
        .resumeThread({ providerThread: thread.currentProviderThread() })
        .pipe(Effect.forkChild({ startImmediately: true }));
      yield* TestClock.adjust("1 second");
      yield* Fiber.interrupt(resuming);
      yield* controller.completeTurn({
        threadId: nativeThreadId(),
        turnId: "slow-turn",
        status: "interrupted",
      });
      yield* TestClock.adjust("1 second");
      assert.isFalse(compacted());
      yield* Deferred.succeed(answer, undefined);
      yield* Fiber.join(compacting);
      assert.isTrue(compacted());
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each([
    "its subagents were stopped",
    "the thread was read",
    "its history was paged",
  ] as const)("rolls back behind a request given up on while %s", (during) =>
    Effect.gen(function* () {
      const stopping = during === "its subagents were stopped";
      const heldMethod = {
        "its subagents were stopped": "turn/interrupt",
        "the thread was read": "thread/read",
        "its history was paged": "thread/turns/list",
      }[during];
      const step = yield* Deferred.make<void>();
      const answer = yield* Deferred.make<void>();
      let holdStep = false;
      let holdResume = false;
      const { harness, thread, controller, nativeThreadId } = yield* openCodexHarness({
        scenario: `queue-taken-during-rollback-${heldMethod.replaceAll("/", "-")}`,
        client: {
          onTurnStart: ({ threadId, turnId, controller }) =>
            Effect.gen(function* () {
              if (stopping) {
                yield* controller.emitSubagentStarted({
                  parentThreadId: threadId,
                  parentTurnId: turnId,
                  childThreadId: "child-of-rollback",
                  childTurnId: "child-turn-running",
                });
              }
              yield* controller.completeTurn({ threadId, turnId, status: "completed" });
            }),
          onRequest: (method, _params, _ctrl, fallback) => {
            if (method === "thread/resume" && holdResume) {
              return Deferred.await(answer).pipe(Effect.andThen(fallback()));
            }
            const reply =
              method === "thread/turns/list"
                ? Effect.succeed({
                    data: [
                      { id: "fake-codex-turn-1", items: [], status: "completed", error: null },
                    ],
                    nextCursor: null,
                  })
                : fallback();
            return method === heldMethod && holdStep
              ? Deferred.await(step).pipe(Effect.andThen(reply))
              : reply;
          },
        },
      });
      yield* thread.turn("Spawn.");
      const rootTurn = makeSourceTurn({
        id: "provider-turn-root",
        ordinal: 1,
        nativeId: "fake-codex-turn-1",
        providerThreadId: thread.currentProviderThread().id,
        now: yield* DateTime.now,
      });
      const next = stopping ? "thread/read" : "thread/revert";
      const before = controller.requests().length;
      const sentNext = () =>
        controller
          .requests()
          .slice(before)
          .some(
            ({ method, params }) =>
              method === next &&
              (params as { readonly threadId?: string }).threadId === nativeThreadId(),
          );
      holdStep = true;
      yield* thread
        .rollback(
          { type: "thread_start", checkpointId: CheckpointId.make("cp-1"), appRunOrdinal: 0 },
          [rootTurn],
        )
        .pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
      yield* TestClock.adjust("1 second");
      holdResume = true;
      const resuming = yield* harness.session
        .resumeThread({ providerThread: thread.currentProviderThread() })
        .pipe(Effect.forkChild({ startImmediately: true }));
      yield* TestClock.adjust("1 second");
      yield* Fiber.interrupt(resuming);
      yield* Deferred.succeed(step, undefined);
      yield* TestClock.adjust("1 second");
      assert.isFalse(sentNext());
      yield* Deferred.succeed(answer, undefined);
      yield* TestClock.adjust("1 second");
      assert.isTrue(sentNext());
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("pauses a restarted goal behind a read of it that was given up on", () =>
    Effect.gen(function* () {
      const read = yield* Deferred.make<void>();
      const busyThread = makeBusyThread();
      const { harness, thread, controller, nativeThreadId } = yield* openCodexHarness({
        scenario: "pause-behind-abandoned-read",
        client: {
          onTurnStart: busyThread.onTurnStart,
          onRequest: (method, params, _ctrl, fallback) => {
            const { threadId } = params as { readonly threadId: string };
            if (method === "thread/goal/get") {
              return Deferred.await(read).pipe(
                Effect.as({ goal: codexGoal(threadId, "active", 10) }),
              );
            }
            if (method === "thread/goal/set") {
              return Effect.succeed({ goal: codexGoal(threadId, "paused", 10) });
            }
            return fallback();
          },
        },
      });
      yield* busyThread.start(harness);
      const restartRunId = RunId.make("run-restart-continuation");
      yield* thread.resume({ restartContinuationRunId: restartRunId });
      const paused = () => controller.requests().some(({ method }) => method === "thread/goal/set");
      yield* harness.session.endRestartLoad!({
        providerThread: thread.currentProviderThread(),
        runId: restartRunId,
      }).pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
      yield* TestClock.adjust("1 second");
      // Codex reports the goal while the read of it is unanswered.
      yield* controller.emitGoalUpdated({ threadId: nativeThreadId(), status: "active" });
      yield* passBusyTime(controller, 720);
      assert.isFalse(paused());
      yield* Deferred.succeed(read, undefined);
      yield* TestClock.adjust("1 second");
      assert.isTrue(paused());
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("keeps waiting for a request given up on while a caller already waits", () =>
    Effect.gen(function* () {
      const answers = [yield* Deferred.make<void>(), yield* Deferred.make<void>()] as const;
      let resumes = 0;
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: "given-up-while-waiting",
        client: {
          onRequest: (method, _params, _ctrl, fallback) => {
            const answer = method === "thread/resume" ? answers[resumes++] : undefined;
            return answer === undefined
              ? fallback()
              : Deferred.await(answer).pipe(Effect.andThen(fallback()));
          },
        },
      });
      const resume = harness.session
        .resumeThread({ providerThread: thread.currentProviderThread() })
        .pipe(Effect.forkChild({ startImmediately: true }));
      const first = yield* resume;
      const second = yield* resume;
      yield* TestClock.adjust("1 second");
      yield* Fiber.interrupt(first);
      // A request that checks the thread's queue once.
      const reading = yield* harness.session
        .mcpApps!.readResource({
          providerThread: thread.currentProviderThread(),
          server: "docs",
          uri: "docs://readme",
        })
        .pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
      yield* TestClock.adjust("1 second");
      yield* Fiber.interrupt(second);
      const sent = () =>
        controller.requests().some(({ method }) => method === "mcpServer/resource/read");
      yield* Deferred.succeed(answers[0], undefined);
      yield* TestClock.adjust("1 second");
      assert.equal(resumes, 2);
      assert.isFalse(sent());
      yield* Deferred.succeed(answers[1], undefined);
      yield* Fiber.join(reading);
      assert.isTrue(sent());
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("keeps a goal resuming on wake when its activation is skipped", () =>
    Effect.gen(function* () {
      let turnStarts = 0;
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: "goal-wake-activation-skipped",
        client: {
          onRequest: (method, params, ctrl, fallback) => {
            const { threadId, status } = params as {
              readonly threadId: string;
              readonly status?: string;
            };
            if (method === "thread/goal/get") {
              return Effect.succeed({ goal: codexGoal(threadId, "paused", 10) });
            }
            if (method === "thread/goal/set") {
              return Effect.succeed({ goal: codexGoal(threadId, status ?? "paused", 10) });
            }
            return method === "turn/start" && (turnStarts += 1) === 2
              ? ctrl
                  .emitTurnStarted({ threadId, turnId: "announced-turn" })
                  .pipe(Effect.andThen(Effect.never))
              : fallback();
          },
        },
      });
      const turnInput = (yield* thread.startTurn("First")).input;
      yield* TestClock.adjust("1 second");
      const starting = yield* harness.session
        .startTurn({
          ...turnInput,
          runId: RunId.make("run-wake-skipped"),
          attemptId: RunAttemptId.make("attempt-wake-skipped"),
          rootNodeId: NodeId.make("node-wake-skipped"),
          runOrdinal: 2,
          providerTurnOrdinal: 2,
          providerThread: {
            ...thread.currentProviderThread(),
            goal: {
              objective,
              status: "paused" as const,
              tokensUsed: 10,
              tokenBudget: null,
              timeUsedSeconds: 3,
              resumeOnWake: true as const,
            },
          },
        })
        .pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
      yield* passBusyTime(controller, 660);
      assert.isTrue(Exit.isSuccess(yield* Fiber.join(starting)));
      assert.isFalse(
        controller
          .requests()
          .some(
            (request) =>
              request.method === "thread/goal/set" &&
              (request.params as { readonly status?: string }).status === "active",
          ),
      );
      assert.isTrue(
        harness.eventsOf("provider_thread.updated").at(-1)?.providerThread.goal?.resumeOnWake,
      );
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("releases a resume's goal-update hold when reading the answer throws", () =>
    Effect.gen(function* () {
      const { harness, thread, controller, nativeThreadId } = yield* openCodexHarness({
        scenario: "resume-bad-timestamp",
        client: {
          onRequest: (method, _params, _ctrl, fallback) =>
            method === "thread/resume"
              ? fallback().pipe(
                  Effect.map((response) => {
                    const resumed = response as { readonly thread: object };
                    // In range for the schema, past what a date can hold.
                    return { ...resumed, thread: { ...resumed.thread, updatedAt: 9e12 } };
                  }),
                )
              : fallback(),
        },
      });
      const exit = yield* harness.session
        .resumeThread({ providerThread: thread.currentProviderThread() })
        .pipe(Effect.exit);
      assert.isTrue(Exit.isFailure(exit));
      yield* controller.emitGoalUpdated({ threadId: nativeThreadId(), status: "active" });
      yield* TestClock.adjust("1 second");
      assert.isTrue(
        harness
          .eventsOf("provider_thread.updated")
          .some((event) => event.providerThread.goal?.status === "active"),
      );
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each(["a turn it runs", "a turn about to continue"] as const)(
    "does not restart under %s when a message times out on its thread's queue",
    (work) =>
      Effect.gen(function* () {
        let turnId = "";
        const { harness, thread, controller, nativeThreadId } = yield* openCodexHarness({
          scenario: `queue-timeout-${work.replaceAll(" ", "-")}`,
          client: {
            onTurnStart: (started) =>
              Effect.sync(() => {
                turnId = started.turnId;
              }),
            onRequest: (method, _params, _ctrl, fallback) =>
              method === "thread/resume" ? Effect.never : fallback(),
          },
        });
        yield* thread.startTurn("Run a command.");
        const resuming = yield* harness.session
          .resumeThread({ providerThread: thread.currentProviderThread() })
          .pipe(Effect.forkChild({ startImmediately: true }));
        yield* TestClock.adjust("1 second");
        yield* Fiber.interrupt(resuming);
        const exited = yield* watchExit(harness);
        const waiting = yield* harness.session.injectHistory!({
          providerThread: thread.currentProviderThread(),
          context: "Historical conversation",
          messages: [],
        }).pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
        // The queue wait ends at 10 minutes, just after this.
        yield* passBusyTime(controller, 570);
        yield* TestClock.adjust("29 seconds");
        if (work === "a turn about to continue") {
          const threadId = nativeThreadId();
          yield* controller.emitGoalUpdated({ threadId, turnId, status: "active" });
          yield* controller.completeTurn({ threadId, turnId, status: "completed" });
        }
        yield* TestClock.adjust("2 seconds");
        assert.isTrue(Exit.isFailure(yield* Fiber.join(waiting)));
        assert.isUndefined(exited.pollUnsafe());
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("does not count a tool call queued behind a resume its caller then gave up on", () =>
    Effect.gen(function* () {
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: "tool-call-behind-resume",
        client: {
          onRequest: (method, _params, _ctrl, fallback) =>
            method === "thread/resume" || method === "mcpServer/tool/call"
              ? Effect.never
              : fallback(),
        },
      });
      const resuming = yield* harness.session
        .resumeThread({ providerThread: thread.currentProviderThread() })
        .pipe(Effect.forkChild({ startImmediately: true }));
      yield* TestClock.adjust("1 second");
      yield* harness.session
        .mcpApps!.callTool({
          providerThread: thread.currentProviderThread(),
          server: "docs",
          tool: "search",
          arguments: {},
        })
        .pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
      yield* TestClock.adjust("1 second");
      yield* Fiber.interrupt(resuming);
      const exited = yield* watchExit(harness);
      yield* passBusyTime(controller, 660);
      assert.isDefined(exited.pollUnsafe());
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("counts the restart-load pause that outlives its call as work", () =>
    Effect.gen(function* () {
      const answer = yield* Deferred.make<void>();
      let pausing = "";
      const { harness, thread, controller, nativeThreadId } = yield* openCodexHarness({
        scenario: "detached-pause",
        client: {
          onRequest: (method, params, _ctrl, fallback) => {
            const { threadId } = params as { readonly threadId: string };
            if (method === "thread/goal/set") return Effect.never;
            if (method !== "turn/start") return fallback();
            return threadId === pausing
              ? Deferred.await(answer).pipe(Effect.andThen(fallback()))
              : Effect.never;
          },
        },
      });
      pausing = nativeThreadId();
      const restartRunId = RunId.make("run-restart-continuation");
      yield* thread.resume({ restartContinuationRunId: restartRunId });
      yield* controller.emitGoalUpdated({ threadId: pausing, status: "active" });
      const other = yield* harness.ensureThread({ threadId: ThreadId.make("thread-other") });
      yield* stopStuckStart(other);
      const exited = yield* watchExit(harness);
      const starting = yield* thread
        .startTurn("Continue where you left off.", {
          runId: restartRunId,
          restartContinuationOfRunId: RunId.make("run-before-restart"),
        })
        .pipe(Effect.forkChild({ startImmediately: true }));
      yield* TestClock.adjust("1 second");
      yield* Fiber.interrupt(starting);
      yield* harness.session.endRestartLoad!({
        providerThread: thread.currentProviderThread(),
        runId: restartRunId,
      });
      yield* passBusyTime(controller, 570);
      yield* Deferred.succeed(answer, undefined);
      yield* TestClock.adjust("1 second");
      assert.isDefined(controller.requests().find(({ method }) => method === "thread/goal/set"));
      // The other thread's check falls while the pause waits for its answer.
      yield* passBusyTime(controller, 60);
      assert.isUndefined(exited.pollUnsafe());
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each(["image", "tool"] as const)(
    "keeps the app-server for a finished turn's unfinished %s on the stuck thread",
    (deliverable) =>
      Effect.gen(function* () {
        const { stuck, onRequest } = makeStuckStarts();
        let first = { threadId: "", turnId: "" };
        const { harness, thread, controller } = yield* openCodexHarness({
          scenario: `own-unfinished-${deliverable}`,
          client: {
            onRequest,
            onTurnStart: (turn) =>
              Effect.sync(() => {
                first = { threadId: turn.threadId, turnId: turn.turnId };
              }),
          },
        });
        yield* thread.startTurn("Make something.");
        yield* TestClock.adjust("1 second");
        yield* controller.emitItem({
          phase: "started",
          ...first,
          item:
            deliverable === "image"
              ? {
                  type: "imageGeneration",
                  id: "slow-image",
                  revisedPrompt: "A friendly green tree",
                  transparentBackground: true,
                  status: "inProgress",
                  result: "",
                }
              : {
                  type: "dynamicToolCall",
                  id: "persistent-monitor",
                  namespace: "grok",
                  tool: "monitor",
                  status: "inProgress",
                  arguments: { persistent: true, command: "tail -f" },
                },
        });
        yield* controller.completeTurn({ ...first, status: "completed" });
        yield* harness.awaitEventOf("turn.terminal");
        const exited = yield* watchExit(harness);
        stuck.on = true;
        yield* stopStuckStart(thread);
        yield* passBusyTime(controller, 660);
        assert.isUndefined(exited.pollUnsafe());
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("sends a waiting message if the queue moves while it looks for dev servers", () =>
    Effect.gen(function* () {
      const scanned = yield* Deferred.make<void>();
      const answer = yield* Deferred.make<void>();
      let scans = 0;
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: "queue-moves-during-scan",
        hasAgentServerForThreads: () =>
          Effect.sync(() => scans++).pipe(
            Effect.andThen(Deferred.await(scanned)),
            Effect.as(false),
          ),
        client: {
          onRequest: (method, _params, _ctrl, fallback) =>
            method === "thread/resume"
              ? Deferred.await(answer).pipe(Effect.andThen(fallback()))
              : fallback(),
        },
      });
      yield* harness.ensureThread({ threadId: ThreadId.make("thread-other") });
      const resuming = yield* harness.session
        .resumeThread({ providerThread: thread.currentProviderThread() })
        .pipe(Effect.forkChild({ startImmediately: true }));
      yield* TestClock.adjust("1 second");
      yield* Fiber.interrupt(resuming);
      const exited = yield* watchExit(harness);
      const starting = yield* thread
        .startTurn("Are you there?")
        .pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
      yield* passBusyTime(controller, 630);
      // The resume's watcher and the waiting message are both looking.
      assert.equal(scans, 2);
      yield* Deferred.succeed(answer, undefined);
      yield* TestClock.adjust("1 second");
      yield* Deferred.succeed(scanned, undefined);
      yield* TestClock.adjust("1 second");
      assert.isUndefined(exited.pollUnsafe());
      assert.isTrue(Exit.isSuccess(yield* Fiber.join(starting)));
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("does not restart for an orphan turn that ends while it looks for dev servers", () =>
    Effect.gen(function* () {
      const scanning = yield* Deferred.make<void>();
      const scanned = yield* Deferred.make<void>();
      const { harness, thread, controller, nativeThreadId } = yield* stopTurnThatNeverEnds(
        "orphan-ends-during-scan",
        () => Effect.never,
        undefined,
        undefined,
        () =>
          Deferred.succeed(scanning, undefined).pipe(
            Effect.andThen(Deferred.await(scanned)),
            Effect.as(false),
          ),
      );
      yield* harness.ensureThread({ threadId: ThreadId.make("thread-other") });
      const exited = yield* watchExit(harness);
      yield* thread
        .startTurn("Are you there?")
        .pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
      yield* passBusyTime(controller, 150);
      yield* Deferred.await(scanning);
      yield* controller.completeTurn({
        threadId: nativeThreadId(),
        turnId: "slow-turn",
        status: "interrupted",
      });
      yield* TestClock.adjust("1 second");
      yield* Deferred.succeed(scanned, undefined);
      yield* TestClock.adjust("1 second");
      assert.isUndefined(exited.pollUnsafe());
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("stops counting an expired request at the limit and then logs every tenth minute", () =>
    Effect.gen(function* () {
      let logged = 0;
      const logger = Logger.make(({ message }) => {
        if (String(message).includes("codex-app-server-request-unanswered")) logged++;
      });
      const busyThread = makeBusyThread();
      const { stuck, onRequest } = makeStuckStarts();
      yield* Effect.gen(function* () {
        const { harness, thread, controller, hasPendingBackgroundWork } = yield* openCodexHarness({
          scenario: "expiry-boundaries",
          client: { onRequest, onTurnStart: busyThread.onTurnStart },
        });
        yield* busyThread.start(harness);
        stuck.on = true;
        const starting = yield* thread
          .startTurn("Run a command.")
          .pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
        yield* passBusyTime(controller, 600);
        assert.isTrue(Exit.isFailure(yield* Fiber.join(starting)));
        assert.isFalse(yield* hasPendingBackgroundWork);
        // Minutes 2 to 10.
        assert.equal(logged, 9);
        yield* passBusyTime(controller, 570);
        assert.equal(logged, 9);
        yield* passBusyTime(controller, 30);
        assert.equal(logged, 10);
      }).pipe(Effect.provide(Logger.layer([logger])));
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("fails an announced turn's start when a silent app-server is retired", () =>
    Effect.gen(function* () {
      const { harness, thread } = yield* openCodexHarness({
        scenario: "announced-then-silent",
        client: {
          onRequest: (method, params, ctrl, fallback) => {
            const { threadId } = params as { readonly threadId: string };
            if (method === "thread/loaded/list") return Effect.never;
            return method === "turn/start"
              ? ctrl
                  .emitTurnStarted({ threadId, turnId: "announced-turn" })
                  .pipe(Effect.andThen(Effect.never))
              : fallback();
          },
        },
      });
      const exited = yield* watchExit(harness);
      const starting = yield* thread
        .startTurn("Run a command.")
        .pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
      yield* TestClock.adjust("5 minutes");
      assert.isDefined(exited.pollUnsafe());
      assert.isTrue(Exit.isFailure(yield* Fiber.join(starting)));
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("counts a tool call behind a request that can still be answered", () =>
    Effect.gen(function* () {
      const { stuck, onRequest } = makeStuckStarts();
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: "tool-call-behind-fresh-resume",
        client: {
          onRequest: (method, params, ctrl, fallback) =>
            method === "thread/resume" || method === "mcpServer/tool/call"
              ? Effect.never
              : onRequest(method, params, ctrl, fallback),
        },
      });
      const other = yield* harness.ensureThread({ threadId: ThreadId.make("thread-other") });
      stuck.on = true;
      yield* stopStuckStart(other);
      const exited = yield* watchExit(harness);
      yield* passBusyTime(controller, 570);
      const resuming = yield* harness.session
        .resumeThread({ providerThread: thread.currentProviderThread() })
        .pipe(Effect.forkChild({ startImmediately: true }));
      yield* TestClock.adjust("1 second");
      yield* harness.session
        .mcpApps!.callTool({
          providerThread: thread.currentProviderThread(),
          server: "docs",
          tool: "search",
          arguments: {},
        })
        .pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
      yield* TestClock.adjust("1 second");
      yield* Fiber.interrupt(resuming);
      // The other thread's check falls while the resume is under a minute old.
      yield* passBusyTime(controller, 60);
      assert.isUndefined(exited.pollUnsafe());
      yield* passBusyTime(controller, 120);
      assert.isDefined(exited.pollUnsafe());
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("counts a tool call sent while a config read is stuck on its thread", () =>
    Effect.gen(function* () {
      let hold = false;
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: "tool-call-beside-config-read",
        client: {
          onRequest: (method, _params, _ctrl, fallback) =>
            method === "mcpServer/tool/call" || (hold && method === "config/read")
              ? Effect.never
              : fallback(),
        },
      });
      hold = true;
      yield* harness.session
        .resumeThread({ providerThread: thread.currentProviderThread() })
        .pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
      yield* TestClock.adjust("1 second");
      yield* harness.session
        .mcpApps!.callTool({
          providerThread: thread.currentProviderThread(),
          server: "docs",
          tool: "search",
          arguments: {},
        })
        .pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
      const exited = yield* watchExit(harness);
      yield* passBusyTime(controller, 660);
      // Codex does not queue config/read on the thread, so the tool is running.
      assert.isUndefined(exited.pollUnsafe());
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  // An interrupt that names no turn stops whatever the thread runs, so a turn T3 was never told of
  // ends without being found. An idle thread gets none: it would cancel MCP server startup.
  it.effect.each([
    "answered",
    "still unanswered",
    "idle",
    "not saved",
    "unloaded since the read",
    "in error",
    "not read",
    "read without a status",
    "not answered for",
  ] as const)(
    "interrupts the thread before starting after a stopped turn with no known outcome: %s",
    (state) =>
      Effect.gen(function* () {
        const failed = yield* Deferred.make<void>();
        const sent: Array<string> = [];
        const interrupts: Array<string> = [];
        const { harness, thread } = yield* openCodexHarness({
          scenario: `unknown-turn-${state.replaceAll(" ", "-")}`,
          client: {
            onRequest: (method, params, _ctrl, fallback) => {
              if (method === "turn/interrupt") {
                const { threadId, turnId } = params as {
                  readonly threadId: string;
                  readonly turnId: string;
                };
                sent.push(method);
                interrupts.push(turnId);
                if (state === "unloaded since the read") {
                  return Effect.fail(
                    codexRpcError(method, -32_600, `thread not found: ${threadId}`),
                  );
                }
                return state === "not answered for" && interrupts.length === 1
                  ? Effect.fail(codexRpcError(method, -32_603, "Interrupt failed"))
                  : Effect.succeed({});
              }
              if (method === "thread/read") {
                if (state === "not saved") {
                  return Effect.fail(codexRpcError(method, -32_600, "thread not loaded: abc"));
                }
                // Every read fails, which must not block the thread.
                if (state === "not read") {
                  return Effect.fail(codexRpcError(method, -32_603, "Read failed"));
                }
                if (state === "read without a status") return Effect.succeed({ thread: {} });
                if (state === "in error") {
                  return Effect.succeed({ thread: { status: { type: "systemError" } } });
                }
                return state === "idle" ? fallback() : Effect.succeed(activeThreadRead);
              }
              if (method !== "turn/start") return fallback();
              sent.push(method);
              if (sent.length !== 1) return fallback();
              return Deferred.await(failed).pipe(
                Effect.andThen(
                  Effect.fail(
                    new CodexError.CodexAppServerProtocolParseError({
                      operation: "decode-response-payload",
                      method,
                    }),
                  ),
                ),
              );
            },
          },
        });
        const starting = yield* thread
          .startTurn("Run a command.")
          .pipe(Effect.forkChild({ startImmediately: true }));
        yield* TestClock.adjust("1 second");
        yield* Fiber.interrupt(starting);
        if (state !== "still unanswered") yield* Deferred.succeed(failed, undefined);
        yield* TestClock.adjust("1 second");
        // Unsubscribing does not end a turn, so an unload changes nothing here.
        yield* harness.session.unloadThread!({ providerThread: thread.currentProviderThread() });
        yield* harness.session.resumeThread({ providerThread: thread.currentProviderThread() });
        const first = yield* pastSettle(thread.turn("Again").pipe(Effect.exit));
        const blocked = state === "not answered for";
        const nothingRuns = state === "idle" || state === "not saved";
        assert.deepEqual(interrupts, nothingRuns ? [] : [""]);
        assert.equal(Exit.isSuccess(first), !blocked);
        if (blocked) {
          assert.equal(sent.filter((method) => method === "turn/start").length, 1);
          yield* pastSettle(thread.turn("Once more"));
          assert.deepEqual(sent.slice(-2), ["turn/interrupt", "turn/start"]);
        } else {
          assert.deepEqual(
            sent,
            nothingRuns
              ? ["turn/start", "turn/start"]
              : ["turn/start", "turn/interrupt", "turn/start"],
          );
        }
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  // The prompt of a stopped start can join an earlier run's turn, which this Stop does not end.
  it.effect("leaves an earlier run's turn alone after a stopped turn with no known outcome", () =>
    Effect.gen(function* () {
      const failed = yield* Deferred.make<void>();
      let turnStarts = 0;
      const { thread, controller } = yield* openCodexHarness({
        scenario: "unknown-turn-beside-earlier",
        client: {
          onTurnStart: () => Effect.void,
          onRequest: (method, _params, _ctrl, fallback) => {
            if (method === "thread/read") return Effect.succeed(activeThreadRead);
            if (method !== "turn/start" || (turnStarts += 1) !== 2) return fallback();
            return Deferred.await(failed).pipe(
              Effect.andThen(
                Effect.fail(
                  new CodexError.CodexAppServerProtocolParseError({
                    operation: "decode-response-payload",
                    method,
                  }),
                ),
              ),
            );
          },
        },
      });
      yield* thread.startTurn("Run a command.");
      yield* TestClock.adjust("1 second");
      const joining = yield* thread
        .startTurn("And this one.")
        .pipe(Effect.forkChild({ startImmediately: true }));
      yield* TestClock.adjust("1 second");
      yield* Fiber.interrupt(joining);
      yield* Deferred.succeed(failed, undefined);
      yield* TestClock.adjust("1 second");
      yield* pastSettle(thread.startTurn("Again"));
      assert.equal(turnStarts, 3);
      assert.isEmpty(controller.requests().filter(({ method }) => method === "turn/interrupt"));
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each(["thread/read", "turn/interrupt"] as const)(
    "holds the thread behind a %s given up on after a stopped turn",
    (held) =>
      Effect.gen(function* () {
        const failed = yield* Deferred.make<void>();
        const answer = yield* Deferred.make<void>();
        const busyThread = makeBusyThread();
        let requests = 0;
        let holdStart = false;
        const { harness, thread, controller } = yield* openCodexHarness({
          scenario: `unknown-turn-unanswered-${held.replace("/", "-")}`,
          client: {
            onTurnStart: busyThread.onTurnStart,
            onRequest: (method, _params, _ctrl, fallback) => {
              const done = method === "thread/read" ? activeThreadRead : {};
              if (method === held) {
                requests += 1;
                return Deferred.await(answer).pipe(Effect.as(done));
              }
              if (method === "thread/read" || method === "turn/interrupt") {
                return Effect.succeed(done);
              }
              if (method !== "turn/start" || !holdStart) return fallback();
              holdStart = false;
              return Deferred.await(failed).pipe(
                Effect.andThen(
                  Effect.fail(
                    new CodexError.CodexAppServerProtocolParseError({
                      operation: "decode-response-payload",
                      method,
                    }),
                  ),
                ),
              );
            },
          },
        });
        const turnStarts = () =>
          controller.requests().filter(({ method }) => method === "turn/start").length;
        yield* busyThread.start(harness);
        holdStart = true;
        const starting = yield* thread
          .startTurn("Run a command.")
          .pipe(Effect.forkChild({ startImmediately: true }));
        yield* TestClock.adjust("1 second");
        yield* Fiber.interrupt(starting);
        yield* Deferred.succeed(failed, undefined);
        yield* TestClock.adjust("1 second");
        const first = yield* thread
          .startTurn("Again")
          .pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
        yield* passBusyTime(controller, 660);
        assert.isTrue(Exit.isFailure(yield* Fiber.join(first)));
        const second = yield* thread
          .startTurn("Once more")
          .pipe(Effect.forkChild({ startImmediately: true }));
        yield* TestClock.adjust("1 second");
        // The busy thread's start and the stopped one.
        assert.equal(turnStarts(), 2);
        assert.equal(requests, 1);
        yield* Deferred.succeed(answer, undefined);
        yield* TestClock.adjust("3 seconds");
        yield* Fiber.join(second);
        assert.equal(requests, 2);
        assert.equal(turnStarts(), 3);
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each(["while T3 waits for it", "after the next start is sent"] as const)(
    "ends a lost turn reported %s, and not as the next run's",
    (reported) =>
      Effect.gen(function* () {
        const late = reported === "after the next start is sent";
        const failed = yield* Deferred.make<void>();
        const interrupts: Array<string> = [];
        let turnStarts = 0;
        const { harness, thread, controller, nativeThreadId } = yield* openCodexHarness({
          scenario: `lost-turn-reported-${late ? "late" : "during-wait"}`,
          client: {
            onRequest: (method, params, ctrl, fallback) => {
              const { threadId, turnId } = params as {
                readonly threadId: string;
                readonly turnId?: string;
              };
              if (method === "turn/interrupt") {
                interrupts.push(turnId!);
                return Effect.succeed({});
              }
              if (method !== "turn/start") return fallback();
              turnStarts += 1;
              if (turnStarts === 1) {
                return Deferred.await(failed).pipe(
                  Effect.andThen(
                    Effect.fail(
                      new CodexError.CodexAppServerProtocolParseError({
                        operation: "decode-response-payload",
                        method,
                      }),
                    ),
                  ),
                );
              }
              return late
                ? ctrl
                    .emitTurnStarted({ threadId, turnId: "lost-turn", startedAt: 0 })
                    .pipe(Effect.andThen(fallback()))
                : fallback();
            },
          },
        });
        const starting = yield* thread
          .startTurn("Run a command.")
          .pipe(Effect.forkChild({ startImmediately: true }));
        yield* TestClock.adjust("1 second");
        yield* Fiber.interrupt(starting);
        yield* Deferred.succeed(failed, undefined);
        yield* TestClock.adjust("1 second");
        const next = yield* thread.turn("Again").pipe(Effect.forkChild({ startImmediately: true }));
        if (!late) {
          yield* TestClock.adjust("1 second");
          yield* controller.emitTurnStarted({
            threadId: nativeThreadId(),
            turnId: "lost-turn",
            startedAt: 0,
          });
          yield* TestClock.adjust("1 second");
          yield* controller.completeTurn({
            threadId: nativeThreadId(),
            turnId: "lost-turn",
            status: "interrupted",
          });
        }
        yield* TestClock.adjust("3 seconds");
        const { terminal } = yield* Fiber.join(next);
        assert.equal(terminal.status, "completed");
        assert.include(interrupts, "lost-turn");
        assert.equal(turnStarts, 2);
        const lost = harness
          .eventsOf("provider_turn.updated")
          .findLast(({ providerTurn }) => providerTurn.nativeTurnRef?.nativeId === "lost-turn");
        // Reported in time it ends as the stopped run's; later it belongs to no run.
        assert.equal(lost?.providerTurn.status, late ? undefined : "interrupted");
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("tells the user when Codex does not pause a stopped run's goal", () =>
    Effect.gen(function* () {
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: "goal-pause-refused",
        client: {
          onRequest: (method, params, _ctrl, fallback) => {
            const { threadId } = params as { readonly threadId: string };
            if (method === "thread/goal/get") {
              return Effect.succeed({ goal: codexGoal(threadId, "active") });
            }
            return method === "thread/goal/set"
              ? Effect.fail(codexRpcError(method, -32603, "Internal error"))
              : fallback();
          },
        },
      });
      const restartRunId = RunId.make("run-restart-continuation");
      yield* thread.resume({ restartContinuationRunId: restartRunId });
      yield* harness.session.endRestartLoad!({
        providerThread: thread.currentProviderThread(),
        runId: restartRunId,
      });
      const failure = yield* thread.startTurn("Again").pipe(Effect.flip);
      assert.equal(
        makeProviderFailure({ cause: failure }).message,
        "Codex did not pause the stopped goal; the new turn was not started.",
      );
      assert.isFalse(controller.requests().some(({ method }) => method === "turn/start"));
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("tells the user when Codex does not confirm that a lost turn ended", () =>
    Effect.gen(function* () {
      const failed = yield* Deferred.make<void>();
      let turnStarts = 0;
      const { thread } = yield* openCodexHarness({
        scenario: "lost-turn-unconfirmed",
        client: {
          onRequest: (method, _params, _ctrl, fallback) => {
            if (method === "thread/read") {
              return Effect.fail(codexRpcError(method, -32603, "read failed"));
            }
            if (method === "turn/interrupt") {
              return Effect.fail(codexRpcError(method, -32603, "interrupt failed"));
            }
            return method === "turn/start" && (turnStarts += 1) === 1
              ? Deferred.await(failed).pipe(
                  Effect.andThen(
                    Effect.fail(
                      new CodexError.CodexAppServerProtocolParseError({
                        operation: "decode-response-payload",
                        method,
                      }),
                    ),
                  ),
                )
              : fallback();
          },
        },
      });
      const starting = yield* thread
        .startTurn("Run a command.")
        .pipe(Effect.forkChild({ startImmediately: true }));
      yield* TestClock.adjust("1 second");
      yield* Fiber.interrupt(starting);
      yield* Deferred.succeed(failed, undefined);
      yield* TestClock.adjust("1 second");
      const next = yield* thread
        .startTurn("Again")
        .pipe(Effect.flip, Effect.forkChild({ startImmediately: true }));
      yield* TestClock.adjust("5 seconds");
      assert.equal(
        makeProviderFailure({ cause: yield* Fiber.join(next) }).message,
        "Codex did not confirm that the stopped turn ended; the new turn was not started.",
      );
      assert.equal(turnStarts, 1);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  // Codex answers a turn/start with the running turn's id when it adds the prompt to that turn.
  it.effect.each(["before", "after"] as const)(
    "fails a start Codex adds to a lost turn that ends %s the answer",
    (ends) =>
      Effect.gen(function* () {
        const failed = yield* Deferred.make<void>();
        const interrupts: Array<string> = [];
        let turnStarts = 0;
        const { thread, controller, nativeThreadId } = yield* openCodexHarness({
          scenario: `steered-into-lost-turn-${ends}`,
          client: {
            onRequest: (method, params, ctrl, fallback) => {
              const { threadId, turnId } = params as {
                readonly threadId: string;
                readonly turnId?: string;
              };
              if (method === "turn/interrupt") {
                interrupts.push(turnId!);
                return Effect.succeed({});
              }
              if (method !== "turn/start" || (turnStarts += 1) > 2) return fallback();
              if (turnStarts === 1) {
                return Deferred.await(failed).pipe(
                  Effect.andThen(
                    Effect.fail(
                      new CodexError.CodexAppServerProtocolParseError({
                        operation: "decode-response-payload",
                        method,
                      }),
                    ),
                  ),
                );
              }
              return ctrl.emitTurnStarted({ threadId, turnId: "lost-turn", startedAt: 0 }).pipe(
                Effect.andThen(
                  ends === "before"
                    ? ctrl.completeTurn({ threadId, turnId: "lost-turn", status: "interrupted" })
                    : Effect.void,
                ),
                Effect.as({
                  turn: {
                    id: "lost-turn",
                    items: [],
                    itemsView: "notLoaded",
                    status: "inProgress",
                    error: null,
                    startedAt: null,
                    completedAt: null,
                    durationMs: null,
                  },
                }),
              );
            },
          },
        });
        const starting = yield* thread
          .startTurn("Run a command.")
          .pipe(Effect.forkChild({ startImmediately: true }));
        yield* TestClock.adjust("1 second");
        yield* Fiber.interrupt(starting);
        yield* Deferred.succeed(failed, undefined);
        yield* TestClock.adjust("1 second");
        const steered = yield* thread
          .startTurn("Again")
          .pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
        yield* TestClock.adjust("3 seconds");
        assert.isTrue(Exit.isFailure(yield* Fiber.join(steered)));
        assert.include(interrupts, "lost-turn");
        if (ends === "after") {
          yield* controller.completeTurn({
            threadId: nativeThreadId(),
            turnId: "lost-turn",
            status: "interrupted",
          });
        }
        const next = yield* thread
          .turn("Once more")
          .pipe(Effect.forkChild({ startImmediately: true }));
        yield* TestClock.adjust("3 seconds");
        assert.equal((yield* Fiber.join(next)).terminal.status, "completed");
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each(["no Stop", "a Stop before the answer", "a Stop after the answer"] as const)(
    "ends a run whose start Codex added to a lost turn reported later, with %s",
    (how) =>
      Effect.gen(function* () {
        const failed = yield* Deferred.make<void>();
        const answered = yield* Deferred.make<void>();
        const interrupts: Array<string> = [];
        let turnStarts = 0;
        const { harness, thread, controller, nativeThreadId } = yield* openCodexHarness({
          scenario: `steered-into-unannounced-lost-turn-${how.replaceAll(" ", "-")}`,
          client: {
            onRequest: (method, params, ctrl, fallback) => {
              const { turnId } = params as { readonly turnId?: string };
              if (method === "turn/interrupt") {
                interrupts.push(turnId!);
                return Effect.succeed({});
              }
              if (method !== "turn/start" || (turnStarts += 1) > 2) return fallback();
              if (turnStarts === 1) {
                return Deferred.await(failed).pipe(
                  Effect.andThen(
                    Effect.fail(
                      new CodexError.CodexAppServerProtocolParseError({
                        operation: "decode-response-payload",
                        method,
                      }),
                    ),
                  ),
                );
              }
              return Deferred.await(answered).pipe(
                Effect.as({
                  turn: {
                    id: "lost-turn",
                    items: [],
                    itemsView: "notLoaded",
                    status: "inProgress",
                    error: null,
                    startedAt: null,
                    completedAt: null,
                    durationMs: null,
                  },
                }),
              );
            },
          },
        });
        const starting = yield* thread
          .startTurn("Run a command.")
          .pipe(Effect.forkChild({ startImmediately: true }));
        yield* TestClock.adjust("1 second");
        yield* Fiber.interrupt(starting);
        yield* Deferred.succeed(failed, undefined);
        yield* TestClock.adjust("1 second");
        const steered = yield* thread
          .startTurn("Again")
          .pipe(Effect.forkChild({ startImmediately: true }));
        // The next start is sent once T3 has waited out the lost one.
        yield* TestClock.adjust("3 seconds");
        assert.equal(turnStarts, 2);
        if (how === "a Stop before the answer") yield* Fiber.interrupt(steered);
        yield* Deferred.succeed(answered, undefined);
        yield* TestClock.adjust("1 second");
        if (how === "a Stop after the answer") {
          const turn = yield* Fiber.join(steered);
          yield* turn.interrupt().pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
          yield* TestClock.adjust("1 second");
        }
        yield* controller.emitTurnStarted({
          threadId: nativeThreadId(),
          turnId: "lost-turn",
          startedAt: 0,
        });
        yield* TestClock.adjust("3 seconds");
        assert.equal(
          harness.eventsOf("turn.terminal").at(-1)?.status,
          how === "no Stop" ? "failed" : "interrupted",
        );
        assert.include(interrupts, "lost-turn");
        yield* controller.completeTurn({
          threadId: nativeThreadId(),
          turnId: "lost-turn",
          status: "interrupted",
        });
        const next = yield* thread
          .turn("Once more")
          .pipe(Effect.forkChild({ startImmediately: true }));
        yield* TestClock.adjust("3 seconds");
        assert.equal((yield* Fiber.join(next)).terminal.status, "completed");
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("forgets a stopped start that Codex adds to a lost turn", () =>
    Effect.gen(function* () {
      const failed = yield* Deferred.make<void>();
      const answer = yield* Deferred.make<void>();
      let turnStarts = 0;
      const { thread, controller, nativeThreadId } = yield* openCodexHarness({
        scenario: "stopped-into-lost-turn",
        client: {
          onRequest: (method, params, ctrl, fallback) => {
            const { threadId } = params as { readonly threadId: string };
            if (method === "turn/interrupt") return Effect.succeed({});
            if (method !== "turn/start" || (turnStarts += 1) > 2) return fallback();
            if (turnStarts === 1) {
              return Deferred.await(failed).pipe(
                Effect.andThen(
                  Effect.fail(
                    new CodexError.CodexAppServerProtocolParseError({
                      operation: "decode-response-payload",
                      method,
                    }),
                  ),
                ),
              );
            }
            return ctrl.emitTurnStarted({ threadId, turnId: "lost-turn", startedAt: 0 }).pipe(
              Effect.andThen(Deferred.await(answer)),
              Effect.as({
                turn: {
                  id: "lost-turn",
                  items: [],
                  itemsView: "notLoaded",
                  status: "inProgress",
                  error: null,
                  startedAt: null,
                  completedAt: null,
                  durationMs: null,
                },
              }),
            );
          },
        },
      });
      const lost = yield* thread
        .startTurn("Run a command.")
        .pipe(Effect.forkChild({ startImmediately: true }));
      yield* TestClock.adjust("1 second");
      yield* Fiber.interrupt(lost);
      yield* Deferred.succeed(failed, undefined);
      yield* TestClock.adjust("1 second");
      const stopped = yield* thread
        .startTurn("Again")
        .pipe(Effect.forkChild({ startImmediately: true }));
      yield* TestClock.adjust("3 seconds");
      yield* Fiber.interrupt(stopped);
      yield* controller.completeTurn({
        threadId: nativeThreadId(),
        turnId: "lost-turn",
        status: "interrupted",
      });
      yield* TestClock.adjust("1 second");
      yield* Deferred.succeed(answer, undefined);
      yield* TestClock.adjust("1 second");
      const next = yield* thread
        .turn("Once more")
        .pipe(Effect.forkChild({ startImmediately: true }));
      yield* TestClock.adjust("3 seconds");
      assert.equal((yield* Fiber.join(next)).terminal.status, "completed");
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  // Only a turn that began between sending the lost start and giving it up can be its turn.
  it.effect.each([
    "the clock was set back",
    "a later turn was seen",
    "the thread was unloaded",
  ] as const)("takes a turn for its own run when %s after a lost start", (after) =>
    Effect.gen(function* () {
      const setBack = after === "the clock was set back";
      const seen = after === "a later turn was seen";
      const failed = yield* Deferred.make<void>();
      const interrupts: Array<string> = [];
      let turnStarts = 0;
      const { harness, thread, controller, nativeThreadId } = yield* openCodexHarness({
        scenario: `after-lost-start-${after.replaceAll(" ", "-")}`,
        client: {
          onRequest: (method, params, ctrl, fallback) => {
            const { threadId, turnId } = params as {
              readonly threadId: string;
              readonly turnId?: string;
            };
            if (method === "turn/interrupt") {
              interrupts.push(turnId!);
              return Effect.succeed({});
            }
            if (method !== "turn/start") return fallback();
            turnStarts += 1;
            if (turnStarts === 1) {
              return Deferred.await(failed).pipe(
                Effect.andThen(
                  Effect.fail(
                    new CodexError.CodexAppServerProtocolParseError({
                      operation: "decode-response-payload",
                      method,
                    }),
                  ),
                ),
              );
            }
            // The start that resolved the lost one is refused, so no turn of its own is seen.
            if (turnStarts === 2 && after === "the thread was unloaded") {
              return Effect.fail(codexRpcError(method, -32600, "Refused."));
            }
            if (turnStarts !== (setBack ? 2 : 3)) return fallback();
            // Announced before its start is answered.
            return ctrl
              .emitTurnStarted({ threadId, turnId: "own-turn", startedAt: setBack ? 10 : 100 })
              .pipe(
                Effect.as({
                  turn: {
                    id: "own-turn",
                    items: [],
                    itemsView: "notLoaded",
                    status: "inProgress",
                    error: null,
                    startedAt: null,
                    completedAt: null,
                    durationMs: null,
                  },
                }),
              );
          },
        },
      });
      yield* TestClock.adjust("100 seconds");
      const starting = yield* thread
        .startTurn("Run a command.")
        .pipe(Effect.forkChild({ startImmediately: true }));
      yield* TestClock.adjust("1 second");
      yield* Fiber.interrupt(starting);
      yield* Deferred.succeed(failed, undefined);
      yield* TestClock.adjust("1 second");
      if (after === "the thread was unloaded") {
        const refused = yield* thread
          .startTurn("Again")
          .pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
        yield* TestClock.adjust("3 seconds");
        assert.isTrue(Exit.isFailure(yield* Fiber.join(refused)));
        yield* harness.session.unloadThread!({ providerThread: thread.currentProviderThread() });
      }
      if (seen) {
        const between = yield* thread
          .turn("Again")
          .pipe(Effect.forkChild({ startImmediately: true }));
        yield* TestClock.adjust("3 seconds");
        assert.equal((yield* Fiber.join(between)).terminal.status, "completed");
      }
      const own = yield* thread.turn("Own").pipe(Effect.forkChild({ startImmediately: true }));
      yield* TestClock.adjust("3 seconds");
      yield* controller.completeTurn({
        threadId: nativeThreadId(),
        turnId: "own-turn",
        status: "completed",
      });
      yield* TestClock.adjust("1 second");
      assert.equal((yield* Fiber.join(own)).terminal.status, "completed");
      assert.notInclude(interrupts, "own-turn");
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  // The run still waits for the answer here, so no Stop guards a turn T3 cannot name.
  it.effect.each(["unparsable", "undecodable", "unparsable after turn/started"] as const)(
    "guards a waiting start whose answer cannot be read: %s",
    (answer) =>
      Effect.gen(function* () {
        const announced = answer === "unparsable after turn/started";
        const interrupts: Array<string> = [];
        let turnStarts = 0;
        const { thread, controller, nativeThreadId } = yield* openCodexHarness({
          scenario: `unread-start-${answer.replaceAll(/[ /]/g, "-")}`,
          client: {
            onRequest: (method, params, ctrl, fallback) => {
              const { threadId, turnId } = params as {
                readonly threadId: string;
                readonly turnId?: string;
              };
              if (method === "turn/interrupt") {
                interrupts.push(turnId!);
                return Effect.succeed({});
              }
              if (method === "thread/read") return Effect.succeed(activeThreadRead);
              if (method !== "turn/start" || (turnStarts += 1) !== 1) return fallback();
              const failure = Effect.fail(
                answer === "undecodable"
                  ? CodexError.CodexAppServerRequestError.unexpectedPayload(
                      method,
                      "decode-payload",
                      {},
                    )
                  : new CodexError.CodexAppServerProtocolParseError({
                      operation: "decode-response-payload",
                      method,
                    }),
              );
              return announced
                ? ctrl
                    .emitTurnStarted({ threadId, turnId: "announced-turn" })
                    .pipe(Effect.andThen(failure))
                : failure;
            },
          },
        });
        const first = yield* thread.startTurn("Run a command.").pipe(Effect.exit);
        // With turn/started the run has its turn, so only the answer is lost.
        assert.equal(Exit.isSuccess(first), announced);
        if (announced) {
          yield* TestClock.adjust("1 second");
          yield* controller.completeTurn({
            threadId: nativeThreadId(),
            turnId: "announced-turn",
            status: "completed",
          });
          yield* TestClock.adjust("1 second");
        }
        yield* pastSettle(thread.turn("Again"));
        assert.deepEqual(interrupts, announced ? [] : [""]);
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("keeps a tool call that started before the jam when a queued message times out", () =>
    Effect.gen(function* () {
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: "tool-call-before-jam",
        client: {
          onRequest: (method, _params, _ctrl, fallback) =>
            method === "thread/resume" || method === "mcpServer/tool/call"
              ? Effect.never
              : fallback(),
        },
      });
      yield* harness.session
        .mcpApps!.callTool({
          providerThread: thread.currentProviderThread(),
          server: "docs",
          tool: "search",
          arguments: {},
        })
        .pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
      const resuming = yield* harness.session
        .resumeThread({ providerThread: thread.currentProviderThread() })
        .pipe(Effect.forkChild({ startImmediately: true }));
      yield* TestClock.adjust("1 second");
      yield* Fiber.interrupt(resuming);
      const exited = yield* watchExit(harness);
      const starting = yield* thread
        .startTurn("Are you there?")
        .pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
      yield* passBusyTime(controller, 660);
      assert.isTrue(Exit.isFailure(yield* Fiber.join(starting)));
      assert.isUndefined(exited.pollUnsafe());
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("keeps the session while a tool call runs", () =>
    Effect.gen(function* () {
      const release = yield* Deferred.make<void>();
      const { harness, thread, hasPendingBackgroundWork } = yield* openCodexHarness({
        scenario: "idle-under-tool-call",
        client: {
          onRequest: (method, _params, _ctrl, fallback) =>
            method === "mcpServer/tool/call"
              ? Deferred.await(release).pipe(Effect.as({ content: [] }))
              : fallback(),
        },
      });
      const forThread = () =>
        harness.session.hasPendingBackgroundWorkForThread!(thread.currentProviderThread());
      const calling = yield* harness.session
        .mcpApps!.callTool({
          providerThread: thread.currentProviderThread(),
          server: "docs",
          tool: "search",
          arguments: {},
        })
        .pipe(Effect.forkChild({ startImmediately: true }));
      yield* TestClock.adjust("20 minutes");
      assert.isTrue(yield* hasPendingBackgroundWork);
      assert.isTrue(yield* forThread());
      yield* Deferred.succeed(release, undefined);
      yield* Fiber.join(calling);
      assert.isFalse(yield* hasPendingBackgroundWork);
      assert.isFalse(yield* forThread());
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each(["dies", "cannot read it"] as const)(
    "keeps the app-server when the dev-server scan %s",
    (scan) =>
      Effect.gen(function* () {
        const { stuck, onRequest } = makeStuckStarts();
        const { harness, thread, controller } = yield* openCodexHarness({
          scenario: `scan-${scan.replaceAll(" ", "-")}`,
          hasAgentServerForThreads: (_threads, options) =>
            scan === "dies"
              ? Effect.die("scan failed")
              : Effect.succeed(options?.whenScanFails === true),
          client: { onRequest },
        });
        yield* harness.ensureThread({ threadId: ThreadId.make("thread-other") });
        stuck.on = true;
        yield* stopStuckStart(thread);
        const exited = yield* watchExit(harness);
        yield* passBusyTime(controller, 660);
        assert.isUndefined(exited.pollUnsafe());
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("sends a fork's unarchive only once the requests ahead are answered", () =>
    Effect.gen(function* () {
      const rejected = yield* Deferred.make<void>();
      const answer = yield* Deferred.make<void>();
      let forks = 0;
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: "fork-unarchive-behind-held-request",
        client: {
          onRequest: (method, params, _ctrl, fallback) => {
            if (method === "thread/unarchive") return Effect.succeed({});
            if (method === "thread/resume") {
              return Deferred.await(answer).pipe(Effect.andThen(fallback()));
            }
            if (method !== "thread/fork" || (forks += 1) > 1) return fallback();
            const { threadId } = params as { readonly threadId: string };
            return Deferred.await(rejected).pipe(
              Effect.andThen(
                Effect.fail(codexRpcError(method, -32600, `session ${threadId} is archived`)),
              ),
            );
          },
        },
      });
      const unarchived = () =>
        controller.requests().some(({ method }) => method === "thread/unarchive");
      yield* harness.session
        .forkThread({
          sourceProviderThread: thread.currentProviderThread(),
          targetThreadId: ThreadId.make("thread-forked"),
        })
        .pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
      yield* TestClock.adjust("1 second");
      const resuming = yield* harness.session
        .resumeThread({ providerThread: thread.currentProviderThread() })
        .pipe(Effect.forkChild({ startImmediately: true }));
      yield* TestClock.adjust("1 second");
      yield* Fiber.interrupt(resuming);
      yield* Deferred.succeed(rejected, undefined);
      yield* TestClock.adjust("1 second");
      assert.isFalse(unarchived());
      yield* Deferred.succeed(answer, undefined);
      yield* TestClock.adjust("1 second");
      assert.isTrue(unarchived());
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("sends no fork behind a request given up on while the fork was prepared", () =>
    Effect.gen(function* () {
      const config = yield* Deferred.make<void>();
      const answer = yield* Deferred.make<void>();
      let holdConfig = false;
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: "queue-taken-during-fork",
        client: {
          onRequest: (method, _params, _ctrl, fallback) => {
            if (method === "thread/resume") {
              return Deferred.await(answer).pipe(Effect.andThen(fallback()));
            }
            if (method === "config/read" && holdConfig) {
              holdConfig = false;
              return Deferred.await(config).pipe(Effect.andThen(fallback()));
            }
            return fallback();
          },
        },
      });
      const forked = () => controller.requests().some(({ method }) => method === "thread/fork");
      holdConfig = true;
      yield* harness.session
        .forkThread({
          sourceProviderThread: thread.currentProviderThread(),
          targetThreadId: ThreadId.make("thread-forked"),
        })
        .pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
      yield* TestClock.adjust("1 second");
      const resuming = yield* harness.session
        .resumeThread({ providerThread: thread.currentProviderThread() })
        .pipe(Effect.forkChild({ startImmediately: true }));
      yield* TestClock.adjust("1 second");
      yield* Fiber.interrupt(resuming);
      yield* Deferred.succeed(config, undefined);
      yield* TestClock.adjust("1 second");
      assert.isFalse(forked());
      yield* Deferred.succeed(answer, undefined);
      yield* TestClock.adjust("1 second");
      assert.isTrue(forked());
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("leaves a goal paused rather than activate it behind an unanswered turn/start", () =>
    Effect.gen(function* () {
      const { thread, controller } = yield* openCodexHarness({
        scenario: "goal-activation-behind-start",
        client: {
          onRequest: (method, params, ctrl, fallback) => {
            const { threadId, status } = params as {
              readonly threadId: string;
              readonly status?: string;
            };
            if (method === "thread/goal/get") {
              return Effect.succeed({ goal: codexGoal(threadId, "paused", 10) });
            }
            if (method === "thread/goal/set") {
              return Effect.succeed({ goal: codexGoal(threadId, status ?? "paused", 10) });
            }
            return method === "turn/start"
              ? ctrl
                  .emitTurnStarted({ threadId, turnId: "announced-turn" })
                  .pipe(Effect.andThen(Effect.never))
              : fallback();
          },
        },
      });
      const starting = yield* thread
        .startTurn("/goal resume")
        .pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
      yield* passBusyTime(controller, 660);
      assert.isTrue(Exit.isSuccess(yield* Fiber.join(starting)));
      assert.isEmpty(
        controller
          .requests()
          .filter(
            (request) =>
              request.method === "thread/goal/set" &&
              (request.params as { readonly status?: string }).status === "active",
          ),
      );
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("retries a later turn after a Stop whose interrupt Codex never answered", () =>
    Effect.gen(function* () {
      const answer = yield* Deferred.make<void>();
      let turnStarts = 0;
      let later = { threadId: "", turnId: "" };
      const { thread, controller, nativeThreadId } = yield* openCodexHarness({
        scenario: "stop-interrupt-unanswered",
        client: {
          onTurnStart: (started) =>
            Effect.sync(() => {
              later = { threadId: started.threadId, turnId: started.turnId };
            }),
          onRequest: (method, params, _ctrl, fallback) => {
            const { turnId } = params as { readonly turnId?: string };
            if (method === "turn/interrupt" && turnId === "slow-turn") return Effect.never;
            if (method !== "turn/start" || (turnStarts += 1) !== 1) return fallback();
            return Deferred.await(answer).pipe(
              Effect.as({
                turn: {
                  id: "slow-turn",
                  items: [],
                  itemsView: "notLoaded",
                  status: "inProgress",
                  error: null,
                  startedAt: null,
                  completedAt: null,
                  durationMs: null,
                },
              }),
            );
          },
        },
      });
      const starting = yield* thread
        .startTurn("Run a command.")
        .pipe(Effect.forkChild({ startImmediately: true }));
      yield* TestClock.adjust("1 second");
      yield* Fiber.interrupt(starting);
      const slow = { threadId: nativeThreadId(), turnId: "slow-turn" };
      yield* controller.emitTurnStarted(slow);
      yield* TestClock.adjust("1 second");
      yield* controller.completeTurn({ ...slow, status: "interrupted" });
      yield* Deferred.succeed(answer, undefined);
      yield* TestClock.adjust("1 second");
      yield* thread.startTurn("Another one.");
      // The answer to turn/start names the turn.
      yield* TestClock.adjust("1 second");
      yield* controller.completeTurn({
        ...later,
        status: "failed",
        error: { message: "Selected model is at capacity.", codexErrorInfo: "serverOverloaded" },
      });
      yield* TestClock.adjust("5 minutes");
      assert.equal(turnStarts, 3);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("gives the resume a rollback needs the same limit as any other", () =>
    Effect.gen(function* () {
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: "rollback-reload-unanswered",
        client: {
          onRequest: (method, _params, _ctrl, fallback) => {
            if (method === "thread/resume") return Effect.never;
            if (method !== "thread/read") return fallback();
            // As after a restart or an idle release, so the rollback has to load it.
            return Effect.succeed({
              thread: {
                id: "fake-codex-thread-1",
                preview: "",
                cwd: process.cwd(),
                createdAt: 1,
                updatedAt: 1,
                historyMode: "paginated",
                status: { type: "notLoaded" },
                turns: [],
              },
            });
          },
        },
      });
      const { terminal } = yield* thread.turn("Work.");
      assert.equal(terminal.status, "completed");
      const providerThread = thread.currentProviderThread();
      yield* harness.session.unloadThread!({ providerThread });
      const rootTurn = makeSourceTurn({
        id: "provider-turn-root",
        ordinal: 1,
        nativeId: "fake-codex-turn-1",
        providerThreadId: providerThread.id,
        now: yield* DateTime.now,
      });
      const rolling = yield* thread
        .rollback(
          { type: "thread_start", checkpointId: CheckpointId.make("cp-1"), appRunOrdinal: 0 },
          [rootTurn],
        )
        .pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
      yield* TestClock.adjust("1 second");
      assert.isDefined(controller.requests().find(({ method }) => method === "thread/resume"));
      yield* passBusyTime(controller, 660);
      assert.isTrue(Exit.isFailure(yield* Fiber.join(rolling)));
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  // Loading without the server names would switch the user's disabled MCP servers back on.
  it.effect("waits for a late config/read before it starts a thread", () =>
    Effect.gen(function* () {
      const sent = yield* Deferred.make<void>();
      const answer = yield* Deferred.make<void>();
      const startAnswer = yield* Deferred.make<void>();
      const { harness, controller } = yield* openCodexHarness({
        scenario: "config-read-late-thread-start",
        ensureThread: false,
        client: {
          onRequest: (method, _params, _ctrl, fallback) =>
            method === "config/read"
              ? Deferred.succeed(sent, undefined).pipe(
                  Effect.andThen(Deferred.await(answer)),
                  Effect.as({
                    config: { mcp_servers: { "late-server": { command: "node" } } },
                    origins: {},
                  }),
                )
              : method === "thread/start"
                ? Deferred.await(startAnswer).pipe(Effect.andThen(fallback()))
                : fallback(),
        },
      });
      const ensured = yield* harness
        .ensureThread({ threadId: ThreadId.make("thread-late-config") })
        .pipe(Effect.forkChild({ startImmediately: true }));
      yield* Deferred.await(sent);
      yield* passBusyTime(controller, 570);
      assert.isUndefined(controller.requests().find(({ method }) => method === "thread/start"));
      yield* Deferred.succeed(answer, undefined);
      // thread/start gets its own time, not what the config read left of the limit.
      yield* passBusyTime(controller, 90);
      yield* Deferred.succeed(startAnswer, undefined);
      yield* Fiber.join(ensured);

      const started = controller.requests().find(({ method }) => method === "thread/start");
      const { config } = (started?.params ?? { config: {} }) as {
        readonly config: Record<string, unknown>;
      };
      assert.isTrue(
        Object.keys(config).some((key) => key.startsWith("mcp_servers.late-server.")),
        Object.keys(config).join(", "),
      );
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("runs a turn whose config/read a still-sending app-server never answers", () =>
    Effect.gen(function* () {
      const sent = yield* Deferred.make<void>();
      let configReadCount = 0;
      const { thread, controller } = yield* openCodexHarness({
        scenario: "config-read-unanswered-busy",
        client: {
          onRequest: (method, _params, _ctrl, fallback) => {
            if (method !== "config/read" || (configReadCount += 1) !== 2) return fallback();
            return Deferred.succeed(sent, undefined).pipe(Effect.andThen(Effect.never));
          },
        },
      });
      const turn = yield* thread.turn("Hello").pipe(Effect.forkChild({ startImmediately: true }));
      yield* Deferred.await(sent);
      yield* passBusyTime(controller, 150);

      const { terminal } = yield* Fiber.join(turn);
      assert.equal(terminal.status, "completed");
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );
});

describe("CodexAdapter model, approvals, MCP & steering", () => {
  // regression: #53556 a resume that moves a thread to another model sends no thread/settings/updated
  it.effect("records the model Codex resumed the thread on over an older settings update", () =>
    Effect.gen(function* () {
      const { harness, thread, controller, nativeThreadId } = yield* openCodexHarness({
        scenario: "model-switch-label",
      });
      yield* controller.emitNotification("thread/settings/updated", {
        threadId: nativeThreadId(),
        threadSettings: {
          model: "gpt-6-luna",
          effort: "medium",
          serviceTier: null,
          modelProvider: "openai",
          cwd: "/workspace",
          approvalPolicy: "never",
          approvalsReviewer: "user",
          collaborationMode: { mode: "default", settings: { model: "gpt-6-luna" } },
          sandboxPolicy: { type: "dangerFullAccess" },
        },
      });
      yield* thread.resume({ modelSelection: CODEX_TEST_MODEL_SELECTION });
      yield* thread.turn("Say hi.");
      const completed = harness
        .providerTurns()
        .findLast((providerTurn) => providerTurn.status === "completed");
      assert.equal(completed?.model, CODEX_TEST_MODEL_SELECTION.model);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each([
    {
      serverName: "t3-code",
      asked: true,
      runtimeMode: "auto-accept-edits" as const,
      decision: "accept" as const,
      expectedOwn: true,
    },
    {
      serverName: "t3-code",
      asked: true,
      runtimeMode: "full-access" as const,
      decision: "decline" as const,
      expectedOwn: true,
    },
    {
      serverName: "deploys",
      asked: true,
      runtimeMode: "auto-accept-edits" as const,
      decision: "accept" as const,
      expectedOwn: false,
    },
    {
      serverName: "t3-code",
      asked: false,
      runtimeMode: "auto-accept-edits" as const,
      decision: "accept" as const,
      expectedOwn: false,
    },
  ])(
    "shows approval from $serverName (asked=$asked, mode=$runtimeMode) as T3 Code's own: $expectedOwn",
    ({ serverName, asked, runtimeMode, decision, expectedOwn }) =>
      Effect.gen(function* () {
        const message = "Push tools and run this repository's hook file .husky/pre-push?";
        const pushHooks = { branch: "tools", files: [".husky/pre-push"], commands: [] };
        let response: unknown;
        const { harness, thread } = yield* openCodexHarness({
          scenario: `own-approval-${serverName}-${asked}-${runtimeMode}`,
          client: {
            onTurnStart: ({ threadId, turnId, controller }) =>
              Effect.gen(function* () {
                response = yield* controller.sendServerRequest("mcpServer/elicitation/request", {
                  threadId,
                  turnId,
                  serverName,
                  mode: "form",
                  message,
                  requestedSchema: { type: "object", properties: {} },
                });
                yield* controller.completeTurn({ threadId, turnId, status: "completed" });
              }),
          },
        });
        const sessions = yield* McpProviderSessions.McpProviderSessions;
        const ownAsked = asked
          ? yield* sessions.recordApprovalRequest(harness.defaultThreadId, { message, pushHooks })
          : undefined;
        // Another call's request answered while this one waits leaves this one T3 Code's own.
        const unrelated = yield* sessions.recordApprovalRequest(harness.defaultThreadId, {
          message: "Push docs and run this repository's hook file .husky/pre-push?",
        });
        yield* sessions.forgetApprovalRequest(harness.defaultThreadId, unrelated);

        const turn = yield* thread.startTurn("Open a pull request.", {
          runtimePolicy: { runtimeMode },
        });
        const request = yield* turn.awaitRequest();
        const item = harness.turnItems().findLast((entry) => entry.type === "approval_request");
        assert.deepInclude(item, { prompt: message });
        if (expectedOwn) {
          assert.deepInclude(item, { pushHooks });
          assert.notProperty(item, "appName");
        } else {
          assert.deepInclude(item, { appName: serverName });
          assert.notProperty(item, "pushHooks");
        }
        if (ownAsked !== undefined) {
          assert.notProperty(
            yield* sessions.findApprovalRequest(harness.defaultThreadId, message),
            "approved",
          );
        }
        yield* turn.respond({ requestId: request.id, decision });
        yield* turn.awaitTerminal();
        assert.deepEqual(
          response,
          decision === "accept" ? { action: "accept", content: {} } : { action: "decline" },
        );
        if (ownAsked !== undefined) {
          const kept = yield* sessions.takeApprovalRequest(harness.defaultThreadId, ownAsked);
          if (expectedOwn) assert.deepInclude(kept, { approved: decision === "accept" });
          else assert.notProperty(kept, "approved");
        }
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each([
    { serverName: "t3-code-direct", offersAlways: false },
    { serverName: "deploys", offersAlways: true },
  ])(
    "offers Always allow for $serverName tool approvals: $offersAlways",
    ({ serverName, offersAlways }) =>
      Effect.gen(function* () {
        const { harness, thread } = yield* openCodexHarness({
          scenario: `mcp-persist-${serverName}`,
          client: {
            onTurnStart: ({ threadId, turnId, controller }) =>
              Effect.gen(function* () {
                yield* controller.sendServerRequest("mcpServer/elicitation/request", {
                  threadId,
                  turnId,
                  serverName,
                  mode: "form",
                  message: `Allow the ${serverName} MCP server to run tool "delegate_task"?`,
                  _meta: { persist: ["session", "always"] },
                  requestedSchema: { type: "object", properties: {} },
                });
                yield* controller.completeTurn({ threadId, turnId, status: "completed" });
              }),
          },
        });
        const turn = yield* thread.startTurn("Delegate a task.", {
          runtimePolicy: { runtimeMode: "approval-required" },
        });
        const request = yield* turn.awaitRequest();
        const item = harness.turnItems().findLast((entry) => entry.type === "approval_request");
        const decisions =
          item?.type === "approval_request"
            ? (item.options ?? []).map((option) => option.decision)
            : [];
        assert.include(decisions, "acceptForSession");
        assert.equal(decisions.includes("acceptAlways"), offersAlways);
        yield* turn.respond({ requestId: request.id, decision: "cancel" });
        yield* turn.awaitTerminal();
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("remembers a built-in tool across Codex sessions and asks again after revocation", () =>
    Effect.gen(function* () {
      const serverSettings = yield* ServerSettings.ServerSettingsService;
      const sessions = yield* McpProviderSessions.McpProviderSessions;
      const responses: unknown[] = [];
      let toolName = "delegate_task";
      const open = Effect.fnUntraced(function* (scenario: string) {
        yield* sessions.set({
          environmentId: EnvironmentId.make("test"),
          threadId: ThreadId.make(`thread-${scenario}`),
          providerSessionId: `provider-session-${scenario}`,
          providerInstanceId: CODEX_DEFAULT_INSTANCE_ID,
          endpoint: "http://127.0.0.1:43123/mcp",
          authorizationHeader: "Bearer test",
          browserToolsAvailable: true,
        });
        return yield* openCodexHarness({
          scenario,
          runtimePolicy: { runtimeMode: "approval-required" },
          client: {
            onTurnStart: ({ threadId, turnId, controller }) =>
              Effect.gen(function* () {
                const response = yield* controller.sendServerRequest(
                  "mcpServer/elicitation/request",
                  {
                    threadId,
                    turnId,
                    serverName: "t3-code-direct",
                    mode: "form",
                    message: `Allow the t3-code-direct MCP server to run tool "${toolName}"?`,
                    _meta: {
                      codex_approval_kind: "mcp_tool_call",
                      tool_name: toolName,
                      persist: ["session", "always"],
                    },
                    requestedSchema: { type: "object", properties: {} },
                  },
                );
                responses.push(response);
                yield* controller.completeTurn({ threadId, turnId, status: "completed" });
              }),
          },
        });
      });

      const first = yield* open("mcp-approval-first");
      const original = yield* first.thread.startTurn("Delegate a task.");
      const request = yield* original.awaitRequest();
      const item = first.harness.turnItems().findLast((entry) => entry.type === "approval_request");
      assert.deepEqual(
        item?.options?.find((option) => option.decision === "acceptAlways"),
        {
          decision: "acceptAlways",
          label: "Always allow in this project",
          scope: "project",
        },
      );
      yield* original.respond({ requestId: request.id, decision: "acceptAlways" });
      yield* original.awaitTerminal();

      const saved = {
        projectId: first.thread.appThread.projectId,
        instanceId: CODEX_DEFAULT_INSTANCE_ID,
        server: "t3-code-direct",
        tool: "delegate_task",
      } as const;
      assert.deepEqual((yield* serverSettings.getSettings).codexMcpToolApprovals, [saved]);
      const second = yield* open("mcp-approval-second");
      yield* second.thread.turn("Delegate a task in a new thread.");
      assert.isEmpty(second.harness.requests());
      assert.deepEqual(responses, [
        { action: "accept", content: {} },
        { action: "accept", content: {} },
      ]);

      toolName = "t3_thread_wait";
      const otherTool = yield* second.thread.startTurn("Wait for a thread.");
      const waitRequest = yield* otherTool.awaitRequest();
      yield* otherTool.respond({ requestId: waitRequest.id, decision: "cancel" });
      yield* otherTool.awaitTerminal();

      yield* serverSettings.updateSettings({ revokeCodexMcpToolApprovals: [saved] });
      toolName = "delegate_task";
      const afterRevoke = yield* second.thread.startTurn("Delegate again.");
      const afterRevokeRequest = yield* afterRevoke.awaitRequest();
      yield* afterRevoke.respond({ requestId: afterRevokeRequest.id, decision: "accept" });
      yield* afterRevoke.awaitTerminal();
      assert.isEmpty((yield* serverSettings.getSettings).codexMcpToolApprovals);

      const readOnly = yield* open("mcp-approval-write-failure").pipe(
        Effect.provideService(ServerSettings.ServerSettingsService, {
          ...serverSettings,
          updateSettings: () =>
            Effect.fail(new ServerSettingsError({ operation: "write-file", settingsPath: "test" })),
        }),
      );
      const unsaved = yield* readOnly.thread.startTurn("Delegate with read-only settings.");
      const unsavedRequest = yield* unsaved.awaitRequest();
      yield* unsaved.respond({ requestId: unsavedRequest.id, decision: "acceptAlways" });
      yield* unsaved.awaitTerminal();
      assert.deepEqual(responses.at(-1), { action: "accept", content: {} });
      assert.isTrue(
        readOnly.harness
          .turnItems()
          .some(
            (entry) => entry.type === "system_notice" && entry.message.includes("delegate_task"),
          ),
      );
      assert.isEmpty((yield* serverSettings.getSettings).codexMcpToolApprovals);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each([
    { runtimeMode: "full-access" as const, turnIdKind: "present" as const },
    { runtimeMode: "auto-accept-edits" as const, turnIdKind: "null" as const },
  ])(
    "handles MCP access approvals in $runtimeMode with a $turnIdKind turn id",
    ({ runtimeMode, turnIdKind }) =>
      Effect.gen(function* () {
        let reply: unknown;
        const { harness, thread } = yield* openCodexHarness({
          scenario: `mcp-approval-${turnIdKind}`,
          client: {
            onTurnStart: ({ threadId, turnId, controller }) =>
              Effect.gen(function* () {
                reply = yield* controller.sendServerRequest("mcpServer/elicitation/request", {
                  threadId,
                  turnId: turnIdKind === "null" ? null : turnId,
                  serverName: "browser",
                  mode: "form",
                  message: "Allow ChatGPT to use Google Chrome?",
                  requestedSchema: {
                    type: "object",
                    properties: { approval: { type: "string", enum: ["once", "always"] } },
                    required: ["approval"],
                  },
                });
                yield* controller.completeTurn({ threadId, turnId, status: "completed" });
              }),
          },
        });
        const turn = yield* thread.startTurn("Read the dashboard in Chrome.", {
          runtimePolicy: { runtimeMode },
        });
        if (runtimeMode === "full-access") {
          const terminal = yield* turn.awaitTerminal();
          assert.equal(terminal.status, "completed");
          assert.isEmpty(harness.requests());
          assert.deepEqual(reply, { action: "accept", content: { approval: "once" } });
          return;
        }
        const request = yield* turn.awaitRequest();
        assert.equal(request.kind, "mcp-elicitation");
        const approval = harness
          .turnItems()
          .findLast((item) => item.type === "approval_request" && item.requestId === request.id);
        assert.deepInclude(approval, {
          appName: "Google Chrome",
          prompt: "Allow ChatGPT to use Google Chrome?",
        });
        yield* turn.respond({ requestId: request.id, decision: "accept" });
        assert.equal((yield* turn.awaitTerminal()).status, "completed");
        assert.deepEqual(reply, { action: "accept", content: { approval: "once" } });
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each([
    { name: "dangerous command", networkApprovalContext: undefined, asks: false },
    {
      name: "managed-network command",
      networkApprovalContext: { host: "example.com", protocol: "https" },
      asks: true,
    },
  ] as const)("full access asks about a $name: $asks", ({ networkApprovalContext, asks }) =>
    Effect.gen(function* () {
      const { harness, thread } = yield* openCodexHarness({
        scenario: `full-access-command-${asks}`,
        client: {
          onTurnStart: ({ threadId, turnId, controller }) =>
            Effect.gen(function* () {
              yield* controller.sendServerRequest("item/commandExecution/requestApproval", {
                threadId,
                turnId,
                itemId: "exec-rm",
                command: "/bin/bash -lc 'rm -rf ./node_modules'",
                startedAtMs: 0,
                ...(networkApprovalContext === undefined ? {} : { networkApprovalContext }),
              });
              yield* controller.completeTurn({ threadId, turnId, status: "completed" });
            }),
        },
      });
      const turn = yield* thread.startTurn("Clean node_modules.", {
        runtimePolicy: { runtimeMode: "full-access" },
      });
      if (!asks) {
        assert.equal((yield* turn.awaitTerminal()).status, "completed");
        assert.isEmpty(harness.requests());
        return;
      }
      const request = yield* turn.awaitRequest();
      assert.equal(request.kind, "command");
      yield* turn.respond({ requestId: request.id, decision: "accept" });
      assert.equal((yield* turn.awaitTerminal()).status, "completed");
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each([
    { name: "composer", options: { creationSource: "web" }, expected: "user" },
    {
      name: "a task created by the user",
      options: { scheduledTaskId: ScheduledTaskId.make("scheduled-test") },
      expected: "automation",
    },
    {
      name: "a task created through MCP",
      options: {
        createdBy: "agent",
        creationSource: "mcp",
        scheduledTaskId: ScheduledTaskId.make("scheduled-mcp-test"),
      },
      expected: "automation",
    },
    {
      name: "a message from an MCP tool",
      options: { createdBy: "agent", creationSource: "mcp" },
      expected: "agent",
    },
    {
      name: "a message from another thread",
      options: {
        createdBy: "agent",
        creationSource: "server",
        senderThreadId: ThreadId.make("sender"),
      },
      expected: "agent",
    },
    {
      name: "provider continuation",
      options: { createdBy: "agent", creationSource: "provider" },
      expected: undefined,
    },
  ] as const)("reports the Codex turn trigger for $name", ({ options, expected }) =>
    Effect.gen(function* () {
      const { thread, controller } = yield* openCodexHarness();
      const turn = yield* thread.startTurn("Hello", options);
      yield* turn.awaitTerminal();
      const start = controller.requests().find((request) => request.method === "turn/start");
      assert.isDefined(start);
      const params = start.params as { readonly turnTrigger?: string };
      if (expected === undefined) assert.notProperty(params, "turnTrigger");
      else assert.equal(params.turnTrigger, expected);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  // Pull request watch updates and delegated task results wake the parent this way.
  it.effect("marks a T3 notification wake as not typed by the user", () =>
    Effect.gen(function* () {
      const { thread, controller } = yield* openCodexHarness();
      const turn = yield* thread.startTurn("Update on pull request #1", {
        createdBy: "agent",
        creationSource: "server",
      });
      yield* turn.awaitTerminal();
      const start = controller.requests().find((request) => request.method === "turn/start");
      assert.isDefined(start);
      const params = start.params as { readonly turnTrigger?: string };
      assert.isString(params.turnTrigger);
      assert.notEqual(params.turnTrigger, "user");
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("resumes Codex without a prompt for an existing conversation", () =>
    Effect.gen(function* () {
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: "manual-resume",
      });
      const now = yield* DateTime.now;
      const base = AdapterHarness.turnMessage("Hello");
      yield* harness.session.resumeTurn!({
        appThread: thread.appThread,
        threadId: thread.threadId,
        runId: RunId.make("run-manual-resume"),
        runOrdinal: 1,
        providerTurnOrdinal: 1,
        attemptId: RunAttemptId.make("attempt-manual-resume"),
        rootNodeId: NodeId.make("node-manual-resume"),
        providerThread: thread.currentProviderThread(),
        modelSelection: CODEX_TEST_MODEL_SELECTION,
        runtimePolicy: CODEX_TEST_RUNTIME_POLICY,
        messageId: base.messageId,
        nativeThreadHasTurns: true,
      });
      yield* harness.awaitEventOf("turn.terminal");
      const startReq = controller.requests().find((request) => request.method === "turn/start");
      const params = startReq?.params as { readonly input: unknown };
      assert.deepEqual(params.input, []);
      assert.notProperty(params, "turnTrigger");
      assert.equal(harness.terminals()[0]?.status, "completed");
      void now;
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("sends the restart continuation prompt to Codex when no goal is active", () =>
    Effect.gen(function* () {
      const { thread, controller } = yield* openCodexHarness({
        scenario: "restart-continuation-without-goal",
      });
      const restartRunId = RunId.make("run-restart-continuation");
      yield* thread.resume({
        runtimePolicy: { runtimeMode: "approval-required" },
        restartContinuationRunId: restartRunId,
      });
      const prompt =
        "Continue where you left off. Your last turn was cut short, so a command or other action it started may have finished or may still be running.";
      yield* thread.turn(prompt, {
        runId: restartRunId,
        restartContinuationOfRunId: RunId.make("run-before-restart"),
      });
      const start = controller.requests().find((request) => request.method === "turn/start");
      assert.isDefined(start);
      const input = (
        start?.params as { readonly input?: ReadonlyArray<{ readonly text?: string }> }
      )?.input;
      assert.isTrue(input?.some((item) => item.text?.includes(prompt)) ?? false);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect(
    "a steer changing the service tier still steers when Codex rejects settings update",
    () =>
      Effect.gen(function* () {
        const release = yield* Deferred.make<void>();
        const { thread, controller } = yield* openCodexHarness({
          scenario: "steer-service-tier",
          client: {
            onTurnStart: ({ threadId, turnId, controller }) =>
              Deferred.await(release).pipe(
                Effect.andThen(controller.completeTurn({ threadId, turnId, status: "completed" })),
              ),
            onRequest: (method, params, _ctrl, fallback) => {
              if (method === "thread/settings/update") {
                return Effect.fail(codexRpcError(method, -32601, "Method not found"));
              }
              if (method === "turn/steer") {
                return Deferred.succeed(release, undefined).pipe(Effect.andThen(fallback()));
              }
              return fallback();
            },
          },
        });
        const turn = yield* thread.startTurn("Work.");
        yield* turn.awaitStarted();
        yield* turn.steer("Hurry up.", {
          modelSelection: {
            ...CODEX_TEST_MODEL_SELECTION,
            options: [{ id: "serviceTier", value: "fast" }],
          },
        });
        assert.equal((yield* turn.awaitTerminal()).status, "completed");
        assert.isTrue(controller.requests().some((request) => request.method === "turn/steer"));
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each([
    { codex: "records it", recorded: true, rejected: false, end: "completed" as const },
    { codex: "drops it on Stop", recorded: false, rejected: false, end: "interrupted" as const },
    { codex: "rejects it", recorded: false, rejected: true, end: "completed" as const },
    // The orchestrator requeues this one, so it must see it as unread.
    {
      codex: "rejects a requeued notice",
      recorded: false,
      rejected: true,
      requeuedIfUnread: true,
      end: "completed" as const,
    },
  ])("a steer stays pending until Codex records it: Codex $codex", (scenario) =>
    Effect.gen(function* () {
      const steerMessageId = MessageId.make("message-steer-delivery");
      const release = yield* Deferred.make<void>();
      const { harness, thread } = yield* openCodexHarness({
        scenario: `steer-delivery-${scenario.end}-${scenario.recorded}`,
        promptSuggestions: Effect.succeed(true),
        client: {
          onTurnStart: ({ threadId, turnId, controller }) =>
            Deferred.await(release).pipe(
              Effect.andThen(controller.completeTurn({ threadId, turnId, status: scenario.end })),
            ),
          onRequest: (method, params, ctrl, fallback) => {
            if (method === "thread/sample") return Effect.succeed({ text: "Run tests" });
            if (method !== "turn/steer") return fallback();
            const { threadId, expectedTurnId } = params as {
              readonly threadId: string;
              readonly expectedTurnId: string;
            };
            const record = scenario.recorded
              ? Effect.gen(function* () {
                  const item = {
                    type: "userMessage",
                    id: "steer-delivery-item",
                    clientId: steerMessageId,
                    content: [{ type: "text", text: "Use the smaller change.", text_elements: [] }],
                  };
                  yield* ctrl.emitItem({
                    phase: "started",
                    threadId,
                    turnId: expectedTurnId,
                    item,
                  });
                  yield* ctrl.emitItem({
                    phase: "completed",
                    threadId,
                    turnId: expectedTurnId,
                    item,
                  });
                })
              : Effect.void;
            return record.pipe(
              Effect.andThen(Deferred.succeed(release, undefined)),
              Effect.andThen(
                scenario.rejected
                  ? Effect.fail(codexRpcError(method, -32600, "no active turn to steer"))
                  : fallback(),
              ),
            );
          },
        },
      });
      const turn = yield* thread.startTurn("Work.", { createdBy: "agent", creationSource: "mcp" });
      yield* turn.awaitStarted();
      const steered = yield* turn
        .steer("Use the smaller change.", {
          messageId: steerMessageId,
          ...("requeuedIfUnread" in scenario ? { requeuedIfUnread: true } : {}),
        })
        .pipe(Effect.exit);
      assert.equal(Exit.isFailure(steered), scenario.rejected);
      assert.equal((yield* turn.awaitTerminal()).status, scenario.end);
      if (scenario.recorded) {
        const suggestion = yield* harness.awaitEventOf("prompt_suggestion.updated");
        assert.equal(suggestion.runId, turn.runId);
      }
      assert.deepEqual(
        harness.eventsOf("steer.updated").map((event) => ({
          messageId: event.messageId,
          status: event.status,
          runId: event.runId,
        })),
        [
          { messageId: steerMessageId, status: "pending", runId: turn.runId },
          ...(scenario.rejected || scenario.recorded
            ? [
                {
                  messageId: steerMessageId,
                  status: "requeuedIfUnread" in scenario ? "cancelled" : "completed",
                  runId: turn.runId,
                },
              ]
            : []),
        ],
      );
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("a skill mentioned in a steer is not sent to Codex as plain text", () =>
    Effect.gen(function* () {
      const release = yield* Deferred.make<void>();
      const { adapter, thread, controller } = yield* openCodexHarness({
        scenario: "steer-skill-mention",
        client: {
          onTurnStart: ({ threadId, turnId, controller }) =>
            Deferred.await(release).pipe(
              Effect.andThen(controller.completeTurn({ threadId, turnId, status: "completed" })),
            ),
          onRequest: (method, params, _ctrl, fallback) =>
            method === "skills/list"
              ? Effect.succeed({
                  data: ((params as { readonly cwds?: ReadonlyArray<string> }).cwds ?? []).map(
                    (cwd) => ({
                      cwd,
                      errors: [],
                      skills: [
                        {
                          name: "zebra-probe",
                          description: "Prints the probe code.",
                          enabled: true,
                          path: `${cwd}/.agents/skills/zebra-probe/SKILL.md`,
                          scope: "repo",
                        },
                      ],
                    }),
                  ),
                })
              : fallback(),
        },
      });
      const turn = yield* thread.startTurn("Work.");
      yield* turn.awaitStarted();
      const steered = yield* turn.steer("then run $zebra-probe").pipe(Effect.result);
      const needsOwnTurn = (text: string) =>
        adapter.needsOwnTurn!({ text, providerThreadId: thread.currentProviderThread().id });
      assert.isTrue(yield* needsOwnTurn("then run $zebra-probe"));
      assert.isFalse(yield* needsOwnTurn("then check $HOME/cache"));
      yield* Deferred.succeed(release, undefined);
      yield* turn.awaitTerminal();

      // Either the skill is bound to the steer, or the steer is declined and runs as its own turn.
      const steers = controller.requests().filter((request) => request.method === "turn/steer");
      if (steered._tag === "Failure") {
        assert.equal(steered.failure._tag, "ProviderAdapterSteerDeclinedError");
        assert.lengthOf(steers, 0);
      } else {
        const params = steers[0]?.params as
          | { readonly input: ReadonlyArray<{ readonly type: string }> }
          | undefined;
        assert.isTrue(
          params?.input.some((item) => item.type === "skill"),
          "the steer carried the skill mention as plain text",
        );
      }
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("stops a partial proposed plan when its turn is interrupted", () =>
    Effect.gen(function* () {
      const { harness, thread } = yield* openCodexHarness({
        scenario: "partial-plan-interrupted",
        client: {
          onTurnStart: ({ threadId, turnId, controller }) =>
            Effect.gen(function* () {
              yield* controller.emitItem({
                phase: "started",
                threadId,
                turnId,
                item: { type: "plan", id: "probe-plan", text: "" },
              });
              yield* controller.emitNotification("item/plan/delta", {
                threadId,
                turnId,
                itemId: "probe-plan",
                delta: "Partial plan",
              });
              yield* controller.completeTurn({ threadId, turnId, status: "interrupted" });
            }),
        },
      });
      const { terminal } = yield* thread.turn("Plan the change.", {
        runtimePolicy: { interactionMode: "plan" },
      });
      assert.equal(terminal.status, "interrupted");
      const lastItem = harness.turnItems().findLast((item) => item.type === "proposed_plan");
      const lastNode = harness
        .eventsOf("node.updated")
        .findLast((event) => event.node.kind === "plan")?.node;
      assert.deepInclude(lastItem, {
        markdown: "Partial plan",
        status: "interrupted",
        streaming: false,
      });
      assert.isNotNull(lastItem?.completedAt);
      assert.equal(lastNode?.status, "interrupted");
      assert.isNotNull(lastNode?.completedAt);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each(["before", "after"] as const)(
    "rejects a previous run's native turn when it completes %s the new start response",
    (completionOrder) =>
      Effect.gen(function* () {
        let startCount = 0;
        const { harness, thread } = yield* openCodexHarness({
          scenario: `reused-turn-${completionOrder}`,
          client: {
            onRequest: (method, params, ctrl, fallback) => {
              if (method !== "turn/start") return fallback();
              startCount += 1;
              const threadId = (params as { readonly threadId: string }).threadId;
              if (startCount === 1) {
                return ctrl
                  .schedule(ctrl.emitTurnStarted({ threadId, turnId: "reused-turn" }))
                  .pipe(
                    Effect.as({
                      turn: {
                        id: "reused-turn",
                        items: [],
                        itemsView: "notLoaded",
                        status: "inProgress",
                        error: null,
                        startedAt: 1_782_622_440,
                        completedAt: null,
                        durationMs: null,
                      },
                    }),
                  );
              }
              if (startCount === 2) {
                const reply = {
                  turn: {
                    id: "reused-turn",
                    items: [],
                    itemsView: "notLoaded",
                    status: "inProgress",
                    error: null,
                    startedAt: 1_782_622_440,
                    completedAt: null,
                    durationMs: null,
                  },
                };
                return completionOrder === "before"
                  ? ctrl
                      .completeTurn({ threadId, turnId: "reused-turn", status: "completed" })
                      .pipe(Effect.as(reply))
                  : ctrl
                      .schedule(
                        ctrl.completeTurn({ threadId, turnId: "reused-turn", status: "completed" }),
                      )
                      .pipe(Effect.as(reply));
              }
              return fallback();
            },
          },
        });
        const first = yield* thread.startTurn("work");
        const replacement = yield* thread.startTurn("work").pipe(Effect.result);
        assert.equal(replacement._tag, "Failure");
        if (replacement._tag === "Failure") {
          assert.equal(replacement.failure._tag, "ProviderAdapterTurnStartError");
          assert.instanceOf(
            replacement.failure.cause,
            ProviderAdapter.ProviderAdapterProtocolError,
          );
        }
        yield* first.awaitTerminal();
        assert.deepEqual(
          harness.terminals().map((event) => event.runOrdinal),
          [1],
        );
        const { terminal } = yield* thread.turn("work");
        assert.equal(terminal.status, "completed");
        assert.deepEqual(
          harness.terminals().map((event) => [event.runOrdinal, event.status]),
          [
            [1, "completed"],
            [3, "completed"],
          ],
        );
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each(["supported", "unsupported", "invalid"] as const)(
    "delivers native history with %s app-server protocol",
    (response) =>
      Effect.gen(function* () {
        const history: ProviderAdapter.ProviderAdapterHistoricalContext = {
          context: "Historical conversation",
          messages: (["user", "assistant"] as const).map((role) => ({
            role,
            text:
              role === "user"
                ? "Original request\n" + "界".repeat(300)
                : "Partial interrupted work",
            threadId: ThreadId.make("source"),
            runId: RunId.make("source-run"),
            itemId: TurnItemId.make(`source-${role}`),
            providerThreadId: null,
            kind: `${role}_message`,
            status: "interrupted",
          })),
        };
        const expectedItems = historyResponseItems(history.messages, history.context);
        const { harness, thread, controller } = yield* openCodexHarness({
          scenario: `inject-${response}`,
          client: {
            onRequest: (method, params, _ctrl, fallback) => {
              if (method !== "thread/inject_items") return fallback();
              assert.deepEqual((params as { readonly items: unknown }).items, expectedItems);
              if (response === "supported") return Effect.succeed({});
              return Effect.fail(
                codexRpcError(
                  method,
                  response === "unsupported" ? -32601 : -32602,
                  "Injection rejected",
                ),
              );
            },
          },
        });
        const injection = yield* harness.session.injectHistory!({
          providerThread: thread.currentProviderThread(),
          ...history,
        }).pipe(Effect.result);
        if (response === "invalid") {
          assert.equal(injection._tag, "Failure");
          if (injection._tag === "Failure") {
            assert.equal(injection.failure._tag, "ProviderAdapterProtocolError");
            assert.propertyVal(injection.failure.cause, "code", -32602);
            assert.notProperty(injection.failure, "payload");
          }
          assert.isFalse(controller.requests().some((request) => request.method === "turn/start"));
          return;
        }
        assert.equal(injection._tag, "Success");
        if (injection._tag === "Success") assert.equal(injection.success, response === "supported");
        yield* thread.turn("Only the current request");
        const methods = controller.requests().map((request) => request.method);
        assert.isBelow(methods.indexOf("thread/inject_items"), methods.indexOf("turn/start"));
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("adds session MCP servers, stdio thread ids, user MCP servers and skill switches", () =>
    Effect.gen(function* () {
      const scenario = "launch-mcp-servers";
      let relayed: ReadonlyArray<string> | undefined;
      yield* (yield* McpProviderSessions.McpProviderSessions).set({
        environmentId: EnvironmentId.make("environment-codex-mcp"),
        threadId: ThreadId.make(`thread-${scenario}`),
        providerSessionId: `provider-session-${scenario}`,
        providerInstanceId: ProviderInstanceId.make("codex"),
        endpoint: "http://127.0.0.1:43123/mcp",
        authorizationHeader: "Bearer secret-codex-token",
        browserToolsAvailable: true,
        relayCommands: (session) =>
          Effect.sync(() => {
            relayed ??= session.tools?.servers.flatMap(({ name, transport, eager }) =>
              transport.type === "stdio" && !eager ? [name] : [],
            );
            return session;
          }),
        tools: {
          servers: [
            {
              name: "shared",
              transport: {
                type: "stdio",
                command: "node",
                args: ["shared.js"],
                env: [
                  { name: "SOURCE", value: "pilot", sensitive: false },
                  { name: "T3CODE_THREAD_ID", value: "stale", sensitive: false },
                ],
              },
            },
            {
              name: "managed",
              transport: { type: "stdio", command: "node", args: [], env: [] },
            },
            {
              name: "devtools",
              transport: {
                type: "stdio",
                command: "C:\\Program Files\\nodejs\\npx.cmd",
                args: ["chrome-devtools-mcp@latest"],
                env: [],
              },
            },
            {
              name: "remote",
              transport: { type: "stdio", command: "node", args: [], env: [] },
            },
            {
              name: "switched",
              transport: { type: "http", url: "https://example.com/mcp", headers: [] },
            },
            {
              name: "linear",
              transport: {
                type: "http",
                url: "https://mcp.linear.app/mcp",
                headers: [{ name: "Authorization", value: "Bearer lin", sensitive: true }],
              },
            },
            {
              name: "gmail",
              transport: {
                type: "http",
                url: "https://gmailmcp.googleapis.com/mcp/v1",
                headers: [],
                oauth: {
                  clientId: "client-id",
                  clientSecret: { value: "client-secret", sensitive: true },
                },
              },
            },
          ],
          disabledSkills: ["grill-me"],
          disabledAgentMcpServers: ["absent", "dotted.name", "remote"],
          fingerprint: "a",
        },
      });
      const { controller, harness } = yield* openCodexHarness({
        scenario,
        client: {
          onRequest: (method, _params, _ctrl, fallback) =>
            method === "config/read"
              ? Effect.succeed({
                  config: {
                    mcp_servers: {
                      envprobe: { command: "python3", env: { FOO: "bar" } },
                      playwright: {
                        command: "npx",
                        args: ["-y", "@playwright/mcp@latest"],
                        startup_timeout_sec: 60,
                      },
                      gateway: {
                        command: "node",
                        args: ["./gateway.mjs", "--package", "@playwright/mcp@latest"],
                      },
                      wrapped: { command: "npx", args: ["-p", "@playwright/mcp", "gateway"] },
                      shared: { command: "node" },
                      switched: { command: "node" },
                      remote: { url: "https://example.com/mcp" },
                      "dotted.name": { command: "node" },
                    },
                  },
                  origins: {},
                })
              : fallback(),
        },
      });
      const startParams = controller.requests().find((request) => request.method === "thread/start")
        ?.params as { readonly config?: Record<string, unknown> };
      const config = startParams?.config ?? {};
      assert.equal(config[T3_THREAD_ENV_KEY], `thread-${scenario}`);
      // A gateway that only gets a browser server's package as an argument is another server.
      for (const name of ["envprobe", "gateway", "wrapped"])
        assert.equal(config[`mcp_servers.${name}.env.T3CODE_THREAD_ID`], `thread-${scenario}`);
      assert.equal(config["mcp_servers.envprobe.env.T3CODE_MCP_SERVER"], "1");
      // Codex finds a server's saved tools by its env, so a browser server's is the same in every
      // thread. The start limit is what differs, or Codex could share the browser.
      assert.notProperty(config, "mcp_servers.playwright.env.T3CODE_THREAD_ID");
      const playwrightLimit = Number(config["mcp_servers.playwright.startup_timeout_sec"]);
      assert.isTrue(playwrightLimit > 60 && playwrightLimit < 61);
      const devtools = config["mcp_servers.devtools"] as {
        readonly env: unknown;
        readonly startup_timeout_sec: number;
      };
      assert.deepEqual(devtools.env, { T3CODE_MCP_SERVER: "1" });
      assert.isTrue(devtools.startup_timeout_sec > 30 && devtools.startup_timeout_sec < 31);
      // Threads with the same limit could share a browser. A string hash gave these two the same.
      for (const id of [
        "b6b85e5f-d5c3-4f34-94c3-0d77bfc71c33",
        "9c72d4d3-9975-4615-bcaa-035b864fac69",
      ])
        yield* harness.ensureThread({ threadId: ThreadId.make(id) });
      const limits = controller
        .requests()
        .filter((request) => request.method === "thread/start")
        .map(({ params }) => {
          const { config } = params as { readonly config: Record<string, unknown> };
          return config["mcp_servers.playwright.startup_timeout_sec"];
        });
      assert.equal(new Set(limits).size, 3);
      assert.deepEqual(config["mcp_servers.shared"], {
        command: "node",
        args: ["shared.js"],
        env: { SOURCE: "pilot", T3CODE_THREAD_ID: `thread-${scenario}`, T3CODE_MCP_SERVER: "1" },
      });
      assert.deepEqual(config["mcp_servers.managed"], {
        command: "node",
        args: [],
        env: { T3CODE_THREAD_ID: `thread-${scenario}`, T3CODE_MCP_SERVER: "1" },
      });
      // Codex merges entries of one name and refuses a command with a URL, so its own one stays.
      assert.notProperty(config, "mcp_servers.switched");
      assert.notProperty(config, "mcp_servers.remote");
      // A command it already has under that name stays a command, not a relay address.
      assert.deepEqual(relayed, ["managed", "devtools"]);
      assert.equal(config["mcp_servers.remote.enabled"], false);
      assert.deepEqual(config["mcp_servers.linear"], {
        url: "https://mcp.linear.app/mcp",
        http_headers: { Authorization: "Bearer lin" },
      });
      assert.deepEqual(config["mcp_servers.gmail"], {
        url: "https://gmailmcp.googleapis.com/mcp/v1",
        http_headers: {},
        oauth: { client_id: "client-id", client_secret: "client-secret" },
      });
      assert.isUndefined(config.mcp_servers);
      assert.deepEqual(config.skills, { config: [{ name: "grill-me", enabled: false }] });
      assert.deepEqual(config["mcp_servers.t3-code"], {
        url: "http://127.0.0.1:43123/mcp",
        tool_timeout_sec: 3_900,
        http_headers: { Authorization: "Bearer secret-codex-token" },
        disabled_tools: ["t3_thread_wait", "delegate_task"],
      });
      assert.deepEqual(config["mcp_servers.t3-code-direct"], {
        url: "http://127.0.0.1:43123/mcp",
        tool_timeout_sec: 3_900,
        http_headers: {
          Authorization: "Bearer secret-codex-token",
          "t3-direct-tools": "1",
        },
        enabled_tools: ["t3_thread_wait", "delegate_task"],
        omit_tools_from: ["code_mode", "deferred"],
      });
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("asks Codex to refresh MCP tools when a server says its list changed", () =>
    Effect.gen(function* () {
      const { controller } = yield* openCodexHarness({ scenario: "mcp-tool-list-changed" });
      const startParams = controller.requests().find((request) => request.method === "thread/start")
        ?.params as { readonly config?: Record<string, unknown> };
      assert.equal(startParams?.config?.["features.mcp_tool_list_changed"], true);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("waits for native start before interrupting an acknowledged queued turn", () =>
    Effect.gen(function* () {
      let interruptSent = false;
      let interruptReleased = false;
      const goalAnswer = yield* Deferred.make<void>();
      const { harness, thread, controller, hasPendingBackgroundWork } = yield* openCodexHarness({
        scenario: "early-stop-await-native-start",
        client: {
          onRequest: (method, params, ctrl, fallback) => {
            if (method === "thread/goal/set") {
              const { threadId } = params as { readonly threadId: string };
              return Deferred.await(goalAnswer).pipe(
                Effect.as({ goal: codexGoal(threadId, "paused", 10) }),
              );
            }
            if (method === "turn/start") {
              const threadId = (params as { readonly threadId: string }).threadId;
              return ctrl
                .schedule(
                  Effect.sleep("70 seconds").pipe(
                    Effect.andThen(ctrl.emitTurnStarted({ threadId, turnId: "early-stop-turn" })),
                  ),
                )
                .pipe(
                  Effect.as({
                    turn: {
                      id: "early-stop-turn",
                      items: [],
                      itemsView: "notLoaded",
                      status: "inProgress",
                      error: null,
                      startedAt: null,
                      completedAt: null,
                      durationMs: null,
                    },
                  }),
                );
            }
            if (method === "turn/interrupt") {
              interruptSent = true;
              const { threadId, turnId } = params as {
                readonly threadId: string;
                readonly turnId: string;
              };
              return ctrl
                .schedule(
                  Effect.delay(
                    ctrl.completeTurn({ threadId, turnId, status: "interrupted" }),
                    "15 seconds",
                  ),
                )
                .pipe(
                  Effect.andThen(Effect.never),
                  Effect.ensuring(
                    Effect.sync(() => {
                      interruptReleased = true;
                    }),
                  ),
                );
            }
            return fallback();
          },
        },
      });
      const turn = yield* thread.startTurn("Run a command.");
      const providerTurnId = yield* deriveCodexTurnId("early-stop-turn");
      yield* controller.emitGoalUpdated({
        threadId: thread.currentProviderThread().nativeThreadRef!.nativeId!,
        status: "active",
      });
      yield* harness.awaitEventOf(
        "provider_thread.updated",
        (event) => event.providerThread.goal?.status === "active",
      );
      const interrupt = yield* turn
        .interrupt({ providerTurnId })
        .pipe(Effect.flip, Effect.forkScoped);
      yield* TestClock.adjust("10 seconds");
      assert.isEmpty(harness.terminals());
      assert.isFalse(interruptSent, "Stop must not reach Codex before native turn/started");
      assert.equal((yield* Fiber.join(interrupt))._tag, "ProviderAdapterInterruptTimeoutError");
      assert.isTrue(controller.requests().some((r) => r.method === "thread/goal/set"));
      yield* TestClock.adjust(59_999);
      assert.isFalse(interruptSent);
      yield* TestClock.adjust(1);
      assert.isTrue(interruptSent);
      yield* TestClock.adjust("10 seconds");
      assert.isTrue(interruptReleased);
      assert.isEmpty(harness.terminals());
      yield* TestClock.adjust("5 seconds");
      assert.equal((yield* turn.awaitTerminal()).status, "interrupted");
      // Codex still holds the thread's queue for the goal pause nobody waits for.
      assert.isTrue(yield* hasPendingBackgroundWork);
      yield* Deferred.succeed(goalAnswer, undefined);
      yield* TestClock.adjust("1 second");
      assert.isFalse(yield* hasPendingBackgroundWork);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("keeps an accepted turn stoppable when Stop interrupts its start", () =>
    Effect.gen(function* () {
      const accepted = yield* Deferred.make<void>();
      const release = yield* Deferred.make<void>();
      const { harness, thread, controller, nativeThreadId } = yield* openCodexHarness({
        scenario: "cancelled-accepted-start",
        client: {
          onRequest: (method, params, ctrl, fallback) => {
            if (method === "turn/start") {
              return Deferred.succeed(accepted, undefined).pipe(
                Effect.andThen(Deferred.await(release)),
                Effect.andThen(
                  Effect.succeed({
                    turn: {
                      id: "cancelled-start-turn",
                      items: [],
                      itemsView: "notLoaded",
                      status: "inProgress",
                      error: null,
                      startedAt: 1_782_622_440,
                      completedAt: null,
                      durationMs: null,
                    },
                  }),
                ),
              );
            }
            if (method === "turn/interrupt") {
              const { threadId, turnId } = params as {
                readonly threadId: string;
                readonly turnId: string;
              };
              return ctrl
                .schedule(ctrl.completeTurn({ threadId, turnId, status: "interrupted" }))
                .pipe(Effect.as({}));
            }
            return fallback();
          },
        },
      });
      const starting = yield* thread.startTurn("Run a command.").pipe(Effect.forkScoped);
      yield* Deferred.await(accepted);
      yield* Fiber.interrupt(starting);
      yield* controller.emitTurnStarted({
        threadId: nativeThreadId(),
        turnId: "cancelled-start-turn",
      });
      const providerTurnId = yield* deriveCodexTurnId("cancelled-start-turn");
      const stopped = yield* harness.session
        .interruptTurn({ providerThread: thread.currentProviderThread(), providerTurnId })
        .pipe(Effect.exit);
      assert.isTrue(Exit.isSuccess(stopped), "Stop must reach the turn Codex accepted");
      const terminal = yield* harness.awaitEventOf("turn.terminal");
      assert.equal(terminal.status, "interrupted");
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("samples a next-prompt suggestion only when enabled for the turn", () =>
    Effect.gen(function* () {
      const enabled = yield* Ref.make(true);
      const { harness, thread, controller, serverConfig, nativeThreadId } = yield* openCodexHarness(
        {
          scenario: "prompt-suggestion",
          promptSuggestions: Ref.get(enabled),
          client: {
            onRequest: (method, params, _ctrl, fallback) =>
              method === "thread/sample"
                ? Effect.succeed({
                    sourceTurnId: (params as { readonly expectedTurnId: string }).expectedTurnId,
                    responseId: "resp-suggest",
                    text: "  add tests for subtract\n",
                    inputTokens: 11448,
                    cachedInputTokens: 11264,
                    outputTokens: 16,
                  })
                : fallback(),
          },
        },
      );
      yield* thread.turn("Review this change.", { createdBy: "agent", creationSource: "mcp" });
      const { turn: human } = yield* thread.turn("Add a subtract function.", {
        creationSource: "mobile",
      });
      const suggestion = yield* harness.awaitEventOf("prompt_suggestion.updated");
      assert.deepEqual(suggestion, {
        type: "prompt_suggestion.updated",
        driver: CODEX_DRIVER_KIND,
        threadId: thread.threadId,
        runId: human.runId,
        text: "add tests for subtract",
      });

      const fs = yield* FileSystem.FileSystem;
      const receipt = yield* fs.readFileString(
        `${CodexSampleUsage.instanceDirectory(yield* Path.Path, serverConfig.stateDir, CODEX_DEFAULT_INSTANCE_ID)}/${encodeURIComponent(nativeThreadId())}.jsonl`,
      );
      assert.include(receipt, '"response_id":"resp-suggest"');
      assert.include(receipt, '"cached_input_tokens":11264');
      assert.notInclude(receipt, "add tests for subtract");

      yield* thread.turn("Check CI.", { scheduledTaskId: ScheduledTaskId.make("check-ci") });
      yield* thread.turn("/compact");
      yield* Ref.set(enabled, false);
      yield* thread.turn("Continue the task.");
      const sampleRequests = controller
        .requests()
        .filter((request) => request.method === "thread/sample");
      assert.lengthOf(sampleRequests, 1);
      const sample = sampleRequests[0]?.params;
      assert.isObject(sample);
      assert.deepInclude(sample, {
        prompt: PROMPT_SUGGESTION_INSTRUCTION,
        turnTrigger: "automation",
      });
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("keeps suggestions when recording usage fails", () =>
    Effect.gen(function* () {
      const { harness, thread } = yield* openCodexHarness({
        scenario: "suggestion-usage-failure",
        promptSuggestions: Effect.succeed(true),
        sampleUsage: {
          record: () =>
            Effect.fail(
              new CodexSampleUsage.CodexSampleUsageWriteError({
                stage: "usage.append",
                cause: "disk unavailable",
              }),
            ),
        },
        client: {
          onRequest: (method, _params, _ctrl, fallback) =>
            method === "thread/sample" ? Effect.succeed({ text: "Add tests" }) : fallback(),
        },
      });
      yield* thread.turn("Continue the task.");
      assert.equal((yield* harness.awaitEventOf("prompt_suggestion.updated")).text, "Add tests");
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("records sample usage when the sample has no suggestion", () =>
    Effect.gen(function* () {
      const recorded = yield* Deferred.make<unknown>();
      const response = {
        text: null,
        responseId: "empty-sample",
        inputTokens: 100,
        cachedInputTokens: 80,
        outputTokens: 5,
      };
      const { thread } = yield* openCodexHarness({
        scenario: "empty-suggestion",
        promptSuggestions: Effect.succeed(true),
        sampleUsage: {
          record: (sample) => Deferred.succeed(recorded, sample.response).pipe(Effect.asVoid),
        },
        client: {
          onRequest: (method, _params, _ctrl, fallback) =>
            method === "thread/sample" ? Effect.succeed(response) : fallback(),
        },
      });
      yield* thread.turn("Continue the task.");
      assert.deepEqual(yield* Deferred.await(recorded), response);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect(
    "keeps an asynchronous Codex question actionable after completion and reports billed usage",
    () =>
      Effect.gen(function* () {
        const usage = {
          totalTokens: 15,
          inputTokens: 10,
          cachedInputTokens: 2,
          outputTokens: 5,
          reasoningOutputTokens: 1,
        };
        const { harness, thread } = yield* openCodexHarness({
          scenario: "async-question",
          client: {
            onTurnStart: ({ threadId, turnId, controller }) =>
              Effect.gen(function* () {
                yield* controller.emitItem({
                  phase: "completed",
                  threadId,
                  turnId,
                  item: {
                    type: "agentMessage",
                    id: "async-question-item",
                    text: "Which branch?",
                    delivery: "async",
                    questions: [{ title: "Which branch?", options: ["main", "dev"] }],
                  },
                });
                yield* controller.emitNotification("thread/tokenUsage/updated", {
                  threadId,
                  turnId,
                  tokenUsage: { total: usage, last: usage, modelContextWindow: 200_000 },
                });
                yield* controller.completeTurn({ threadId, turnId, status: "completed" });
              }),
          },
        });
        const { turn } = yield* thread.turn("Continue while I decide.");
        const requests = harness.requests();
        assert.lengthOf(requests, 1);
        assert.equal(requests[0]?.status, "pending");
        assert.deepEqual(requests[0]?.responseCapability, { type: "message" });
        const questionItem = harness.turnItems().find((item) => item.type === "user_input_request");
        assert.equal(questionItem?.type, "user_input_request");
        if (questionItem?.type === "user_input_request") {
          assert.deepEqual(
            questionItem.questions[0]?.options.map((option) => option.label),
            ["main", "dev"],
          );
          assert.equal(questionItem.responseMode, "message");
        }
        const questionNode = harness
          .eventsOf("node.updated")
          .find((event) => event.node.id === requests[0]?.nodeId)?.node;
        assert.equal(questionNode?.countsForRun, false);
        const contextTurn = harness
          .eventsOf("provider_turn.updated")
          .find((event) => event.providerTurn.tokenUsage !== undefined)?.providerTurn;
        assert.equal(contextTurn?.runAttemptId, turn.attemptId);
        assert.equal(contextTurn?.tokenUsage?.usedTokens, 15);
        assert.equal(contextTurn?.tokenUsage?.maxTokens, 200_000);
        const completed = harness
          .eventsOf("provider_turn.updated")
          .find((event) => event.providerTurn.status === "completed")?.providerTurn;
        assert.deepEqual(completed?.turnTokenUsage, {
          usageStatus: "complete",
          usageScope: "main_agent",
          hasSubagents: false,
          inputTokens: 10,
          cachedInputTokens: 2,
          outputTokens: 5,
          reasoningTokens: 1,
        });
        assert.isEmpty(assistantMessages(harness));
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("returns a Codex question's answer under its native question id", () =>
    Effect.gen(function* () {
      let answerPayload: unknown;
      const { harness, thread } = yield* openCodexHarness({
        scenario: "question-native-id",
        client: {
          onTurnStart: ({ threadId, turnId, controller }) =>
            Effect.gen(function* () {
              answerPayload = yield* controller.sendServerRequest("item/tool/requestUserInput", {
                threadId,
                turnId,
                itemId: "question-id-item",
                isBlocking: true,
                questions: [
                  {
                    id: " choice ",
                    header: "Choice",
                    question: "Which option?",
                    options: [{ label: "A", description: "Option A" }],
                  },
                ],
              });
              yield* controller.completeTurn({ threadId, turnId, status: "completed" });
            }),
        },
      });
      const turn = yield* thread.startTurn("Pick one.");
      const request = yield* turn.awaitRequest();
      const questionItem = harness.turnItems().find((item) => item.type === "user_input_request");
      assert.equal(questionItem?.type, "user_input_request");
      const publishedId =
        questionItem?.type === "user_input_request" ? questionItem.questions[0]!.id : "";
      yield* turn.respond({ requestId: request.id, answers: { [publishedId]: ["A"] } });
      yield* turn.awaitTerminal();
      assert.deepEqual(answerPayload, { answers: { " choice ": { answers: ["A"] } } });
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("signs a Codex MCP server in only while it isn't connected in the thread", () =>
    Effect.gen(function* () {
      let statusCalls = 0;
      const authorizationUrl =
        "https://linear.example/authorize?redirect_uri=http%3A%2F%2F127.0.0.1%3A50123%2Fcallback%2Fabc&state=s1";
      const { harness, thread } = yield* openCodexHarness({
        scenario: "codex-mcp-sign-in",
        client: {
          onRequest: (method, params, ctrl, fallback) => {
            if (method === "mcpServerStatus/list") {
              statusCalls += 1;
              return Effect.succeed({
                data: [
                  {
                    name: "linear",
                    runtimeStatus: statusCalls === 1 ? "connected" : "authenticationRequired",
                    authStatus: "oAuth",
                    tools: {},
                    resources: [],
                    resourceTemplates: [],
                  },
                ],
              });
            }
            if (method === "mcpServer/oauth/login") {
              const threadId = (params as { readonly threadId: string }).threadId;
              return ctrl
                .schedule(
                  ctrl.emitNotification("mcpServer/oauthLogin/completed", {
                    name: "linear",
                    threadId,
                    success: true,
                  }),
                )
                .pipe(Effect.as({ authorizationUrl }));
            }
            return fallback();
          },
        },
      });
      const mcpSignIn = harness.session.mcpSignIn!;
      const input = { providerThread: thread.currentProviderThread(), server: "linear" };
      assert.deepEqual(yield* mcpSignIn.start(input), { authorizationUrl: null });
      assert.deepEqual(yield* mcpSignIn.start(input), { authorizationUrl });
      yield* mcpSignIn.complete({
        ...input,
        callbackUrl: "127.0.0.1:50123/callback/abc?code=c1&state=s1",
      });
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each(["before", "during"] as const)(
    "keeps MCP startup failures %s the turn out of chat and routes sign-in to the session",
    (timing) =>
      Effect.gen(function* () {
        const emitStartup = (
          ctrl: Parameters<NonNullable<FakeCodexClientOptions["onTurnStart"]>>[0]["controller"],
          threadId: string,
        ) =>
          Effect.gen(function* () {
            yield* ctrl.emitNotification("mcpServer/startupStatus/updated", {
              threadId,
              name: "example_mcp",
              status: "starting",
              error: null,
              failureReason: null,
            });
            yield* ctrl.emitNotification("mcpServer/startupStatus/updated", {
              threadId,
              name: "example_mcp",
              status: "failed",
              error: "MCP client for `example_mcp` failed to start",
              failureReason: null,
            });
            yield* ctrl.emitNotification("mcpServer/startupStatus/updated", {
              threadId,
              name: "login_mcp",
              status: "failed",
              error: "The login_mcp MCP server is not logged in. Run `codex mcp login login_mcp`.",
              failureReason: null,
            });
          });
        const { harness, thread, controller, nativeThreadId } = yield* openCodexHarness({
          scenario: `mcp-startup-failed-${timing}`,
          client: {
            onTurnStart: ({ threadId, turnId, controller }) =>
              (timing === "during" ? emitStartup(controller, threadId) : Effect.void).pipe(
                Effect.andThen(controller.completeTurn({ threadId, turnId, status: "completed" })),
              ),
          },
        });
        const sessions = yield* McpProviderSessions.McpProviderSessions;
        if (timing === "before") {
          yield* emitStartup(controller, nativeThreadId());
          yield* sessions.startupFailureChanges.pipe(
            Stream.filter((failures) => failures.length === 2),
            Stream.runHead,
          );
        }
        yield* thread.turn("use example_mcp");
        assert.isEmpty(harness.turnItems().filter((item) => item.type === "system_notice"));
        const failures = yield* sessions.startupFailures;
        assert.deepEqual(
          failures.map(({ name, signIn }) => [name, signIn]),
          [
            ["example_mcp", undefined],
            [
              "login_mcp",
              { threadId: thread.threadId, providerThreadId: thread.currentProviderThread().id },
            ],
          ],
        );
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("stops asking for commands the user allowed for the session", () =>
    Effect.gen(function* () {
      const decisions: Array<[string, unknown]> = [];
      let turnIndex = 0;
      const patchReceived = yield* Deferred.make<void>();
      const { harness, thread } = yield* openCodexHarness({
        scenario: "codex-session-approvals",
        client: {
          onTurnStart: ({ threadId, turnId, controller }) =>
            Effect.gen(function* () {
              const current = turnIndex++;
              const ask = (kind: "commandExecution" | "fileChange", itemId: string) =>
                controller
                  .sendServerRequest(`item/${kind}/requestApproval`, {
                    threadId,
                    turnId,
                    itemId,
                    startedAtMs: 1_782_622_441_000,
                    ...(kind === "commandExecution" ? { command: `cat ${itemId}` } : {}),
                  })
                  .pipe(Effect.tap((res) => Effect.sync(() => decisions.push([itemId, res]))));
              if (current === 0) {
                yield* ask("commandExecution", "first-command");
                // Leave first-patch pending across turn 0 completion into turn 1 (full-access).
                yield* controller.schedule(ask("fileChange", "first-patch"));
                yield* Deferred.await(patchReceived);
                yield* ask("commandExecution", "second-command");
              } else if (current === 2) {
                yield* ask("commandExecution", "third-command");
                yield* ask("fileChange", "second-patch");
              }
              yield* controller.completeTurn({ threadId, turnId, status: "completed" });
            }),
        },
      });
      const seen = new Set<string>();
      const answerNext = (
        expectedCount: number,
        kind: "command" | "file-change",
        decision: ProviderApprovalDecision,
      ) =>
        Effect.gen(function* () {
          const request = yield* harness.awaitRequest(
            (candidate) =>
              candidate.status === "pending" && candidate.kind === kind && !seen.has(candidate.id),
          );
          seen.add(request.id);
          assert.equal(harness.requests().length, expectedCount);
          yield* harness.session.respondToRuntimeRequest({ requestId: request.id, decision });
        });

      const t1 = yield* thread.startTurn("Review round 1.", {
        runtimePolicy: { runtimeMode: "approval-required" },
      });
      yield* answerNext(1, "command", "acceptForSession");
      // second-command auto-approves for session; first-patch stays pending.
      yield* harness.awaitRequest((r) => r.kind === "file-change");
      yield* Deferred.succeed(patchReceived, undefined);
      yield* t1.awaitTerminal();

      const t2 = yield* thread.startTurn("Review round 2.", {
        runtimePolicy: { runtimeMode: "full-access" },
      });
      yield* answerNext(2, "file-change", "acceptForSession");
      yield* t2.awaitTerminal();

      // Leaving full-access back to approval-required resets session grants.
      const t3 = yield* thread.startTurn("Review round 3.", {
        runtimePolicy: { runtimeMode: "approval-required" },
      });
      yield* answerNext(3, "command", "accept");
      yield* answerNext(4, "file-change", "accept");
      yield* t3.awaitTerminal();

      assert.lengthOf(harness.requests(), 4);
      assert.deepInclude(decisions, ["second-command", { decision: "acceptForSession" }]);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );
});

describe("CodexAdapter compaction, hooks, audio, effort & thread resume", () => {
  it.effect.each([
    { userAgent: "T3 Code/0.156.1", restores: true },
    { userAgent: "T3 Code/0.171.0", restores: false },
  ])(
    "handles T3 context restoration after compaction on $userAgent (restores=$restores)",
    ({ userAgent, restores }) =>
      Effect.gen(function* () {
        const wireOrder: Array<string> = [];
        const restoreRequested = yield* Deferred.make<void>();
        const modelSelection = {
          ...CODEX_TEST_MODEL_SELECTION,
          options: [{ id: "cyberAccessProgram", value: "standard" }],
        };
        const { thread, controller } = yield* openCodexHarness({
          scenario: `context-compaction-${restores}`,
          models: Effect.succeed<ReadonlyArray<ServerProviderModel>>([
            {
              slug: modelSelection.model,
              name: modelSelection.model,
              isCustom: false,
              capabilities: {
                optionDescriptors: [
                  {
                    id: "cyberAccessProgram",
                    label: "Cyber Access",
                    type: "select",
                    options: [
                      { id: "standard", label: "Standard" },
                      { id: "daybreakBlue", label: "Daybreak Blue", isDefault: true },
                    ],
                    currentValue: "daybreakBlue",
                  },
                ],
              },
            },
          ]),
          client: {
            userAgent,
            onTurnStart: ({ threadId, turnId, controller }) =>
              Effect.gen(function* () {
                wireOrder.push("item/completed");
                yield* controller.emitItem({
                  phase: "completed",
                  threadId,
                  turnId,
                  item: { type: "contextCompaction", id: "compact-context" },
                });
                wireOrder.push("turn/completed");
                yield* controller.completeTurn({ threadId, turnId, status: "completed" });
              }),
            onRequest: (method, _params, _ctrl, fallback) => {
              if (method === "thread/inject_items") {
                wireOrder.push(method);
                return Deferred.succeed(restoreRequested, undefined).pipe(
                  Effect.andThen(Effect.succeed({})),
                );
              }
              return fallback();
            },
          },
        });
        yield* (yield* McpProviderSessions.McpProviderSessions).set({
          environmentId: EnvironmentId.make("test"),
          threadId: thread.threadId,
          providerSessionId: "context-session",
          providerInstanceId: ProviderInstanceId.make("codex"),
          endpoint: "http://127.0.0.1:43123/mcp",
          authorizationHeader: "Bearer test",
          browserToolsAvailable: true,
        });
        const { terminal } = yield* thread.turn("work", { modelSelection });
        assert.equal(terminal.status, "completed");
        if (restores) {
          yield* Deferred.await(restoreRequested);
          assert.deepEqual(wireOrder, ["item/completed", "turn/completed", "thread/inject_items"]);
        } else {
          assert.isFalse(
            controller.requests().some((request) => request.method === "thread/inject_items"),
          );
        }
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("compacts Codex with the native RPC and completes the compaction turn", () =>
    Effect.gen(function* () {
      const { harness, thread } = yield* openCodexHarness({
        scenario: "native-compaction",
        client: {
          onRequest: (method, params, ctrl, fallback) => {
            if (method !== "thread/compact/start") return fallback();
            const threadId = (params as { readonly threadId: string }).threadId;
            return ctrl
              .schedule(
                Effect.gen(function* () {
                  yield* ctrl.emitTurnStarted({ threadId, turnId: "compact-turn" });
                  const breakdown = (totalTokens: number, inputTokens = totalTokens) => ({
                    totalTokens,
                    inputTokens,
                    cachedInputTokens: 0,
                    outputTokens: 0,
                    reasoningOutputTokens: 0,
                  });
                  const reportUsage = (last: ReturnType<typeof breakdown>) =>
                    ctrl.emitNotification("thread/tokenUsage/updated", {
                      threadId,
                      turnId: "compact-turn",
                      tokenUsage: {
                        total: breakdown(2_000_000),
                        last,
                        modelContextWindow: 200_000,
                      },
                    });
                  yield* reportUsage(breakdown(175_000));
                  const item = { type: "contextCompaction", id: "compact-item" };
                  yield* ctrl.emitItem({
                    phase: "started",
                    threadId,
                    turnId: "compact-turn",
                    item,
                  });
                  yield* reportUsage(breakdown(19_000, 0));
                  yield* ctrl.emitItem({
                    phase: "completed",
                    threadId,
                    turnId: "compact-turn",
                    item,
                  });
                  yield* ctrl.completeTurn({
                    threadId,
                    turnId: "compact-turn",
                    status: "completed",
                  });
                }),
              )
              .pipe(Effect.as({}));
          },
        },
      });
      const turn = yield* thread.compact("/compact");
      assert.equal((yield* turn.awaitTerminal()).status, "completed");
      const items = harness
        .eventsOf("turn_item.updated")
        .flatMap((event) => (event.turnItem.type === "compaction" ? [event.turnItem] : []));
      assert.deepEqual(
        items.map((item) => item.status),
        ["running", "completed"],
      );
      assert.equal(items[1]?.beforeTokenCount, 175_000);
      assert.equal(items[1]?.afterTokenCount, 19_000);
      assert.equal(items[0]?.id, items[1]?.id);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each([
    { itemType: "contextCompaction" as const, outcome: "failed" as const },
    { itemType: "webSearch" as const, outcome: "completed" as const },
    { itemType: "webSearch" as const, outcome: "Stop" as const },
  ])(
    "settles unfinished $itemType on $outcome without changing completed items",
    ({ itemType, outcome }) =>
      Effect.gen(function* () {
        const error = {
          message: "Remote item stream disconnected",
          codexErrorInfo: "other",
          additionalDetails: null,
        };
        const { harness, thread } = yield* openCodexHarness({
          scenario: `unfinished-${itemType}-${outcome}`,
          client: {
            onTurnStart: ({ threadId, turnId, controller }) =>
              Effect.gen(function* () {
                const mk = (id: string) => ({
                  type: itemType,
                  id,
                  ...(itemType === "webSearch" ? { query: "T3 Code", action: null } : {}),
                });
                yield* controller.emitItem({
                  phase: "started",
                  threadId,
                  turnId,
                  atMs: 1_782_622_441_000,
                  item: mk("completed-item"),
                });
                yield* controller.emitItem({
                  phase: "completed",
                  threadId,
                  turnId,
                  atMs: 1_782_622_442_000,
                  item: mk("completed-item"),
                });
                yield* controller.emitItem({
                  phase: "started",
                  threadId,
                  turnId,
                  atMs: 1_782_622_443_000,
                  item: mk("unfinished-item"),
                });
                if (outcome !== "Stop") {
                  yield* controller.completeTurn({
                    threadId,
                    turnId,
                    status: outcome,
                    error: outcome === "failed" ? error : null,
                  });
                }
              }),
            onRequest: (method, _params, _ctrl, fallback) =>
              method === "turn/interrupt"
                ? Effect.fail(codexRpcError(method, -32_000, "Interrupt failed"))
                : fallback(),
          },
        });
        yield* TestClock.setTime(1_782_622_445_000);
        const turn = yield* thread.startTurn("Continue.");
        if (outcome === "Stop") {
          yield* harness.awaitEventOf(
            "turn_item.updated",
            (event) =>
              event.turnItem.nativeItemRef?.nativeId === "unfinished-item" &&
              event.turnItem.status === "running",
          );
          const stopExit = yield* turn.interrupt().pipe(Effect.exit);
          assert.equal(stopExit._tag, "Failure");
        }
        const terminal = yield* turn.awaitTerminal();
        const kind = itemType === "webSearch" ? "web_search" : "compaction";
        const items = harness
          .eventsOf("turn_item.updated")
          .flatMap((event) => (event.turnItem.type === kind ? [event.turnItem] : []));
        const completed = items.filter((item) => item.nativeItemRef?.nativeId === "completed-item");
        const unfinished = items.filter(
          (item) => item.nativeItemRef?.nativeId === "unfinished-item",
        );
        const expectedStatus =
          outcome === "completed" ? "cancelled" : outcome === "failed" ? "failed" : "interrupted";
        assert.deepEqual(
          unfinished.map((item) => item.status),
          ["running", expectedStatus],
        );
        assert.deepEqual(
          completed.map((item) => item.status),
          ["running", "completed"],
        );
        assert.equal(terminal.status, outcome === "Stop" ? "interrupted" : outcome);
        if (outcome === "failed" && terminal.status === "failed") {
          assert.equal(terminal.failure.message, error.message);
        }
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each([
    { hook: "stopped" as const, status: "interrupted" as const, expected: true },
    { hook: "stopped" as const, status: "completed" as const, expected: true },
    { hook: "wrong-turn" as const, status: "interrupted" as const, expected: false },
    { hook: "stopped" as const, status: "failed" as const, expected: false },
  ])("correlates $hook hook output with a $status turn only", ({ hook, status, expected }) =>
    Effect.gen(function* () {
      const stopReason = "Save a current task checkpoint before compaction.";
      let firstTurnId = "";
      const { harness, thread } = yield* openCodexHarness({
        scenario: `hook-stop-${hook}-${status}`,
        client: {
          onTurnStart: ({ threadId, turnId, controller }) =>
            Effect.gen(function* () {
              const isFirst = firstTurnId.length === 0;
              if (isFirst) firstTurnId = turnId;
              yield* controller.emitNotification("hook/completed", {
                threadId,
                turnId: hook === "wrong-turn" ? "other-turn" : firstTurnId,
                run: {
                  id: "checkpoint-hook",
                  eventName: "preCompact",
                  source: "project",
                  sourcePath: "/workspace/.codex/hooks.json",
                  scope: "turn",
                  executionMode: "sync",
                  handlerType: "command",
                  displayOrder: 1,
                  startedAt: 1_782_622_440,
                  status: "stopped",
                  entries: [
                    { kind: "warning", text: "Unrelated hook diagnostic" },
                    { kind: "stop", text: stopReason },
                  ],
                },
              });
              yield* controller.completeTurn({
                threadId,
                turnId,
                status: isFirst ? status : "interrupted",
              });
            }),
        },
      });
      yield* thread.turn("work");
      yield* thread.turn("work");
      assert.deepEqual(
        harness.terminals().map((event) => ({
          status: event.status,
          reason: event.status === "failed" ? undefined : event.reason,
        })),
        [
          { status, reason: expected ? `preCompact hook (project): ${stopReason}` : undefined },
          { status: "interrupted", reason: undefined },
        ],
      );
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  // regression: #51192 a UserPromptSubmit hook's systemMessage warning never reached the chat
  it.effect("shows a completed hook's warning as a system notice", () =>
    Effect.gen(function* () {
      const { harness, thread } = yield* openCodexHarness({
        scenario: "codex-hook-warning",
        client: {
          onTurnStart: ({ threadId, turnId, controller }) =>
            Effect.gen(function* () {
              yield* controller.emitNotification("hook/completed", {
                threadId,
                turnId,
                run: {
                  id: "user-prompt-submit:0:/workspace/.codex/hooks.json",
                  eventName: "userPromptSubmit",
                  handlerType: "command",
                  executionMode: "sync",
                  scope: "turn",
                  sourcePath: "/workspace/.codex/hooks.json",
                  source: "project",
                  displayOrder: 0,
                  status: "completed",
                  statusMessage: null,
                  startedAt: 1_782_622_440,
                  completedAt: 1_782_622_440,
                  durationMs: 16,
                  entries: [{ kind: "warning", text: "Test hook warning" }],
                },
              });
              yield* controller.completeTurn({ threadId, turnId, status: "completed" });
            }),
        },
      });
      yield* thread.turn("work");
      const notices = harness
        .turnItems()
        .flatMap((item) =>
          item.type === "system_notice" ? [`${item.title}\n${item.message}`] : [],
        );
      assert.isTrue(notices.some((notice) => notice.includes("Test hook warning")));
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  // regression: #55308 a hook warning's terminal colour codes reached the work row label verbatim
  it.effect("strips terminal escapes from a completed hook's warning", () =>
    Effect.gen(function* () {
      const { harness, thread } = yield* openCodexHarness({
        scenario: "codex-hook-warning-ansi",
        client: {
          onTurnStart: ({ threadId, turnId, controller }) =>
            Effect.gen(function* () {
              yield* controller.emitNotification("hook/completed", {
                threadId,
                turnId,
                run: {
                  id: "stop:0:/home/me/.codex/hooks.json",
                  eventName: "stop",
                  handlerType: "command",
                  executionMode: "sync",
                  scope: "turn",
                  sourcePath: "/home/me/.codex/hooks.json",
                  source: "user",
                  displayOrder: 0,
                  status: "completed",
                  statusMessage: null,
                  startedAt: 1_782_622_440,
                  completedAt: 1_782_622_440,
                  durationMs: 16,
                  entries: [
                    {
                      kind: "warning",
                      text: "\u001b[1m\u001b[38;2;166;227;161m[catellect]\u001b[0m \u001b[1mmain*\u001b[0m +25 -1 ?3",
                    },
                  ],
                },
              });
              yield* controller.completeTurn({ threadId, turnId, status: "completed" });
            }),
        },
      });
      yield* thread.turn("work");
      const messages = harness
        .turnItems()
        .flatMap((item) => (item.type === "system_notice" ? [item.message] : []));
      assert.include(messages, "[catellect] main* +25 -1 ?3");
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  const audioBudget = 50 * 1024 * 1024;
  const mp3 = Buffer.alloc(417);
  mp3.writeUInt32BE(0xfffb9000);
  const webp = Buffer.from("RIFF\x26\0\0\0WEBP".padEnd(46, "\0"));
  const box = (type: string, data = "") =>
    "\0\0\0" + String.fromCharCode(8 + data.length) + type + data;
  const track = (type: string) => box("trak", box("mdia", box("hdlr", "\0".repeat(8) + type)));
  const m4a = (tracks: string) =>
    Buffer.from(box("ftyp", "isom\0\0\0\0") + box("mdat") + box("moov", tracks));

  it.effect.each([
    // The largest PCM16 WAV whose data URL fits Codex's 52,428,800 characters, and the next one.
    { name: "mislabeled.wav", bytes: webp, wavSize: 39_321_582, native: 1, noAudio: false },
    { name: "url-limit.wav", bytes: webp, wavSize: 39_321_584, native: 0, noAudio: false },
    { name: "over-budget.mp3", bytes: mp3, wavSize: audioBudget, native: 0, noAudio: false },
    { name: "music.MP3", bytes: mp3, wavSize: 46, native: 0, noAudio: true },
    {
      name: "video.m4a",
      bytes: m4a(track("soun") + track("vide")),
      wavSize: 46,
      native: 1,
      noAudio: false,
    },
    {
      name: "chapters.m4a",
      bytes: m4a(track("soun") + track("text")),
      wavSize: 46,
      native: 2,
      noAudio: false,
    },
  ])(
    "sends $native native audio items for a WAV and $name",
    ({ name, bytes, wavSize, native, noAudio }) =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const attachmentsDir = yield* fs.makeTempDirectoryScoped();
        const wav = {
          type: "file",
          id: "voice",
          name: "note.WAV",
          mimeType: "application/octet-stream",
          sizeBytes: wavSize,
        } as const;
        const file = { ...wav, id: "other", name, sizeBytes: bytes.length };
        const wavPath = resolveAttachmentPath({ attachmentsDir, attachment: wav })!;
        const otherPath = resolveAttachmentPath({ attachmentsDir, attachment: file })!;
        // 24 kHz PCM16 decodes to its size on disk, so only the file size limits apply.
        const header = Buffer.from(
          "524946460000000057415645666d74201000000001000100c05d000080bb0000020010006461746100000000",
          "hex",
        );
        header.writeUInt32LE(wavSize - 8, 4);
        header.writeUInt32LE(wavSize - 44, 40);
        yield* fs.writeFile(wavPath, header);
        yield* fs.truncate(wavPath, wavSize);
        yield* fs.writeFile(otherPath, bytes);
        const { thread, controller } = yield* openCodexHarness({
          scenario: `codex-wav-${name}`,
          attachmentsDir,
          models: Effect.succeed([
            {
              slug: CODEX_TEST_MODEL_SELECTION.model,
              name: "Test model",
              isCustom: false,
              capabilities: null,
              supportsAudioInput: noAudio ? undefined : true,
            },
          ]),
        });
        yield* thread.turn("", { attachments: [wav, file] });
        const turnStart = controller.requests().find((request) => request.method === "turn/start")
          ?.params as {
          readonly input?: ReadonlyArray<{ readonly type?: string; readonly path?: string }>;
        };
        const audioItems = (turnStart?.input ?? []).filter((item) => item.type === "localAudio");
        assert.deepEqual(
          audioItems.map((item) => item.path),
          [wavPath, otherPath].slice(0, native),
        );
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("checks 64-bit ISO box sizes in M4A audio files", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const dir = yield* fs.makeTempDirectoryScoped();
      const box64 = (type: string, data: string | Buffer = "", largeSize?: bigint) => {
        const payload = Buffer.isBuffer(data) ? data : Buffer.from(data, "latin1");
        const header = Buffer.alloc(16);
        header.writeUInt32BE(1, 0);
        header.write(type, 4, 4, "latin1");
        header.writeBigUInt64BE(largeSize ?? BigInt(16 + payload.length), 8);
        return Buffer.concat([header, payload]);
      };
      const check = (bytes: Buffer) =>
        fs.writeFile(`${dir}/sample.m4a`, bytes).pipe(
          Effect.andThen(fs.open(`${dir}/sample.m4a`)),
          Effect.flatMap((file) => isCodexAudio(file, ".m4a", bytes.length)),
          Effect.scoped,
        );
      const ftyp = Buffer.from(box("ftyp", "isom\0\0\0\0"), "latin1");
      const audioMoov = Buffer.from(box("moov", track("soun")), "latin1");
      const videoMoov = Buffer.from(box("moov", track("soun") + track("vide")), "latin1");
      const hdlr64 = box64("hdlr", "\0".repeat(8) + "soun");
      const moov64 = box64("moov", box64("trak", box64("mdia", hdlr64)));
      assert.isTrue(yield* check(Buffer.concat([ftyp, box64("mdat", "abc"), audioMoov])));
      assert.isTrue(yield* check(Buffer.concat([ftyp, box64("mdat"), moov64])));
      assert.isFalse(yield* check(Buffer.concat([ftyp, box64("mdat", "abc"), videoMoov])));
      assert.isFalse(
        yield* check(Buffer.concat([ftyp, box64("mdat", "", 0x100000010n), audioMoov])),
      );
      assert.isFalse(yield* check(Buffer.concat([ftyp, box64("mdat").subarray(0, 12)])));
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("accepts a trailing size-0 moov box in M4A audio files", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const dir = yield* fs.makeTempDirectoryScoped();
      // ISO BMFF size 0: the box runs to the end of the file.
      const box0 = (type: string, data = "") => "\0\0\0\0" + type + data;
      const check = (data: string) =>
        fs.writeFile(`${dir}/sample.m4a`, Buffer.from(data, "latin1")).pipe(
          Effect.andThen(fs.open(`${dir}/sample.m4a`)),
          Effect.flatMap((file) => isCodexAudio(file, ".m4a", data.length)),
          Effect.scoped,
        );
      const head = box("ftyp", "isom\0\0\0\0") + box("mdat", "abc");
      assert.isTrue(yield* check(head + box0("moov", track("soun"))));
      assert.isFalse(yield* check(head + box0("moov", track("soun") + track("vide"))));
      assert.isFalse(yield* check(head + box0("moov", box0("trak", track("soun")))));
      assert.isFalse(
        yield* check(
          box("ftyp", "isom\0\0\0\0") + box0("mdat", "abc") + box("moov", track("soun")),
        ),
      );
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  // regression: #60027 five 16 kHz recordings fit in 50 MiB on disk but not Codex's decoded budget
  it.effect.each(["wav", "mp3"])("skips over-budget native audio (%s)", (format) =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const attachmentsDir = yield* fs.makeTempDirectoryScoped();
      const dataBytes = 288 * 16_000 * 2;
      // 12,000 silent MPEG-1 Layer III frames at 48 kHz, 128 kbps, 1,152 samples each.
      const frame = Buffer.alloc(384);
      frame.writeUInt32BE(0xfffb94c0);
      const mp3 = Buffer.alloc(12_000 * frame.length, frame);
      const clips = Array.from({ length: 5 }, (_, index) => ({
        type: "file" as const,
        id: `voice-${index}`,
        name: `voice-${index}.${format}`,
        mimeType: format === "wav" ? "audio/wav" : "audio/mpeg",
        sizeBytes: format === "wav" ? dataBytes + 44 : mp3.length,
      }));
      const header = Buffer.from(
        "524946460000000057415645666d74201000000001000100803e0000007d0000020010006461746100000000",
        "hex",
      );
      header.writeUInt32LE(dataBytes + 36, 4);
      header.writeUInt32LE(dataBytes, 40);
      for (const clip of clips) {
        const path = resolveAttachmentPath({ attachmentsDir, attachment: clip })!;
        if (format === "mp3") {
          yield* fs.writeFile(path, mp3);
        } else {
          yield* fs.writeFile(path, header);
          yield* fs.truncate(path, dataBytes + 44);
        }
      }
      const { thread, controller } = yield* openCodexHarness({
        scenario: `codex-${format}-decoded-budget`,
        attachmentsDir,
        models: Effect.succeed([
          {
            slug: CODEX_TEST_MODEL_SELECTION.model,
            name: "Test model",
            isCustom: false,
            capabilities: null,
            supportsAudioInput: true,
          },
        ]),
      });
      yield* thread.turn("", { attachments: clips });
      const turnStart = controller.requests().find((request) => request.method === "turn/start")
        ?.params as { readonly input?: ReadonlyArray<{ readonly type?: string }> };
      assert.deepEqual(
        (turnStart?.input ?? []).filter((item) => item.type === "localAudio"),
        [],
      );
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  // regression: #61812 Codex limits each audio data URL to 50 MiB of base64, not of file bytes
  it.effect("keeps a WAV whose base64 data URL exceeds 50 MiB out of native audio", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const attachmentsDir = yield* fs.makeTempDirectoryScoped();
      // 20:29 of 16 kHz mono PCM16: 39,328,342 bytes, a 52,437,814-character data URL.
      const dataBytes = 19_664_149 * 2;
      const clip = {
        type: "file" as const,
        id: "voice-long",
        name: "voice-long.wav",
        mimeType: "audio/wav",
        sizeBytes: dataBytes + 44,
      };
      const header = Buffer.from(
        "524946460000000057415645666d74201000000001000100803e0000007d0000020010006461746100000000",
        "hex",
      );
      header.writeUInt32LE(dataBytes + 36, 4);
      header.writeUInt32LE(dataBytes, 40);
      const path = resolveAttachmentPath({ attachmentsDir, attachment: clip })!;
      yield* fs.writeFile(path, header);
      yield* fs.truncate(path, dataBytes + 44);
      const { thread, controller } = yield* openCodexHarness({
        scenario: "codex-wav-data-url-limit",
        attachmentsDir,
        models: Effect.succeed([
          {
            slug: CODEX_TEST_MODEL_SELECTION.model,
            name: "Test model",
            isCustom: false,
            capabilities: null,
            supportsAudioInput: true,
          },
        ]),
      });
      yield* thread.turn("", { attachments: [clip] });
      const turnStart = controller.requests().find((request) => request.method === "turn/start")
        ?.params as { readonly input?: ReadonlyArray<{ readonly type?: string }> };
      assert.deepEqual(
        (turnStart?.input ?? []).filter((item) => item.type === "localAudio"),
        [],
      );
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  // regression: #60027 chunks before the audio data must not count toward the decoded budget
  it.effect("sends a batch just under Codex's decoded audio budget as native audio", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const attachmentsDir = yield* fs.makeTempDirectoryScoped();
      // Five clips decode to 67,108,800 bytes, 64 under the budget.
      const dataBytes = 4_473_920 * 2;
      const junkBytes = 512 * 1024;
      const fmt = Buffer.from("666d74201000000001000100803e0000007d000002001000", "hex");
      const junk = Buffer.alloc(8);
      junk.write("JUNK", 0, "latin1");
      junk.writeUInt32LE(junkBytes, 4);
      const data = Buffer.from("6461746100000000", "hex");
      data.writeUInt32LE(dataBytes, 4);
      const riff = Buffer.from("524946460000000057415645", "hex");
      const sizeBytes =
        riff.length + fmt.length + junk.length + junkBytes + data.length + dataBytes;
      riff.writeUInt32LE(sizeBytes - 8, 4);
      const clips = Array.from({ length: 5 }, (_, index) => ({
        type: "file" as const,
        id: `voice-${index}`,
        name: `voice-${index}.wav`,
        mimeType: "audio/wav",
        sizeBytes,
      }));
      const paths = clips.map((clip) =>
        resolveAttachmentPath({ attachmentsDir, attachment: clip })!,
      );
      for (const path of paths) {
        yield* fs.writeFile(path, Buffer.concat([riff, fmt, junk, Buffer.alloc(junkBytes), data]));
        yield* fs.truncate(path, sizeBytes);
      }
      const { thread, controller } = yield* openCodexHarness({
        scenario: "codex-wav-under-decoded-budget",
        attachmentsDir,
        models: Effect.succeed([
          {
            slug: CODEX_TEST_MODEL_SELECTION.model,
            name: "Test model",
            isCustom: false,
            capabilities: null,
            supportsAudioInput: true,
          },
        ]),
      });
      yield* thread.turn("", { attachments: clips });
      const turnStart = controller.requests().find((request) => request.method === "turn/start")
        ?.params as {
        readonly input?: ReadonlyArray<{ readonly type?: string; readonly path?: string }>;
      };
      assert.deepEqual(
        (turnStart?.input ?? [])
          .filter((item) => item.type === "localAudio")
          .map((item) => item.path),
        paths,
      );
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  // regression: #45895 with no effort selected, Codex fell back to config.toml's effort (`none`)
  it.effect(
    "runs an unselected effort at the catalog default and enables background compaction",
    () =>
      Effect.gen(function* () {
        const { thread, controller } = yield* openCodexHarness({
          scenario: "codex-catalog-default-effort",
          models: Effect.succeed<ReadonlyArray<ServerProviderModel>>([
            {
              slug: CODEX_TEST_MODEL_SELECTION.model,
              name: CODEX_TEST_MODEL_SELECTION.model,
              isCustom: false,
              capabilities: {
                optionDescriptors: [
                  {
                    id: "reasoningEffort",
                    label: "Reasoning",
                    type: "select",
                    options: [
                      { id: "low", label: "Low" },
                      { id: "medium", label: "Medium", isDefault: true },
                      { id: "high", label: "High" },
                    ],
                    currentValue: "medium",
                  },
                ],
              },
            },
          ]),
        });
        const threadStart = controller.requests().find((r) => r.method === "thread/start")
          ?.params as {
          readonly config?: Record<string, unknown>;
        };
        assert.equal(threadStart.config?.["model_reasoning_effort"], "medium");
        assert.notProperty(threadStart.config, "features.async_compaction");
        yield* thread.turn("work");
        const turnStart = controller.requests().find((r) => r.method === "turn/start")?.params as {
          readonly effort?: string;
          readonly collaborationMode?: {
            readonly settings?: { readonly reasoning_effort?: string };
          };
        };
        assert.equal(turnStart.effort, "medium");
        assert.equal(turnStart.collaborationMode?.settings?.reasoning_effort, "medium");

        const compacting = yield* openCodexHarness({
          scenario: "codex-bg-compaction-flag",
          backgroundCompaction: Effect.succeed(true),
        });
        const compactingStart = compacting.controller
          .requests()
          .find((r) => r.method === "thread/start")?.params as {
          readonly config?: Record<string, unknown>;
        };
        assert.deepEqual(compactingStart.config?.["features.async_compaction"], {
          enabled: true,
          model_async_compact_threshold_percent: 85,
        });
        assert.equal(compactingStart.config?.["suppress_unstable_features_warning"], true);

        // Codex before 0.163.0 fails to load a thread whose feature is a table.
        const older = yield* openCodexHarness({
          scenario: "codex-bg-compaction-flag-older",
          backgroundCompaction: Effect.succeed(true),
          client: { userAgent: "T3 Code/0.163.0-alpha.1" },
        });
        const olderStart = older.controller.requests().find((r) => r.method === "thread/start")
          ?.params as {
          readonly config?: Record<string, unknown>;
        };
        assert.equal(olderStart.config?.["features.async_compaction"], true);
        // Codex before 0.164.0 does not know this feature and can refuse the thread over it.
        assert.notProperty(olderStart.config, "features.mcp_tool_list_changed");

        // A user's own compact limit can sit below 85%, where Codex would never start in the background.
        const limited = yield* openCodexHarness({
          scenario: "codex-bg-compaction-flag-limited",
          backgroundCompaction: Effect.succeed(true),
          client: {
            onRequest: (method, _params, _controller, defaultHandle) =>
              method === "config/read"
                ? Effect.succeed({
                    config: { model_auto_compact_token_limit: 200_000 },
                    origins: {},
                  })
                : defaultHandle(),
          },
        });
        const limitedStart = limited.controller.requests().find((r) => r.method === "thread/start")
          ?.params as {
          readonly config?: Record<string, unknown>;
        };
        assert.equal(limitedStart.config?.["features.async_compaction"], true);

        // A failed config read cannot rule that limit out.
        const unread = yield* openCodexHarness({
          scenario: "codex-bg-compaction-flag-unread",
          backgroundCompaction: Effect.succeed(true),
          client: {
            onRequest: (method, _params, _controller, defaultHandle) =>
              method === "config/read"
                ? Effect.fail(codexRpcError(method, -32001, "Server overloaded"))
                : defaultHandle(),
          },
        });
        const unreadStart = unread.controller.requests().find((r) => r.method === "thread/start")
          ?.params as {
          readonly config?: Record<string, unknown>;
        };
        assert.equal(unreadStart.config?.["features.async_compaction"], true);
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("resumes a provider thread without requesting history and reports startup phases", () =>
    Effect.gen(function* () {
      const { harness, thread, controller, nativeThreadId } = yield* openCodexHarness({
        scenario: "codex-resume-metadata",
        client: {
          onRequest: (method, params, _ctrl, fallback) =>
            method === "thread/resume"
              ? Effect.succeed({
                  thread: {
                    id: (params as { readonly threadId: string }).threadId,
                    updatedAt: 1_782_622_450,
                  },
                })
              : fallback(),
        },
      });
      const resumed = yield* thread.resume();
      yield* harness.session.resumeThread({
        providerThread: { ...thread.currentProviderThread(), appThreadId: null },
        modelSelection: CODEX_TEST_MODEL_SELECTION,
        runtimePolicy: CODEX_TEST_RUNTIME_POLICY,
      });
      const explicitThreadId = ThreadId.make("thread-resume-explicit");
      yield* harness.session.resumeThread({
        threadId: explicitThreadId,
        providerThread: thread.currentProviderThread(),
        modelSelection: CODEX_TEST_MODEL_SELECTION,
        runtimePolicy: CODEX_TEST_RUNTIME_POLICY,
      });
      assert.equal(resumed.nativeThreadRef?.nativeId, nativeThreadId());
      assert.equal(resumed.status, "idle");
      assert.equal(DateTime.toEpochMillis(resumed.updatedAt), 1_782_622_450_000);
      const resumeRequests = controller.requests().filter((r) => r.method === "thread/resume");
      assert.deepEqual(
        resumeRequests.map((r) => threadEnvOf(r.params)),
        [thread.threadId, undefined, explicitThreadId],
      );
      assert.isTrue(
        resumeRequests.every((r) => (r.params as { readonly excludeTurns?: boolean }).excludeTurns),
      );
      yield* harness.awaitEventOf(
        "provider_session.updated",
        () => harness.eventsOf("provider_session.updated").length >= 4,
      );
      const phases = harness
        .eventsOf("provider_session.updated")
        .map((event) =>
          event.providerSession.startupPhase === undefined
            ? null
            : `${event.providerSession.startupPhase} for ${event.providerSession.startupPhaseThreadId}`,
        );
      assert.deepEqual(phases, [
        `resume for ${thread.threadId}`,
        null,
        `resume for ${explicitThreadId}`,
        null,
      ]);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  // regression: a thread loaded without its effort ignored a higher turn/start effort
  it.effect("resumes and forks a thread at the selected reasoning effort", () =>
    Effect.gen(function* () {
      const { thread, controller } = yield* openCodexHarness({ scenario: "codex-load-effort" });
      const modelSelection = {
        ...CODEX_TEST_MODEL_SELECTION,
        options: [{ id: "reasoningEffort", value: "high" }],
      } satisfies ModelSelection;
      yield* thread.resume({ modelSelection });
      const firstTurn = makeSourceTurn({
        id: "provider-turn-first",
        ordinal: 1,
        nativeId: "native-turn-first",
        providerThreadId: thread.currentProviderThread().id,
        now: yield* DateTime.now,
      });
      yield* thread.fork({
        sourceProviderTurns: [firstTurn],
        providerTurnId: firstTurn.id,
        targetThreadId: ThreadId.make("thread-effort-fork"),
        modelSelection,
      });
      for (const method of ["thread/resume", "thread/fork"] as const) {
        const req = controller.requests().find((r) => r.method === method)?.params as {
          readonly config?: Record<string, unknown>;
        };
        assert.equal(req?.config?.["model_reasoning_effort"], "high");
      }
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  // regression: #15389 archived native Codex sessions resume via thread/unarchive
  it.effect.each([
    {
      name: "recovers archived-session errors",
      resumeError: "session saved is archived",
      failAt: "none" as const,
    },
    {
      name: "preserves missing-thread errors",
      resumeError: "thread not found",
      failAt: "resume" as const,
    },
    {
      name: "propagates unarchive missing-thread errors",
      resumeError: "session saved is archived",
      failAt: "unarchive" as const,
    },
    {
      name: "does not retry archived errors twice",
      resumeError: "session saved is archived",
      failAt: "retry" as const,
    },
    {
      // regression: #56610 the unarchive succeeded, so the thread must be archived again
      name: "archives again after an unarchived thread fails to resume",
      resumeError: "session saved is archived",
      retryError: "failed to load rollout",
      failAt: "retry" as const,
    },
  ])("$name", ({ resumeError, retryError, failAt }) =>
    Effect.gen(function* () {
      let resumeAttempts = 0;
      const { harness, thread, controller, nativeThreadId } = yield* openCodexHarness({
        scenario: `archived-resume-${failAt}`,
        client: {
          onRequest: (method, params, _ctrl, fallback) => {
            if (method === "thread/resume") {
              resumeAttempts += 1;
              if (resumeAttempts === 1 || failAt === "retry") {
                return Effect.fail(
                  codexRpcError(
                    method,
                    -32600,
                    resumeAttempts === 1 ? resumeError : (retryError ?? resumeError),
                  ),
                );
              }
              return Effect.succeed({
                thread: {
                  id: (params as { readonly threadId: string }).threadId,
                  updatedAt: 1_782_622_450,
                  turns: [],
                },
              });
            }
            if (method === "thread/unarchive" && failAt === "unarchive") {
              return Effect.fail(codexRpcError(method, -32600, "thread not found"));
            }
            return fallback();
          },
        },
      });
      const archive = harness.session.unloadThread!({
        providerThread: thread.currentProviderThread(),
        archive: true,
      });
      if (failAt === "retry") yield* archive;
      if (failAt !== "none") {
        const error = yield* Effect.flip(thread.resume());
        assert.equal(error._tag, "ProviderAdapterResumeThreadError");
        assert.nestedPropertyVal(
          error,
          "cause.method",
          failAt === "unarchive" ? "thread/unarchive" : "thread/resume",
        );
        assert.equal(
          controller.requests().filter((r) => r.method === "thread/unarchive").length,
          failAt === "resume" ? 0 : 1,
        );
        if (failAt === "retry") {
          yield* archive;
          assert.equal(
            controller.requests().filter((r) => r.method === "thread/archive").length,
            2,
          );
        }
        return;
      }
      const resumed = yield* thread.resume();
      assert.equal(resumed.nativeThreadRef?.nativeId, nativeThreadId());
      assert.equal(DateTime.toEpochMillis(resumed.updatedAt), 1_782_622_450_000);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  // regression: #56610 every parent idle pass re-archived finished delegated children
  it.effect("archives a finished thread once across repeated archive unloads", () =>
    Effect.gen(function* () {
      const archived = new Set<string>();
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: "codex-archive-once",
        client: {
          onRequest: (method, params, _ctrl, fallback) => {
            if (method === "thread/archive") {
              const threadId = (params as { readonly threadId: string }).threadId;
              if (archived.has(threadId)) {
                return Effect.fail(
                  codexRpcError(method, -32600, `no rollout found for thread id ${threadId}`),
                );
              }
              archived.add(threadId);
              return Effect.succeed({});
            }
            return fallback();
          },
        },
      });
      yield* thread.turn("Finish.");
      const unload = harness.session.unloadThread!({
        providerThread: thread.currentProviderThread(),
        archive: true,
      });
      yield* unload;
      yield* unload;
      yield* unload;
      assert.equal(controller.requests().filter((r) => r.method === "thread/archive").length, 1);
      assert.isFalse(controller.requests().some((r) => r.method === "thread/list"));
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each(["archived", "active", "unrelated", "unsupported"] as const)(
    "checks a previous session's archive before unloading a child (%s)",
    (state) =>
      Effect.gen(function* () {
        const previous = yield* openCodexHarness({ scenario: "codex-previous-session" });
        const providerThread = previous.thread.currentProviderThread();
        const id = previous.nativeThreadId();
        const { harness, controller } = yield* openCodexHarness({
          scenario: "codex-restarted-session",
          ensureThread: false,
          client: {
            onRequest: (method, params, _ctrl, fallback) => {
              if (method === "thread/list") {
                assert.deepInclude(params, { archived: true, includedThreadIds: [id], limit: 1 });
                if (state === "unsupported") {
                  return Effect.fail(codexRpcError(method, -32602, "unknown parameter"));
                }
                return Effect.succeed({
                  data: state === "active" ? [] : [{ id: state === "archived" ? id : "other" }],
                });
              }
              if (method === "thread/archive") return Effect.succeed({});
              return fallback();
            },
          },
        });
        const archive = harness.session.unloadThread!({ providerThread, archive: true });
        yield* archive;
        yield* archive;
        assert.isTrue(harness.session.isThreadArchived!(providerThread));
        const requests = controller.requests().map((request) => request.method);
        assert.equal(requests.filter((method) => method === "thread/list").length, 1);
        assert.equal(
          requests.filter((method) => method === "thread/archive").length,
          state === "archived" ? 0 : 1,
        );
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  // regression: #56610 a rollout archived before this session opened is refused once, not per pass
  it.effect("stops archiving a thread whose rollout Codex no longer finds", () =>
    Effect.gen(function* () {
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: "codex-archive-rollout-gone",
        client: {
          onRequest: (method, params, _ctrl, fallback) =>
            method === "thread/archive"
              ? Effect.fail(
                  codexRpcError(
                    method,
                    -32600,
                    `no rollout found for thread id ${(params as { readonly threadId: string }).threadId}`,
                  ),
                )
              : fallback(),
        },
      });
      yield* thread.turn("Finish.");
      const providerThread = thread.currentProviderThread();
      const archive = harness.session.unloadThread!({ providerThread, archive: true });
      assert.isTrue(Exit.isFailure(yield* Effect.exit(archive)));
      assert.isTrue(harness.session.isThreadArchived!(providerThread));
      yield* archive;
      assert.equal(controller.requests().filter((r) => r.method === "thread/archive").length, 1);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  // regression: #56610 a fork that unarchives its source must not leave it recorded as archived
  it.effect("archives a thread again after a fork unarchived it", () =>
    Effect.gen(function* () {
      const archived = new Set<string>();
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: "codex-rearchive-after-fork",
        client: {
          onRequest: (method, params, _ctrl, fallback) => {
            const threadId = (params as { readonly threadId?: string })?.threadId ?? "";
            if (method === "thread/archive") {
              if (archived.has(threadId)) {
                return Effect.fail(
                  codexRpcError(method, -32600, `no rollout found for thread id ${threadId}`),
                );
              }
              archived.add(threadId);
              return Effect.succeed({});
            }
            if (method === "thread/unarchive") archived.delete(threadId);
            if (method === "thread/fork" && archived.has(threadId)) {
              return Effect.fail(codexRpcError(method, -32600, `session ${threadId} is archived`));
            }
            if (method === "thread/turns/list") {
              return Effect.succeed({
                data: [{ id: "native-turn-first", items: [], status: "completed", error: null }],
                nextCursor: null,
              });
            }
            return fallback();
          },
        },
      });
      yield* thread.turn("Finish.");
      const providerThread = thread.currentProviderThread();
      const archive = harness.session.unloadThread!({ providerThread, archive: true });
      const archiveRequests = () =>
        controller.requests().filter((r) => r.method === "thread/archive").length;
      yield* archive;
      assert.isTrue(harness.session.isThreadArchived!(providerThread));

      const firstTurn = makeSourceTurn({
        id: "provider-turn-first",
        ordinal: 1,
        nativeId: "native-turn-first",
        providerThreadId: providerThread.id,
        now: yield* DateTime.now,
      });
      yield* thread.fork({
        sourceProviderTurns: [firstTurn],
        providerTurnId: firstTurn.id,
        targetThreadId: ThreadId.make("thread-rearchive-fork-target"),
      });
      assert.isFalse(harness.session.isThreadArchived!(providerThread));
      yield* archive;
      yield* archive;
      assert.equal(archiveRequests(), 2);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  // regression: #33747 Codex refuses thread/resume until an unsubscribed thread finishes closing
  it.effect("waits for thread/closed after a closing error on resume", () =>
    Effect.gen(function* () {
      let resumeAttempts = 0;
      const { harness, thread, nativeThreadId } = yield* openCodexHarness({
        scenario: "closing-thread-resume",
        client: {
          onRequest: (method, params, ctrl, fallback) => {
            if (method === "thread/unsubscribe") {
              return Effect.succeed({ status: "unsubscribed" });
            }
            if (method === "thread/resume") {
              resumeAttempts += 1;
              const threadId = (params as { readonly threadId: string }).threadId;
              if (resumeAttempts === 1) {
                return ctrl
                  .schedule(ctrl.emitNotification("thread/closed", { threadId }))
                  .pipe(
                    Effect.andThen(
                      Effect.fail(
                        codexRpcError(
                          method,
                          -32600,
                          `thread ${threadId} is closing; retry thread/resume after the thread is closed`,
                        ),
                      ),
                    ),
                  );
              }
              return Effect.succeed({ thread: { id: threadId, updatedAt: 1_782_622_450 } });
            }
            return fallback();
          },
        },
      });
      yield* harness.session.unloadThread!({ providerThread: thread.currentProviderThread() });
      const resumed = yield* thread.resume();
      assert.equal(resumed.nativeThreadRef?.nativeId, nativeThreadId());
      assert.equal(resumeAttempts, 2);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  // regression: #60618 one thread's slow resume held every other thread's rename and turn/start
  it.effect("sends renames made during another thread's resume once it ends", () =>
    Effect.gen(function* () {
      const resumeSent = yield* Deferred.make<void>();
      const releaseResume = yield* Deferred.make<void>();
      const renameSent = yield* Deferred.make<void>();
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: "rename-during-slow-resume",
        client: {
          onRequest: (method, _params, _ctrl, fallback) => {
            if (method === "thread/resume") {
              return Deferred.succeed(resumeSent, undefined).pipe(
                Effect.andThen(Deferred.await(releaseResume)),
                Effect.andThen(fallback()),
              );
            }
            if (method === "thread/name/set") {
              return Deferred.succeed(renameSent, undefined).pipe(Effect.andThen(fallback()));
            }
            return fallback();
          },
        },
      });
      const other = yield* harness.ensureThread({ threadId: ThreadId.make("thread-other") });
      const renames = () =>
        controller
          .requests()
          .filter((request) => request.method === "thread/name/set")
          .map((request) => request.params);
      yield* harness.session.unloadThread!({ providerThread: thread.currentProviderThread() });
      const resuming = yield* thread.resume().pipe(Effect.forkChild({ startImmediately: true }));
      yield* Deferred.await(resumeSent);

      const { terminal } = yield* other.turn("work");
      assert.equal(terminal.status, "completed");
      yield* other.applyTitle("New title");
      assert.deepEqual(renames(), []);

      yield* Deferred.succeed(releaseResume, undefined);
      yield* Fiber.join(resuming);
      yield* Deferred.await(renameSent);
      assert.deepEqual(renames(), [
        {
          threadId: other.currentProviderThread().nativeThreadRef?.nativeId,
          name: "New title",
        },
      ]);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("reports a thread another Codex client is writing to as in use", () =>
    Effect.gen(function* () {
      const { thread, nativeThreadId } = yield* openCodexHarness({
        scenario: "codex-resume-active-writer",
        client: {
          onRequest: (method, params, _ctrl, fallback) =>
            method === "thread/resume"
              ? Effect.fail(
                  codexRpcError(
                    method,
                    -32600,
                    `thread ${(params as { readonly threadId: string }).threadId} already has an active writer`,
                  ),
                )
              : fallback(),
        },
      });
      const error = yield* Effect.flip(thread.resume());
      assert.equal(error._tag, "ProviderAdapterThreadInUseError");
      assert.include(error.message, "open in another Codex client");
      assert.nestedPropertyVal(
        error,
        "cause.errorMessage",
        `thread ${nativeThreadId()} already has an active writer`,
      );
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );
});

describe("CodexAdapter retries, failure classification, reasoning & media", () => {
  const capacityError = {
    message: "Selected model is at capacity. Please try a different model.",
    codexErrorInfo: "serverOverloaded",
  };
  const lateInterruptError = {
    message:
      '{"type":"error","status":400,"error":{"message":"no active upstream websocket for response.interrupt","type":"invalid_request_error"}}',
    codexErrorInfo: "other",
  };

  it.effect.each([
    { mode: "recover", maxRetries: 1, outcome: "completed" },
    { mode: "exhaust", maxRetries: 5, outcome: "failed" },
    { mode: "late-interrupt", maxRetries: 1, outcome: "completed" },
    { mode: "unrecorded-prompt", maxRetries: 0, outcome: "failed" },
    { mode: "no-progress", maxRetries: 1, outcome: "failed" },
    { mode: "new-progress", maxRetries: 2, outcome: "completed" },
    { mode: "reasoning-only", maxRetries: 2, outcome: "completed" },
    { mode: "stop-preparing", maxRetries: 2, outcome: "interrupted" },
    { mode: "stop-starting", maxRetries: 2, outcome: "interrupted" },
    { mode: "stop-rejected", maxRetries: 2, outcome: "interrupted" },
    { mode: "stop-unloaded", maxRetries: 2, outcome: "interrupted" },
    { mode: "stop-unload-queued", maxRetries: 2, outcome: "interrupted" },
    { mode: "capacity-then-late", maxRetries: 2, outcome: "completed" },
    { mode: "goal-progress", maxRetries: 2, outcome: "completed" },
    { mode: "first-in-goal", maxRetries: 2, outcome: "completed" },
    { mode: "progress-before-goal", maxRetries: 2, outcome: "completed" },
    { mode: "progress-at-limit", maxRetries: 2, outcome: "failed" },
  ] as const)(
    "retries capacity and late-interrupt failures ($mode)",
    ({ mode, maxRetries, outcome }) =>
      Effect.gen(function* () {
        let attempts = 0;
        const err = mode === "recover" || mode === "exhaust" ? capacityError : lateInterruptError;
        const progress =
          err === lateInterruptError && maxRetries === 2 && mode !== "capacity-then-late";
        const preparing = yield* Deferred.make<void>();
        const answer = yield* Deferred.make<void>();
        const unheardInterrupts: Array<string> = [];
        const { harness, thread, controller } = yield* openCodexHarness({
          scenario: `retry-${mode}`,
          client: {
            onRequest: (method, params, ctrl, fallback) => {
              if (mode === "stop-starting" && method === "turn/interrupt") {
                const { threadId, turnId } = params as {
                  readonly threadId: string;
                  readonly turnId: string;
                };
                if (threadId !== "retry-child") {
                  return ctrl
                    .schedule(
                      Effect.delay(
                        ctrl.completeTurn({ threadId, turnId, status: "interrupted" }),
                        "1 second",
                      ),
                    )
                    .pipe(
                      Effect.andThen(Effect.fail(codexRpcError(method, -32_000, "Stop failed"))),
                    );
                }
              }
              if (mode === "stop-unloaded" && attempts === 2 && method === "turn/start") {
                attempts++;
                return Deferred.succeed(preparing, undefined).pipe(Effect.andThen(Effect.never));
              }
              // Codex queues the unsubscribe behind the retry's unanswered start.
              if (mode === "stop-unload-queued") {
                if (attempts === 2 && method === "turn/start") {
                  attempts++;
                  return Deferred.succeed(preparing, undefined).pipe(
                    Effect.andThen(Deferred.await(answer)),
                    Effect.as({
                      turn: {
                        id: "unannounced-retry",
                        items: [],
                        itemsView: "notLoaded",
                        status: "inProgress",
                        error: null,
                        startedAt: null,
                        completedAt: null,
                        durationMs: null,
                      },
                    }),
                  );
                }
                if (method === "thread/unsubscribe") {
                  return Deferred.await(answer).pipe(Effect.andThen(fallback()));
                }
                if (method === "turn/interrupt") {
                  unheardInterrupts.push((params as { readonly turnId: string }).turnId);
                  return Effect.succeed({});
                }
              }
              if (mode === "stop-rejected" && attempts === 2 && method === "turn/start") {
                return Deferred.succeed(preparing, undefined).pipe(
                  Effect.andThen(Effect.sleep("1 second")),
                  Effect.andThen(Effect.fail(codexRpcError(method, -32603, "Start failed"))),
                );
              }
              if (
                attempts === 2 &&
                ((mode === "stop-preparing" && method === "config/read") ||
                  (mode === "stop-starting" && method === "turn/start"))
              ) {
                return Deferred.succeed(preparing, undefined).pipe(
                  Effect.andThen(Effect.delay(fallback(), "70 seconds")),
                );
              }
              return fallback();
            },
            onTurnInterrupt: ({ threadId, turnId, controller }) =>
              controller.completeTurn({ threadId, turnId, status: "interrupted" }),
            onTurnStart: ({ threadId, turnId, controller }) =>
              Effect.gen(function* () {
                const index = attempts++;
                if (mode === "stop-starting" && index === 2) return;
                if (mode === "unrecorded-prompt") {
                  yield* controller.emitAgentText({ threadId, turnId, text: "Progress" });
                } else if (err === lateInterruptError && index === 0) {
                  yield* controller.emitItem({
                    phase: "completed",
                    threadId,
                    turnId,
                    item: {
                      type: "userMessage",
                      id: turnId,
                      content: [{ type: "text", text: "Continue.", text_elements: [] }],
                    },
                  });
                }
                const beforeGoal = mode === "progress-before-goal" && index === 1;
                if (mode === "stop-starting" && index === 1) {
                  yield* controller.emitSubagentStarted({
                    parentThreadId: threadId,
                    parentTurnId: turnId,
                    childThreadId: "retry-child",
                    childTurnId: "retry-child-turn",
                  });
                  yield* controller.emitCommand({
                    threadId: "retry-child",
                    turnId: "retry-child-turn",
                    id: "retry-child-cmd",
                    command: "sleep 30",
                    processId: "57682",
                    status: "inProgress",
                  });
                }
                if (mode === "no-progress" && index === 1) {
                  yield* controller.emitAgentText({ threadId, turnId, text: "" });
                  yield* controller.emitNotification("item/plan/delta", {
                    threadId,
                    turnId,
                    itemId: "empty-plan",
                    delta: "",
                  });
                }
                if (beforeGoal || (mode === "no-progress" && index === 0)) {
                  yield* controller.emitAgentText({ threadId, turnId, text: "Progress" });
                }
                if (
                  beforeGoal ||
                  (mode === "goal-progress" && index === 1) ||
                  (mode === "first-in-goal" && index === 0)
                ) {
                  yield* controller.emitGoalUpdated({ threadId, turnId, status: "active" });
                  yield* controller.completeTurn({ threadId, turnId, status: "completed" });
                  turnId = "goal-follow-up";
                  yield* controller.emitTurnStarted({ threadId, turnId });
                  yield* controller.emitGoalUpdated({ threadId, turnId, status: "complete" });
                }
                if (mode === "first-in-goal" && index === 0) {
                  yield* controller.emitAgentText({ threadId, turnId, text: "Progress" });
                }
                if (index === 1 && (mode === "reasoning-only" || mode === "no-progress")) {
                  yield* controller.emitItem({
                    phase: "completed",
                    threadId,
                    turnId,
                    item: {
                      type: "reasoning",
                      id: "completion-only",
                      summary: [mode === "reasoning-only" ? "Progress" : ""],
                      content: [],
                    },
                  });
                } else if (progress && index > 0 && !beforeGoal) {
                  for (const status of ["inProgress", "completed"] as const) {
                    yield* controller.emitCommand({
                      threadId,
                      turnId,
                      id: `cmd-${index}`,
                      command: `echo ${index}`,
                      status,
                    });
                  }
                }
                if (index < maxRetries || outcome === "failed") {
                  const error = mode === "capacity-then-late" && index === 0 ? capacityError : err;
                  yield* controller.emitError({
                    threadId,
                    turnId,
                    willRetry: false,
                    message: error.message,
                    codexErrorInfo: error.codexErrorInfo,
                  });
                  yield* controller.completeTurn({
                    threadId,
                    turnId,
                    status: "failed",
                    error,
                  });
                  return;
                }
                yield* controller.completeTurn({ threadId, turnId, status: "completed" });
              }),
          },
        });
        const turn = yield* thread.startTurn("Continue.");
        for (let attempt = 1; attempt <= maxRetries; attempt++) {
          yield* harness
            .awaitEventOf(
              "turn_item.updated",
              (event) =>
                event.turnItem.type === "error" &&
                event.turnItem.status === "running" &&
                (mode === "capacity-then-late" && attempt === 2
                  ? event.turnItem.retry?.maxAttempts === 2
                  : event.turnItem.retry?.attempt === attempt),
            )
            .pipe(Effect.raceFirst(turn.awaitTerminal()));
          assert.isEmpty(harness.terminals());
          yield* TestClock.adjust(
            mode === "capacity-then-late" ? 2_000 : Math.min(2_000 * 2 ** (attempt - 1), 30_000),
          );
        }
        if (mode === "no-progress") yield* TestClock.adjust("4 seconds");
        if (outcome === "interrupted") {
          yield* Deferred.await(preparing);
          const stop = yield* turn.interrupt().pipe(Effect.result, Effect.forkScoped);
          yield* TestClock.adjust("10 seconds");
          if (mode === "stop-unloaded") {
            yield* harness.session.unloadThread!({
              providerThread: thread.currentProviderThread(),
            });
            yield* thread.resume();
            const next = yield* thread.startTurn("Next.");
            assert.equal((yield* next.awaitTerminal()).status, "completed");
            assert.equal((yield* turn.awaitTerminal()).status, "interrupted");
            return;
          }
          if (mode === "stop-unload-queued") {
            const unload = yield* harness.session.unloadThread!({
              providerThread: thread.currentProviderThread(),
            }).pipe(Effect.exit, Effect.forkScoped);
            yield* TestClock.adjust("10 seconds");
            yield* Fiber.interrupt(unload);
            yield* Deferred.succeed(answer, undefined);
            yield* TestClock.adjust("10 seconds");
            assert.include(unheardInterrupts, "");
            assert.equal((yield* turn.awaitTerminal()).status, "interrupted");
            yield* Fiber.join(stop);
            return;
          }
          if (mode === "stop-starting") {
            assert.deepEqual(
              controller
                .requests()
                .filter((r) => r.method === "turn/interrupt")
                .map((r) => r.params),
              [{ threadId: "retry-child", turnId: "retry-child-turn" }],
            );
            assert.isTrue(
              controller
                .requests()
                .some((r) => r.method === "thread/backgroundTerminals/terminate"),
            );
          }
          yield* TestClock.adjust("60 seconds");
          const result = yield* Fiber.join(stop);
          if (mode === "stop-starting") {
            assert.equal(
              result._tag === "Failure" && result.failure._tag,
              "ProviderAdapterInterruptTimeoutError",
            );
            assert.lengthOf(
              controller.requests().filter((r) => r.method === "turn/interrupt"),
              2,
            );
            assert.isEmpty(harness.terminals());
            yield* TestClock.adjust("1 second");
          } else {
            assert.equal(result._tag, "Success");
          }
        }
        const terminal = yield* turn.awaitTerminal();
        assert.equal(terminal.status, outcome);
        assert.lengthOf(harness.terminals(), 1);
        const starts = controller.requests().filter((r) => r.method === "turn/start");
        assert.lengthOf(starts, mode === "stop-preparing" ? 2 : 1 + maxRetries);
        for (const start of starts.slice(1)) {
          const params = start.params as { readonly input: unknown };
          assert.deepEqual(params.input, []);
          assert.notProperty(params, "turnTrigger");
        }
        const retryItems = harness.turnItems().filter((item) => item.type === "error");
        if (progress) {
          assert.deepEqual(
            retryItems.map((item) => [item.retry?.attempt, item.retry?.maxAttempts, item.status]),
            [
              [1, 2, "completed"],
              [2, 2, outcome === "interrupted" ? "interrupted" : "completed"],
            ],
          );
          assert.lengthOf(
            harness
              .turnItems()
              .filter((item) => item.type === "command_execution" && item.status === "completed"),
            mode === "progress-before-goal" ||
              mode === "reasoning-only" ||
              outcome === "interrupted"
              ? 1
              : 2,
          );
        } else {
          assert.lengthOf(retryItems, maxRetries === 0 ? 0 : 1);
        }
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each(["during-backoff", "during-retried-turn"] as const)(
    "stops a capacity retry cleanly (%s)",
    (phase) =>
      Effect.gen(function* () {
        let attempts = 0;
        const retriedStarted = yield* Deferred.make<void>();
        const { harness, thread } = yield* openCodexHarness({
          scenario: `capacity-stop-${phase}`,
          client: {
            onTurnStart: ({ threadId, turnId, controller }) =>
              Effect.gen(function* () {
                if (attempts++ === 0) {
                  yield* controller.emitError({
                    threadId,
                    turnId,
                    willRetry: false,
                    ...capacityError,
                  });
                  yield* controller.completeTurn({
                    threadId,
                    turnId,
                    status: "failed",
                    error: capacityError,
                  });
                } else {
                  yield* Deferred.succeed(retriedStarted, undefined);
                }
              }),
            onTurnInterrupt: ({ threadId, turnId, controller }) =>
              controller.completeTurn({ threadId, turnId, status: "interrupted" }),
          },
        });
        const turn = yield* thread.startTurn("Continue.");
        const retryEvent = yield* harness.awaitEventOf(
          "turn_item.updated",
          (event) => event.turnItem.type === "error" && event.turnItem.status === "running",
        );
        const providerTurnId = retryEvent.turnItem.providerTurnId!;
        if (phase === "during-backoff") {
          yield* turn.interrupt({ providerTurnId });
          yield* TestClock.adjust("2 seconds");
        } else {
          yield* TestClock.adjust("2 seconds");
          yield* Deferred.await(retriedStarted);
          yield* turn.interrupt({ providerTurnId });
        }
        assert.equal((yield* turn.awaitTerminal()).status, "interrupted");
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("delivers a steer sent during capacity-retry backoff onto the retried turn", () =>
    Effect.gen(function* () {
      let attempts = 0;
      const steered = yield* Deferred.make<void>();
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: "capacity-steer",
        client: {
          onTurnStart: ({ threadId, turnId, controller }) =>
            Effect.gen(function* () {
              if (attempts++ === 0) {
                yield* controller.emitError({
                  threadId,
                  turnId,
                  willRetry: false,
                  ...capacityError,
                });
                yield* controller.completeTurn({
                  threadId,
                  turnId,
                  status: "failed",
                  error: capacityError,
                });
                return;
              }
              yield* Deferred.await(steered);
              yield* controller.completeTurn({ threadId, turnId, status: "completed" });
            }),
          onRequest: (method, _params, _ctrl, fallback) =>
            method === "turn/steer"
              ? Deferred.succeed(steered, undefined).pipe(Effect.andThen(fallback()))
              : fallback(),
        },
      });
      const turn = yield* thread.startTurn("Continue.");
      const retryEvent = yield* harness.awaitEventOf(
        "turn_item.updated",
        (event) => event.turnItem.type === "error" && event.turnItem.status === "running",
      );
      const steerFiber = yield* turn
        .steer("Use the smaller change.", { providerTurnId: retryEvent.turnItem.providerTurnId! })
        .pipe(Effect.forkScoped);
      yield* TestClock.adjust("2 seconds");
      yield* Fiber.join(steerFiber);
      assert.equal((yield* turn.awaitTerminal()).status, "completed");
      assert.isTrue(controller.requests().some((r) => r.method === "turn/steer"));
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect(
    "fails cleanly when a capacity retry's turn/start fails or stalls before turn/started",
    () =>
      Effect.gen(function* () {
        let attempts = 0;
        const { harness, thread } = yield* openCodexHarness({
          scenario: "capacity-start-fails",
          client: {
            onRequest: (method, params, ctrl, fallback) => {
              if (method === "turn/start" && attempts >= 1) {
                return Effect.fail(codexRpcError(method, -32603, "Start failed"));
              }
              return fallback();
            },
            onTurnStart: ({ threadId, turnId, controller }) =>
              Effect.gen(function* () {
                attempts += 1;
                yield* controller.emitError({
                  threadId,
                  turnId,
                  willRetry: false,
                  ...capacityError,
                });
                yield* controller.completeTurn({
                  threadId,
                  turnId,
                  status: "failed",
                  error: capacityError,
                });
              }),
          },
        });
        const turn = yield* thread.startTurn("Continue.");
        yield* harness.awaitEventOf(
          "turn_item.updated",
          (event) => event.turnItem.type === "error" && event.turnItem.status === "running",
        );
        yield* TestClock.adjust("2 seconds");
        assert.equal((yield* turn.awaitTerminal()).status, "failed");
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("resolves retryable app-server errors on resumed provider activity", () =>
    Effect.gen(function* () {
      const { harness, thread } = yield* openCodexHarness({
        scenario: "codex-provider-api-retry",
        client: {
          onTurnStart: ({ threadId, turnId, controller }) =>
            Effect.gen(function* () {
              yield* controller.emitError({
                threadId,
                turnId,
                willRetry: true,
                message: "Reconnecting... 2/5",
                additionalDetails: "The response stream disconnected.",
                codexErrorInfo: { responseStreamDisconnected: { httpStatusCode: 529 } },
              });
              yield* controller.emitError({
                threadId,
                turnId,
                willRetry: true,
                message: "Reconnecting... waiting for network",
                additionalDetails: "Connection failed: error sending request",
                codexErrorInfo: { responseStreamDisconnected: { httpStatusCode: null } },
              });
              yield* controller.emitCommand({
                threadId,
                turnId,
                id: "cmd-after-retry",
                command: "pwd",
                status: "inProgress",
              });
              yield* controller.emitCommand({
                threadId,
                turnId,
                id: "cmd-after-retry",
                command: "pwd",
                status: "completed",
                aggregatedOutput: "/workspace\n",
                exitCode: 0,
              });
              yield* controller.completeTurn({ threadId, turnId, status: "completed" });
            }),
        },
      });
      yield* thread.turn("Open github.com.");
      const retryItems = harness
        .eventsOf("turn_item.updated")
        .flatMap((event) =>
          event.turnItem.type === "error" && event.turnItem.retry !== undefined
            ? [event.turnItem]
            : [],
        );
      assert.lengthOf(retryItems, 3);
      assert.equal(retryItems[0]?.status, "running");
      assert.equal(
        retryItems[0]?.type === "error" ? retryItems[0].failure.code : undefined,
        "responseStreamDisconnected",
      );
      assert.deepEqual(retryItems[0]?.type === "error" ? retryItems[0].retry : undefined, {
        attempt: 2,
        maxAttempts: 5,
        retryDelayMs: null,
      });
      assert.equal(retryItems[2]?.id, retryItems[0]?.id);
      assert.equal(retryItems[2]?.status, "completed");
      assert.equal(retryItems[2]?.title, "Provider recovered");
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("marks a command Auto-review denied as declined with the reviewer's reason", () =>
    Effect.gen(function* () {
      const command = "/bin/bash -lc 'rm -rf /tmp/unknown'";
      const { harness, thread } = yield* openCodexHarness({
        scenario: "codex-auto-review-denied",
        client: {
          onTurnStart: ({ threadId, turnId, controller }) =>
            Effect.gen(function* () {
              yield* controller.emitCommand({
                threadId,
                turnId,
                id: "command-denied",
                command,
                status: "inProgress",
              });
              yield* controller.emitNotification("item/autoApprovalReview/completed", {
                threadId,
                turnId,
                reviewId: "review-1",
                targetItemId: "command-denied",
                startedAtMs: 1_782_622_445_001,
                completedAtMs: 1_782_622_445_002,
                decisionSource: "agent",
                action: { type: "command", source: "unifiedExec", command, cwd: "/workspace" },
                review: {
                  status: "denied",
                  riskLevel: "high",
                  userAuthorization: "low",
                  rationale: "Deletes a directory of unknown contents.",
                },
              });
              yield* controller.emitCommand({
                threadId,
                turnId,
                id: "command-denied",
                command,
                status: "declined",
              });
              yield* controller.completeTurn({ threadId, turnId, status: "completed" });
            }),
        },
      });
      yield* thread.turn("Delete it.");
      const declined = harness.turnItems().findLast((item) => item.type === "command_execution");
      assert.equal(declined?.status, "cancelled");
      assert.equal(declined?.toolNonExecutionKind, "declined");
      assert.equal(
        declined?.type === "command_execution" ? declined.output : undefined,
        "Auto-review denied this command: Deletes a directory of unknown contents.",
      );
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  const exhaustedAllowance = {
    limitId: "codex",
    primary: { usedPercent: 100, resetsAt: 2_000_100_000, windowDurationMins: 300 },
  };
  const allowanceResetAt = "2033-05-19T07:20:00.000Z";

  it.effect.each([
    { name: "account-unavailable", account: null, expectedClass: "provider_error" as const },
    {
      name: "exhausted-account",
      account: exhaustedAllowance,
      expectedClass: "usage_limit" as const,
      resetAt: allowanceResetAt,
    },
    {
      name: "quota-message",
      details: "You’ve hit your usage limit. Try again at Nov 11th, 2033 3:37 PM.",
      expectedClass: "usage_limit" as const,
      resetAt: DateTime.formatIso(
        DateTime.makeZonedUnsafe(
          { year: 2033, month: 11, day: 11, hour: 15, minute: 38 },
          { timeZone: DateTime.zoneMakeLocal(), adjustForTimeZone: true },
        ),
      ),
    },
  ])("stops a stalled 429 retry ($name)", (testCase) =>
    Effect.gen(function* () {
      const details =
        "details" in testCase
          ? testCase.details
          : "exceeded retry limit, last status: 429 Too Many Requests";
      const readsAccount = "account" in testCase;
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: `retry-stall-${testCase.name}`,
        client: {
          onTurnStart: ({ threadId, turnId, controller }) =>
            Effect.gen(function* () {
              yield* controller.emitError({
                threadId,
                turnId,
                willRetry: true,
                message: "Reconnecting... 1/5",
                additionalDetails: details,
                codexErrorInfo: { responseStreamDisconnected: { httpStatusCode: 429 } },
              });
              yield* Effect.sleep("5 minutes");
              yield* controller.emitError({
                threadId,
                turnId,
                willRetry: true,
                message: "Reconnecting... 2/5",
                additionalDetails: details,
                codexErrorInfo: { responseStreamDisconnected: { httpStatusCode: 429 } },
              });
            }),
          onTurnInterrupt: ({ threadId, turnId, controller }) =>
            controller.completeTurn({ threadId, turnId, status: "interrupted" }),
          onRequest: (method, _params, _ctrl, fallback) =>
            method === "account/rateLimits/read"
              ? "account" in testCase && testCase.account
                ? Effect.succeed({ rateLimits: testCase.account })
                : Effect.fail(codexRpcError(method, -32600, "Not signed in."))
              : fallback(),
        },
      });
      const turn = yield* thread.startTurn("Continue.");
      const retry = yield* harness.awaitEventOf(
        "turn_item.updated",
        (e) => e.turnItem.type === "error",
      );
      assert.equal(retry.rateLimited, true);
      yield* TestClock.adjust("9 minutes");
      assert.isEmpty(harness.terminals());
      yield* TestClock.adjust("1 minute");
      const terminal = yield* turn.awaitTerminal();
      assert.equal(terminal.status, "failed");
      if (terminal.status !== "failed") return;
      assert.equal(terminal.failure.class, testCase.expectedClass);
      assert.equal(
        terminal.failure.resetAt ?? null,
        "resetAt" in testCase ? testCase.resetAt : null,
      );
      assert.equal(terminal.retry?.attempt, 2);
      assert.isTrue(terminal.rateLimited);
      assert.equal(
        controller.requests().some((r) => r.method === "account/rateLimits/read"),
        readsAccount,
      );
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("tells a stalled retry's run when the stopped turn ends", () =>
    Effect.gen(function* () {
      let stalled = { threadId: "", turnId: "" };
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: "retry-stall-orphan-end",
        client: {
          onTurnStart: ({ threadId, turnId, controller }) => {
            stalled = { threadId, turnId };
            return controller.emitError({
              threadId,
              turnId,
              willRetry: true,
              message: "Reconnecting... 1/5",
              additionalDetails: "exceeded retry limit, last status: 429 Too Many Requests",
              codexErrorInfo: { responseStreamDisconnected: { httpStatusCode: 429 } },
            });
          },
          onRequest: (method, _params, _ctrl, fallback) =>
            method === "turn/interrupt" ? Effect.succeed({}) : fallback(),
        },
      });
      const turn = yield* thread.startTurn("Continue.");
      yield* harness.awaitEventOf("turn_item.updated", (e) => e.turnItem.type === "error");
      yield* TestClock.adjust("10 minutes");
      assert.equal((yield* turn.awaitTerminal()).status, "failed");
      const pending = Effect.suspend(() =>
        harness.session.hasPendingBackgroundWorkForThread!(thread.currentProviderThread()),
      );
      assert.isTrue(yield* pending);
      assert.isEmpty(harness.eventsOf("background_work.updated"));
      yield* controller.completeTurn({ ...stalled, status: "interrupted" });
      yield* harness.awaitEventOf("background_work.updated", (e) => !e.pending);
      assert.isFalse(yield* pending);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each([
    {
      name: "message-reset",
      error: {
        message: "You’ve hit your usage limit. Try again at Nov 11th, 2033 3:37 PM.",
        codexErrorInfo: "usageLimitExceeded",
      },
      expectedClass: "usage_limit" as const,
      expectedResetAt: DateTime.formatIso(
        DateTime.makeZonedUnsafe(
          { year: 2033, month: 11, day: 11, hour: 15, minute: 38 },
          { timeZone: DateTime.zoneMakeLocal(), adjustForTimeZone: true },
        ),
      ),
    },
    {
      name: "exhausted-500-to-429",
      notification: {
        message: "Provider stopped.",
        codexErrorInfo: { responseTooManyFailedAttempts: { httpStatusCode: 500 } },
        additionalDetails: "500 detail",
      },
      error: {
        message: "Provider stopped.",
        codexErrorInfo: { responseTooManyFailedAttempts: { httpStatusCode: 429 } },
      },
      expectedClass: "usage_limit" as const,
    },
    {
      name: "exhausted-429-to-null",
      notification: {
        message: "Provider stopped.",
        codexErrorInfo: { responseTooManyFailedAttempts: { httpStatusCode: 429 } },
        additionalDetails: "429 detail",
      },
      error: {
        message: "Provider stopped.",
        codexErrorInfo: { responseTooManyFailedAttempts: { httpStatusCode: null } },
      },
      expectedClass: "usage_limit" as const,
      expectedMessage: "429 detail",
    },
    {
      name: "exhausted-500",
      error: {
        message: "Server error",
        codexErrorInfo: { responseTooManyFailedAttempts: { httpStatusCode: 500 } },
      },
      expectedClass: "provider_error" as const,
    },
    {
      name: "disconnected-429",
      error: {
        message: "Too many requests",
        codexErrorInfo: { responseStreamDisconnected: { httpStatusCode: 429 } },
      },
      expectedClass: "provider_error" as const,
    },
    {
      name: "disconnected-transport",
      error: {
        message: "Connection lost.",
        codexErrorInfo: { responseStreamDisconnected: { httpStatusCode: null } },
      },
      expectedClass: "transport_error" as const,
    },
    {
      name: "http-503-provider",
      error: {
        message: "Service unavailable",
        codexErrorInfo: { httpConnectionFailed: { httpStatusCode: 503 } },
      },
      expectedClass: "provider_error" as const,
    },
    {
      name: "chatgpt-sharing-prose",
      error: {
        message: CHATGPT_SHARING_LIMIT_MESSAGE,
        codexErrorInfo: { responseStreamDisconnected: { httpStatusCode: null } },
      },
      expectedClass: "usage_limit" as const,
      expectedCode: "subscription_sharing_usage_limit_exceeded",
      expectedMessage: "Usage settings",
    },
    {
      name: "invalid-encrypted-history",
      error: {
        message:
          '{"error":{"type":"invalid_request_error","code":"invalid_encrypted_content","message":"Encrypted content could not be decrypted."},"headers":{"x-codex-turn-state":"dummy-sensitive"},"status":400}',
        codexErrorInfo: "other",
      },
      expectedClass: "provider_error" as const,
      expectedCode: "invalid_encrypted_content",
      expectedMessage: "encrypted conversation history",
    },
  ])("classifies terminal Codex failure ($name)", (testCase) =>
    Effect.gen(function* () {
      const { thread } = yield* openCodexHarness({
        scenario: `classify-${testCase.name}`,
        client: {
          onTurnStart: ({ threadId, turnId, controller }) =>
            Effect.gen(function* () {
              if ("notification" in testCase && testCase.notification) {
                yield* controller.emitError({
                  threadId,
                  turnId,
                  willRetry: false,
                  ...testCase.notification,
                });
              }
              yield* controller.completeTurn({
                threadId,
                turnId,
                status: "failed",
                error: testCase.error,
              });
            }),
          onRequest: (method, _params, _ctrl, fallback) =>
            method === "account/rateLimits/read"
              ? Effect.fail(codexRpcError(method, -32600, "Not signed in."))
              : fallback(),
        },
      });
      const { terminal } = yield* thread.turn("Continue.");
      assert.equal(terminal.status, "failed");
      if (terminal.status !== "failed") return;
      assert.equal(terminal.failure.class, testCase.expectedClass);
      if (testCase.name === "disconnected-429") assert.isTrue(terminal.rateLimited);
      assert.notInclude(terminal.failure.message, "dummy-sensitive");
      assert.equal(terminal.threadDisposition, "reusable");
      if ("expectedCode" in testCase) assert.equal(terminal.failure.code, testCase.expectedCode);
      if ("expectedMessage" in testCase)
        assert.include(terminal.failure.message, testCase.expectedMessage);
      if ("expectedResetAt" in testCase)
        assert.equal(terminal.failure.resetAt, testCase.expectedResetAt);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  // regression: #27773 first-request 429 & late/newer rate-limit snapshot backfill
  it.effect.each(["first-request-reset", "newer-reset-during-read", "late-reset"] as const)(
    "resolves usage-limit resetAt from rate-limit snapshots (%s)",
    (mode) =>
      Effect.gen(function* () {
        const readStarted = yield* Deferred.make<void>();
        const releaseRead = yield* Deferred.make<void>();
        const { harness, thread, controller } = yield* openCodexHarness({
          scenario: `rate-limit-snapshot-${mode}`,
          client: {
            onTurnStart: ({ threadId, turnId, controller }) =>
              controller.completeTurn({
                threadId,
                turnId,
                status: "failed",
                error: { message: "Usage limit reached", codexErrorInfo: "usageLimitExceeded" },
              }),
            onRequest: (method, _params, _ctrl, fallback) => {
              if (method !== "account/rateLimits/read") return fallback();
              if (mode === "late-reset") {
                return Effect.fail(codexRpcError(method, -32600, "Not signed in."));
              }
              if (mode === "newer-reset-during-read") {
                return Deferred.succeed(readStarted, undefined).pipe(
                  Effect.andThen(Deferred.await(releaseRead)),
                  Effect.andThen(
                    Effect.succeed({
                      rateLimits: { limitId: "premium", primary: { usedPercent: 100 } },
                      rateLimitsByLimitId: { codex: exhaustedAllowance },
                    }),
                  ),
                );
              }
              return Effect.succeed({
                rateLimits: { limitId: "premium", primary: { usedPercent: 100 } },
                rateLimitsByLimitId: { codex: exhaustedAllowance },
              });
            },
          },
        });
        const turn = yield* thread.startTurn("Continue.");
        if (mode === "newer-reset-during-read") {
          yield* Deferred.await(readStarted);
          yield* controller.emitNotification("account/rateLimits/updated", {
            rateLimits: {
              limitId: "codex",
              primary: { usedPercent: 100, resetsAt: 2_000_200_000, windowDurationMins: 300 },
            },
          });
          yield* Deferred.succeed(releaseRead, undefined);
        }
        const terminal = yield* turn.awaitTerminal();
        assert.equal(terminal.status, "failed");
        if (terminal.status !== "failed") return;
        assert.equal(terminal.failure.class, "usage_limit");
        if (mode === "first-request-reset")
          assert.equal(terminal.failure.resetAt, allowanceResetAt);
        if (mode === "newer-reset-during-read") {
          assert.equal(terminal.failure.resetAt, "2033-05-20T11:06:40.000Z");
        }
        if (mode === "late-reset") {
          yield* controller.emitNotification("account/rateLimits/updated", {
            rateLimits: exhaustedAllowance,
          });
          const backfilled = yield* harness.awaitEventOf(
            "turn_item.updated",
            (event) =>
              event.turnItem.type === "error" &&
              event.turnItem.failure.resetAt === allowanceResetAt,
          );
          assert.equal(backfilled.turnItem.type, "error");
        }
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  // regression: #28032 an unlisted codexErrorInfo dropped the failed turn/completed
  it.effect("decodes and fails a turn when Codex reports an unlisted codexErrorInfo", () =>
    Effect.gen(function* () {
      const message =
        "The 'gpt-5-codex' model is not supported when using Codex with a ChatGPT account.";
      const decoded = yield* decodeTurnCompletedNotification({
        threadId: "native-unlisted",
        turn: {
          id: "turn-unlisted",
          items: [],
          status: "failed",
          error: { message, codexErrorInfo: "modelNotFound", additionalDetails: null },
        },
      });
      assert.equal(decoded.turn.status, "failed");
      const { thread } = yield* openCodexHarness({
        scenario: "unlisted-error-info",
        client: {
          onTurnStart: ({ threadId, turnId, controller }) =>
            controller.completeTurn({
              threadId,
              turnId,
              status: "failed",
              error: { message, codexErrorInfo: "modelNotFound", additionalDetails: null },
            }),
        },
      });
      const { terminal } = yield* thread.turn("say hi");
      assert.equal(terminal.status, "failed");
      if (terminal.status === "failed") assert.equal(terminal.failure.message, message);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each(["completed", "interrupted"] as const)(
    "retains Codex reasoning parts when the turn is %s",
    (terminalStatus) =>
      Effect.gen(function* () {
        const { harness, thread } = yield* openCodexHarness({
          scenario: `codex-reasoning-${terminalStatus}`,
          client: {
            onTurnStart: ({ threadId, turnId, controller }) =>
              Effect.gen(function* () {
                yield* controller.emitNotification("item/reasoning/summaryTextDelta", {
                  threadId,
                  turnId,
                  itemId: "thought",
                  summaryIndex: 0,
                  delta: "Summary ",
                });
                yield* controller.emitNotification("item/reasoning/summaryTextDelta", {
                  threadId,
                  turnId,
                  itemId: "thought",
                  summaryIndex: 0,
                  delta: "one",
                });
                yield* controller.emitNotification("item/reasoning/summaryTextDelta", {
                  threadId,
                  turnId,
                  itemId: "thought",
                  summaryIndex: 1,
                  delta: "Summary two",
                });
                yield* controller.emitNotification("item/reasoning/textDelta", {
                  threadId,
                  turnId,
                  itemId: "thought",
                  contentIndex: 0,
                  delta: "Raw trace",
                });
                yield* controller.emitCommand({
                  threadId,
                  turnId,
                  id: "after-thought",
                  command: "pwd",
                  status: "completed",
                  aggregatedOutput: "/workspace",
                });
                if (terminalStatus === "completed") {
                  yield* controller.emitItem({
                    phase: "completed",
                    threadId,
                    turnId,
                    item: {
                      type: "reasoning",
                      id: "thought",
                      summary: ["Final summary one", "Summary two"],
                      content: ["Raw trace"],
                    },
                  });
                  yield* controller.emitItem({
                    phase: "completed",
                    threadId,
                    turnId,
                    item: {
                      type: "reasoning",
                      id: "completion-only",
                      summary: ["Completion without deltas"],
                      content: [],
                    },
                  });
                  yield* controller.emitNotification("item/reasoning/textDelta", {
                    threadId,
                    turnId,
                    itemId: "delta-only",
                    contentIndex: 0,
                    delta: "Retained when completion omits content",
                  });
                  yield* controller.emitItem({
                    phase: "completed",
                    threadId,
                    turnId,
                    item: { type: "reasoning", id: "delta-only", summary: [], content: [] },
                  });
                }
                yield* controller.completeTurn({ threadId, turnId, status: terminalStatus });
              }),
          },
        });
        yield* thread.turn("Explain the check.");
        const latest = new Map(
          harness
            .turnItems()
            .filter((item) => item.type === "reasoning")
            .map((item) => [item.id, item] as const),
        );
        assert.deepEqual(
          [...latest.values()].map((item) => item.text),
          terminalStatus === "completed"
            ? [
                "Final summary one",
                "Summary two",
                "Raw trace",
                "Completion without deltas",
                "Retained when completion omits content",
              ]
            : ["Summary one", "Summary two", "Raw trace"],
        );
        assert.isTrue(
          [...latest.values()].every((item) => item.status === terminalStatus && !item.streaming),
        );
        assert.isEmpty(assistantMessages(harness));
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  // Codex 0.178 retries silently: no willRetry notice and no item/completed for the abandoned reply.
  it.effect.each<{
    readonly name: string;
    readonly drafts: ReadonlyArray<string>;
    readonly notice?: boolean;
    readonly completed?: string;
    readonly completedText?: string;
    readonly status?: "completed" | "failed" | "interrupted";
    readonly kept: ReadonlyArray<string>;
  }>([
    {
      name: "retry notice, draft-1 completes",
      drafts: ["Incomplete 1", "Incomplete 2"],
      notice: true,
      completed: "draft-1",
      kept: ["The completed reply"],
    },
    {
      name: "silent retry, final completes",
      drafts: ["Incomplete 1", "Incomplete 2"],
      completed: "final",
      kept: ["The completed reply"],
    },
    {
      name: "silent retries, turn failed",
      drafts: ["Incomplete 1", "Incomplete 2"],
      status: "failed",
      kept: ["Incomplete 2"],
    },
    {
      name: "retry streams only whitespace, turn interrupted",
      drafts: ["Incomplete 1", "\n"],
      status: "interrupted",
      kept: ["Incomplete 1"],
    },
    {
      name: "retry completes empty, turn interrupted",
      drafts: ["Incomplete 1", ""],
      completed: "draft-2",
      completedText: "",
      status: "interrupted",
      kept: ["", "Incomplete 1"],
    },
  ])(
    "persists only the latest reply attempt after stream retries ($name)",
    ({
      name,
      drafts,
      notice,
      completed,
      completedText = "The completed reply",
      status = "completed",
      kept,
    }) =>
      Effect.gen(function* () {
        const draftStarted = yield* Deferred.make<void>();
        const releaseRetry = yield* Deferred.make<void>();
        const { harness, thread } = yield* openCodexHarness({
          scenario: `retried-final-${name.replaceAll(/\W+/g, "-")}`,
          client: {
            onTurnStart: ({ threadId, turnId, controller }) =>
              Effect.gen(function* () {
                yield* controller.emitItem({
                  phase: "completed",
                  threadId,
                  turnId,
                  item: {
                    type: "agentMessage",
                    id: "commentary",
                    text: "Checking the sources",
                    phase: "commentary",
                    memoryCitation: null,
                  },
                });
                for (const [index, delta] of drafts.entries()) {
                  const id = `draft-${index + 1}`;
                  yield* controller.emitItem({
                    phase: "started",
                    threadId,
                    turnId,
                    item: {
                      type: "agentMessage",
                      id,
                      text: "",
                      phase: "final_answer",
                      memoryCitation: null,
                    },
                  });
                  if (delta !== "") {
                    yield* controller.emitNotification("item/agentMessage/delta", {
                      threadId,
                      turnId,
                      itemId: id,
                      delta,
                    });
                  }
                  if (index === 0) {
                    yield* Deferred.succeed(draftStarted, undefined);
                    yield* Deferred.await(releaseRetry);
                  }
                  if (notice) {
                    yield* controller.emitError({
                      threadId,
                      turnId,
                      willRetry: true,
                      message: "Reconnecting... waiting for network",
                      additionalDetails: "Upstream rate limit exceeded",
                      codexErrorInfo: { responseStreamDisconnected: { httpStatusCode: 429 } },
                    });
                  }
                }
                if (completed !== undefined) {
                  yield* controller.emitItem({
                    phase: "completed",
                    threadId,
                    turnId,
                    item: {
                      type: "agentMessage",
                      id: completed,
                      text: completedText,
                      phase: "final_answer",
                      memoryCitation: null,
                    },
                  });
                }
                yield* controller.completeTurn({
                  threadId,
                  turnId,
                  status,
                  // Codex 0.178 lists only the completed reply in turn.items.
                  items:
                    completed === undefined
                      ? []
                      : [
                          {
                            type: "agentMessage",
                            id: completed,
                            text: completedText,
                            phase: "final_answer",
                            memoryCitation: null,
                          },
                        ],
                  ...(status === "failed" && {
                    error: { message: "stream disconnected before completion" },
                  }),
                });
              }),
          },
        });
        const turn = yield* thread.startTurn("Reply.");
        yield* Deferred.await(draftStarted);
        yield* TestClock.adjust("50 millis");
        yield* harness.awaitEventOf(
          "turn_item.updated",
          (e) =>
            e.turnItem.type === "assistant_message" &&
            e.turnItem.nativeItemRef?.nativeId === "draft-1" &&
            e.turnItem.streaming,
        );
        yield* Deferred.succeed(releaseRetry, undefined);
        yield* turn.awaitTerminal();
        assert.deepEqual(
          assistantMessages(harness).map((e) => e.message.text),
          ["Checking the sources", ...kept],
        );
        // A streamed draft shows through its turn item, so a superseded one must end withdrawn.
        const superseded = drafts.flatMap((text, index) =>
          text !== "" && !kept.includes(text) && completed !== `draft-${index + 1}`
            ? [`draft-${index + 1}`]
            : [],
        );
        assert.deepEqual(
          harness
            .turnItems()
            .flatMap((item) =>
              item.type === "assistant_message" &&
              superseded.includes(item.nativeItemRef?.nativeId ?? "")
                ? [[item.nativeItemRef?.nativeId, item.status, item.text]]
                : [],
            ),
          superseded.map((id) => [id, "cancelled", ""]),
        );
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect(
    "preserves commentary, partial_answer, final_answer, and phaseless replies across streaming",
    () =>
      Effect.gen(function* () {
        const gates = yield* Effect.forEach(["status", "partial", "final", "phaseless"], (id) =>
          Effect.gen(function* () {
            return {
              id,
              ready: yield* Deferred.make<void>(),
              release: yield* Deferred.make<void>(),
            };
          }),
        );
        const { harness, thread } = yield* openCodexHarness({
          scenario: "codex-reply-phases",
          client: {
            onTurnStart: ({ threadId, turnId, controller }) =>
              Effect.gen(function* () {
                const specs = [
                  { id: "status", text: "Checking the files", phase: "commentary" as const },
                  { id: "partial", text: "CODEX_RECOVERY_OK", phase: "partial_answer" as const },
                  { id: "final", text: "CODEX_RECOVERY_OK", phase: "final_answer" as const },
                  { id: "phaseless", text: "Checking the files", phase: undefined },
                ];
                for (const [index, spec] of specs.entries()) {
                  const phaseField = spec.phase === undefined ? {} : { phase: spec.phase };
                  yield* controller.emitItem({
                    phase: "started",
                    threadId,
                    turnId,
                    item: {
                      type: "agentMessage",
                      id: spec.id,
                      text: "",
                      ...phaseField,
                      memoryCitation: null,
                    },
                  });
                  yield* controller.emitNotification("item/agentMessage/delta", {
                    threadId,
                    turnId,
                    itemId: spec.id,
                    delta: spec.text,
                  });
                  yield* Deferred.succeed(gates[index]!.ready, undefined);
                  yield* Deferred.await(gates[index]!.release);
                  yield* controller.emitItem({
                    phase: "completed",
                    threadId,
                    turnId,
                    item: {
                      type: "agentMessage",
                      id: spec.id,
                      text: spec.text,
                      ...phaseField,
                      memoryCitation: null,
                    },
                  });
                }
                yield* controller.completeTurn({ threadId, turnId, status: "completed" });
              }),
          },
        });
        const turn = yield* thread.startTurn("Reply.");
        for (const gate of gates) {
          yield* Deferred.await(gate.ready);
          yield* TestClock.adjust("50 millis");
          yield* harness.awaitEventOf(
            "turn_item.updated",
            (e) =>
              e.turnItem.type === "assistant_message" &&
              e.turnItem.nativeItemRef?.nativeId === gate.id &&
              e.turnItem.streaming,
          );
          yield* Deferred.succeed(gate.release, undefined);
        }
        yield* turn.awaitTerminal();
        assert.deepEqual(
          assistantMessages(harness).map((e) => e.message.text),
          ["Checking the files", "CODEX_RECOVERY_OK", "CODEX_RECOVERY_OK", "Checking the files"],
        );
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("marks a reply cut off by Stop interrupted while keeping completed commentary", () =>
    Effect.gen(function* () {
      const { harness, thread } = yield* openCodexHarness({
        scenario: "codex-stopped-reply",
        client: {
          onTurnStart: ({ threadId, turnId, controller }) =>
            Effect.gen(function* () {
              yield* controller.emitItem({
                phase: "completed",
                threadId,
                turnId,
                item: {
                  type: "agentMessage",
                  id: "status",
                  text: "Checking the files",
                  phase: "commentary",
                  memoryCitation: null,
                },
              });
              yield* controller.emitItem({
                phase: "started",
                threadId,
                turnId,
                item: {
                  type: "agentMessage",
                  id: "probe-reply",
                  text: "",
                  phase: "final_answer",
                  memoryCitation: null,
                },
              });
              yield* controller.emitNotification("item/agentMessage/delta", {
                threadId,
                turnId,
                itemId: "probe-reply",
                delta: "Partial reply",
              });
              yield* controller.completeTurn({ threadId, turnId, status: "interrupted" });
            }),
        },
      });
      yield* thread.turn("Reply.");
      const finalState = (id: string) => {
        const item = harness
          .turnItems()
          .findLast(
            (candidate) =>
              candidate.type === "assistant_message" && candidate.nativeItemRef?.nativeId === id,
          );
        const node = harness
          .eventsOf("node.updated")
          .findLast((e) => e.node.nativeItemRef?.nativeId === id)?.node;
        return [
          item?.type === "assistant_message" ? item.text : undefined,
          item?.type === "assistant_message" ? item.streaming : undefined,
          item?.status,
          node?.status,
        ];
      };
      assert.deepEqual(finalState("status"), [
        "Checking the files",
        false,
        "completed",
        "completed",
      ]);
      assert.deepEqual(finalState("probe-reply"), [
        "Partial reply",
        false,
        "interrupted",
        "interrupted",
      ]);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each([
    {
      name: "a text reply gains each saved image once",
      reply: "Done.",
      images: [
        { savedPath: "/tmp/a.png" },
        { savedPath: "/tmp/a.png" },
        { savedPath: "/tmp/failed.png", status: "failed" },
        {
          savedPath: "/tmp/limited.png",
          failure: { type: "usageLimitExceeded", limitId: "image-generation" },
        },
        { savedPath: null },
      ],
      expected: "Done.\n\n![](</tmp/a.png>)",
    },
    {
      name: "an image-only result becomes the reply",
      reply: null,
      images: [{ savedPath: "/tmp/a.png" }],
      expected: "![](</tmp/a.png>)",
    },
  ])("projects generated images: $name", ({ reply, images, expected }) =>
    Effect.gen(function* () {
      const secretBytes = "aW1hZ2UtYnl0ZXMtbXVzdC1uZXZlci1yZWFjaC1jbGllbnRz";
      const { harness, thread } = yield* openCodexHarness({
        scenario: "codex-generated-images",
        client: {
          onTurnStart: ({ threadId, turnId, controller }) =>
            Effect.gen(function* () {
              if (reply !== null) {
                yield* controller.emitItem({
                  phase: "completed",
                  threadId,
                  turnId,
                  item: {
                    type: "agentMessage",
                    id: "answer",
                    text: reply,
                    phase: "final_answer",
                    memoryCitation: null,
                  },
                });
              }
              for (const [index, image] of images.entries()) {
                yield* controller.emitItem({
                  phase: "completed",
                  threadId,
                  turnId,
                  item: {
                    type: "imageGeneration",
                    id: `image-${index}`,
                    status: "completed",
                    result: secretBytes,
                    revisedPrompt: "A tree shaped like T3",
                    transparentBackground: true,
                    ...image,
                  },
                });
              }
              yield* controller.completeTurn({ threadId, turnId, status: "completed" });
            }),
        },
      });
      yield* thread.turn("Generate.");
      const imageItems = harness
        .turnItems()
        .filter((item) => item.type === "dynamic_tool" && item.toolName === "image_gen.imagegen");
      assert.lengthOf(imageItems, images.length);
      assert.deepEqual(
        imageItems.map((item) => item.status),
        images.map((image) =>
          ("status" in image && image.status === "failed") || "failure" in image
            ? "failed"
            : "completed",
        ),
      );
      assert.equal(assistantMessages(harness).at(-1)?.message.text, expected);
      assert.notInclude(encodeUnknownJson(harness.events()), secretBytes);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("retains generating images after settlement until all finish", () =>
    Effect.gen(function* () {
      const completeFirst = yield* Deferred.make<void>();
      const completeSecond = yield* Deferred.make<void>();
      const { harness, thread, hasPendingBackgroundWork } = yield* openCodexHarness({
        scenario: "codex-retained-image",
        client: {
          onTurnStart: ({ threadId, turnId, controller }) =>
            Effect.gen(function* () {
              const emitImage = (id: string, phase: "started" | "completed") =>
                controller.emitItem({
                  phase,
                  threadId,
                  turnId,
                  item: {
                    type: "imageGeneration",
                    id,
                    revisedPrompt: "A friendly green tree",
                    transparentBackground: true,
                    status: phase === "started" ? "inProgress" : "completed",
                    result: "",
                    ...(phase === "completed" ? { savedPath: `/tmp/${id}.png` } : {}),
                  },
                });
              yield* emitImage("first", "started");
              yield* emitImage("second", "started");
              yield* controller.emitItem({
                phase: "completed",
                threadId,
                turnId,
                item: {
                  type: "agentMessage",
                  id: "answer",
                  text: "Done.",
                  phase: "final_answer",
                  memoryCitation: null,
                },
              });
              yield* controller.completeTurn({ threadId, turnId, status: "completed" });
              yield* controller.schedule(
                Deferred.await(completeFirst).pipe(
                  Effect.andThen(emitImage("first", "completed")),
                  Effect.andThen(Deferred.await(completeSecond)),
                  Effect.andThen(emitImage("second", "completed")),
                ),
              );
            }),
        },
      });
      yield* thread.turn("Generate two.");
      assert.isTrue(yield* hasPendingBackgroundWork);
      yield* Deferred.succeed(completeFirst, undefined);
      yield* harness.awaitEventOf(
        "message.updated",
        (e) => e.message.text === "Done.\n\n![](</tmp/first.png>)",
      );
      assert.isTrue(yield* hasPendingBackgroundWork);
      yield* Deferred.succeed(completeSecond, undefined);
      yield* harness.awaitEventOf("background_work.updated", (e) => !e.pending);
      assert.isFalse(yield* hasPendingBackgroundWork);
      assert.equal(
        assistantMessages(harness).at(-1)?.message.text,
        "Done.\n\n![](</tmp/first.png>)\n\n![](</tmp/second.png>)",
      );
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );
});

describe("CodexAdapter background commands, Stop containment & MCP apps", () => {
  const BG_COMMAND = "sleep 20 && echo CODEX_BG_WAKE_DONE";

  it.effect("marks a background command with completionWake and wakes when it finishes", () =>
    Effect.gen(function* () {
      const releaseCmd = yield* Deferred.make<void>();
      const { harness, thread, continuationRequests, continuationSignal } = yield* openCodexHarness(
        {
          scenario: "codex-bg-wake",
          client: {
            onTurnStart: ({ threadId, turnId, controller }) =>
              Effect.gen(function* () {
                yield* controller.emitCommand({
                  threadId,
                  turnId,
                  id: "bg-cmd",
                  command: BG_COMMAND,
                  processId: "4242",
                  status: "inProgress",
                });
                yield* controller.completeTurn({ threadId, turnId, status: "completed" });
                yield* controller.schedule(
                  Deferred.await(releaseCmd).pipe(
                    Effect.andThen(
                      controller.emitCommand({
                        threadId,
                        turnId,
                        id: "bg-cmd",
                        command: BG_COMMAND,
                        processId: "4242",
                        status: "completed",
                        aggregatedOutput: "CODEX_BG_WAKE_DONE\n",
                      }),
                    ),
                  ),
                );
              }),
            onRequest: (method, _params, _ctrl, fallback) =>
              method === "thread/backgroundTerminals/list"
                ? Effect.succeed({ data: [{ processId: "4242" }], nextCursor: null })
                : fallback(),
          },
        },
      );
      yield* thread.turn("Start bg.");
      yield* Deferred.succeed(releaseCmd, undefined);
      yield* Queue.take(continuationSignal);
      yield* harness.awaitEventOf(
        "turn_item.updated",
        (e) => e.turnItem.type === "command_execution" && e.turnItem.status === "completed",
      );
      const commands = harness
        .eventsOf("turn_item.updated")
        .flatMap((event) =>
          event.turnItem.type === "command_execution"
            ? [[event.turnItem.status, event.turnItem.completionWake]]
            : [],
        );
      assert.deepEqual(commands, [
        ["running", "always"],
        ["completed", "always"],
      ]);
      assert.lengthOf(continuationRequests, 1);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each([
    { stop: "onStop" as const, woken: ["CODEX_BG_OTHER_DONE"] },
    { stop: "onStopAbandoned" as const, woken: ["CODEX_BG_OTHER_DONE", "CODEX_BG_WAKE_DONE"] },
  ])("wakes for every command except one the user stopped ($stop)", ({ stop, woken }) =>
    Effect.gen(function* () {
      const released = yield* Deferred.make<void>();
      const {
        harness,
        thread,
        commandStopWatchers,
        continuationRequests,
        continuationSignal,
        hasPendingBackgroundWork,
      } = yield* openCodexHarness({
        scenario: `codex-bg-user-stop-${stop}`,
        client: {
          onTurnStart: ({ threadId, turnId, controller }) =>
            Effect.gen(function* () {
              yield* controller.emitCommand({
                threadId,
                turnId,
                id: "cmd-stopped",
                command: BG_COMMAND,
                processId: "4242",
                status: "inProgress",
              });
              yield* controller.emitCommand({
                threadId,
                turnId,
                id: "cmd-other",
                command: BG_COMMAND,
                processId: "4243",
                status: "inProgress",
              });
              yield* controller.completeTurn({ threadId, turnId, status: "completed" });
              yield* controller.schedule(
                Deferred.await(released).pipe(
                  Effect.andThen(
                    controller.emitCommand({
                      threadId,
                      turnId,
                      id: "cmd-other",
                      command: BG_COMMAND,
                      processId: "4243",
                      status: "completed",
                      aggregatedOutput: "CODEX_BG_OTHER_DONE\n",
                    }),
                  ),
                  Effect.andThen(
                    controller.emitCommand({
                      threadId,
                      turnId,
                      id: "cmd-stopped",
                      command: BG_COMMAND,
                      processId: "4242",
                      status: "completed",
                      aggregatedOutput: "CODEX_BG_WAKE_DONE\n",
                    }),
                  ),
                ),
              );
            }),
          onRequest: (method, _params, _ctrl, fallback) =>
            method === "thread/backgroundTerminals/list"
              ? Effect.succeed({
                  data: [{ processId: "4242" }, { processId: "4243" }],
                  nextCursor: null,
                })
              : fallback(),
        },
      });
      yield* thread.turn("Start two.");
      const [watcher] = commandStopWatchers;
      assert.equal(watcher?.variable, "CODEX_TOOL_CALL_ID");
      yield* watcher!.onStop("unrelated");
      yield* watcher!.onStop("cmd-stopped");
      if (stop === "onStopAbandoned") yield* watcher!.onStopAbandoned("cmd-stopped");
      yield* Deferred.succeed(released, undefined);
      for (let i = 0; i < woken.length; i++) {
        yield* Queue.take(continuationSignal);
      }
      yield* harness.awaitEventOf(
        "turn_item.updated",
        (e) =>
          e.turnItem.type === "command_execution" &&
          e.turnItem.nativeItemRef?.nativeId === "cmd-stopped" &&
          e.turnItem.status === "completed",
      );
      assert.isFalse(yield* hasPendingBackgroundWork);
      assert.deepEqual(
        continuationRequests.map((request) => request.detail?.trim().split("\n").at(-1)),
        [...woken],
      );
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("settles a command Codex never completed once its terminal is gone", () =>
    Effect.gen(function* () {
      const {
        harness,
        thread,
        continuationRequests,
        continuationSignal,
        hasPendingBackgroundWork,
      } = yield* openCodexHarness({
        scenario: "codex-bg-missing-completion",
        client: {
          onTurnStart: ({ threadId, turnId, controller }) =>
            Effect.gen(function* () {
              yield* controller.emitCommand({
                threadId,
                turnId,
                id: "bg-cmd",
                command: BG_COMMAND,
                processId: "4242",
                status: "inProgress",
              });
              yield* controller.completeTurn({ threadId, turnId, status: "completed" });
              yield* controller.schedule(
                controller.emitCommand({
                  threadId,
                  turnId,
                  id: "bg-cmd",
                  command: BG_COMMAND,
                  processId: "4242",
                  status: "completed",
                  aggregatedOutput: "CODEX_BG_WAKE_DONE\n",
                }),
              );
            }),
        },
      });
      yield* thread.turn("Start bg.");
      yield* harness.awaitEventOf(
        "turn_item.updated",
        (e) => e.turnItem.type === "command_execution" && e.turnItem.status === "completed",
      );
      yield* Queue.take(continuationSignal);
      assert.deepEqual(
        harness
          .eventsOf("turn_item.updated")
          .flatMap((event) =>
            event.turnItem.type === "command_execution" ? [event.turnItem.status] : [],
          ),
        ["running", "cancelled", "completed"],
      );
      assert.isFalse(yield* hasPendingBackgroundWork);
      assert.lengthOf(continuationRequests, 1);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("keeps commands interrupted after native thread closure and waits on awaitClosed", () =>
    Effect.gen(function* () {
      const releaseClose = yield* Deferred.make<void>();
      const {
        harness,
        thread,
        controller,
        hasPendingBackgroundWork,
        nativeThreadId,
        continuationRequests,
      } = yield* openCodexHarness({
        scenario: "codex-bg-thread-closed",
        client: {
          onTurnStart: ({ threadId, turnId, controller }) =>
            Effect.gen(function* () {
              yield* controller.emitCommand({
                threadId,
                turnId,
                id: "bg-cmd",
                command: BG_COMMAND,
                processId: "4242",
                status: "inProgress",
              });
              yield* controller.completeTurn({ threadId, turnId, status: "completed" });
            }),
          onRequest: (method, params, ctrl, fallback) => {
            if (method === "thread/backgroundTerminals/list") {
              return Effect.succeed({ data: [{ processId: "4242" }], nextCursor: null });
            }
            if (method === "thread/unsubscribe") {
              const threadId = (params as { readonly threadId: string }).threadId;
              return ctrl
                .schedule(
                  Deferred.await(releaseClose).pipe(
                    Effect.andThen(ctrl.emitNotification("thread/closed", { threadId })),
                  ),
                )
                .pipe(Effect.as({ status: "unsubscribed" }));
            }
            return fallback();
          },
        },
      });
      yield* thread.turn("Start bg.");
      assert.isTrue(yield* hasPendingBackgroundWork);

      const unload = yield* harness.session.unloadThread!({
        providerThread: thread.currentProviderThread(),
        awaitClosed: true,
      }).pipe(Effect.forkScoped);
      yield* controller.emitNotification("thread/closed", { threadId: "unrelated-thread" });
      assert.isTrue(yield* hasPendingBackgroundWork);

      yield* Deferred.succeed(releaseClose, undefined);
      yield* Fiber.join(unload);
      yield* harness.awaitEventOf(
        "turn_item.updated",
        (e) => e.turnItem.type === "command_execution" && e.turnItem.status === "interrupted",
      );
      // A late item/completed after thread/closed must not wake or reopen the command.
      yield* controller.emitCommand({
        threadId: nativeThreadId(),
        turnId: "fake-codex-turn-1",
        id: "bg-cmd",
        command: BG_COMMAND,
        processId: "4242",
        status: "completed",
      });
      assert.isFalse(yield* hasPendingBackgroundWork);
      assert.isEmpty(continuationRequests);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each([true, "still_running", "thread_unloaded"] as const)(
    "stops a command after root completion when termination returns %s",
    (mode) =>
      Effect.gen(function* () {
        let terminateCalls = 0;
        const { harness, thread, hasPendingBackgroundWork, continuationRequests } =
          yield* openCodexHarness({
            scenario: `codex-bg-stop-${mode}`,
            client: {
              onTurnStart: ({ threadId, turnId, controller }) =>
                Effect.gen(function* () {
                  yield* controller.emitCommand({
                    threadId,
                    turnId,
                    id: "bg-cmd",
                    command: BG_COMMAND,
                    processId: "4242",
                    status: "inProgress",
                  });
                  yield* controller.completeTurn({ threadId, turnId, status: "completed" });
                }),
              onRequest: (method, params, _ctrl, fallback) => {
                if (method === "thread/backgroundTerminals/list") {
                  return Effect.succeed({ data: [{ processId: "4242" }], nextCursor: null });
                }
                if (method === "thread/backgroundTerminals/terminate") {
                  terminateCalls += 1;
                  if (mode === "thread_unloaded") {
                    return Effect.fail(
                      codexRpcError(
                        method,
                        -32600,
                        `thread not found: ${(params as { readonly threadId: string }).threadId}`,
                      ),
                    );
                  }
                  if (mode === "still_running" && terminateCalls <= 2) {
                    return Effect.succeed({ terminated: false });
                  }
                  return Effect.succeed({ terminated: true });
                }
                return fallback();
              },
            },
          });
        const { terminal } = yield* thread.turn("Start bg.");
        assert.isTrue(yield* hasPendingBackgroundWork);
        if (mode === "still_running") {
          const failed = yield* harness.session
            .interruptTurn({
              providerThread: thread.currentProviderThread(),
              providerTurnId: terminal.providerTurnId,
              requestRuntimeRestart: true,
            })
            .pipe(Effect.exit);
          assert.equal(failed._tag, "Failure");
          assert.isTrue(yield* hasPendingBackgroundWork);
        }
        yield* harness.session.interruptTurn({
          providerThread: thread.currentProviderThread(),
          providerTurnId: terminal.providerTurnId,
          requestRuntimeRestart: true,
        });
        yield* harness.awaitEventOf(
          "turn_item.updated",
          (e) => e.turnItem.type === "command_execution" && e.turnItem.status === "interrupted",
        );
        assert.isFalse(yield* hasPendingBackgroundWork);
        assert.isEmpty(continuationRequests);
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  // regression: #37290 process exit with a running background command must fail the event stream
  it.effect(
    "fails the session event stream when Codex exits with a background command running",
    () =>
      Effect.gen(function* () {
        const { harness, thread, controller, hasPendingBackgroundWork } = yield* openCodexHarness({
          scenario: "codex-bg-process-gone",
          client: {
            onTurnStart: ({ threadId, turnId, controller }) =>
              Effect.gen(function* () {
                yield* controller.emitCommand({
                  threadId,
                  turnId,
                  id: "bg-cmd",
                  command: BG_COMMAND,
                  processId: "4242",
                  status: "inProgress",
                });
                yield* controller.completeTurn({ threadId, turnId, status: "completed" });
              }),
            onRequest: (method, _params, _ctrl, fallback) =>
              method === "thread/backgroundTerminals/list"
                ? Effect.succeed({ data: [{ processId: "4242" }], nextCursor: null })
                : fallback(),
          },
        });
        yield* thread.turn("Start bg.");
        assert.isTrue(yield* hasPendingBackgroundWork);
        yield* controller.crash(codexTransportError("process exited"));
        const exit = yield* harness.awaitStreamExit();
        assert.isTrue(
          Exit.isFailure(exit) && isProviderAdapterEventStreamError(Cause.squash(exit.cause)),
        );
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("contains commands that start before and after the interrupt response", () =>
    Effect.gen(function* () {
      const { harness, thread, hasPendingBackgroundWork, continuationRequests } =
        yield* openCodexHarness({
          scenario: "codex-interrupt-mid-command",
          client: {
            onTurnStart: ({ threadId, turnId, controller }) =>
              controller.emitCommand({
                threadId,
                turnId,
                id: "cmd-1",
                command: "sleep 30",
                processId: "57680",
                status: "inProgress",
              }),
            onTurnInterrupt: ({ threadId, turnId, controller }) =>
              Effect.gen(function* () {
                yield* controller.emitCommand({
                  threadId,
                  turnId,
                  id: "cmd-2",
                  command: "sleep 20",
                  processId: "57681",
                  status: "inProgress",
                });
                yield* controller.completeTurn({ threadId, turnId, status: "interrupted" });
              }),
          },
        });
      const turn = yield* thread.startTurn("Run command.");
      yield* harness.awaitEventOf(
        "turn_item.updated",
        (e) => e.turnItem.type === "command_execution" && e.turnItem.status === "running",
      );
      yield* turn.interrupt();
      const terminal = yield* turn.awaitTerminal();
      assert.equal(terminal.status, "interrupted");
      const terminalIndex = harness.events().findIndex((e) => e.type === "turn.terminal");
      const interrupted = harness
        .events()
        .slice(0, terminalIndex)
        .flatMap((e) =>
          e.type === "turn_item.updated" &&
          e.turnItem.type === "command_execution" &&
          e.turnItem.status === "interrupted"
            ? [e.turnItem.input]
            : [],
        )
        .toSorted();
      assert.deepEqual(interrupted, ["sleep 20", "sleep 30"]);
      assert.isFalse(yield* hasPendingBackgroundWork);
      assert.isEmpty(continuationRequests);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect(
    "contains descendant subagent commands and keeps Stop authoritative over late child completion",
    () =>
      Effect.gen(function* () {
        const childThreadId = "native-child-stop";
        const childTurnId = "native-child-turn-stop";
        const { harness, thread, controller, hasPendingBackgroundWork } = yield* openCodexHarness({
          scenario: "codex-interrupt-subagent-command",
          client: {
            onTurnStart: ({ threadId, turnId, controller }) =>
              Effect.gen(function* () {
                yield* controller.emitSubagentStarted({
                  parentThreadId: threadId,
                  parentTurnId: turnId,
                  childThreadId,
                  childTurnId,
                  agentPath: "/root/stop_hold",
                });
                yield* controller.emitCommand({
                  threadId: childThreadId,
                  turnId: childTurnId,
                  id: "child-cmd",
                  command: "sleep 30",
                  processId: "57682",
                  status: "inProgress",
                });
              }),
            onTurnInterrupt: ({ threadId, turnId, controller }) =>
              threadId === childThreadId
                ? Effect.void
                : Effect.gen(function* () {
                    yield* controller.completeTurn({ threadId, turnId, status: "interrupted" });
                    yield* controller.completeTurn({
                      threadId: childThreadId,
                      turnId: childTurnId,
                      status: "completed",
                    });
                  }),
          },
        });
        const turn = yield* thread.startTurn("Spawn child.");
        yield* harness.awaitEventOf(
          "turn_item.updated",
          (e) =>
            e.turnItem.type === "command_execution" &&
            e.turnItem.nativeItemRef?.nativeId === "child-cmd",
        );
        yield* turn.interrupt();
        assert.equal((yield* turn.awaitTerminal()).status, "interrupted");
        assert.equal(harness.subagents().at(-1)?.status, "interrupted");
        assert.isDefined(
          harness
            .eventsOf("subagent.updated")
            .find((e) => e.subagent.status === "running" && e.subagent.progress),
        );
        assert.isFalse(yield* hasPendingBackgroundWork);

        // A late child turn starting after Stop is interrupted without blocking notification reads.
        yield* controller.emitTurnStarted({ threadId: childThreadId, turnId: "late-child-turn" });
        yield* controller.emitGoalUpdated({
          threadId: thread.currentProviderThread().nativeThreadRef!.nativeId!,
          status: "paused",
        });
        yield* harness.awaitEventOf(
          "provider_thread.updated",
          (e) => e.providerThread.goal?.status === "paused",
        );
        assert.isFalse(
          harness.providerTurns().some((t) => t.nativeTurnRef?.nativeId === "late-child-turn"),
        );
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("terminalizes running command items before turn.terminal on failed turns", () =>
    Effect.gen(function* () {
      const { harness, thread, hasPendingBackgroundWork } = yield* openCodexHarness({
        scenario: "codex-failed-mid-command",
        client: {
          onTurnStart: ({ threadId, turnId, controller }) =>
            Effect.gen(function* () {
              yield* controller.emitCommand({
                threadId,
                turnId,
                id: "failed-cmd",
                command: "sleep 30",
                processId: "99",
                status: "inProgress",
              });
              yield* controller.completeTurn({
                threadId,
                turnId,
                status: "failed",
                error: { message: "provider failed mid-command" },
              });
            }),
        },
      });
      const { terminal } = yield* thread.turn("Run.");
      assert.equal(terminal.status, "failed");
      const terminalIndex = harness.events().findIndex((e) => e.type === "turn.terminal");
      const failedCmdIndex = harness
        .events()
        .findIndex(
          (e, idx) =>
            idx < terminalIndex &&
            e.type === "turn_item.updated" &&
            e.turnItem.type === "command_execution" &&
            e.turnItem.status === "failed",
        );
      assert.isAtLeast(failedCmdIndex, 0);
      assert.isFalse(yield* hasPendingBackgroundWork);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  const MCP_APP_RESOURCE = "ui://weather/dashboard";
  const MCP_APP_HTML = "<!doctype html><html><body><p>Weather</p><script>1</script></body></html>";
  const mcpResourceResult = {
    contents: [
      {
        uri: MCP_APP_RESOURCE,
        mimeType: "text/html;profile=mcp-app",
        text: MCP_APP_HTML,
        _meta: { ui: { csp: { connectDomains: ["https://api.weather.test"] } } },
      },
    ],
  };

  it.effect("resumes an unloaded native thread and retries an MCP resource read", () =>
    Effect.gen(function* () {
      let readCalls = 0;
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: "mcp-resource-recovery",
        client: {
          onRequest: (method, params, _ctrl, fallback) => {
            if (method === "mcpServer/resource/read") {
              readCalls += 1;
              if (readCalls === 1) {
                return Effect.fail(
                  codexRpcError(
                    method,
                    -32600,
                    `thread not found: ${(params as { readonly threadId: string }).threadId}`,
                  ),
                );
              }
              return Effect.succeed(mcpResourceResult);
            }
            if (method === "thread/read") {
              return Effect.succeed({
                thread: {
                  id: (params as { readonly threadId: string }).threadId,
                  cwd: "/weather-project",
                },
              });
            }
            return fallback();
          },
        },
      });
      const result = yield* harness.session.mcpApps!.readResource({
        providerThread: thread.currentProviderThread(),
        server: "weather",
        uri: MCP_APP_RESOURCE,
      });
      assert.deepEqual(result, mcpResourceResult);
      const resumeReq = controller.requests().find((r) => r.method === "thread/resume");
      assert.ok(!Predicate.hasProperty(resumeReq?.params, "cwd"));
      assert.ok(!Predicate.hasProperty(resumeReq?.params, "model"));
      const lastConfigRead = controller.requests().findLast((r) => r.method === "config/read");
      assert.deepEqual(lastConfigRead?.params, { cwd: "/weather-project", includeLayers: false });
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("finishes a pending Sound download after turn completion", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const attachmentsDir = yield* fs.makeTempDirectoryScoped();
      const wav = Buffer.from(soundWire.wavHex, "hex");
      const response = Promise.withResolvers<Response>();
      const urls: string[] = [];
      // Recorded Sound response with private fields replaced and the byte count matched to the test WAV.
      const url = soundWire.item.result.content[0]!._meta!["openai/downloadUrl"];
      yield* Effect.gen(function* () {
        const { harness, thread, hasPendingBackgroundWork } = yield* openCodexHarness({
          scenario: "codex-sound",
          attachmentsDir,
          client: {
            onTurnStart: ({ threadId, turnId, controller }) =>
              Effect.gen(function* () {
                yield* controller.emitItem({
                  phase: "completed",
                  threadId,
                  turnId,
                  item: soundWire.item,
                });
                yield* controller.completeTurn({ threadId, turnId, status: "completed" });
              }),
          },
        });
        yield* thread.turn("Make a clip.");
        assert.isTrue(yield* hasPendingBackgroundWork);
        response.resolve(new Response(wav));
        const { message } = yield* harness.awaitEventOf("message.updated");
        const attachment = message.attachments[0]!;
        const path = resolveAttachmentPath({ attachmentsDir, attachment })!;
        assert.deepEqual(Buffer.from(yield* fs.readFile(path)), wav);
        yield* harness.awaitEventOf(
          "turn_item.updated",
          (e) => e.turnItem.type === "dynamic_tool" && e.turnItem.status === "completed",
        );
        assert.isFalse(yield* hasPendingBackgroundWork);
        assert.deepEqual(urls, [url]);
      }).pipe(
        Effect.provideService(FetchHttpClient.Fetch, (input, init) => {
          urls.push(String(input));
          assert.equal(init?.redirect, "manual");
          return response.promise;
        }),
      );
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("reports a pending Sound download interrupted before delivery", () =>
    Effect.gen(function* () {
      const { harness, thread, hasPendingBackgroundWork } = yield* openCodexHarness({
        scenario: "codex-sound-interrupted",
        client: {
          onTurnStart: ({ threadId, turnId, controller }) =>
            Effect.gen(function* () {
              yield* controller.emitItem({
                phase: "completed",
                threadId,
                turnId,
                item: soundWire.item,
              });
              yield* controller.completeTurn({ threadId, turnId, status: "interrupted" });
            }),
        },
      });
      const { terminal } = yield* thread.turn("Recover my clip.");
      assert.equal(terminal.status, "interrupted");
      const item = harness.turnItems().findLast((entry) => entry.type === "dynamic_tool");
      assert.equal(item?.status, "failed");
      assert.deepEqual(item?.output, {
        error: "The turn ended before T3 Code could deliver the audio.",
      });
      assert.isEmpty(harness.eventsOf("message.updated"));
      assert.isFalse(yield* hasPendingBackgroundWork);
    }).pipe(
      Effect.provideService(FetchHttpClient.Fetch, () => Promise.withResolvers<Response>().promise),
      Effect.scoped,
      Effect.provide(layerAdapterTest),
    ),
  );

  it.effect("shows Sound errors and failed WAV downloads without exposing resource metadata", () =>
    Effect.gen(function* () {
      const { harness, thread } = yield* openCodexHarness({
        scenario: "codex-sound-errors",
        client: {
          onTurnStart: ({ threadId, turnId, controller }) =>
            Effect.gen(function* () {
              const emit = (id: string, content: unknown[]) =>
                controller.emitItem({
                  phase: "completed",
                  threadId,
                  turnId,
                  item: {
                    ...soundWire.item,
                    tool: "sound.generate_audio",
                    id,
                    result: { content },
                  },
                });
              const link = soundWire.item.result.content[0]!;
              yield* emit("quota", [
                { type: "text", text: "Quota exceeded", isError: true, _meta: link._meta },
              ]);
              yield* emit("invalid-host", [
                {
                  ...link,
                  _meta: {
                    "openai/downloadUrl": "https://sdmnttest.oaiusercontent.com.example.org/clip",
                  },
                },
              ]);
              yield* emit("expired", [link]);
              yield* controller.completeTurn({ threadId, turnId, status: "completed" });
            }),
        },
      });
      yield* thread.turn("Recover my clip.");
      yield* harness.awaitEventOf(
        "turn_item.updated",
        ({ turnItem }) =>
          turnItem.nativeItemRef?.nativeId === "expired" && turnItem.status === "failed",
      );
      const failures = harness
        .turnItems()
        .flatMap((item) =>
          item.type === "dynamic_tool" && item.status === "failed" ? [item.output] : [],
        );
      const notice = { error: "T3 Code could not save the generated audio." };
      assert.deepEqual(failures, [[{ type: "text", text: "Quota exceeded" }], notice, notice]);
      assert.isEmpty(harness.eventsOf("message.updated"));
    }).pipe(
      Effect.provideService(FetchHttpClient.Fetch, (input) => {
        assert.equal(String(input), soundWire.item.result.content[0]!._meta!["openai/downloadUrl"]);
        return Promise.resolve(new Response(null, { status: 403 }));
      }),
      Effect.scoped,
      Effect.provide(layerAdapterTest),
    ),
  );

  it.effect("captures an MCP app's resource and holds the turn open until it lands", () =>
    Effect.gen(function* () {
      const allowCapture = yield* Deferred.make<void>();
      const { harness, thread, serverConfig, hasPendingBackgroundWork } = yield* openCodexHarness({
        scenario: "codex-mcp-app-capture",
        client: {
          onTurnStart: ({ threadId, turnId, controller }) =>
            Effect.gen(function* () {
              const base = {
                type: "mcpToolCall",
                id: "mcp-weather-call",
                server: "weather",
                tool: "get_weather",
                arguments: { city: "Oslo" },
                mcpAppResourceUri: MCP_APP_RESOURCE,
              };
              yield* controller.emitItem({
                phase: "started",
                threadId,
                turnId,
                item: { ...base, status: "inProgress" },
              });
              yield* controller.emitItem({
                phase: "completed",
                threadId,
                turnId,
                item: {
                  ...base,
                  status: "completed",
                  result: {
                    content: [{ type: "text", text: "Sunny" }],
                    structuredContent: { temp: 21 },
                  },
                },
              });
              yield* controller.completeTurn({ threadId, turnId, status: "completed" });
            }),
          onRequest: (method, _params, _ctrl, fallback) =>
            method === "mcpServer/resource/read"
              ? Deferred.await(allowCapture).pipe(Effect.as(mcpResourceResult))
              : fallback(),
        },
      });
      yield* thread.turn("Show the weather in Oslo.");
      assert.isTrue(yield* hasPendingBackgroundWork);
      yield* Deferred.succeed(allowCapture, undefined);
      const completedEvent = yield* harness.awaitEventOf(
        "turn_item.updated",
        (e) => e.turnItem.type === "dynamic_tool" && e.turnItem.status === "completed",
      );
      const completed = harness
        .eventsOf("turn_item.updated")
        .flatMap((e) =>
          e.turnItem.type === "dynamic_tool" && e.turnItem.status === "completed"
            ? [e.turnItem]
            : [],
        );
      assert.lengthOf(completed, 1);
      const output =
        completedEvent.turnItem.type === "dynamic_tool"
          ? (completedEvent.turnItem.output as Record<string, unknown>)
          : {};
      const reference = readMcpAppReference(output[MCP_APP_OUTPUT_KEY]);
      assert.deepEqual(
        { ...reference, attachmentId: undefined },
        {
          attachmentId: undefined,
          server: "weather",
          tool: "get_weather",
          resourceUri: MCP_APP_RESOURCE,
          csp: { connectDomains: ["https://api.weather.test"] },
        },
      );
      const stored = yield* (yield* FileSystem.FileSystem).readFileString(
        resolveAttachmentPathById({
          attachmentsDir: serverConfig.attachmentsDir,
          attachmentId: reference!.attachmentId,
        })!,
      );
      assert.include(stored, "connect-src https://api.weather.test");
      assert.isBelow(stored.indexOf("Content-Security-Policy"), stored.indexOf("<script>"));
      assert.isFalse(yield* hasPendingBackgroundWork);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect(
    "terminalizes leftover nonpersistent dynamic tools while keeping persistent monitors alive",
    () =>
      Effect.gen(function* () {
        const completeMonitor = yield* Deferred.make<void>();
        const { harness, thread, hasPendingBackgroundWork } = yield* openCodexHarness({
          scenario: "codex-orphan-wait",
          client: {
            onTurnStart: ({ threadId, turnId, controller }) =>
              Effect.gen(function* () {
                yield* controller.emitItem({
                  phase: "started",
                  threadId,
                  turnId,
                  item: {
                    type: "mcpToolCall",
                    id: "completed-wait",
                    server: "t3-code",
                    tool: "t3_thread_wait",
                    status: "inProgress",
                    arguments: { threadId: "t-done" },
                  },
                });
                yield* controller.emitItem({
                  phase: "completed",
                  threadId,
                  turnId,
                  item: {
                    type: "mcpToolCall",
                    id: "completed-wait",
                    server: "t3-code",
                    tool: "t3_thread_wait",
                    status: "completed",
                    arguments: { threadId: "t-done" },
                    result: { content: [{ type: "text", text: "idle" }] },
                  },
                });
                yield* controller.emitItem({
                  phase: "started",
                  threadId,
                  turnId,
                  item: {
                    type: "mcpToolCall",
                    id: "orphan-wait",
                    server: "t3-code",
                    tool: "t3_thread_wait",
                    status: "inProgress",
                    arguments: { threadId: "t-orphan" },
                  },
                });
                yield* controller.emitItem({
                  phase: "started",
                  threadId,
                  turnId,
                  item: {
                    type: "dynamicToolCall",
                    id: "persistent-monitor",
                    namespace: "grok",
                    tool: "monitor",
                    status: "inProgress",
                    arguments: { persistent: true, command: "tail -f" },
                  },
                });
                yield* controller.completeTurn({ threadId, turnId, status: "completed" });
                yield* controller.schedule(
                  Deferred.await(completeMonitor).pipe(
                    Effect.andThen(
                      controller.emitItem({
                        phase: "completed",
                        threadId,
                        turnId,
                        item: {
                          type: "dynamicToolCall",
                          id: "persistent-monitor",
                          namespace: "grok",
                          tool: "monitor",
                          status: "completed",
                          arguments: { persistent: true, command: "tail -f" },
                          result: { content: [{ type: "text", text: "stopped" }] },
                        },
                      }),
                    ),
                  ),
                );
              }),
          },
        });
        yield* thread.turn("Wait.");
        const statusesFor = (nativeId: string) =>
          harness
            .eventsOf("turn_item.updated")
            .flatMap((event) =>
              event.turnItem.type === "dynamic_tool" &&
              event.turnItem.nativeItemRef?.nativeId === nativeId
                ? [event.turnItem.status]
                : [],
            );
        assert.deepEqual(statusesFor("completed-wait"), ["running", "completed"]);
        assert.deepEqual(statusesFor("orphan-wait"), ["running", "cancelled"]);
        assert.deepEqual(statusesFor("persistent-monitor"), ["running"]);
        assert.isTrue(yield* hasPendingBackgroundWork);

        yield* Deferred.succeed(completeMonitor, undefined);
        yield* harness.awaitEventOf(
          "turn_item.updated",
          (e) =>
            e.turnItem.type === "dynamic_tool" &&
            e.turnItem.nativeItemRef?.nativeId === "persistent-monitor" &&
            e.turnItem.status === "completed",
        );
        assert.isFalse(yield* hasPendingBackgroundWork);
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );
});

describe("CodexAdapter subagents, rollback, fork & unconfirmed Stop", () => {
  const childThreadId = "native-child-thread";

  it.effect(
    "wakes the parent when a native child finishes after the parent's turn, but not during a second root turn",
    () =>
      Effect.gen(function* () {
        const finishChild = yield* Deferred.make<void>();
        const workers = yield* Ref.make<ReadonlyArray<string>>([childThreadId]);
        const { harness, thread, continuationRequests, continuationSignal } =
          yield* openCodexHarness({
            scenario: "codex-late-child-wake",
            windowsShellThreads: Ref.get(workers),
            client: {
              onTurnStart: ({ threadId, turnId, controller }) =>
                Effect.gen(function* () {
                  yield* controller.emitSubagentStarted({
                    parentThreadId: threadId,
                    parentTurnId: turnId,
                    childThreadId,
                    childTurnId: "child-turn-1",
                  });
                  yield* controller.completeTurn({ threadId, turnId, status: "completed" });
                  yield* controller.schedule(
                    Deferred.await(finishChild).pipe(
                      Effect.andThen(
                        controller.emitAgentText({
                          threadId: childThreadId,
                          turnId: "child-turn-1",
                          text: "NATIVE_CHILD_DONE",
                        }),
                      ),
                      Effect.andThen(
                        controller.completeTurn({
                          threadId: childThreadId,
                          turnId: "child-turn-1",
                          status: "completed",
                        }),
                      ),
                    ),
                  );
                }),
            },
          });
        yield* thread.turn("Spawn child.");
        assert.isEmpty(continuationRequests);
        yield* Deferred.succeed(finishChild, undefined);
        yield* Queue.take(continuationSignal);
        assert.equal(harness.subagents().at(-1)?.result, "NATIVE_CHILD_DONE");
        assert.include(continuationRequests[0]?.detail, "NATIVE_CHILD_DONE");
        assert.equal(continuationRequests[0]?.delivery, "message_text");
        const pending = harness.session.hasPendingBackgroundWork!;
        assert.isTrue(yield* pending);
        yield* Ref.set(workers, []);
        assert.isFalse(yield* pending);
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect(
    "leaves a late child's result to the root's next turn when one is already running",
    () =>
      Effect.gen(function* () {
        let rootTurns = 0;
        const { harness, thread, continuationRequests } = yield* openCodexHarness({
          scenario: "codex-late-child-during-root2",
          client: {
            onTurnStart: ({ threadId, turnId, controller }) =>
              Effect.gen(function* () {
                rootTurns += 1;
                if (rootTurns === 1) {
                  yield* controller.emitSubagentStarted({
                    parentThreadId: threadId,
                    parentTurnId: turnId,
                    childThreadId,
                    childTurnId: "child-turn-1",
                  });
                  yield* controller.completeTurn({ threadId, turnId, status: "completed" });
                } else {
                  yield* controller.emitAgentText({
                    threadId: childThreadId,
                    turnId: "child-turn-1",
                    text: "CHILD_DURING_SECOND_TURN",
                  });
                  yield* controller.completeTurn({
                    threadId: childThreadId,
                    turnId: "child-turn-1",
                    status: "completed",
                  });
                  yield* controller.completeTurn({ threadId, turnId, status: "completed" });
                }
              }),
          },
        });
        yield* thread.turn("First.");
        yield* thread.turn("Second.");
        assert.equal(harness.subagents().at(-1)?.result, "CHILD_DURING_SECOND_TURN");
        assert.isEmpty(continuationRequests);
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each(["completed", "failed"] as const)(
    "handles a late native child after capacity retry (%s)",
    (parentStatus) =>
      Effect.gen(function* () {
        let attempts = 0;
        const finishChild = yield* Deferred.make<void>();
        const { harness, thread, continuationRequests, continuationSignal } =
          yield* openCodexHarness({
            scenario: `capacity-late-child-${parentStatus}`,
            client: {
              onTurnStart: ({ threadId, turnId, controller }) =>
                Effect.gen(function* () {
                  if (attempts++ === 0) {
                    yield* controller.emitSubagentStarted({
                      parentThreadId: threadId,
                      parentTurnId: turnId,
                      childThreadId,
                      childTurnId: "child-turn-1",
                    });
                    yield* controller.completeTurn({
                      threadId,
                      turnId,
                      status: "failed",
                      error: {
                        message: "Selected model is at capacity.",
                        codexErrorInfo: "serverOverloaded",
                      },
                    });
                    return;
                  }
                  yield* controller.completeTurn({
                    threadId,
                    turnId,
                    status: parentStatus,
                    error:
                      parentStatus === "failed"
                        ? { message: "Recovery failed.", codexErrorInfo: "internalServerError" }
                        : null,
                  });
                  yield* controller.schedule(
                    Deferred.await(finishChild).pipe(
                      Effect.andThen(
                        controller.emitAgentText({
                          threadId: childThreadId,
                          turnId: "child-turn-1",
                          text: "CAPACITY_CHILD_DONE",
                        }),
                      ),
                      Effect.andThen(
                        controller.completeTurn({
                          threadId: childThreadId,
                          turnId: "child-turn-1",
                          status: "completed",
                        }),
                      ),
                    ),
                  );
                }),
            },
          });
        const turn = yield* thread.startTurn("Spawn.");
        yield* harness.awaitEventOf(
          "turn_item.updated",
          (e) => e.turnItem.type === "error" && e.turnItem.status === "running",
        );
        yield* TestClock.adjust("2 seconds");
        const terminal = yield* turn.awaitTerminal();
        if (terminal.status === "failed") assert.isTrue(terminal.childTurnsContinue);
        yield* Deferred.succeed(finishChild, undefined);
        yield* harness.awaitEventOf("subagent.updated", (e) => e.subagent.status === "completed");
        if (parentStatus === "completed") {
          yield* Queue.take(continuationSignal);
          assert.include(continuationRequests[0]?.detail, "CAPACITY_CHILD_DONE");
        } else {
          assert.isEmpty(continuationRequests);
        }
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each(["activity", "spawn", "activity then spawn"] as const)(
    "creates a child from %s without inheriting the parent's effort",
    (source) =>
      Effect.gen(function* () {
        const { harness, thread } = yield* openCodexHarness({
          scenario: `child-effort-${source}`,
          client: {
            onTurnStart: ({ threadId, turnId, controller }) =>
              Effect.gen(function* () {
                if (source !== "spawn") {
                  yield* controller.emitSubagentStarted({
                    parentThreadId: threadId,
                    parentTurnId: turnId,
                    childThreadId,
                  });
                }
                if (source !== "activity") {
                  yield* controller.emitItem({
                    phase: "completed",
                    threadId,
                    turnId,
                    item: {
                      type: "collabAgentToolCall",
                      id: `subagent-${childThreadId}`,
                      tool: "spawnAgent",
                      status: "completed",
                      senderThreadId: threadId,
                      receiverThreadIds: [childThreadId],
                      model: "gpt-5.4",
                      reasoningEffort: "high",
                      agentsStates: {
                        [childThreadId]: { status: "completed", message: "finished" },
                      },
                    },
                  });
                }
                yield* controller.completeTurn({ threadId, turnId, status: "completed" });
              }),
          },
        });
        yield* thread.turn("Spawn.", {
          modelSelection: {
            ...CODEX_TEST_MODEL_SELECTION,
            options: [{ id: "reasoningEffort", value: "low" }],
          },
        });
        const created = harness.eventsOf("app_thread.created");
        assert.lengthOf(created, 1);
        assert.equal(
          created[0]?.appThread.modelSelection.options?.find((o) => o.id === "reasoningEffort")
            ?.value,
          source === "spawn" ? "high" : undefined,
        );
        if (source !== "activity") {
          const completed = harness.subagents().find((s) => s.status === "completed");
          assert.equal(
            completed?.modelSelection?.options?.find((o) => o.id === "reasoningEffort")?.value,
            "high",
          );
        }
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect(
    "preserves a subagent result across a trailing empty final, resume, and does not register root as child",
    () =>
      Effect.gen(function* () {
        const resumeChild = yield* Deferred.make<void>();
        const {
          harness,
          thread,
          hasPendingBackgroundWork,
          continuationRequests,
          continuationSignal,
        } = yield* openCodexHarness({
          scenario: "codex-resume-subagent",
          client: {
            onTurnStart: ({ threadId, turnId, controller }) =>
              Effect.gen(function* () {
                yield* controller.emitSubagentStarted({
                  parentThreadId: threadId,
                  parentTurnId: turnId,
                  childThreadId,
                  childTurnId: "child-turn-1",
                });
                // Child messaging root must never register root as a child thread.
                yield* controller.emitItem({
                  phase: "completed",
                  threadId: childThreadId,
                  turnId: "child-turn-1",
                  item: {
                    type: "subAgentActivity",
                    id: "child-messages-root",
                    kind: "interacted",
                    agentThreadId: threadId,
                    agentPath: "/root",
                  },
                });
                yield* controller.emitAgentText({
                  threadId: childThreadId,
                  turnId: "child-turn-1",
                  text: "CODEX_FIRST_DONE",
                });
                yield* controller.emitItem({
                  phase: "completed",
                  threadId: childThreadId,
                  turnId: "child-turn-1",
                  item: { type: "agentMessage", id: "empty-final", text: "", memoryCitation: null },
                });
                yield* controller.completeTurn({
                  threadId: childThreadId,
                  turnId: "child-turn-1",
                  status: "completed",
                });
                yield* controller.completeTurn({ threadId, turnId, status: "completed" });
                yield* controller.schedule(
                  Deferred.await(resumeChild).pipe(
                    Effect.andThen(
                      controller.emitTurnStarted({
                        threadId: childThreadId,
                        turnId: "child-turn-2",
                        startedAt: 1_782_622_470,
                      }),
                    ),
                    Effect.andThen(
                      controller.emitAgentText({
                        threadId: childThreadId,
                        turnId: "child-turn-2",
                        text: "CODEX_RESUME_DONE",
                      }),
                    ),
                    Effect.andThen(
                      controller.completeTurn({
                        threadId: childThreadId,
                        turnId: "child-turn-2",
                        status: "completed",
                      }),
                    ),
                  ),
                );
              }),
          },
        });
        yield* thread.turn("Spawn and nudge.");
        assert.lengthOf(harness.eventsOf("app_thread.created"), 1);
        assert.equal(harness.subagents().at(-1)?.result, "CODEX_FIRST_DONE");
        assert.isFalse(yield* hasPendingBackgroundWork);

        yield* Deferred.succeed(resumeChild, undefined);
        yield* Queue.take(continuationSignal);
        assert.equal(harness.subagents().at(-1)?.result, "CODEX_RESUME_DONE");
        assert.isFalse(yield* hasPendingBackgroundWork);
        assert.lengthOf(continuationRequests, 1);
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("keeps tracking an existing child resumed on a fresh adapter session", () =>
    Effect.gen(function* () {
      const scenario = "codex-existing-child-after-restart";
      const earlier = yield* openCodexHarness({
        scenario,
        client: {
          onTurnStart: ({ threadId, turnId, controller }) =>
            Effect.gen(function* () {
              yield* controller.emitSubagentStarted({
                parentThreadId: threadId,
                parentTurnId: turnId,
                childThreadId,
                childTurnId: "child-turn-1",
              });
              yield* controller.emitAgentText({
                threadId: childThreadId,
                turnId: "child-turn-1",
                text: "CODEX_FIRST_DONE",
              });
              yield* controller.completeTurn({
                threadId: childThreadId,
                turnId: "child-turn-1",
                status: "completed",
              });
              yield* controller.completeTurn({ threadId, turnId, status: "completed" });
            }),
        },
      });
      yield* earlier.thread.turn("Spawn.");
      const childAppThreadId = earlier.harness.subagents().at(-1)?.childThreadId;
      const childTurn1 = earlier.harness
        .providerTurns()
        .find((t) => t.providerThreadId !== earlier.thread.currentProviderThread().id);
      assert.equal(childTurn1?.ordinal, 1);

      const restarted = yield* openCodexHarness({
        scenario,
        client: {
          onTurnStart: ({ threadId, turnId, controller }) =>
            Effect.gen(function* () {
              yield* controller.emitItem({
                phase: "completed",
                threadId,
                turnId,
                item: {
                  type: "subAgentActivity",
                  id: "followup-after-restart",
                  kind: "interacted",
                  agentThreadId: childThreadId,
                  agentPath: "/root/worker",
                },
              });
              yield* controller.emitTurnStarted({
                threadId: childThreadId,
                turnId: "child-turn-2",
              });
              yield* controller.emitAgentText({
                threadId: childThreadId,
                turnId: "child-turn-2",
                text: "CODEX_AFTER_RESTART",
              });
              yield* controller.completeTurn({
                threadId: childThreadId,
                turnId: "child-turn-2",
                status: "completed",
              });
              yield* controller.completeTurn({ threadId, turnId, status: "completed" });
            }),
        },
      });
      const now = yield* DateTime.now;
      yield* restarted.harness.session.startTurn({
        appThread: restarted.thread.appThread,
        threadId: restarted.thread.threadId,
        runId: RunId.make("run-after-restart"),
        runOrdinal: 1,
        providerTurnOrdinal: 1,
        attemptId: RunAttemptId.make("attempt-after-restart"),
        rootNodeId: NodeId.make("node-after-restart"),
        providerThread: restarted.thread.currentProviderThread(),
        message: AdapterHarness.turnMessage("Nudge."),
        modelSelection: CODEX_TEST_MODEL_SELECTION,
        runtimePolicy: CODEX_TEST_RUNTIME_POLICY,
        readLatestProviderTurnOrdinal: (query) =>
          Effect.succeed(
            query.threadId === childAppThreadId &&
              query.providerThreadId === childTurn1?.providerThreadId
              ? 1
              : 0,
          ),
      });
      void now;
      yield* restarted.harness.awaitEventOf("turn.terminal");
      assert.isTrue(
        restarted.harness
          .eventsOf("message.updated")
          .some(
            (e) =>
              e.message.threadId === childAppThreadId && e.message.text === "CODEX_AFTER_RESTART",
          ),
      );
      assert.isTrue(
        restarted.harness
          .eventsOf("app_thread.created")
          .some((e) => e.appThread.id === childAppThreadId && e.createOnly === true),
      );
      assert.isTrue(
        restarted.harness
          .eventsOf("provider_turn.updated")
          .some((e) => e.threadId === childAppThreadId && e.providerTurn.ordinal === 2),
      );
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("does not leave a finished child running when a fresh session only messages it", () =>
    Effect.gen(function* () {
      const { harness, thread } = yield* openCodexHarness({
        scenario: "codex-message-finished-child-after-restart",
        client: {
          onTurnStart: ({ threadId, turnId, controller }) =>
            Effect.gen(function* () {
              for (const phase of ["started", "completed"] as const) {
                yield* controller.emitItem({
                  phase,
                  threadId,
                  turnId,
                  item: {
                    type: "subAgentActivity",
                    id: "message-after-restart",
                    kind: "interacted",
                    agentThreadId: childThreadId,
                    agentPath: "/root/worker",
                  },
                });
              }
              yield* controller.completeTurn({ threadId, turnId, status: "completed" });
            }),
        },
      });
      yield* thread.turn("Message the finished worker.");
      assert.notEqual(harness.subagents().at(-1)?.status, "running");
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("interrupts a messaged child that wakes after Stop without recording it", () =>
    Effect.gen(function* () {
      const interruptedTurn = yield* Deferred.make<string>();
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: "codex-messaged-child-wakes-after-stop",
        client: {
          onTurnInterrupt: ({ turnId }) => Deferred.succeed(interruptedTurn, turnId),
          onTurnStart: ({ threadId, turnId, controller }) =>
            Effect.gen(function* () {
              yield* controller.emitItem({
                phase: "started",
                threadId,
                turnId,
                item: {
                  type: "subAgentActivity",
                  id: "message-before-stop",
                  kind: "interacted",
                  agentThreadId: childThreadId,
                  agentPath: "/root/worker",
                },
              });
              yield* controller.completeTurn({ threadId, turnId, status: "interrupted" });
            }),
        },
      });
      yield* thread.turn("Message the finished worker.");
      yield* controller.emitTurnStarted({ threadId: childThreadId, turnId: "late-child-turn" });
      assert.equal(yield* Deferred.await(interruptedTurn), "late-child-turn");
      assert.lengthOf(harness.subagents(), 0);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each([
    { mode: "shutdown" as const, expectedStatus: "cancelled" as const },
    { mode: "stale-running" as const, expectedStatus: "completed" as const },
    { mode: "duplicate-completed" as const, expectedStatus: "completed" as const },
  ])("normalizes subagent $mode without losing its lifecycle", ({ mode, expectedStatus }) =>
    Effect.gen(function* () {
      const { harness, thread } = yield* openCodexHarness({
        scenario: `subagent-norm-${mode}`,
        client: {
          onTurnStart: ({ threadId, turnId, controller }) =>
            Effect.gen(function* () {
              yield* controller.emitSubagentStarted({
                parentThreadId: threadId,
                parentTurnId: turnId,
                childThreadId,
              });
              const emitState = (status: string, id: string) =>
                controller.emitItem({
                  phase: "completed",
                  threadId,
                  turnId,
                  item: {
                    type: "collabAgentToolCall",
                    id,
                    tool: "listAgents",
                    status: "completed",
                    senderThreadId: threadId,
                    receiverThreadIds: [childThreadId],
                    agentsStates: { [childThreadId]: { status, message: null } },
                  },
                });
              if (mode === "shutdown") {
                yield* emitState("shutdown", "status-update");
              } else {
                yield* emitState("completed", "child-completed");
                yield* emitState(mode === "stale-running" ? "running" : "completed", "trailing");
              }
              yield* controller.completeTurn({ threadId, turnId, status: "completed" });
            }),
        },
      });
      yield* thread.turn("Check.");
      const latest = harness.subagents().at(-1)!;
      assert.equal(latest.status, expectedStatus);
      if (mode === "duplicate-completed") {
        const first = harness.subagents().find((s) => s.status === "completed")!;
        assert.equal(
          DateTime.toEpochMillis(latest.completedAt!),
          DateTime.toEpochMillis(first.completedAt!),
        );
      }
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect(
    "rolling back a thread interrupts a native subagent still running after its parent turn",
    () =>
      Effect.gen(function* () {
        const { harness, thread, controller } = yield* openCodexHarness({
          scenario: "codex-rollback-running-subagent",
          client: {
            onTurnStart: ({ threadId, turnId, controller }) =>
              Effect.gen(function* () {
                yield* controller.emitSubagentStarted({
                  parentThreadId: threadId,
                  parentTurnId: turnId,
                  childThreadId,
                  childTurnId: "child-turn-running",
                });
                yield* controller.completeTurn({ threadId, turnId, status: "completed" });
              }),
            onRequest: (method, _params, _ctrl, fallback) =>
              method === "thread/turns/list"
                ? Effect.succeed({
                    data: [
                      { id: "fake-codex-turn-1", items: [], status: "completed", error: null },
                    ],
                    nextCursor: null,
                  })
                : fallback(),
          },
        });
        yield* thread.turn("Spawn.");
        const parentStillWorks = harness.session.hasPendingBackgroundWorkForThread!(
          thread.currentProviderThread(),
        );
        assert.isTrue(yield* parentStillWorks);
        const rootTurn = makeSourceTurn({
          id: "provider-turn-root",
          ordinal: 1,
          nativeId: "fake-codex-turn-1",
          providerThreadId: thread.currentProviderThread().id,
          now: yield* DateTime.now,
        });
        yield* thread.rollback(
          { type: "thread_start", checkpointId: CheckpointId.make("cp-1"), appRunOrdinal: 0 },
          [rootTurn],
        );
        assert.isTrue(
          controller
            .requests()
            .some(
              (r) =>
                r.method === "turn/interrupt" &&
                (r.params as { threadId?: string })?.threadId === childThreadId,
            ),
        );
        const interruptedChild = yield* harness.awaitEventOf(
          "provider_turn.updated",
          (e) =>
            e.providerTurn.nativeTurnRef?.nativeId === "child-turn-running" &&
            e.providerTurn.status === "interrupted",
        );
        assert.equal(interruptedChild.providerTurn.status, "interrupted");
        assert.isFalse(yield* parentStillWorks);
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each(["idle", "working on a later turn"] as const)(
    "Stop ends native subagents that outlived their parent turn while the root is %s",
    (root) =>
      Effect.gen(function* () {
        let rootTurns = 0;
        const { harness, thread, controller, continuationRequests, hasPendingBackgroundWork } =
          yield* openCodexHarness({
            scenario: `codex-stop-settled-parent-${root.replaceAll(" ", "-")}`,
            client: {
              onTurnStart: ({ threadId, turnId, controller }) =>
                Effect.gen(function* () {
                  rootTurns += 1;
                  if (rootTurns > 1) return;
                  yield* controller.emitSubagentStarted({
                    parentThreadId: threadId,
                    parentTurnId: turnId,
                    childThreadId,
                    childTurnId: "worker-turn",
                  });
                  yield* controller.emitCommand({
                    threadId: childThreadId,
                    turnId: "worker-turn",
                    id: "worker-command",
                    command: "sleep 300",
                    processId: "4242",
                    status: "inProgress",
                  });
                  yield* controller.emitSubagentStarted({
                    parentThreadId: threadId,
                    parentTurnId: turnId,
                    childThreadId: "native-lead-thread",
                    childTurnId: "lead-turn",
                    agentPath: "/root/lead",
                  });
                  yield* controller.emitSubagentStarted({
                    parentThreadId: "native-lead-thread",
                    parentTurnId: "lead-turn",
                    childThreadId: "native-nested-thread",
                    childTurnId: "nested-turn",
                    agentPath: "/root/lead/nested",
                  });
                  yield* controller.completeTurn({
                    threadId: "native-lead-thread",
                    turnId: "lead-turn",
                  });
                  yield* controller.completeTurn({ threadId, turnId });
                }),
              onTurnInterrupt: ({ threadId, turnId, controller }) =>
                controller.completeTurn({
                  threadId,
                  turnId,
                  // A child that fails while being stopped must not wake the parent either.
                  status: turnId === "worker-turn" ? "failed" : "interrupted",
                }),
            },
          });
        const { terminal } = yield* thread.turn("Spawn.");
        assert.isTrue(yield* hasPendingBackgroundWork);
        let providerTurnId = terminal.providerTurnId;
        if (root !== "idle") {
          const later = yield* thread.startTurn("Keep going.");
          yield* later.awaitStarted();
          providerTurnId = yield* deriveCodexTurnId("fake-codex-turn-2");
        }

        yield* harness.session.interruptTurn({
          providerThread: thread.currentProviderThread(),
          providerTurnId,
          requestRuntimeRestart: true,
        });

        const requested = (method: string, key: string) =>
          controller
            .requests()
            .filter((request) => request.method === method)
            .map((request) => (request.params as Record<string, unknown>)[key]);
        assert.sameMembers(requested("turn/interrupt", "turnId"), [
          "worker-turn",
          "nested-turn",
          ...(root === "idle" ? [] : ["fake-codex-turn-2"]),
        ]);
        assert.deepEqual(requested("thread/backgroundTerminals/terminate", "processId"), ["4242"]);
        assert.isFalse(yield* hasPendingBackgroundWork);
        assert.isEmpty(continuationRequests);
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("keeps an outliving subagent open until Codex confirms Stop", () =>
    Effect.gen(function* () {
      const { harness, thread, controller, continuationRequests, hasPendingBackgroundWork } =
        yield* openCodexHarness({
          scenario: "codex-stop-settled-parent-unconfirmed",
          client: {
            onTurnStart: ({ threadId, turnId, controller }) =>
              Effect.gen(function* () {
                yield* controller.emitSubagentStarted({
                  parentThreadId: threadId,
                  parentTurnId: turnId,
                  childThreadId,
                  childTurnId: "worker-turn",
                });
                yield* controller.completeTurn({ threadId, turnId });
              }),
          },
        });
      const { terminal } = yield* thread.turn("Spawn.");
      const stopping = yield* harness.session
        .interruptTurn({
          providerThread: thread.currentProviderThread(),
          providerTurnId: terminal.providerTurnId,
          requestRuntimeRestart: true,
        })
        .pipe(Effect.result, Effect.forkScoped);
      yield* TestClock.adjust("10 seconds");
      const stopped = yield* Fiber.join(stopping);
      assert.equal(
        stopped._tag === "Failure" ? stopped.failure._tag : "confirmed",
        "ProviderAdapterInterruptTimeoutError",
      );
      assert.equal(harness.subagents().at(-1)?.status, "running");

      yield* controller.completeTurn({ threadId: childThreadId, turnId: "worker-turn" });
      yield* harness.awaitEventOf(
        "subagent.updated",
        (event) => event.subagent.status === "interrupted",
      );
      assert.isFalse(yield* hasPendingBackgroundWork);
      assert.isEmpty(continuationRequests);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("unarchives an unloaded Codex thread before rolling it back or forking it", () =>
    Effect.gen(function* () {
      let resumeAttempts = 0;
      let forkAttempts = 0;
      const { thread, controller } = yield* openCodexHarness({
        scenario: "codex-archived-rollback-and-fork",
        client: {
          onRequest: (method, params, _ctrl, fallback) => {
            const id =
              (params as { readonly threadId?: string })?.threadId ?? "fake-codex-thread-1";
            if (method === "thread/read") {
              return Effect.succeed({
                thread: {
                  id,
                  historyMode: "paginated",
                  status: { type: "notLoaded" },
                  cwd: "/archived-project",
                },
              });
            }
            if (method === "thread/resume" && resumeAttempts++ === 0) {
              return Effect.fail(codexRpcError(method, -32600, `session ${id} is archived`));
            }
            if (method === "thread/fork" && forkAttempts++ === 0) {
              return Effect.fail(codexRpcError(method, -32600, `session ${id} is archived`));
            }
            if (method === "thread/turns/list") {
              return Effect.succeed({
                data: [
                  { id: "native-turn-second", items: [], status: "completed", error: null },
                  { id: "native-turn-first", items: [], status: "completed", error: null },
                ],
                nextCursor: null,
              });
            }
            return fallback();
          },
        },
      });
      const now = yield* DateTime.now;
      const firstTurn = makeSourceTurn({
        id: "provider-turn-first",
        ordinal: 1,
        nativeId: "native-turn-first",
        providerThreadId: thread.currentProviderThread().id,
        now,
      });
      const secondTurn = makeSourceTurn({
        id: "provider-turn-second",
        ordinal: 2,
        nativeId: "native-turn-second",
        providerThreadId: thread.currentProviderThread().id,
        now,
      });
      const snapshot = yield* thread.rollback(
        {
          type: "provider_turn",
          checkpointId: CheckpointId.make("cp-archived"),
          appRunOrdinal: 1,
          providerTurn: firstTurn,
        },
        [firstTurn, secondTurn],
      );
      assert.deepEqual(snapshot.providerThread.nativeConversationHeadRef, firstTurn.nativeTurnRef);
      const lastConfigRead = controller.requests().findLast((r) => r.method === "config/read");
      assert.deepEqual(lastConfigRead?.params, { cwd: "/archived-project", includeLayers: false });

      const forked = yield* thread.fork({
        sourceProviderTurns: [firstTurn],
        providerTurnId: firstTurn.id,
        targetThreadId: ThreadId.make("thread-archived-fork-target"),
      });
      assert.equal(forked.forkedFrom?.providerTurnId, firstTurn.id);
      assert.equal(controller.requests().filter((r) => r.method === "thread/unarchive").length, 2);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each([
    {
      name: "to thread start keeps imported history",
      initialNativeTurns: ["imported-turn", "first-t3-turn"],
      target: "thread_start" as const,
      turns: [{ id: "first-t3", ordinal: 1, nativeId: "first-t3-turn" }],
      expected: ["imported-turn"],
    },
    {
      name: "to a control turn reverts later recorded turns",
      initialNativeTurns: ["kept", "later", "latest"],
      target: "goal-control" as const,
      turns: [
        { id: "latest", ordinal: 4, nativeId: "latest" },
        { id: "kept", ordinal: 1, nativeId: "kept" },
        { id: "goal-control", ordinal: 2, nativeId: null },
        { id: "later", ordinal: 3, nativeId: "later" },
      ],
      expected: ["kept"],
    },
  ])("rewinding Codex twice $name", ({ initialNativeTurns, target, turns, expected }) =>
    Effect.gen(function* () {
      const nativeTurns = [...initialNativeTurns];
      const { thread } = yield* openCodexHarness({
        scenario: `rewind-retry-${target}`,
        client: {
          onRequest: (method, params, _ctrl, fallback) => {
            if (method === "thread/turns/list") {
              return Effect.succeed({
                data: nativeTurns
                  .toReversed()
                  .map((id) => ({ id, items: [], status: "completed", error: null })),
                nextCursor: null,
              });
            }
            if (method === "thread/revert") {
              const beforeTurnId =
                (params as { readonly beforeTurnId?: string }).beforeTurnId ?? "";
              const boundary = nativeTurns.indexOf(beforeTurnId);
              assert.isAtLeast(boundary, 0);
              nativeTurns.splice(boundary);
            }
            return fallback();
          },
        },
      });
      const now = yield* DateTime.now;
      const providerThreadTurns = turns.map((t) =>
        makeSourceTurn({ ...t, providerThreadId: thread.currentProviderThread().id, now }),
      );
      const targetTurn = providerThreadTurns.find((t) => t.id === target);
      const rollbackTarget: ProviderAdapter.ProviderAdapterRollbackTarget =
        targetTurn === undefined
          ? { type: "thread_start", checkpointId: CheckpointId.make("cp-rewind"), appRunOrdinal: 0 }
          : {
              type: "provider_turn",
              checkpointId: CheckpointId.make("cp-rewind"),
              appRunOrdinal: targetTurn.ordinal,
              providerTurn: { ...targetTurn, ordinal: 4 },
            };
      yield* thread.rollback(rollbackTarget, providerThreadTurns);
      assert.deepEqual(nativeTurns, expected);
      yield* thread.rollback(rollbackTarget, providerThreadTurns);
      assert.deepEqual(nativeTurns, expected);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each(["completed-later", "unloaded", "second-stop-fails"] as const)(
    "keeps a turn open after an unconfirmed Stop until %s",
    (ending) =>
      Effect.gen(function* () {
        let interrupts = 0;
        const { harness, thread, controller, nativeThreadId } = yield* openCodexHarness({
          scenario: `unconfirmed-stop-${ending}`,
          client: {
            onTurnStart: () => Effect.void,
            onRequest: (method, _params, _ctrl, fallback) => {
              if (method === "turn/interrupt") {
                interrupts += 1;
                if (ending === "second-stop-fails" && interrupts === 2) {
                  return Effect.fail(codexRpcError(method, -32603, "internal error"));
                }
                return Effect.succeed({});
              }
              if (method === "thread/unsubscribe") {
                return Effect.succeed({ status: "unsubscribed" });
              }
              return fallback();
            },
          },
        });
        const turn = yield* thread.startTurn("work");
        yield* turn.awaitStarted();
        const stopping = yield* turn.interrupt().pipe(Effect.result, Effect.forkScoped);
        yield* TestClock.adjust("10 seconds");
        const stopped = yield* Fiber.join(stopping);
        assert.equal(
          stopped._tag === "Failure" ? stopped.failure._tag : "confirmed",
          "ProviderAdapterInterruptTimeoutError",
        );
        assert.isEmpty(harness.terminals());

        if (ending === "second-stop-fails") {
          const second = yield* turn.interrupt().pipe(Effect.result);
          assert.equal(second._tag, "Failure");
          assert.isEmpty(harness.terminals());
        }
        if (ending === "unloaded") {
          yield* harness.session.unloadThread!({ providerThread: thread.currentProviderThread() });
        } else {
          yield* controller.completeTurn({
            threadId: nativeThreadId(),
            turnId: "fake-codex-turn-1",
            status: "completed",
          });
        }
        assert.equal((yield* turn.awaitTerminal()).status, "interrupted");
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );
});

describe("CodexAdapter native goals", () => {
  const providerGoals = (harness: AdapterHarness.AdapterHarness) =>
    harness.eventsOf("provider_thread.updated").map((e) => e.providerThread.goal?.status ?? null);

  it.effect("keeps a /goal run open across turns Codex continues on its own", () =>
    Effect.gen(function* () {
      const { harness, thread } = yield* openCodexHarness({
        scenario: "goal-continuation",
        client: {
          onRequest: (method, params, _ctrl, fallback) => {
            if (method === "thread/goal/set") {
              const p = params as { readonly threadId: string; readonly status?: string };
              return Effect.succeed({ goal: codexGoal(p.threadId, p.status ?? "active") });
            }
            return fallback();
          },
          onTurnStart: ({ threadId, turnId, controller }) =>
            Effect.gen(function* () {
              yield* controller.emitGoalUpdated({ threadId, turnId, status: "active" });
              yield* controller.completeTurn({ threadId, turnId, status: "completed" });
              yield* controller.emitTurnStarted({ threadId, turnId: "goal-turn-2" });
              yield* controller.emitGoalUpdated({
                threadId,
                turnId: "goal-turn-2",
                status: "complete",
                tokensUsed: 1200,
              });
              yield* controller.completeTurn({
                threadId,
                turnId: "goal-turn-2",
                status: "completed",
              });
            }),
        },
      });
      const { terminal } = yield* thread.turn(`/goal ${objective}`);
      assert.equal(terminal.status, "completed");
      assert.equal(terminal.providerTurnId, yield* deriveCodexTurnId("goal-turn-2"));
      assert.lengthOf(
        harness
          .eventsOf("provider_turn.updated")
          .filter((e) => e.providerTurn.status === "running"),
        2,
      );
      assert.notInclude(providerGoals(harness), "paused");
      assert.equal(providerGoals(harness).at(-1), "complete");
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect(
    "reactivates a blocked goal on /goal resume and skips reactivation if blocked during start",
    () =>
      Effect.gen(function* () {
        const { thread, controller } = yield* openCodexHarness({
          scenario: "goal-resume-blocked",
          client: {
            onRequest: (method, params, _ctrl, fallback) => {
              if (method === "thread/goal/get") {
                const p = params as { readonly threadId: string };
                return Effect.succeed({ goal: codexGoal(p.threadId, "blocked", 10) });
              }
              if (method === "thread/goal/set") {
                const p = params as { readonly threadId: string; readonly status: string };
                return Effect.succeed({ goal: codexGoal(p.threadId, p.status, 10) });
              }
              return fallback();
            },
          },
        });
        yield* thread.startTurn("/goal resume");
        assert.isTrue(
          controller
            .requests()
            .some(
              (r) =>
                r.method === "thread/goal/set" &&
                (r.params as { readonly status?: string })?.status === "active",
            ),
        );

        // If Codex blocks the goal while the first turn starts, T3 must not overwrite it back to active.
        const blocked = yield* openCodexHarness({
          scenario: "goal-blocked-during-start",
          client: {
            onRequest: (method, params, ctrl, fallback) => {
              if (method === "thread/goal/set") {
                const p = params as { readonly threadId: string; readonly status: string };
                return Effect.succeed({ goal: codexGoal(p.threadId, p.status) });
              }
              if (method === "turn/start") {
                const threadId = (params as { readonly threadId: string }).threadId;
                return ctrl
                  .emitGoalUpdated({ threadId, turnId: "fake-codex-turn-1", status: "blocked" })
                  .pipe(Effect.andThen(fallback()));
              }
              return fallback();
            },
          },
        });
        yield* blocked.thread.startTurn(`/goal ${objective}`);
        assert.isFalse(
          blocked.controller
            .requests()
            .some(
              (r) =>
                r.method === "thread/goal/set" &&
                (r.params as { readonly status?: string })?.status === "active",
            ),
        );
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("pauses an active goal before Stop and routes Stop to the continued goal turn", () =>
    Effect.gen(function* () {
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: "goal-stop-after-continuation",
        client: {
          onRequest: (method, params, _ctrl, fallback) =>
            method === "thread/goal/set"
              ? Effect.succeed({
                  goal: codexGoal(
                    (params as { readonly threadId: string }).threadId,
                    (params as { readonly status: string }).status,
                    11,
                  ),
                })
              : fallback(),
          onTurnStart: ({ threadId, turnId, controller }) =>
            Effect.gen(function* () {
              yield* controller.emitGoalUpdated({
                threadId,
                turnId,
                status: "active",
                tokensUsed: 10,
              });
              yield* controller.completeTurn({ threadId, turnId, status: "completed" });
              yield* controller.emitTurnStarted({ threadId, turnId: "goal-turn-b" });
              yield* controller.emitGoalUpdated({
                threadId,
                turnId: "goal-turn-b",
                status: "active",
                tokensUsed: 11,
              });
            }),
          onTurnInterrupt: ({ threadId, turnId, controller }) =>
            controller.completeTurn({ threadId, turnId, status: "interrupted" }),
        },
      });
      const turn = yield* thread.startTurn("Keep going");
      yield* harness.awaitEventOf(
        "provider_thread.updated",
        (e) => e.providerThread.goal?.tokensUsed === 11,
      );
      yield* turn.interrupt({
        providerTurnId: yield* deriveCodexTurnId("fake-codex-turn-1"),
        requestRuntimeRestart: true,
      });
      assert.equal((yield* turn.awaitTerminal()).status, "interrupted");
      const methods = controller.requests().map((r) => r.method);
      assert.deepEqual(methods.slice(-2), ["thread/goal/set", "turn/interrupt"]);
      const interruptReq = controller.requests().at(-1)?.params as { readonly turnId?: string };
      assert.equal(interruptReq?.turnId, "goal-turn-b");
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("pauses a goal Codex does not continue before its run settles", () =>
    Effect.gen(function* () {
      const { harness, thread } = yield* openCodexHarness({
        scenario: "goal-continuation-expired",
        client: {
          onRequest: (method, params, _ctrl, fallback) =>
            method === "thread/goal/set"
              ? Effect.succeed({
                  goal: codexGoal((params as { readonly threadId: string }).threadId, "paused", 11),
                })
              : fallback(),
          onTurnStart: ({ threadId, turnId, controller }) =>
            Effect.gen(function* () {
              yield* controller.emitGoalUpdated({
                threadId,
                turnId,
                status: "active",
                tokensUsed: 10,
              });
              yield* controller.completeTurn({ threadId, turnId, status: "completed" });
              yield* controller.emitGoalUpdated({ threadId, status: "active", tokensUsed: 11 });
            }),
        },
      });
      const turn = yield* thread.startTurn("Keep going");
      yield* harness.awaitEventOf(
        "provider_thread.updated",
        (e) => e.providerThread.goal?.tokensUsed === 11,
      );
      assert.isEmpty(harness.terminals());
      yield* TestClock.adjust("5 seconds");
      assert.equal((yield* turn.awaitTerminal()).status, "completed");
      assert.deepEqual(providerGoals(harness), ["active", "active", "paused"]);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect(
    "pauses a goal at once while a delegated task will wake the thread and resumes on wake",
    () =>
      Effect.gen(function* () {
        const lookupStarted = yield* Deferred.make<void>();
        const lookupAnswered = yield* Deferred.make<void>();
        let turnNum = 0;
        const { harness, thread } = yield* openCodexHarness({
          scenario: "goal-paused-for-wake",
          client: {
            onRequest: (method, params, ctrl, fallback) => {
              const p = params as { readonly threadId?: string; readonly status?: string };
              if (method === "thread/goal/get") {
                return Effect.succeed({ goal: codexGoal(p.threadId!, "paused", 10) });
              }
              if (method === "thread/goal/set") {
                const goal = codexGoal(p.threadId!, p.status!, 10);
                return (
                  p.status === "active"
                    ? ctrl.schedule(
                        ctrl.emitGoalUpdated({
                          threadId: p.threadId!,
                          status: "active",
                          tokensUsed: 10,
                        }),
                      )
                    : Effect.void
                ).pipe(Effect.as({ goal }));
              }
              return fallback();
            },
            onTurnStart: ({ threadId, turnId, controller }) =>
              Effect.gen(function* () {
                if (turnNum++ === 0) {
                  yield* controller.emitGoalUpdated({
                    threadId,
                    turnId,
                    status: "active",
                    tokensUsed: 10,
                  });
                  yield* controller.completeTurn({ threadId, turnId, status: "completed" });
                  yield* controller.emitTurnStarted({ threadId, turnId: "goal-turn-2" });
                  return;
                }
                yield* controller.completeTurn({ threadId, turnId, status: "completed" });
              }),
            onTurnInterrupt: ({ threadId, turnId, controller }) =>
              controller.completeTurn({ threadId, turnId, status: "interrupted" }),
          },
        });
        yield* (yield* McpProviderSessions.McpProviderSessions).set({
          environmentId: EnvironmentId.make("test"),
          threadId: thread.threadId,
          providerSessionId: "wake-session",
          providerInstanceId: ProviderInstanceId.make("codex"),
          endpoint: "http://127.0.0.1:43123/mcp",
          authorizationHeader: "Bearer test",
          browserToolsAvailable: true,
          hasPendingWake: Deferred.succeed(lookupStarted, undefined).pipe(
            Effect.andThen(Deferred.await(lookupAnswered)),
            Effect.as(true),
          ),
        });
        const turn = yield* thread.startTurn("Delegate and wait");
        yield* Deferred.await(lookupStarted);
        yield* Deferred.succeed(lookupAnswered, undefined);
        assert.equal((yield* turn.awaitTerminal()).status, "completed");
        assert.isTrue(
          harness.eventsOf("provider_thread.updated").at(-1)?.providerThread.goal?.resumeOnWake,
        );
        yield* thread.turn("/goal");
        yield* thread.turn("Child finished");
        yield* harness.awaitEventOf(
          "provider_thread.updated",
          (e) => e.providerThread.goal?.status === "active",
        );
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each([
    { name: "worker wake", resumeOnWake: true, activates: true },
    { name: "operator pause", resumeOnWake: false, activates: false },
  ])(
    "handles a persisted paused goal after adapter restart ($name)",
    ({ resumeOnWake, activates }) =>
      Effect.gen(function* () {
        const { harness, thread } = yield* openCodexHarness({
          scenario: `durable-goal-${resumeOnWake}`,
          client: {
            onRequest: (method, params, ctrl, fallback) => {
              const p = params as { readonly threadId?: string; readonly status?: string };
              if (method === "thread/goal/get") {
                return Effect.succeed({ goal: codexGoal(p.threadId!, "paused", 10) });
              }
              if (method === "thread/goal/set") {
                return ctrl
                  .schedule(
                    ctrl.emitGoalUpdated({
                      threadId: p.threadId!,
                      status: "complete",
                      tokensUsed: 11,
                    }),
                  )
                  .pipe(Effect.as({ goal: codexGoal(p.threadId!, p.status!, 10) }));
              }
              return fallback();
            },
          },
        });
        const providerThread = {
          ...thread.currentProviderThread(),
          goal: {
            objective,
            status: "paused" as const,
            tokensUsed: 10,
            tokenBudget: null,
            timeUsedSeconds: 3,
            ...(resumeOnWake ? { resumeOnWake: true as const } : {}),
          },
        };
        const turnInput = (yield* thread.startTurn("Child finished")).input;
        void turnInput;
        // Start directly with the persisted goal metadata on a fresh thread object.
        yield* harness.session.startTurn({
          ...turnInput,
          runId: RunId.make("run-durable-goal"),
          attemptId: RunAttemptId.make("attempt-durable-goal"),
          rootNodeId: NodeId.make("node-durable-goal"),
          runOrdinal: 2,
          providerTurnOrdinal: 2,
          providerThread,
        });
        yield* harness.awaitEventOf("turn.terminal", (e) => e.runOrdinal === 2);
        if (activates) {
          assert.equal(providerGoals(harness).at(-1), "complete");
        } else {
          assert.notInclude(providerGoals(harness), "active");
        }
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  // regression: #21865 goal turns Codex continues after a server restart ran with no UI
  it.effect("pauses an orphan goal turn Codex starts on a resumed thread", () =>
    Effect.gen(function* () {
      const interrupted = yield* Deferred.make<void>();
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: "goal-turn-after-resume",
        client: {
          onRequest: (method, params, ctrl, fallback) => {
            const p = params as { readonly threadId?: string };
            if (method === "thread/resume") {
              return ctrl
                .schedule(
                  Effect.gen(function* () {
                    yield* ctrl.emitGoalUpdated({
                      threadId: p.threadId!,
                      status: "active",
                      tokensUsed: 10,
                    });
                    yield* ctrl.emitTurnStarted({
                      threadId: p.threadId!,
                      turnId: "orphan-goal-turn",
                    });
                  }),
                )
                .pipe(Effect.as({ thread: { id: p.threadId!, updatedAt: 1_782_622_450 } }));
            }
            if (method === "thread/goal/set") {
              return Effect.succeed({ goal: codexGoal(p.threadId!, "paused", 10) });
            }
            if (method === "turn/interrupt") {
              return Deferred.succeed(interrupted, undefined).pipe(
                Effect.andThen(
                  ctrl.schedule(
                    ctrl.completeTurn({
                      threadId: p.threadId!,
                      turnId: "orphan-goal-turn",
                      status: "interrupted",
                    }),
                  ),
                ),
                Effect.as({}),
              );
            }
            return fallback();
          },
        },
      });
      yield* thread.resume();
      yield* Deferred.await(interrupted);
      assert.deepEqual(
        controller
          .requests()
          .slice(-2)
          .map((r) => r.method),
        ["thread/goal/set", "turn/interrupt"],
      );
      assert.include(providerGoals(harness), "active");
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each([
    {
      name: "continues an active goal on restart",
      goal: "active" as const,
      other: false,
      stopped: false,
    },
    { name: "leaves a paused goal paused", goal: "paused" as const, other: false, stopped: false },
    {
      name: "pauses the goal when another run takes the thread",
      goal: "active" as const,
      other: true,
      stopped: false,
    },
    {
      name: "pauses the goal when the restart run stops first",
      goal: "active" as const,
      other: false,
      stopped: true,
    },
  ])("after a restart, $name", ({ goal, other, stopped }) =>
    Effect.gen(function* () {
      const active = goal === "active";
      const pausesGoal = other || stopped;
      const orphanInterrupted = yield* Deferred.make<void>();
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: `goal-restart-${goal}-${other}-${stopped}`,
        client: {
          onRequest: (method, params, ctrl, fallback) => {
            const p = params as { readonly threadId?: string; readonly turnId?: string };
            if (method === "thread/resume") {
              return ctrl
                .schedule(
                  Effect.gen(function* () {
                    yield* ctrl.emitGoalUpdated({
                      threadId: p.threadId!,
                      status: goal,
                      tokensUsed: 10,
                    });
                    if (active) {
                      yield* ctrl.emitTurnStarted({
                        threadId: p.threadId!,
                        turnId: "codex-goal-turn",
                      });
                    }
                  }),
                )
                .pipe(Effect.as({ thread: { id: p.threadId!, updatedAt: 1_782_622_450 } }));
            }
            if (method === "turn/interrupt") {
              return Deferred.succeed(orphanInterrupted, undefined).pipe(
                Effect.andThen(
                  ctrl.schedule(
                    ctrl.completeTurn({
                      threadId: p.threadId!,
                      turnId: p.turnId ?? "codex-goal-turn",
                      status: "interrupted",
                    }),
                  ),
                ),
                Effect.as({}),
              );
            }
            if (method === "thread/goal/set") {
              return Effect.succeed({ goal: codexGoal(p.threadId!, "paused", 10) });
            }
            return fallback();
          },
          onTurnStart: ({ threadId, turnId, controller }) =>
            Effect.gen(function* () {
              yield* controller.completeTurn({ threadId, turnId, status: "completed" });
              if (active && !pausesGoal) {
                yield* controller.emitTurnStarted({ threadId, turnId: "goal-turn-2" });
                yield* controller.emitGoalUpdated({
                  threadId,
                  turnId: "goal-turn-2",
                  status: "complete",
                  tokensUsed: 1200,
                });
                yield* controller.completeTurn({
                  threadId,
                  turnId: "goal-turn-2",
                  status: "completed",
                });
              }
            }),
        },
      });
      const restartRunId = RunId.make("run-restart-continuation");
      yield* thread.resume({
        runtimePolicy: { runtimeMode: "approval-required" },
        restartContinuationRunId: restartRunId,
      });
      if (active) yield* Deferred.await(orphanInterrupted);

      if (stopped) {
        yield* harness.session.endRestartLoad!({
          providerThread: thread.currentProviderThread(),
          runId: RunId.make("other"),
        });
        assert.isFalse(controller.requests().some((r) => r.method === "thread/goal/set"));
        yield* harness.session.endRestartLoad!({
          providerThread: thread.currentProviderThread(),
          runId: restartRunId,
        });
        yield* harness.awaitEventOf(
          "provider_thread.updated",
          (e) => e.sessionScoped === true && e.providerThread.goal?.status === "paused",
        );
      } else if (other) {
        yield* thread.turn("What is the status?");
      } else {
        yield* thread.turn("Continue where you left off.", {
          runId: restartRunId,
          restartContinuationOfRunId: RunId.make("run-before-restart"),
        });
      }
      assert.equal(
        controller.requests().filter((r) => r.method === "thread/goal/set").length,
        pausesGoal ? 1 : 0,
      );
      const projectedGoal = harness.eventsOf("provider_thread.updated").at(-1)?.providerThread.goal;
      assert.equal(projectedGoal?.status, pausesGoal || !active ? "paused" : "complete");
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each([
    { mode: "read-fails-retries" as const, error: "Internal error" },
    { mode: "goals-disabled" as const, error: "goals feature is disabled" },
    { mode: "pause-fails-retries" as const, error: "Internal error" },
  ])("handles restart-load goal RPC errors ($mode)", ({ mode, error }) =>
    Effect.gen(function* () {
      let goalGets = 0;
      let goalSets = 0;
      const orphanInterrupted = yield* Deferred.make<void>();
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: `goal-restart-err-${mode}`,
        client: {
          onRequest: (method, params, ctrl, fallback) => {
            const p = params as { readonly threadId?: string; readonly turnId?: string };
            if (method === "thread/resume") {
              return (
                mode === "pause-fails-retries"
                  ? ctrl.schedule(
                      Effect.gen(function* () {
                        yield* ctrl.emitGoalUpdated({
                          threadId: p.threadId!,
                          status: "active",
                          tokensUsed: 10,
                        });
                        yield* ctrl.emitTurnStarted({
                          threadId: p.threadId!,
                          turnId: "codex-goal-turn",
                        });
                      }),
                    )
                  : Effect.void
              ).pipe(Effect.as({ thread: { id: p.threadId!, updatedAt: 1_782_622_450 } }));
            }
            if (method === "turn/interrupt") {
              return Deferred.succeed(orphanInterrupted, undefined).pipe(
                Effect.andThen(
                  ctrl.schedule(
                    ctrl.completeTurn({
                      threadId: p.threadId!,
                      turnId: p.turnId ?? "codex-goal-turn",
                      status: "interrupted",
                    }),
                  ),
                ),
                Effect.as({}),
              );
            }
            if (method === "thread/goal/get") {
              goalGets += 1;
              if (mode === "goals-disabled" || (mode === "read-fails-retries" && goalGets === 1)) {
                return Effect.fail(codexRpcError(method, -32600, error));
              }
              return Effect.succeed({ goal: codexGoal(p.threadId!, "active", 10) });
            }
            if (method === "thread/goal/set") {
              goalSets += 1;
              if (mode === "pause-fails-retries" && goalSets === 1) {
                return Effect.fail(codexRpcError(method, -32600, error));
              }
              return Effect.succeed({ goal: codexGoal(p.threadId!, "paused", 10) });
            }
            return fallback();
          },
          onTurnStart: ({ threadId, turnId, controller }) =>
            Effect.gen(function* () {
              yield* controller.completeTurn({ threadId, turnId, status: "completed" });
              if (mode === "read-fails-retries") {
                yield* controller.emitTurnStarted({ threadId, turnId: "goal-turn-2" });
                yield* controller.emitGoalUpdated({
                  threadId,
                  turnId: "goal-turn-2",
                  status: "complete",
                  tokensUsed: 1200,
                });
                yield* controller.completeTurn({
                  threadId,
                  turnId: "goal-turn-2",
                  status: "completed",
                });
              }
            }),
        },
      });
      const restartRunId = RunId.make("run-restart-err");
      yield* thread.resume({
        runtimePolicy: { runtimeMode: "approval-required" },
        restartContinuationRunId: restartRunId,
      });
      if (mode === "read-fails-retries") {
        const failed = yield* thread
          .startTurn("Continue.", {
            runId: restartRunId,
            restartContinuationOfRunId: RunId.make("prev-run"),
          })
          .pipe(Effect.exit);
        assert.isTrue(Exit.isFailure(failed));
        assert.isFalse(controller.requests().some((r) => r.method === "turn/start"));
        const retryRunId = RunId.make("retry-run");
        yield* harness.session.retryRestartLoad!({
          providerThread: thread.currentProviderThread(),
          runId: restartRunId,
          retryRunId,
        });
        yield* thread.turn("Continue.", {
          runId: retryRunId,
          restartContinuationOfRunId: RunId.make("prev-run"),
        });
        assert.equal(providerGoals(harness).at(-1), "complete");
      } else if (mode === "goals-disabled") {
        yield* thread.turn("Continue.", {
          runId: restartRunId,
          restartContinuationOfRunId: RunId.make("prev-run"),
        });
        assert.isUndefined(harness.eventsOf("provider_thread.updated").at(-1)?.providerThread.goal);
      } else {
        yield* Deferred.await(orphanInterrupted);
        yield* harness.session.endRestartLoad!({
          providerThread: thread.currentProviderThread(),
          runId: restartRunId,
        });
        yield* thread.turn("What is the status?");
        assert.equal(goalSets, 2);
        assert.equal(providerGoals(harness).at(-1), "paused");
      }
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect(
    "shows the current goal without clearing or replacing it on /goal edit with extra text",
    () =>
      Effect.gen(function* () {
        const { harness, thread, controller } = yield* openCodexHarness({
          scenario: "goal-edit-with-text",
          client: {
            onRequest: (method, params, _ctrl, fallback) => {
              if (method === "thread/goal/get") {
                const p = params as { readonly threadId: string };
                return Effect.succeed({ goal: codexGoal(p.threadId, "active", 42) });
              }
              if (method === "thread/goal/clear") {
                return Effect.succeed({ cleared: true });
              }
              if (method === "thread/goal/set") {
                const p = params as {
                  readonly threadId: string;
                  readonly objective?: string;
                  readonly status?: string;
                };
                return Effect.succeed({
                  goal: {
                    ...codexGoal(p.threadId, p.status ?? "active", 0),
                    objective: p.objective ?? objective,
                  },
                });
              }
              return fallback();
            },
          },
        });
        const turn = yield* thread.startTurn("/goal edit Add a regression test");
        const methods = controller.requests().map((r) => r.method);
        assert.include(methods, "thread/goal/get");
        assert.notInclude(methods, "thread/goal/clear");
        assert.notInclude(methods, "thread/goal/set");
        assert.notInclude(methods, "turn/start");
        assert.equal((yield* turn.awaitTerminal()).status, "completed");
        assert.equal(
          harness.eventsOf("provider_thread.updated").at(-1)?.providerThread.goal?.objective,
          objective,
        );
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );
});

describe("CodexAdapter file-change approval paths", () => {
  type FileUpdateChange = CodexSchema.V2FileUpdateChange;
  const addA: FileUpdateChange = { path: "/w/a.ts", kind: { type: "add" }, diff: "export {};" };
  const updateB: FileUpdateChange = {
    path: "/w/b.ts",
    kind: { type: "update", move_path: null },
    diff: "@@",
  };
  const renameC: FileUpdateChange = {
    path: "/w/c.ts",
    kind: { type: "update", move_path: "/w/d.ts" },
    diff: "@@",
  };
  const deleteE: FileUpdateChange = { path: "/w/e.ts", kind: { type: "delete" }, diff: "gone" };

  const emitFileChange = (
    ctrl: Parameters<NonNullable<FakeCodexClientOptions["onTurnStart"]>>[0]["controller"],
    phase: "started" | "completed",
    threadId: string,
    turnId: string,
    id: string,
    changes: ReadonlyArray<FileUpdateChange>,
  ) =>
    ctrl.emitItem({
      phase,
      threadId,
      turnId,
      item: {
        type: "fileChange",
        id,
        status: phase === "started" ? "inProgress" : "completed",
        changes,
      },
    });

  const approvalItem = (
    harness: AdapterHarness.AdapterHarness,
    request: OrchestrationV2RuntimeRequest,
  ) =>
    harness
      .turnItems()
      .flatMap((item) =>
        item.type === "approval_request" && item.requestId === request.id ? [item] : [],
      )[0];

  it.effect(
    "answers file-change approval without borrowing another item's paths and matches out-of-order approvals",
    () =>
      Effect.gen(function* () {
        const { harness, thread } = yield* openCodexHarness({
          scenario: "file-approval-paths",
          client: {
            onTurnStart: ({ threadId, turnId, controller }) =>
              Effect.gen(function* () {
                yield* emitFileChange(controller, "started", threadId, turnId, "patch-a", [
                  renameC,
                  deleteE,
                  addA,
                ]);
                yield* emitFileChange(controller, "started", threadId, turnId, "patch-b", [
                  updateB,
                ]);
                // patch-late has not started yet: must not borrow patch-a/patch-b paths.
                yield* controller.sendServerRequest("item/fileChange/requestApproval", {
                  threadId,
                  turnId,
                  itemId: "patch-late",
                  startedAtMs: 2,
                  reason: null,
                  grantRoot: null,
                });
                yield* controller.sendServerRequest("item/fileChange/requestApproval", {
                  threadId,
                  turnId,
                  itemId: "patch-b",
                  startedAtMs: 2,
                  reason: null,
                  grantRoot: null,
                });
                yield* controller.sendServerRequest("item/fileChange/requestApproval", {
                  threadId,
                  turnId,
                  itemId: "patch-a",
                  startedAtMs: 2,
                  reason: null,
                  grantRoot: null,
                });
                yield* emitFileChange(controller, "completed", threadId, turnId, "patch-a", [
                  renameC,
                  deleteE,
                  addA,
                ]);
                yield* controller.completeTurn({ threadId, turnId, status: "completed" });
              }),
          },
        });
        const turn = yield* thread.startTurn("Edit files.");
        const seen: Array<OrchestrationV2RuntimeRequest> = [];
        for (let i = 0; i < 3; i++) {
          const req = yield* turn.awaitRequest((r) => !seen.some((s) => s.id === r.id));
          seen.push(req);
          yield* turn.respond({ requestId: req.id, decision: "accept" });
        }
        yield* turn.awaitTerminal();
        assert.deepEqual(
          seen.map((req) => [req.nativeRequestRef?.nativeId, approvalItem(harness, req)?.prompt]),
          [
            ["patch-late", undefined],
            ["patch-b", "update /w/b.ts"],
            ["patch-a", "add /w/a.ts\nupdate /w/c.ts -> /w/d.ts\ndelete /w/e.ts"],
          ],
        );
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect(
    "keeps every path of a multi-file patch and treats patch-like contents of a lone added file as added lines",
    () =>
      Effect.gen(function* () {
        const patchContents = "--- /dev/null\n+++ b//w/note.patch\n@@ -0,0 +1 @@\n+payload\n";
        const { harness, thread } = yield* openCodexHarness({
          scenario: "file-change-diffs",
          client: {
            onTurnStart: ({ threadId, turnId, controller }) =>
              Effect.gen(function* () {
                yield* emitFileChange(controller, "started", threadId, turnId, "multi", [
                  renameC,
                  deleteE,
                  addA,
                ]);
                yield* emitFileChange(controller, "completed", threadId, turnId, "multi", [
                  renameC,
                  deleteE,
                  addA,
                ]);
                const single: Array<FileUpdateChange> = [
                  { path: "/w/note.patch", kind: { type: "add" }, diff: patchContents },
                ];
                yield* emitFileChange(controller, "started", threadId, turnId, "single", single);
                yield* emitFileChange(controller, "completed", threadId, turnId, "single", single);
                yield* emitFileChange(controller, "started", threadId, turnId, "moved", [renameC]);
                yield* emitFileChange(controller, "completed", threadId, turnId, "moved", [
                  renameC,
                ]);
                yield* controller.completeTurn({ threadId, turnId, status: "completed" });
              }),
          },
        });
        yield* thread.turn("Edit.");
        const fileChanges = harness.turnItems().filter((item) => item.type === "file_change");
        assert.lengthOf(fileChanges, 3);
        assert.equal(
          fileChanges[0]?.type === "file_change" ? fileChanges[0].fileName : undefined,
          "/w/c.ts",
        );
        assert.deepEqual(
          fileChanges[0]?.type === "file_change" ? fileChanges[0].changes : undefined,
          [
            { operation: "update", path: "/w/d.ts", oldPath: "/w/c.ts" },
            { operation: "delete", path: "/w/e.ts" },
            { operation: "add", path: "/w/a.ts" },
          ],
        );
        assert.equal(
          fileChanges[1]?.type === "file_change" ? fileChanges[1].diffStr : undefined,
          [
            'diff --git "a//w/note.patch" "b//w/note.patch"',
            "new file mode 100644",
            "--- /dev/null",
            '+++ "b//w/note.patch"',
            "@@ -0,0 +1,4 @@",
            "+--- /dev/null",
            "++++ b//w/note.patch",
            "+@@ -0,0 +1 @@",
            "++payload",
            "",
          ].join("\n"),
        );
        assert.equal(
          fileChanges[2]?.type === "file_change" ? fileChanges[2].diffStr : undefined,
          [
            'diff --git "a//w/c.ts" "b//w/d.ts"',
            "similarity index 0%",
            "rename from /w/c.ts",
            "rename to /w/d.ts",
            '--- "a//w/c.ts"',
            '+++ "b//w/d.ts"',
            "@@",
            "",
          ].join("\n"),
        );
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect(
    "shows what an approval grants apart from the model's reason and classifies sandbox entry permissions",
    () =>
      Effect.gen(function* () {
        const reason = "Needed to build the project.";
        const permissions = {
          fileSystem: {
            write: ["/w/out"],
            entries: [
              { access: "write", path: { type: "path", path: "/w/out" } },
              { access: "write", path: { type: "special", value: { kind: "root" } } },
              { access: "read", path: { type: "glob_pattern", pattern: "/w/docs/**/*.md" } },
              { access: "write", path: { type: "special", value: { kind: "unknown", path: "" } } },
            ],
          },
          network: { enabled: true },
        } satisfies CodexSchema.PermissionsRequestApprovalParams["permissions"];
        const manyFiles = Array.from({ length: 21 }, (_, index) => ({
          ...addA,
          path: `/w/${String(index).padStart(2, "0")}.ts`,
        }));
        const { harness, thread } = yield* openCodexHarness({
          scenario: "approval-scope-and-entries",
          client: {
            onTurnStart: ({ threadId, turnId, controller }) =>
              Effect.gen(function* () {
                yield* controller.sendServerRequest("item/permissions/requestApproval", {
                  threadId,
                  turnId,
                  itemId: "permissions",
                  cwd: "/w",
                  startedAtMs: 2,
                  reason,
                  permissions,
                });
                yield* controller.sendServerRequest("item/commandExecution/requestApproval", {
                  threadId,
                  turnId,
                  itemId: "command",
                  cwd: "/w/app",
                  startedAtMs: 2,
                  reason,
                  command: "pnpm install",
                  networkApprovalContext: { host: "example.com", protocol: "https" },
                });
                yield* emitFileChange(controller, "started", threadId, turnId, "patch", manyFiles);
                yield* controller.sendServerRequest("item/fileChange/requestApproval", {
                  threadId,
                  turnId,
                  itemId: "patch",
                  startedAtMs: 2,
                  reason,
                  grantRoot: "/w",
                });
                yield* emitFileChange(
                  controller,
                  "completed",
                  threadId,
                  turnId,
                  "patch",
                  manyFiles,
                );
                yield* controller.sendServerRequest("execCommandApproval", {
                  callId: "legacy",
                  conversationId: threadId,
                  command: ["pnpm", "run", "build"],
                  cwd: "/w/app",
                  parsedCmd: [],
                  reason,
                });
                yield* controller.sendServerRequest("item/permissions/requestApproval", {
                  threadId,
                  turnId,
                  itemId: "read-glob",
                  cwd: "/w",
                  startedAtMs: 2,
                  permissions: {
                    fileSystem: {
                      entries: [
                        { access: "read", path: { type: "glob_pattern", pattern: "/w/docs/**" } },
                      ],
                    },
                  },
                });
                yield* controller.completeTurn({ threadId, turnId, status: "completed" });
              }),
          },
        });
        const turn = yield* thread.startTurn("Approve.");
        const seen: Array<OrchestrationV2RuntimeRequest> = [];
        for (let i = 0; i < 5; i++) {
          const req = yield* turn.awaitRequest((r) => !seen.some((s) => s.id === r.id));
          seen.push(req);
          yield* turn.respond({ requestId: req.id, decision: "accept" });
        }
        yield* turn.awaitTerminal();
        assert.deepEqual(
          seen.slice(0, 4).map((pending) => {
            const item = approvalItem(harness, pending);
            return [item?.prompt, item?.reason];
          }),
          [
            [
              "write /w/out\nwrite / (entire filesystem)\nread /w/docs/**/*.md\nwrite unknown path\nnetwork",
              reason,
            ],
            ["pnpm install\ncwd /w/app\nnetwork https example.com", reason],
            [[...manyFiles.map((file) => `add ${file.path}`), "write /w"].join("\n"), reason],
            ["pnpm run build\ncwd /w/app", reason],
          ],
        );
        assert.equal(seen[0]?.kind, "file-change");
        assert.equal(seen[4]?.kind, "file-read");
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );
});
