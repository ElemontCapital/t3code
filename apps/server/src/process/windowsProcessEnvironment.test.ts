// oxlint-disable effecttsgo/node-builtin-import -- spawns a real child process on Windows to verify native PEB reads.
import * as NodeChildProcess from "node:child_process";

import { assert, it } from "@effect/vitest";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Effect from "effect/Effect";

import * as WindowsProcessEnvironment from "./windowsProcessEnvironment.ts";

const nativeHost =
  HostProcess.Platform.defaultValue() === "win32" &&
  ["x64", "arm64"].includes(HostProcess.Architecture.defaultValue());

it.live.skipIf(!nativeHost)("reads process environments through FFI without PowerShell", () =>
  Effect.gen(function* () {
    const marker = "t3-peb-native-test-marker";
    const child = yield* Effect.acquireRelease(
      Effect.sync(() =>
        NodeChildProcess.spawn(process.execPath, ["-e", "setInterval(() => {}, 1000)", marker], {
          stdio: "ignore",
          env: {
            ...process.env,
            T3CODE_AGENT_THREAD_ID: "thread-native-ffi-1",
            T3CODE_EMPTY_TEST_VAR: "",
          },
        }),
      ),
      (proc) => Effect.sync(() => proc.kill()),
    );
    const pid = child.pid!;
    const runner = {
      run: () => Effect.die(new Error("native FFI is available; PowerShell must not run")),
    };

    const found = yield* WindowsProcessEnvironment.queryWindowsProcessEnvironments(
      runner,
      process.env,
      [pid, process.pid, 999_999_999],
      "t3code_agent_thread_id",
    );
    const childRow = found?.get(pid);
    assert.strictEqual(childRow?.parentPid, process.pid);
    assert.strictEqual(childRow?.value, "thread-native-ffi-1");
    assert.include(childRow?.commandLine, marker);
    assert.isFalse(found?.has(999_999_999));

    const empty = yield* WindowsProcessEnvironment.queryWindowsProcessEnvironments(
      runner,
      process.env,
      [pid],
      "T3CODE_EMPTY_TEST_VAR",
    );
    assert.strictEqual(empty?.get(pid)?.value, "");
  }).pipe(Effect.scoped),
);

// Every process it opens is unreadable, and `failOn` breaks the binding.
const unreadableBinding = (failOn?: number) =>
  ({
    DataType: {},
    load: ({
      funcName,
      paramsValue,
    }: {
      readonly funcName: string;
      readonly paramsValue: ReadonlyArray<unknown>;
    }) => {
      if (funcName === "OpenProcess") {
        if (paramsValue[2] === failOn) throw new Error("ffi failed");
        return BigInt(paramsValue[2] as number);
      }
      if (funcName === "GetExitCodeProcess") (paramsValue[1] as Buffer).writeUInt32LE(259);
      return 1;
    },
  }) as unknown as typeof import("ffi-rs");

it.effect.each([
  { read: "the native read finishes", failOn: undefined, unread: [4242] },
  { read: "PowerShell reads what a failed native read could not", failOn: 4343, unread: [] },
])("reports unreadable processes only when $read", ({ failOn, unread }) =>
  Effect.gen(function* () {
    const unreadable = new Set<number>();
    const runner = {
      run: () =>
        Effect.succeed({
          code: 0,
          stdout: "4242\t1\t0\t\tagent\r\n",
          stderr: "",
          timedOut: false,
          stdoutTruncated: false,
          stderrTruncated: false,
        }),
    } as unknown as Parameters<typeof WindowsProcessEnvironment.queryWindowsProcessEnvironments>[0];
    yield* WindowsProcessEnvironment.queryWindowsProcessEnvironments(
      runner,
      {},
      [4242, 4343].slice(0, failOn === undefined ? 1 : 2),
      "T3CODE_AGENT_THREAD_ID",
      unreadable,
    ).pipe(
      Effect.provideService(WindowsProcessEnvironment.NativeBinding, unreadableBinding(failOn)),
      Effect.provideService(HostProcess.Platform, "win32"),
      Effect.provideService(HostProcess.Architecture, "x64"),
    );
    assert.deepEqual([...unreadable], unread);
  }),
);

it.effect("closes the process handle when the exit code cannot be read", () =>
  Effect.gen(function* () {
    const closed: Array<unknown> = [];
    const binding = {
      DataType: {},
      load: ({
        funcName,
        paramsValue,
      }: {
        readonly funcName: string;
        readonly paramsValue: ReadonlyArray<unknown>;
      }) => {
        if (funcName === "OpenProcess") return 7n;
        if (funcName === "GetExitCodeProcess") throw new Error("ffi failed");
        if (funcName === "CloseHandle") closed.push(paramsValue[0]);
        return 1;
      },
    } as unknown as typeof import("ffi-rs");
    const read = yield* Effect.sync(() =>
      WindowsProcessEnvironment.readNativeWindowsProcessEnvironments(
        binding,
        [4242],
        "T3CODE_AGENT_THREAD_ID",
        new Set(),
      ),
    );
    assert.isNull(read);
    assert.deepEqual(closed, [7n]);
  }),
);
