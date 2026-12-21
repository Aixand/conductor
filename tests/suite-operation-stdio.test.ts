import { createInterface } from "node:readline";
import { PassThrough } from "node:stream";
import { expect, test } from "vitest";
import { SuiteOperationStdio } from "../packages/orchestration/conversation/dist/suite-operation-stdio.js";

async function nextFrame(frames: AsyncIterator<string>) {
  const frame = await frames.next();
  if (frame.done || frame.value === undefined)
    throw new Error("The Suite relay ended before the expected frame.");
  return JSON.parse(frame.value);
}

test("frames Suite startup requests and retains precise owner replies", async () => {
  const input = new PassThrough();
  const output = new PassThrough();
  const lines = createInterface({ input: output });
  const frames = lines[Symbol.asyncIterator]();
  const relay = new SuiteOperationStdio(input, output);
  try {
    const launch = Buffer.from(
      '{"type":"input","value":{"title":"caf\u00e9"}}\n',
    );
    const boundary = launch.indexOf(0xc3) + 1;
    input.write(launch.subarray(0, boundary));
    input.write(launch.subarray(boundary));
    expect(await relay.readInput()).toEqual({ title: "caf\u00e9" });

    const missing = relay.request("lookup", { operationId: "start" });
    const handled = expect(missing).rejects.toMatchObject({
      code: "not_found",
      uncertain: false,
    });
    expect(await nextFrame(frames)).toEqual({
      type: "request",
      value: { name: "lookup", args: { operationId: "start" } },
    });
    input.write(
      '{"type":"reply","value":{"error":{"code":"not_found","message":"Missing","uncertain":false}}}\n',
    );
    await handled;

    const accepted = relay.request("dispatch", { operationId: "start" }, true);
    expect(await nextFrame(frames)).toEqual({
      type: "request",
      value: { name: "dispatch", args: { operationId: "start" } },
    });
    input.write('{"type":"reply","value":{"result":{"status":"completed"}}}\n');
    expect(await accepted).toEqual({ status: "completed" });
    await relay.writeResult({ status: "completed" });
    expect(await nextFrame(frames)).toEqual({
      type: "result",
      value: { status: "completed" },
    });
  } finally {
    relay.close();
    lines.close();
    output.destroy();
  }
});

test.each([
  ["oversized", Buffer.alloc(1024 * 1024, 32)],
  ["truncated", Buffer.from('{"type":"reply"')],
])(
  "treats an %s Suite reply as unconfirmed and closes the exchange",
  async (_, response) => {
    const input = new PassThrough();
    const output = new PassThrough();
    const lines = createInterface({ input: output });
    const frames = lines[Symbol.asyncIterator]();
    const relay = new SuiteOperationStdio(input, output);
    try {
      const pending = relay.receive("dispatch", "start");
      const handled = expect(pending).rejects.toMatchObject({
        code: "host_unavailable",
        uncertain: true,
      });
      expect(await nextFrame(frames)).toEqual({
        type: "request",
        value: { method: "dispatch", operationId: "start" },
      });
      input.end(response);
      await handled;
      await expect(relay.receive("lookup", "start")).rejects.toMatchObject({
        code: "host_unavailable",
        uncertain: false,
      });
    } finally {
      relay.close();
      lines.close();
      output.destroy();
    }
  },
);
