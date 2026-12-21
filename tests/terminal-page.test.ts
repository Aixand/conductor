import { expect, test } from "vitest";
import { checkedTerminalPage } from "../packages/orchestration/conversation/dist/terminal-page.js";

const page = {
  gap: false,
  from_offset: 10,
  next_offset: 12,
  producer_head: 30,
  has_more: true,
  data: { encoding: "base64", data: "b2s=" },
};

test("validates the cursor against decoded bytes and reports a retention gap without retained data", () => {
  expect(checkedTerminalPage(page, 10, 2)).toEqual(page);
  const gap = { gap: true, available_from: 18, message: "private diagnostic" };
  expect(checkedTerminalPage(gap, 10, 2)).toEqual({
    gap: true,
    available_from: 18,
    message: expect.not.stringContaining("private"),
  });
  expect(() => checkedTerminalPage(gap, 18, 2)).toThrow();
  expect(() =>
    checkedTerminalPage({ ...gap, data: page.data }, 10, 2),
  ).toThrow();
});

test("rejects inconsistent offsets, noncanonical encoding, unbounded fields and stalled pages", () => {
  for (const change of [
    { from_offset: 11 },
    { next_offset: 11 },
    { producer_head: 11 },
    { has_more: false },
    { extra: "private" },
    { data: { encoding: "base64", data: "b2s=!" } },
    { next_offset: 10, data: { encoding: "base64", data: "" } },
  ]) {
    expect(() => checkedTerminalPage({ ...page, ...change }, 10, 2)).toThrow();
  }
  expect(() => checkedTerminalPage(page, 10, 1)).toThrow();
  const end = {
    ...page,
    next_offset: 10,
    producer_head: 10,
    has_more: false,
    data: { encoding: "base64", data: "" },
  };
  expect(checkedTerminalPage(end, 10, 2)).toEqual(end);
});
