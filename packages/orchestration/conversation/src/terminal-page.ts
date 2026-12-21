import { z } from "zod";
import { ConversationError } from "./scope.js";

const cursor = z.int().nonnegative();
const response = z.discriminatedUnion("gap", [
  z.strictObject({
    gap: z.literal(true),
    available_from: cursor,
    message: z.string().max(512),
  }),
  z.strictObject({
    gap: z.literal(false),
    from_offset: cursor,
    next_offset: cursor,
    producer_head: cursor,
    has_more: z.boolean(),
    data: z.strictObject({
      encoding: z.literal("base64"),
      data: z.string().max(87384),
    }),
  }),
]);

/** Validate the returned range before exposing terminal bytes through the CLI or MCP. */
export function checkedTerminalPage(
  raw: unknown,
  offset: number,
  limit: number,
) {
  const parsed = response.safeParse(raw);
  const page = parsed.data;
  if (page?.gap && page.available_from > offset)
    return {
      ...page,
      message: "Output retention gap. Choose the next offset explicitly.",
    };
  if (page && !page.gap && page.from_offset === offset) {
    const bytes = Buffer.from(page.data.data, "base64");
    const remaining = page.producer_head - page.next_offset;
    if (
      bytes.length <= limit &&
      bytes.toString("base64") === page.data.data &&
      page.next_offset === offset + bytes.length &&
      (remaining === 0
        ? !page.has_more
        : remaining > 0 && page.has_more && bytes.length > 0)
    )
      return page;
  }
  throw new ConversationError(
    "invalid_terminal_page",
    "The owner returned an invalid or oversized terminal page.",
  );
}
