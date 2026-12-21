import { createHmac, randomBytes, randomUUID } from "node:crypto";
import { canonicalDigest } from "@conductor/operations";
import {
  budgetChangeCurrentInput,
  budgetChangeProposal,
  openSentinelPolicy,
  type SentinelPolicy,
  SentinelPolicyError,
} from "@conductor/operations/sentinel";
import { type CallToolResult, McpServer } from "@modelcontextprotocol/server";
import type { z } from "zod";
import { DataRoute, DataRouteChanged } from "./data-route.js";

type Call = {
  id: string;
  approvalId?: string;
  response?: { body: string; decision: string };
};

function refusal(
  code: string,
  executed: boolean,
  approvalId?: string,
): CallToolResult {
  const data = { code, executed, ...(approvalId && { approvalId }) };
  return {
    isError: true,
    structuredContent: data,
    content: [{ type: "text", text: JSON.stringify(data) }],
  };
}

// Project only typed selectors. Keep IDs, amounts, member maps and reasons private.
function budgetFacts(
  name: string,
  args: unknown,
): Record<string, Record<string, string>> {
  if (
    name !== "get_current_budget_settings" &&
    name !== "propose_budget_adjustment"
  )
    return {};
  const proposal =
    name === "propose_budget_adjustment"
      ? budgetChangeProposal.parse(args)
      : undefined;
  const target =
    proposal?.target ?? budgetChangeCurrentInput.parse(args).target;
  return {
    mcp_budget: {
      kind: target.kind,
      ...("metric" in target && { metric: target.metric }),
      ...("period" in target && { period: target.period }),
      ...("scope" in target && { scope: target.scope }),
      ...(proposal && { change: proposal.replacement ? "replace" : "remove" }),
      ...(proposal?.replacement &&
        "mode" in proposal.replacement && { mode: proposal.replacement.mode }),
    },
  };
}

// Keep disclosure approvals on the connection that owns the exact frozen result.
class ToolPolicy {
  readonly allowed: Set<string>;
  private readonly policy: SentinelPolicy;
  private readonly scope = randomBytes(32).toString("hex");
  private readonly key = randomBytes(32);
  private readonly pending = new Map<string, Call>();
  private readonly busy = new Set<string>();
  private readonly fingerprints = new Map<string, string>();
  private catalog?: string;
  private readonly dataRoute?: DataRoute;

  constructor(
    private readonly server: string,
    selection: string,
  ) {
    const names = selection.split(",").map((name) => name.trim());
    this.allowed = new Set(names);
    if (
      this.allowed.size !== names.length ||
      names.some((name) => !/^[a-z][a-z0-9_]{0,127}$/u.test(name))
    )
      throw new Error("Select distinct Conductor MCP tool names.");
    const policy = openSentinelPolicy();
    if (!policy?.enforcementIdentity)
      throw new Error(
        "Selecting Conductor MCP tools requires Sentinel enforcement.",
      );
    this.policy = policy;
    const route = process.env.CONDUCTOR_SENTINEL_MCP_DATA_ROUTE_FILE;
    if (route !== undefined)
      this.dataRoute = new DataRoute(route, server, this.allowed);
  }

  seal(sdk: McpServer, descriptions: Map<string, string>) {
    for (const name of this.allowed) {
      const schema = sdk.toolInputSchemaJson(name);
      if (!schema || !descriptions.has(name))
        throw new Error("A selected Conductor MCP tool is unavailable.");
      this.fingerprints.set(
        name,
        canonicalDigest([this.server, name, descriptions.get(name), schema]),
      );
    }
    this.catalog = canonicalDigest(
      [...this.fingerprints].sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0)),
    );
  }

  private mac(body: string) {
    return createHmac("sha256", this.key).update(body).digest("hex");
  }

  async invoke(
    name: string,
    args: unknown,
    handler: () => Promise<CallToolResult>,
  ) {
    const fingerprint = this.fingerprints.get(name);
    if (!this.catalog || !fingerprint)
      return refusal("policy_unavailable", false);
    const encoded = JSON.stringify(args);
    const request = this.mac(JSON.stringify([name, this.catalog, encoded]));
    if (this.busy.has(request)) return refusal("review_in_progress", false);
    // Reserve a review slot before invoking anything. Never evict a held result to make room.
    if (!this.pending.has(request) && this.pending.size + this.busy.size >= 32)
      return refusal("review_capacity", false);
    const call: Call = this.pending.get(request) ?? { id: randomUUID() };
    this.busy.add(request);
    let executed = !!call.response;
    try {
      const context = {
        server: this.server,
        tool: name,
        tool_fingerprint: fingerprint,
        catalog_digest: this.catalog,
        request_mac: request,
        request_bytes: Buffer.byteLength(encoded),
        ...budgetFacts(name, args),
        ...(this.dataRoute && { mcp_data_route: this.dataRoute.facts(name) }),
      };
      const authorize = async (
        operation: "mcp.invoke" | "mcp.disclose",
        response?: Call["response"],
      ) => {
        this.dataRoute?.check();
        const facts = {
          ...context,
          ...(response && {
            invocation_decision_id: response.decision,
            response_mac: this.mac(response.body),
            response_bytes: Buffer.byteLength(response.body),
            is_error: JSON.parse(response.body).isError === true,
          }),
        };
        return this.policy.authorize(
          {
            operation,
            operationKey: `${operation}:${call.id}`,
            scope: this.scope,
            route: this.server,
            target: name,
            context: facts,
            intentDigest: canonicalDigest([
              this.scope,
              operation,
              call.id,
              facts,
            ]),
          },
          call.approvalId
            ? {
                recoverApproval: {
                  approvalId: call.approvalId,
                  revalidate: true,
                },
              }
            : undefined,
        );
      };
      if (!call.response) {
        const decision = await authorize("mcp.invoke");
        this.dataRoute?.check();
        if (!decision) return refusal("policy_unavailable", false);
        this.pending.delete(request);
        delete call.approvalId;
        executed = true;
        let body: string;
        try {
          body = JSON.stringify(await handler());
        } catch {
          return refusal("tool_execution_unconfirmed", true);
        }
        if (Buffer.byteLength(body) > 2 * 1024 * 1024)
          return refusal("response_limit", true);
        call.response = { body, decision };
      }
      const release = await authorize("mcp.disclose", call.response);
      this.dataRoute?.check();
      if (!release) return refusal("policy_unavailable", true);
      this.pending.delete(request);
      return JSON.parse(call.response.body) as CallToolResult;
    } catch (error) {
      if (error instanceof DataRouteChanged) {
        if (call.response) this.pending.set(request, call);
        return refusal("data_route_changed", executed);
      }
      const code =
        error instanceof SentinelPolicyError
          ? error.code
          : "policy_unavailable";
      const id =
        error instanceof SentinelPolicyError
          ? error.decision?.approval_id
          : undefined;
      if (code === "policy_approval_required" && id) {
        call.approvalId = id;
        this.pending.set(request, call);
      } else if (code === "policy_unavailable" && call.response) {
        this.pending.set(request, call);
      } else if (code !== "policy_unavailable") this.pending.delete(request);
      return refusal(code, executed, id);
    } finally {
      this.busy.delete(request);
    }
  }
}

export class ToolServer {
  private readonly sdk: McpServer;
  private readonly policy?: ToolPolicy;
  private readonly descriptions = new Map<string, string>();
  private sealed = false;

  constructor(...args: ConstructorParameters<typeof McpServer>) {
    this.sdk = new McpServer(...args);
    const selection = process.env.CONDUCTOR_SENTINEL_MCP_TOOLS;
    if (
      selection === undefined &&
      process.env.CONDUCTOR_SENTINEL_MCP_DATA_ROUTE_FILE !== undefined
    )
      throw new Error("An MCP data route requires named tool selection.");
    if (selection !== undefined)
      this.policy = new ToolPolicy(args[0].name, selection);
  }

  registerTool<Args>(
    name: string,
    definition: { description: string; inputSchema: z.ZodType<Args> },
    handler: (args: Args) => Promise<CallToolResult> | CallToolResult,
  ) {
    if (this.sealed) throw new Error("The tool catalog is already sealed.");
    const guard = this.policy;
    if (guard && !guard.allowed.has(name)) return;
    this.descriptions.set(name, definition.description);
    this.sdk.registerTool(name, definition, async (args) =>
      guard
        ? guard.invoke(name, args, async () => handler(args))
        : handler(args),
    );
  }

  ready() {
    this.sealed = true;
    this.policy?.seal(this.sdk, this.descriptions);
    return this.sdk;
  }
}
