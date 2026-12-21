import { isAbsolute, resolve } from "node:path";
import {
  canonicalDigest,
  OperationJournal,
  OperationViewError,
  operationScope,
} from "@conductor/operations";
import {
  openSentinelPolicy,
  SentinelPolicy,
} from "@conductor/operations/sentinel";
import { openWorkflowDisclosure } from "@conductor/workflows/local";
import { z } from "zod";

const view = z.literal("workflow_admission_metadata");
const principal = z.strictObject({
  scope: operationScope,
  project: operationScope,
  actor: operationScope,
});
const uuid = z.uuid().refine((value) => value === value.toLowerCase());
const requestSchema = z.strictObject({
  sourceScope: operationScope,
  route: operationScope,
  view,
});
const inspectRequest = requestSchema.extend({ operationId: uuid });
const payloadView = z.enum(["workflow_inputs", "workflow_result"]);
const listRequest = requestSchema.extend({
  after: z.strictObject({ grantId: uuid, operationId: uuid }).optional(),
  limit: z.int().min(1).max(50).default(20),
});
const grantBase = requestSchema.omit({ sourceScope: true }).extend({
  grantId: uuid,
  reader: principal,
  source: principal,
  sourceDirectory: z.string().max(4096).refine(isAbsolute),
});
const inspectGrant = grantBase.extend({ operationId: uuid });
const payloadGrant = inspectGrant.extend({
  access: z.enum(["inputs", "result"]),
  view: payloadView,
  sourceRunnerEndpoint: z.string().max(4096).refine(isAbsolute),
});
const collectionGrant = grantBase.extend({
  access: z.enum(["list", "export"]),
  operationIds: z
    .array(uuid)
    .min(1)
    .max(50)
    .refine((ids) => new Set(ids).size === ids.length),
});
const grantSchema = z.union([inspectGrant, payloadGrant, collectionGrant]);
export const crossScopeWorkflowRequests = {
  "inspect-cross-scope": inspectRequest,
  "list-cross-scope": listRequest,
  "export-cross-scope": requestSchema,
  "inputs-cross-scope": inspectRequest.extend({
    view: z.literal("workflow_inputs"),
  }),
  "result-cross-scope": inspectRequest.extend({
    view: z.literal("workflow_result"),
  }),
};
const commands = {
  "inspect-cross-scope": ["cross_scope_request", "cross_scope_inspect"],
  "list-cross-scope": ["cross_scope_list_request", "cross_scope_list"],
  "export-cross-scope": ["cross_scope_export_request", "cross_scope_export"],
  "inputs-cross-scope": ["cross_scope_inputs_request", "cross_scope_inputs"],
  "result-cross-scope": ["cross_scope_result_request", "cross_scope_result"],
} as const;

type CrossScopeWorkflowCommand = keyof typeof crossScopeWorkflowRequests;

function configuredGrant(value?: string) {
  try {
    const input: unknown = JSON.parse(value ?? "null");
    return grantSchema.parse(input);
  } catch {
    throw new OperationViewError(
      "configuration",
      "Configure an exact local cross-scope workflow grant.",
    );
  }
}

function grantCommand(
  grant: z.infer<typeof grantSchema>,
): CrossScopeWorkflowCommand {
  return "access" in grant
    ? `${grant.access}-cross-scope`
    : "inspect-cross-scope";
}

export function configuredCrossScopeWorkflowCommand(env = process.env) {
  const value = env.CONDUCTOR_OPERATIONS_CROSS_SCOPE_GRANT;
  return value ? grantCommand(configuredGrant(value)) : undefined;
}

export function isCrossScopeWorkflowCommand(
  command: string,
): command is CrossScopeWorkflowCommand {
  return Object.hasOwn(crossScopeWorkflowRequests, command);
}

export async function executeCrossScopeWorkflowRequest(
  command: CrossScopeWorkflowCommand,
  input: unknown,
  env = process.env,
) {
  const listing =
    command === "list-cross-scope" ? listRequest.parse(input) : undefined;
  const payload =
    command === "inputs-cross-scope" || command === "result-cross-scope";
  const request = listing ?? crossScopeWorkflowRequests[command].parse(input);
  const grant = configuredGrant(env.CONDUCTOR_OPERATIONS_CROSS_SCOPE_GRANT);
  const page = listing && { after: listing.after, limit: listing.limit };
  if (
    ("operationId" in grant &&
      (!("operationId" in request) ||
        request.operationId !== grant.operationId)) ||
    command !== grantCommand(grant) ||
    request.view !== grant.view ||
    (page?.after && page.after.grantId !== grant.grantId) ||
    request.sourceScope !== grant.source.scope ||
    request.route !== grant.route ||
    grant.reader.scope !== env.CONDUCTOR_OPERATIONS_SCOPE ||
    grant.reader.project !== env.CONDUCTOR_SENTINEL_PROJECT ||
    grant.reader.actor !== env.CONDUCTOR_SENTINEL_ACTOR ||
    grant.reader.scope === grant.source.scope
  ) {
    throw new OperationViewError(
      "not_found",
      "No exact cross-scope workflow grant matches this request.",
    );
  }
  const reader = openSentinelPolicy(env);
  const token = env.CONDUCTOR_OPERATIONS_CROSS_SCOPE_SOURCE_TOKEN;
  const nextToken = env.CONDUCTOR_OPERATIONS_CROSS_SCOPE_SOURCE_NEXT_TOKEN;
  const gatewayToken =
    env.CONDUCTOR_OPERATIONS_CROSS_SCOPE_SOURCE_GATEWAY_TOKEN;
  if (
    !reader?.enforcementIdentity ||
    !env.CONDUCTOR_SENTINEL_URL ||
    !token ||
    [token, nextToken, gatewayToken].some(
      (value) =>
        value !== undefined &&
        (value === env.CONDUCTOR_SENTINEL_TOKEN ||
          value === env.CONDUCTOR_SENTINEL_GATEWAY_TOKEN ||
          value === env.CONDUCTOR_SENTINEL_NEXT_TOKEN),
    )
  )
    throw new OperationViewError(
      "configuration",
      "Configure separate enforcing reader and source Sentinel credentials.",
    );
  const [readerOperation, sourceOperation] = commands[command];
  const sourceApproval =
    env.CONDUCTOR_OPERATIONS_CROSS_SCOPE_SOURCE_APPROVAL_ID;
  const source = new SentinelPolicy({
    url: env.CONDUCTOR_SENTINEL_URL,
    token,
    nextToken,
    gatewayToken,
    project: grant.source.project,
    actor: grant.source.actor,
  });
  const scopePair = {
    grant_id: grant.grantId,
    reader_scope: grant.reader.scope,
    reader_project: grant.reader.project,
    reader_actor: grant.reader.actor,
    source_scope: grant.source.scope,
    source_project: grant.source.project,
    source_actor: grant.source.actor,
    view: request.view,
    data_classification: payload
      ? `retained_${request.view}`
      : "retained_workflow_admission_metadata",
    ...("operationIds" in grant && {
      access: grant.access,
      operation_set_digest: canonicalDigest(grant.operationIds.toSorted()),
    }),
    ...(page && {
      page_after: page.after?.operationId ?? null,
      page_limit: page.limit,
    }),
  };
  const address = {
    route: request.route,
    target: "operationId" in grant ? grant.operationId : grant.grantId,
  };
  const binding = canonicalDigest([
    scopePair,
    address,
    resolve(grant.sourceDirectory),
    ...("sourceRunnerEndpoint" in grant
      ? [resolve(grant.sourceRunnerEndpoint)]
      : []),
  ]);
  const readerDecision = await reader.authorize(
    {
      ...address,
      operation: `operations.${readerOperation}`,
      operationKey: `${readerOperation}:${address.target}`,
      scope: grant.reader.scope,
      intentDigest: canonicalDigest(["reader", binding]),
      context: { ...scopePair, binding_digest: binding },
    },
    { recoverApproval: { revalidate: true, workflowDisclosure: true } },
  );
  if (!readerDecision)
    throw new OperationViewError(
      "policy_unavailable",
      "Sentinel did not authorize the cross-scope request.",
    );

  const journal = new OperationJournal(grant.sourceDirectory, {
    readOnly: true,
  });
  try {
    const retainedRunnerJob = () =>
      journal.lookupId(address.target, grant.source.scope, {
        owner: "runner",
        route: request.route,
      });
    const readRunner =
      "sourceRunnerEndpoint" in grant
        ? openWorkflowDisclosure(grant.sourceRunnerEndpoint)
        : undefined;
    const read = async (): Promise<
      | {
          document: Record<string, unknown>;
          facts: Record<string, string | number>;
          runnerDecisionId?: string;
        }
      | undefined
    > => {
      if ("sourceRunnerEndpoint" in grant && readRunner) {
        const job = retainedRunnerJob();
        if (job?.kind !== "workflow" || !job.externalId || !job.digest)
          return undefined;
        const receipt = await readRunner({
          id: job.externalId,
          submission_key: job.ownerKey,
          access: grant.access,
          grant_id: grant.grantId,
          binding_digest: binding,
        });
        return {
          document: {
            schema:
              grant.access === "inputs"
                ? "conductor.workflow-inputs/v1"
                : "conductor.workflow-result/v1",
            view: request.view,
            operationId: job.id,
            sourceScope: grant.source.scope,
            route: request.route,
            revision: job.revision,
            ...receipt.document,
          },
          facts: {
            source_revision: job.revision,
            runner_job_id: job.externalId,
            runner_payload_digest: receipt.snapshot_digest,
          },
          runnerDecisionId: receipt.decision_id,
        };
      }
      if ("operationId" in grant) {
        const metadata = journal.workflowAdmissionMetadata(
          grant.operationId,
          grant.source.scope,
          request.route,
        );
        return (
          metadata && {
            document: metadata,
            facts: { source_revision: metadata.revision },
          }
        );
      }
      const records = journal.workflowAdmissionMetadataSet(
        grant.operationIds,
        grant.source.scope,
        request.route,
      );
      const after = page?.after?.operationId;
      const matches = after
        ? records.filter((item) => item.operationId > after)
        : records;
      const items = page ? matches.slice(0, page.limit) : matches;
      const last = items.at(-1);
      return {
        document: {
          schema: page
            ? "conductor.workflow-admission-page/v1"
            : "conductor.workflow-admission-export/v1",
          view: view.value,
          grantId: grant.grantId,
          sourceScope: grant.source.scope,
          route: request.route,
          total: records.length,
          items,
          ...(page && {
            nextCursor:
              matches.length > items.length && last
                ? { grantId: grant.grantId, operationId: last.operationId }
                : null,
          }),
        },
        facts: {
          source_view_count: items.length,
          source_total_count: records.length,
        },
      };
    };
    const snapshot = await read();
    if (!snapshot)
      throw new OperationViewError(
        "not_found",
        "No workflow admission matches this source scope and route.",
      );
    const evidence = canonicalDigest(snapshot.document);
    const sourceDecision = await source.authorize(
      {
        ...address,
        operation: `operations.${sourceOperation}`,
        operationKey: `${sourceOperation}:${address.target}`,
        scope: grant.source.scope,
        intentDigest: canonicalDigest(["source", binding, evidence]),
        context: {
          ...scopePair,
          binding_digest: binding,
          ...snapshot.facts,
          source_snapshot_digest: evidence,
        },
      },
      {
        recoverApproval: {
          approvalId: sourceApproval || undefined,
          revalidate: true,
          workflowDisclosure: true,
        },
      },
    );
    if (!sourceDecision)
      throw new OperationViewError(
        "policy_unavailable",
        "Sentinel did not authorize the source disclosure.",
      );
    const latestPayload = payload ? await read() : undefined;
    if (
      payload &&
      (!latestPayload?.runnerDecisionId ||
        canonicalDigest(latestPayload.document) !== evidence ||
        latestPayload.facts.runner_payload_digest !==
          snapshot.facts.runner_payload_digest)
    )
      throw new OperationViewError(
        "source_changed",
        "The workflow payload changed during disclosure authorization.",
      );
    await source.confirmWorkflowDisclosure(
      grant.grantId,
      readerDecision,
      sourceDecision,
      evidence,
      latestPayload?.runnerDecisionId,
    );
    if (payload) {
      const job = retainedRunnerJob();
      if (job?.revision !== snapshot.facts.source_revision)
        throw new OperationViewError(
          "source_changed",
          "The retained workflow binding changed during disclosure authorization.",
        );
      return snapshot.document;
    }
    const latest = await read();
    if (!latest || canonicalDigest(latest.document) !== evidence)
      throw new OperationViewError(
        "source_changed",
        "The workflow metadata changed during disclosure authorization.",
      );
    if (command === "inspect-cross-scope")
      return {
        schema: "conductor.workflow-admission-metadata/v1",
        view: view.value,
        ...snapshot.document,
      };
    return command === "export-cross-scope"
      ? { ...snapshot.document, snapshotSha256: evidence }
      : snapshot.document;
  } finally {
    journal.close();
  }
}
