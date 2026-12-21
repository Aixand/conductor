import { createHash } from "node:crypto";
import { join } from "node:path";
import { OperationJournal, OperationViewError } from "@conductor/operations";
import {
  openSentinelPolicy,
  SentinelPolicy,
  SentinelPolicyError,
  usageEstimateSchema,
} from "@conductor/operations/sentinel";
import {
  localRunnerTransport,
  RunnerError,
  runnerJson,
  runnerJsonObject,
} from "@conductor/runner";
import { z } from "zod";
import { openCarrierIncidentNotices } from "./carrier-incident-notices.js";
import { WorkflowControl, type WorkflowControlOptions } from "./index.js";

export function localWorkflowRoute(home: string) {
  return {
    id:
      process.env.CONDUCTOR_WORKFLOW_ROUTE ??
      createHash("sha256").update(home).digest("hex"),
    socket: join(home, "runner.sock"),
  };
}

export function openWorkflowDisclosure(endpoint: string) {
  const request = localRunnerTransport(endpoint);
  return async (input: {
    id: string;
    submission_key: string;
    access: "inputs" | "result";
    grant_id: string;
    binding_digest: string;
  }) => {
    try {
      const receipt = z
        .strictObject({
          decision_id: z.uuid(),
          snapshot_digest: z.string().regex(/^sha256:[a-f0-9]{64}$/u),
          document: z.string(),
        })
        .safeParse(await request({ op: "workflow_disclosure", ...input }));
      if (
        !receipt.success ||
        receipt.data.snapshot_digest !==
          `sha256:${createHash("sha256").update(receipt.data.document).digest("hex")}`
      )
        throw new OperationViewError(
          "owner_unavailable",
          "Runner returned an invalid workflow disclosure.",
        );
      const schema =
        input.access === "inputs"
          ? z.strictObject({ inputs: runnerJsonObject })
          : z.strictObject({ state: z.string(), result: runnerJson });
      const document = schema.safeParse(JSON.parse(receipt.data.document));
      if (!document.success)
        throw new OperationViewError(
          "owner_unavailable",
          "Runner returned an invalid workflow payload.",
        );
      return { ...receipt.data, document: document.data };
    } catch (error) {
      if (error instanceof SyntaxError)
        throw new OperationViewError(
          "owner_unavailable",
          "Runner returned an invalid workflow payload.",
        );
      if (!(error instanceof RunnerError)) throw error;
      if (error.code === "policy_approval_required") {
        const approval = z
          .object({ approval_id: z.uuid() })
          .safeParse(error.details);
        if (approval.success)
          throw new SentinelPolicyError(
            "policy_approval_required",
            "Runner requires a review of the exact workflow payload.",
            {
              schema_version: 1,
              effect: "REQUIRE_APPROVAL",
              reason: "runner_review_required",
              ...approval.data,
            },
          );
      }
      if (error.code === "policy_denied")
        throw new SentinelPolicyError(
          "policy_denied",
          "Runner denied the workflow disclosure.",
        );
      if (error.code === "owner_conflict" || error.code === "not_found")
        throw new OperationViewError(
          "source_changed",
          "Runner no longer matches the retained workflow binding.",
        );
      throw new OperationViewError(
        "owner_unavailable",
        "Runner could not confirm a protected workflow read.",
      );
    }
  };
}

export function openLocalWorkflowControl(options: {
  directory: string;
  scope: string;
  runnerBudgetScope?: WorkflowControlOptions["runnerBudgetScope"];
  humanResponder?: string;
  route: { id: string; socket: string; preserveSubmissionKeys?: boolean };
  retainedRoutes?: Readonly<
    Record<string, { socket: string; preserveSubmissionKeys?: boolean }>
  >;
  definitions?: WorkflowControlOptions["definitions"];
  savedWorkflows?: WorkflowControlOptions["savedWorkflows"];
  policy?: WorkflowControlOptions["policy"];
  approvalEscalations?: WorkflowControlOptions["approvalEscalations"];
  budgetNotices?: WorkflowControlOptions["budgetNotices"];
  monitoringAlerts?: WorkflowControlOptions["monitoringAlerts"];
  jobBudget?: WorkflowControlOptions["jobBudget"];
  reconcileInBackground?: boolean;
}) {
  const environmentPolicy = options.policy ? undefined : openSentinelPolicy();
  const policy = options.policy ?? environmentPolicy;
  const escalationOwner = options.approvalEscalations
    ? undefined
    : openCarrierIncidentNotices(
        process.env,
        "CONDUCTOR_SENTINEL_APPROVAL_ESCALATION_CARRIER",
        { policy, scope: options.scope },
      );
  if (
    escalationOwner &&
    !(policy instanceof SentinelPolicy && policy.enforcementIdentity)
  )
    throw new Error("Configure Sentinel enforcement for approval escalation.");
  const approvalEscalations =
    options.approvalEscalations ??
    (escalationOwner && policy instanceof SentinelPolicy
      ? { policy, owner: escalationOwner }
      : undefined);
  const projectNotices = (
    prefix: string,
    configured?: WorkflowControlOptions["budgetNotices"],
  ) => {
    if (configured) return configured;
    const worker = options.jobBudget?.policy ?? policy;
    const owner = openCarrierIncidentNotices(process.env, prefix, {
      policy: worker,
      scope: options.scope,
    });
    if (!owner) return;
    if (!(worker instanceof SentinelPolicy && worker.enforcementIdentity)) {
      throw new Error("Configure Sentinel enforcement for project notices.");
    }
    return { policy: worker, owner };
  };
  const budgetNotices = projectNotices(
    "CONDUCTOR_SENTINEL_BUDGET_CARRIER",
    options.budgetNotices,
  );
  const monitoringAlerts = projectNotices(
    "CONDUCTOR_SENTINEL_MONITORING_CARRIER",
    options.monitoringAlerts,
  );
  const configuredHeartbeat =
    process.env.CONDUCTOR_SENTINEL_WORKFLOW_HEARTBEAT_SECONDS;
  const configuredEstimate =
    process.env.CONDUCTOR_SENTINEL_WORKFLOW_USAGE_ESTIMATE;
  const configuredAction =
    process.env.CONDUCTOR_SENTINEL_WORKFLOW_INCIDENT_ACTION;
  const incidentChildren =
    options.jobBudget?.incidentChildren ??
    process.env.CONDUCTOR_SENTINEL_WORKFLOW_CHILD_INCIDENTS === "1";
  const incidentDeadlines =
    options.jobBudget?.incidentDeadlines ??
    process.env.CONDUCTOR_SENTINEL_WORKFLOW_DEADLINE_INCIDENTS === "1";
  const incidentUsage =
    options.jobBudget?.incidentUsage ??
    process.env.CONDUCTOR_SENTINEL_WORKFLOW_USAGE_INCIDENTS === "1";
  const incidentNotices =
    options.jobBudget?.incidentNotices ??
    openCarrierIncidentNotices(
      process.env,
      "CONDUCTOR_SENTINEL_INCIDENT_CARRIER",
      {
        policy: options.jobBudget?.policy ?? policy,
        scope: options.scope,
      },
    );
  const incidentAction =
    configuredAction === "hold" || configuredAction === "cancel"
      ? configuredAction
      : undefined;
  if (
    !options.jobBudget &&
    configuredHeartbeat !== undefined &&
    (!environmentPolicy ||
      process.env.CONDUCTOR_SENTINEL_MODE === "observe" ||
      !/^[1-9][0-9]{0,3}$/.test(configuredHeartbeat) ||
      Number(configuredHeartbeat) < 3 ||
      Number(configuredHeartbeat) > 3600)
  ) {
    throw new Error(
      "Configure Sentinel enforcement and a workflow heartbeat of 3–3600 seconds.",
    );
  }
  if (
    configuredEstimate !== undefined &&
    !configuredHeartbeat &&
    !options.jobBudget
  )
    throw new Error(
      "Configure Sentinel workflow heartbeats to use a workflow usage estimate.",
    );
  let usageEstimate = options.jobBudget?.usageEstimate;
  if (usageEstimate === undefined && configuredEstimate !== undefined) {
    try {
      usageEstimate = usageEstimateSchema.parse(JSON.parse(configuredEstimate));
    } catch {
      throw new Error(
        "Configure CONDUCTOR_SENTINEL_WORKFLOW_USAGE_ESTIMATE as a valid usage estimate JSON object.",
      );
    }
  }
  if (
    configuredAction !== undefined &&
    (!incidentAction || (!configuredHeartbeat && !options.jobBudget))
  ) {
    throw new Error(
      "Configure workflow heartbeats and a Sentinel incident action of hold or cancel.",
    );
  }
  if (incidentNotices && !configuredHeartbeat && !options.jobBudget)
    throw new Error(
      "Configure Sentinel workflow heartbeats for incident notifications.",
    );
  if (
    (incidentDeadlines || incidentUsage) &&
    !configuredHeartbeat &&
    !options.jobBudget
  )
    throw new Error(
      "Configure Sentinel workflow heartbeats to monitor deadline or usage incidents.",
    );
  const jobBudget: WorkflowControlOptions["jobBudget"] = options.jobBudget
    ? {
        ...options.jobBudget,
        incidentAction: options.jobBudget.incidentAction ?? incidentAction,
        incidentChildren,
        incidentDeadlines,
        incidentUsage,
        incidentNotices,
        usageEstimate,
      }
    : configuredHeartbeat && environmentPolicy
      ? {
          policy: environmentPolicy,
          heartbeatSeconds: Number(configuredHeartbeat),
          incidentAction,
          incidentChildren,
          incidentDeadlines,
          incidentUsage,
          incidentNotices,
          usageEstimate,
        }
      : undefined;
  const journal = new OperationJournal(options.directory);
  try {
    const route = {
      id: options.route.id,
      request: localRunnerTransport(options.route.socket),
      preserveSubmissionKeys: options.route.preserveSubmissionKeys,
    };
    const control = new WorkflowControl({
      scope: options.scope,
      runnerBudgetScope: options.runnerBudgetScope,
      humanResponder: options.humanResponder,
      route,
      journal,
      definitions: options.definitions,
      savedWorkflows: options.savedWorkflows,
      policy,
      approvalEscalations,
      jobBudget,
      budgetNotices,
      monitoringAlerts,
      retainedRoute(id) {
        const routes = options.retainedRoutes;
        const retained =
          routes && Object.hasOwn(routes, id) ? routes[id] : undefined;
        return retained
          ? {
              id,
              request: localRunnerTransport(retained.socket),
              preserveSubmissionKeys: retained.preserveSubmissionKeys,
            }
          : undefined;
      },
    });
    const budgetInterval =
      jobBudget && Math.min(jobBudget.heartbeatSeconds * 250, 10_000);
    let after = 0;
    let checking = false;
    const timer =
      budgetInterval &&
      options.reconcileInBackground !== false &&
      setInterval(async () => {
        if (checking) return;
        checking = true;
        try {
          const page = await control.reconcileJobBudgets(after);
          after = page.nextAfter;
        } catch {
          after = 0;
        } finally {
          checking = false;
        }
      }, budgetInterval);
    if (timer) timer.unref();
    let noticeAfter = { runs: 0, notices: 0 };
    let checkingNotices = false;
    const noticeTimer =
      jobBudget?.incidentNotices &&
      options.reconcileInBackground !== false &&
      setInterval(
        async () => {
          if (checkingNotices) return;
          checkingNotices = true;
          try {
            noticeAfter = (await control.reconcileIncidentNotices(noticeAfter))
              .nextAfter;
          } catch {
            noticeAfter = { runs: 0, notices: 0 };
          } finally {
            checkingNotices = false;
          }
        },
        Math.min(jobBudget.heartbeatSeconds * 1000, 10_000),
      );
    if (noticeTimer) noticeTimer.unref();
    const pollNotices = (
      poll: (after: number) => Promise<{ nextAfter: number }>,
    ) => {
      if (options.reconcileInBackground === false) return;
      let after = 0;
      let checking = false;
      const interval = setInterval(async () => {
        if (checking) return;
        checking = true;
        try {
          after = (await poll(after)).nextAfter;
        } catch {
          after = 0;
        } finally {
          checking = false;
        }
      }, 5_000);
      interval.unref();
      return interval;
    };
    const budgetNoticeTimer =
      budgetNotices &&
      pollNotices((after) => control.reconcileBudgetNotices(after));
    const monitoringTimer =
      monitoringAlerts &&
      pollNotices((after) => control.reconcileMonitoringAlerts(after));
    let escalationAfter = 0;
    let checkingEscalations = false;
    const escalationTimer =
      approvalEscalations &&
      options.reconcileInBackground !== false &&
      setInterval(async () => {
        if (checkingEscalations) return;
        checkingEscalations = true;
        try {
          escalationAfter = (
            await control.reconcileApprovalEscalations(escalationAfter)
          ).nextAfter;
        } catch {
          escalationAfter = 0;
        } finally {
          checkingEscalations = false;
        }
      }, 5_000);
    if (escalationTimer) escalationTimer.unref();
    return {
      control,
      budgetInterval,
      close() {
        if (timer) clearInterval(timer);
        if (noticeTimer) clearInterval(noticeTimer);
        if (budgetNoticeTimer) clearInterval(budgetNoticeTimer);
        if (monitoringTimer) clearInterval(monitoringTimer);
        if (escalationTimer) clearInterval(escalationTimer);
        journal.close();
      },
    };
  } catch (error) {
    journal.close();
    throw error;
  }
}
