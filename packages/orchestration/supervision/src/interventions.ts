import type {
  WorkAssignment,
  WorkReassignmentReceipt,
  WorkReassignmentSelection,
} from "@conductor/manager-suite/work-manager";
import type { AutomationOrigin } from "@conductor/operations";
import type { DelegationInterventionLineage } from "@conductor/operations/sentinel";
import type { JobControlReceipt, JobControlTarget } from "@conductor/runner";
import type { z } from "zod";
import type {
  DelegationAction,
  delegationTarget,
  Mandate,
  WorkflowIntervention,
  WorkflowLaunch,
  WorkflowRevision,
  WorkReassignment,
} from "./contracts.js";

export type HumanEscalationReceipt = {
  kind: "human_escalation";
  operationId: string;
  status: "completed" | "failed";
  messageId: number | null;
};

type Delivery = {
  operationId: string;
  target: NonNullable<Mandate["humanEscalation"]>;
};

export type HumanEscalationDelivery = Delivery & {
  monitorId: string;
  reason: string;
};
export type HumanDeliveryEvidence = {
  messageId: number;
  createdAt: number;
  acknowledgedAt: number | null;
  contentDigest: string;
};
export type HumanFallbackDelivery = {
  operationId: string;
  target: Delivery["target"];
  primary: HumanEscalationDelivery & { evidence: HumanDeliveryEvidence };
  deadlineAt: number;
};
export type HumanEscalationAcknowledgment = {
  check?(): Promise<void>;
  validate(primary: Delivery["target"], fallback: Delivery["target"]): void;
  inspectPrimary(
    delivery: HumanEscalationDelivery,
  ): Promise<HumanDeliveryEvidence | null>;
  inspectFallback(delivery: HumanFallbackDelivery): Promise<number | null>;
  /** The owner must check primary acknowledgment and store the fallback atomically. */
  publishFallback(
    delivery: HumanFallbackDelivery,
    admit?: () => boolean,
  ): Promise<number | null>;
};

/** Lookup is passive. Publishing must reuse the operation key at the delivery owner. */
export type HumanEscalationOwner = {
  lookup(
    delivery: Delivery,
    expected?: Pick<HumanEscalationDelivery, "monitorId" | "reason">,
  ): Promise<HumanEscalationReceipt | null>;
  publish(
    delivery: HumanEscalationDelivery,
    admit?: () => boolean,
  ): Promise<HumanEscalationReceipt>;
  acknowledgment?: HumanEscalationAcknowledgment;
};

type Intervention = WorkflowIntervention & {
  operationId: string;
  expectedControlRevision?: string;
};
export type WorkflowInterventionOwner = {
  target?(
    input: Pick<WorkflowIntervention, "workflowKey" | "jobId">,
  ): Promise<JobControlTarget>;
  lookup(input: Intervention): Promise<JobControlReceipt | null>;
  dispatch(
    input: Intervention,
    admit: () => boolean,
    automationOrigin?: AutomationOrigin,
  ): Promise<JobControlReceipt>;
};
export type WorkflowInterventionReceipt = {
  kind: "workflow_intervention";
  status: "completed" | "failed";
  operationId: string;
  result: JobControlReceipt;
};

export type WorkflowRun = WorkflowLaunch & {
  operationId: string;
  monitorId: string;
  conversationId: string;
  grant: NonNullable<Mandate["workflowGrants"]>[number];
  automationOrigin?: AutomationOrigin;
};
export type WorkflowLaunchReceipt = {
  kind: "workflow_launch";
  status: "completed";
  operationId: string;
  key: string;
  jobId: string;
  reference: WorkflowRun["grant"]["reference"];
};
export type WorkflowRevisionReceipt = {
  kind: "workflow_revision";
  status: "completed";
  operationId: string;
  reference: import("@conductor/workflow-definitions").SavedWorkflowReference;
  policyDecisionId: string;
};

export type WorkflowLaunchOwner = {
  revise?(
    input: WorkflowRevision,
    grant: WorkflowRun["grant"],
    evidence: {
      operationId: string;
      monitorId: string;
      evaluationId: string;
      generation: number;
      revision: number;
    },
    commit?: <T>(write: () => T) => Promise<T>,
  ): Promise<WorkflowRevisionReceipt | null>;
  validateGrant?(grant: WorkflowRun["grant"]): void;
  withActiveGrants?<T>(
    grants: readonly WorkflowRun["grant"][],
    commit: () => T,
  ): T;
  authorizeGrant?(
    grant: WorkflowRun["grant"],
    target: {
      monitorKey: string;
      mandateDigest: string;
      supervisorConversationId: string | null;
      parentMonitorId: string | null;
    },
  ): Promise<void>;
  lookup(input: WorkflowRun): Promise<WorkflowLaunchReceipt | null>;
  dispatch(
    input: WorkflowRun,
    admit: () => boolean,
  ): Promise<WorkflowLaunchReceipt | null>;
};

export type DelegatedAttempt = z.infer<typeof delegationTarget>;
export type DelegationOperation = {
  operationId: string;
  request: DelegationAction;
  ownerConversationId: string;
  target?: DelegatedAttempt;
  automationOrigin?: AutomationOrigin;
};
export type DelegationActionReceipt = {
  kind: DelegationAction["kind"];
  operationId: string;
  status:
    | "pending"
    | "uncertain"
    | "accepted"
    | "completed"
    | "failed"
    | "unsupported";
  assignmentId: string | null;
  attemptId: string | null;
  ownerConversationId: string;
  ownerRoute?: string;
  error?: { code: string; message: string } | null;
};
export type DelegationActionOwner = {
  lookup(input: DelegationOperation): Promise<DelegationActionReceipt | null>;
  interventionLineage?(
    target: DelegatedAttempt,
  ): Promise<DelegationInterventionLineage>;
  dispatch(
    input: DelegationOperation,
    admit: () => boolean,
  ): Promise<DelegationActionReceipt>;
};

type Reassignment = WorkReassignment & { operationId: string; owner: string };
export type WorkReassignmentOwner = {
  route?: string;
  capture?(
    selection: WorkReassignmentSelection,
    retainedOwner?: string,
  ): Promise<WorkAssignment & { workVersion?: number }>;
  lookup(input: Reassignment): Promise<WorkReassignmentReceipt | null>;
  dispatch(
    input: Reassignment,
    admit?: () => boolean,
    automationOrigin?: AutomationOrigin,
  ): Promise<WorkReassignmentReceipt>;
};
export type { WorkReassignmentReceipt };
