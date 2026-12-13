import type { JobControlReceipt } from "@conductor/runner";
import type { z } from "zod";
import type {
  DelegationAction,
  delegationTarget,
  Mandate,
  WorkflowIntervention,
  WorkflowLaunch,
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

/** Lookup is passive. Publishing must reuse the operation key at the delivery owner. */
export type HumanEscalationOwner = {
  lookup(delivery: Delivery): Promise<HumanEscalationReceipt | null>;
  publish(
    delivery: Delivery & { monitorId: string; reason: string },
  ): Promise<HumanEscalationReceipt>;
};

type Intervention = WorkflowIntervention & { operationId: string };
export type WorkflowInterventionOwner = {
  lookup(input: Intervention): Promise<JobControlReceipt | null>;
  dispatch(input: Intervention): Promise<JobControlReceipt>;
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
};
export type WorkflowLaunchReceipt = {
  kind: "workflow_launch";
  status: "completed";
  operationId: string;
  key: string;
  jobId: string;
  reference: WorkflowRun["grant"]["reference"];
};
export type WorkflowLaunchOwner = {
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
  dispatch(input: DelegationOperation): Promise<DelegationActionReceipt>;
};

type Reassignment = WorkReassignment & { operationId: string; owner: string };
export type WorkReassignmentOwner = {
  lookup(input: Reassignment): Promise<WorkReassignmentReceipt | null>;
  dispatch(input: Reassignment): Promise<WorkReassignmentReceipt>;
};
export type WorkReassignmentReceipt = {
  kind: "work_reassignment";
  status: "completed" | "failed";
  operationId: string;
  workspaceId: string;
  workItemId: string;
  assignmentId: string;
  newActorId: string;
  replacementAssignmentId: string | null;
  error?: { code: string; message: string };
};
