/** A portable JSON value. Workflow documents never contain runtime handles. */
export type Json =
  | null
  | boolean
  | string
  | number
  | Json[]
  | { [key: string]: Json };

export type IrVersion = "0.1" | "0.2";
export type PathSegment = string | number;
export type Comparison = "eq" | "ne" | "lt" | "le" | "gt" | "ge";

/** Portable port types from the Workflow IR catalogs and documents. */
export type IrType =
  | { kind: "null" | "json" }
  | { kind: "boolean" | "integer" | "number" | "string"; nullable?: boolean }
  | { kind: "array"; items: IrType; nullable?: boolean }
  | {
      kind: "object";
      properties: Record<string, IrType>;
      required: string[];
      additional?: false | IrType;
      nullable?: boolean;
    }
  | { kind: "opaque"; id: string; version: string; nullable?: boolean };

export type Reference = { kind: "ref"; path?: PathSegment[] } & (
  | { source: "input"; name: string }
  | { source: "step"; step: string; output: string }
);

export type Expression =
  | Reference
  | { kind: "literal"; value: Json }
  | { kind: "array"; items: Expression[] }
  | { kind: "object"; fields: Record<string, Expression> }
  | {
      kind: "compare";
      operator: Comparison;
      left: Expression;
      right: Expression;
    }
  | { kind: "and" | "or"; operands: Expression[] }
  | { kind: "not"; operand: Expression };

export type WorkflowInput = {
  type: IrType;
  default?: Json;
  description?: string;
};
export type WorkflowOutput = {
  type: IrType;
  value: Expression;
  description?: string;
};
export type OperationIdentity = { id: string; version: string };
export type OperationInput = WorkflowInput & { required: boolean };
export type OperationOutput = { type: IrType; description?: string };
export type OperationDefinition = OperationIdentity & {
  title?: string;
  description?: string;
  inputs: Record<string, OperationInput>;
  outputs: Record<string, OperationOutput>;
};

export type Catalog = {
  contract_version: "0.1";
  package: OperationIdentity & { title?: string; description?: string };
  operations: OperationDefinition[];
};

export type OperationStep = {
  kind: "operation";
  id: string;
  operation: OperationIdentity;
  inputs: Record<string, Expression>;
};
export type Branch = {
  kind: "branch";
  id: string;
  condition: Expression;
  then: Sequence;
  else?: Sequence;
};
export type Step = OperationStep | Branch;
export type Sequence = { kind: "sequence"; steps: Step[] };

/** A portable Workflow IR document. Set its version explicitly when authoring. */
export type Workflow = {
  ir_version: IrVersion;
  name?: string;
  description?: string;
  inputs: Record<string, WorkflowInput>;
  body: Sequence;
  outputs: Record<string, WorkflowOutput>;
};
