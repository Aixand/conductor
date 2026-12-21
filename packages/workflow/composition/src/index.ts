export { WorkflowCompositionError } from "./checks.js";
export type {
  CompositionDefinition,
  PreparedWorkflowComposition,
  SubworkflowArgument,
  SubworkflowCall,
  WorkflowComposition,
} from "./contract.js";
export {
  MAX_SUBWORKFLOW_DEPTH,
  workflowCompositionSchema,
} from "./contract.js";
export type { FragmentPlacement } from "./fragments.js";
export { appendFragment } from "./fragments.js";
export { compositionBounds, prepareSubworkflows } from "./subworkflows.js";
