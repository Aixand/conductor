import { createHash } from "node:crypto";
import { homedir } from "node:os";
import { delimiter, isAbsolute, join, resolve } from "node:path";
import {
  listWorkflowTemplates,
  saveWorkflowTemplate,
  WorkflowDefinitionError,
  workflowTemplateTarget,
} from "@conductor/workflow-definitions";
import { openLocalWorkflowDefinitions } from "@conductor/workflow-definitions/local";
import { z } from "zod";

export const suiteLibraryCommand = z.discriminatedUnion("name", [
  listWorkflowTemplates.extend({ name: z.literal("workflows") }),
  saveWorkflowTemplate.extend({ name: z.literal("workflow-save") }),
  workflowTemplateTarget.extend({ name: z.literal("workflow-get") }),
]);

export function openSuiteWorkflowLibrary() {
  const {
    SUITE_CONDUCTOR_DEFINITIONS_HOME: directory,
    SUITE_CONDUCTOR_IR_CLI: irCliPath,
    WORKFLOW_CATALOG_PATHS: catalogs,
    WORKFLOW_CWD: cwd,
    AIXAND_AUTH_DATABASE: database,
  } = process.env;
  if (
    !directory ||
    !irCliPath ||
    !isAbsolute(directory) ||
    !isAbsolute(irCliPath)
  )
    throw new WorkflowDefinitionError(
      "definition_unavailable",
      "Configure the Suite workflow definition registry.",
    );
  const scope = createHash("sha256")
    .update(resolve(database ?? join(homedir(), ".aixand/suite/auth/auth.db")))
    .digest("hex");
  return openLocalWorkflowDefinitions({
    directory,
    scope: `suite-workspace:${scope}`,
    irCliPath,
    catalogPaths: catalogs
      ?.split(delimiter)
      .map((path) => resolve(cwd ?? ".", path)),
  });
}

export function runSuiteWorkflowLibrary(
  command: z.infer<typeof suiteLibraryCommand>,
) {
  const store = openSuiteWorkflowLibrary();
  try {
    switch (command.name) {
      case "workflows": {
        const { name: _, ...query } = command;
        return store.library.list(query);
      }
      case "workflow-get": {
        const { name: _, ...target } = command;
        return store.library.get(target);
      }
      case "workflow-save": {
        const { name: _, ...request } = command;
        return store.library.save(request);
      }
    }
  } finally {
    store.close();
  }
}
