import { OperationJournal } from "@conductor/operations";
import { localRunnerTransport } from "@conductor/runner";
import { WorkflowControl, type WorkflowControlOptions } from "./index.js";

export function openLocalWorkflowControl(options: {
  directory: string;
  scope: string;
  humanResponder?: string;
  route: { id: string; socket: string; preserveSubmissionKeys?: boolean };
  retainedRoutes?: Readonly<
    Record<string, { socket: string; preserveSubmissionKeys?: boolean }>
  >;
  definitions?: WorkflowControlOptions["definitions"];
}) {
  const journal = new OperationJournal(options.directory);
  try {
    const route = {
      id: options.route.id,
      request: localRunnerTransport(options.route.socket),
      preserveSubmissionKeys: options.route.preserveSubmissionKeys,
    };
    const control = new WorkflowControl({
      scope: options.scope,
      humanResponder: options.humanResponder,
      route,
      journal,
      definitions: options.definitions,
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
    return { control, close: () => journal.close() };
  } catch (error) {
    journal.close();
    throw error;
  }
}
