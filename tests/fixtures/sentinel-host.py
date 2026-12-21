"""Start an isolated Sentinel HTTP instance for Conductor integration tests."""

from datetime import datetime
import json
import os
from pathlib import Path
import sys
from threading import Thread

from sentinel import Sentinel
from sentinel.api import SentinelHTTPServer


if os.environ.get("CONDUCTOR_SENTINEL_FIXTURE_LEGACY_DISPATCH_REVIEW") == "1":
    from sentinel import api

    api._ROUTES.pop(("POST", "/v1/evaluate-runner-dispatch"), None)
    api._ROUTES.pop(("POST", "/v1/evaluate-runner-subworkflow"), None)
    api._ROUTES.pop(("POST", "/v1/runner-continuation-reviews/close"), None)
    api._ROUTES.pop(("POST", "/v1/runner-dispatch-reviews/close"), None)
    api._ROUTES.pop(("POST", "/v1/runner-dispatch-reviews/advance"), None)
    api._ROUTES.pop(("POST", "/v1/runner-dispatch-reviews/bind-plan"), None)

if settings := os.environ.get("CONDUCTOR_SENTINEL_FIXTURE_CLOCK"):
    from sentinel import approvals, budgets, costs, operations, service, storage, tokens

    clock = json.loads(settings)
    before = datetime.fromisoformat(clock["before"])
    after = datetime.fromisoformat(clock["after"])
    marker = Path(clock["marker"])

    def fixture_now():
        return after if marker.exists() else before

    for module in (approvals, budgets, costs, operations, service, tokens):
        module._now = fixture_now

    def credential_now():
        if "credentialMarker" in clock and Path(clock["credentialMarker"]).exists():
            return after.isoformat(timespec="microseconds")
        return fixture_now().isoformat(timespec="microseconds")

    storage.credential_now = credential_now

sentinel = Sentinel(Path(sys.argv[1]) / "sentinel.sqlite3")
sentinel.initialize()
policy = {
    "schema_version": 1,
    "id": "conversation-quota",
    "scope": {"type": "project", "id": "fixture-project"},
    "operation": "conversation.start",
    "rules": [
        {
            "id": "fresh-quota",
            "effect": "ALLOW",
            "reason": "The target has fresh available quota.",
            "when": {
                "field": "context.quota_state",
                "op": "in",
                "value": ["available", "unlimited"],
            },
        },
        {
            "id": "deny-blocked-quota",
            "effect": "DENY",
            "reason": "Fresh available quota is required.",
            "when": {
                "not": {
                    "field": "context.quota_state",
                    "op": "in",
                    "value": ["available", "unlimited"],
                }
            },
        },
        {
            "id": "protected-model",
            "effect": "REQUIRE_APPROVAL",
            "reason": "The selected model requires operator approval.",
            "when": {"field": "context.model", "op": "eq", "value": "protected"},
        },
    ],
}
supervision_target_limit = os.environ.get("CONDUCTOR_SENTINEL_FIXTURE_SUPERVISION_TARGET_LIMIT")
shared_pool = os.environ.get("CONDUCTOR_SENTINEL_FIXTURE_SHARED_POOL")
workflow_job_queue = os.environ.get("CONDUCTOR_SENTINEL_FIXTURE_JOB_QUEUE")
estimate_age = os.environ.get("CONDUCTOR_SENTINEL_FIXTURE_ESTIMATE_AGE")
conversation_queue = os.environ.get("CONDUCTOR_SENTINEL_FIXTURE_CONVERSATION_QUEUE")
require_token_meter = os.environ.get("CONDUCTOR_SENTINEL_FIXTURE_REQUIRE_TOKEN_METER") == "1"
require_budget_recovery = os.environ.get("CONDUCTOR_SENTINEL_FIXTURE_REQUIRE_BUDGET_RECOVERY") == "1"
require_output_release = os.environ.get("CONDUCTOR_SENTINEL_FIXTURE_REQUIRE_OUTPUT_RELEASE") == "1"
output_release_facts = [
    {"field": "context.parent_attempt_id", "op": "exists"},
    {"field": "context.output_release_digest", "op": "exists"},
]
inline_continuation_scopes = [
    "workspace:verified-producers",
    "workspace:budget-restart",
    "workspace:start-rate",
    "workspace:deadline-review",
    "workspace:incident-review",
    "workspace:incident-recovered",
    "workspace:incident-hold",
    "workspace:incident-notifications",
    "workspace:saved-workloads",
]
if shared_pool:
    inline_continuation_scopes.append("workspace:shared-workflows")
if workflow_job_queue:
    inline_continuation_scopes.append("workspace:pending-budget-queue")
if estimate_age:
    inline_continuation_scopes.append("workspace:estimate-evidence")
if require_token_meter:
    inline_continuation_scopes.append("suite:token-fixture")
operation_policies = (
    *(
        {
            "id": "runner-workflow-control-" + action.replace("_", "-"),
            "operation": "runner.workflow." + action,
            "rules": [
                {
                    "id": "control",
                    "effect": effect,
                    "reason": "Fixture Runner workflow control.",
                    **({"independent_reviewer": True} if effect == "REQUIRE_APPROVAL" else {}),
                    "when": {"field": "resource_id", "op": "exists"},
                }
            ],
        }
        for action, effect in (
            ("hold", "REQUIRE_APPROVAL"),
            ("release", "ALLOW"),
            ("cancel", "REQUIRE_APPROVAL"),
            ("resume", "ALLOW" if require_budget_recovery else "DENY"),
            ("amend", "ALLOW"),
            ("enable_edits", "ALLOW"),
            ("continue", "ALLOW"),
            ("cancel_continuation", "ALLOW"),
            ("answer_human_wait", "REQUIRE_APPROVAL"),
        )
    ),
    *(
        {
            "id": "workflow-budget-recovery-" + action,
            "operation": "workflow." + action,
            "rules": [{
                "id": "review-budget-recovery",
                "effect": "REQUIRE_APPROVAL",
                "independent_reviewer": True,
                "reason": "Review recovery against the current workflow budget and owner revision.",
                "when": {"field": "context.run_decision_id", "op": "exists"},
            }],
        }
        for action in ("release", "resume", "intervention_release", "intervention_resume")
        if require_budget_recovery
    ),
    {
        "id": "delegation-report-access",
        "operation": "delegation.read_report",
        "rules": [{
            "id": "review-exact-attempt",
            "effect": "REQUIRE_APPROVAL",
            "reason": "An operator must review disclosure of the exact assignment report.",
            "independent_reviewer": True,
            "when": {"field": "context.attempt_id", "op": "exists"},
        }],
    },
    {
        "id": "delegation-status-access",
        "operation": "delegation.inspect",
        "rules": [{
            "id": "allow-assignment-status", "effect": "ALLOW",
            "reason": "Allow the scoped assignment status.",
            "when": {"field": "context.attempt_id", "op": "exists"},
        }],
    },
    {
        "id": "supervision-evidence-access",
        "operation": "supervision.read_evidence",
        "rules": [{
            "id": "review-observation-page", "effect": "REQUIRE_APPROVAL", "independent_reviewer": True,
            "reason": "An operator must approve the exact retained evidence page.",
            "when": {"field": "context.evidence_id", "op": "exists"},
        }],
    },
    {
        "id": "supervisor-evidence-access",
        "operation": "supervision.evaluation_read_evidence",
        "rules": [{
            "id": "allow-bound-evaluator", "effect": "ALLOW",
            "reason": "The bound supervisor may read its evidence.",
            "when": {"field": "context.requesting_evaluation_id", "op": "exists"},
        }],
    },
    {
        "id": "supervisor-evaluation-access",
        "operation": "supervision.read_evaluation",
        "rules": [{
            "id": "allow-evaluation-metadata", "effect": "ALLOW",
            "reason": "Allow metadata about the exact evaluation.",
            "when": {"field": "context.evaluation_id", "op": "exists"},
        }],
    },
    {
        "id": "conversation-history-access",
        "operation": "conversation.read_history",
        "rules": [{
            "id": "review-exact-history-page",
            "effect": "REQUIRE_APPROVAL",
            "reason": "An operator must review the exact history page.",
            "independent_reviewer": True,
            "when": {"field": "context.cursor", "op": "exists"},
        }],
    },
    {
        "id": "conversation-status-access",
        "operation": "conversation.inspect",
        "rules": [{
            "id": "read-owned-status",
            "effect": "ALLOW",
            "reason": "The client may read owned conversation status.",
            "when": {"field": "resource_id", "op": "exists"},
        }],
    },
    {
        "id": "conversation-queue-admission",
        "operation": "conversation.queue",
        "rules": [{
            "id": "retain-guarded-message",
            "effect": "ALLOW",
            "reason": "The message may be retained for a guarded delivery check.",
            "when": {"field": "context.queue_mode", "op": "in", "value": ["after_turn", "next_tool_completion"]},
        }],
    },
    {
        "id": "conversation-queue-dispatch-quota",
        "operation": "conversation.queue_dispatch",
        "rules": ([{
            "id": "allow-bounded-after-turn-delivery",
            "effect": "ALLOW",
            "reason": "The exact stored message has a queue grant.",
            "when": {"field": "context.queue_expires_at", "op": "exists"},
        }, {
            "id": "allow-exact-tool-completion",
            "effect": "ALLOW",
            "reason": "The worker identified the captured tool completion.",
            "when": {"field": "context.queue_tools_digest", "op": "exists"},
        }] if conversation_queue else [
            {
                "id": "queue-has-headroom",
                "effect": "ALLOW",
                "reason": "The ready queue revision has sufficient included allowance.",
                "guard": {"field": "context.quota_state", "op": "eq", "value": "available"},
                "when": {"all": [
                    {"field": "context.queue_text_digest", "op": "exists"},
                    {"field": "context.quota_allowance.remaining.percent", "op": "gte", "value": 25},
                ]},
            },
            {
                "id": "review-queued-model",
                "effect": "REQUIRE_APPROVAL",
                "reason": "The queued turn uses a model that needs review.",
                "independent_reviewer": True,
                "when": {"field": "context.model", "op": "eq", "value": "review-model"},
            },
        ]),
    },
    {
        "id": "conversation-steering",
        "operation": "conversation.steer",
        "rules": [{
            "id": "allow-exact-turn",
            "effect": "ALLOW",
            "reason": "The steering request targets an exact turn.",
            "when": {"field": "context.turn_id", "op": "exists"},
        }],
    },
    {
        "id": "conversation-send-model",
        "operation": "conversation.send",
        "rules": [
            {
                "id": "verified-turn-model",
                "effect": "ALLOW",
                "reason": "The worker reported the allowed model.",
                "when": {"field": "context.model", "op": "eq", "value": "fixture-model"},
            },
            {
                "id": "required-turn-quota",
                "effect": "DENY",
                "reason": "Configured turn quota requires fresh included allowance.",
                "when": {"not": {"field": "context.quota_state", "op": "in",
                                 "value": ["unconfigured", "available", "unlimited"]}},
            },
            {
                "id": "turn-quota-floor",
                "effect": "DENY",
                "reason": "At least 25 percent included allowance is required.",
                "guard": {"field": "context.quota_state", "op": "eq", "value": "available"},
                "when": {"field": "context.quota_allowance.remaining.percent", "op": "lt", "value": 25},
            },
        ],
    },
    {
        "id": "native-launch-headroom",
        "operation": "conversation.native_start",
        "rules": [
            {
                "id": "known-paying-connection",
                "effect": "ALLOW",
                "reason": "The selected connection reports usable allowance and a spending cap.",
                "when": {"all": [
                    {"field": "context.quota_state", "op": "in", "value": ["available", "unlimited"]},
                    {"field": "context.quota_spending_cap.state", "op": "eq", "value": "available"},
                    {"field": "context.quota_service_id", "op": "eq", "value": "openrouter"},
                ]},
            },
            {
                "id": "too-few-percentage-windows",
                "effect": "DENY",
                "reason": "The requested connection must report both percentage windows.",
                "guard": {"field": "context.quota_state", "op": "eq", "value": "available"},
                "when": {"field": "context.quota_allowance.measured_buckets.percent", "op": "lt", "value": 2},
            },
            {
                "id": "below-minimum-allowance",
                "effect": "DENY",
                "reason": "At least 25 percent is required in every applicable allowance window.",
                "guard": {"field": "context.quota_state", "op": "eq", "value": "available"},
                "when": {"field": "context.quota_allowance.remaining.percent", "op": "lt", "value": 25},
            },
            {
                "id": "below-minimum-spending-cap",
                "effect": "DENY",
                "reason": "The applicable spending cap has less than five USD remaining.",
                "when": {"field": "context.quota_spending_cap.remaining.usd", "op": "lt", "value": 5},
            },
            {
                "id": "review-low-allowance",
                "effect": "REQUIRE_APPROVAL",
                "independent_reviewer": True,
                "reason": "Review a launch whose lowest allowance is between 25 and 35 percent.",
                "guard": {"field": "context.quota_state", "op": "eq", "value": "available"},
                "when": {"field": "context.quota_allowance.remaining.percent", "op": "lt", "value": 35},
            },
        ],
    },
    *(
        {
            "id": f"automation-{operation}",
            "operation": f"automation.{operation}",
            "rules": [
                {
                    "id": f"policy-{operation}",
                    "effect": "REQUIRE_APPROVAL" if operation == "revise" else "ALLOW",
                    "reason": "Automation qualification rule.",
                    "when": condition,
                }
            ],
        }
        for operation, condition in (
            ("create", {"field": "context.concurrency", "op": "lte", "value": 2}),
            ("revise", {"field": "context.expected_revision", "op": "exists"}),
            ("disable", {"field": "context.expected_revision", "op": "exists"}),
            ("enable", {"field": "resource_id", "op": "eq", "value": "approved"}),
            ("cancel", {"field": "context.expected_revision", "op": "exists"}),
        )
    ),
    *(
        {
            "id": f"work-{operation}",
            "operation": f"work.{operation}",
            "rules": [
                {
                    "id": f"policy-{operation}",
                    "effect": "REQUIRE_APPROVAL"
                    if operation == "complete"
                    else "ALLOW",
                    "reason": "Work qualification rule.",
                    **(
                        {"guard": {"field": "context.target_kind", "op": "eq", "value": "workflow"}}
                        if operation == "run"
                        else {}
                    ),
                    "when": condition,
                }
            ],
        }
        for operation, condition in (
            (
                "run",
                {
                    "field": "context.workflow_definition_id",
                    "op": "eq",
                    "value": "report",
                },
            ),
            ("record_result", {"field": "context.execution_id", "op": "exists"}),
            ("review", {"field": "context.work_attempt_id", "op": "exists"}),
            ("report_progress", {"field": "context.percent", "op": "lte", "value": 75}),
            (
                "complete",
                {
                    "field": "context.verification_state",
                    "op": "eq",
                    "value": "verified",
                },
            ),
        )
    ),
    {
        "id": "work-dispatch-create",
        "operation": "work.dispatch.create",
        "rules": [
            {
                "id": "bounded-work-dispatch",
                "effect": "ALLOW",
                "reason": "Limit concurrent fixture dispatches.",
                "when": {"field": "context.concurrency", "op": "lte", "value": 2},
            },
        ],
    },
    {
        "id": "work-dispatch-cancel",
        "operation": "work.dispatch.cancel",
        "rules": [
            {
                "id": "review-work-dispatch-stop",
                "effect": "REQUIRE_APPROVAL",
                "reason": "Review cancellation of the exact schedule revision.",
                "when": {"field": "context.expected_revision", "op": "exists"},
            },
        ],
    },
    *(
        {
            "id": f"delegation-{operation}",
            "operation": f"delegation.{operation}",
            "rules": [
                {
                    "id": f"policy-{operation}",
                    "effect": "REQUIRE_APPROVAL" if operation == "cancel" else "ALLOW",
                    "reason": "Delegation qualification rule.",
                    "when": condition,
                }
            ],
        }
        for operation, condition in (
            (
                "assign_group",
                {"field": "context.assignment_count", "op": "lte", "value": 3},
            ),
            (
                "assign",
                {"field": "context.environment_id", "op": "eq", "value": "fixture-env"},
            ),
            ("cancel", {"field": "context.attempt_id", "op": "exists"}),
            ("reassign", {"all": [
                {"field": "context.previous_attempt_id", "op": "exists"},
                {"field": "context.previous_control_revision", "op": "exists"},
            ]}),
            ("adopt", {"field": "context.attempt_id", "op": "exists"}),
            (
                "peer_message",
                {"field": "context.message_bytes", "op": "lte", "value": 40},
            ),
            ("notify_parent", {"field": "context.carrier_message_id", "op": "exists"}),
        )
    ),
    {
        "id": "automation-resume-suspended",
        "operation": "automation.enable",
        "rules": [{
            "id": "review-exact-suspension",
            "effect": "REQUIRE_APPROVAL",
            "independent_reviewer": True,
            "reason": "Review an exact schedule suspension before re-enabling it.",
            "when": {"field": "context.suspension_occurrence_id", "op": "exists"},
        }],
    },
    {
        "id": "automation-suspend-verified-cost-overrun",
        "operation": "automation.suspend",
        "rules": [{
            "id": "allow-fixture-verified-overrun",
            "effect": "ALLOW",
            "reason": "Suspend the fixture schedule for its verified USD run overrun.",
            "guard": {"field": "context.incident_kind", "op": "eq", "value": "run_usage_exceeded"},
            "when": {"field": "context.cost_currency", "op": "eq", "value": "USD"},
        }],
    },
    {
        "id": "automation-dispatch",
        "operation": "automation.dispatch",
        "rules": [
            {
                "id": "approved-target",
                "effect": "ALLOW",
                "reason": "The fixture target may dispatch.",
                "when": {"field": "resource_id", "op": "eq", "value": "approved"},
            },
            {
                "id": "approved-timed-work",
                "effect": "ALLOW",
                "reason": "The timed Work qualification target may dispatch.",
                "when": {"all": [
                    {"field": "resource_id", "op": "in", "value": ["timed-wake", "legacy-wake"]},
                    {"field": "context.target_kind", "op": "eq", "value": "work"},
                ]},
            },
        ],
    },
    {
        "id": "automation-lineage-inspect",
        "operation": "operations.inspect",
        "rules": [{
            "id": "lineage-inspection", "effect": "ALLOW", "reason": "Verify the scheduled workflow ancestry.",
            "when": {"all": [
                {"field": "context.conductor_scope", "op": "eq", "value": "workspace:automation-event-lineage"},
                {"field": "context.operation_kind", "op": "eq", "value": "workflow"},
            ]},
        }],
    },
    {
        "id": "automation-lineage-event-read",
        "operation": "operations.events",
        "rules": [{
            "id": "lineage-fixture",
            "effect": "ALLOW",
            "reason": "Exercise the exact fixture event source.",
            "when": {"field": "context.conductor_scope", "op": "eq", "value": "workspace:automation-event-lineage"},
        }],
    },
    *(
        {
            "id": "runner-workflow-read-" + action,
            "operation": "runner.workflow." + action,
            "rules": [{
                "id": "workflow-read",
                "effect": effect,
                **({"independent_reviewer": True} if effect == "REQUIRE_APPROVAL" else {}),
                "reason": "Enforce the selected workflow read operation.",
                "when": {"field": "context.page_digest", "op": "exists"},
            }],
        }
        for action, effect in (
            ("list", "ALLOW"),
            ("runs", "ALLOW"),
            ("inspect", "ALLOW"),
            ("lookup", "ALLOW"),
            ("continuation_fingerprint", "ALLOW"),
            ("human_wait_answer_target", "ALLOW"),
            ("result", "REQUIRE_APPROVAL"),
            ("events", "REQUIRE_APPROVAL"),
        )
    ),
    {
        "id": "automation-list",
        "operation": "automation.list",
        "rules": [{
            "id": "bounded-list",
            "effect": "ALLOW",
            "reason": "Return a bounded schedule page.",
            "when": {"field": "context.limit", "op": "lte", "value": 5},
        }],
    },
    {
        "id": "automation-inspect",
        "operation": "automation.inspect",
        "rules": [{
            "id": "review-schedule-history",
            "effect": "REQUIRE_APPROVAL",
            "independent_reviewer": True,
            "reason": "Review access to the exact retained history page.",
            "when": {"field": "context.revision", "op": "gte", "value": 1},
        }],
    },
    {
        "id": "work-review-acceptance-exception",
        "operation": "work.review_acceptance_exception",
        "rules": [{
            "id": "read-exact-work-verification-target",
            "effect": "ALLOW",
            "reason": "Allow the fixture operator to read the assessed-outcome metadata.",
            "when": {"field": "context.verification_digest", "op": "exists"},
        }],
    },
    {
        "id": "work-accept-with-exception",
        "operation": "work.accept_with_exception",
        "rules": [{
            "id": "require-independent-outcome-exception-review",
            "effect": "REQUIRE_APPROVAL",
            "independent_reviewer": True,
            "reason": "Independently review the exact acceptance exception.",
            "when": {"field": "context.outcome_assessment_id", "op": "exists"},
        }],
    },
    {
        "id": "work-reopen-accepted",
        "operation": "work.reopen",
        "rules": [{
            "id": "review-privileged-reopen",
            "effect": "REQUIRE_APPROVAL",
            "independent_reviewer": True,
            "reason": "Independently review reopening the exact accepted item.",
            "when": {"field": "context.acceptance_state", "op": "eq", "value": "accepted"},
        }],
    },
    {
        "id": "work-inspect-item",
        "operation": "work.inspect_item",
        "rules": [{
            "id": "review-work-inspection",
            "effect": "REQUIRE_APPROVAL",
            "independent_reviewer": True,
            "reason": "Review access to the exact work item snapshot.",
            "when": {"field": "context.workspace_id", "op": "exists"},
        }],
    },
    {
        "id": "supervision-create",
        "operation": "supervision.create",
        "rules": [
            {
                "id": "bounded-watches",
                "effect": "ALLOW",
                "reason": "One watch per fixture monitor.",
                "when": {"field": "context.watch_count", "op": "lte", "value": 1},
            }
        ],
    },
    {
        "id": "supervision-human-delivery",
        "operation": "supervision.human_escalation",
        "rules": [{
            "id": "allow-primary-human-delivery",
            "effect": "ALLOW",
            "reason": "The fixture supervisor can notify its primary recipient.",
            "when": {"field": "context.action", "op": "eq", "value": "human_escalation"},
        }],
    },
    {
        "id": "supervision-human-fallback",
        "operation": "supervision.human_escalation_fallback",
        "rules": [{
            "id": "review-exact-carrier-fallback",
            "effect": "REQUIRE_APPROVAL",
            "independent_reviewer": True,
            "reason": "An operator reviews the separate fallback disclosure.",
            "when": {"field": "context.fallback_recipient", "op": "eq", "value": "incident-backup"},
        }],
    },
    {
        "id": "supervision-evaluate",
        "operation": "supervision.evaluate",
        "rules": [
            {
                "id": "fixture-evaluation",
                "effect": "ALLOW",
                "reason": "The monitor may open an evaluation.",
                "when": {"field": "context.evaluation_id", "op": "exists"},
            }
        ],
    },
    {
        "id": "supervision-workflow-intervention",
        "operation": "supervision.workflow_intervention",
        "rules": [
            {
                "id": "first-workflow-intervention",
                "effect": "ALLOW",
                "reason": "Only the first recorded intervention may reach the workflow owner.",
                "when": {"all": [
                    {"field": "context.workflow_intervention_number", "op": "lte", "value": int(supervision_target_limit or "1")},
                    {"field": "context.target_intervention_number", "op": "lte", "value": int(supervision_target_limit or "1")},
                ]},
            }
        ],
    },
    *(
        {
            "id": "supervision-" + action,
            "operation": "supervision." + action,
            "rules": [{
                "id": "current-monitor",
                "effect": "ALLOW",
                "reason": "Require the current generation and retained mandate.",
                "when": {"all": [
                    {"field": "context.generation", "op": "gte", "value": 1},
                    {"field": "context.mandate_digest", "op": "exists"},
                ]},
            }],
        }
        for action in ("pause", "resume")
    ),
    {
        "id": "supervision-cancel",
        "operation": "supervision.cancel",
        "rules": [
            {
                "id": "review-monitor-cancel",
                "effect": "REQUIRE_APPROVAL",
                "reason": "Operator review is required.",
                "when": {"field": "resource_id", "op": "exists"},
            }
        ],
    },
    {
        "id": "runner-binding-effect-admission",
        "operation": "runner.binding.invoke",
        "rules": [
            {
                "id": "allow-graph-chat-binding",
                "effect": "ALLOW",
                "reason": "Authorize the graph chat invocation before checking each owner attempt.",
                "when": {"field": "context.binding_id", "op": "eq", "value": "aixand.project.chat"},
            },
            {
                "id": "review-verifier-binding",
                "effect": "REQUIRE_APPROVAL",
                "independent_reviewer": True,
                "reason": "Review this exact verifier invocation before running it.",
                "when": {"all": [
                    {"field": "context.binding_id", "op": "eq", "value": "verifier.verify"},
                    {"field": "context.invocation_id", "op": "eq", "value": "verify"},
                ]},
            },
        ],
    },
    {
        "id": "runner-graph-chat-admission",
        "operation": "runner.graph.chat.start",
        "rules": [
            {
                "id": "allow-first-graph-chat-attempt",
                "effect": "ALLOW",
                "reason": "A fresh graph chat attempt needs its own permission.",
                "when": {"field": "context.attempt_ordinal", "op": "eq", "value": 1},
            },
        ],
    },
    {
        "id": "runner-graph-publish-admission",
        "operation": "runner.graph.publish",
        "rules": [
            {
                "id": "review-graph-failure-delivery",
                "effect": "REQUIRE_APPROVAL",
                "independent_reviewer": True,
                "reason": "Review delivery to this exact graph origin.",
                "when": {"all": [
                    {"field": "context.origin_chat", "op": "eq", "value": "00000000-0000-4000-8000-000000000011"},
                    {"field": "context.delivery_is_failure", "op": "eq", "value": True},
                ]},
            },
        ],
    },
    {
        "id": "runner-chat-start-admission",
        "operation": "runner.chat.start",
        "rules": [
            {
                "id": "allow-review-stage",
                "effect": "ALLOW",
                "reason": "Authorize the scoped review stage.",
                "when": {"field": "context.invocation_id", "op": "eq", "value": "review"},
            },
        ],
    },
    {
        "id": "runner-chat-publish-admission",
        "operation": "runner.chat.publish",
        "rules": [
            {
                "id": "allow-origin-delivery",
                "effect": "ALLOW",
                "reason": "Authorize delivery to the scoped origin.",
                "when": {"field": "context.origin_chat", "op": "eq", "value": "00000000-0000-4000-8000-000000000010"},
            },
        ],
    },
    {
        "id": "runner-subworkflow-admission",
        "operation": "runner.subworkflow.admit",
        "rules": [
            {
                "id": "review-child",
                "effect": "REQUIRE_APPROVAL",
                "independent_reviewer": True,
                "reason": "Review the exact prepared child before admitting it.",
                "when": {"field": "context.definition_id", "op": "eq", "value": "review-child"},
            },
            {
                "id": "allow-mapped-child",
                "effect": "ALLOW",
                "reason": "Admit allowed items of the mapped child definition.",
                "when": {"field": "context.definition_id", "op": "eq", "value": "mapped-child"},
            },
            {
                "id": "allow-budget-child",
                "effect": "ALLOW",
                "reason": "Use a separate job budget for the exact child.",
                "when": {"field": "context.definition_id", "op": "eq", "value": "budget-child"},
            },
            {
                "id": "limit-mapped-descendants",
                "effect": "DENY",
                "reason": "Deny the second mapped child and prevent later items.",
                "when": {"all": [
                    {"field": "context.definition_id", "op": "eq", "value": "mapped-child"},
                    {"field": "context.admitted_descendants", "op": "gte", "value": 1},
                ]},
            },
        ],
    },
    {
        "id": "runner-continuation-admission",
        "operation": "runner.continuation.admit",
        "rules": [
            *([{
                "id": "deny-unbound-continuation-output",
                "effect": "DENY",
                "reason": "The continuation must bind its producing attempt and verified output handoff.",
                "when": {"not": {"all": output_release_facts}},
            }] if require_output_release else []),
            {
                "id": "deny-inline-continuation-child",
                "effect": "DENY",
                "reason": "This fixture denies new continuation child materialization.",
                "when": {"all": [
                    {"field": "context.target_format", "op": "eq", "value": "inline"},
                    {"not": {"field": "context.conductor_scope", "op": "in", "value": inline_continuation_scopes}},
                ]},
            },
            {
                "id": "allow-incident-continuation",
                "effect": "ALLOW",
                "reason": "Run an inline continuation in an approved fixture scope.",
                "when": {"field": "context.conductor_scope", "op": "in", "value": inline_continuation_scopes},
            },
            {
                "id": "allow-prepared-continuation-child",
                "effect": "ALLOW",
                "reason": "Admit the approved continuation definition.",
                "when": {"field": "context.definition_id", "op": "eq", "value": "allowed-continuation"},
            },
            {
                "id": "review-prepared-continuation-child",
                "effect": "REQUIRE_APPROVAL",
                "independent_reviewer": True,
                "reason": "Review the exact continuation registration.",
                "when": {"field": "context.definition_id", "op": "eq", "value": "review-continuation"},
            },
        ],
    },
    {
        "id": "workflow-budget",
        "operation": "job.run",
        "rules": [
            {
                "id": "review-standalone-root",
                "effect": "REQUIRE_APPROVAL",
                "independent_reviewer": True,
                "reason": "Review this standalone workflow budget.",
                "guard": {"field": "context.conductor_scope", "op": "exists"},
                "when": {
                    "field": "context.conductor_scope",
                    "op": "eq",
                    "value": "workspace:review-standalone-budget",
                },
            },
            {
                "id": "review-control-fixture-root",
                "effect": "REQUIRE_APPROVAL",
                "independent_reviewer": True,
                "reason": "Keep the workflow control fixture queued until reviewed.",
                "guard": {"field": "context.owner_route", "op": "exists"},
                "when": {
                    "field": "context.owner_route",
                    "op": "eq",
                    "value": "fixture-controlled-root",
                },
            },
            {
                "id": "review-published-root-job",
                "effect": "REQUIRE_APPROVAL",
                "independent_reviewer": True,
                "reason": "Review this exact root job before it starts.",
                "guard": {"field": "context.definition_id", "op": "exists"},
                "when": {
                    "field": "context.definition_id",
                    "op": "in",
                    "value": ["review-root", "suite-root"],
                },
            },
            {
                "id": "allow-job",
                "effect": "ALLOW",
                "reason": "Fixture workflow allocation.",
                "when": {
                    "field": "context.conductor_operation",
                    "op": "eq",
                    "value": "workflow.submit",
                },
            },
        ],
    },
    {
        "id": "workflow-usage-extension",
        "operation": "job.budget.extend",
        "rules": [
            {
                "id": "review-workflow-extension",
                "effect": "REQUIRE_APPROVAL",
                "independent_reviewer": True,
                "reason": "Review the exact running job's additional usage.",
                "when": {
                    "field": "context.budget_operation",
                    "op": "in",
                    "value": ["job.run", "runner.child.run"] if require_budget_recovery else ["job.run"],
                },
            },
        ],
    },
    {
        "id": "runner-child-budget",
        "operation": "runner.child.run",
        "rules": [
            *([{
                "id": "deny-unbound-continuation-budget",
                "effect": "DENY",
                "reason": "The continuation budget must bind its verified output handoff.",
                "when": {"all": [
                    {"field": "context.conductor_operation", "op": "eq", "value": "runner.continuation.admit"},
                    {"not": {"all": output_release_facts}},
                ]},
            }] if require_output_release else []),
            {
                "id": "allow-runner-child-budget",
                "effect": "ALLOW",
                "reason": "Authorize project capacity for a Runner-created child.",
                "when": {"field": "context.conductor_operation", "op": "in", "value": ["runner.subworkflow.admit", "runner.continuation.admit"]},
            },
            {
                "id": "review-first-child-budget",
                "effect": "REQUIRE_APPROVAL",
                "independent_reviewer": True,
                "reason": "Review the first mapped child's separate budget.",
                "when": {"all": [
                    {"field": "context.conductor_scope", "op": "in",
                     "value": [
                         "workspace:budget-restart",
                         "workspace:budget-queued-review-cancellation",
                         "workspace:budget-queued-review-expiry",
                     ]},
                    {"field": "context.conductor_operation", "op": "eq", "value": "runner.subworkflow.admit"},
                    {"field": "context.item_index", "op": "eq", "value": 0},
                ]},
            },
        ],
    },
    *(
        {
            "id": "workflow-deadline-" + action,
            "operation": "workflow.deadline_" + action,
            "rules": [{
                "id": "review-deadline-action",
                "effect": "REQUIRE_APPROVAL",
                "independent_reviewer": True,
                "reason": "Review the exact run before acting on its elapsed runtime limit.",
                "when": {"field": "context.conductor_scope", "op": "eq", "value": "workspace:deadline-review"},
            }],
        }
        for action in ("cancel", "hold")
    ),
    {
        "id": "workflow-deadline-notify",
        "operation": "workflow.deadline_notify",
        "rules": [{
            "id": "review-deadline-notice",
            "effect": "REQUIRE_APPROVAL",
            "independent_reviewer": True,
            "reason": "Review the exact wall-time deadline notice before delivery.",
            "when": {"field": "context.recipient", "op": "eq", "value": "incident-operator"},
        }],
    },
    *(
        {
            "id": "workflow-usage-" + action,
            "operation": "workflow.usage_" + action,
            "rules": [{
                "id": "usage-incident-" + action,
                "effect": "REQUIRE_APPROVAL",
                "independent_reviewer": True,
                "reason": "Review the exact workflow usage incident.",
                "when": {"field": "context.usage_detected_at", "op": "exists"},
            }],
        }
        for action in ("hold", "cancel", "notify")
    ),
    {
        "id": "workflow-incident-notify",
        "operation": "workflow.incident_notify",
        "rules": [
            {
                "id": "review-operator-notice",
                "effect": "REQUIRE_APPROVAL",
                "independent_reviewer": True,
                "reason": "Review the exact incident notification before delivery.",
                "when": {"field": "context.recipient", "op": "eq", "value": "incident-operator"},
            }
        ],
    },
    {
        "id": "carrier-incident-operator",
        "operation": "carrier.message.send",
        "rules": [
            {
                "id": "review-carrier-delivery",
                "effect": "REQUIRE_APPROVAL",
                "independent_reviewer": True,
                "reason": "Review the exact mailbox effect.",
                "when": {"all": [
                    {"field": "context.sender", "op": "eq", "value": "incident-source"},
                    {"field": "context.recipient", "op": "eq", "value": "incident-operator"},
                ]},
            }
        ],
    },
    {
        "id": "workflow-incident-cancel",
        "operation": "workflow.incident_cancel",
        "rules": [
            {
                "id": "protect-incident-cancellation",
                "effect": "REQUIRE_APPROVAL",
                "independent_reviewer": True,
                "reason": "Review cancellation of this exact stalled attempt.",
                "when": {"field": "context.conductor_scope", "op": "eq", "value": "workspace:incident-review"},
            },
            {
                "id": "allow-fixture-action",
                "effect": "ALLOW",
                "reason": "Exercise recovered telemetry before dispatch.",
                "when": {"field": "context.conductor_scope", "op": "eq", "value": "workspace:incident-recovered"},
            },
        ],
    },
    {
        "id": "workflow-incident-hold",
        "operation": "workflow.incident_hold",
        "rules": [
            {
                "id": "hold-stalled-workflow",
                "effect": "ALLOW",
                "reason": "Hold future dispatch in this qualification workflow.",
                "when": {"field": "context.conductor_scope", "op": "eq", "value": "workspace:incident-hold"},
            },
        ],
    },
    {
        "id": "workflow-answer",
        "operation": "workflow.answer_human_wait",
        "rules": [
            {
                "id": "fixture-answer",
                "effect": "ALLOW",
                "reason": "The qualified responder may answer.",
                "when": {"field": "resource_id", "op": "exists"},
            },
            {
                "id": "review-protected-answer",
                "effect": "REQUIRE_APPROVAL",
                "independent_reviewer": True,
                "reason": "An independent reviewer must approve this exact response.",
                "when": {"field": "context.conductor_scope", "op": "eq", "value": "workspace:approved-human-wait"},
            },
        ],
    },
    {
        "id": "workflow-read-failed-chat-fixture",
        "operation": "workflow.read_failed_chat_effect",
        "rules": [{
            "id": "allow-exact-chat-receipt",
            "effect": "ALLOW",
            "reason": "Read the exact fixture attempt and invocation.",
            "when": {"field": "context.invocation_id", "op": "eq", "value": "review"},
        }],
    },
    {
        "id": "workflow-compensation-fixture",
        "operation": "workflow.compensate",
        "rules": [
            {"id": "fixture-allow-without-review", "effect": "ALLOW",
             "reason": "Verify that an allow alone cannot authorize compensation.",
             "when": {"field": "context.definition.definitionId", "op": "eq", "value": "unreviewed-compensation"}},
            {"id": "review-pinned-failed-chat", "effect": "REQUIRE_APPROVAL", "independent_reviewer": True,
             "reason": "Independently review the compensating workflow.",
             "guard": {"field": "context.failed_effect.owner_task_id", "op": "exists"},
             "when": {"all": [
                 {"field": "context.failed_effect.owner_task_id", "op": "eq", "value": "failed-owner-task"},
                 {"not": {"field": "context.definition.definitionId", "op": "eq", "value": "unreviewed-compensation"}},
             ]}},
            {"id": "review-refused-publication", "effect": "REQUIRE_APPROVAL", "independent_reviewer": True,
             "reason": "Independently review compensation for the exact refused publication.",
             "when": {"field": "context.failed_effect.operation", "op": "eq", "value": "carrier.human.deliver"}},
        ],
    },
    {
        "id": "workflow-submit",
        "operation": "workflow.submit",
        "rules": [
            {
                "id": "allow-submit",
                "effect": "ALLOW",
                "reason": "Fixture workflow admission.",
                "when": {"field": "resource_id", "op": "exists"},
            },
            {
                "id": "deny-workflow",
                "effect": "DENY",
                "reason": "This workflow key is protected.",
                "when": {
                    "field": "resource_id",
                    "op": "eq",
                    "value": "denied-workflow",
                },
            },
        ],
    },
    {
        "id": "workflow-continue",
        "operation": "workflow.continue",
        "rules": [{
            "id": "allow-exact-deferred-target",
            "effect": "ALLOW",
            "reason": "Allow registration for the published continuation fixture.",
            "guard": {"field": "context.definition.definitionId", "op": "exists"},
            "when": {
                "field": "context.definition.definitionId",
                "op": "eq",
                "value": "continuation-target",
            },
        }, {
            "id": "allow-saved-deferred-target",
            "effect": "ALLOW",
            "reason": "Allow the exact saved continuation reference in the workload fixture.",
            "guard": {"field": "context.saved_workflow_reference.schema", "op": "exists"},
            "when": {"all": [
                {"field": "context.conductor_scope", "op": "eq", "value": "workspace:saved-workloads"},
                {"field": "context.saved_workflow_reference.schema", "op": "eq", "value": "aixand.saved-workflow-ref/v1"},
            ]},
        }],
    },
    {
        "id": "workflow-definition-publication",
        "operation": "workflow.definition.publish",
        "rules": [
            {
                "id": "review-definition",
                "effect": "REQUIRE_APPROVAL",
                "reason": "Review the canonical revision before publishing.",
                "when": {"field": "resource_id", "op": "exists"},
            },
        ],
    },
    {
        "id": "operations-metadata",
        "operation": "operations.list",
        "rules": [
            {
                "id": "allow-workflow-list",
                "effect": "ALLOW",
                "reason": "Read workflow metadata, scoped by operation kind.",
                "when": {"field": "context.requested_kind", "op": "eq", "value": "workflow"},
            },
        ],
    },
    {
        "id": "operations-result",
        "operation": "operations.result",
        "rules": [
            {
                "id": "review-runner-result",
                "effect": "REQUIRE_APPROVAL",
                "reason": "Review access to the exact result and page.",
                "when": {"field": "context.owner_route_id", "op": "eq", "value": "fixture:runner"},
            },
        ],
    },
    {
        "id": "workflow-definition-retirement",
        "operation": "workflow.definition.retire",
        "rules": [
            {
                "id": "review-retirement",
                "effect": "REQUIRE_APPROVAL",
                "reason": "Review the exact workflow revision before retiring it.",
                "independent_reviewer": True,
                "when": {"field": "resource_id", "op": "eq", "value": "reviewed"},
            },
        ],
    },
    {
        "id": "workflow-definition-list",
        "operation": "workflow.definition.list",
        "rules": [
            {
                "id": "list-reviewed-definition",
                "effect": "ALLOW",
                "reason": "List only the reviewed definition.",
                "when": {"field": "context.definition_id", "op": "eq", "value": "reviewed"},
            },
        ],
    },
    {
        "id": "workflow-definition-read",
        "operation": "workflow.definition.read",
        "rules": [
            {
                "id": "read-reviewed-definition",
                "effect": "ALLOW",
                "reason": "Read only the reviewed definition.",
                "when": {"field": "resource_id", "op": "eq", "value": "reviewed"},
            },
        ],
    },
    {
        "id": "workflow-cancel",
        "operation": "workflow.cancel",
        "rules": [
            {
                "id": "review-cancel",
                "effect": "REQUIRE_APPROVAL",
                "reason": "Operator review is required.",
                "when": {"field": "resource_id", "op": "exists"},
            },
        ],
    },
    *(
        {
            "id": "supervision-target-" + action,
            "operation": "supervision." + action,
            "rules": [{
                "id": "bounded-target-interventions",
                "effect": "ALLOW",
                "reason": "The shared target budget permits this intervention.",
                "when": {
                    "field": "context.target_intervention_number",
                    "op": "lte",
                    "value": int(supervision_target_limit),
                },
            }],
        }
        for action in ("follow_up", "steer", "queue", "work_reassignment", "reassign_delegation", "cancel_delegation")
        if supervision_target_limit is not None
    ),
)
if os.environ.get("CONDUCTOR_SENTINEL_FIXTURE_NOTICE_REFERENCE") == "1":
    from importlib.resources import files

    notice = json.loads(files("sentinel").joinpath("examples", "incident-reference.json").read_text())
    notice["scope"]["id"] = "fixture-project"
    for kind in ("incident", "deadline", "usage"):
        operation_policies += ({**notice, "id": "reference-" + kind, "operation": f"workflow.{kind}_notify"},)

if os.environ.get("CONDUCTOR_SENTINEL_FIXTURE_CONTROL_HANDOFF") == "1":
    from importlib.resources import files

    handoff = json.loads(files("sentinel").joinpath("examples", "supervision-control-handoff.json").read_text())
    handoff["scope"]["id"] = "fixture-project"
    operation_policies += (handoff,)

if os.environ.get("CONDUCTOR_SENTINEL_FIXTURE_INTERVENTION_REVIEW") == "1":
    from importlib.resources import files

    template = files("sentinel").joinpath("examples", "supervision-intervention-loop.json").read_text()
    for action, allowed in {
        "workflow_intervention": ["hold", "release", "resume"],
        "reassign_delegation": ["reassign_delegation"],
        "cancel_delegation": ["cancel_delegation"],
        "work_reassignment": ["work_reassignment"],
        "follow_up": ["follow_up"], "queue": ["queue"], "steer": ["steer"],
    }.items():
        loop = json.loads(template)
        loop["scope"]["id"] = "fixture-project"
        for rule in loop["rules"]:
            if rule["id"] == "review-repeat":
                actor, controls = rule["when"]["all"][1:]
            elif rule["id"] == "stop-unreviewed-repeats":
                actor, controls = rule["when"]["all"][1]["not"]["all"]
            else:
                continue
            actor["value"], controls["value"] = "fixture-actor", allowed
        operation_policies += ({**loop, "id": "review-loop-" + action, "operation": "supervision." + action},)

if os.environ.get("CONDUCTOR_SENTINEL_FIXTURE_FREQUENCY") == "1":
    from importlib.resources import files

    frequency = json.loads(files("sentinel").joinpath("examples", "supervision-frequency.json").read_text())
    frequency["scope"]["id"] = "fixture-project"
    for action in ("create", "revise", "spawn_child", "create_work_escalation", "resume"):
        operation_policies += ({**frequency, "id": "frequency-" + action, "operation": "supervision." + action},)

if watch_json := os.environ.get("CONDUCTOR_SENTINEL_FIXTURE_WATCH"):
    from importlib.resources import files

    selection = json.loads(watch_json)
    watch_policy = json.loads(files("sentinel").joinpath("examples", "supervision-watch.json").read_text())
    watch_policy["scope"]["id"] = "fixture-project"
    actor, scope, resources = watch_policy["rules"][0]["when"]["not"]["all"]
    actor["value"], scope["value"], resources["value"] = "fixture-actor", selection["scope"], selection["targets"]
    operation_policies += (watch_policy,)

if replay_json := os.environ.get("CONDUCTOR_SENTINEL_FIXTURE_REPLAY"):
    from importlib.resources import files

    selection = json.loads(replay_json)
    replay_policy = json.loads(files("sentinel").joinpath("examples", "supervision-replay.json").read_text())
    replay_policy["scope"]["id"] = "fixture-project"
    actor, scope, disclosure, target, span = replay_policy["rules"][0]["when"]["not"]["all"]
    actor["value"], scope["value"] = "fixture-actor", selection["scope"]
    disclosure["value"], target["value"] = selection["disclosure"], selection["target"]
    span["value"] = selection.get("span", span["value"])
    operation_policies += (replay_policy,)

if mandate_scope := os.environ.get("CONDUCTOR_SENTINEL_FIXTURE_MANDATE_SCOPE"):
    from importlib.resources import files

    admission = json.loads(files("sentinel").joinpath("examples", "supervision-create.json").read_text())
    admission["scope"]["id"] = "fixture-project"
    owner, scope, _ = admission["rules"][0]["when"]["any"]
    owner["not"]["value"] = "fixture-actor"
    scope["not"]["value"] = mandate_scope
    operation_policies = tuple(p for p in operation_policies if p["operation"] != "supervision.create")
    operation_policies += (admission, {
        **admission, "id": "mandate-admission-revise", "operation": "supervision.revise",
        "rules": admission["rules"][:1],
    })

if os.environ.get("CONDUCTOR_SENTINEL_FIXTURE_MANDATE_REVIEW") == "1":
    from importlib.resources import files

    revision_policy = json.loads(files("sentinel").joinpath("examples", "supervision-revise.json").read_text())
    revision_policy["scope"]["id"] = "fixture-project"
    for rule in revision_policy["rules"]:
        rule.get("guard", rule["when"])["value"] = "fixture-actor"
    revision_draft = sentinel.save_draft(revision_policy)
    sentinel.publish(revision_policy["id"], expected_generation=revision_draft["draft_generation"])

if os.environ.get("CONDUCTOR_SENTINEL_FIXTURE_WORKER_ROUTE") == "1":
    from importlib.resources import files

    sentinel.set_delegation_provider_starts(
        "fixture-project", window_seconds=300,
        max_starts=0 if os.environ.get("CONDUCTOR_SENTINEL_FIXTURE_WORKER_FULL") == "1"
        else int(os.environ.get("CONDUCTOR_SENTINEL_FIXTURE_WORKER_STARTS", "1")),
        reason="Exercise the shared provider start window on reviewed workers.",
    )
    route = json.loads(files("sentinel").joinpath("examples/runner-worker-route.json").read_text())
    if os.environ.get("CONDUCTOR_SENTINEL_FIXTURE_NATIVE_WORKER") == "1":
        route["operation"] = "runner.chat.worker.place"
    operation_policies += (
        dict(id="allow-test-placement", operation="runner.workflow.place", rules=[dict(
            id="place", effect="ALLOW", reason="Use the reviewed test installation.",
            when=dict(field="context.runner_placement", op="eq", value="native-staging"))]),
        {field: route[field] for field in ("id", "operation", "rules")},
    )
    if os.environ.get("CONDUCTOR_SENTINEL_FIXTURE_WORKER_QUOTA") == "1":
        floors = ["runner-openrouter-quota"]
        if os.environ.get("CONDUCTOR_SENTINEL_FIXTURE_WORKER_CREDITS") == "1":
            floors.append("runner-openrouter-credits")
        for name in floors:
            floor = json.loads(files("sentinel").joinpath("examples", name + ".json").read_text())
            floor["operation"] = route["operation"]
            operation_policies += ({field: floor[field] for field in ("id", "operation", "rules")},)
    if os.environ.get("CONDUCTOR_SENTINEL_FIXTURE_CAPTURE_QUOTA") == "1":
        quota_policies = ["runner-capture-quota", "openrouter-completion-quota"]
        if os.environ.get("CONDUCTOR_SENTINEL_FIXTURE_CAPTURE_CREDITS") == "1":
            quota_policies.extend(["runner-capture-credits", "openrouter-completion-credits"])
        for file in quota_policies:
            floor = json.loads(files("sentinel").joinpath("examples", file + ".json").read_text())
            if file.startswith("runner-capture-"):
                floor["operation"] = route["operation"]
            operation_policies += ({field: floor[field] for field in ("id", "operation", "rules")},)
    if os.environ.get("CONDUCTOR_SENTINEL_FIXTURE_WORKER_TOOLS") == "1":
        tools = json.loads(files("sentinel").joinpath("examples/runner-worker-tools.json").read_text())
        tools["operation"] = route["operation"]
        operation_policies += ({field: tools[field] for field in ("id", "operation", "rules")},)

for document in (
    policy,
    *(
        {"schema_version": 1, "scope": policy["scope"], **workflow_policy}
        for workflow_policy in operation_policies
    ),
):
    draft = sentinel.save_draft(document)
    sentinel.publish(document["id"], expected_generation=draft["draft_generation"])
sentinel.set_job_limit("fixture-project", int(os.environ.get("CONDUCTOR_SENTINEL_FIXTURE_JOB_LIMIT", "1")))
if estimate_age:
    sentinel.set_estimate_evidence(
        "fixture-project", int(estimate_age), {"fixture-meter": ["plan"]},
        reason="Require independently attested estimates in this fixture.",
    )
if workflow_job_queue:
    job_queue = json.loads(workflow_job_queue)
    sentinel.set_job_queue(
        "fixture-project", job_queue["limit"], job_queue["timeout"], 0, 60,
        reason="Qualify pending workflow budgets",
    )
if conversation_queue:
    queue = json.loads(conversation_queue)
    sentinel.set_conversation_queue("fixture-project", queue["limit"], queue["timeout"],
                                    reason="Qualify bounded conversation queues")
peer = None
if shared_pool:
    pool = json.loads(shared_pool)
    peer_id = "fixture-peer-project"
    sentinel.set_job_pool(
        "shared-workflows", pool["limit"],
        {"fixture-project": 0, peer_id: pool["peerGuarantee"]},
        reason="Qualify shared workflow capacity across projects",
    )
    if slots := pool.get("emergencySlots"):
        sentinel.set_emergency_reserve(
            "shared-workflows", slots, ["fixture-project"], ["fixture-reviewer"],
            reason="Qualify exact emergency workflow admission",
        )
    for template in operation_policies:
        if template["operation"] not in {
            "job.run", "runner.child.run", "runner.continuation.admit",
            "automation.create", "automation.dispatch",
        }:
            continue
        document = {
            **template,
            "schema_version": 1,
            "id": "peer-" + template["id"],
            "scope": {"type": "project", "id": peer_id},
        }
        draft = sentinel.save_draft(document)
        sentinel.publish(document["id"], expected_generation=draft["draft_generation"])
    peer = sentinel.issue_credential(peer_id, "fixture-actor", "client")["token"]
for limit in json.loads(os.environ.get("CONDUCTOR_SENTINEL_FIXTURE_START_RATES", "[]")):
    sentinel.set_start_rate(
        "fixture-project", limit["scope"], limit["window"], limit["max"], target=limit.get("target"),
    )
if deadline := os.environ.get("CONDUCTOR_SENTINEL_FIXTURE_RUN_DEADLINE"):
    sentinel.set_run_deadline(
        "fixture-project", int(deadline),
        warning_seconds=int(os.environ["CONDUCTOR_SENTINEL_FIXTURE_RUN_WARN_BEFORE"]),
    )
if grace := os.environ.get("CONDUCTOR_SENTINEL_FIXTURE_INCIDENT_GRACE"):
    sentinel.set_incident_grace(int(grace))
if len(sys.argv) > 2:
    sentinel.set_daily_token_budget("fixture-project", int(sys.argv[2]))
    mode = "require_estimate" if os.environ.get("CONDUCTOR_SENTINEL_FIXTURE_REQUIRE_TOKEN_ESTIMATE") == "1" else "enforce"
    sentinel.set_usage_admission("fixture-project", "tokens", mode)
if cost_limit := os.environ.get("CONDUCTOR_SENTINEL_FIXTURE_COST_LIMIT"):
    sentinel.set_daily_cost_budget("fixture-project", "USD", cost_limit)
    sentinel.set_usage_admission("fixture-project", "cost", "enforce")
if period_budget := os.environ.get("CONDUCTOR_SENTINEL_FIXTURE_PERIOD_BUDGET"):
    budget = json.loads(period_budget)
    if budget["metric"] == "cost" and not cost_limit:
        sentinel.set_daily_cost_budget("fixture-project", "USD")
    if billing := budget.get("billing"):
        sentinel.add_billing_period(
            "fixture-project", billing["id"], billing["startsOn"], billing["endsBefore"],
            reason="Fixture billing window",
        )
    sentinel.set_usage_period_budget(
        "fixture-project", budget["period"], budget["metric"], budget["limit"],
        reason="Fixture period allocation",
    )
if require_token_meter:
    sentinel.set_token_meter_requirement("fixture-project", required=True)
if require_budget_recovery:
    sentinel.budget_recovery_requirement("fixture-project", enabled=True)
if usage_guard := os.environ.get("CONDUCTOR_SENTINEL_FIXTURE_RUN_USAGE_GUARD"):
    sentinel.set_run_usage_guard("fixture-project", usage_guard, True)
registered_turns = os.environ.get("CONDUCTOR_SENTINEL_FIXTURE_TURN_CLAIMS") == "1"
attested_turns = os.environ.get("CONDUCTOR_SENTINEL_FIXTURE_TURN_ATTESTOR") == "1"
if attested_turns and not registered_turns:
    raise ValueError("Turn attestation requires registered workflow services")
registered_generations = os.environ.get("CONDUCTOR_SENTINEL_FIXTURE_GENERATION_CLAIMS") == "1"
if registered_turns and registered_generations:
    raise ValueError("Use separate Codex and OpenRouter meter identities")
registered_workflow = registered_turns or registered_generations
if registered_workflow:
    worker_api, worker_operations = [], []
    if os.environ.get("CONDUCTOR_SENTINEL_FIXTURE_WORKER_ROUTE") == "1":
        worker_api = ["getOwnApprovalStatus", "reserveConversationProviderStart",
                      "confirmConversationProviderStart", "releaseUnsubmittedConversationProviderStart"]
        worker_operations = ["runner.workflow.place", "runner.chat.worker.place"
                             if os.environ.get("CONDUCTOR_SENTINEL_FIXTURE_NATIVE_WORKER") == "1"
                             else "runner.graph.worker.place"]
    sentinel.register_service({
        "schema_version": 1, "project_id": "fixture-project", "service_id": "stage-owner",
        "actor_id": "fixture-actor", "role": "client",
        "api_operations": [
            "evaluate", "evaluateRunnerBudgetAdmission", "evaluateWorkflowAdmission", "ingestEvent", "showRun",
            "checkRunDispatchBudget", "issueRunDispatchGrant", "authorizeWorkflowDisclosure",
            "closeRunnerContinuationReview", "closeRunnerBudgetAdmission", *worker_api,
        ],
        "owners": [{
            "scope": "suite:token-fixture", "route": "suite-graph",
            "operations": ["job.run", "runner.child.run", "workflow.submit", "runner.continuation.admit",
                           *worker_operations],
        }],
    }, operator_id="fixture-admin")
    stage_routes = [{"scope": "suite:token-fixture", "route": "suite-graph",
                     "operations": ["job.run", "runner.child.run"]}]
    if attested_turns:
        sentinel.register_service({
            "schema_version": 1, "project_id": "fixture-project", "service_id": "stage-verifier",
            "actor_id": "fixture-verifier", "role": "meter", "report_for": ["stage-owner"],
            "api_operations": ["attestWorkflowTurn"], "token_sources": ["workflow_stage"], "owners": stage_routes,
        }, operator_id="fixture-admin")
        verifier = sentinel.issue_credential(
            "fixture-project", "fixture-verifier", "meter", service_id="stage-verifier"
        )
    sentinel.register_service({
        "schema_version": 1, "project_id": "fixture-project", "service_id": "stage-meter",
        **({"turn_attestor": "stage-verifier"} if attested_turns else {}),
        "actor_id": "fixture-meter", "role": "meter", "report_for": ["stage-owner"], "owners": stage_routes,
        "api_operations": [
            "qualifyWorkflowTokenMeter", "bindConductorJobMetering", "expectWorkflowTokenSource",
            "skipWorkflowTokenSource", "recordTokenCheckpoint", "recordTokenGap",
            *(["registerWorkflowCostSource", "recordCost", "reconcileOpenRouterCompletionCharge",
               "releaseUnsubmittedOpenRouterCompletion", "recordOpenRouterRejection"] if registered_generations else []),
        ],
        "token_sources": ["workflow_stage"],
        **({"require_generation_claim": True, "cost_sources": ["workflow_stage", "openrouter_completion"]}
           if registered_generations else {"require_turn_claim": True}),
    }, operator_id="fixture-admin")
client = sentinel.issue_credential(
    "fixture-project", "fixture-actor", "client", service_id="stage-owner" if registered_workflow else None
)
next_client = None
if settings and clock.get("rotateClient"):
    next_client = sentinel.rotate_credential(client["id"], at=clock["after"])["token"]
operator = sentinel.issue_credential("fixture-project", "fixture-reviewer", "operator")
meter = sentinel.issue_credential(
    "fixture-project", "fixture-meter", "meter", service_id="stage-meter" if registered_workflow else None
)
if guard_marker := os.environ.get("CONDUCTOR_SENTINEL_FIXTURE_CLOCK_GUARD"):
    from datetime import timedelta
    from sentinel import clock_bounds

    wall_time = clock_bounds._utc

    def stepped_utc():
        return wall_time() - timedelta(minutes=5 if Path(guard_marker).exists() else 0)

    clock_bounds._utc = stepped_utc
    from sentinel.api import RequestHandler
    send_reply = RequestHandler._send

    def record_clock_response(self, status, result):
        if self.command == "POST" and status == 503 and result.get("code") == "clock_unsafe":
            Path(guard_marker + ".refused").write_text(self.path, encoding="utf-8")
        return send_reply(self, status, result)

    RequestHandler._send = record_clock_response
    sentinel.configure_clock(
        dict(drift_ms=2000, max_gap_seconds=300, future_ms=2000, heartbeat_age_ms=5000, quota_age_seconds=60),
        operator="fixture-admin", reason="Bound workflow clock changes.",
    )
with SentinelHTTPServer(sentinel, 0) as server:
    worker = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
    worker.start()
    try:
        host, port = server.server_address
        print(
            json.dumps(
                {
                    "url": f"http://{host}:{port}",
                    "client": client["token"],
                    **({"nextClient": next_client} if next_client else {}),
                    "operator": operator["token"],
                    "meter": meter["token"],
                    **({"verifier": verifier["token"]} if attested_turns else {}),
                    **({"peer": peer} if peer else {}),
                }
            ),
            flush=True,
        )
        sys.stdin.read()
    finally:
        server.shutdown()
        worker.join()
