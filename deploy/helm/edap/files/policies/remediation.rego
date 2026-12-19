# OPA/Rego remediation policy for the EDAP executor's opt-in Kubernetes backend.
#
# Package: edap.remediation
# Query:   data.edap.remediation.decision
#
# The Go executor (internal/policy) loads this file with the real OPA rego
# evaluator and evaluates it *before any Kubernetes write*. A denied operation
# is never applied: the action stays in `pending_approval`, an audit row
# `policy_denied` is appended, and the HTTP approve call returns 403.
#
# Input (built by internal/policy.Evaluator):
#   {
#     "action_id": "...", "incident_id": "...",
#     "operation": "scale_deployment" | "rollback_deployment" | "patch_resources" | "",
#     "namespace": "faults", "deployment": "pending-cpu",
#     "params": {"replicas": 2} | {"to_revision": 1} |
#               {"container": "app", "cpu_request": "2", "cpu_limit": "2",
#                "memory_request": "256Mi", "memory_limit": "512Mi"},
#     "allowed_namespaces": ["faults"],              # optional, default ["faults"]
#     "allowed_operations": [...],                   # optional, fixed defaults below
#     "limits": {"max_replicas": 3, "max_cpu_request": 8,
#                "max_memory_request_bytes": 8589934592,
#                "max_cpu_limit": 8, "max_memory_limit_bytes": 8589934592}
#   }
#
# Output: {"allow": bool, "reasons": [..], "operation": ..., "namespace": ...,
#          "deployment": ..., "policy": "edap.remediation"}
#
# Safety rules:
#   * only the three supported operations are executable;
#   * only namespaces in allowed_namespaces (default: faults) may be touched;
#     kube-system, monitoring and every other namespace are denied;
#   * replicas must be an integer in [0, max_replicas] (default 3);
#   * cpu requests/limits must be valid non-negative Kubernetes quantities and
#     <= 8 cores; memory requests/limits must be valid non-negative quantities
#     and <= 8Gi; a request may not exceed its limit when both are given;
#   * patch_resources needs at least one of cpu_request/cpu_limit/
#     memory_request/memory_limit; a container name, when given, must be a
#     DNS-1123 label; rollback to_revision, when given, must be an integer >= 1;
#   * an unknown or empty operation and a missing/invalid target are denied.
#
# The policy is intentionally self-contained: `opa eval -d
# deploy/policies/remediation.rego 'data.edap.remediation.decision' -i input.json`
# works standalone because the defaults below match what the executor passes.

package edap.remediation

import rego.v1

# --- self-contained defaults -------------------------------------------------

default_limits := {
	"max_replicas": 3,
	"max_cpu_request": 8,
	"max_memory_request_bytes": 8589934592,
	"max_cpu_limit": 8,
	"max_memory_limit_bytes": 8589934592,
}

default_operations := ["scale_deployment", "rollback_deployment", "patch_resources"]

allowed_namespaces := object.get(input, "allowed_namespaces", ["faults"])

allowed_operations := object.get(input, "allowed_operations", default_operations)

limits := object.get(input, "limits", default_limits)

operation := object.get(input, "operation", "")

namespace := object.get(input, "namespace", "")

deployment := object.get(input, "deployment", "")

params := object.get(input, "params", {})

# Raw parameter values (null when absent). Always defined so the violation
# rules below can be total and produce deterministic, human-readable reasons.
replicas := object.get(params, "replicas", null)

to_revision := object.get(params, "to_revision", null)

container := object.get(params, "container", null)

cpu_request := object.get(params, "cpu_request", null)

cpu_limit := object.get(params, "cpu_limit", null)

memory_request := object.get(params, "memory_request", null)

memory_limit := object.get(params, "memory_limit", null)

# --- decision ----------------------------------------------------------------

decision := {
	"allow": count(violations) == 0,
	"reasons": violations,
	"operation": operation,
	"namespace": namespace,
	"deployment": deployment,
	"policy": "edap.remediation",
}

# Reasons are assembled in a fixed order (operation -> namespace -> target ->
# per-operation parameters) so a denial is explainable and testable.
violations := array.concat(
	array.concat(operation_violations, namespace_violations),
	array.concat(target_violations, param_violations),
)

# --- operation / namespace / target -----------------------------------------

operation_violations := [msg |
	not operation in allowed_operations
	msg := sprintf(
		"operation %q is not allowed; allowed operations: %v",
		[operation, allowed_operations],
	)
]

namespace_violations := array.concat(
	[msg |
		namespace == ""
		msg := "namespace is required"
	],
	[msg |
		namespace != ""
		not namespace in allowed_namespaces
		msg := sprintf(
			"namespace %q is not allowed; allowed namespaces: %v",
			[namespace, allowed_namespaces],
		)
	],
)

target_violations := array.concat(
	[msg |
		deployment == ""
		msg := "deployment is required"
	],
	[msg |
		deployment != ""
		not valid_dns_label(deployment)
		msg := sprintf("deployment %q is not a valid DNS-1123 label", [deployment])
	],
)

# --- parameter validation ----------------------------------------------------

param_violations := array.concat(
	array.concat(scale_violations, rollback_violations),
	patch_violations,
)

# scale_deployment: replicas is required and must be an integer in [0, max].
scale_violations := array.concat(
	[msg |
		operation == "scale_deployment"
		replicas == null
		msg := "scale_deployment requires params.replicas"
	],
	array.concat(
		[msg |
			operation == "scale_deployment"
			replicas != null
			not is_integer(replicas)
			msg := "params.replicas must be an integer"
		],
		array.concat(
			[msg |
				operation == "scale_deployment"
				is_integer(replicas)
				replicas < 0
				msg := sprintf("params.replicas %v is below the minimum of 0", [replicas])
			],
			[msg |
				operation == "scale_deployment"
				is_integer(replicas)
				replicas > limits.max_replicas
				msg := sprintf(
					"params.replicas %v exceeds the maximum of %v",
					[replicas, limits.max_replicas],
				)
			],
		),
	),
)

# rollback_deployment: to_revision is optional; when present it must be >= 1.
rollback_violations := array.concat(
	[msg |
		operation == "rollback_deployment"
		to_revision != null
		not is_integer(to_revision)
		msg := "params.to_revision must be an integer >= 1"
	],
	[msg |
		operation == "rollback_deployment"
		is_integer(to_revision)
		to_revision < 1
		msg := sprintf("params.to_revision %v must be >= 1", [to_revision])
	],
)

# patch_resources: at least one resource field, quantity validity, caps,
# request <= limit and a valid optional container name.
patch_violations := array.concat(
	array.concat(
		array.concat(container_violations, patch_requires_field),
		array.concat(cpu_request_violations, cpu_limit_violations),
	),
	array.concat(
		array.concat(memory_request_violations, memory_limit_violations),
		array.concat(cpu_order_violations, memory_order_violations),
	),
)

# patch_requires_field is only a violation for patch_resources.
patch_requires_field := [msg |
	operation == "patch_resources"
	not field_present("cpu_request")
	not field_present("cpu_limit")
	not field_present("memory_request")
	not field_present("memory_limit")
	msg := "patch_resources requires at least one of cpu_request, cpu_limit, memory_request, memory_limit"
]

container_violations := array.concat(
	[msg |
		operation == "patch_resources"
		container != null
		container != ""
		not is_string(container)
		msg := "params.container must be a string"
	],
	[msg |
		operation == "patch_resources"
		is_string(container)
		container != ""
		not valid_dns_label(container)
		msg := sprintf("params.container %q is not a valid DNS-1123 label", [container])
	],
)

# CPU quantities are parsed with OPA's units.parse ("500m" -> 0.5 cores).
# Negative or unparseable quantities are rejected by quantity_parse_violations
# (Kubernetes resource requests/limits may not be negative).
cpu_request_violations := array.concat(
	array.concat(
		quantity_type_violations("cpu_request", cpu_request),
		quantity_parse_violations("cpu_request", cpu_request, "cpu"),
	),
	cpu_request_cap_violations,
)

cpu_limit_violations := array.concat(
	array.concat(
		quantity_type_violations("cpu_limit", cpu_limit),
		quantity_parse_violations("cpu_limit", cpu_limit, "cpu"),
	),
	cpu_limit_cap_violations,
)

cpu_request_cap_violations := [msg |
	operation == "patch_resources"
	is_string(cpu_request)
	cpu_request != ""
	valid_cpu(cpu_request)
	units.parse(cpu_request) > limits.max_cpu_request
	msg := sprintf(
		"params.cpu_request %q exceeds the maximum of %v CPU",
		[cpu_request, limits.max_cpu_request],
	)
]

cpu_limit_cap_violations := [msg |
	operation == "patch_resources"
	is_string(cpu_limit)
	cpu_limit != ""
	valid_cpu(cpu_limit)
	units.parse(cpu_limit) > limits.max_cpu_limit
	msg := sprintf(
		"params.cpu_limit %q exceeds the maximum of %v CPU",
		[cpu_limit, limits.max_cpu_limit],
	)
]

cpu_order_violations := [msg |
	operation == "patch_resources"
	is_string(cpu_request)
	cpu_request != ""
	is_string(cpu_limit)
	cpu_limit != ""
	valid_cpu(cpu_request)
	valid_cpu(cpu_limit)
	units.parse(cpu_request) > units.parse(cpu_limit)
	msg := sprintf(
		"params.cpu_request %q must not exceed params.cpu_limit %q",
		[cpu_request, cpu_limit],
	)
]

# Memory quantities are parsed with OPA's units.parse_bytes ("8Gi" -> bytes).
memory_request_violations := array.concat(
	array.concat(
		quantity_type_violations("memory_request", memory_request),
		quantity_parse_violations("memory_request", memory_request, "memory"),
	),
	memory_request_cap_violations,
)

memory_limit_violations := array.concat(
	array.concat(
		quantity_type_violations("memory_limit", memory_limit),
		quantity_parse_violations("memory_limit", memory_limit, "memory"),
	),
	memory_limit_cap_violations,
)

memory_request_cap_violations := [msg |
	operation == "patch_resources"
	is_string(memory_request)
	memory_request != ""
	valid_memory(memory_request)
	units.parse_bytes(memory_request) > limits.max_memory_request_bytes
	msg := sprintf(
		"params.memory_request %q exceeds the maximum of %v bytes (8Gi)",
		[memory_request, limits.max_memory_request_bytes],
	)
]

memory_limit_cap_violations := [msg |
	operation == "patch_resources"
	is_string(memory_limit)
	memory_limit != ""
	valid_memory(memory_limit)
	units.parse_bytes(memory_limit) > limits.max_memory_limit_bytes
	msg := sprintf(
		"params.memory_limit %q exceeds the maximum of %v bytes (8Gi)",
		[memory_limit, limits.max_memory_limit_bytes],
	)
]

memory_order_violations := [msg |
	operation == "patch_resources"
	is_string(memory_request)
	memory_request != ""
	is_string(memory_limit)
	memory_limit != ""
	valid_memory(memory_request)
	valid_memory(memory_limit)
	units.parse_bytes(memory_request) > units.parse_bytes(memory_limit)
	msg := sprintf(
		"params.memory_request %q must not exceed params.memory_limit %q",
		[memory_request, memory_limit],
	)
]

# --- helpers -----------------------------------------------------------------

# field_present reports whether params[key] is a non-null, non-empty value.
field_present(key) if {
	v := object.get(params, key, null)
	v != null
	v != ""
}

is_integer(n) if {
	is_number(n)
	n == floor(n)
}

valid_cpu(s) if {
	is_string(s)
	s != ""
	units.parse(s) >= 0
}

valid_memory(s) if {
	is_string(s)
	s != ""
	units.parse_bytes(s) >= 0
}

# quantity_type_violations reports a present value that is not a string.
quantity_type_violations(name, value) := [msg |
	operation == "patch_resources"
	value != null
	value != ""
	not is_string(value)
	msg := sprintf("params.%s must be a Kubernetes quantity string", [name])
]

# quantity_parse_violations reports an unparseable or negative quantity. The
# shape is checked against units.parse (cpu) or units.parse_bytes (memory).
quantity_parse_violations(name, value, kind) := [msg |
	operation == "patch_resources"
	is_string(value)
	value != ""
	not quantity_valid(kind, value)
	msg := sprintf("params.%s %q is not a valid %s quantity", [name, value, kind])
]

quantity_valid("cpu", value) if {
	units.parse(value) >= 0
}

quantity_valid("memory", value) if {
	units.parse_bytes(value) >= 0
}

valid_dns_label(s) if {
	is_string(s)
	count(s) > 0
	count(s) <= 63
	regex.match(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`, s)
}
