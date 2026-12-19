"""Validated output contract for the EDAP diagnosis agent."""
from __future__ import annotations

import json
import re
from typing import Any, Literal

from pydantic import BaseModel, Field, model_validator

# Structured remediation contract shared with the Go executor and
# schemas/action.json. Only these three operations can ever be executed (and
# only by the opt-in Kubernetes backend, after human approval); everything else
# stays a text-only suggestion with empty structured fields.
OPERATIONS: tuple[str, ...] = (
    "scale_deployment",
    "rollback_deployment",
    "patch_resources",
)

# Parameters accepted per operation. Anything else the model emits is dropped
# rather than forwarded to the executor.
PATCH_RESOURCE_KEYS: tuple[str, ...] = (
    "cpu_request",
    "cpu_limit",
    "memory_request",
    "memory_limit",
)

# Kubernetes quantity strings such as "2", "500m", "1.5", "256Mi", "2Gi".
_QUANTITY_RE = re.compile(r"^[0-9]+(?:\.[0-9]+)?(?:m|Mi|Gi|Ti|Ki|M|G|T|K)?$")
REPLICAS_MIN = 0
REPLICAS_MAX = 10


class Evidence(BaseModel):
    """One observation copied from a tool result (never invented by the LLM).

    ``source`` names the tool plus query/resource (for example
    ``query_metrics: kube_pod_status_phase{...}``), or the runbook citation
    ``file#section`` for RAG evidence. ``detail`` is the quoted observation
    (the guide's output contract calls these fields ``ref`` and ``snippet``).
    """

    source: str = Field(min_length=1)
    detail: str = Field(min_length=1, description="The relevant value or message from the tool")


def _as_int(value: Any, field: str) -> int:
    if isinstance(value, bool):
        raise ValueError(f"{field} must be an integer, got boolean")  # noqa: TRY004 - pydantic validator
    if isinstance(value, int):
        return value
    if isinstance(value, float) and value.is_integer():
        return int(value)
    if isinstance(value, str):
        try:
            return int(value.strip())
        except ValueError as exc:
            raise ValueError(f"{field} must be an integer, got {value!r}") from exc
    raise ValueError(f"{field} must be an integer, got {value!r}")


def _clean_text(value: Any) -> str:
    return "" if value is None else str(value).strip()


class ProposedAction(BaseModel):
    """A remediation proposal. Every action still requires human approval.

    ``operation``/``namespace``/``deployment``/``params`` carry the structured
    remediation contract for the three operations the opt-in Kubernetes
    executor understands. They are all empty for a text-only suggestion (for
    example "add a node", which has no supported structured operation).
    """

    action: str = Field(min_length=1)
    target: str = ""
    reason: str = ""
    requires_approval: bool = True
    operation: Literal["", "scale_deployment", "rollback_deployment", "patch_resources"] = ""
    namespace: str = ""
    deployment: str = ""
    params: dict[str, Any] = Field(
        default_factory=dict,
        description=(
            "Operation parameters. scale_deployment: {replicas}. "
            "rollback_deployment: {to_revision?}. patch_resources: "
            "{container?, cpu_request?, cpu_limit?, memory_request?, memory_limit?}."
        ),
    )

    @model_validator(mode="before")
    @classmethod
    def _normalize_structured_fields(cls, data: Any) -> Any:
        """Normalize/validate the structured operation contract.

        Runs before field validation, so it is tolerant of the shapes a model
        commonly emits (e.g. ``replicas`` as the string ``"3"``) while still
        guaranteeing the executor contract: a non-empty operation always names
        a namespace and Deployment plus valid parameters, and a text-only
        action never leaks partial structured fields.
        """
        if isinstance(data, BaseModel):
            data = data.model_dump()
        if not isinstance(data, dict):
            return data
        data = dict(data)
        operation = _clean_text(data.get("operation"))
        data["operation"] = operation
        namespace = _clean_text(data.get("namespace"))
        deployment = _clean_text(data.get("deployment"))
        raw_params = data.get("params") or {}
        if isinstance(raw_params, str):
            try:
                raw_params = json.loads(raw_params or "{}")
            except (TypeError, ValueError):
                raw_params = {}
        if not isinstance(raw_params, dict):
            raw_params = {}

        if not operation:
            # Text-only suggestion: the structured fields must be empty so no
            # downstream consumer mistakes it for an executable operation.
            data["namespace"] = ""
            data["deployment"] = ""
            data["params"] = {}
            return data

        if operation not in OPERATIONS:
            raise ValueError(
                f"unsupported operation {operation!r}; expected one of {OPERATIONS} or empty"
            )
        if not namespace or not deployment:
            raise ValueError(
                f"operation {operation!r} requires non-empty namespace and deployment"
            )

        cleaned: dict[str, Any] = {}
        if operation == "scale_deployment":
            if "replicas" not in raw_params or raw_params.get("replicas") in (None, ""):
                raise ValueError("scale_deployment requires params.replicas")
            replicas = _as_int(raw_params["replicas"], "params.replicas")
            if not REPLICAS_MIN <= replicas <= REPLICAS_MAX:
                raise ValueError(
                    f"params.replicas must be between {REPLICAS_MIN} and {REPLICAS_MAX}, got {replicas}"
                )
            cleaned["replicas"] = replicas
        elif operation == "rollback_deployment":
            if raw_params.get("to_revision") not in (None, ""):
                to_revision = _as_int(raw_params["to_revision"], "params.to_revision")
                if to_revision < 1:
                    raise ValueError(
                        f"params.to_revision must be >= 1, got {to_revision}"
                    )
                cleaned["to_revision"] = to_revision
        elif operation == "patch_resources":
            for key in PATCH_RESOURCE_KEYS:
                raw_value = raw_params.get(key)
                if raw_value in (None, ""):
                    continue
                value = _clean_text(raw_value)
                if not _QUANTITY_RE.match(value):
                    raise ValueError(
                        f"params.{key} must be a Kubernetes quantity such as '2', '500m' or '2Gi', got {value!r}"
                    )
                cleaned[key] = value
            container = _clean_text(raw_params.get("container"))
            if container:
                cleaned["container"] = container
            if not any(key in cleaned for key in PATCH_RESOURCE_KEYS):
                raise ValueError(
                    "patch_resources requires at least one of "
                    + ", ".join(f"params.{key}" for key in PATCH_RESOURCE_KEYS)
                )

        data["namespace"] = namespace
        data["deployment"] = deployment
        data["params"] = cleaned
        return data


class Diagnosis(BaseModel):
    status: Literal["diagnosed", "insufficient_evidence"]
    root_cause: str = Field(min_length=1)
    confidence: float = Field(ge=0.0, le=1.0)
    severity: Literal["P0", "P1", "P2", "P3"] = "P2"
    evidence: list[Evidence] = Field(default_factory=list)
    suggestion: str = ""
    actions: list[ProposedAction] = Field(default_factory=list)
    requires_approval: bool = True
    summary: str = ""

    @model_validator(mode="after")
    def diagnosed_requires_evidence(self) -> Diagnosis:
        if self.status == "diagnosed" and not self.evidence:
            raise ValueError("a diagnosed result must include at least one evidence item")
        return self
