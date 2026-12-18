"""Validated output contract for the EDAP diagnosis agent."""
from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, Field, model_validator


class Evidence(BaseModel):
    """One observation copied from a tool result (never invented by the LLM).

    ``source`` names the tool plus query/resource (for example
    ``query_metrics: kube_pod_status_phase{...}``), or the runbook citation
    ``file#section`` for RAG evidence. ``detail`` is the quoted observation
    (the guide's output contract calls these fields ``ref`` and ``snippet``).
    """

    source: str = Field(min_length=1)
    detail: str = Field(min_length=1, description="The relevant value or message from the tool")


class ProposedAction(BaseModel):
    action: str = Field(min_length=1)
    target: str = ""
    reason: str = ""
    requires_approval: bool = True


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
