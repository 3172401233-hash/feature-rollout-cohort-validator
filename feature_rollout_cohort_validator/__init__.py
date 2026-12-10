"""Feature rollout cohort safety reference validator."""

from .errors import (
    CapacityExceeded,
    CohortMismatchError,
    ConfigurationError,
    GenerationMismatchError,
    IdempotencyConflict,
    KillSwitchActiveError,
    RolloutError,
    TenantIsolationError,
)
from .model import (
    Cohort,
    ConfigGeneration,
    EffectKind,
    EffectRequest,
    EffectStatus,
    ResourceStatus,
    RuntimeLimits,
    Tier,
)
from .runtime import RolloutPlatform, TenantRuntime
from .scenario import run_naive_incident, run_safe_incident
from .verifier import verify_platform

__version__ = "1.0.0"

__all__ = [
    "CapacityExceeded",
    "Cohort",
    "CohortMismatchError",
    "ConfigGeneration",
    "ConfigurationError",
    "EffectKind",
    "EffectRequest",
    "EffectStatus",
    "GenerationMismatchError",
    "IdempotencyConflict",
    "KillSwitchActiveError",
    "ResourceStatus",
    "RolloutError",
    "RolloutPlatform",
    "RuntimeLimits",
    "TenantIsolationError",
    "TenantRuntime",
    "Tier",
    "run_naive_incident",
    "run_safe_incident",
    "verify_platform",
]
