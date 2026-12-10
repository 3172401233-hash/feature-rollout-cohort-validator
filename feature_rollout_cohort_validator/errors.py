"""Typed errors for the rollout cohort validator."""

from __future__ import annotations


class RolloutError(Exception):
    """Base class for all rollout coordination failures."""


class ConfigurationError(RolloutError):
    """A configuration generation or rule is invalid."""


class CapacityExceeded(RolloutError):
    """A bounded registry or queue reached a hard entry/byte limit."""


class TenantIsolationError(RolloutError):
    """A request crossed a tenant boundary."""


class CohortMismatchError(RolloutError):
    """A ticket, session pin, and execution path use different cohorts."""


class GenerationMismatchError(RolloutError):
    """A path attempted to mix configuration generations or missing bundles."""


class ResourceLineageError(RolloutError):
    """A resource's cohort/generation lineage changed without a migration."""


class IdempotencyConflict(RolloutError):
    """The same idempotency key was reused with a different request fingerprint."""


class KillSwitchActiveError(RolloutError):
    """A forward side effect was attempted after the kill fence became active."""
