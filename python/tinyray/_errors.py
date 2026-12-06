"""Three exceptions, because only "did not arrive" is safe to retry blindly."""

from __future__ import annotations

from typing import Any


class TinyrayError(Exception):
    """Base for everything tinyray raises, so one except clause catches it."""


class Unreachable(TinyrayError):
    """The call did not come back. Whether it ran is the subclass's business.

    Kept as the base so `except Unreachable` still catches both, but code that
    retries should catch the subclass instead: one of them is safe to repeat
    as-is and the other is not, and for a long time they were the same class
    with a docstring that told you to retry.
    """


class NotDelivered(Unreachable):
    """It never reached the far side, so the method certainly did not run.

    Safe to retry as it stands -- no request id, no idempotency key, nothing to
    reconcile. A refused connection, a name that will not resolve and a callee
    that answered "I am full" all land here.
    """


class OutcomeUnknown(Unreachable):
    """It may have run. Nobody on this side can tell.

    A read that timed out, a connection that broke mid-exchange, a callee that
    died partway through. Reconcile before retrying unless the operation is
    idempotent or the application deduplicates a stable request ID. Tinyray
    does not deduplicate calls.
    """


class Fenced(TinyrayError):
    """Arrived, but a later tenure holds that seat. Look the address up again."""


class RemoteError(TinyrayError):
    """Arrived and the method raised. tinyray never retries this on your behalf."""

    def __init__(self, type_name: str, message: str, traceback: str = ""):
        super().__init__(f"{type_name}: {message}")
        # The original class is not reconstructed: that needs both sides to
        # define it, which is a hidden coupling.
        self.type, self.message, self.traceback = type_name, message, traceback


class BatchError(TinyrayError):
    """An item failed; earlier results are available and later items did not run.

    Not an Unreachable: repeating the batch can repeat completed side effects.
    A transport failure instead raises NotDelivered or OutcomeUnknown for the
    entire batch, without pretending to know which items completed.
    """

    def __init__(self, failed_index: int, completed_results: list[Any], cause: Exception):
        self.failed_index = failed_index
        self.completed_results = list(completed_results)
        self.cause = cause
        super().__init__(
            f"batch item {failed_index} failed after {len(completed_results)} completed "
            f"calls: {cause}"
        )


class Stale(TinyrayError):
    """Out of touch with the registry, so the roster cannot be trusted."""


class SeatTaken(TinyrayError):
    """Another tenure holds the slot, or the registry has fenced this tenure."""


class NotFound(LookupError):
    """Nobody matched. Failure is explicit; there is no None."""


class PolicyError(ValueError):
    """The requested seat is not valid."""


class OversizeWarning(UserWarning):
    """Retained for compatibility with existing warning filters; no longer emitted."""
