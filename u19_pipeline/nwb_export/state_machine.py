"""
NWB export status transition state machine.

Encodes the valid state transitions from data-model.md:

    QUEUED          → DATA_VALIDATION
    DATA_VALIDATION → PROCESSING | FAILED
    PROCESSING      → VALIDATION | FAILED
    VALIDATION      → UPLOAD    | FAILED   (review; the owner requests the upload)
    VALIDATION      → PROCESSING           (no hash recorded; check the file again)
    UPLOAD          → UPLOADED  | PROCESSING | VALIDATION | FAILED
    UPLOADED        → COMPLETED

Terminal states (no outgoing transitions):
    COMPLETED, FAILED

Usage::

    from u19_pipeline.nwb_export.state_machine import (
        ALLOWED_TRANSITIONS,
        is_valid_transition,
        assert_valid_transition,
    )

    assert_valid_transition(NwbExportStatusEnum.QUEUED, NwbExportStatusEnum.DATA_VALIDATION)
"""

from __future__ import annotations

from u19_pipeline.nwb_export.errors import NwbStatusTransitionError
from u19_pipeline.nwb_export_enums import NwbExportStatusEnum as _Status

# ---------------------------------------------------------------------------
# Canonical transition table
# ---------------------------------------------------------------------------

ALLOWED_TRANSITIONS: dict[_Status, set[_Status]] = {
    _Status.QUEUED: {_Status.DATA_VALIDATION},
    _Status.DATA_VALIDATION: {_Status.PROCESSING, _Status.FAILED},
    _Status.PROCESSING: {_Status.VALIDATION, _Status.FAILED},
    # VALIDATION is the review state; the owner's upload request leaves it. A file
    # whose hash was never recorded goes back to the file check.
    _Status.VALIDATION: {_Status.UPLOAD, _Status.PROCESSING, _Status.FAILED},
    # Back to review when no upload to a known DANDI server was asked for or done.
    _Status.UPLOAD: {
        _Status.UPLOADED,
        _Status.PROCESSING,
        _Status.VALIDATION,
        _Status.FAILED,
    },
    _Status.UPLOADED: {_Status.COMPLETED, _Status.VALIDATION},
    # Terminal for the worker; the owner can still upload to the other DANDI server.
    _Status.COMPLETED: {_Status.UPLOAD},
    _Status.FAILED: set(),
}


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------


def is_valid_transition(from_state: _Status, to_state: _Status) -> bool:
    """Return True if transitioning from *from_state* to *to_state* is allowed."""
    return to_state in ALLOWED_TRANSITIONS.get(from_state, set())


def assert_valid_transition(from_state: _Status, to_state: _Status) -> None:
    """Raise :exc:`NwbStatusTransitionError` if the transition is not allowed.

    Args:
        from_state: Current export job status.
        to_state:   Desired next status.

    Raises:
        NwbStatusTransitionError: When the transition is illegal.
    """
    if not is_valid_transition(from_state, to_state):
        raise NwbStatusTransitionError(
            from_state=from_state.name,
            to_state=to_state.name,
        )
