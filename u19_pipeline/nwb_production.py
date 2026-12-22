"""
Enhanced DataJoint schema for NWB export job management.

Manages the full pipeline for exporting behavioral, electrophysiological, and
imaging data to NWB 2.0 format with optional DANDI upload integration.

Per Constitution Principles:
- Principle I: DataJoint-First (all DB operations via DataJoint)
- Principle IV: Enum-based state modeling (NwbExportStatusEnum)
- Principle II: Type hints on all public functions
"""

from collections.abc import Callable
from datetime import datetime
from typing import Any

import datajoint as dj
from u19_pipeline.nwb_export.credentials_crypto import decrypt_api_key, encrypt_api_key
from u19_pipeline.nwb_export.dandi.instance import DandiServer
from u19_pipeline.nwb_export_enums import NwbExportStatusEnum

schema = dj.schema(dj.config["custom"]["database.prefix"] + "nwb_production")


@schema
class NwbExportStatus(dj.Lookup):
    """Lookup table for NWB export job status values."""

    definition = """
    status_id: TINYINT          # Status ID (maps to NwbExportStatusEnum)
    ---
    status_name: VARCHAR(32)    # Status name (QUEUED, PROCESSING, etc.)
    status_description: VARCHAR(256)  # Human-readable description
    is_terminal: BOOLEAN        # True if job cannot progress further
    """

    contents = [
        (
            int(NwbExportStatusEnum.QUEUED),
            "QUEUED",
            "Job submitted, waiting for processing",
            False,
        ),
        (
            int(NwbExportStatusEnum.DATA_VALIDATION),
            "DATA_VALIDATION",
            "Validating source data exists for all modalities",
            False,
        ),
        (
            int(NwbExportStatusEnum.PROCESSING),
            "PROCESSING",
            "Converting data to NWB format",
            False,
        ),
        (
            int(NwbExportStatusEnum.VALIDATION),
            "VALIDATION",
            "NWB file validated; ready for the user to review and upload to DANDI",
            False,
        ),
        (
            int(NwbExportStatusEnum.UPLOAD),
            "UPLOAD",
            "Uploading NWB file to DANDI",
            False,
        ),
        (
            int(NwbExportStatusEnum.UPLOADED),
            "UPLOADED",
            "NWB file uploaded; asset ID persisted, transitioning to COMPLETED",
            False,
        ),
        (
            int(NwbExportStatusEnum.COMPLETED),
            "COMPLETED",
            "Export successful and complete",
            True,
        ),
        (
            int(NwbExportStatusEnum.FAILED),
            "FAILED",
            "Export failed; see error log for details",
            True,
        ),
    ]


@schema
class NwbExportJob(dj.Manual):
    """
    Main table tracking NWB export jobs.

    One job writes one NWB file. Registered session fields are optional provenance.
    """

    definition = """
    nwb_job_id: INT AUTO_INCREMENT   # Unique job identifier
    ---
    subject_fullname=NULL: VARCHAR(64)  # Registered session provenance (optional)
    session_date=NULL: DATE
    session_number=NULL: INT
    job_name: VARCHAR(128)           # User-provided job name
    user_id: VARCHAR(64)             # User who submitted job
    -> NwbExportStatus               # Current job status
    submission_timestamp: DATETIME   # When job was submitted
    completion_timestamp=NULL: DATETIME   # When job completed (if applicable)
    output_filepath: VARCHAR(512)    # Path to output NWB file
    estimated_file_size_gb: FLOAT    # Estimated output file size (GB)
    actual_file_size_gb=NULL: FLOAT  # Actual file size after conversion (GB)
    export_parameters=NULL: VARCHAR(5000)  # JSON blob with conversion parameters
    nwb_file_hash=NULL: VARCHAR(64)  # SHA256 hash of NWB file for integrity
    source_request=NULL: LONGBLOB   # Versioned source snapshot for the worker
    """


@schema
class NwbExportModality(dj.Manual):
    """
    Associate modalities with export jobs.

    Tracks which modalities (behavior, ephys, imaging) are included in each job,
    with their sub-types (raw vs processed).
    """

    definition = """
    -> NwbExportJob
    modality_name: VARCHAR(32)       # 'behavior', 'ephys', or 'imaging'
    ---
    modality_type: VARCHAR(32)       # 'towers_task', 'raw', or 'processed'
    probe_numbers=NULL: VARCHAR(256) # JSON array of probe IDs (for ephys)
    fov_numbers=NULL: VARCHAR(256)   # JSON array of FOV IDs (for imaging)
    """


@schema
class DandiCredentials(dj.Manual):
    """
    Store user DANDI credentials for optional upload functionality.

    One encrypted API key for each user and DANDI server. A key saved before keys
    recorded their server has ``dandi_instance`` 'unknown' and is never used.

    Security note: In production, dandi_api_key should be encrypted via:
    - Application-level encryption (e.g., AES-256 with per-tenant keys)
    - Database-level encryption (e.g., TDE, column encryption)
    Never log or print API keys.
    """

    definition = """
    user_id: VARCHAR(64)             # User identifier
    dandi_instance: VARCHAR(16)      # DANDI server the key is for ('production' or 'sandbox')
    ---
    dandi_api_key=NULL: VARCHAR(256) # DANDI API key (AES-256-GCM encrypted)
    dandi_username=NULL: VARCHAR(255) # DANDI account the key belongs to
    created_timestamp: DATETIME      # When credentials were created
    updated_timestamp=NULL: DATETIME # When credentials were last updated
    """


@schema
class DandiRegisteredDandiset(dj.Manual):
    """
    Per-user registry of DANDI dandisets.

    A user may register multiple dandisets on each DANDI server (e.g. one per
    project). One per server can be the default, which the upload form offers first.
    The dandiset chosen for an upload is stored on NwbExportJobDandi.
    """

    definition = """
    user_id: VARCHAR(64)              # FK → DandiCredentials
    dandi_instance: VARCHAR(16)       # DANDI server the dandiset is on
    dandiset_id: VARCHAR(32)          # DANDI dandiset ID, e.g. '000123'
    ---
    description=NULL: VARCHAR(256)    # Human-readable description
    is_default=0: BOOLEAN             # Whether this is the user's default dandiset
    created_timestamp: DATETIME       # When this entry was registered
    """


@schema
class NwbExportJobDandi(dj.Manual):
    """
    The DANDI uploads of a job, at most one for each server.

    A file can go to the sandbox first and to the public archive later. The worker
    uploads the row with ``upload_status`` 0, to the server and dandiset it names.
    """

    definition = """
    -> NwbExportJob
    dandi_instance: VARCHAR(16)      # DANDI server the upload goes to
    ---
    dandiset_id: VARCHAR(32)         # DANDI dandiset ID for this job
    upload_status: TINYINT           # 0 requested, 1 uploaded
    dandi_asset_id=NULL: VARCHAR(64) # DANDI asset ID on upload success
    upload_timestamp=NULL: DATETIME   # When upload completed
    upload_error_message=NULL: VARCHAR(512)  # Error message if upload failed
    """


@schema
class NwbExportLogStatus(dj.Manual):
    """
    Audit trail of status transitions for each job.

    Enables tracking of when status changed, from what to what, and any
    error context. Can rebuild job history by querying this table.
    """

    definition = """
    log_id: INT AUTO_INCREMENT       # Log entry ID
    ---
    -> NwbExportJob
    status_old: TINYINT              # Previous status ID
    status_new: TINYINT              # New status ID
    status_timestamp: DATETIME       # When status changed
    error_message=NULL: VARCHAR(512) # Error message if failed
    error_exception=NULL: VARCHAR(4096)  # Exception traceback if failed
    """


@schema
class NwbExportValidation(dj.Manual):
    """
    Validation results for completed NWB files.

    Stores NWB Inspector output, HDF5 integrity checks, metadata validation,
    and warning/error counts. Enables post-export quality assurance.
    """

    definition = """
    -> NwbExportJob
    ---
    validation_timestamp: DATETIME   # When validation ran
    validation_passed: BOOLEAN       # Overall validation pass/fail
    validation_report_json: LONGBLOB # Full NWB Inspector report (JSON)
    file_size_gb: FLOAT              # Actual file size in GB
    nwb_inspector_passed: BOOLEAN    # NWB Inspector check passed
    hdf5_integrity_passed: BOOLEAN   # HDF5 structure valid
    metadata_complete_passed: BOOLEAN  # Required metadata present
    validation_warnings_count: INT   # Number of warnings
    validation_errors_count: INT     # Number of errors
    """


# ============================================================================
# Public API Functions for Job Management
# ============================================================================


def submit_nwb_export_job(
    session_key: dict[str, Any],
    job_name: str,
    user_id: str,
    modalities: list[tuple[str, str, list[int] | None]],
    output_filepath: str,
    estimated_size_gb: float,
    export_params: dict[str, Any] | None = None,
) -> int:
    """
    Submit a new NWB export job.

    Args:
        session_key: Dictionary with keys for acquisition.Session (subject_id, session_date, session_number)
        job_name: User-friendly job name
        user_id: User identifier
        modalities: List of (modality_name, modality_type, probe_or_fov_numbers).
                   Example: [('behavior', 'towers_task', None),
                            ('ephys', 'processed', [0, 1, 2])]
        output_filepath: Where to write NWB file
        estimated_size_gb: Estimated output file size
        export_params: Optional JSON-serializable dict with conversion parameters

    Returns:
        nwb_job_id of newly created job

    Raises:
        ValueError: If session_key invalid
        Exception: If database operation fails
    """

    from u19_pipeline import acquisition

    # Validate session exists
    if not (acquisition.Session & session_key).fetch():
        raise ValueError(f"Session not found: {session_key}")

    # Create main job record
    job_record = {
        **session_key,
        "job_name": job_name,
        "user_id": user_id,
        "status_id": int(NwbExportStatusEnum.QUEUED),
        "submission_timestamp": datetime.now(),
        "output_filepath": output_filepath,
        "estimated_file_size_gb": estimated_size_gb,
        "export_parameters": str(export_params) if export_params else None,
    }

    NwbExportJob().insert1(job_record)

    # Get auto-generated job ID. A session can have multiple jobs, so filtering
    # by session_key alone is not unique. Filter by the (session_key, job_name)
    # we just inserted and take the most recent nwb_job_id deterministically.
    job_id = (NwbExportJob & {**session_key, "job_name": job_name}).fetch(
        "nwb_job_id", order_by="nwb_job_id DESC", limit=1
    )[0]

    # Add modality associations
    for modality_name, modality_type, numbers in modalities:
        mod_record = {
            "nwb_job_id": job_id,
            "modality_name": modality_name,
            "modality_type": modality_type,
            "probe_numbers": str(numbers)
            if modality_name == "ephys" and numbers
            else None,
            "fov_numbers": str(numbers)
            if modality_name == "imaging" and numbers
            else None,
        }
        NwbExportModality().insert1(mod_record)

    return job_id


def update_job_status(
    job_key: dict[str, Any],
    new_status: NwbExportStatusEnum,
    error_message: str | None = None,
    error_exception: str | None = None,
    old_status: int | None = None,
    also: Callable[[], None] | None = None,
) -> None:
    """
    Update job status and log the transition in one transaction.

    Args:
        job_key: Dictionary with nwb_job_id
        new_status: New status (NwbExportStatusEnum value)
        error_message: Optional error message (if status == FAILED)
        error_exception: Optional exception traceback (if status == FAILED)
        old_status: Status the caller already read; fetched when omitted
        also: Writes that belong to this change, made in the same transaction

    Raises:
        KeyError: If job_key does not exist
    """
    now = datetime.now()
    update_dict = {**job_key, "status_id": int(new_status)}
    if new_status.is_terminal:
        update_dict["completion_timestamp"] = now

    with NwbExportJob.connection.transaction:
        if old_status is None:
            old_status = (NwbExportJob & job_key).fetch1("status_id")
        if also is not None:
            also()
        NwbExportJob().update1(update_dict)
        NwbExportLogStatus().insert1(
            {
                **job_key,
                "status_old": old_status,
                "status_new": int(new_status),
                "status_timestamp": now,
                "error_message": error_message,
                "error_exception": error_exception,
            }
        )


def active_jobs():
    """Restriction of NwbExportJob to jobs whose status is not terminal."""
    return NwbExportJob & (NwbExportStatus & {"is_terminal": False}).proj()


def worker_jobs():
    """Active jobs without the reviewed files that wait for their owner.

    A file in review without a hash was checked by an older worker, and is checked again.
    """
    return active_jobs() - (
        f"status_id = {int(NwbExportStatusEnum.VALIDATION)} "
        "AND nwb_file_hash IS NOT NULL"
    )


def get_job_status(job_key: dict[str, Any]) -> tuple[NwbExportStatusEnum, str]:
    """
    Get current status of a job.

    Args:
        job_key: Dictionary with nwb_job_id

    Returns:
        Tuple of (status: NwbExportStatusEnum, status_name: str)
    """
    record = (NwbExportJob & job_key).fetch1()
    status = NwbExportStatusEnum(record["status_id"])
    status_name = (NwbExportStatus & {"status_id": int(status)}).fetch1("status_name")
    return status, status_name


def get_job_history(job_key: dict[str, Any]) -> list[dict[str, Any]]:
    """
    Get full status history for a job.

    Args:
        job_key: Dictionary with nwb_job_id

    Returns:
        List of log entries in chronological order
    """
    history = (NwbExportLogStatus & job_key).fetch(as_dict=True)
    return sorted(history, key=lambda x: x["status_timestamp"])


def save_dandi_api_key(
    user_id: str,
    api_key: str,
    *,
    server: DandiServer,
    dandi_username: str | None = None,
) -> None:
    """
    Persist (or replace) a user's encrypted DANDI API key for one server.

    Args:
        user_id: User identifier.
        api_key: Plaintext API key; encrypted before storage.
        server: DANDI server the key is for.
        dandi_username: DANDI account the key belongs to, if verified.
    """
    now = datetime.now()
    key = {"user_id": user_id, "dandi_instance": server.name}
    row = {
        **key,
        "dandi_api_key": encrypt_api_key(api_key),
        "dandi_username": dandi_username,
    }
    if DandiCredentials & key:
        DandiCredentials().update1({**row, "updated_timestamp": now})
    else:
        DandiCredentials().insert1({**row, "created_timestamp": now})


def get_dandi_api_key(user_id: str, server: DandiServer) -> str | None:
    """The user's decrypted API key for *server*, or None if none is saved for it."""
    rows = (
        DandiCredentials & {"user_id": user_id, "dandi_instance": server.name}
    ).fetch("dandi_api_key")
    return decrypt_api_key(rows[0]) if len(rows) and rows[0] else None


def list_user_dandisets(user_id: str, server: DandiServer) -> list[dict[str, Any]]:
    """
    Return the dandisets *user_id* registered on *server*, default first.

    Args:
        user_id: User identifier.
        server: DANDI server the dandiset is on.

    Returns:
        List of dicts with keys: dandiset_id, description, is_default, created_timestamp.
    """
    rows = (
        DandiRegisteredDandiset & {"user_id": user_id, "dandi_instance": server.name}
    ).fetch(as_dict=True)
    return sorted(
        rows, key=lambda r: (not r.get("is_default", False), r["dandiset_id"])
    )


def _clear_default(user_id: str, instance: str) -> None:
    for row in (
        DandiRegisteredDandiset
        & {"user_id": user_id, "dandi_instance": instance, "is_default": 1}
    ).fetch("KEY"):
        DandiRegisteredDandiset().update1({**row, "is_default": 0})


def add_user_dandiset(
    user_id: str,
    dandiset_id: str,
    server: DandiServer,
    description: str | None = None,
    is_default: bool = False,
) -> None:
    """
    Register (or re-register) a dandiset on *server* for *user_id*.

    If *is_default* is True, the user's previous default on that server is cleared
    (only one default per server).

    Args:
        user_id: User identifier.
        dandiset_id: DANDI dandiset ID, e.g. ``'000123'``.
        description: Optional human-readable label, such as the dandiset title.
        is_default: Whether to make this the default dandiset.
        server: DANDI server the dandiset is on.
    """
    instance = server.name
    row = {
        "user_id": user_id,
        "dandiset_id": dandiset_id,
        "description": description or "",
        "is_default": int(is_default),
        "dandi_instance": instance,
        "created_timestamp": datetime.now(),
    }
    with DandiRegisteredDandiset.connection.transaction:
        if is_default:
            _clear_default(user_id, instance)
        DandiRegisteredDandiset().insert1(row, replace=True)


def remove_user_dandiset(user_id: str, dandiset_id: str, server: DandiServer) -> None:
    """
    Remove a dandiset *user_id* registered on *server*.

    Args:
        user_id: User identifier.
        dandiset_id: Dandiset ID to remove.
        server: DANDI server the dandiset is on.
    """
    (
        DandiRegisteredDandiset
        & {
            "user_id": user_id,
            "dandiset_id": dandiset_id,
            "dandi_instance": server.name,
        }
    ).delete_quick()


def set_default_dandiset(user_id: str, dandiset_id: str, server: DandiServer) -> None:
    """
    Mark *dandiset_id* as the default for *user_id* on *server*.

    Args:
        user_id: User identifier.
        dandiset_id: Dandiset ID to set as default.
        server: DANDI server the dandiset is on.
    """
    instance = server.name
    key = {"user_id": user_id, "dandiset_id": dandiset_id, "dandi_instance": instance}
    with DandiRegisteredDandiset.connection.transaction:
        target = (DandiRegisteredDandiset & key).fetch1("KEY")
        _clear_default(user_id, instance)
        DandiRegisteredDandiset().update1({**target, "is_default": 1})
