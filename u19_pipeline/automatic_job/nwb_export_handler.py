"""
Background processor for NWB export jobs.

This module handles the automated processing of NWB export jobs through
the pipeline stages: data validation, NWB conversion, and validation.
"""

import ast
import json
import os
import re
import time
import traceback
from collections.abc import Callable
from datetime import datetime
from functools import partial
from pathlib import Path

import u19_pipeline.automatic_job.params_config as config
import u19_pipeline.utils.slack_utils as slack_utils
from u19_pipeline import acquisition, nwb_production
from u19_pipeline.nwb_export.conversion import with_imaging_modality
from u19_pipeline.nwb_export.dandi.instance import SERVERS
from u19_pipeline.nwb_export.dandi.upload_client import sha256_of
from u19_pipeline.nwb_export.details import details_metadata, read_details
from u19_pipeline.nwb_export.old_jobs import EXPLICIT_INPUTS, lab_path, request_for_job
from u19_pipeline.nwb_export.reservation import reserve_queue_pass
from u19_pipeline.nwb_export.review_notes import check_settled, review_notes
from u19_pipeline.nwb_export.source_checks import source_notes
from u19_pipeline.nwb_export.source_request import (
    DATA_ROOT,
    convert_sources,
    describe_contents,
    job_output,
    resolve_sources,
    session_matches,
    upload_label,
)
from u19_pipeline.nwb_export_enums import NwbExportStatusEnum
from u19_pipeline.nwb_production_utils import (
    recording_ids_for_session,
    validate_behavior_data_exists,
    validate_ephys_data_exists,
    validate_imaging_data_exists,
)


def _job_output(job: dict) -> Path:
    return job_output(job, queue_schema=nwb_production.schema.database)


def short_message(error: Exception) -> str:
    """The error in at most the 512 characters that the status log and page hold.

    The converter names the file first and the remedy last, so a long message loses
    its middle, and paths are written from the Data folder.
    """
    message = str(error).replace(f"{DATA_ROOT}/", "")
    if len(message) <= 512:
        return message
    return f"{message[:180]} ... {message[-327:]}"


def _literal(raw: str):
    # str() of numpy numbers, as the first job page stored them, is "np.int64(5)".
    return ast.literal_eval(re.sub(r"np\.\w+\(([^()]*)\)", r"\1", raw))


def _parse_number_list(raw) -> list:
    """
    Parse a probe_numbers / fov_numbers value into a list of ints.

    NwbExportModality stores these as a JSON-array string (e.g. "[0, 1, 2]"),
    but the value may already be a list/None. Returns an empty list for NULL.
    """
    if raw is None:
        return []
    if isinstance(raw, (list, tuple)):
        return list(raw)
    try:
        return list(json.loads(raw))
    except (ValueError, TypeError):
        try:
            return list(_literal(raw))
        except (ValueError, SyntaxError, TypeError):
            return []


def _parse_export_params(raw) -> dict:
    """
    Parse a job's export_parameters value into a dict.

    Stored as a JSON string (or a Python-repr string in early versions); may also
    already be a dict or None. Returns an empty dict on failure.
    """
    if raw is None:
        return {}
    if isinstance(raw, dict):
        return raw
    try:
        return dict(json.loads(raw))
    except (ValueError, TypeError):
        try:
            return dict(_literal(raw))
        except (ValueError, SyntaxError, TypeError):
            return {}


def _adopt_old_job(job: dict) -> None:
    """Give a job of the first job page the source request it stands for.

    That page stored no input paths. Jobs that name their inputs in
    ``export_parameters`` keep the session-based conversion.
    """
    if job.get("source_request") is not None:
        return
    params = _parse_export_params(job.get("export_parameters"))
    if EXPLICIT_INPUTS & set(params) or os.environ.get("NWB_EXPORT_DATA_ROOT"):
        return
    if not params and job.get("export_parameters") not in (None, "", "{}"):
        raise ValueError("The export parameters of this old job cannot be read.")
    key = {"nwb_job_id": job["nwb_job_id"]}
    modalities = []
    for row in (nwb_production.NwbExportModality & key).fetch(as_dict=True):
        stored = row.get("probe_numbers") or row.get("fov_numbers")
        numbers = _parse_number_list(stored)
        if stored and not numbers:
            raise ValueError(
                f"The {row['modality_name']} numbers of this old job cannot be read."
            )
        modalities.append({**row, "numbers": numbers})
    session = {field: job[field] for field in acquisition.Session().primary_key}
    schema = str(nwb_production.schema.database)
    adopted = {
        "source_request": request_for_job(session, modalities, params),
        "output_filepath": str(
            DATA_ROOT / "Processed" / "NWB" / schema / f"{job['nwb_job_id']}.nwb"
        ),
    }
    nwb_production.NwbExportJob().update1({**key, **adopted})
    job.update(adopted)


def _find_old_output(job: dict) -> Path:
    """The file of a session-based job, whose path may be of the website's mount.

    The first job page let that path be anything, so it must lead into the Data folders.
    """
    path = Path(job["output_filepath"])
    if not path.exists():
        path = lab_path(str(path))
    roots = [DATA_ROOT]
    if other := os.environ.get("NWB_EXPORT_DATA_ROOT"):
        roots.append(Path(other))
    target = path.resolve()
    if target.suffix != ".nwb" or not any(
        target.is_relative_to(root.resolve()) for root in roots
    ):
        raise ValueError(
            f"The output of this job is not an .nwb file inside the Data folders: {path}"
        )
    if path.exists() and str(path) != job["output_filepath"]:
        nwb_production.NwbExportJob().update1(
            {"nwb_job_id": job["nwb_job_id"], "output_filepath": str(path)}
        )
    return path


def _dandi_uploads(job: dict) -> list[dict]:
    key = {"nwb_job_id": job["nwb_job_id"]}
    return (nwb_production.NwbExportJobDandi & key).fetch(as_dict=True)


def _requested_uploads(job: dict) -> list[dict]:
    """Uploads the owner asked for on the website, which records a known server.

    The first job page saved a dandiset, without a server, when a job was submitted.
    That was before anyone reviewed the file, so it does not count.
    """
    return [
        row
        for row in _dandi_uploads(job)
        if row["upload_status"] == 0 and row["dandi_instance"] in SERVERS
    ]


def _withdraw_uploads(job: dict) -> None:
    for row in _requested_uploads(job):
        key = {field: row[field] for field in ("nwb_job_id", "dandi_instance")}
        (nwb_production.NwbExportJobDandi & key).delete_quick()


def _uploaded(job: dict) -> bool:
    return any(row["upload_status"] == 1 for row in _dandi_uploads(job))


def _back_to_review(reason: str) -> tuple[int, dict]:
    """The status and log entry of a job whose owner still has to ask for an upload."""
    return int(NwbExportStatusEnum.VALIDATION), {
        "error_message": f"{reason} Review the file, then choose where to upload it.",
        "error_exception": None,
    }


def _source_request(job: dict) -> dict | None:
    request = job.get("source_request")
    if request is None:
        return None  # Jobs that name their inputs use the original session-based path.
    if not isinstance(request, dict):
        raise TypeError("The job has no source snapshot.")
    return request


def _validate_registered_source(job: dict, request: dict) -> dict | None:
    from u19_pipeline import behavior, lab, recording, subject

    user_id = job["user_id"]
    if not (lab.User & {"user_id": user_id}):
        raise ValueError("The submitter no longer has a lab account.")
    key = {field: job.get(field) for field in acquisition.Session().primary_key}
    if request["source"] == "manual_paths":
        if (
            any(value is not None for value in key.values())
            or request.get("session") is not None
        ):
            raise ValueError(
                "Manual source requests cannot include registered session fields."
            )
        return None

    if any(value is None for value in key.values()):
        raise ValueError("The registered session key is incomplete.")
    if not session_matches(request.get("session"), key):
        raise ValueError(
            "The registered session key does not match the source snapshot."
        )
    owned = subject.Subject & {"user_id": user_id}
    coowned = subject.SubjectCoowners & {"coowner": user_id, "active": 1}
    if not (
        behavior.TowersSession & key & [owned.proj(), coowned.proj("subject_fullname")]
    ):
        raise ValueError("The registered Towers session is no longer accessible.")
    if selected := request.get("recording"):
        recording_id = selected.get("recording_id")
        if type(recording_id) is not int:
            raise ValueError("The source snapshot is missing the linked recording ID.")
        rec = recording.Recording & {
            "recording_id": recording_id,
            "recording_modality": selected["modality"],
        }
        if not (recording.Recording.BehaviorSession & rec & key):
            raise ValueError(
                "The selected recording is no longer linked to the behavior session."
            )
    return key


def _registered_session(job: dict) -> dict | None:
    """The job's session with its subject's nickname; None for hand-picked sources."""
    from u19_pipeline import subject

    session = {field: job.get(field) for field in acquisition.Session().primary_key}
    if any(value is None for value in session.values()):
        return None
    animal = subject.Subject & {"subject_fullname": session["subject_fullname"]}
    return {**session, "subject_nickname": animal.fetch1("subject_nickname")}


class NwbExportHandler:
    """Handler for NWB export job processing pipeline."""

    @staticmethod
    def pipeline_handler_main():
        """
        Main processing loop - queries active jobs and dispatches to handlers.

        This function is called repeatedly by the cronjob to process all active
        NWB export jobs through their pipeline stages.
        """
        jobs = nwb_production.schema.jobs
        table_name = nwb_production.NwbExportJob.table_name
        # One reservation covers the whole queue pass, including the conversion.
        key = {}
        if not reserve_queue_pass(jobs, table_name, key):
            return
        try:
            NwbExportHandler._process_active_jobs()
        finally:
            jobs.complete(table_name, key)

    @staticmethod
    def _process_active_jobs():
        completed = int(NwbExportStatusEnum.COMPLETED)
        failed = int(NwbExportStatusEnum.FAILED)
        # Checked files wait for their owner to review them and request an
        # upload; the website moves their jobs to UPLOAD.
        active_jobs = nwb_production.worker_jobs().fetch(as_dict=True)

        print(f"Processing {len(active_jobs)} active NWB export jobs...")

        for job in active_jobs:
            current_status = job["status_id"]
            also = None

            try:
                # Dispatch to the appropriate handler based on current status,
                # using NwbExportStatusEnum values consistently.
                if current_status == int(NwbExportStatusEnum.QUEUED):
                    success, error_info = NwbExportHandler.process_data_validation(job)
                    next_status = (
                        int(NwbExportStatusEnum.DATA_VALIDATION) if success else failed
                    )

                elif current_status == int(NwbExportStatusEnum.DATA_VALIDATION):
                    success, error_info = NwbExportHandler.process_nwb_conversion(job)
                    next_status = (
                        int(NwbExportStatusEnum.PROCESSING) if success else failed
                    )

                elif current_status == int(NwbExportStatusEnum.PROCESSING):
                    success, error_info = NwbExportHandler.process_validation(job)
                    next_status = (
                        int(NwbExportStatusEnum.VALIDATION) if success else failed
                    )

                elif current_status == int(
                    NwbExportStatusEnum.UPLOAD
                ) and not _requested_uploads(job):
                    if _uploaded(job):
                        # An earlier worker stopped before it stored the status.
                        next_status = int(NwbExportStatusEnum.UPLOADED)
                        error_info = {}
                    else:
                        next_status, error_info = _back_to_review(
                            "This upload has no DANDI server recorded, "
                            "so it was not sent."
                        )

                elif current_status == int(
                    NwbExportStatusEnum.UPLOADED
                ) and not _uploaded(job):
                    next_status, error_info = _back_to_review(
                        "No finished upload is recorded for this job."
                    )

                elif (
                    current_status
                    in (
                        int(NwbExportStatusEnum.VALIDATION),
                        int(NwbExportStatusEnum.UPLOAD),
                    )
                    and not job["nwb_file_hash"]
                ):
                    next_status = int(NwbExportStatusEnum.PROCESSING)
                    error_info = {
                        "error_message": "It is not recorded which file was checked, "
                        "so the file is checked again before it can be uploaded."
                    }
                    # The owner asks again once they have seen the new report.
                    also = partial(_withdraw_uploads, job)

                elif current_status == int(NwbExportStatusEnum.UPLOAD):
                    success, error_info = NwbExportHandler.process_upload(job)
                    # A finished upload already stored its status.
                    next_status = current_status if success else failed

                elif current_status == int(NwbExportStatusEnum.UPLOADED):
                    # Upload finished previously; finalize.
                    success, error_info = (
                        True,
                        {"error_message": None, "error_exception": None},
                    )
                    next_status = completed

                else:
                    continue  # Unknown status, skip

                # Update status if changed
                if next_status != current_status:
                    NwbExportHandler.update_status_pipeline(
                        {"nwb_job_id": job["nwb_job_id"]},
                        current_status,
                        next_status,
                        error_info,
                        also=also,
                    )

                    if next_status == completed:
                        slack_message = (
                            f"NWB export completed: Job #{job['nwb_job_id']}"
                        )
                        try:
                            slack_utils.send_slack_update_notification(
                                config.slack_webhooks_dict.get(
                                    "nwb_export_notification"
                                ),
                                slack_message,
                                job,
                            )
                        except Exception as e:
                            print(f"Failed to send Slack notification: {e}")

                    elif next_status == failed:
                        try:
                            slack_utils.send_slack_error_notification(
                                config.slack_webhooks_dict.get(
                                    "nwb_export_notification"
                                ),
                                error_info,
                                job,
                            )
                        except Exception as e:
                            print(f"Failed to send Slack error notification: {e}")

            except Exception as e:
                # Log unexpected errors
                print(f"Error processing job {job['nwb_job_id']}: {e}")
                traceback.print_exc()

                error_info = {
                    "error_message": short_message(e),
                    "error_exception": traceback.format_exc()[:4095],
                }
                NwbExportHandler.update_status_pipeline(
                    {"nwb_job_id": job["nwb_job_id"]},
                    current_status,
                    failed,
                    error_info,
                )

            time.sleep(1)  # Brief pause between jobs

    @staticmethod
    def process_data_validation(job: dict) -> tuple[bool, dict]:
        """
        Validate that source data exists for all modalities.

        Args:
            job: Job record dictionary

        Returns:
            Tuple of (success, error_info)
        """
        error_info = {"error_message": None, "error_exception": None}

        try:
            print(f"Validating data for job {job['nwb_job_id']}...")

            _adopt_old_job(job)
            request = _source_request(job)
            if request is not None:
                _job_output(job)
                resolve_sources(request)
                read_details(request)
                _validate_registered_source(job, request)
                return True, error_info

            # The session that this job exports is the acquisition.Session referenced
            # by the NwbExportJob primary key. Derive its key from the job record.
            session_key = {
                k: job[k] for k in acquisition.Session().primary_key if k in job
            }

            # Modalities to export are recorded in NwbExportModality (one row per
            # modality_name). Branch on modality_name to run the right validation.
            modalities = (
                nwb_production.NwbExportModality & {"nwb_job_id": job["nwb_job_id"]}
            ).fetch(as_dict=True)

            for modality in modalities:
                modality_name = modality["modality_name"]

                if modality_name == "behavior":
                    valid, error_msg = validate_behavior_data_exists(session_key)
                    if not valid:
                        raise ValueError(f"Behavior validation failed: {error_msg}")

                elif modality_name == "ephys":
                    # The job record carries only the acquisition.Session key, not
                    # recording_id. Resolve the recording(s) for this session via
                    # the BehaviorSession Part table, then validate each.
                    recording_ids = recording_ids_for_session(session_key)
                    if not recording_ids:
                        raise ValueError(
                            f"Ephys validation failed: no recording linked to "
                            f"session {session_key}"
                        )
                    probe_numbers = _parse_number_list(modality.get("probe_numbers"))
                    for rid in recording_ids:
                        recording_key = {"recording_id": rid}
                        valid, error_msg = validate_ephys_data_exists(
                            recording_key, probe_numbers
                        )
                        if not valid:
                            raise ValueError(
                                f"Ephys validation failed for recording {rid}: {error_msg}"
                            )

                elif modality_name == "imaging":
                    # Same session -> recording hop as ephys above; the imaging
                    # tables hang off recording.Recording, not off a separate
                    # Scan key.
                    recording_ids = recording_ids_for_session(session_key)
                    if not recording_ids:
                        raise ValueError(
                            f"Imaging validation failed: no recording linked to "
                            f"session {session_key}"
                        )
                    fov_numbers = _parse_number_list(modality.get("fov_numbers"))
                    for rid in recording_ids:
                        valid, error_msg = validate_imaging_data_exists(
                            {"recording_id": rid}, fov_numbers
                        )
                        if not valid:
                            raise ValueError(
                                f"Imaging validation failed for recording {rid}: {error_msg}"
                            )

            print(f"Data validation passed for job {job['nwb_job_id']}")
            return True, error_info

        except Exception as e:
            error_info["error_message"] = short_message(e)
            error_info["error_exception"] = traceback.format_exc()[:4095]
            print(f"Data validation failed for job {job['nwb_job_id']}: {e}")
            return False, error_info

    @staticmethod
    def process_nwb_conversion(job: dict) -> tuple[bool, dict]:
        """
        Convert source data to an NWB file using the shared converter.

        Resolves input paths and runs the converter (tank_lab_to_nwb's imaging
        conversion for imaging jobs, TowersNWBConverter otherwise) via the shared
        u19_pipeline.nwb_export.conversion module (same code path as the CLI in
        scripts/run_nwb_export.py), writes the NWB file and records the actual
        file size on the job.

        Args:
            job: Job record dictionary

        Returns:
            Tuple of (success, error_info)
        """
        from u19_pipeline.nwb_export.conversion import (
            resolve_input_paths,
            run_conversion_to_file,
        )

        error_info = {"error_message": None, "error_exception": None}

        try:
            print(f"Converting data to NWB for job {job['nwb_job_id']}...")

            _adopt_old_job(job)
            request = _source_request(job)
            if request is not None:
                from u19_pipeline.nwb_export.conversion import (
                    converter_metadata,
                    query_metadata,
                )

                paths = resolve_sources(request)
                details = read_details(request)
                key = _validate_registered_source(job, request)
                contents = describe_contents(paths)
                size_gb = convert_sources(
                    paths,
                    _job_output(job),
                    metadata=(
                        converter_metadata(query_metadata(key), contents)
                        if key
                        else details_metadata(details, contents)
                    ),
                    session_date=key["session_date"] if key else None,
                    subject_id=details.get("subject", {}).get("subject_id"),
                    imaging=details.get("imaging"),
                )
                nwb_production.NwbExportJob().update1(
                    {"nwb_job_id": job["nwb_job_id"], "actual_file_size_gb": size_gb}
                )
                return True, error_info

            export_params = with_imaging_modality(
                _parse_export_params(job.get("export_parameters")),
                (
                    nwb_production.NwbExportModality & {"nwb_job_id": job["nwb_job_id"]}
                ).fetch(as_dict=True),
            )
            session_key = {
                "subject_fullname": job["subject_fullname"],
                "session_date": str(job["session_date"]),
                "session_number": int(job["session_number"]),
            }

            virmen_file, kilosort_dir = resolve_input_paths(job, export_params)

            output_path = _find_old_output(job)
            output_path.parent.mkdir(parents=True, exist_ok=True)

            size_gb = run_conversion_to_file(
                job=job,
                export_params=export_params,
                session_key=session_key,
                virmen_file=virmen_file,
                kilosort_dir=kilosort_dir,
                output_path=str(output_path),
            )

            nwb_production.NwbExportJob().update1(
                {"nwb_job_id": job["nwb_job_id"], "actual_file_size_gb": size_gb}
            )

            print(f"NWB conversion completed for job {job['nwb_job_id']}")
            return True, error_info

        except Exception as e:
            error_info["error_message"] = short_message(e)
            error_info["error_exception"] = traceback.format_exc()[:4095]
            print(f"NWB conversion failed for job {job['nwb_job_id']}: {e}")
            return False, error_info

    @staticmethod
    def process_validation(job: dict) -> tuple[bool, dict]:
        """
        Validate the generated NWB file and record a validation result.

        Runs an HDF5 integrity check and, if nwbinspector is importable, the NWB
        Inspector. Inserts a single NwbExportValidation row (idempotent on retry)
        and updates actual_file_size_gb. A file that passes has its SHA256 recorded,
        so the upload can tell that it is still the same file.

        Args:
            job: Job record dictionary

        Returns:
            Tuple of (success, error_info)
        """
        error_info = {"error_message": None, "error_exception": None}

        try:
            print(f"Validating NWB file for job {job['nwb_job_id']}...")

            source_job = _source_request(job) is not None
            output_path = _job_output(job) if source_job else _find_old_output(job)
            if not output_path.exists():
                raise FileNotFoundError(f"NWB file not found: {output_path}")

            file_size_gb = output_path.stat().st_size / (1024**3)
            # Taken before the checks, so a change during them is also found.
            file_hash = sha256_of(output_path)

            # ── HDF5 integrity: open and read top-level keys ──────────────────
            hdf5_ok = False
            top_keys: list = []
            try:
                import h5py

                with h5py.File(output_path, "r") as f:
                    top_keys = list(f.keys())
                hdf5_ok = bool(top_keys)
            except Exception as exc:
                hdf5_ok = False
                error_info["error_message"] = f"HDF5 integrity check failed: {exc}"[
                    :255
                ]

            # ── NWB Inspector (optional) ──────────────────────────────────────
            inspector_ran = False
            inspector_passed = True
            warnings_count = 0
            errors_count = 0
            report_messages: list = []
            try:
                import nwbinspector  # type: ignore[ty:import-not-found]  # NWB extra.

                inspect_fn = getattr(nwbinspector, "inspect_nwbfile", None)
                if inspect_fn is None:
                    raise AttributeError("nwbinspector.inspect_nwbfile not available")
                for msg in inspect_fn(nwbfile_path=str(output_path)):
                    importance = str(getattr(msg, "importance", ""))
                    report_messages.append(
                        {
                            "importance": importance,
                            "message": str(getattr(msg, "message", "")),
                            "check": str(getattr(msg, "check_function_name", "")),
                        }
                    )
                    if "ERROR" in importance.upper():
                        errors_count += 1
                    else:
                        warnings_count += 1
                inspector_ran = True
                inspector_passed = errors_count == 0
            except ImportError:
                print(
                    "nwbinspector not importable; skipping NWB Inspector (not a failure)."
                )
            except Exception as exc:
                # Inspector itself errored; the file can still be reviewed, but
                # the report must not say it passed.
                inspector_passed = False
                print(f"NWB Inspector run failed: {exc}")
                report_messages.append({"inspector_error": str(exc)})

            if source_job and hdf5_ok:
                from pynwb import validate  # type: ignore[ty:import-not-found]  # NWB extra.

                schema_errors = validate(path=output_path)
                errors_count += len(schema_errors)
                report_messages.extend(
                    {
                        "importance": "ERROR",
                        "message": str(error),
                        "check": "NWB schema",
                    }
                    for error in schema_errors
                )
                if schema_errors:
                    error_info["error_message"] = (
                        f"NWB schema validation returned {len(schema_errors)} error(s)."
                    )

            if hdf5_ok:
                notes = review_notes(output_path)
                if source_job:
                    notes += source_notes(
                        output_path, job["source_request"], _registered_session(job)
                    )
                report_messages = [*notes, *report_messages]

            validation_passed = hdf5_ok and errors_count == 0

            report_json = json.dumps(
                {
                    "top_level_keys": top_keys,
                    "inspector_ran": inspector_ran,
                    "messages": report_messages,
                }
            )

            validation_record = {
                "nwb_job_id": job["nwb_job_id"],
                "validation_timestamp": datetime.now(),
                "validation_passed": validation_passed,
                "validation_report_json": report_json,
                "file_size_gb": file_size_gb,
                "nwb_inspector_passed": inspector_passed,
                "hdf5_integrity_passed": hdf5_ok,
                "metadata_complete_passed": hdf5_ok,
                "validation_warnings_count": warnings_count,
                "validation_errors_count": errors_count,
            }

            # Insert ONCE. On a cronjob retry a row may already exist for this
            # nwb_job_id (primary key); replace it rather than crashing on a
            # duplicate-key insert.
            job_pk = {"nwb_job_id": job["nwb_job_id"]}
            nwb_production.NwbExportValidation().insert1(
                validation_record, replace=True
            )
            nwb_production.NwbExportJob().update1(
                {
                    **job_pk,
                    "actual_file_size_gb": file_size_gb,
                    "nwb_file_hash": file_hash if validation_passed else None,
                }
            )

            if not validation_passed:
                error_info["error_message"] = (
                    error_info["error_message"]
                    or f"NWB validation failed (hdf5_ok={hdf5_ok}, errors={errors_count})"
                )
                print(f"NWB validation failed for job {job['nwb_job_id']}")
                return False, error_info

            print(f"NWB validation passed for job {job['nwb_job_id']}")
            return True, error_info

        except Exception as e:
            error_info["error_message"] = short_message(e)
            error_info["error_exception"] = traceback.format_exc()[:4095]
            print(f"NWB validation failed for job {job['nwb_job_id']}: {e}")
            return False, error_info

    @staticmethod
    def process_upload(job: dict) -> tuple[bool, dict]:
        """
        Upload a reviewed NWB file to the dandiset its owner chose.

        The website moves a job from VALIDATION (ready for review) to UPLOAD
        only after recording the chosen dandiset in NwbExportJobDandi. The
        upload goes to the server recorded there, with the owner's API key for that
        server, into the dandiset's draft; publishing stays on the DANDI website.
        A finished upload and the job's new status are stored together.

        Args:
            job: Job record dictionary

        Returns:
            Tuple of (success, error_info)
        """
        from u19_pipeline.nwb_export.dandi.upload_client import (
            ChangedFileError,
            DandiUploadClient,
        )

        error_info = {"error_message": None, "error_exception": None}
        upload_pk = None
        try:
            requested = _requested_uploads(job)
            if len(requested) != 1:
                raise RuntimeError(
                    f"This job has {len(requested)} requested uploads to a known DANDI "
                    "server, not one."
                )
            if not job["nwb_file_hash"]:
                raise RuntimeError("This file has not been checked yet.")
            [request] = requested
            server = SERVERS[request["dandi_instance"]]
            dandiset_id = request["dandiset_id"]
            upload_pk = {
                "nwb_job_id": job["nwb_job_id"],
                "dandi_instance": server.name,
            }
            api_key = nwb_production.get_dandi_api_key(job["user_id"], server)
            if not api_key:
                raise RuntimeError(
                    f"No {server.label} API key is saved for {job['user_id']}. "
                    "Save one in DANDI settings on the NWB Export Jobs page."
                )
            output_path = (
                _job_output(job)
                if _source_request(job) is not None
                else _find_old_output(job)
            )

            if not server.sandbox:
                check_settled(output_path)

            print(
                f"Uploading job {job['nwb_job_id']} to {server.name} dandiset {dandiset_id}..."
            )
            asset_id = DandiUploadClient(
                api_key=api_key, dandiset_id=dandiset_id, sandbox=server.sandbox
            ).upload(
                output_path,
                sha256=job["nwb_file_hash"],
                label=upload_label(_source_request(job), job.get("session_number")),
            )

            finished = {
                **upload_pk,
                "upload_status": 1,
                "dandi_asset_id": asset_id,
                "upload_timestamp": datetime.now(),
                "upload_error_message": None,
            }
            NwbExportHandler.update_status_pipeline(
                {"nwb_job_id": job["nwb_job_id"]},
                int(NwbExportStatusEnum.UPLOAD),
                int(NwbExportStatusEnum.UPLOADED),
                error_info,
                also=lambda: nwb_production.NwbExportJobDandi().update1(finished),
            )
            print(f"DANDI upload complete for job {job['nwb_job_id']}")
            return True, error_info

        except Exception as e:
            error_info["error_message"] = short_message(e)
            error_info["error_exception"] = traceback.format_exc()[:4095]
            print(f"DANDI upload failed for job {job['nwb_job_id']}: {e}")
            if isinstance(e, ChangedFileError):
                # A rerun then checks the file before anyone can upload it.
                nwb_production.NwbExportJob().update1(
                    {"nwb_job_id": job["nwb_job_id"], "nwb_file_hash": None}
                )
            if upload_pk is not None:
                nwb_production.NwbExportJobDandi().update1(
                    {**upload_pk, "upload_error_message": str(e)[:512]}
                )
            return False, error_info

    @staticmethod
    def update_status_pipeline(
        job_key: dict,
        old_status: int,
        new_status: int,
        error_info: dict,
        also: Callable[[], None] | None = None,
    ):
        """
        Update job status and log transition.

        Args:
            job_key: Job identifier dictionary
            old_status: Previous status ID
            new_status: New status ID
            error_info: Dictionary with error_message and error_exception
            also: Writes to make in the same transaction
        """
        print(
            f"Updating job {job_key['nwb_job_id']}: status {old_status} -> {new_status}"
        )
        nwb_production.update_job_status(
            job_key,
            NwbExportStatusEnum(new_status),
            error_message=error_info.get("error_message"),
            error_exception=error_info.get("error_exception"),
            old_status=old_status,
            also=also,
        )
