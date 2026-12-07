# Scheduling source selections from Streamlit

The Streamlit NWB Export page writes to the 001 worker's existing `NwbExportJob`,
`NwbExportModality`, and `NwbExportLogStatus` tables in one transaction. The
queue assigns `nwb_job_id` on insert. Rerunning a failed job reuses that ID;
each new submission creates its own job. The worker
uses the same status transitions, validation table and polling service as legacy
exports. The GUI shows the signed-in user's recent jobs, output paths and errors.

## Queue setup

1. Stop existing NWB workers before changing an existing schema. With DataJoint
   configured for the intended database, preview the in-place upgrade.

   ```sh
   uv run --python 3.13 --extra nwb python -m scripts.upgrade_nwb_source_queue --schema u19_nwb_production
   ```

   Repeat with `--apply` to make the change. It preserves job IDs, session values,
   modality rows, history and validation records, removes the session foreign
   key, and adds the nullable `source_request` column. If the preview
   `request_id` column exists, the upgrade removes it and its index. DataJoint
   0.14 handles column changes through `Table.alter()`. The upgrade uses SQL
   only to remove the legacy session foreign key and indexed preview column,
   which `Table.alter()` cannot change. For a fresh schema, import
   `u19_pipeline.nwb_production` to create the tables.

2. Start the updated worker with `uv run --python 3.13 --extra nwb python -m
   u19_pipeline.automatic_job.cronjob_nwb_export_enhanced`. It must be able to
   read `/mnt/cup/braininit/Data` and write its `Processed/NWB` subdirectory.
   The worker uses the schema's DataJoint jobs table to reserve one queue pass
   at a time. If a worker is killed without releasing its reservation, the
   next pass clears it once the reservation's database connection has closed
   (and, on the same host, its PID has exited). Reservations made by another
   database account are not cleared automatically; confirm that worker has
   stopped, then run `nwb_production.schema.jobs.complete("nwb_export_job", {})`.
3. Deploy the scheduler with the same DataJoint database and a read-only mount.
   Deploy the updated worker before accepting source selections. Older workers may not understand the updated source snapshot.

## Source snapshot

New jobs write to `Processed/NWB/<queue_schema>/<nwb_job_id>.nwb`. The schema
directory keeps test and production job IDs separate on the shared mount.
Jobs queued with the version-1 snapshot keep their existing UUID filenames. `source_request` holds
a version-2 dictionary for new jobs with `source`,
`behavior_path`, and optional `recording` (`modality`, `path`, optional
`recording_id`). Registered jobs store the session key in the request and job
columns. Manual jobs leave all three session columns null. The worker rechecks
the registered session and the exact recording link, and uses the selected
paths rather than searching for another recording.

The behavior log is required for these Towers conversions. Imaging uses the
selected ScanImage TIFF or the TIFFs at the top level of the folder, preferring
`originalStacks` when present. Electrophysiology uses the selected SpikeGLX run
with synchronized raw AP and available LF data. The worker checks input size
against available space and publishes the file after the converter completes.
Existing queue clients can continue submitting session-based jobs. The source
picker schedules local NWB outputs.

## DANDI upload

A validated job stops at status 3 (VALIDATION, shown as "Ready for review")
with its file on disk. On the NWB Export Jobs page the owner saves a DANDI API
key and registers dandisets they own in DANDI settings, then uses "Upload to
DANDI" on the job. That records `NwbExportJobDandi` (dandiset, server,
`upload_status=0`) and moves the job to UPLOAD in one transaction. The worker
uploads into the dandiset's draft, then moves the job to UPLOADED and COMPLETED.
Creating dandisets, embargo, metadata and publishing stay on the DANDI website.

The `dandi_instance` row in `lab.FeatureFlag` picks the DANDI server for the
whole database: `production` or `sandbox`, with the sandbox used when the row
is missing. Users never choose it. Keys, registered dandisets and upload
requests record the server they belong to, and rows for another server are
ignored, so a sandbox key or dandiset ID is never sent to production. The
website encrypts keys with the same `NWB_DANDI_KEY_HEX` master key as the
worker, so both containers need that variable.

Run `scripts/upgrade_nwb_source_queue.py` to add the server columns to an
existing schema. Keys saved before the upgrade have no server and must be saved
again.

Manual sources are available to signed-in lab users under the shared Data root.
The root check is a filesystem boundary. DataJoint ownership checks apply to
registered selections. Manual sources may contain work without discoverable
ownership, and lab storage permissions should reflect who may export that work.
The worker checks alignment and rechecks paths when it runs, so missing or
incompatible inputs result in a failed job. It does not make immutable copies
of the source data.
