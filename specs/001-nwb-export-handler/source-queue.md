# Scheduling source selections from Streamlit

The Streamlit NWB Export page writes to the 001 worker's existing `NwbExportJob`,
`NwbExportModality`, and `NwbExportLogStatus` tables in one transaction. The
queue assigns `nwb_job_id` on insert. Rerunning a failed job reuses that ID;
each new submission creates its own job. The worker
uses the same status transitions, validation table and polling service as legacy
exports. The GUI shows the signed-in user's recent jobs, output paths and errors.

## Queue setup

The full checklist, with the flags and how to roll back, is
[docs/nwb_rollout.md](../../docs/nwb_rollout.md).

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

2. Start the updated worker. On u19proc, cron runs
   `u19_pipeline/automatic_job/call_cronjob_nwb_export.sh`, which works through the
   queue and exits (`cronjob_nwb_export_enhanced --until-idle`). By hand, `uv run
   --python 3.13 --extra nwb python -m
   u19_pipeline.automatic_job.cronjob_nwb_export_enhanced` polls until stopped. It must be able to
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
a version-3 dictionary for new jobs with `source`,
`behavior_path`, and optional `recording` (`modality`, `path`, optional
`recording_id`). Registered jobs store the session key in the request and job
columns. Manual jobs leave all three session columns null. The worker rechecks
the registered session and the exact recording link, and uses the selected
paths rather than searching for another recording.

The behavior log is required for these Towers conversions. Imaging uses the
selected ScanImage TIFF or the TIFFs at the top level of the folder, preferring
`originalStacks` when present. Electrophysiology uses the selected SpikeGLX run
with synchronized raw AP and available LF data. Its `recording` can also hold
`behavior_lines` (`{"source": "analog", "channels": [trial, iteration]}`) when
ViRMEn's pulses are on analog (XA) inputs of the sync file, and `laser_channel`,
the XA input with the laser command, which adds the `laser_pulses` intervals. The
page asks for both; the converter can't detect either. The worker checks input size
against available space and publishes the file after the converter completes.
Existing queue clients can continue submitting session-based jobs. The source
picker schedules local NWB outputs.

### What to export from the recording

These fields of `recording` say what goes in the file. Requests of versions 1 and 2 have
none of them, and still export all raw data.

| Field | Meaning |
|---|---|
| `raw` | Electrophysiology: the bands to write, any of `["ap", "lf"]`. Imaging: `true` or `false`. Missing means all raw data. |
| `sorted` | Electrophysiology: one sorter folder per probe, `{"imec0": "<folder>"}`. The folder holds `spike_times.npy`, or has one child that does. Units go through the converter's `convert_to_file`, with the labels of a `bombcell*` folder beside the sorting. |
| `suite2p` | Imaging: a Suite2p output folder, or a list of them, through the converter's `convert_suite2p`. The TIFFs are still read, for the frame times. |
| `stopped_early` | Imaging: the user confirmed that TIFFs which look incomplete are the whole acquisition. Set only by a rerun, see below. |

A request needs raw data, processed results, or both, with these limits:

- Raw data with sorted units needs a sorting for every probe, because the converter
  writes raw data only for the sorted probes.
- Raw imaging and Suite2p results are separate files, so they are separate jobs.

The page lists the folders of the recording's `recording_process.Processing` jobs that
hold results, with job ID and date. It never preselects one; a user can also give another
folder. The worker checks every folder again: it must be under `Data`, without linked
subfolders. A sorting is refused if its path, or the file its sorter read, names another
probe, or if nothing names a probe and the recording has several. The converter then
compares channel positions and sample count. For Suite2p it compares the frame count,
the file list and sample pixels.

### Imaging that looks incomplete

When the last TIFF is full and the header asked for more volumes, nothing shows whether
files are missing. The worker fails the job with an error that starts with
`Imaging looks incomplete:`. The jobs page shows the reason, and **Rerun job** offers the
confirmation "The acquisition was stopped early, and these are all of its files." That
sets `stopped_early`, and the job log and the file's `notes` record it.

## DANDI upload

A validated job stops at status 3 (VALIDATION, shown as "Ready for review")
with its file on disk. On the NWB Export Jobs page the owner saves a DANDI API
key and registers dandisets they own in DANDI settings, then uses "Upload to
DANDI" on the job. That records `NwbExportJobDandi` (server, dandiset,
`upload_status=0`) and moves the job to UPLOAD in one transaction. The worker
uploads into the dandiset's draft, then moves the job to UPLOADED and COMPLETED.
Creating dandisets, embargo, metadata and publishing stay on the DANDI website.

The owner chooses the server for every key, dandiset and upload: "DANDI (public
archive)" (`production`) or "DANDI sandbox (testing)" (`sandbox`). There is no default.
`dandi_instance` is part of the primary key of `DandiCredentials`,
`DandiRegisteredDandiset` and `NwbExportJobDandi`, so a user has one key per server and a
job can have one upload per server. The worker uses only the server recorded for the
upload, with the key saved for that server. A missing or unknown server is never sent;
the job goes back to review.

The file check records the file's SHA256, and the worker compares the copy it is about to
send. A file that changed since review is refused; **Rerun job** then checks it again.

DANDI names a file by subject, session and modalities, and the session is only the date.
The worker adds what the file holds, so exports of one session don't collide, for example
`sub-X_ses-20260224_desc-units-imec0_ecephys.nwb` (`upload_label` in
`source_request.py`). It never replaces a file: the same content counts as uploaded, and
other content at that path is refused with a message.

After an upload to one server, the owner can send the same file to the other
(COMPLETED → UPLOAD). A second upload to the same server is refused.

The website encrypts keys with the same `NWB_DANDI_KEY_HEX` master key as the worker, so
both need the same value.

`scripts/upgrade_nwb_source_queue.py` changes the keys of an existing schema. Rows
without a server get `unknown`, which matches no server, so those keys and dandisets
must be entered again.

## Jobs from the first job page

Those jobs have no `source_request`. The worker builds one (version 3) from the job's
session, its modality rows and the selected processing jobs, saves it, and continues from
the job's current status (`u19_pipeline/nwb_export/old_jobs.py`). It refuses a job that
lists several results for one probe or field of view, or both ephys and imaging, instead
of guessing. Jobs that name their inputs in `export_parameters` keep the session-based path.

That page stored a dandiset when a job was submitted, before anyone reviewed the file.
Such a choice never starts an upload: the job waits in review. The page also let the output
path be anything, so the worker only accepts an `.nwb` file inside the Data folders.

## What the website path leaves out

The converter can do more than the queue asks of it:

| Not exported | Why, and what it needs |
|---|---|
| Recordings that stop during the last trial | The converter refuses a trial whose iterations have no time. It needs a rule for cropping that trial, and the file must say it was cropped. |
| GLM-HMM states, laser TTL checks, photostimulation | These read analysis files that each lab member keeps in their own format. Convert these sessions with the converter's command line. |
| Suite2p output split over several folders | Mesoscope recordings have one folder per field of view. The request and the worker accept a list, but the page offers one folder. |
| Raw data of all probes with units of some | The converter writes raw data only for sorted probes. Export the units and the raw data as two jobs. |
| A choice of bombcell folder | The converter refuses a sorting with several `bombcell*` folders beside it. |
