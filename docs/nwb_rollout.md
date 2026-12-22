# Rolling out NWB exports

The website queues export jobs, and a worker on u19proc converts them. Both parts are
installed switched off: the website pages need the `nwb_export` flag, and the worker's
cron line (every 15 minutes) is commented out in `u19_pipeline/automatic_job/crontab_example`. Nothing is
exported or uploaded until a user asks for it on the website.

Do steps 1 to 7 with the test database (`u19_test_`) first, then with production
(`u19_`).

## Before you start

- A host that can read `/mnt/cup/braininit/Data` and write
  `/mnt/cup/braininit/Data/Processed/NWB`. Exports stay there until someone deletes
  them. A raw ephys export is about as large as its AP and LF files, before compression.
  Exports of sorted units or Suite2p results without raw data are far smaller.
- `uv` on `u19prod`'s `PATH`. The worker has its own environment
  (`~/uv_envs/nwb_export`), because the `nwb` and `pipeline` extras conflict.
- One encryption key for saved DANDI keys, the same for the website and the worker.
  Make it once with `openssl rand -hex 32`, and never commit it. Without it, exports
  work and DANDI uploads don't. If it changes, users must save their DANDI keys again.

- Optional settings in the worker's `nwb_export.env`: `NWB_INSTITUTION` (default
  "Princeton University") and `NWB_UPLOAD_DIR`, a scratch folder for copies of files being
  uploaded. Without it, uploads use a hard link beside the file.
- Full names (`lab.User.full_name`, first and last) and labs (`lab.UserLab`) of the people
  who export. Without them, their files can't go to the public DANDI archive.

## Checklist

1. **Stop the worker.** On every host that may run one, `pgrep -af cronjob_nwb_export`
   should print nothing, and `crontab -l` should have no active NWB line.
2. **Upgrade the schema.** Back it up, preview, apply. A second `--apply` should report
   that every table is up to date.

   ```sh
   mysqldump -h <host> -u <user> -p u19_nwb_production > nwb_production_backup.sql
   uv run --python 3.13 --extra nwb python -m scripts.upgrade_nwb_source_queue --schema u19_nwb_production
   uv run --python 3.13 --extra nwb python -m scripts.upgrade_nwb_source_queue --schema u19_nwb_production --apply
   ```

   Existing rows keep their values. DANDI keys, dandisets and upload rows now name their
   DANDI server; rows from before the upgrade get `unknown`. Users enter those keys and
   dandisets again, once for each server they use.
3. **List the old jobs**, unfinished and failed. Keep the list for step 7.

   ```python
   nwb_production.active_jobs() - {"status_id": 3}
   nwb_production.NwbExportJob & {"status_id": -1}
   ```

   Don't change them. The worker carries unfinished ones to review.
4. **Deploy the worker.** Merge this repository first, because an older worker refuses the
   newer requests (version 3). As `u19prod`:

   ```sh
   mkdir -p ~/.config/u19 ~/flock_dir ~/log
   install -m 600 /dev/null ~/.config/u19/nwb_export.env   # then add: NWB_DANDI_KEY_HEX=<key>
   ~/Datajoint_projs/U19-pipeline_python/u19_pipeline/automatic_job/call_cronjob_nwb_export.sh
   ```

   With an empty queue it builds its environment and exits with status 0. Then add the
   NWB line from `crontab_example` to `crontab -e`, without the leading `#`. Cron starts
   it every 15 minutes; it works through the queue and exits, and `flock` prevents a
   second copy.
5. **Deploy the website** with `NWB_DANDI_KEY_HEX` in its `.env`. `compose.yml` mounts
   the data read-only.
6. **Set the flag.** The website picks it up within a minute.

   ```python
   from u19_pipeline import lab

   lab.FeatureFlag.insert1(
       {"flag_name": "nwb_export", "flag_value": "enabled"}, replace=True
   )
   ```
7. **Finish the old jobs.** After the next cron runs, the unfinished ones from step 3 should
   be "Ready for review (3)". A job whose upload had already finished becomes "Completed (6)".
   No old job uploads by itself, even if a dandiset was chosen when it was submitted.
   Files that were already in review are checked again, because no hash was recorded for them.
   Then have their owners use **Rerun job** on the failed ones. Look at the error of any
   that fail again. Some must be queued again on **NWB Export**, for example a job that
   listed several sortings of one probe; its error says so.

## Check that it works

- On **NWB Export**, queue a small behavior-only session of your own. After the next cron
  run, **NWB Export Jobs** shows it as "Ready for review (3)", and the file exists at the
  path shown.
- Do the same with one imaging and one ephys session. To keep the files small, choose
  sorted units without raw data, and Suite2p results.
- The job's page lists the messages from the file check.
- `~/log/cronlog_nwb_export` has no traceback, and
  `nwb_production.schema.jobs` is empty between runs.
- In **DANDI settings**, choose "DANDI sandbox (testing)", save a sandbox key and add a
  sandbox dandiset. Then upload one reviewed file to it. The same file can still go to
  "DANDI (public archive)" afterwards.

## Rolling back

1. Set `nwb_export` to `disabled`. The pages disappear within a minute; queued jobs stay.
2. Comment out the cron line. A running conversion can finish, or be killed: the next
   run clears its reservation, and its job continues from its last status.
3. If needed, redeploy the previous website and worker. They can still queue and convert on
   the upgraded tables, but must not be used for DANDI: the server is now part of those
   tables' keys. An older worker fails jobs that were queued with version 3; rerun them once
   the newer one is back. Only the backup restores the old keys and the session foreign
   key, without any jobs added since.
