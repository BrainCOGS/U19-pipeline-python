-- One-off repair for #229: move the session trials that MATLAB wrote to the
-- wrong table since 2026-11-25 back into the SessionBlock.Trial part table.
--
-- Run it only after the fix (SessionBlock.Trial instead of SessionBlockTrial) is
-- pulled everywhere that imports u19_pipeline, including the automation VM.
-- Otherwise the next import of the old code creates _session_block_trial again.
--
-- Needs ALTER, DROP, INSERT and SELECT on u19_acquisition. Run it statement by
-- statement and compare each check with the expected result before going on.

USE u19_acquisition;

-- 1. Checks. Expected on 2026-12-07: 134165 rows (more if sessions ran since),
--    first 2026-11-25, overlap 0, orphans 0. Nothing references this table, so
--    the last query returns no rows.
SELECT COUNT(*) AS n, MIN(session_date) AS first, MAX(session_date) AS last
FROM _session_block_trial;

SELECT COUNT(*) AS overlap
FROM _session_block_trial t
JOIN _session_block__trial o
  USING (subject_fullname, session_date, session_number, block, trial_idx);

SELECT COUNT(*) AS orphans
FROM _session_block_trial t
LEFT JOIN _session_block b
  USING (subject_fullname, session_date, session_number, block)
WHERE b.block IS NULL;

SELECT table_schema, table_name, constraint_name
FROM information_schema.key_column_usage
WHERE referenced_table_schema = 'u19_acquisition'
  AND referenced_table_name = '_session_block_trial';

-- 2. Rename the table first, so MATLAB stops writing to it. After this,
--    acquisition.SessionBlockTrial in MATLAB maps to _session_block__trial again.
RENAME TABLE _session_block_trial TO _session_block_trial_moved_20261207;

-- 3. Copy the rows. A plain INSERT stops on a duplicate instead of hiding it.
INSERT INTO _session_block__trial
  (subject_fullname, session_date, session_number, block, trial_idx)
SELECT subject_fullname, session_date, session_number, block, trial_idx
FROM _session_block_trial_moved_20261207;

-- 4. Every moved row must now be in the part table. Expected: missing 0.
SELECT COUNT(*) AS missing
FROM _session_block_trial_moved_20261207 m
LEFT JOIN _session_block__trial o
  USING (subject_fullname, session_date, session_number, block, trial_idx)
WHERE o.trial_idx IS NULL;

-- 5. Drop the moved table only once step 4 returns 0.
DROP TABLE _session_block_trial_moved_20261207;
