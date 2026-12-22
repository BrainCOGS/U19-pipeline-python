# Behavior-to-recording alignment (u19-alignment)

The one description of how the BrainCOGS U19 pipeline puts two-photon imaging and Neuropixels recordings on the ViRMEn
behavior clock. The code is `packages/u19-alignment` (`u19_alignment`). The ephys `BehaviorSync` table, the Python port of
`SyncImagingBehavior` (`u19_pipeline.utils.imaging_behavior_sync`; production still populates that table from MATLAB, and
`tests/golden` compares the two), the U19 NWB export and the NWB converter (tank-lab-to-nwb) call it. Part A is the rules as
they are now.
Part B (sections 1-10) is the reference and the history: how the sending side and the MATLAB pipeline work, the measurements
behind each rule, and what changed when.

This merges `docs/imaging_behavior_sync.md` (now Part B), the alignment parts of `docs/nwb_export.md` and the converter's
`docs/imaging-timing.md` (2026-12-18). Those pages link here and keep only what's specific to them.

## Part A. The rules

### Imaging: the link

In each iteration ViRMEn's `updateDAQSyncSignals` sends `[block, trial, iteration]` over I2C; ScanImage stamps each packet on
its own clock and stores it in the header of the frame being scanned, `I2CData = {{12.807774195, [1,0,1,0,1,0]} }`
(three little-endian uint16 values; `u19_alignment.i2c`, strict: exactly 6 bytes, every packet must parse; the getSyncInfo
port `parse_scanimage_sync` is lenient like the MATLAB). Each packet is a pair of times for one event: its arrival on the
ScanImage clock and its iteration's logged time on ViRMEn's elapsed clock, `trial.start + trial.time(iteration)`
(`u19_alignment.behavior.IterationClock`, which includes the trial running when the log was saved, `log.currentTrial` with
`log.currentIt` saved iterations).

### Imaging: the clock fit (`u19_alignment.imaging.clock`)

One straight line per ScanImage acquisition and per ViRMEn clock run, from elapsed time to ScanImage time:

1. Match every packet to a logged iteration (`match_packets`). Strict (the converter): a packet the log doesn't hold, or
   packets out of order, is an `AlignmentError` (wrong log?). The DataJoint path passes `on_unmatched="skip"`.
2. Leave out each trial's first iteration: trial setup runs between stamping its time and sending its packet (section 9).
3. Least squares, then reject packets further from the median residual than max(5 x MAD, 5 ms) (MAD x 1.4826, over the kept
   packets), refit, until the kept set stops changing (at most 50 passes, never below two packets). This drops the one packet
   per trial that end-of-trial work delays by hundreds of ms (section 8).
4. Frame time on the elapsed clock = `(frameTimestamps_sec - intercept) / slope`.

**Quality check** (`fit_clock(strict=True)` raises, `strict=False` warns with `AlignmentWarning` and records
`ClockFit.qc_failures`): at most 100 ppm between the clocks, at most 5 % of the fitted packets rejected, at least 100
packets, and the **1st and 95th percentiles of the fitted packets' residuals** (first iterations left out) within 10 ms.
The 95th, not the 99th: on Mark Ioffe's rig ScanImage stamps packets in ~10 ms steps and ~1 % of packets arrive 10 ms to 1 s
late in stalls, so the 99th sat at 8-11 ms in all 40 of his sessions (31 failed) although the lines fit to 4-9 ppm. Packets
are never early, so the 1st percentile catches a wrong line. With the 95th, all 40 pass (p1 -5.5 to -0.8 ms, p95 0.6 to
6.4 ms).

**Several fits.** Each acquisition restarts the ScanImage clock, so each gets its own line (`fit_frame_times`), and
forward-fill of labels stops at acquisition boundaries. A ViRMEn restart within one log restarts the elapsed clock: a block
whose first iteration is earlier than the previous block's last starts a new run (`IterationClock.block_runs`; m73
2023-06-18, block 3 restarts at 0.49 s, one line gave 559,152 ppm, two give 6.53 / 6.66 ppm). A frame takes the run of the
latest matched packet at or before it. Detection is per block only (a restart inside a block isn't seen).

Frames outside the packets (imaging usually runs longer on both ends) are extrapolated along the same line.

### Imaging: frame labels (`u19_alignment.imaging.labels.frame_labels`)

What `SyncImagingBehavior` stores, following the production MATLAB:

- each frame takes its first packet's `[block, trial, iteration]`; interior frames with no packet repeat the last frame that
  had one (never across an acquisition boundary); frames before the first and after the last packet get 0;
- **aborted trial**: in each contiguous run of a block's frames (as the MATLAB does, not over the whole block; D12), frames of
  the trial after the block's last logged one, the trial running when ViRMEn stopped, are cleared (`aborted`); a trial
  further past the log is an error;
- **partly imaged trial** (U19-pipeline-matlab#72, `trial_fully_imaged`): the trial's packets, matched to its logged
  iteration times, place it on the ScanImage clock by their median offset; unless one acquisition ran from its first to its
  last iteration, give or take one frame period, its frames are cleared (`partly_imaged`). The span checked is the trial's
  first labelled frame to its last (D10: kept on purpose, MATLAB uses the last run and gets a follow-up), and every frame of
  it counts for the one-acquisition test, with or without a packet (D9, as MATLAB).

These labels say which header received a packet, not when the iteration happened: a trial's first labelled frame can have
started just before the trial or run up to a frame late (section 9). To find a trial's frames, compare frame times with the
trial's start and stop times.

### Imaging: the NWB files

The NWB export calls the converter (`tank_lab_to_nwb.imaging.convert.convert_session` / `.suite2p.convert_suite2p`), and the
converter calls the functions above (strict). What the converter adds is NWB-specific and described in its
`docs/imaging-timing.md`: one acquisition per file; `session_start_time` moved back by whole microseconds so no frame is
negative (`derived.session_start_shift_seconds`); the trial in progress as `processing/behavior/in_progress_*` series; the
`scanimage_frames` (labels, `clock_run` when several runs), `scanimage_i2c_packets` and `scanimage_alignment` tables (every
fit's slope, intercept, offset, the gated residual percentiles, `labels.partly_imaged_trials`, `labels.aborted_trials`). A
caller that already aligned the TIFFs can pass the result in: `prepare_session(..., alignment=ImagingAlignment(...))`.

### The clock convention

- Imaging sessions use the ViRMEn behavior clock, starting at `log.session.start` (moved earlier as above). Each ViRMEn
  clock run keeps its own offset to the session clock (the converter's per-block clock offsets).
- Never align through wall clocks: the ScanImage and ViRMEn PCs disagreed by 0.15 to 0.96 s across the sessions checked,
  with the sign changing between days. Alignment is content-based, through the I2C packets.
- Ephys exports put behavior on the probe clock (`BehaviorSync`). A job with both imaging and ephys is refused: one clock for
  both hasn't been decided.

### How far to trust imaging frame times

| Source of error | Size |
|---|---|
| Packet scatter | about 1 ms (0.45 to 3.7 ms kept std on Mark's sessions). How far packets sit from the line, not frame-time error |
| Clock rate difference | 3 to 9 ppm, corrected by the slope |
| Delay from the logged time to the packet's arrival | A constant, not measured, no upper bound from the ViRMEn source. Frame times run early by it |
| Time within a frame | A timestamp marks the frame's start; scanning it takes up to one frame period |
| Display delay | The logged time and the packet come before the display updates, by an unmeasured amount |

### Ephys

`u19_alignment.ephys.pulses` decodes the trial and iteration pulses (NIDQ digital word, or OneBox analog XA1/XA2 thresholded at
half the positive input range when there's no digital word) and assigns iteration rises to trials with a 6 ms lead window,
moving a single first-iteration pulse up to 10 ms ahead when the log's counts say so. Regular sync also accepts a
recording cut during the last trial when all earlier counts match, the last trial's pulses follow the logged prefix
(compared by the median offset at both ends of the prefix, since single frames jitter by about 10 ms),
and the file ends before the next expected pulse. The stored vectors stop with the recorded prefix. Other count
mismatches in pulse mode are refused, including a short final trial when recording continues.
`u19_alignment.ephys.clock.probe_sync` maps each probe's clock onto the behavior stream with a piecewise-linear fit to the
1 Hz sync wave. On Ryan Cho's 2026-01-21 session the probe runs fast: `rate_difference_ppm` -4.656, 20.35 ms ahead by the
end. Each iteration is timed by its own pulse (`ITERATION_TIME = "edge"`). See the package README.

See the [production alignment rollout](../../../README.md#production-alignment-rollout) before deploying these imports.

### Where each rule is tested

`packages/u19-alignment/tests` (the package), `tests/golden` (the MATLAB goldens: synthetic, and the real ef932 /
ef505 sessions when `U19_SYNC_GOLDEN_DIR` is set; known, kept differences are strict xfails: D10, MATLAB's trial-count and
single-run quirks, the acquisition-boundary rule), and the converter's `tests/test_imaging_nwb.py`
(`test_frame_times_and_labels_are_u19_alignments`).

# Part B. Reference and history

*Sections 1-9 were verified 2026-08-26 against `U19-pipeline-python`, `U19-pipeline-matlab`, and `ViRMEn` source, and against
a real recording (`ef932_act131_08072026_00001_00001.tif` + its behavior log). Where they describe code, they describe it as
it was then; Part A is current.*

## TL;DR

There is **no shared hardware clock and no TTL-edge alignment** for 2p imaging.
Instead, ViRMEn sends the current `[block, trial, iteration]` numbers to the
ScanImage computer **on every ViRMEn display iteration**, over an I2C-style
serial link bit-banged on two NI-DAQ digital lines. ScanImage stamps each
received packet into the TIFF header of the microscope frame being acquired at
that moment. Synchronization is therefore **content-based**: every imaging
frame carries the behavioral coordinate that was active when it was acquired,
and the offline sync step just decodes those headers, cleans them up, and
stores per-frame vectors in the `u19_imaging_pipeline.SyncImagingBehavior`
DataJoint table.

```
ViRMEn PC (behavior rig)                          ScanImage PC (microscope)
────────────────────────                          ─────────────────────────
runtimeCodeFun (every iteration)
  logger.logTick() → [block, trial, iter]
  updateDAQSyncSignals(data)
    └─ nidaqI2C('send', data)   ── 2 DO lines ──▶ ScanImage I2C input
       (CLK + DTA, I2C protocol,                    └─ appends packet to the
        6 bytes = 3 × uint16 LE)                       ImageDescription tag of
                                                       the current TIFF frame
                                                       "I2CData = {{t,[b0..b5]}}"

                       OFFLINE (nightly populate_tables.m, MATLAB)
                       ────────────────────────────────────────────
     imaging_pipeline.SyncImagingBehavior.makeTuples
       ├─ getSyncInfo MEX (C++/libtiff): parse every frame's header
       ├─ + behavior .mat log ("log.block")
       └─ → per-frame block/trial/iteration vectors + frame-span tables
            stored in u19_imaging_pipeline.SyncImagingBehavior
```

## 1. The sending side (ViRMEn repo)

Every ViRMEn experiment's runtime function ends each iteration with
(e.g. `ViRMEn/experiments/LSTT_Stationary_TrialStructure_EF.m:738-743`):

```matlab
loggingIndices = vr.logger.logTick(vr, vr.sensorData, vr.isLick, true);
if RigParameters.hasDAQ
    updateDAQSyncSignals(vr.iterFcn(loggingIndices));
end
```

- `ExperimentLog.logTick()` (`ViRMEn/experiments/classes/ExperimentLog.m:513-581`)
  logs position/velocity/etc. for the current iteration and returns exactly
  `[numel(obj.block), obj.writeIndex, obj.currentIt]` = **[block #, trial #,
  iteration #]**, all 1-based. `[0 0 0]` before the first trial starts.
- `vr.iterFcn` comes from `smallestUIntStorage(maxTrialDuration/minIterationDT)`
  — in practice a cast to **uint16** (that is why the reader decodes uint16).
- `updateDAQSyncSignals` (`ViRMEn/experiments/common/updateDAQSyncSignals.m`)
  sends only when trial ≠ 0 and iteration ≠ 0. For imaging rigs
  (`RigParameters.hasSyncComm == true`) it calls
  `nidaqI2C('send', data, true, false)` — the other branches (`nidaqSync`,
  `SyncPulses`, …) are the parallel-port / TTL schemes used by ephys and
  widefield rigs, not by 2p.
- `nidaqI2C` (`ViRMEn/experiments/daq/nidaqI2C.cpp`, a MEX compiled per rig;
  initialized in `initializeDAQ.m` with
  `nidaqI2C('init', nidaqDevice, nidaqPort, syncClockChannel, syncDataChannel)`)
  bit-bangs a full I2C write transaction — start condition, 7-bit slave
  address 0, write bit, ACK slots, then the payload bytes MSB-first — on two
  digital output lines clocked at 1 MHz from a hardware counter. The payload
  is the 3 uint16 values = **6 bytes, little-endian**. Transmission runs in a
  background thread so it never blocks the render loop.

ScanImage's standard **I2C sync feature** receives this on its dedicated
input and appends each packet, with its own frame-clock timestamp, to the
`ImageDescription` TIFF tag of the frame being scanned when the packet
arrived.

## 2. What lands in the TIFF header (verified on real data)

Each TIFF page (= microscope frame) description contains, among others:

```
frameNumbers = 1001
acquisitionNumbers = 1
frameTimestamps_sec = 19.918480740          ← imaging frame clock (s)
epoch = [2026  8  7 12  3 13.109]           ← wall-clock datevec of clock zero
I2CData = {{19.925094135, [1,0,1,0,83,2]} } ← {i2c_timestamp, [6 bytes]}
```

`[1,0,1,0,83,2]` decodes (3 × uint16 LE) to **block 1, trial 1, iteration 595**.

Real-file facts that the sync logic must (and does) handle:

- Frames acquired before the first trial have `I2CData = {}` (in the sample
  file: the first 643 of 2000 frames, ≈12.8 s of pre-behavior imaging).
- ViRMEn iterations (~50–120 Hz) and frames (50.2 Hz here) are
  incommensurate: most frames carry one packet, some carry **two**, some
  carry **none** even mid-session.
- Iteration is non-decreasing within a trial and resets to 1 at each trial
  transition; trial transitions in the header match the behavior log.

## 3. The reading side (U19-pipeline-matlab repo)

`imaging_pipeline.SyncImagingBehavior` (a `dj.Computed`,
`schemas/+imaging_pipeline/SyncImagingBehavior.m`; near-identical legacy
variants exist in `+imaging/` and `+meso/`) does, per FOV (`TiffSplit`):

1. **Load behavior**: the session's `.mat` log (path from
   `acquisition.SessionStarted.new_remote_path_behavior_file`), take
   `log.block`, run `fixLogs` to backfill missing trialType/choice.
2. **Parse every TIFF** of the FOV in `file_number` order with
   `getSyncInfo(file, 'uint16')` — a **compiled C++ MEX**
   (`utils/imagingSync/getSyncInfo.cpp`, ~270 lines, libtiff). Its `.m` file
   is only a doc stub; the runtime uses `getSyncInfo.mexa64/w64/maci64`. It
   returns per file: acquisition number, `epoch`, `frameTimestamps_sec` per
   frame, the **first** I2C packet's timestamp per frame (NaN if none), and
   the decoded `[block; trial; iteration]` matrix (zeros where no packet).
3. **Stitch files**: express all times relative to the first file's `epoch`
   (`etime` offsets); build per-file frame numbers (`sync_im_frame`) and a
   global frame counter that resets when the acquisition number increments
   (`sync_im_frame_global`).
4. **Forward-fill gaps**: interior runs of frames with no packet inherit the
   values of the last frame that had one (leading/trailing runs stay 0 —
   they are genuinely outside behavior). Warn if a gap exceeds 2 s
   (`cfg.minBehaviorSecs`).
5. **Sanity checks / hacks**: `block==0 ⇔ trial==0`; a trial index equal to
   `numTrials+1` for a block is a forcibly-terminated trial absent from the
   log → its frames are zeroed; larger overshoots are errors. Behavior block
   wall-clock start times (`block.start`) are cross-checked against the
   imaging wall clock of each block's first frame (`binarySearch` with
   tolerance, plus a relative-positioning step to absorb clock drift between
   the two computers — the wall clocks are *only* used for this sanity check,
   never for the frame assignment itself).
6. **Spans**: with `SplitVec` (runs of equal values), compute first/last
   frame per behavior block, per trial, and per iteration (iterations that
   fell between frames inherit the previous iteration's span).
   A trial only gets a span if imaging covered all of it. Its packets,
   matched to the logged iteration times, place the trial on the imaging
   clock, and one acquisition's frames must run from its first to its last
   iteration (give or take a frame). A trial where imaging started or
   stopped partway through, or that falls in the gap between two
   acquisitions, gets an empty span, like a trial that was never imaged. Its
   block/trial/iteration labels are set to 0, and its iteration spans are empty.
   Block spans are trimmed to the first and last retained behavioral frames
   (or empty when no complete trial remains). Imaging frames are preserved.
7. **Insert** into `u19_imaging_pipeline.SyncImagingBehavior`:

| field | content |
|---|---|
| `sync_im_frame` | frame # within its TIFF file (1-based) |
| `sync_im_frame_global` | global frame # in the scan |
| `sync_behav_block_by_im_frame` | behavior block per frame (0 = none) |
| `sync_behav_trial_by_im_frame` | behavior trial per frame |
| `sync_behav_iter_by_im_frame` | behavior iteration per frame |
| `sync_im_frame_span_by_behav_block` | [first, last] frame per block |
| `sync_im_frame_span_by_behav_trial` | [first, last] frame per trial |
| `sync_im_frame_span_by_behav_iter` | per-trial (nIter × 2) frame spans |

*(Quirk, kept for compatibility: the stored iteration spans are offset by
+1 relative to the trial/block span convention — MATLAB adds `span(1)`
instead of `span(1)-1` when flattening.)*

### Who runs it

- The Python automation (`u19_pipeline/automatic_job/recording_handler.py`)
  populates `ImagingPipelineSession` / `AcquiredTiff`; the legacy path shells
  out to MATLAB via `automatic_job/ingest_scaninfo_shell.sh` →
  `scripts/populate_Imaging_AcquiredTiff.m` (TIFF splitting / ScanInfo).
- `SyncImagingBehavior` itself is populated by the **nightly MATLAB cron**
  `scripts/populate_tables.m` (same script that populates the pupillometry
  and posture sync tables): `populate(imaging_pipeline.SyncImagingBehavior)`.
- The Python repo declares the table (`u19_pipeline/meso.py:85`,
  `imaging_pipeline.py`) but its `make` lives only in MATLAB.

### Readable vs. compiled ("encoded") code — verified inventory

| piece | runtime form | source available? |
|---|---|---|
| `SyncImagingBehavior.m` (×3 variants) | plain MATLAB | yes — fully readable |
| `getSyncInfo` | compiled MEX (ELF, links libtiff) | yes — `getSyncInfo.cpp`; the `.m` is a doc-only stub |
| `binarySearch` | compiled MEX | yes — `binarySearch.c` (3rd-party, Avi Ziskind); `.m` is a doc stub |
| `SplitVec.m` | plain MATLAB | yes (copies in both repos) |
| `nidaqI2C` | MEX built on the rig (no binary in repo) | yes — `nidaqI2C.cpp` |
| true p-code | only `connect_tech.p`, `cprintf.p` etc. | unrelated to sync |

So nothing in the sync path is irrecoverably encoded; the "different beast"
parts are ordinary C/C++ MEX files whose sources are checked in.
`~/neuro-data` contains no `.m` files — just the TIFF and the behavior log.

## 4. Python port (new in this repo)

[`u19_pipeline/utils/imaging_behavior_sync.py`](../../../u19_pipeline/utils/imaging_behavior_sync.py)
reimplements the whole offline chain without MATLAB:

- `parse_scanimage_sync(tif)` — port of `getSyncInfo.cpp` using **tifffile**
  (no byte-level TIFF parsing; per-page `description` + regex, first packet
  per frame, uint16-LE decode).
- `sync_imaging_behavior(tif_files, log)` — port of
  `SyncImagingBehavior.makeTuples` (stitching, forward-fill, aborted-trial
  hack, spans). Returns a dict with the exact DataJoint field names and
  1-based conventions. The wall-clock drift-correction step is simplified to
  an ordering check (it was only ever a sanity check).
- `frame_times_on_behavior_clock(sync, log)` — **new**: maps every frame's
  I2C-tagged iteration to its behavior time (`trial.start +
  trial.time[iter-1]`) and fits a linear clock mapping, yielding a timestamp
  for *all* frames (including un-synced lead-in) on the ViRMEn clock — this
  is the "clock vector" needed for NWB.

Verified on the sample session (2000 frames; imaging stops during trial 3,
so trial 3 gets no span):

```
$ uv run python -m u19_pipeline.utils.imaging_behavior_sync \
      ~/neuro-data/ef932_act131_08072026_00001_00001.tif \
      --behavior-mat ~/neuro-data/Session_..._ef932_act131_20260807_1.mat
1 file(s), 2000 frames
frames with behavior info: 1047 (52.4%)
  block 1: trials 1-2, frames 644-1690
  trial 1 frame span: [644, 1176]
  trial 2 frame span: [1177, 1690]
  trial 3 frame span: (not imaged)
  trial 4 frame span: (not imaged)
  trial 5 frame span: (not imaged)
behavior-clock fit: slope=0.999997709, offset=-11.027s, residual std=1.2 ms
```

Frame spans match an independent raw-header decode exactly. The fit rejects
late packets (section 8) before fitting; the 1.2 ms residual is the scatter of
the packets it keeps. Do not read clock drift off this single-file slope: 40 s
of baseline cannot resolve a few ppm, and the long-baseline figure is about
+5 ppm (section 8). An earlier version of this fit had no rejection and reported
+28 ppm and 10.4 ms here; both numbers were artifacts of one late packet.

## 5. Building an NWB file from this

> **The export no longer works this way.** NWB export calls `tank-lab-to-nwb`'s
> imaging conversion, which aligns frames from the same I2C packets with its own
> code and verifies the file (see [`docs/nwb_export.md`](../../../docs/nwb_export.md) §3). This section records
> the earlier neuroconv recipe and its measurements, which the converter's
> results were checked against.

**Ecosystem note**: *spikeinterface* is for extracellular ephys and has no
role here. For imaging the relevant NWB stack is **roiextractors** (raw
imaging extractors) + **neuroconv** (interfaces, metadata, temporal
alignment) + **pynwb** (trials, behavior). Checked against neuroconv 0.10.0 /
roiextractors 0.9.0 / pynwb 4.1.0:

- `neuroconv.datainterfaces.ScanImageImagingInterface` reads modern ScanImage
  TIFFs (BigTIFF, multi-file, volumetric — `tif.is_scanimage` is True for our
  files) into a `TwoPhotonSeries`.
- Every neuroconv interface inherits the temporal-alignment API:
  `get_original_timestamps()`, `set_aligned_timestamps()`,
  `set_aligned_starting_time()`, `align_by_interpolation()`.
- `Suite2pSegmentationInterface` covers the processed side (ROIs, dF/F) if
  suite2p output is added later.

### Recipe

The header gives us everything needed to put imaging and behavior on one
clock — that is exactly what `frame_times_on_behavior_clock` computes:

```python
from u19_pipeline.utils.imaging_behavior_sync import (
    sync_imaging_behavior,
    load_behavior_log,
    frame_times_on_behavior_clock,
)
from neuroconv.datainterfaces import ScanImageImagingInterface
from pynwb import TimeSeries

log = load_behavior_log(behavior_mat)
sync = sync_imaging_behavior(tif_files, log)
timestamps, slope, offset, res = frame_times_on_behavior_clock(sync, log)

interface = ScanImageImagingInterface(file_path=tif_files[0])
interface.set_aligned_timestamps(timestamps)  # imaging now on ViRMEn clock
nwbfile = interface.create_nwbfile(metadata=...)  # TwoPhotonSeries w/ timestamps

# trials table straight from the spans / behavior log
for i, tr in enumerate(log.block.trial):
    nwbfile.add_trial(start_time=tr.start, stop_time=tr.start + tr.duration)
    # + columns: trialType, choice, cuePos, ...
    # Do NOT add frame spans from sync['sync_im_frame_span_by_behav_trial']:
    # they are packet-based and one frame late at the onset of over half the
    # trials (section 9). Derive frame membership from the timestamps.

# per-iteration behavior (position, velocity) as TimeSeries on the same clock
# t = tr.start + tr.time;  data = tr.position / tr.velocity

# per-frame sync vectors as auxiliary TimeSeries so the mapping survives:
# sync['sync_behav_{block,trial,iter}_by_im_frame'] with the frame timestamps
```

Choices worth noting:

- **Clock choice**: use the ViRMEn session clock as the NWB timebase (trials
  and behavior arrays are already in it; `session_start_time` =
  `log.initialTimestamp`). Imaging gets explicit per-frame `timestamps`
  instead of a start+rate pair — this also absorbs the ~5 ppm drift between
  the two computers (about 8 ms over a 29-minute session).
- **Sub-frame accuracy**: the linear fit is good to ~1 ms (packet scatter),
  well inside one 20 ms frame at 50 Hz. If per-iteration precision is ever needed, the I2C packet
  timestamps (`sync_time`) pin individual iterations to the imaging clock at
  millisecond level.
- **Multi-file / volumetric sessions**: pass all split TIFFs in order;
  `ScanImageImagingInterface` accepts `file_paths=[...]` and `plane_index`
  for the 5-slice fastZ stacks, and the sync vectors are per *frame* (page),
  so slice handling only affects how timestamps are subset.
- The `u19_pipeline/utils/matlab_utils.py` helpers (by Ben Dichter/Cody
  Baker) already convert the loaded `log` structs to dicts, so the behavior
  side of a full `NWBConverter` can reuse them.

### Smoke test (ran on the sample session)

The recipe above was executed for real against the sample data (neuroconv
0.10.0): `ScanImageImagingInterface` opened the 620 MB BigTIFF and, because
of the 5-slice fastZ stack, exposed it as a **volumetric** series of **400
volumes** (2000 pages / 5 slices), with `get_original_timestamps()` returning
400 volume timestamps. (This smoke test predates the per-plane export; see
[`docs/nwb_export.md`](../../../docs/nwb_export.md) §3 for the current layout.) Aligning with
`set_aligned_timestamps(ts[::5][:400])`
(one behavior-clock timestamp per volume, from
`frame_times_on_behavior_clock`) and building the file produced:

```
nwbfile: 2026-08-07 12:03:17.783000-04:00 | trials: 179 | acq: ['TwoPhotonSeries']
TwoPhotonSeries n timestamps: 400 | t[0]=-11.028 t[-1]=28.710 (behavior clock s)
trial 1 row: {'start_time': 1.757, 'stop_time': 12.400,
              'first_im_frame': 644, 'last_im_frame': 1176}
```

Cross-check: trial 1 starts at 1.757 s on the behavior clock, and page 644,
the first page carrying a trial-1 packet, maps to ≈1.78 s. That 23 ms is not
alignment error: trial 1's first packet was sent late (section 9), and the
trial actually starts inside page 642. Negative timestamps are the ~11 s of
imaging acquired before ViRMEn behavior started (frames with `I2CData = {}`).

### Relationship to the existing NWB export branches

This repo already has an NWB export backend on the remote branches
`nwb-export-backend`, `fix/nwb-export-handler-schema` and
`feat/nwb-export-handler-completion` (~8.4k lines: `u19_pipeline/nwb_export/`
state machine, readiness checks, output validation, DANDI upload client, and
the `automatic_job/nwb_export_handler.py` cronjob). Its modality registry
declares `imaging-raw` / `imaging-processed`, **but imaging conversion is not
wired yet** — the handler raises
*"could not resolve imaging Scan … imaging export not yet wired"* (TODO at
`nwb_export_handler.py:247-254` on that branch). The sync module and recipe
in this document are the missing ingredient for that TODO: resolve the scan's
TIFFs, run `sync_imaging_behavior` + `frame_times_on_behavior_clock` (or
fetch the stored vectors from `u19_imaging_pipeline.SyncImagingBehavior`),
and hand the aligned timestamps to `ScanImageImagingInterface`.

## 6. Which clock is `trial.start` on? (and the ~27 ms NWB offset)

Short answer: `trial.start` is on ViRMEn's `vr.timeElapsed` clock, which is
zeroed at **block start**, not at `log.session.start`. NWB zeroes its timeline
at `session.start`. The gap between the two is the offset, and it must be read
out of each session's log rather than assumed.

### Where the numbers come from

`ExperimentLog` writes trial times straight off the engine clock, with no
block-relative correction anywhere:

```matlab
% ExperimentLog.m:501
obj.currentTrial.start = vr.timeElapsed;
% ExperimentLog.m:~540 (logTick)
obj.currentTrial.time(obj.currentIt,1) = vr.timeElapsed - obj.currentTrial.start;
```

`obj.blockStart` exists but is only ever read to compute `block.duration`
(`ExperimentLog.m:381,848`) — it is never subtracted from `trial.start`.

So the question is what zeroes `vr.timeElapsed`. The engine:

```matlab
% virmenEngine.m
101  vr.initialTimestamp = clock;              % logged as log.initialTimestamp
102  vr.preTic = tic;
105  vr = vr.code.initialization(vr);          % <- ExperimentLog built in here
123  vr.timeElapsedFirstTrial = toc(vr.preTic);
124  firstTic = tic;                           % <- vr.timeElapsed zero
367  timeElapsed = toc(firstTic);
```

`vr.code.initialization` is where the `ExperimentLog` is constructed, and that
constructor stamps `session.start = clock` (`ExperimentLog.m:228`) and then, via
`newBlock()`, `block.start = clock` (`ExperimentLog.m:864`). Both land *before*
`firstTic`. So the ordering on the wall clock is:

```
initialTimestamp ... session.start ... block.start ... firstTic (timeElapsed = 0)
   12:03:17.783      12:03:23.152     12:03:23.179     ~12:03:23.179 + eps
```

### What the 27 ms actually is

It is the wall-clock time between two `clock` calls during ViRMEn startup —
the tail of the `ExperimentLog` constructor plus the start of `newBlock()`:

- version/bookkeeping struct assembly,
- `obj.makeOrContinueLog(cfg.logFile)` — **file I/O on the behavior log**,
- `repmat(obj.trialInfo, 1, totalTrials)` — allocating the entire trial struct
  array up front (`ExperimentLog.m:858`).

It is not clock drift, not a physical delay in the data, and not a sync
artifact. It is allocation and file-I/O cost. It therefore **varies per
session** — it scales with `totalTrials` and with whatever else the machine was
doing — so it must be computed from each log as
`block[0].start - session.start` and never hardcoded to 27 ms.

### Consequence for NWB export

Everything measured in `timeElapsed` units shares the block-start zero: trial
starts, per-iteration `trial.time`, and — because
`frame_times_on_behavior_clock` fits against `trial.start + trial.time` — our
per-frame imaging timestamps. NWB zeroes at `session.start`. So all of them take
the same shift:

```python
epoch_offset = (block[0].start - session.start).total_seconds()
timestamps = frame_times_on_behavior_clock(sync, log)[0] + epoch_offset
```

`VirmenDataInterface` already applies this shift to its trials table
(`epoch_start_nwb`). Imaging must match it: the two must share one zero, and
27 ms of disagreement is more than a frame at 50 Hz. (An earlier version of
this paragraph cited trial 1's +22.3 ms first-frame offset as evidence that the
shift was physically right. That was wrong reasoning — the +22 ms is trial 1's
late first packet, section 9 — but the shift itself stands on the
shared-zero argument.)

### Why wall clocks can't do this job

The imaging TIFF header carries an absolute `epoch` (acquisition start on the
ScanImage PC). Reconstructing the `timeElapsed` zero through it — imaging
`epoch` + `frameTimestamps_sec` for a frame, minus that frame's behavior time —
gives an instant **958 ms** after `block.start`. That residual is inter-machine
wall-clock skew between the ViRMEn and ScanImage PCs, and it is three orders of
magnitude larger than the alignment we need.

It does cleanly rule out `initialTimestamp` as the zero (that candidate misses
by 6.35 s, far outside any plausible skew), which is what it was used for here.
But it is also the whole reason the sync is content-based: the I2C
`[block, trial, iteration]` packets tie the two streams together by *what* was
happening, not by *when* two unsynchronized clocks each thought it was. Never
align these streams through `epoch`.

## 7. How ViRMEn records time (and why `trial.time[iter-1]` is the right lookup)

The I2C packet carries `[block, trial, iteration]`, and turning that into a time
depends on knowing exactly which counter `iteration` is. It is the **per-trial**
iteration index, not ViRMEn's global one, and the source makes that unambiguous.

### The clock

`vr.timeElapsed = toc(firstTic)` (`virmenEngine.m:367`). `firstTic` is set once
at `:124`, after initialization, and never reset — so this is one monotonic
clock for the whole session, zeroed at approximately block 1 start (section 6).

### One `logTick` call writes both the time and the number that is broadcast

```matlab
% ExperimentLog.m, logTick()
obj.currentIt = obj.currentIt + 1;
obj.currentTrial.time(obj.currentIt,1) = vr.timeElapsed - obj.currentTrial.start;
...
indices = [numel(obj.block), obj.writeIndex, obj.currentIt];
```

`obj.currentIt` is reset to 0 at each trial start, alongside
`obj.currentTrial.start = vr.timeElapsed` (`ExperimentLog.m:~497-501`). The
returned `indices` triple is handed straight to `updateDAQSyncSignals`, which
sends it over I2C:

```matlab
%data(1): block number
%data(2): trial number.
%data(3): VR iteration in the present trial.
```

So the number stamped into the TIFF header and the index into `trial.time` are
the same counter, assigned in the same call. Hence:

```
time(block, trial, iter) = trial.start + trial.time[iter-1]
```

on the `timeElapsed` clock, with the section 6 offset applied to reach the NWB
timeline.

### Confirmed against the sample session

- `trial.viStart` holds the *global* counter (`vr.iterations`) at trial start.
  Its successive deltas — 904, 903, 949, 676, 698 — equal the per-trial
  iteration counts exactly, which is what distinguishes the two counters.
- Packets for trial 1 span iterations 1..904, and `trial.time` for trial 1 has
  904 entries. Trial 3's packets span 1..565. A global counter would put trial
  3 in the thousands.
- `trial.time[0] == 0`: the first iteration coincides with trial start, so
  there is no off-by-one at the trial boundary.

### Two things this does not give you

- **Not every frame has a packet** — 1180 of 2000 on the sample session.
  ViRMEn iterations and imaging frames are not 1:1, and imaging runs before and
  after behavior. This is why every frame's timestamp comes from the linear fit
  rather than a direct lookup.
- **The packet marks computation, not display.** `updateDAQSyncSignals` is
  called from `runtimeCodeFun`, which its own header notes runs *just before*
  ViRMEn executes that iteration's display update. The logged time and the
  broadcast packet refer to the same instant, so they stay mutually consistent,
  but an unmeasured display latency separates both from what the animal saw. It
  is a constant offset rather than a drift. It cannot be measured from these
  files, since both the logged time and the packet sit on the ViRMEn side of
  the display.

## 8. Late packets at trial end, and what the clock fit really shows

Checked against files 1, 2, 3 and 40 of the sample session (40 is ~25 minutes
in; the files in between were not copied).

### Files split by ScanImage are one continuous recording

ScanImage rolls to a new file every `SI.hScan2D.logFramesPerFile` = 2000
frames. Across files 1 -> 2 -> 3, and at file 40 (first frame 78001 = 39 x 2000
+ 1), frame numbers and `frameTimestamps_sec` continue without a reset, every
file carries the same `epoch`, and the I2C stream picks up where it left off
(trial 3, iteration 565 at the end of file 1; iteration 567 at the start of
file 2). Passing the files in order to `sync_imaging_behavior` and to
`ScanImageImagingInterface(file_paths=...)` therefore gives one recording with
increasing timestamps across the boundaries. This session is single-FOV
(`mroiEnable = False`) with 5 fastZ planes interleaved within each file.

### One late packet per trial

Once per trial, one packet reaches ScanImage 200-450 ms after the time the
behavior log records for its iteration. It is always iteration
`trial.iterations + 1`, the first after the trial proper ends, and it lines up
with a single long gap in `trial.time` (e.g. 451 ms where the median step is
11.7 ms). The call order in `LSTT_Active_TrialStructure_EF.m` explains it:

1. The engine stamps `vr.timeElapsed` at the top of the loop
   (`virmenEngine.m:367`), before `runtimeCodeFun` runs.
2. In the `EndOfTrial` state, `runtimeCodeFun` calls `logEnd`, `endVRTrial` and
   `protocol.updateRun` (`:540-548`).
3. Only then do `logTick` (`:684`), which stores the time stamped in step 1,
   and `updateDAQSyncSignals` (`:690`), which sends the packet, run.

So the logged time is right and the packet is late by the duration of the
end-of-trial work. The delay grows through the session (~210 ms early, ~450 ms
by trial 169), consistent with work that scales with the number of trials run
so far.

### Effect on the fit, and the fix

A plain least-squares fit gives those ~1 in 130 packets enough weight to
drag it. `frame_times_on_behavior_clock` now rejects packets more than
max(5 x MAD, 5 ms) from the fit, iterating until the kept set stops changing,
and never rejects down to fewer than two points.

| Files | Plain fit | With rejection | Packets rejected |
|---|---|---|---|
| 1 | +27.9 ppm, residual 10.4 ms | -2.3 ppm, residual 1.16 ms | 10 / 1180 |
| 1-3 | +6.0 ppm, residual 9.2 ms | +3.9 ppm, residual 1.18 ms | 35 / 4674 |
| 1-3 + 40 | +4.8 ppm, residual 13.0 ms | +5.2 ppm, residual 1.13 ms | 45 / 6288 |

- **Drift is about +5 ppm**, roughly 8 ms over the 29-minute session. The +28
  ppm reported earlier came from the first file alone: 40 s of baseline plus
  one 573 ms late packet.
- **Packet scatter is ~1.1 ms**, not ~10 ms.
- **The linear model holds over the session**: a fit on files 1-3 predicts
  file 40's packets, 25 minutes later, with a median error of -1.9 ms and 1.2
  ms scatter.
- **The alignment result barely moves**: frame 644 is +22.6 ms after trial 1
  starts with the plain fit and +23.0 ms with rejection. Through the export
  path on files 1-3, the first imaging frame of trials 2-12 lands within
  +/-10 ms (half a frame) of trial start; trial 1 is at +23 ms (about one
  frame). The trial-1 difference is not yet explained.

Covered by `tests/utils/test_imaging_behavior_sync.py`.

## 9. The first packet of every trial is late, so packet-based frame spans are too

Checked on the full sample session (all 45 files, 89,508 frames, 179 trials;
fit +5.14 ppm, 1.05 ms scatter).

The first iteration of every trial is slow: ViRMEn records `vr.timeElapsed`,
then does its trial-setup work, then sends the packet. The step from iteration
1 to 2 has a median of 21.0 ms against ~11.7 ms elsewhere, and the iteration-1
packet arrives a median **8.9 ms** late (95th percentile 11.6 ms). Trial 1,
the first trial of the session, is the extreme case: a 40.8 ms first step and a
packet 23.2 ms late, which lands 0.2 ms into page 644 although the trial began
inside page 642.

Frame timestamps come from the robust clock fit and are unaffected. What is
affected is anything that decides a trial's frames by *which frame header
received the packet*: `sync_im_frame_span_by_behav_trial` here, and the
production `u19_imaging_pipeline.SyncImagingBehavior` spans it reproduces.
Against the frame that contains each trial's start:

| Span's first frame | Trials |
|---|---|
| same frame | 78 |
| one frame late | 100 |
| two frames late | 1 (trial 1) |

- **NWB export is not affected.** It writes per-frame timestamps and the trial
  table's start times; it does not write packet-based spans. Frame membership
  should be derived from those timestamps.
- **Analyses that cut trials with the DataJoint spans** have up to one frame of
  onset jitter (20 ms at 50 Hz, ~70 ms on the mesoscope). The spans keep
  matching production on purpose, so they are left as they are here.

## 10. One implementation with the NWB converter (2026-12-18)

The fit and the labels now live once, in `packages/u19-alignment`, and both
this pipeline and the NWB converter (tank-lab-to-nwb) call them. They took the
converter's semantics, with these choices:

- **Fit** (`u19_alignment.imaging.clock.fit_clock`): every packet, not only
  the first of each frame; ScanImage time regressed on elapsed time and
  inverted; each trial's first iteration left out (its packet is always
  late); rejection as in section 8, until the kept set stops changing.
- **Quality checks**: at most 100 ppm between the clocks, at most 5 % of the
  fitted packets rejected, and the 1st and 95th percentiles of the fitted
  packets' residuals within 10 ms. The 95th, not the 99th: on Mark Ioffe's
  rig ScanImage stamps packets in ~10 ms steps (residuals spread +-5 ms) and
  ~1 % of packets arrive 10 ms to 1 s late during stalls, so the 99th
  percentile sat at 9 to 11 ms in all 40 of his sessions although the fits
  were good. Packets are never early, so the 1st percentile catches a line
  that is wrong. `frame_times_on_behavior_clock` warns instead of raising
  (`strict=False`).
- **One fit per ScanImage acquisition and per ViRMEn clock run.** Each
  acquisition restarts the ScanImage clock; a ViRMEn restart within one log
  (m73 2023-06-18, block 3) restarts the elapsed clock. With several,
  `frame_times_on_behavior_clock` returns arrays of slopes and offsets.
- **The trial in progress** when the log was saved (`log.currentTrial`,
  `log.currentIt` iterations) anchors the fit; its frames still get no labels.
- **Partial trials** follow `trialFullyImaged.m` for the acquisition test (all
  frames of the trial's span count) and keep the first..last span.
- `sync_imaging_behavior` also returns `partly_imaged`, the `(block, trial)`
  pairs it cleared.

The stored fields (labels and spans) did not change on the sample session
(1, 20 and 45 files); frame times moved by at most 0.03 ms.
