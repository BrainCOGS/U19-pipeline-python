# u19-alignment

Behavior-to-recording alignment for the BrainCOGS U19 pipeline: decoding the
I2C packets ViRMEn sends to ScanImage, reading the sync fields of ScanImage
TIFF headers, fitting the imaging clock to the behavior clock, and labelling
frames with behavior block/trial/iteration.

How the alignment works, the rules and their history:
[docs/alignment.md](docs/alignment.md).

It depends only on numpy, and never imports datajoint or `u19_pipeline`, so
other tools (such as the NWB converter) can use it on its own. Reading TIFF
headers needs the `tiff` extra (`tifffile`).

| Module | Contents |
|---|---|
| `u19_alignment.i2c` | I2C packet decoding (6 bytes -> block, trial, iteration) |
| `u19_alignment.behavior` | `IterationClock`: `(block, trial) -> (start, iteration times)` from a scipy or converter log, with the trial in progress and ViRMEn clock runs |
| `u19_alignment.imaging.headers` | `parse_scanimage_sync`, `FileSyncInfo` (port of MATLAB `getSyncInfo`, plus every packet) |
| `u19_alignment.imaging.clock` | `match_packets`, `fit_clock` -> `ClockFit` (with quality checks), `fit_frame_times` (one fit per acquisition and ViRMEn run), `frame_times_on_behavior_clock` |
| `u19_alignment.imaging.labels` | `frame_labels` (per-frame labels, partial-trial rule), `frame_spans`, `sync_imaging_behavior` (port of `SyncImagingBehavior.makeTuples`) |

The NWB converter (tank-lab-to-nwb) and the DataJoint-facing
`sync_imaging_behavior` use the same functions. The converter keeps the
defaults (`strict=True`: a failed quality check raises; `on_unmatched="raise"`:
a packet the log doesn't hold raises). The DataJoint path passes
`strict=False` and `on_unmatched="skip"`, which warn and skip instead.

`u19_pipeline.utils.imaging_behavior_sync` re-exports these names.

It is a uv workspace member of
[U19-pipeline-python](https://github.com/BrainCOGS/U19-pipeline-python).
Test it alone with:

```bash
uv run --package u19-alignment --extra tiff pytest packages/u19-alignment/tests
```

Outside the workspace, install it from git with
`u19-alignment @ git+https://github.com/BrainCOGS/U19-pipeline-python@<rev>#subdirectory=packages/u19-alignment`.

## Ephys alignment

`u19_alignment.ephys.pulses` decodes digital words and builds the trial and
iteration vectors used by U19's BehaviorSync. Its pulse mode assigns rises to
trials with a 6 ms lead window, and moves a single first-iteration pulse up to
10 ms ahead of its trial pulse into its trial when both trials' counts then
match the log. Any other count mismatch is refused: the fix path never repairs.
`pulse_iteration_edges` returns each measured iteration rise. BehaviorSync
keeps the trial TTL as the stored index of the first iteration.

`u19_alignment.ephys.clock.probe_sync` pairs the 1 Hz edges recorded by the
probe and the behavior stream and fits a piecewise-linear map (knots 300 s
apart) from probe seconds to behavior-stream seconds, with residual and drift
diagnostics. `fit.rate_difference_ppm` is negative when the probe's clock runs
fast against the behavior stream (Ryan Cho's 2026-01-21 imec0: -4.656 ppm, the
probe 20.35 ms ahead at the end). One method times iterations for the probe:
`iteration_edges` then `iteration_times` (default `"edge"`: every iteration at
its own pulse, the first one included), then `fit.to_probe`.

U19's `ephys_utils.load_trial_iteration_signals` reads NIDQ digital bits or
OneBox XA channels. A OneBox recording without a digital word uses XA1 and
XA2 with a threshold of half the positive input range. The loader and
`BehaviorSync.make` take optional `source`, `channels` (trial, iteration),
and `threshold_volts` overrides.
