# u19-alignment

Behavior-to-recording alignment for the BrainCOGS U19 pipeline: decoding the
I2C packets ViRMEn sends to ScanImage, reading the sync fields of ScanImage
TIFF headers, fitting the imaging clock to the behavior clock, and labelling
frames with behavior block/trial/iteration.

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
