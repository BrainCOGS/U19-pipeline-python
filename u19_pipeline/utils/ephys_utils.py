import json
import pathlib
import warnings

import datajoint as dj
import numpy as np
from scipy.io import loadmat
from u19_alignment.ephys.clock import edge_seconds
from u19_alignment.ephys.clock import iteration_edges
from u19_alignment.ephys.clock import iteration_times
from u19_alignment.ephys.clock import probe_sync
from u19_alignment.ephys.pulses import (
    assert_iteration_samples_count,
)
from u19_alignment.ephys.pulses import (
    behavior_sync_frame_counter_method,
)
from u19_alignment.ephys.pulses import (
    complete_last_part_sync_vec,
)
from u19_alignment.ephys.pulses import digital_line, rising_edges
from u19_alignment.ephys.pulses import evaluate_sync_process
from u19_alignment.ephys.pulses import fix_iter_vector
from u19_alignment.ephys.pulses import (
    fix_missing_iteration_trials,
)
from u19_alignment.ephys.pulses import (
    fix_shifted_sync_vector,
)
from u19_alignment.ephys.pulses import (
    fix_sync_vector_greater,
)
from u19_alignment.ephys.pulses import (
    get_full_vector_samples,
)
from u19_alignment.ephys.pulses import (
    get_idx_iter_start_counterbit,
)
from u19_alignment.ephys.pulses import (
    get_idx_iter_start_pulsesignal,
)
from u19_alignment.ephys.pulses import get_idx_trial_start
from u19_alignment.ephys.pulses import (
    get_index_trial_vector_from_iteration,
)
from u19_alignment.ephys.pulses import get_index_type_vectors
from u19_alignment.ephys.pulses import (
    get_iteration_intertrial_from_virmen_time,
)
from u19_alignment.ephys.pulses import (
    get_iteration_sample_vector_from_digital_lines_pulses,
)
from u19_alignment.ephys.pulses import (
    get_iteration_sample_vector_from_digital_lines_word,
)
from u19_alignment.ephys.pulses import get_shift_vector
from u19_alignment.ephys.pulses import get_time_vector
from u19_alignment.ephys.pulses import (
    get_time_vector_as_behavior,
)
from u19_alignment.ephys.pulses import get_trial_signal_mode
from u19_alignment.ephys.pulses import (
    insert_missing_synced_iteration,
)
from u19_alignment.ephys.pulses import (
    main_ephys_fix_sync_code,
)
from u19_alignment.ephys.pulses import pipeline_lines
from u19_alignment.ephys.pulses import pipeline_sync
from u19_alignment.ephys.pulses import pulse_iteration_edges
from u19_alignment.ephys.pulses import (
    sync_evaluation_process2,
)

from u19_pipeline.utils.DemoReadSGLXData import readSGLX

__all__ = [
    "assert_iteration_samples_count",
    "behavior_sync_frame_counter_method",
    "complete_last_part_sync_vec",
    "digital_line",
    "edge_seconds",
    "evaluate_sync_process",
    "fix_iter_vector",
    "fix_missing_iteration_trials",
    "fix_shifted_sync_vector",
    "fix_sync_vector_greater",
    "future_counter_get_signal",
    "get_full_vector_samples",
    "get_idx_iter_start_counterbit",
    "get_idx_iter_start_pulsesignal",
    "get_idx_trial_start",
    "get_index_trial_vector_from_iteration",
    "get_index_type_vectors",
    "get_iteration_intertrial_from_virmen_time",
    "get_iteration_sample_vector_from_digital_lines_pulses",
    "get_iteration_sample_vector_from_digital_lines_word",
    "get_shift_vector",
    "get_time_vector",
    "get_time_vector_as_behavior",
    "get_trial_signal_mode",
    "insert_missing_synced_iteration",
    "iteration_edges",
    "iteration_times",
    "load_open_ephys_digital_file",
    "load_trial_iteration_signals",
    "main_ephys_fix_sync_code",
    "pipeline_lines",
    "pipeline_sync",
    "probe_sync",
    "pulse_iteration_edges",
    "readSGLX",
    "read_nidq_meta_samp_rate",
    "read_sync_wave_edges",
    "rising_edges",
    "spice_glx_utility",
    "sync_evaluation_process2",
    "xyz_pick_file_creator",
]


class spice_glx_utility:
    @staticmethod
    def load_spice_glx_digital_file(file_path, nidq_meta, d_line_list=None):
        # Read NIDAQ digital file.
        # Inputs
        # file_path   = path for the spike glx file
        # nidq_meta   = meta file read from readMeta spike glx utility
        # d_line_list = digital channels to read from the file

        # Get all digitial channels if not provided
        if d_line_list is None:
            list_start_end_chan = nidq_meta["niXDChans1"].split(sep=":")
            print(list_start_end_chan)
            if len(list_start_end_chan) == 2:
                d_line_list = list(
                    range(int(list_start_end_chan[0]), int(list_start_end_chan[1]) + 1)
                )
            else:
                raise ValueError(
                    'Could not infer channel list from nidq_meta["niXDChans1"] '
                )

        nidq_sampling_rate = readSGLX.SampRate(nidq_meta)

        # Get first and last sample idx from the file
        t_start = 0
        t_end = np.float64(nidq_meta["fileTimeSecs"])
        dw = 0
        first_sample_index = int(nidq_sampling_rate * t_start)
        last_sample_index = int(nidq_sampling_rate * t_end) - 1

        # Read binary and digital
        nidq_raw_data = readSGLX.makeMemMapRaw(
            file_path, nidq_meta
        )  # Pull raw bin data
        digital_array = readSGLX.ExtractDigital(  # extract interation index
            nidq_raw_data,
            first_sample_index,
            last_sample_index,
            dw,
            d_line_list,
            nidq_meta,
        )

        return digital_array


def read_nidq_meta_samp_rate(ephys_session_fullpath):

    # Nidaq file
    nidq_meta = readSGLX.readMeta(ephys_session_fullpath)
    nidq_sampling_rate = readSGLX.SampRate(nidq_meta)

    return nidq_meta, nidq_sampling_rate


def load_trial_iteration_signals(
    ephys_session_fullpath,
    nidq_meta,
    *,
    source=None,
    channels=None,
    threshold_volts=None,
):
    """Read trial and iteration TTLs from the sync stream.

    channels is (trial, iteration), using word-0 bit numbers for "digital"
    and saved XA channel indices for "analog". By default, NIDQ uses the
    second and third lines in niXDChans1 and digital OneBox uses bits 0/1
    by pulse count. OneBox without a digital word uses XA1 and XA2.
    """
    kind = nidq_meta["typeThis"]
    if kind == "nidq":
        mn, ma, xa, dw = readSGLX.ChannelCountsNI(nidq_meta)
        digital_index = mn + ma + xa
    elif kind == "obx":
        xa, dw, _ = readSGLX.ChannelCountsOBX(nidq_meta)
        digital_index = xa
    else:
        raise ValueError(f"Unsupported behavior stream {kind!r}")

    if source is None:
        source = "analog" if kind == "obx" and not dw else "digital"
    if source == "digital":
        if not dw:
            raise ValueError(f"No digital word saved in {kind} behavior stream")
        if kind == "nidq" and channels is None:
            # Preserve the pipeline's selection by position in the acquired list.
            declared = nidq_meta.get("niXDChans1", "")
            bits = []
            for spec in filter(None, declared.split(",")):
                first, _, last = spec.partition(":")
                bits.extend(range(int(first), int(last or first) + 1))
            if len(bits) >= 3:
                channels = tuple(bits[1:3])
            elif declared:
                raise ValueError(
                    f"Cannot infer trial and iteration bits from niXDChans1={declared!r}"
                )
        raw = readSGLX.makeMemMapRaw(ephys_session_fullpath, nidq_meta)
        return pipeline_lines(
            raw[digital_index],
            kind,
            readSGLX.SampRate(nidq_meta),
            nidq_meta["fileTimeSecs"],
            channels,
        )
    if source != "analog" or kind != "obx":
        raise ValueError(f"Unsupported {source!r} behavior channel source for {kind!r}")

    trial, iteration = (1, 2) if channels is None else channels
    if trial == iteration or not (0 <= trial < xa and 0 <= iteration < xa):
        raise ValueError(
            f"Trial and iteration channels must be distinct saved XA indices, got {(trial, iteration)} for {xa} XA channels"
        )
    if threshold_volts is None:
        threshold_volts = float(nidq_meta["obAiRangeMax"]) / 2
    range_max = float(nidq_meta["obAiRangeMax"])
    if not 0 < threshold_volts < range_max:
        raise ValueError(f"OneBox TTL threshold must be between 0 and {range_max} V")
    threshold = threshold_volts / readSGLX.Int2Volts(nidq_meta)
    raw = readSGLX.makeMemMapRaw(ephys_session_fullpath, nidq_meta)
    return tuple(
        np.greater(raw[channel], threshold).astype(np.uint8)
        for channel in (trial, iteration)
    )


def read_sync_wave_edges(binary_path, meta, *, bit=None, chunk_samples=1_000_000):
    """Read rising sync-wave sample indices from a SpikeGLX file.

    OneBox and imec use SY bit 6. NIDQ uses its configured digital sync
    channel. Read in chunks so the probe's AP binary can be memory-mapped.
    """
    kind = meta["typeThis"]
    if kind == "obx":
        xa, dw, sy = readSGLX.ChannelCountsOBX(meta)
        index = xa + dw
    elif kind == "imec":
        ap, lf, sy = readSGLX.ChannelCountsIM(meta)
        index = ap + lf
    elif kind == "nidq":
        mn, ma, xa, sy = readSGLX.ChannelCountsNI(meta)
        index = mn + ma + xa
        if bit is None:
            if meta.get("syncNiChanType") != "1":
                raise ValueError(
                    "NIDQ sync channel is not configured as a digital line"
                )
            bit = int(meta["syncNiChan"])
        word, bit = divmod(bit, 16)
        index += word
        sy -= word
    else:
        raise ValueError(f"Unsupported sync stream {kind!r}")
    if sy <= 0:
        raise ValueError(f"No sync word saved in {kind} stream")
    if chunk_samples < 1:
        raise ValueError("chunk_samples must be positive")
    raw = readSGLX.makeMemMapRaw(binary_path, meta)
    bit = 6 if bit is None else bit
    edges = []
    for start in range(0, raw.shape[1] - 1, chunk_samples):
        # One sample of overlap allows a rise at the boundary to be seen.
        line = digital_line(raw[index, start : start + chunk_samples + 1], bit)
        edges.append(rising_edges(line) + start)
    return np.concatenate(edges) if edges else np.empty(0, dtype=np.int64)


def future_counter_get_signal():
    pass


"""
    # Cleaner way to get iteration number from counter, still need debugging, if necessary

    framenumber = np.zeros(idx_end-idx_start)
    for idx, ii in enumerate(range(idx_start,idx_end)):
        a = BitArray(np.flip(digital_array[start_iteration_counter_bit:, ii])) # ignore 0-bit, as this is the NPX sync puls, and not virmen.
        framenumber[idx] = a.uint
    iterations_raw = np.array(framenumber, dtype=np.int) # Transform frames into integer

    framenumber_in_trial = np.zeros(len(iterations_raw))*np.nan

    current_trial = 0
    almost_overflow = 0
    overflow = 0 # This variable keep track whenever the reset from max_count to 0 happens.
    for idx, frame_number in enumerate(iterations_raw):
        #print(iterations_raw2[idx], frame_number)
        if (frame_number > 15*max_count/16):
            almost_overflow = 1
        if (frame_number < max_count/16) and almost_overflow == 1:
            overflow += 1
            almost_overflow = 0


        framenumber_in_trial[idx] = frame_number + overflow*(max_count+1)

    print(np.max(framenumber_in_trial))
"""


def load_open_ephys_digital_file(file_path):

    pass


class xyz_pick_file_creator:
    """
    Class that handles probe coordinates locations given initial isertion coordinates & shank coordinates
    """

    @staticmethod
    def main_xyz_pick_file_function(
        recording_id, fragment_number, chanmap_file, processed_data_directory
    ):
        """
        Stores xyz_pick_files on ibl_postprocess directory for ibl_atlas_gui
        Input:
        recording_id             (int) = Reference to current directory
        fragment_number          (int) = Reference to probe# of current recording
        chanmap_file             (str) = Filepath to find current chanmapfile built for the recording
        processed_data_directory (str) = Filepath of processed job results
        """

        # Check existance of ibl output path
        ibl_output_dir = pathlib.Path(
            dj.config["custom"]["ephys_root_data_dir"][1],
            processed_data_directory,
            "ibl_data",
        )
        if not ibl_output_dir.is_dir():
            pathlib.Path.mkdir(ibl_output_dir)

        # Get recording id
        probe_location = xyz_pick_file_creator.get_probe_insertion_coordinates(
            recording_id, fragment_number
        )
        print(probe_location)

        # Load channelmap and check how many probes there are
        chanmap = loadmat(chanmap_file)
        max_shank = int(np.max(chanmap["kcoords"]))

        # Calculate probe coordinates and store files
        all_shanks = list()
        for i in range(max_shank):
            probe_track = xyz_pick_file_creator.get_probetrack(
                chanmap, shank=i + 1, **probe_location
            )
            xyz_pick_file_creator.save_xyz_pick_file(
                ibl_output_dir, probe_track, shank=i
            )
            all_shanks.append(probe_track)

        return all_shanks

    @staticmethod
    def get_probe_insertion_coordinates(recording_id, probe_num):
        """
        Get probe insertion coordinates based on a recording id and a probe# (frag)
        Input:
        recording_id             (int) = Reference to current directory
        probe_num                (int) = Reference to probe# of current recording
        """

        coordinates_columns = [
            "real_ap_coordinates",
            "real_depth_coordinates",
            "real_ml_coordinates",
            "phi_angle",
            "theta_angle",
            "rho_angle",
        ]
        probes_not_found = False

        # Create virtual modules of needed DBs
        action_db = dj.create_virtual_module("action", "u19_action")
        recording_db = dj.create_virtual_module("recording", "u19_recording")

        # Query subject of recording
        query = {"recording_id": recording_id}
        subject_recording = (recording_db.Recording.BehaviorSession & query).fetch(
            "subject_fullname"
        )

        if subject_recording.shape[0] != 0:
            # Query probe insertion table
            query_surgery = {
                "subject_fullname": subject_recording[0],
                "device_idx": probe_num,
            }
            probe_location = (action_db.SurgeryLocation & query_surgery).fetch(
                *coordinates_columns, as_dict=True
            )
            if len(probe_location) == 0:
                probes_not_found = True
            else:
                probe_location = probe_location[0]
                # Convert to float
                probe_location = {k: float(v) for (k, v) in probe_location.items()}
        else:
            probes_not_found = True

        # If insertion decive is not found, create a dummy one but raise a warning
        if probes_not_found:
            warnings.warn(
                "Warning probe location was not found on DB for recording_id: "
                + str(recording_id)
                + " & probe# "
                + str(probe_num),
                stacklevel=2,
            )
            probe_location = dict.fromkeys(coordinates_columns, 0)

        return probe_location

    @staticmethod
    def get_probetrack(
        chanmap,
        shank=1,
        real_ml_coordinates=0,
        real_ap_coordinates=0,
        real_depth_coordinates=0,
        phi_angle=0,
        theta_angle=0,
        rho_angle=0,
    ):
        """
        Build numpy array with "brain" coordinates from insertion device and probe features
        Input:
        chanmap                (dict) = Mat file created from https://github.com/AllenInstitute/ecephys_spike_sorting.git library from SpikeGLX metadata file
        shank                  (int) =  Shank # (1 index based)  to create file for
        real_ml_coordinates    (decimal, mm) =  mediolateral coordinates of probe insertion
        real_ap_coordinates    (decimal, mm) =  anteroposterior coordinates of probe insertion
        real_depth_coordinates (decimal, mm) =  depth mm coordinates of probe insertion
        phi_angle              (decimal, deg) =  - azimuth - rotation about the dv-axis [0, 360] - w.r.t the x+ axis
        theta_angle            (decimal, deg) =  - elevation - rotation about the ml-axis [0, 180] - w.r.t the z+ axis
        rho_angle              (decimal, deg) =  angle rotation on device itself
        """

        # Step 1: Convert degrees to radiants and reformat chanmap
        phi = phi_angle * np.pi / 180
        theta = theta_angle * np.pi / 180
        roll = rho_angle * np.pi / 180
        x = np.array([i[0] for i in chanmap["xcoords"]])
        y = np.array([i[0] for i in chanmap["ycoords"]])
        k = np.array([i[0] for i in chanmap["kcoords"]])
        # Step 2: Transform them into 3D, assuming the Probe is perpendicular to x|y plane
        avx = np.mean(x[k == shank])  # Center "X" on middle of probe
        probe_x0 = np.array(
            [np.cos(roll) * avx, -np.sin(roll) * avx]
        )  # coordinates of the shank after "roll" around probe axis
        probe_length = np.max(y[k == shank]) - np.min(
            y[k == shank]
        )  # Length off the probe per chanmap
        probe_unitVec = np.array(
            [np.sin(theta) * np.cos(phi), np.sin(theta) * np.sin(phi), np.cos(theta)]
        )  # Unit vector point along insertion direction

        probe_length = np.arange(
            -real_depth_coordinates * 1000,
            -real_depth_coordinates * 1000 + probe_length,
            10,
        )  # Resulution of future xyz_pick.json file

        # Step 3: Produce the 3D coordinates along the probe track
        probe_track = np.zeros((len(probe_length), 3))
        for i in range(len(probe_length)):
            probe_track[i, :] = probe_length[i] * probe_unitVec + np.array(
                [probe_x0[0], probe_x0[1], 0]
            )

        # Step 4: Shift probe my ML|AP insertion coordinates
        probe_track_shifted = np.zeros(probe_track.shape)
        for i in range(len(probe_track_shifted)):
            probe_track_shifted[i, :] = probe_track[i, :] + np.array(
                [real_ml_coordinates * 1000, real_ap_coordinates * 1000, 0]
            )

        return probe_track_shifted.tolist()

    @staticmethod
    def save_xyz_pick_file(save_directory, probe_coord_data, shank=0):
        """
        Store xyz_picks file
        save_directory         (str) =  filepath to store xyz_picks file
        probe_coord_data       (np array) = numpy array of electrodes coordinate data
        shank                  (int) =  Shank # (0 index based) (different filename depending on it)
        """

        filenames = [
            "xyz_picks.json",
            "xyz_picks_shank1.json",
            "xyz_picks_shank2.json",
            "xyz_picks_shank3.json",
        ]
        final_filename = pathlib.Path(save_directory, filenames[shank]).as_posix()

        dict_coord = dict()
        dict_coord["xyz_picks"] = probe_coord_data

        with open(final_filename, "w") as fp:
            json.dump(dict_coord, fp)
