import datajoint as dj
import pathlib
import pandas as pd
import numpy as np
import glob
import subprocess
import re
import os
import sys
import contextlib
import copy
import shutil
import tempfile
import traceback
from skimage.measure import EllipseModel
from skimage.draw import ellipse_perimeter
from scipy import stats


import u19_pipeline.utils.slack_utils as slack_utils
import u19_pipeline.automatic_job.slurm_creator as slurmlib
import u19_pipeline.acquisition as acquisition
import u19_pipeline.pupillometry as pupillometry
import u19_pipeline.automatic_job.params_config as config
from u19_pipeline.automatic_job import recording_handler
from u19_pipeline.utils.file_utils import write_file
import u19_pipeline.automatic_job.clusters_paths_and_transfers as ft


def pupillometry_exception_handler(func):
    def inner_function(*args, **kwargs):
        try:
            argout = func(*args, **kwargs)
            return argout
        except Exception as e:
            print("Exception HERE ................")

            update_value_dict = copy.deepcopy(config.default_update_value_dict)
            update_value_dict["error_info"]["error_message"] = str(e)
            update_value_dict["error_info"]["error_exception"] = "".join(
                traceback.format_exception(type(e), value=e, tb=e.__traceback__)
            )

            print(update_value_dict["error_info"]["error_message"])
            print(update_value_dict["error_info"]["error_exception"])

            return (config.RECORDING_STATUS_ERROR_ID, update_value_dict)

    return inner_function


class PupillometryProcessingHandler:
    spock_home_dir = "/mnt/cup/braininit/Shared/repos/U19-pipeline_python/"
    spock_log_dir = spock_home_dir + "u19_pipeline/automatic_job/OutputLog/"
    process_script_path = (
        spock_home_dir + "u19_pipeline/automatic_job/pupillometry_handler.py"
    )
    spock_error_dir = spock_home_dir + "u19_pipeline/automatic_job/ErrorLog/"
    spock_slurm_filepath = spock_home_dir + "u19_pipeline/"
    spock_system_name = "spockmk2-loginvm.pni.princeton.edu"

    pupillometry_slurm_filepath = os.path.abspath(os.path.realpath(__file__) + "/../")

    # pupillometry_slurm_filepath = 'u19_pipeline/'
    pupillometry_slurm_filename = "slurm_pupillometry.slurm"

    slurm_dict_pupillometry_spock = {
        "job-name": "dj_ingestion",
        "nodes": 1,
        "cpus-per-task": 4,
        "time": "20:00:00",
        "mem": "50G",
        "mail-type": ["END", "FAIL"],
    }

    @staticmethod
    def generate_slurm_pupillometry(slurm_dict):

        slurm_text = "#!/bin/bash\n"
        slurm_text += (
            PupillometryProcessingHandler.create_pupillometry_slurm_params_file(
                slurm_dict
            )
        )
        slurm_text += """
        echo "SLURM_JOB_ID: ${SLURM_JOB_ID}"
        echo "SLURM_SUBMIT_DIR: ${SLURM_SUBMIT_DIR}"
        echo "VIDEO_DIR: ${video_dir}"
        echo "MODEL_DIR: ${model_dir}"
        echo "REPOSITORY_DIR: ${repository_dir}"
        echo "OUTPUT_DIR: ${output_dir}"
        echo "PROCESS_SCRIPT_PATH:  ${process_script_path}"

        module load anacondapy/2023.07

        conda activate u19_pipeline_python_env2

        cd ${repository_dir}
        python ${process_script_path} ${video_dir} ${model_dir} ${output_dir}
        #python ${process_script_path} ${recording_process_id}
        """

        return slurm_text

    @staticmethod
    def create_pupillometry_slurm_params_file(slurm_dict):

        text_dict = ""
        for slurm_param in slurm_dict.keys():
            if isinstance(slurm_dict[slurm_param], list):
                for list_param in slurm_dict[slurm_param]:
                    text_dict += (
                        "#SBATCH --" + str(slurm_param) + "=" + str(list_param) + "\n"
                    )
            else:
                text_dict += (
                    "#SBATCH --"
                    + str(slurm_param)
                    + "="
                    + str(slurm_dict[slurm_param])
                    + "\n"
                )

        return text_dict

    @staticmethod
    def generate_slurm_file(video_dir):
        """
        Generate and send slurm file to be queued in processing cluster
        """

        # Get all associated directories given the selected processing cluster

        # Start with default values
        slurm_dict = copy.deepcopy(
            PupillometryProcessingHandler.slurm_dict_pupillometry_spock
        )
        label_rec_process = "job_id_" + str(video_dir.stem)
        slurm_dict["job-name"] = label_rec_process
        print("PupillometryProcessingHandler.spock_log_dir")
        print(PupillometryProcessingHandler.spock_log_dir)
        print("label_rec_process", label_rec_process)
        print("video_dir", video_dir)
        slurm_dict["output"] = (
            PupillometryProcessingHandler.spock_log_dir + label_rec_process + ".log"
        )
        slurm_dict["error"] = (
            PupillometryProcessingHandler.spock_error_dir + label_rec_process + ".log"
        )

        print("slurm_dict", slurm_dict)

        slurm_text = PupillometryProcessingHandler.generate_slurm_pupillometry(
            slurm_dict
        )

        slurm_file_local_path = str(
            pathlib.Path(
                PupillometryProcessingHandler.pupillometry_slurm_filepath,
                PupillometryProcessingHandler.pupillometry_slurm_filename,
            )
        )

        print(slurm_file_local_path)

        print("slurm text", slurm_text)

        write_file(slurm_file_local_path, slurm_text)

        slurm_destination = pathlib.Path(
            PupillometryProcessingHandler.spock_slurm_filepath,
            PupillometryProcessingHandler.pupillometry_slurm_filename,
        ).as_posix()

        status, error_message = (
            PupillometryProcessingHandler.transfer_pupillometry_slurm_file(
                slurm_file_local_path, slurm_destination
            )
        )

        print(status)
        print(slurm_destination)

        return status, slurm_destination, error_message

    @staticmethod
    def queue_pupillometry_slurm_file(
        video_dir,
        model_dir,
        repository_dir,
        output_dir,
        process_script_path,
        slurm_location,
    ):

        id_slurm_job = -1

        # Get all associated variables given the selected processing cluster
        command = [
            "ssh",
            *ft.ssh_options,
            "u19prod@" + PupillometryProcessingHandler.spock_system_name,
            "sbatch",
            "--export=video_dir='"
            + str(video_dir)
            + "',model_dir='"
            + str(model_dir)
            + "',repository_dir='"
            + str(repository_dir)
            + "',process_script_path='"
            + str(process_script_path)
            + "',output_dir='"
            + str(output_dir)
            + "'",
            slurm_location,
        ]

        print(command)
        p = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        # p = os.popen(command_new).read()
        try:
            stdout, stderr = p.communicate(timeout=ft.remote_timeout_s)
        except subprocess.TimeoutExpired:
            p.kill()
            p.communicate()
            return (
                config.system_process["ERROR"],
                id_slurm_job,
                f"sbatch did not answer in {ft.remote_timeout_s} s",
            )

        print(p.returncode)
        print(stderr)
        print(stdout)

        if p.returncode == 0:
            error_message = ""
            batch_job_sentence = stdout.decode("UTF-8")
            print("batch_job_sentence", batch_job_sentence)
            id_slurm_job = batch_job_sentence.replace("Submitted batch job ", "")
            id_slurm_job = re.sub(r"[\n\t\s]*", "", id_slurm_job)
        else:
            error_message = stderr.decode("UTF-8")

        return p.returncode, id_slurm_job, error_message

    @staticmethod
    def transfer_pupillometry_slurm_file(slurm_file_local_path, slurm_destination):
        """
        Copy the local slurm file to where spock reads it (on cup)
        The copy goes to a temporary file next to the destination, which is then
        renamed over it. A rename needs write permission on the directory only, so
        it still works when the old file belongs to another user (a git pull on the
        cup checkout once left it owned by someone else, mode 644, and cp failed).
        Returns:
        status        (int) = config.system_process['SUCCESS'] or ['ERROR']
        error_message (str) = why the copy failed ('' on success)
        """

        print("copy", slurm_file_local_path, slurm_destination)

        destination = pathlib.Path(slurm_destination)
        temporary_path = None
        try:
            descriptor, temporary_path = tempfile.mkstemp(
                dir=destination.parent, prefix="." + destination.name + "."
            )
            with (
                os.fdopen(descriptor, "wb") as temporary_file,
                open(slurm_file_local_path, "rb") as local_file,
            ):
                shutil.copyfileobj(local_file, temporary_file)
            # Keep it writable by the group, as the other files on cup are
            with contextlib.suppress(OSError):
                os.chmod(temporary_path, 0o664)
            os.replace(temporary_path, destination)
        except OSError as e:
            if temporary_path is not None:
                with contextlib.suppress(OSError):
                    os.remove(temporary_path)
            error_message = (
                "Copy of "
                + str(slurm_file_local_path)
                + " to "
                + str(slurm_destination)
                + " failed: "
                + str(e)
            )
            print(error_message)
            return config.system_process["ERROR"], error_message

        return config.system_process["SUCCESS"], ""

    @staticmethod
    def get_processed_h5_files(remote_path_video_file):
        """
        DeepLabCut output (h5) files of a session video
        Input:
        remote_path_video_file (str) = video file of the session, relative to the raw dir
        Returns:
        (list of str) = h5 files in the processed directory of the video
        """
        pupillometry_dir = dj.config.get("custom", {}).get(
            "pupillometry_root_data_dir", None
        )
        if pupillometry_dir is None:
            raise Exception(
                "pupillometry_root_data_dir not found in config, run initial_conf.py again"
            )
        output_dir = pathlib.Path(
            pupillometry_dir[1], pathlib.Path(remote_path_video_file).parent
        )
        print(output_dir)
        return sorted(glob.glob(str(output_dir) + "/*.h5"))

    @staticmethod
    def pupil_diameter_error_info(e):
        """
        Error message & exception reported (DB & slack) when getPupilDiameter fails
        Input:
        e (Exception) = what getPupilDiameter raised
        Returns:
        error_message   (str) = what failed and the exception, at most 255 long
        error_exception (str) = end of the traceback, at most 1023 long (slack)
        """
        error_message = (
            "Could not get pupil diameter (check h5 or video file): "
            + type(e).__name__
            + ": "
            + str(e)
        )
        if len(error_message) > 255:
            error_message = error_message[:252] + "..."
        # Keep the end of the traceback (where the error is)
        error_exception = "".join(
            traceback.format_exception(type(e), value=e, tb=e.__traceback__)
        )[-1023:]
        return error_message, error_exception

    @staticmethod
    def getPupilDiameter(analyzedVideoDataPath):
        """
        Returns a pupil diameter numpy array from an analized video data stored in analyzedVideoDataPath
        Arguments:
            analyzedVideoDataPath: path of the video to analyze
        Returns:
            An array that contains the pupil diameter (index is the video frame) [numpy Array]
        """
        # Read the analyzed video data h5 file
        labels = pd.read_hdf(analyzedVideoDataPath)

        # Create a data frame of the same size ad the analyzed video data filled with zeros
        df = pd.DataFrame(np.zeros(1), columns=["PupilDiameter"])
        # For each frame, get the x and y coordinates of the points around the pupil, fit an ellipse and calculate the diameter of a circle with the same area as the ellipse
        for i in range(labels.index.size):
            subset = labels.loc[i]
            x = subset.xs("x", level="coords").to_numpy()[0:8]
            y = subset.xs("y", level="coords").to_numpy()[0:8]
            xy = np.column_stack((x, y))
            # Fit the points to an ellipse and get the parameters (estimate X center coordinate, estimate Y center coordinate, a, b, theta)
            ellipse = EllipseModel()
            ellipse.estimate(xy)
            # Calculate the area of the ellipse from the parameters a and b
            ellipseArea = np.pi * ellipse.params[2] * ellipse.params[3]
            # Get the diameter of a circle from the area of the ellipse
            pupilDiameter = 2 * np.sqrt(ellipseArea / np.pi)
            df.loc[i] = pupilDiameter

        # Get outliers (frames where either the mice have the eyes closed (blink or groom) or deeplabcut fails to track the pupil correctly)

        # Work on a plain array: scipy >= 1.15 returns an ndarray from zscore even for
        # a DataFrame, so don't rely on the type it returns
        pupilDiameter = df["PupilDiameter"].to_numpy(dtype=float, copy=True)
        # Calculate the zscore of the diameters
        zscore = np.abs(stats.zscore(pupilDiameter))
        # Set a treshold for a valid zscore value (determined empirically): frames above
        # it are outliers, set to NaN
        outlierFlags = zscore > 2
        pupilDiameter[outlierFlags] = np.nan

        return pupilDiameter

    @staticmethod
    def analyze_videos_pupillometry(configPath, videoPath, output_dir):

        import deeplabcut

        # Analyze video and get pupil diameter data
        deeplabcut.analyze_videos(configPath, videoPath, destfolder=output_dir)

    @staticmethod
    @pupillometry_exception_handler
    def check_pupillometry_sessions_queue():
        # Joins/updates acquisition.SessionVideo and
        # pupillometry.PupillometrySessionModelData below; run on a cron
        # schedule (see call_pupillometry_queue_jobs.sh) with no flock guard,
        # so overlapping runs can hold both tables open at once. This is a
        # source of the `session_video` / `_pupillometry_session_model_data`
        # entries reported by locked_tables_alert.py.
        status_update = config.status_update_idx["NO_CHANGE"]
        update_value_dict = copy.deepcopy(config.default_update_value_dict)

        sessions_missing_process = (
            acquisition.SessionVideo * pupillometry.PupillometrySessionModelData
            & "pupillometry_job_id is NULL"
        ).fetch(as_dict=True)

        print(sessions_missing_process)

        for pupillometry_2_process in sessions_missing_process:
            # If error, job id = -1
            key_insert = dict(
                (k, pupillometry_2_process[k])
                for k in (
                    "subject_fullname",
                    "session_date",
                    "session_number",
                    "model_id",
                )
            )
            key_insert["pupillometry_job_id"] = -1

            # Get model location
            model_key = (
                pupillometry.PupillometryModels
                & "model_id = " + str(pupillometry_2_process["model_id"])
            ).fetch(as_dict=True)[0]
            models_dir = dj.config.get("custom", {}).get("root_data_dir", None)
            if models_dir is None:
                raise Exception(
                    "root_data_dir in not found in config, , run initial_conf.py again"
                )
            models_dir = models_dir[0]
            model_path = pathlib.Path(models_dir, model_key["model_path"])

            print("model path", model_path)

            # Get video location
            pupillometry_dir = dj.config.get("custom", {}).get(
                "pupillometry_root_data_dir", None
            )
            if pupillometry_dir is None:
                raise Exception(
                    "pupillometry_root_data_dir not found in config, run initial_conf.py again"
                )
            pupillometry_raw_dir = pupillometry_dir[0]
            videoPath = pathlib.Path(
                pupillometry_raw_dir, pupillometry_2_process["remote_path_video_file"]
            )

            print("videoPath", videoPath)

            # Create output location
            pupillometry_processed_dir = pupillometry_dir[1]
            output_dir = pathlib.Path(
                pupillometry_processed_dir,
                pathlib.Path(pupillometry_2_process["remote_path_video_file"]).parent,
            )
            if not output_dir.exists():
                output_dir.mkdir(parents=True, exist_ok=True)

            # Generate slurm file and transfer it to spock
            status, slurm_filepath, error_message = (
                PupillometryProcessingHandler.generate_slurm_file(videoPath)
            )
            print("slurm_filepath", slurm_filepath)

            # Error handling (generating slurm file)
            if status != config.system_process["SUCCESS"]:
                status_update = config.status_update_idx["ERROR_STATUS"]
                update_value_dict["error_info"]["error_message"] = (
                    "Error while generating/transfering pupillometry slurm file"
                )
                update_value_dict["error_info"]["error_exception"] = error_message
                pupillometry.PupillometrySessionModelData.update1(key_insert)

                slack_utils.send_slack_error_pupillometry_notification(
                    config.slack_webhooks_dict[
                        "automation_pipeline_error_notification"
                    ],
                    update_value_dict["error_info"],
                    pupillometry_2_process,
                )

                # return (status_update, update_value_dict)
                continue

            # Queue slurm file in spock
            status, slurm_jobid, error_message = (
                PupillometryProcessingHandler.queue_pupillometry_slurm_file(
                    videoPath,
                    model_path,
                    PupillometryProcessingHandler.spock_home_dir,
                    output_dir,
                    PupillometryProcessingHandler.process_script_path,
                    slurm_filepath,
                )
            )

            # Error handling (queuing slurm file)
            if status != config.system_process["SUCCESS"]:
                status_update = config.status_update_idx["ERROR_STATUS"]
                update_value_dict["error_info"]["error_message"] = (
                    "Error to queue pupillometry slurm file"
                )
                update_value_dict["error_info"]["error_exception"] = error_message
                pupillometry.PupillometrySessionModelData.update1(key_insert)

                slack_utils.send_slack_error_pupillometry_notification(
                    config.slack_webhooks_dict[
                        "automation_pipeline_error_notification"
                    ],
                    update_value_dict["error_info"],
                    pupillometry_2_process,
                )

                # return (status_update, update_value_dict)
                continue

            # If success, store job_id
            key_insert["pupillometry_job_id"] = slurm_jobid
            pupillometry.PupillometrySessionModelData.update1(key_insert)
            slack_utils.send_slack_pupillometry_update_notification(
                config.slack_webhooks_dict["automation_pipeline_update_notification"],
                "Pupillometry job submitted",
                pupillometry_2_process,
            )

    @staticmethod
    def get_error_log(remote_path_video_file):
        """
        Copy the error log of a pupillometry job from spock and read it, so the
        actual error (and not only "check LOG") can be reported to the user
        Input:
        remote_path_video_file (str) = video file of the session, the job is named after it
        Returns:
        error_log     (str) = contents of the error log (None if it could not be copied)
        log_location  (str) = location of the log to report (local path or user@host:path)
        """
        log_filename = "job_id_" + pathlib.Path(remote_path_video_file).stem + ".log"
        log_file_cluster_path = (
            PupillometryProcessingHandler.spock_error_dir + log_filename
        )
        log_file_full_path = (
            "u19prod@"
            + PupillometryProcessingHandler.spock_system_name
            + ":"
            + log_file_cluster_path
        )

        local_log_file_dir = dj.config.get("custom", {}).get("error_logs_dir", None)
        if local_log_file_dir is None:
            return None, log_file_full_path

        log_file_local_path = pathlib.Path(local_log_file_dir, log_filename).as_posix()
        transfer_status = ft.scp_file_transfer(log_file_full_path, log_file_local_path)

        if transfer_status != config.system_process["SUCCESS"] or not os.path.exists(
            log_file_local_path
        ):
            return None, log_file_full_path

        with open(log_file_local_path, errors="replace") as error_log_file:
            error_log = " ".join(error_log_file.readlines())

        return error_log, log_file_local_path

    @staticmethod
    @pupillometry_exception_handler
    def check_processed_pupillometry_sessions():
        # Same SessionVideo/PupillometrySessionModelData join+update pattern
        # as check_pupillometry_sessions_queue() above; run on its own cron
        # schedule (see call_pupillometry_check_jobs.sh), also without a
        # flock guard against overlapping runs.
        # status_update = config.status_update_idx['NO_CHANGE']
        update_value_dict = copy.deepcopy(config.default_update_value_dict)

        sessions_to_check = (
            acquisition.SessionVideo * pupillometry.PupillometrySessionModelData
            & "pupillometry_job_id > 0 and pupil_diameter is NULL"
        ).fetch(as_dict=True)

        for session_check in sessions_to_check:
            key_update = dict(
                (k, session_check[k])
                for k in (
                    "subject_fullname",
                    "session_date",
                    "session_number",
                    "model_id",
                )
            )
            print("key_update1", key_update)

            status_update, message = slurmlib.check_slurm_job(
                "u19prod",
                PupillometryProcessingHandler.spock_system_name,
                str(session_check["pupillometry_job_id"]),
                local_user=False,
            )

            # If job finished copy over output and/or error log
            if status_update == config.status_update_idx["ERROR_STATUS"]:
                error_log, log_location = PupillometryProcessingHandler.get_error_log(
                    session_check["remote_path_video_file"]
                )

                error_message, error_exception = ft.build_job_error_info(
                    message, error_log, log_location
                )
                update_value_dict["error_info"]["error_message"] = error_message
                update_value_dict["error_info"]["error_exception"] = error_exception

                key_update["pupillometry_job_id"] = -1
                pupillometry.PupillometrySessionModelData.update1(key_update)
                slack_utils.send_slack_error_pupillometry_notification(
                    config.slack_webhooks_dict[
                        "automation_pipeline_error_notification"
                    ],
                    update_value_dict["error_info"],
                    session_check,
                )
                continue

            # Get video location
            if status_update == config.status_update_idx["NEXT_STATUS"]:
                # Find h5 files
                h5_files = PupillometryProcessingHandler.get_processed_h5_files(
                    session_check["remote_path_video_file"]
                )
                if len(h5_files) != 1:
                    update_value_dict["error_info"]["error_message"] = (
                        "Didnt find any h5 files after deeplabcut analyze_video"
                    )
                    # Don't report the stack of a previous session
                    update_value_dict["error_info"]["error_exception"] = None
                    slack_utils.send_slack_error_pupillometry_notification(
                        config.slack_webhooks_dict[
                            "automation_pipeline_error_notification"
                        ],
                        update_value_dict["error_info"],
                        session_check,
                    )
                    key_update["pupillometry_job_id"] = -1
                    pupillometry.PupillometrySessionModelData.update1(key_update)
                    continue
                else:
                    h5_files = h5_files[0]

                try:
                    pupil_data = PupillometryProcessingHandler.getPupilDiameter(
                        h5_files
                    )
                except Exception as e:
                    # Report the actual error, not only that it failed
                    error_message, error_exception = (
                        PupillometryProcessingHandler.pupil_diameter_error_info(e)
                    )
                    update_value_dict["error_info"]["error_message"] = error_message
                    update_value_dict["error_info"]["error_exception"] = error_exception
                    slack_utils.send_slack_error_pupillometry_notification(
                        config.slack_webhooks_dict[
                            "automation_pipeline_error_notification"
                        ],
                        update_value_dict["error_info"],
                        session_check,
                    )
                    key_update["pupillometry_job_id"] = -1
                    pupillometry.PupillometrySessionModelData.update1(key_update)
                    continue

                key_update["pupil_diameter"] = pupil_data
                print("key_update", key_update)
                pupillometry.PupillometrySessionModelData.update1(key_update)
                slack_utils.send_slack_pupillometry_update_notification(
                    config.slack_webhooks_dict[
                        "automation_pipeline_update_notification"
                    ],
                    "Pupillometry job finished",
                    session_check,
                )

    @staticmethod
    def recover_failed_pupillometry_sessions(commit=False, restriction=None):
        """
        Compute the pupil diameter again for sessions whose DeepLabCut job ran but whose
        diameter could not be computed (pupillometry_job_id = -1, pupil_diameter NULL),
        from the h5 file the job left. Sessions without exactly one h5 file (the job
        itself failed) or whose diameter still fails are reported and left alone.
        Input:
        commit      (bool) = store the diameters, otherwise only report (dry run)
        restriction (str/dict) = extra DataJoint restriction (e.g. one subject)
        Returns:
        (dict) = {"recovered": [keys], "no_h5": [keys], "failed": [(key, error_message)]}
        """
        sessions = (
            acquisition.SessionVideo * pupillometry.PupillometrySessionModelData
            & "pupillometry_job_id = -1 and pupil_diameter is NULL"
        )
        if restriction is not None:
            sessions = sessions & restriction

        result = {"recovered": [], "no_h5": [], "failed": []}
        for session in sessions.fetch(as_dict=True):
            key = dict(
                (k, session[k])
                for k in (
                    "subject_fullname",
                    "session_date",
                    "session_number",
                    "model_id",
                )
            )
            h5_files = PupillometryProcessingHandler.get_processed_h5_files(
                session["remote_path_video_file"]
            )
            if len(h5_files) != 1:
                print("SKIP (", len(h5_files), "h5 files)", key)
                result["no_h5"].append(key)
                continue

            try:
                pupil_data = PupillometryProcessingHandler.getPupilDiameter(h5_files[0])
            except Exception as e:
                error_message, _ = (
                    PupillometryProcessingHandler.pupil_diameter_error_info(e)
                )
                print("FAILED", key, error_message)
                result["failed"].append((key, error_message))
                continue

            print(
                "RECOVERED" if commit else "WOULD RECOVER",
                key,
                len(pupil_data),
                "frames",
            )
            if commit:
                pupillometry.PupillometrySessionModelData.update1(
                    {**key, "pupil_diameter": pupil_data}
                )
            result["recovered"].append(key)

        print(
            len(result["recovered"]),
            "recovered" if commit else "can be recovered (dry run, pass commit=True)",
            "|",
            len(result["no_h5"]),
            "without a single h5 file |",
            len(result["failed"]),
            "still failing",
        )
        return result


if __name__ == "__main__":
    import time
    from scripts.conf_file_finding import try_find_conf_file

    try_find_conf_file()
    time.sleep(1)

    args = sys.argv[1:]
    args[1] = args[1] + "/config.yaml"
    print(args)
    #

    PupillometryProcessingHandler.analyze_videos_pupillometry(args[1], args[0], args[2])
