import datajoint as dj
import pathlib
import subprocess
import json
import re
import os
import shlex
import time

from datetime import datetime
from element_interface.utils import dict_to_uuid

import u19_pipeline.automatic_job.params_config as config
from u19_pipeline.utils.file_utils import (
    build_error_message,
    build_job_error_info,
    summarize_error_log,
)
# Functions to transfer files (globus, scp, smbclient)

# Log files of cluster jobs are named after the job id
default_log_filename = "job_id_%s.log"

# A dropped connection or a stuck cluster filesystem can leave ssh, scp or globus
# running forever. The automatic job runs under `flock -n`, so one hung call would
# block every later run without an alert: every remote call has a timeout.
remote_timeout_s = 10 * 60
# rm -R and find over a cluster data directory can take a while
remote_long_timeout_s = 60 * 60
# Fail instead of stopping at a password or host key prompt, and notice a dead
# connection instead of waiting on it
ssh_options = [
    "-o", "BatchMode=yes",
    "-o", "ConnectTimeout=60",
    "-o", "ServerAliveInterval=60",
    "-o", "ServerAliveCountMax=5",
]  # fmt: skip


# ssh and scp exit with 255 when they could not connect or log in. spockmk2-loginvm can
# drop or refuse u19prod for a few seconds (14-Dec-2026 01:00): the transfers a job needs
# try again after these waits (s). A refusal that lasts (#184) still fails the job.
ssh_failed_exit_code = 255
scp_retry_delays_s = (15, 45)


def ssh_command(this_cluster_vars, remote_command):
    """The ssh command that runs remote_command (parsed by the remote shell) on a cluster"""
    host = this_cluster_vars["user"] + "@" + this_cluster_vars["hostname"]
    return ["ssh", *ssh_options, host, remote_command]


# FOR PNI endpoint
# pni_ep_id = '6ce834d6-ff8a-11e6-bad1-22000b9a448b'
pni_ep_id = "005329dc-f31c-11ec-b3c1-15403b7b75ed"  # pni BRAINCOGS ep points to /braininit/Data/
pni_data_dir = ""

# For tiger endpoint
public_key_location = "~/.ssh/id_ed25519.pub"
default_user = (
    "u19prod"  # This will change to our automatic client for globus transfers
)
tiger_gpu_host = "della.princeton.edu"
# tiger_ep_dir  = 'a9df83d2-42f0-11e6-80cf-22000b1701d1'  # tigress ep
tiger_ep_dir = "8e1bbdfe-d234-4a7c-93a5-86086a249918"  # Endpoint of Della's /scratch/gpfs/. Our directory is ./BRAINCOGS/

tiger_home_dir_globus = "/BRAINCOGS/Data/"

# Slurm default values for queue job
slurm_dict_tiger_default = {
    "job-name": "kilosort2",
    "nodes": 1,
    "ntasks": 1,
    "time": "10:00:00",
    "mem": "100G",
    "gres": "gpu:1",
    "mail-user": "alvaros@princeton.edu",
    "mail-type": ["END"],
    "output": 'OutputLog/job_id_${job_id}".log',
    "error": 'ErrorLog/job_id_${job_id}".log',
}
slurm_dict_spockmk2_ephys = {
    "job-name": "kilosort2",
    "nodes": 1,
    "ntasks": 1,
    "time": "30:00:00",
    "mem": "50G",
    "gres": "gpu:2",
    "mail-user": "alvaros@princeton.edu",
    "mail-type": ["END"],
    "output": 'OutputLog/job_id_${job_id}".log',
    "error": 'ErrorLog/job_id_${job_id}".log',
}
# Used by slurm_creator.generate_slurm_spock_imaging (suite2p on GPU).
# suite2p uses one GPU; spock nodes have 2 (A100-40G or L40S-46G), so a job takes half a node's
# GPUs and either type is accepted. Memory is set explicitly: DefMemPerCPU on spock is 10G.
# mem/time are starting values; adjust with `seff <jobid>` after real recordings.
slurm_dict_spock_imaging = {
    "job-name": "suite2p",
    "nodes": 1,
    "ntasks": 1,
    "cpus-per-task": 8,
    "time": "12:00:00",
    "mem": "64G",
    "gres": "gpu:1",
    "mail-user": "alvaros@princeton.edu",
    "mail-type": ["END"],
    "output": 'OutputLog/job_id_${job_id}".log',
    "error": 'ErrorLog/job_id_${job_id}".log',
}
# Used by slurm_creator.generate_slurm_spock (ephys jobs on spock).
# mem: an ephys job (slurm 6519400, job_id 1415) peaked at 50.0 GiB MaxRSS against the old 50G limit.
# cpus-per-task: Kilosort runs on the GPU, but reading and writing the recording and all
# SpikeInterface steps are CPU work, so jobs get a few cores instead of slurm's default of one.
# gres: Kilosort 4 and DREDge each use a single GPU; asking for both of a node's GPUs only
# kept the second one from other jobs.
# A paramset can ask for more (or for no GPU): see ephys_slurm_resources.
slurm_dict_spock_default = {
    "job-name": "kilosort2",
    "nodes": 1,
    "ntasks": 1,
    "cpus-per-task": 4,
    "time": "30:00:00",
    "mem": "80G",
    "gres": "gpu:1",
    "mail-user": "alvaros@princeton.edu",
    "mail-type": ["END"],
    "output": 'OutputLog/job_id_${job_id}".log',
    "error": 'ErrorLog/job_id_${job_id}".log',
}


# PNI directories
pni_root_data_dir = dj.config["custom"]["root_data_dir"]

tiger_home_dir = "/scratch/gpfs/BRAINCOGS"
spock_home_dir = "/mnt/cup/braininit/Shared/repos/AutomaticPipelineProcessing"

# Cluster directories
cluster_vars = {
    "tiger": {
        "home_dir": tiger_home_dir,
        "root_data_dir_globus": tiger_home_dir_globus + "/Raw",
        "processed_data_dir_globus": tiger_home_dir_globus + "/Processed",
        "root_data_dir": tiger_home_dir + "/Data/Raw",
        "processed_data_dir": tiger_home_dir + "/Data/Processed",
        "slurm_files_dir": tiger_home_dir + "/SlurmFiles",
        "params_files_dir": tiger_home_dir + "/ParameterFiles",
        "chanmap_files_dir": tiger_home_dir + "/ChanMapFiles",
        "electrophysiology_process_dir": tiger_home_dir
        + "/electrophysiology_processing",
        "imaging_process_dir": tiger_home_dir + "/imaging_processing",
        "log_files_dir": tiger_home_dir + "/OutputLog",
        "error_files_dir": tiger_home_dir + "/ErrorLog",
        "user": default_user,
        "slurm_default": slurm_dict_tiger_default,
        "hostname": "della-gpu.princeton.edu",
        "script_path": "",
        "conda_env": "/home/alvaros/.conda/envs/BrainCogsEphysSorters_env",
    },
    "spock": {
        "home_dir": spock_home_dir,
        "root_data_dir_globus": pni_data_dir + "/Raw",
        "processed_data_dir_globus": pni_data_dir + "/Processed",
        "root_data_dir": spock_home_dir + "/Raw",
        "processed_data_dir": spock_home_dir + "/Processed",
        "slurm_files_dir": spock_home_dir + "/SlurmFiles",
        "params_files_dir": spock_home_dir + "/ParameterFiles",
        "chanmap_files_dir": spock_home_dir + "/ChanMapFiles",
        "electrophysiology_process_dir": spock_home_dir
        + "/electrophysiology_processing",
        "imaging_process_dir": spock_home_dir + "/imaging_processing",
        "log_files_dir": spock_home_dir + "/u19_pipeline/automatic_job/OutputLog",
        "error_files_dir": spock_home_dir + "/u19_pipeline/automatic_job/ErrorLog",
        "user": default_user,
        "slurm_default": slurm_dict_spock_default,
        "hostname": "spockmk2-loginvm.pni.princeton.edu",
        "script_path": "",
        "conda_env": "u19_pipeline_python_env",
    },
}


def get_cluster_vars(cluster):

    if cluster in cluster_vars:
        return cluster_vars[cluster]
    else:
        raise ValueError(f"Non existing cluster: {cluster!r}")


class ScpTransferError(RuntimeError):
    """A file could not be copied to or from a cluster, the message says why"""


def run_scp(source, dest):
    """
    Copy a file with scp
    Returns:
    returncode (int) = exit code of scp
    stderr     (str) = what scp wrote to stderr (also printed, for the cron log)
    """
    command = ["scp", *ssh_options, "-i", public_key_location, source, dest]
    print(command)

    try:
        p = subprocess.run(
            command, stderr=subprocess.PIPE, text=True, timeout=remote_timeout_s
        )
    except subprocess.TimeoutExpired:
        stderr = f"scp did not finish in {remote_timeout_s} s"
        print(stderr)
        return config.system_process["ERROR"], stderr
    stderr = p.stderr.strip()
    if stderr:
        print(stderr)
    return p.returncode, stderr


def scp_file_transfer(source, dest):
    """Copy a file with scp and return the exit code, for callers that tolerate a failure"""
    return run_scp(source, dest)[0]


def scp_file_transfer_or_raise(source, dest):
    """
    Copy a file with scp, a failure raises ScpTransferError with the reason.
    If ssh could not connect or log in, try again after each of scp_retry_delays_s.
    """
    attempts = 0
    for delay in (*scp_retry_delays_s, None):
        returncode, stderr = run_scp(source, dest)
        attempts += 1
        if returncode != ssh_failed_exit_code or delay is None:
            break
        print(f"ssh could not connect or log in, scp again in {delay} s")
        time.sleep(delay)
    if returncode != config.system_process["SUCCESS"]:
        tries = f", {attempts} attempts" if attempts > 1 else ""
        raise ScpTransferError(
            f"scp of {pathlib.Path(source).name} to {dest} failed "
            f"(exit code {returncode}{tries}): {stderr or 'scp wrote no error'}"
        )
    return returncode


def scp_file_transfer_big_files(source, dest, source_filepath, dest_filepath):

    print("scp", source, dest)
    # IMPLEMENT HERE


def cp_file_transfer(source, dest):

    print("cp", source, dest)
    p = subprocess.Popen(["cp", source, dest])
    transfer_status = p.wait()
    return transfer_status


def request_globus_transfer(
    job_id_str, source_ep, dest_ep, source_filepath, dest_filepath
):

    source_fullpath = source_ep + ":" + source_filepath
    dest_fullpath = dest_ep + ":" + dest_filepath

    globus_command = [
        "globus",
        "transfer",
        source_fullpath,
        dest_fullpath,
        "--label",
        job_id_str,
        "--recursive",
        "--format",
        "json",
    ]
    print("**********************************")
    print(globus_command)
    print("**********************************")
    transfer_request = dict()
    try:
        p = subprocess.run(
            globus_command, capture_output=True, timeout=remote_timeout_s
        )
    except subprocess.TimeoutExpired:
        transfer_request["status"] = config.system_process["ERROR"]
        transfer_request["error_info"] = (
            f"globus transfer did not answer in {remote_timeout_s} s"
        )
        return transfer_request
    print(p)
    print("p.stderr", p.stderr)
    print("p.stdout", p.stdout)

    if len(p.stderr) == 0:
        try:
            dict_output = json.loads(p.stdout.decode("UTF-8"))
            transfer_request["status"] = config.system_process["SUCCESS"]
            transfer_request["task_id"] = dict_output["task_id"]
        except Exception as e:
            print("stdout is not a valid json, probably an error")
            transfer_request["status"] = config.system_process["ERROR"]
            transfer_request["error_info"] = p.stdout.decode("UTF-8")
    # dict_output = translate_globus_output(p.stdout)
    else:
        transfer_request["status"] = config.system_process["ERROR"]
        transfer_request["error_info"] = p.stderr.decode("UTF-8")

    return transfer_request


def request_globus_transfer_status(job_id):

    globus_command = ["globus", "task", "show", job_id, "--format", "json"]
    transfer_request = dict()
    try:
        s = subprocess.run(
            globus_command, capture_output=True, timeout=remote_timeout_s
        )
    except subprocess.TimeoutExpired:
        # No answer doesn't mean the transfer failed: report it as still running,
        # so the next run asks again
        print(f"globus task show {job_id} did not answer in {remote_timeout_s} s")
        transfer_request["status"] = config.system_process["SUCCESS"]
        return transfer_request
    task_output = json.loads(s.stdout.decode("UTF-8"))

    if task_output["status"] == "SUCCEEDED":
        transfer_request["status"] = config.system_process["COMPLETED"]
    elif task_output["status"] in ["PENDING", "RETRYING", "ACTIVE"]:
        transfer_request["status"] = config.system_process["SUCCESS"]
    else:
        transfer_request["status"] = config.system_process["ERROR"]

    return transfer_request


def globus_transfer_to_tiger(job_id, raw_rel_path, modality):

    job_id_str = "job_id_" + str(job_id) + "_raw_transfer"
    source_ep = pni_ep_id
    dest_ep = tiger_ep_dir

    source_filepath = pathlib.Path(
        cluster_vars["spock"]["root_data_dir_globus"], modality, raw_rel_path
    ).as_posix()
    dest_filepath = pathlib.Path(
        cluster_vars["tiger"]["root_data_dir_globus"], modality, raw_rel_path
    ).as_posix()

    transfer_request = request_globus_transfer(
        job_id_str, source_ep, dest_ep, source_filepath, dest_filepath
    )

    return transfer_request


def globus_transfer_to_pni(job_id, processed_rel_path, modality):

    job_id_str = "job_id_" + str(job_id) + "_processed_transfer"
    source_ep = tiger_ep_dir
    dest_ep = pni_ep_id

    dest_filepath = pathlib.Path(
        cluster_vars["spock"]["processed_data_dir_globus"], modality, processed_rel_path
    ).as_posix()
    source_filepath = pathlib.Path(
        cluster_vars["tiger"]["processed_data_dir_globus"], modality, processed_rel_path
    ).as_posix()

    transfer_request = request_globus_transfer(
        job_id_str, source_ep, dest_ep, source_filepath, dest_filepath
    )

    return transfer_request


def translate_globus_output(stdout_process):

    u = stdout_process.decode("UTF-8")

    n = u.split(sep="\n")
    n2 = [x.split(sep=":", maxsplit=1) for x in n]

    flat_list = [item for l in n2 for item in l]
    flat_list2 = [x.strip() for x in flat_list]

    d1 = dict(zip(flat_list2[::2], flat_list2[1::2]))
    return d1


def get_log_file_local_path(recording_process_id, log_type="ERROR"):
    """
    Local path where the cluster log of this job is copied to
    """
    if log_type == "ERROR":
        local_log_file_dir = dj.config["custom"]["error_logs_dir"]
    else:
        local_log_file_dir = dj.config["custom"]["output_logs_dir"]

    log_filename = default_log_filename % (recording_process_id)

    return pathlib.Path(local_log_file_dir, log_filename).as_posix()


def get_log_file_cluster_path(
    recording_process_id, program_selection_params, log_type="ERROR"
):
    """
    user@host:path of the log of this job in the processing cluster
    """
    this_cluster_vars = get_cluster_vars(program_selection_params["process_cluster"])
    if log_type == "ERROR":
        cluster_log_file_dir = this_cluster_vars["error_files_dir"]
    else:
        cluster_log_file_dir = this_cluster_vars["log_files_dir"]

    log_filename = default_log_filename % (recording_process_id)
    log_file_cluster_path = pathlib.Path(cluster_log_file_dir, log_filename).as_posix()

    return (
        this_cluster_vars["user"]
        + "@"
        + this_cluster_vars["hostname"]
        + ":"
        + log_file_cluster_path
    )


def transfer_log_file(
    recording_process_id, program_selection_params, user_host, log_type="ERROR"
):
    """
    Transfer and send parameter files for processing
    """
    log_file_local_path = get_log_file_local_path(
        recording_process_id, log_type=log_type
    )
    log_file_full_path = get_log_file_cluster_path(
        recording_process_id, program_selection_params, log_type=log_type
    )

    status = scp_file_transfer(log_file_full_path, log_file_local_path)

    return status


def get_job_error_info(recording_process_id, program_selection_params, slurm_message):
    """
    Copy the error & output logs of a failed cluster job and build the error message
    and exception to report, from the error log, or the output log if the error log
    is empty, or saying the logs could not be copied (instead of reporting nothing)
    Input:
    recording_process_id     (int)  = job id of the recording process
    program_selection_params (dict) = processing params of the job (process_cluster)
    slurm_message            (str)  = how the job ended according to slurm
    Returns:
    error_message   (str) = single line error (fits the 255 char DB column)
    error_exception (str) = log text (fits the 4095 char DB column)
    """
    logs = dict()
    for log_type in ["ERROR", "OUTPUT"]:
        transfer_status = transfer_log_file(
            recording_process_id, program_selection_params, None, log_type=log_type
        )

        # Do not report an old copy of the log if it could not be copied this time
        if transfer_status == config.system_process["SUCCESS"]:
            log_data = get_log_str(recording_process_id, log_type=log_type)
            log_location = get_log_file_local_path(
                recording_process_id, log_type=log_type
            )
        else:
            log_data = None
            log_location = get_log_file_cluster_path(
                recording_process_id, program_selection_params, log_type=log_type
            )

        logs[log_type] = (log_data, log_location)

    return build_job_error_info(slurm_message, *logs["ERROR"], *logs["OUTPUT"])


def get_error_log_str(recording_process_id):

    return get_log_str(recording_process_id, log_type="ERROR")


def get_log_str(recording_process_id, log_type="ERROR"):

    error_log_data = ""
    log_file_local_path = get_log_file_local_path(
        recording_process_id, log_type=log_type
    )

    if os.path.exists(log_file_local_path):
        with open(log_file_local_path, "r", errors="replace") as error_log_file:
            error_log_data = " ".join(error_log_file.readlines())

        error_log_data = error_log_data.replace(
            "activate the default environment with 'conda activate' or create a new environment to customize with 'conda create'.\n",
            "",
        )

    print("error_log_data   xxxxxxxxxx")
    print("type(error_log_data)", type(error_log_data))
    print("len(error_log_data)", len(error_log_data))
    # if len(error_log_data) > 400:
    #    print(error_log_data[-400:])
    # else:
    #    print(error_log_data)
    print("error_log_data   xxxxxxxxxx")

    return error_log_data


def check_directory_exists_cluster(directory, cluster, modality, type_dir="raw"):
    """
    Check if directory exists in cluster, runs check_directory_script (check_directory.sh) in cluster machine
    Output
        dir_exists 1 if directory exists / 0 otherwise
    """

    this_cluster_vars = get_cluster_vars(cluster)

    if type_dir == "raw":
        final_directory = pathlib.Path(
            cluster_vars[cluster]["root_data_dir"], modality, directory
        ).as_posix()
    else:
        final_directory = pathlib.Path(
            cluster_vars[cluster]["processed_data_dir"], modality, directory
        ).as_posix()

    command = ssh_command(
        this_cluster_vars,
        f"if [ -d {shlex.quote(final_directory)} ]; then echo 1; else echo 0; fi",
    )
    # A timeout raises TimeoutExpired, like a failed ssh raises CalledProcessError
    output = subprocess.check_output(command, timeout=remote_timeout_s)
    dir_exists = int(output.decode().strip())

    if dir_exists:
        return final_directory
    else:
        return "0"


def delete_directory_cluster(directory, cluster):
    """
    Delete directory in cluster
    """

    this_cluster_vars = get_cluster_vars(cluster)

    command = ssh_command(this_cluster_vars, "rm -R " + shlex.quote(directory))

    try:
        p = subprocess.run(command, timeout=remote_long_timeout_s)
    except subprocess.TimeoutExpired:
        print(
            f"rm -R {directory} on {cluster} did not finish in {remote_long_timeout_s} s"
        )
        return -1
    output = p.returncode

    if output != 0:
        output = -1

    return output


def delete_directory_tiger_globus(modality, raw_rel_path):
    """
    Delete directory in cluster with globus command (for Raw directory globus)
    """

    source_ep = tiger_ep_dir
    source_filepath = pathlib.Path(
        cluster_vars["tiger"]["root_data_dir_globus"], modality, raw_rel_path
    ).as_posix()

    source_fullpath = source_ep + ":" + source_filepath

    globus_command = ["globus", "delete", source_fullpath, "--recursive"]
    try:
        p = subprocess.run(
            globus_command, capture_output=True, timeout=remote_timeout_s
        )
    except subprocess.TimeoutExpired:
        print(f"globus delete {source_fullpath} did not answer in {remote_timeout_s} s")
        return -1
    output = p.returncode

    return output


def delete_empty_data_directory_cluster(cluster, type="raw"):
    """
    Check if directory (or its childs) contains files and if not delete them
    """

    max_deletion = 10
    this_cluster_vars = get_cluster_vars(cluster)

    # Check base directory to delete
    if type == "raw":
        filepath = this_cluster_vars["root_data_dir"]
    else:
        filepath = this_cluster_vars["processed_data_dir"]

    # Repeat always if we find a directory to delete
    total_deletion = 0
    while 1:
        deleted_dirs = 0

        # List all directories on base (raw/processed) directory
        command_list_dir = ssh_command(
            this_cluster_vars, "find " + shlex.quote(filepath) + " -type d -print"
        )
        try:
            p = subprocess.run(
                command_list_dir, capture_output=True, timeout=remote_long_timeout_s
            )
        except subprocess.TimeoutExpired:
            print(
                f"find {filepath} on {cluster} did not finish in {remote_long_timeout_s} s"
            )
            break

        list_dir = p.stdout.decode()
        list_dir = list_dir.split("\n")
        if "." in list_dir:
            list_dir.remove(".")
        if "" in list_dir:
            list_dir.remove("")

        for dir in list_dir:
            # Check if directory has no files in it (empty)
            command = ssh_command(
                this_cluster_vars, "find " + shlex.quote(dir) + " -type f | wc -l"
            )
            try:
                num_files = subprocess.check_output(command, timeout=remote_timeout_s)
            except subprocess.TimeoutExpired:
                print(f"find {dir} on {cluster} did not finish in {remote_timeout_s} s")
                continue
            num_files = int(num_files.decode().strip())

            # If directory empty, delete it
            if num_files == 0:
                if type == "raw":
                    # For raw directories, delete with globus
                    # Translate local directory to globus dir
                    dir_globus = dir.replace(this_cluster_vars["root_data_dir"], "")
                    dir_globus = dir_globus[1:]

                    index_sep = dir_globus.index("/")
                    modality = dir_globus[0:index_sep]
                    dir_globus = dir_globus[index_sep + 1 :]

                    # Delete with globus
                    status = delete_directory_tiger_globus(modality, dir_globus)
                    time.sleep(2)
                    if status == config.system_process["SUCCESS"]:
                        deleted_dirs = 1
                        break
                    total_deletion += 1
                else:
                    # Delete processed files with "normal" ssh
                    status = delete_directory_cluster(dir, cluster)
                    if status == config.system_process["SUCCESS"]:
                        deleted_dirs = 1
                        break
                    total_deletion += 1

        # If in this round no directories were deleted we are done
        if deleted_dirs == 0 or total_deletion >= max_deletion:
            break
