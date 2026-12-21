#!/usr/bin/env python3
"""Recover the pupil diameter of pupillometry sessions that failed after DeepLabCut ran.

The check job (call_pupillometry_check_jobs.sh) sets pupillometry_job_id = -1 when
it cannot compute the diameter from the job's h5 file, and then no job picks the
session up again. Up to #267 this happened to every session (scipy >= 1.15). This
script computes the diameter again from the h5 file left in the processed directory
and stores it. Sessions without exactly one h5 file (the DeepLabCut job itself
failed) or whose diameter still fails are reported and left alone.

Runs read-only unless --commit is passed.

    python scripts/recover_pupillometry_diameters.py
    python scripts/recover_pupillometry_diameters.py --subject efonseca_ef505_act133
    python scripts/recover_pupillometry_diameters.py --commit
"""

import argparse

from scripts.conf_file_finding import try_find_conf_file

try_find_conf_file()

from u19_pipeline.automatic_job.pupillometry_handler import (
    PupillometryProcessingHandler,
)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--subject", help="only this subject_fullname")
    parser.add_argument(
        "--commit", action="store_true", help="store the diameters (default: dry run)"
    )
    args = parser.parse_args(argv)

    restriction = {"subject_fullname": args.subject} if args.subject else None
    PupillometryProcessingHandler.recover_failed_pupillometry_sessions(
        commit=args.commit, restriction=restriction
    )


if __name__ == "__main__":
    main()
