"""
Enhanced Cronjob for NWB export processing.

``call_cronjob_nwb_export.sh`` runs it from cron with ``--until-idle``: it works
through the queue, then exits. Without that option it polls the queue forever.

Updates from original:
- Uses NwbExportStatusEnum instead of magic numbers
- Better error handling and logging
- Improved monitoring and status reporting
- Supports DANDI upload workflow
"""

import argparse
import logging
import sys
import time

from u19_pipeline.nwb_export_enums import NwbExportStatusEnum

logger = logging.getLogger(__name__)


class NwbExportCronjob:
    """Wrapper for the NWB export processing cronjob."""

    def __init__(self):
        """Initialize cronjob with monitoring state."""
        from u19_pipeline.automatic_job.nwb_export_handler import NwbExportHandler
        from u19_pipeline.nwb_production import NwbExportJob, active_jobs

        self.export_handler = NwbExportHandler
        self.job_table = NwbExportJob
        self.active_jobs = active_jobs
        self.start_time = time.time()
        self.jobs_processed = 0
        self.jobs_failed = 0
        self.last_error_time = None

    def check_database_connection(self) -> bool:
        """Verify database connection is working."""
        try:
            # Try a simple query
            self.job_table().fetch(limit=1)
            return True
        except Exception as e:
            logger.error(f"Database connection check failed: {e}")
            return False

    def get_active_job_count(self) -> int:
        """Return number of jobs currently being processed."""
        try:
            return len(self.active_jobs())
        except Exception:
            return 0

    def log_status(self) -> None:
        """Log current processing status."""
        uptime_hours = (time.time() - self.start_time) / 3600
        active_count = self.get_active_job_count()

        logger.info(
            f"Cronjob status: {uptime_hours:.1f}h uptime, "
            f"{self.jobs_processed} jobs processed, "
            f"{self.jobs_failed} jobs failed, "
            f"{active_count} jobs currently active"
        )

    def run_once(self) -> None:
        """Run one iteration of the processing loop."""
        try:
            # Check database connection
            if not self.check_database_connection():
                logger.error("Database connection lost, waiting for reconnection...")
                time.sleep(10)
                return

            # Process active jobs
            self.export_handler.pipeline_handler_main()

            # Update counters
            self.jobs_processed += 1
            self.last_error_time = None

        except Exception:
            self.jobs_failed += 1
            self.last_error_time = time.time()
            logger.exception("Error in processing loop")
            time.sleep(5)  # Back off on error

    def waiting_jobs(self) -> dict[int, int]:
        """Status of each job the worker still has to move, by job ID."""
        jobs = self.active_jobs() - {"status_id": int(NwbExportStatusEnum.VALIDATION)}
        return dict(zip(*jobs.fetch("nwb_job_id", "status_id"), strict=True))

    def run_until_idle(self) -> None:
        """Run queue passes until no job is waiting or a pass moves none.

        A pass that moves nothing means another worker holds the queue. Errors
        are raised, so the cron wrapper reports them.
        """
        waiting = self.waiting_jobs()
        while waiting:
            self.export_handler.pipeline_handler_main()
            before, waiting = waiting, self.waiting_jobs()
            if waiting == before:
                logger.info("Queue pass moved no job; leaving %d waiting", len(waiting))
                return

    def run_forever(self) -> None:
        """Main cronjob loop - runs forever."""
        logger.info("=" * 80)
        logger.info("Starting NWB export cronjob processor")
        logger.info("=" * 80)

        iteration = 0
        while True:
            try:
                iteration += 1

                # Log status every 20 iterations (~100 seconds at 5s interval)
                if iteration % 20 == 0:
                    self.log_status()

                # Process one iteration
                self.run_once()

                # Sleep before next iteration
                time.sleep(5)

            except KeyboardInterrupt:
                logger.info("Received SIGINT, shutting down gracefully...")
                break
            except Exception:
                logger.exception("Unexpected error in main loop")
                time.sleep(10)


def main(argv: list[str] | None = None) -> int:
    """Entry point for cronjob."""
    parser = argparse.ArgumentParser(description="Process the NWB export queue.")
    parser.add_argument(
        "--until-idle",
        action="store_true",
        help="Exit once no job is waiting, instead of polling forever.",
    )
    arguments = parser.parse_args(argv)
    handlers: list[logging.Handler] = [logging.StreamHandler(sys.stdout)]
    if not arguments.until_idle:  # cron keeps its own log
        handlers.append(logging.FileHandler("/tmp/nwb_export_cronjob.log"))
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(levelname)s - %(message)s",
        handlers=handlers,
    )
    try:
        from scripts.conf_file_finding import try_find_conf_file

        try_find_conf_file()
    except ImportError:
        logger.warning("Could not import conf_file_finding, using default config")

    time.sleep(1)  # Brief pause for config to load
    try:
        cronjob = NwbExportCronjob()
        if arguments.until_idle:
            cronjob.run_until_idle()
        else:
            cronjob.run_forever()
        return 0
    except Exception:
        logger.exception("Fatal error")
        return 1


if __name__ == "__main__":
    sys.exit(main())
