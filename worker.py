import calendar
import logging
import os
import shutil
import sys
import time
import traceback
from datetime import datetime, timezone
from random import randint

import dateutil.parser as date_parser

import parsers
from tools import SecureCopy, WorkerConfig, extract, influx

config = WorkerConfig()


def main():
    logging.info(f"Started: {config.worker_doc}")

    while True:
        # Sleep a random time so multiple workers don't all hammer CouchDB at once.
        time.sleep(randint(10, 20))

        jobs = config.couch.get(config.job_view)
        if not jobs["rows"]:
            continue

        for job_row in jobs["rows"]:
            start = time.time()
            job = Job(job_row["id"])
            logging.info(f"Found uncompleted job: {job.uuid}")

            if not (job.assigned_worker or config.worker_disabled):
                job.accept()
                logging.info(f"Total time: {time.time() - start}")
            elif job.assigned_worker == config.worker_doc:
                job.process()
                logging.info(f"Total time: {time.time() - start}")
            else:
                logging.info(f"Job already assigned to {job.assigned_worker}")


class Job:
    def __init__(self, id):
        self.id = id
        self.uuid = id.removeprefix("job:")

        job = config.couch.get(self.id)
        if not job:
            raise Exception("Job not found!")

        self.assigned_worker = job["assigned_worker"]

    def accept(self):
        # Confirm the job is still unassigned before claiming it.
        job = config.couch.get(self.id)
        if job["assigned_worker"]:
            logging.debug(f"Another worker is already assigned to job: {self.id}")
            return
        job["assigned_worker"] = config.worker_doc

        # Start processing immediately if claim succeeded.
        if config.couch.write(self.id, job):
            self.process()

    def process(self, logfile=True):
        log_path = config.datastore + "logs/" + self.uuid + ".log"
        job_logger = None
        if logfile:
            job_logger = logging.FileHandler(log_path)
            job_logger.setFormatter(config.logger_format)
            config.logger.addHandler(job_logger)

        try:
            self._process_inner(log_path)
        finally:
            if job_logger is not None:
                config.logger.removeHandler(job_logger)

    def _process_inner(self, log_path):
        logging.info(f"Accepted job: {self.id}")

        # Set permissive log file perms so debugging as a non-root user works.
        os.chmod(log_path, 0o666)

        job = config.couch.get(self.id)
        self.current_status = job["current_status"]
        self.parser_status = job.get("parser_status") or {}

        if job["attempts"] >= config.max_attempts:
            logging.critical("reached maximum number of attempts, marking job as failed")
            self.update({"current_status": "failed"})
            self.current_status = "failed"
            return

        # Pre-load Objects metadata if the upload parser already ran.
        if self.parser_status.get("ParserObjectsUpload"):
            try:
                self.objects = config.couch.get(self.id + "/objects.json")
            except Exception as e:
                logging.critical(f"Object parser ran, but failed to fetch attachment: {e}")
                self.objects = False
        else:
            self.objects = False

        # Disable threading in debug mode so stack traces are readable.
        self.threading = self.current_status != "debug"

        self.data_location = job.get("data_location", config.datastore + self.uuid)

        # In debug mode (or if the worker has already finished previously) we
        # only need a minimal context to satisfy parsers that may still rerun.
        if self.current_status == "debug" or job.get("worker_finished"):
            self.source_location = job["source_location"]
            if job.get("cluster_uuid"):
                self.cluster_uuid = job["cluster_uuid"]
            return

        self.update({"current_status": "job_started"}, new_attempt=True)

        # Pick the right copy strategy based on the source pointer present.
        if "source_diamond" in job and "source_location" not in job:
            self.update({"current_status": "copy_from_diamond"})
            self.source_diamond = job["source_diamond"]
        elif "source_http" in job and "source_location" not in job:
            self.update({"current_status": "copy_from_http"})
            self.source_http = job["source_http"]

        if "source_location" not in job:
            try:
                SecureCopy(self)
            except Exception:
                logging.critical(
                    f"Exception encountered while copying source file:\n{traceback.format_exc()}"
                )
                logging.critical("Can't continue without source file, killing worker...")
                sys.exit(1)
        else:
            self.source_location = job["source_location"]

        if not self.objects:
            try:
                self.update({"current_status": "extracting"})
                extract(self)
            except Exception:
                self.update({"current_status": "corrupt_archive", "worker_finished": True})
                logging.critical(
                    f"Exception encountered while extracting archive:\n{traceback.format_exc()}"
                )
                logging.critical(
                    "Can't continue without source file, killing worker and marking job as failed"
                )
                sys.exit(1)

            influx.clean_job(self)

        parsers.run(self)

        self.update({"current_status": "worker_finished", "worker_finished": True})

        if os.path.isdir(self.data_location):
            logging.info("Removing extracted data")
            shutil.rmtree(self.data_location)

    def update(self, changed_data, new_attempt=False):
        """Atomically merge *changed_data* into the job doc with a few retries."""
        if "current_status" in changed_data:
            logging.info(
                f"job {self.id} changed status from: {self.current_status} "
                f"to: {changed_data['current_status']}"
            )
            changed_data["status_history"] = [{
                "previous_status": self.current_status,
                "new_status": changed_data["current_status"],
                "change_time": datetime.now(tz=timezone.utc).isoformat(),
                "change_time_unix": time.time(),
                "change_by": config.worker_doc,
            }]
            self.current_status = changed_data["current_status"]

        max_attempts = 5
        for attempt in range(1, max_attempts + 1):
            job = config.couch.get(self.id)
            if "status_history" in changed_data:
                # Prepend our just-built history entry to whatever's currently in CouchDB.
                changed_data["status_history"] = (
                    changed_data["status_history"][:1] + job["status_history"]
                )

            if new_attempt:
                changed_data["attempts"] = job["attempts"] + 1

            job.update(changed_data)
            job["last_modified_at"] = datetime.now(tz=timezone.utc).isoformat()
            job["last_modified_at_unix"] = time.time()
            job["last_modified_by"] = config.worker_doc

            if config.couch.write(self.id, job):
                return True

            if attempt < max_attempts:
                logging.warning(
                    f"CouchDB write failed (attempt {attempt}/{max_attempts}), retrying..."
                )
                time.sleep(5)

        logging.error(f"CouchDB write for {self.id} failed after {max_attempts} attempts")
        return False

    def timerange(self, paths):
        # `paths` may be a list of on-disk file paths (str) when the worker
        # extracted a fresh tarball, or a list of object metadata dicts when
        # we re-run from S3 (each dict has a "file_time" field already).
        # Plain `paths.sort()` blew up on the dict case because dicts are
        # unorderable; extract the timestamp prefix from either form.
        def _ts(p):
            if isinstance(p, dict):
                return p.get("file_time", "")
            return p.split("_")[0].split("/")[-1]

        stamps = sorted(s for s in (_ts(p) for p in paths) if s)
        if not stamps:
            logging.error("timerange: no parseable timestamps in %s paths", len(paths))
            return

        first = stamps[0] + "Z"
        start_time = (calendar.timegm(date_parser.parse(first).timetuple()) + 1) * 1000

        last = stamps[-1] + "Z"
        end_time = (calendar.timegm(date_parser.parse(last).timetuple()) + 1) * 1000

        logging.info(f"identified time range: {start_time} - {end_time}")
        self.update({"series_start": start_time, "series_end": end_time})


if __name__ == "__main__":
    main()
