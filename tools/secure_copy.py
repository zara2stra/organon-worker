import logging
import time

import paramiko
import requests

from tools import WorkerConfig

config = WorkerConfig()


class SecureCopy:
    """Copy the source archive into the local datastore via SSH or HTTP.

    Updates ``job.source_location`` once the copy completes so re-runs can
    skip the transfer.
    """

    def __init__(self, job):
        job.source_location = config.datastore + job.uuid + ".tgz"
        self.job = job

        if hasattr(job, "source_diamond"):
            self._ssh_copy()
        elif hasattr(job, "source_http"):
            self._http_copy()

        # Persist the location so a re-run won't re-download.
        job.update({"source_location": job.source_location})

    def _ssh_copy(self):
        conf = config.diamond
        self.last_update = 0

        ssh_client = paramiko.SSHClient()
        ssh_client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
        ssh_client.connect(
            hostname=conf["hostname"],
            username=conf["username"],
            password=conf["password"],
        )

        ftp_client = ssh_client.open_sftp()
        try:
            ftp_client.get(
                self.job.source_diamond,
                self.job.source_location,
                callback=self._progress,
            )
        finally:
            ftp_client.close()
            ssh_client.close()

    def _progress(self, transferred, to_be_transferred):
        if time.time() - self.last_update < config.progress_update_frequency:
            return
        if not to_be_transferred:
            return
        progress = int(100 * transferred / to_be_transferred)
        logging.info(f"File transfer progress: {progress}%")
        self.last_update = time.time()
        self.job.update({"copy_progress": progress})

    def _http_copy(self):
        with requests.get(self.job.source_http, stream=True, verify=False) as r:
            r.raise_for_status()
            with open(self.job.source_location, "wb") as f:
                for chunk in r.iter_content(chunk_size=8192):
                    f.write(chunk)
