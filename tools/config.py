import json
import logging
import os
import shutil
import sys

from .couch import CouchDB


# Set up the worker-wide logger.
logger_format = logging.Formatter(
    fmt="%(asctime)s %(levelname)s (%(module)s) %(message)s",
    datefmt="%m/%d/%Y %H:%M:%S",
)
root_logger = logging.getLogger()
root_logger.setLevel(logging.DEBUG)
_console = logging.StreamHandler(sys.stdout)
_console.setFormatter(logger_format)
root_logger.addHandler(_console)

# Quiet down noisy third-party loggers.
logging.getLogger("requests").setLevel(logging.CRITICAL)
logging.getLogger("urllib3").setLevel(logging.CRITICAL)


# Sentinels used by ``_get`` to distinguish "not provided" from a real None/False.
_MISSING = object()
_NO_DEFAULT = object()


class WorkerConfig:
    """Layered worker configuration.

    Values are merged from three sources in priority order
    (highest first): the worker doc, the global doc, the local JSON file.
    """

    def __init__(self):
        config_path = os.environ.get("ORGANON_CONFIG", "/config.local.json")
        with open(config_path) as f:
            self._conf_local = json.load(f)

        if len(self._conf_local) <= 1:
            logging.critical(f"Could not open configuration file: {config_path} killing worker...")
            raise ValueError()

        couch_url = self._conf_local.get("couchdb_url")
        if not couch_url:
            logging.critical("Can't continue without CouchDB config, killing worker...")
            raise ValueError()
        self.couch = CouchDB(couch_url, rootcert=self._conf_local["couchdb_root_cert"])

        # Initial _raw is the local file; _update() layers global and worker docs on top.
        self._raw = dict(self._conf_local)
        self.worker_doc = f"worker:{self._get('worker_id', fatal=True)}"
        self._update()

        self.worker_disabled = self._get("disabled", default=False)
        self.max_attempts = self._get("max_job_attempts", default=5)
        self.job_view = self._get("job_view", fatal=True)
        self.datastore = self._get("datastore", fatal=True).rstrip("/") + "/"
        self.progress_update_frequency = self._get("progress_update_frequency", default=15)
        self.parser_timeout = self._get("parser_timeout", default=60 * 90)
        self.default_max_workers = self._get("default_max_workers", default=16)
        self.objects_server = self._get("objects")
        self.logger = root_logger
        self.logger_format = logger_format

        self.couch.log_db_access = self._get("log_db_access")

    def _update(self):
        conf_global = self.couch.get("worker:global") or {}
        conf_worker = self.couch.get(self.worker_doc) or {}

        self._raw.update(self._conf_local)
        self._raw.update(conf_global)
        self._raw.update(conf_worker)

    def _get(self, key, fatal=False, default=_NO_DEFAULT, log=True):
        """Look up *key* across the merged config.

        Behaviour matrix when the key is missing:
          * fatal=True            -> raises ValueError
          * default provided      -> returns the default (logs once for visibility)
          * neither               -> returns None and logs an error
        """
        value = self._raw.get(key, _MISSING)
        if value is not _MISSING:
            return value

        if fatal:
            logging.critical(f"Required key: {key} not found in configuration, killing worker...")
            raise ValueError()

        if default is not _NO_DEFAULT:
            if log:
                logging.info(f"Key: {key} not found in configuration, using default instead: {default}")
            return default

        if log:
            logging.error(f"Key: {key} not found in configuration")
        return None

    @property
    def gzip_location(self):
        configured = self._get("gzip_location", log=False)
        if configured:
            return configured

        local = shutil.which("gunzip")
        if not local:
            logging.critical("Gunzip is neither configured nor in the local path, killing worker...")
            raise ValueError()
        return local

    @property
    def diamond(self):
        return {
            "hostname": self._get("diamond_hostname", fatal=True),
            "username": self._get("diamond_username", fatal=True),
            "password": self._get("diamond_password", fatal=True),
        }


class ParserConfig(WorkerConfig):
    def __init__(self, name):
        super().__init__()
        self._raw_parser = self.couch.get(f"parser:{name}")
        if not self._raw_parser:
            self.logger.critical(f"{name} no configuration present in database!")
            raise RuntimeError(f"No configuration for parser:{name}")

        self.log_single_time = self._get("log_single_time")
        self.max_workers = self.get("max_workers", default=self.default_max_workers)
        self.concurrency = self.get("concurrency", default="mp")

    def get(self, key, default=False):
        return self._raw_parser.get(key, default)

    def section(self, name):
        section = self.get("sections").get(name)

        section["orient"] = section.get("orient", "dict")
        section["header"] = section.get("header", 0)
        section["index_col"] = section.get("index_col", 0)
        section["remove_strings"] = section.get("remove_string", [])
        # NOTE: legacy behaviour - "name" is intentionally set from "orient" if absent.
        section["name"] = section.get("orient", name)

        # Coerce single-string remove_strings into a list so callers can iterate.
        # (The original code created a dangling local variable here; persist it now.)
        if isinstance(section["remove_strings"], str):
            section["remove_strings"] = [section["remove_strings"]]

        return section


class InfluxConfig(WorkerConfig):
    """InfluxDB connection settings.

    Backwards-compatible with the v1.x deployment: when an explicit
    ``influxdb_token`` is configured it is used as the bearer token,
    otherwise the legacy ``influxdb_password`` value is reused as the token
    (matching InfluxDB 3's v1 compatibility behaviour).
    """

    def __init__(self):
        super().__init__()
        self.address = self._get("influxdb_address", fatal=True)
        self.port = self._get("influxdb_port", default=8181)
        self.use_ssl = self._get("influxdb_ssl", default=False)
        self.token = self._get("influxdb_token", default=None, log=False)
        self.username = self._get("influxdb_username", default="any", log=False)
        self.password = self._get("influxdb_password", default=None, log=False)
        if not self.token and self.password:
            self.token = self.password
        self.databases = self._get("influxdb_databases", fatal=True)
        self.max_points = self._get("influxdb_max_datapoints", default=10000)
        self.ssl_cert = self._get("influxdb_root_cert", default=False)
