import logging
import signal
import traceback

from .parser_2009 import Parser2009
from .parser_2009_admctl_queue_stats import Parser2009AdmctlQueueStats
from .parser_2009_cache_stats import Parser2009CacheStats
from .parser_2009_extent_store import Parser2009ExtentStore
from .parser_2009_iscsi import Parser2009iSCSI
from .parser_2009_latency import Parser2009Latency
from .parser_2009_oplog_flush_stats import Parser2009OplogFlushStats
from .parser_2009_vdisk_stats import Parser2009VdiskStats
from .parser_df import ParserDF
from .parser_hvars import ParserHvars
from .parser_iostat import ParserIoStat
from .parser_objects import ParserObjectsUpload
from .parser_top import ParserTop
from .parser_vg import ParserVG
from .parser_vg_v2 import ParserVG_v2
from .parser_vms import ParserVM
from .parser_zeus import ParserZeus

# Order matters: ParserZeus populates job.node_list which other parsers read,
# so it MUST run first.  ParserObjectsUpload is run last so the rest of the
# pipeline can complete locally before we ship the data to S3.
parsers = [
    {"parser": ParserZeus, "name": "ParserZeus"},
    {"parser": ParserVM, "name": "ParserVM"},
    {"parser": ParserVG, "name": "ParserVG"},
    {"parser": ParserVG_v2, "name": "ParserVG_v2"},
    {"parser": Parser2009iSCSI, "name": "Parser2009iSCSI"},
    {"parser": Parser2009, "name": "Parser2009"},
    {"parser": Parser2009ExtentStore, "name": "Parser2009ExtentStore"},
    {"parser": Parser2009VdiskStats, "name": "Parser2009VdiskStats"},
    {"parser": Parser2009OplogFlushStats, "name": "Parser2009OplogFlushStats"},
    {"parser": Parser2009Latency, "name": "Parser2009Latency"},
    {"parser": Parser2009AdmctlQueueStats, "name": "Parser2009AdmctlQueueStats"},
    {"parser": Parser2009CacheStats, "name": "Parser2009CacheStats"},
    {"parser": ParserDF, "name": "ParserDF"},
    {"parser": ParserIoStat, "name": "ParserIoStat"},
    {"parser": ParserTop, "name": "ParserTop"},
    {"parser": ParserHvars, "name": "ParserHvars"},
    # ParserMPstat is intentionally disabled until CVM and host mpstat files
    # can be reliably separated; no dashboards consume its output yet.
    {"parser": ParserObjectsUpload, "name": "ParserObjectsUpload"},
]

# Per-parser timeout. 90 minutes is generous for the largest object uploads.
timeout = 60 * 90


def raise_timeout(signum, frame):
    logging.critical(f"Timeout of {timeout / 60} minutes exceeded!")
    raise TimeoutError("Timeout expired")


def _run_parser(parser_cls, name, job):
    """Run a single parser under SIGALRM-based timeout, swallowing exceptions.

    Exceptions are logged but not re-raised so a single failing parser
    doesn't kill the pipeline.
    """
    job.update({"current_status": name})
    signal.signal(signal.SIGALRM, raise_timeout)
    signal.alarm(timeout)
    try:
        parser_cls(job)
    except Exception:
        logging.critical(
            f"Exception encountered while running {name}:\n{traceback.format_exc()}"
        )
    finally:
        signal.alarm(0)


def run(job):
    for entry in parsers:
        _run_parser(entry["parser"], entry["name"], job)
