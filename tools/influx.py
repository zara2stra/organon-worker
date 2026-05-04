"""
InfluxDB 3 client for the Organon worker.

Public API (kept stable for parsers):
    write_to_influx(data, job, database)
    clean_job(job)

Internally uses the InfluxDB v1 /write compatibility endpoint of InfluxDB 3
Core, so existing line-protocol shaped point dicts (measurement / tags /
time / fields) continue to work unchanged.

A logical->physical database mapping is applied so that the original 9
databases consolidate into the 4 InfluxDB 3 databases the application
actually needs (Core has a 5-database limit).
"""

import concurrent.futures
import datetime as _dt
import json
import logging
import math
import ssl
import time
import traceback
import urllib.error
import urllib.parse
import urllib.request
from random import randint

from tools import InfluxConfig

conf = InfluxConfig()


# Logical database (what the parsers ask for) -> physical database in
# InfluxDB 3. The 2009-* family is consolidated into a single "2009"
# database; measurement (table) names remain unique within the family so no
# data is shadowed.
_DB_MAP = {
    "2009": "2009",
    "2009-admctl-queue-stats": "2009",
    "2009-cache-stats": "2009",
    "2009-latency": "2009",
    "2009-oplog-flush-stats": "2009",
    "2009-vdisk-stats": "2009",
    "cvm": "cvm",
    "hvars": "hvars",
    "metadata": "metadata",
}

_HTTP_TIMEOUT_SECS = 300
_MAX_WRITE_RETRIES = 5


def _resolve_db(database):
    return _DB_MAP.get(database, database)


def _escape_key(key):
    """Escape measurement / tag-key / tag-value / field-key for line protocol."""
    return (
        str(key)
        .replace("\\", "\\\\")
        .replace(",", "\\,")
        .replace(" ", "\\ ")
        .replace("=", "\\=")
    )


def _escape_measurement(name):
    return (
        str(name)
        .replace("\\", "\\\\")
        .replace(",", "\\,")
        .replace(" ", "\\ ")
    )


def _format_field(value):
    """Render a python value as an InfluxDB line-protocol field value."""
    if isinstance(value, bool):
        return "t" if value else "f"
    if isinstance(value, int):
        # The trailing 'i' forces an integer field type.
        return f"{value}i"
    if isinstance(value, float):
        if not math.isfinite(value):
            # InfluxDB rejects NaN / Infinity - drop the field by signalling None.
            return None
        return repr(value)
    s = str(value).replace("\\", "\\\\").replace('"', '\\"')
    return f'"{s}"'


def _parse_iso_timestamp_ns(ts):
    """Parse a "YYYY-MM-DDTHH:MM:SS[.fff]Z" string to nanoseconds, or None."""
    t = ts.rstrip("Z")
    fmt = "%Y-%m-%dT%H:%M:%S.%f" if "." in t else "%Y-%m-%dT%H:%M:%S"
    try:
        d = _dt.datetime.strptime(t, fmt)
    except ValueError:
        return None
    return int(d.replace(tzinfo=_dt.timezone.utc).timestamp() * 1_000_000_000)


def _to_line_protocol(point):
    """Convert one {measurement, tags, time, fields} dict to a line."""
    measurement = _escape_measurement(point["measurement"])

    tag_str = ""
    for tk, tv in (point.get("tags") or {}).items():
        if tv is None or tv is False:
            continue
        tv_str = str(tv).strip()
        # InfluxDB 3 rejects empty tag values with a confusing
        # "Expected tag value" error - skip them.
        if not tv_str:
            continue
        tag_str += "," + _escape_key(tk) + "=" + _escape_key(tv_str)

    fields = point["fields"]
    if not fields:
        return None
    field_parts = []
    for fk, fv in fields.items():
        formatted = _format_field(fv)
        if formatted is None:
            continue
        field_parts.append(f"{_escape_key(fk)}={formatted}")
    if not field_parts:
        return None

    line = measurement + tag_str + " " + ",".join(field_parts)

    ts = point.get("time")
    if isinstance(ts, int):
        line += f" {ts}"
    elif isinstance(ts, _dt.datetime):
        # Naive datetimes (e.g. from dateutil.parser.parse on path-derived
        # timestamps that are already UTC) are interpreted as UTC, matching
        # the behaviour of the str/_parse_iso_timestamp_ns branch below and
        # the legacy v1 client. Without this, the timestamp would be dropped
        # silently and InfluxDB 3 would stamp the row with now(), placing
        # data outside the bundle's series window.
        if ts.tzinfo is None:
            ts = ts.replace(tzinfo=_dt.timezone.utc)
        line += f" {int(ts.timestamp() * 1_000_000_000)}"
    elif isinstance(ts, str) and ts:
        ns = _parse_iso_timestamp_ns(ts)
        if ns is not None:
            line += f" {ns}"
    return line


def _build_ssl_context():
    """Build an SSL context matching the configured ``conf`` settings, or None."""
    if not conf.use_ssl:
        return None
    if not conf.ssl_cert:
        ctx = ssl.create_default_context()
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
        return ctx
    if conf.ssl_cert is True:
        return ssl.create_default_context()
    return ssl.create_default_context(cafile=conf.ssl_cert)


def _post_lines(lines, database):
    """POST a batch of line-protocol lines to InfluxDB 3 v1 /write endpoint."""
    if not lines:
        return True

    body = "\n".join(lines).encode("utf-8")
    physical_db = _resolve_db(database)
    scheme = "https" if conf.use_ssl else "http"
    url = (
        f"{scheme}://{conf.address}:{conf.port}/write"
        f"?db={urllib.parse.quote(physical_db)}&precision=ns"
    )

    req = urllib.request.Request(url, data=body, method="POST")
    if conf.token:
        req.add_header("Authorization", f"Bearer {conf.token}")
    req.add_header("Content-Type", "application/octet-stream")

    try:
        urllib.request.urlopen(req, context=_build_ssl_context(), timeout=_HTTP_TIMEOUT_SECS)
        return True
    except urllib.error.HTTPError as e:
        body = e.read().decode("utf-8", "replace")[:1000]
        logging.error("InfluxDB write %s failed: %s %s", physical_db, e.code, body)
        # When InfluxDB tells us which line is bad, log a snippet around it.
        try:
            j = json.loads(body)
            ln = j.get("data", {}).get("line_number")
            if isinstance(ln, int) and 1 <= ln <= len(lines):
                snippet = lines[max(0, ln - 2): ln + 1]
                logging.error("line_protocol around line %s: %s", ln, snippet)
        except Exception:
            pass
        return False
    except Exception:
        logging.error("InfluxDB write %s failed: %s", physical_db, traceback.format_exc())
        return False


def clean_job(job):
    """No-op on InfluxDB 3 (DELETE is unsupported).

    The original 1.x implementation deleted any series tagged with the
    job ID before re-running parsers. InfluxDB 3 Core does not yet
    implement DELETE; same tag-set + same timestamp on re-write performs an
    upsert in v3, so retries that produce identical timestamps remain
    idempotent. Operators wanting a hard reset for a specific job should
    drop and recreate the database via the influxdb3 CLI.
    """
    logging.warning(
        "clean_job(%s) skipped: InfluxDB 3 does not support row-level DELETE."
        " Retries will upsert on identical (tags, time).",
        job.id,
    )


def _write_verify(data, database):
    """Convert points to line protocol and POST with up to 5 retries."""
    lines = [lp for lp in (_to_line_protocol(p) for p in data) if lp]
    if not lines:
        return True

    for attempt in range(_MAX_WRITE_RETRIES, 0, -1):
        if _post_lines(lines, database):
            return True
        if attempt > 1:
            delay = randint(10, 20)
            logging.error(
                "Failed to write to InfluxDB, retrying %s in %s seconds...",
                database, delay,
            )
            time.sleep(delay)
    logging.critical("Failed to write to InfluxDB after retries: %s", database)
    return False


def write_to_influx(data, job, database):
    """Write a list of point-dicts to the named (logical) database.

    Splits oversize batches across a thread pool, mirroring the v1.x
    behaviour, and respects ``conf.max_points`` for chunk size.
    """
    if len(data) < conf.max_points:
        return _write_verify(data, database)

    chunks = [data[i:i + conf.max_points] for i in range(0, len(data), conf.max_points)]

    if not job.threading:
        return all(_write_verify(c, database) for c in chunks)

    status = True
    with concurrent.futures.ThreadPoolExecutor() as executor:
        tasks = [executor.submit(_write_verify, chunk, database) for chunk in chunks]
        total_tasks = len(tasks)
        last_update = time.time()
        logging.debug("InfluxDB: 0 out of %s uploads done", total_tasks)
        while tasks:
            if last_update + conf.progress_update_frequency < time.time():
                logging.debug(
                    "InfluxDB: %s out of %s uploads done",
                    total_tasks - len(tasks), total_tasks,
                )
                last_update = time.time()
            time.sleep(1)
            for task in [t for t in tasks if t.done()]:
                if not task.result():
                    status = False
                tasks.remove(task)
        logging.info("InfluxDB: %s out of %s uploads done", total_tasks, total_tasks)
    return status
