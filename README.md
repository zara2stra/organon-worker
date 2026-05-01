# Organon Worker

Job processor for the Organon performance analyzer. Workers pick up uploaded
performance bundles from CouchDB, extract them, run the parser pipeline, and
write the resulting metrics into InfluxDB 3.

This repository is a snapshot of `/home/nutanix/organon/` from
`organon-worker-04.emea.nutanix.com`. It is the canonical worker codebase —
worker-05 is a byte-for-byte clone of it (only `worker_id` differs in
`config.local.json`). Spinning up a new worker is just cloning this repo,
editing `config.local.json`, and `docker compose up -d`.

The frontend stack lives in a sibling repo (`organon-frontend`).

---

## Architecture

```
                ┌────────────────────────────────────────┐
                │ organon.emea.nutanix.com (front-01)    │
                │                                        │
                │  CouchDB :6984 ─── jobs queue, parser  │
                │                    config, per-worker  │
                │                    config              │
                │                                        │
                │  InfluxDB 3 :8181 ─── metric writes    │
                │                       (v1 compat)      │
                │                                        │
                │  HTTP /files/  ─── source .tgz bundles │
                └─────────────┬──────────────────────────┘
                              │
                ┌─────────────┴───────────┐
                │                         │
        ┌───────▼─────────┐     ┌─────────▼───────┐
        │ worker-04       │     │ worker-05       │
        │ Rocky 9.7,      │     │ Rocky 9.7,      │
        │ Docker 29       │     │ Docker 29       │
        │  - worker.py    │     │  - worker.py    │
        │  - parsers/     │     │  - parsers/     │
        │  - tools/       │     │  - tools/       │
        │  /mnt/datastore1│     │  /mnt/datastore1│
        └─────────────────┘     └─────────────────┘
```

Workers do not run a webserver, do not accept inbound traffic, and only
read/write through CouchDB and InfluxDB. They poll the job queue every
10–20 s with random jitter so multiple workers race-pick safely.

---

## Repo layout

```
.
├── docker-compose.yml          worker + nginx (the latter just exposes the
│                               local /mnt/datastore1 over :8080 so the
│                               frontend can show per-job logs)
├── Dockerfile                  python:3.12-bookworm + the requirements.txt
│                               below + apt: gzip, ca-certificates
├── requirements.txt            modern pinned deps (numpy 2.x, pandas 3.x,
│                               paramiko 4.x, boto3 1.42, …)
├── config.local.json           per-worker config — only `worker_id` and the
│                               CouchDB URL live here, everything else is in
│                               the worker:global doc in CouchDB
├── config.local.json.example   blank template for new workers
├── worker.py                   main loop: poll → claim → process → repeat
├── tools/
│   ├── config.py               WorkerConfig / ParserConfig / InfluxConfig —
│   │                           layered config (local file < worker:global
│   │                           < worker:N), defends against missing docs
│   ├── couch.py                small CouchDB client (sanitized URL logging)
│   ├── influx.py               InfluxDB 3 client over the v1 /write compat
│   │                           endpoint — no `influxdb` library dependency
│   ├── extract.py              tar/zip extraction with a 30-min hard timeout
│   └── secure_copy.py          SSH/SFTP source-fetch from `diamond`
├── parsers/
│   ├── __init__.py             ordered parser list + per-parser timeouts
│   ├── parser.py               GlobalParser / GlobalParseFile base classes,
│   │                           boto3 1.36+ Config (`payload_signing_enabled
│   │                           =False`), pandas 3.x StringIO wrapping
│   ├── parser_top.py           CVM-only top filter (skips host top files)
│   ├── parser_hvars.py         skips wide `pithos / spinlock / …`
│   │                           measurements that exceed InfluxDB 3's
│   │                           500-columns / table limit
│   ├── parser_2009*.py         curator / 2009 stats parsers
│   ├── parser_zeus.py          cluster topology / config
│   ├── parser_iostat.py        per-CVM disk IO
│   ├── parser_df.py            disk usage (defensive int() parsing)
│   ├── parser_objects.py       uploads parsed artifacts to S3
│   └── …
├── jupyter/                    historical Jupyter notebooks (kept for
│                               reference — not imported anywhere)
├── backend/                    legacy mount point referenced by Jupyter
│                               (intentionally empty in the repo)
├── __init__.py                 only used when running under Jupyter
└── .gitignore
```

---

## Prerequisites

* Rocky Linux 9 (or any RHEL-9 family). Worker-04 / worker-05 run 9.7.
* Docker Engine ≥ 23 with the Compose v2 plugin.
* Network access to:
  * `https://organon-front-01.emea.nutanix.com:6984` (CouchDB / Fauxton)
  * `http://organon-front-01.emea.nutanix.com:8181`  (InfluxDB 3)
  * `https://organon.emea.nutanix.com/files/`        (source bundles)
  * `<diamond ssh hostname>:22`                      (legacy bundle source)
* `/mnt/datastore1` mounted on the host (≥ 4 TB recommended). This is where
  bundles are extracted; the frontend exposes a read-only view of it via
  the worker's nginx sidecar so users can browse logs.

---

## Bootstrap a new worker

```bash
# 1. clone the repo into the standard location
sudo mkdir -p /home/nutanix
sudo chown nutanix:nutanix /home/nutanix
cd /home/nutanix
git clone <this-repo-url> organon
cd organon

# 2. data mount
sudo mkdir -p /mnt/datastore1
sudo chown nutanix:nutanix /mnt/datastore1

# 3. configure THIS worker
#    - pick an unused worker_id (1, 4, 5 are taken)
#    - leave the rest as-is
$EDITOR config.local.json

# 4. (one-time) create the matching worker:N doc in CouchDB so the worker
#    knows it's enabled. Easiest: copy worker:4 from couchdb-seeds in the
#    organon-frontend repo and change `_id` and `log_url`.
COUCH='https://admin:JF%24nuYH9VivJjHmeZRks@organon.emea.nutanix.com:6984/organon'
N=6  # the worker_id you picked
curl -sk -X PUT "$COUCH/worker:$N" \
     -H 'Content-Type: application/json' \
     -d "{\"schema_version\":1,\"disabled\":false,\"type\":\"worker\",\
\"log_url\":\"http://organon-worker-0$N.emea.nutanix.com:8080/logs/\"}"

# 5. build & start
sudo docker compose build
sudo docker compose up -d

# 6. tail the logs
sudo docker logs -f organon-worker-1 \
  | grep -vE 'InsecureRequest|warnings.warn|connectionpool'
```

You should see `INFO (worker) Started: worker:N` within a couple of seconds.
The first poll happens 10–20 s later.

---

## What `config.local.json` contains

```jsonc
{
  "worker_id": 4,                      // unique per host
  "couchdb_root_cert": false,          // true = verify, false = skip
  "couchdb_url": "https://admin:<password>@organon-front-01.emea.nutanix.com:6984/organon/",
  "influxdb_root_cert": false
}
```

Everything else (S3 keys, InfluxDB host/port, parser timeouts, max attempts,
the diamond SSH credentials, the parser-specific config, …) lives in the
`worker:global` doc in CouchDB and is layered on top of this file at
runtime by `tools/config.py`. To change something cluster-wide, edit
`worker:global` in Fauxton — every worker picks the new value up on its next
poll cycle.

---

## How a job is processed

1. **Pick** — `worker.py` polls the `_design/doc1/_view/jobs_pending` view.
   Only jobs with `assigned_worker == false` are claimed. Race-safe: claim
   is conditional via CouchDB's `_rev`.
2. **Fetch source** — `tools/secure_copy.py` pulls the bundle either via
   HTTP from `https://organon.emea.nutanix.com/files/<uuid>.tgz` or via
   SFTP from `diamond`.
3. **Extract** — `tools/extract.py` walks tar/zip archives, stripping
   nested encrypted bundles. Hard 30-min timeout per archive.
4. **Parse** — `parsers/__init__.py` runs each parser in order under a
   90-min SIGALRM. `ParserZeus` runs first because subsequent parsers
   read `job.cluster_uuid` / `job.vdisk_ids` / `job.node_list` from it.
5. **Write metrics** — every parser calls `tools.write_to_influx(...)`,
   which batches into 10 000-point chunks and retries up to 5 times with
   jittered back-off.
6. **Upload artifacts** — `ParserObjectsUpload` ships the extracted files
   to the `organon-prod` bucket on Nutanix Objects so the frontend can
   serve them directly without keeping a copy on the worker.
7. **Mark finished** — `current_status` is set to `worker_finished` and
   the next poll skips the doc.

---

## Adding more workers

Workers are pure peers. To add `organon-worker-06`:

1. Pick `worker_id: 6`.
2. Follow the *Bootstrap a new worker* section above.
3. The frontend's worker drop-down auto-populates from `worker:*` docs in
   CouchDB.

There is no central registration step beyond the `worker:N` doc.

---

## Known gotchas

* **`influxdb` (v1 client) is not in `requirements.txt` on purpose.** We talk
  to InfluxDB 3 via the v1 `/write` compatibility endpoint with `urllib`
  directly. Adding the legacy library back will mask the v3-only
  behaviours we work around (no DELETE, column limit, stricter MIME).
* **`pandas==3.0.x` requires `pandas.read_html(io.StringIO(html))`.** The
  raw-string form was deprecated; `parser.py` uses `StringIO` correctly.
* **`boto3 ≥ 1.36` adds mandatory streaming checksums** that some S3
  implementations reject as `InvalidArgument`. `parser.py` and
  `parser_objects.py` build a custom `botocore.config.Config` with
  `payload_signing_enabled=False` and `request_checksum_calculation=
  'when_required'` — leave that alone.
* **Hot-patching parsers requires a restart.** Python imports
  `parsers/*.py` once at process start; bind-mount changes are visible on
  disk but not in the running process. After editing a parser, run
  `sudo docker restart organon-worker-1`.
* **Empty CouchDB doc → silent worker.** If `worker:N` doesn't exist the
  worker boots fine (the new `tools/config.py` defends with `or {}`) but
  every poll returns "skip — disabled". Always create the matching
  `worker:N` doc.
* **`.venv` and `__pycache__` are deliberately gitignored.** Do not commit
  them.

---

## Smoke test after deploy

```bash
sudo docker exec -e PYTHONPATH=/opt/organon-backend organon-worker-1 python3 -c "
from tools import InfluxConfig, influx
class FakeJob: id='job:smoke-test'
sample = [{'measurement':'smoke',
           'tags':{'job':FakeJob.id,'src':'$(hostname -s)'},
           'time':'2026-01-01T00:00:00Z',
           'fields':{'value':1.0}}]
influx.write_to_influx(sample, FakeJob, 'cvm')
print('write OK')
influx.clean_job(FakeJob)
print('clean OK')
" 2>&1 | grep -vE 'InsecureRequest|warnings.warn|connectionpool'
```

`write OK` followed by `clean OK` (and the expected
*"InfluxDB 3 does not support row-level DELETE"* warning) means the worker
can reach both CouchDB and InfluxDB and is ready to take jobs.
