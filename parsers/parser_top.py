import re
import dateutil.parser

from tools import write_to_influx
from parsers.parser import GlobalParseFile, GlobalParser


class ParserTop(GlobalParser):
    def __init__(self, job):
        super().__init__(job)
        # Each svm-N/collect/ directory contains TWO top files:
        #   *_top.txt[.gz]  - top run inside the CVM (what this dashboard wants)
        #   *_top[.gz]      - top run on the AHV host (very different RAM /
        #                     process set; mixing it with the CVM data made the
        #                     memory breakdown graph jump between ~65 GiB CVM
        #                     totals and multi-TiB host totals).
        # Keep only the .txt variant.
        before = len(self.paths)
        self.paths = [
            p for p in self.paths
            if "_top.txt" in self._path_or_filename(p)
        ]
        dropped = before - len(self.paths)
        self.job_total = len(self.paths)
        if dropped:
            self.logger.info(
                f"{self.name}: ignoring {dropped} host top file(s), "
                f"kept {self.job_total} CVM top file(s)"
            )

        self.execute(ParseFile)
        self.finish()


class ParseFile(GlobalParseFile):
    def __init__(self, file_name, parser):
        super().__init__(file_name, parser)

    def run(self):
        data = self.splitby('\n')

        line = 0
        in_block = False
        final_data = []

        while line < len(data):
            row = data[line]

            # 1. Find header and parse CPU breakdown.
            if row.strip().startswith("top -"):
                collection = {}
                try:
                    # Timestamp
                    collection['time'] = dateutil.parser.parse(row.split()[2])

                    # Load average
                    tmp = data[line].split(",")
                    collection['loadaverage'] = [
                        float(tmp[-3].split()[-1]),
                        float(tmp[-2]),
                        float(tmp[-1]),
                    ]

                    # CPU breakdown (idle, steal, wait)
                    line += 2
                    cpu_row = data[line].split(",")
                    for i in cpu_row:
                        val = i.strip().split()[0]
                        if i.endswith('id'):
                            collection['idle'] = float(val)
                        elif i.endswith('st'):
                            collection['steal'] = float(val)
                        elif i.endswith("wa"):
                            collection['wait'] = float(val)

                    # 2. Memory breakdown. Newer top emits values like
                    # "25221889+used"; strip non-digits before casting.
                    line += 1
                    mem_row = data[line].split(",")
                    for i in mem_row:
                        clean_val = re.sub(r'\D', '', i.split()[0])
                        if i.endswith('free'):
                            collection['free'] = int(clean_val)
                        elif i.endswith('used'):
                            collection['used'] = int(clean_val)
                        elif i.endswith("buff/cache"):
                            collection['cache'] = int(clean_val)

                    final_data.append(collection)
                    line += 2
                except Exception:
                    line += 1
                    continue

            # 3. Per-process table for control_* threads.
            if row.strip().startswith("PID "):
                columns = row.split()
                in_block = True
                processes = []
                line += 1
                continue

            elif row.strip() == "" and in_block:
                in_block = False
                if final_data:
                    final_data[-1]['processes'] = processes
                line += 1
                continue

            if in_block:
                row_parts = row.split()
                # Tolerate the extra nTH column some top builds emit.
                if len(row_parts) >= len(columns):
                    command = row_parts[-1].strip()
                    if command.startswith("control_"):
                        pid = {'thread': command}
                        if "%CPU" in columns:
                            pid['cpu'] = float(row_parts[columns.index("%CPU")])
                        if "%MEM" in columns:
                            pid['mem'] = float(row_parts[columns.index("%MEM")])
                        processes.append(pid)

            line += 1

        # Time-offset back-fill (unchanged: keep schema parity with v1).
        offset = False
        for i in range(len(final_data) - 2, -1, -1):
            if not offset:
                offset = final_data[i + 1]['time'] - final_data[i]['time']
            else:
                offset = offset + final_data[i + 1]['time'] - final_data[i]['time']
            final_data[i]['corrected_time'] = (
                dateutil.parser.parse(self.file_time) - offset
            )

        if final_data:
            final_data[-1]['corrected_time'] = self.file_time

        # Build the line-protocol payload.
        final_json = []
        for d in final_data:
            final_json.append({
                "measurement": "top_header",
                "tags": {
                    "file_type": "top.txt",
                    "cluster": self.job.cluster_uuid,
                    "job": self.job.id,
                    "cvm": self.cvm_ip,
                },
                "time": d['corrected_time'],
                "fields": {
                    "load_average_1": d['loadaverage'][0],
                    "load_average_5": d['loadaverage'][1],
                    "load_average_15": d['loadaverage'][2],
                    "idle": d.get('idle', 0.0),
                    "wait": d.get('wait', 0.0),
                    "steal": d.get('steal', 0.0),
                    "free": d.get('free', 0),
                    "used": d.get('used', 0),
                    "cache": d.get('cache', 0),
                },
            })

            if 'processes' in d:
                for process in d['processes']:
                    final_json.append({
                        "measurement": "top_process",
                        "tags": {
                            "file_type": "top.txt",
                            "process": process['thread'],
                            "cluster": self.job.cluster_uuid,
                            "job": self.job.id,
                            "cvm": self.cvm_ip,
                        },
                        "time": d['corrected_time'],
                        "fields": {
                            "cpu": process.get('cpu', 0.0),
                            "mem": process.get('mem', 0.0),
                        },
                    })

        write_to_influx(final_json, self.job, "cvm")
        self.finish()
