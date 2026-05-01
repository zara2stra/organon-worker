import time
import dateutil.parser
from datetime import timedelta
from tools import write_to_influx
import traceback
import traceback
from parsers.parser import GlobalParser, GlobalParseFile


class ParserIoStat(GlobalParser):
    def __init__(self, job):
        # Init the GlobalParser class using the above variables.
        super().__init__(job)
    
        # Execute the parser
        self.execute(ParseFile)

        # Complete the parser
        self.finish()

class ParseFile(GlobalParseFile):
    def __init__(self, file_name, parser):
        super().__init__(file_name, parser)

    def run(self):
        data = self.splitby('\n')
        
        ignored = [
            "fd0", "scd0"
        ]

        # Parse through each block
        table = []
        line = 0
        in_block = False
        while line < len(data):
            row = data[line]
            if row.strip().startswith("Device"):
                columns = row.split()
                in_block = True
                table.append({})
                # Found a header, increase line by one to read next row.
                line = line + 1 
                row = data[line]
            elif row.strip() == "":
                in_block = False

            row = row.split()
            # If the number of columns doesn't match the header, ignore it.
            # Same for disks on the ignore list
            if not in_block or len(row) != len(columns) or row[0] in ignored:
                line = line + 1
                # if in_block and len(row) != len(columns):
                #     logging.error(f"Encountered aparent corrupt file: {file_name}")
                continue

            table[-1].update({
                row[0]: {}
            })

            for c in range(1, len(columns)):
                table[-1][row[0]].update({
                    columns[c]: float(row[c])
                })
            line = line + 1

        # Create measurements for InfluxDB
        interval = 5
        counter = 1
        final = []
        # Range from number of entries - 1, to 1, skipping 0 because it contains data since boot.
        for t in range((len(table) - 2) * interval, -1 , -interval):
            measurement_time = dateutil.parser.parse(self.file_time) - timedelta(seconds=t)
            for name, disk in table[counter].items():
                final.append({
                    "measurement": "iostat",
                    "tags": {
                        "file_type": "iostat.txt",
                        "disk": name,
                        "cluster": self.job.cluster_uuid,
                        "job": self.job.id,
                        "cvm": self.cvm_ip
                    },
                    "time": measurement_time,
                    "fields": {}
                })

                for key, value in disk.items():
                    final[-1]['fields'].update({
                        key: value
                    })

            counter = counter + 1

        write_to_influx(final, self.job, "cvm")
        self.finish()