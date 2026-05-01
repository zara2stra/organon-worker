import time
from tools import write_to_influx
import json
import traceback
from parsers.parser import GlobalParser, GlobalParseFile


class ParserDF(GlobalParser):
    def __init__(self, job):
        super().__init__(job, version=2)
    
        # Execute the parser
        self.execute(ParseFile)
        
        # Fetch disktable and upload it to CouchDB
        self.disk_table = {}
        for table in self.return_data:
            self.disk_table.update(table)
        self.conf.couch.add_attachment(job.id, "disk_table.json", json.dumps(self.disk_table, indent=4))

        # Complete the parser
        self.finish()


class ParseFile(GlobalParseFile):
    def __init__(self, file_name, parser):
        super().__init__(file_name, parser)

    def run(self):
        data = self.splitby('\n')

        # Prepare disk table with CVM:
        disk_table = {self.cvm_ip: {}}

        # Parse through each line
        final = []
        for line in data:
            if "/home" not in line:
                continue
            
            row = line.split()
            disk = row[0].removeprefix("/dev/")
            try:
                use = int(row[4].rstrip('%').strip())
            except (ValueError, IndexError):
                continue
            serial = row[5].split("/")[-1]
            # Add the device name to the disk_table but drop the partition ID. 
            if "stargate" in line:
                if disk.startswith("sd"):
                    tmp = disk[:-1]
                elif disk.startswith("nvme"):
                    tmp = disk[:-4]
                else:
                    tmp = disk
                    
                disk_table[self.cvm_ip][serial] = tmp
            final.append({
                "measurement": "df",
                "tags": {
                    "file_type": "df.txt",
                    "disk": disk,
                    "cluster": self.job.cluster_uuid,
                    "job": self.job.id,
                    "cvm": self.cvm_ip
                },
                "time": self.file_time,
                "fields": {
                    "usage": use
                }
            })


        write_to_influx(final, self.job, "cvm")
        self.finish()
        return disk_table
