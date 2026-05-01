import dateutil.parser
from tools import write_to_influx
import traceback
from fastnumbers import fast_float
from parsers.parser import GlobalParser, GlobalParseFile


class ParserHvars(GlobalParser):
    def __init__(self, job):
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

        # Parse through each line
        others = {}
        vdisks = {}
        for line in data:
            tmp = line.split(" //")[0].split()
            # First check if we have a key value pair
            if not len (tmp) == 2:
                continue
            # Then make sure the value can be converted into a float:
            try:
                value = fast_float(tmp[1], raise_on_invalid=True)
            except ValueError:
                continue
            
            # Split the key into a measurement and field
            measurement = tmp[0].split('/')[0]
            field = tmp[0].removeprefix(measurement+"/")
            
            # Check if we're looking at a vdisk:
            if field.split('/')[0] == "vdisk" and not field.split('/')[1] == "total" :
                vdisk_id = field.split('/')[1]
                # We only care about vdisks that we identified in parser_2009
                if not vdisk_id in self.job.vdisk_ids:
                    continue
                vdisk = self.job.vdisk_ids[vdisk_id]
                # replace real vdisk iD with fixed string:
                field = measurement + "/" + field.replace(vdisk_id, "vdisk_id")
                # create vdisk entry if doesn't already exists
                vdisks.setdefault(vdisk, {})
                # Write the field and value
                vdisks[vdisk][field] = value

            elif measurement == "vdisk":
                vdisk_id = field.split('/')[0]
                # We only care about vdisks that we identified in parser_2009
                if not vdisk_id in self.job.vdisk_ids:
                    continue
                vdisk = self.job.vdisk_ids[vdisk_id]
                # replace real vdisk iD with fixed string:
                field = measurement + "/" + field.replace(vdisk_id, "vdisk_id")
                # create vdisk entry if doesn't already exists
                vdisks.setdefault(vdisk, {})
                # Write the field and value
                vdisks[vdisk][field] = value

            elif measurement == "spinlock" and field.startswith("vdisk_controller"):
                vdisk_id = field.split('/')[0].split("_")[2]
                # We only care about vdisks that we identified in parser_2009
                if not vdisk_id in self.job.vdisk_ids:
                    continue
                vdisk = self.job.vdisk_ids[vdisk_id]
                # replace real vdisk iD with fixed string:
                field = measurement + "/" + field.replace(vdisk_id, "vdisk_id")
                # create vdisk entry if doesn't already exists
                vdisks.setdefault(vdisk, {})
                # Write the field and value
                vdisks[vdisk][field] = value        
            
            elif "rdma" in measurement:
                continue
            
            else:
                # Create measurement if it doesn't exist yet
                others.setdefault(measurement, {})
                # Write the field and value.
                others[measurement][field] = value
        
        # All measurements have been collected from this file, time to convert it to data dicts.
        # NOTE: InfluxDB 3 Core enforces a 500-columns-per-table limit. The
        # historic schema for non-vdisk h-vars measurements (spinlock,
        # stargate, threadpool, mutex, wal, medusa, pithos, aio_executor,
        # spinrwlock) encodes per-instance IDs as field names, which can run
        # to thousands of columns. None of those measurements are queried by
        # any dashboard, so we skip emitting them while keeping the per-vdisk
        # data that the CVM and vDisk dashboards rely on.
        final = []
        
        for vdisk, fields in vdisks.items():
            final.append({
                "measurement": "vdisk",
                "tags": {
                    "file_type": "h-vars.txt",
                    "vdisk": vdisk,
                    "cluster": self.job.cluster_uuid,
                    "job": self.job.id,
                    "cvm": self.cvm_ip
                },
                "time": self.file_time,
                "fields": fields
            })
        
        write_to_influx(final, self.job, 'hvars')
        # Finish parser
        self.finish()
