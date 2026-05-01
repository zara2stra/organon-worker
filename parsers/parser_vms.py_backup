import json
import logging
from tools import write_to_influx
from parsers.parser import GlobalParser, GlobalParseFile


class ParserVM(GlobalParser):
    def __init__(self, job):
        # Init the GlobalParser class using the above variables.
        super().__init__(job)

        # Stop after a single file as successful 
        self.execute(ParseFile, single=True)

        # Parse return data
        self.job.vm_disks = {}
        for vms in self.return_data:
            self.job.vm_disks.update(vms)


        # Finish parser
        self.finish()

class ParseFile(GlobalParseFile):
    def __init__(self, file_name, parser):
        super().__init__(file_name, parser)

    def run(self):
        try:
            data = json.loads(self.data)['data']
        except json.decoder.JSONDecodeError:
            logging.warning(f"JSON decoder failed to parse {self.file_name}")
            return False

        vm_disks = {}
        json_data = []
        
        # Pass this file if it doesn't contain at least 1 entry.
        if not len(data) > 1:
            self.job_failures.append(self.file_name)
            logging.warning(f"File didn't contain any VMs {self.file_name}")
            return False
        
        for vm in data:
            # Check if the VM is not a CVM and has disks attached
            if not isinstance(vm, dict) or vm.get('controllerVm') != False or "vdiskNames" not in vm:
                continue
                
            json_data.append(
                {
                    "measurement": 'vm_ls',
                    "tags": {
                        "vm": vm['vmName'],
                        "cluster": self.job.cluster_uuid,
                        "job": self.job.id
                    },
                    "time": self.file_time,
                    "fields": {}
                })

            # Add stats section to JSON
            json_data[-1]['fields'].update(vm['stats'])

            # Add vdisk list to JSON
            for i in range(len(vm['vdiskNames'])):
                key = f"vdisk_{i}"
                nfs_name = vm['vdiskNames'][i].split("::")[-1]
                json_data[-1]['fields'][key] = nfs_name
                vm_disks[nfs_name] = vm['vmName']

            # Add various other data points:
            data_points = [
                'memoryCapacityInBytes',
                'numVCpus'
                'powerState',
                'hostName',
                'vmId'
            ]

            for i in data_points:
                json_data[-1]['fields'][i] = vm.get(i)

        write_to_influx(json_data, self.job, "metadata")
        
        # Complete the parser
        self.finish()
        return vm_disks