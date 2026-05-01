import json
import logging
from parsers.parser import GlobalParser, GlobalParseFile


class ParserVG_v2(GlobalParser):
    def __init__(self, job):
        # Init the GlobalParser class using the above variables.
        super().__init__(job)
    
        # Execute the parser
        self.execute(ParseFile)

        # Create list
        self.job.vg_disks = {}
        for vgs in self.return_data:
            self.job.vg_disks.update(vgs)
        
        # Write to DB and complete the parser
        self.conf.couch.add_attachment(self.job.id, "acli_vg.get.json", json.dumps(self.job.vg_disks, indent=4))
        self.finish()

class ParseFile(GlobalParseFile):
    def __init__(self, file_name, parser):
        super().__init__(file_name, parser)

    def run(self):
        try:
            data = json.loads(self.data)['data']
        except json.decoder.JSONDecodeError:
            logging.warning(f"JSON decoder failed to parse {self.file_name}")
            return({})

        if len(data) == 0:
            logging.warning(f"No volume group data found in {self.file_name}")
            return({})
        
        # Parse through the list
        vg_disks = {}
        for vg in data.values():
            for vdisk in vg.get('disk_list', []):
                vg_disks[vdisk.get("vmdisk_uuid", "")] = {
                    "vg_name": f"(VG) {vg.get('name')}",
                    "vg_name_orig": vg.get("name"),
                    "vg_annotation": vg.get("annotation"),
                    "vg_uuid": vg.get("009c813f-08c2-4d33-a4d6-ce5c06e0d877")
                    }

        self.finish()
        return vg_disks