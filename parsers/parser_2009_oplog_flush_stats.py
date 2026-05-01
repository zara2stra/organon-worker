from bs4 import BeautifulSoup
from fastnumbers import fast_float
from tools import write_to_influx
from parsers.parser import GlobalParser, GlobalParseFile


class Parser2009OplogFlushStats(GlobalParser):
    def __init__(self, job):
        super().__init__(job)
    
        # Execute the parser
        self.execute(ParseFile, callback=False)

        # Complete the parser
        self.finish()


class ParseFile(GlobalParseFile):
    def __init__(self, file_name, parser):
        super().__init__(file_name, parser)

    def run(self):
        raw_data = self.splitby('<h2>')

        metadata = {
            'cvm_ip': self.cvm_ip,
            'time': self.file_time,
        }

        data = []
        for section in raw_data:
            # Only parse the data if the section starts with vDisk
            if not section.startswith('VDisk'):
                continue
            
            metadata['vdisk_id'] = section.split('\n')[0].split(' ')[1].removesuffix('</h2>').strip()
            
            # if the vdisk ID is not in the vdisk_ids dictionary, we can safely ignore it.
            if not metadata['vdisk_id'] in self.job.vdisk_ids.keys():
                continue
            
            # Identify the vdisk ID.
            metadata['vdisk'] = self.job.vdisk_ids[metadata['vdisk_id']]

            # Parse the section and add it to the data list
            data = data + self.tables_parser('<h2>'+section, metadata)

        # Write data to influx and compete
        write_to_influx(data, self.job, "2009-oplog-flush-stats")

        # Finish with file
        self.finish()

    def create_json (self, section, data, metadata):
            json_dict = {
                "measurement": section,
                "tags": {
                    "vdisk": metadata['vdisk'],
                    "vdisk_id": metadata['vdisk_id'],
                    "file_type": "2009-vdisk-stats",
                    "cluster": self.job.cluster_uuid,
                    "job": self.job.id,
                    "cvm": metadata['cvm_ip']
                },
                "time": metadata['time'],
                "fields": {}
            }

            # Check if we can match a VM:
            vdisk = metadata['vdisk']
            if hasattr(self.job, 'vm_disks') and vdisk.split(" ")[0] in self.job.vm_disks.keys():
                json_dict['tags']['vm'] = self.job.vm_disks[vdisk.split(" ")[0]]
                
            for row in data.keys():
                for col in data[row].keys():
                    if data[row][col]:
                        json_dict["fields"][f'{row}_{col}'] = data[row][col]
                    else:
                        json_dict["fields"][f'{row}_{col}'] = 0.0

            return json_dict

    def tables_parser(self, soup, metadata):
        soup = BeautifulSoup(soup, features="lxml")
        final_data = []
        tables = soup.find_all('table')
        for table in tables:
            data = []

            rows = table.find_all('tr')
            for row in rows:
                cols = row.find_all(['td', 'th'])
                data.append([_.text.strip() for _ in cols])

            name = data[0][0]
            table_dict = {}
            for row in range(1, len(data)):
                tmp_dict = {}
                for col in range(1, len(data[0])):
                    row_title = data[row][0]
                    column_title = data[0][col]
                    # Strip the Episode ID from the column name
                    if column_title.startswith("Episode") and not column_title.endswith('(%)'):
                        column_title = column_title.split()[0] + " <ID>"
                    elif column_title.startswith("Episode") and column_title.endswith('(%)'):
                        column_title = column_title.split()[0] + " <ID> (%)"
                    # Ignore any data that cannot be converted to a float:
                    column_value = fast_float(data[row][col], None)
                    if not column_value == None:
                        tmp_dict[column_title] = column_value
                table_dict[row_title] = tmp_dict

            final_data.append(self.create_json(name, table_dict, metadata))

        return final_data