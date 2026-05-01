from bs4 import BeautifulSoup
from fastnumbers import fast_float
from tools import write_to_influx
from parsers.parser import GlobalParser, GlobalParseFile
import logging

class Parser2009VdiskStats(GlobalParser):
    def __init__(self, job):
        super().__init__(job)
        self.execute(ParseFile)
        self.finish()

class ParseFile(GlobalParseFile):
    def __init__(self, file_name, parser):
        super().__init__(file_name, parser)

    def run(self):
        raw_data = self.splitby('<h2>')
        data = []
        ignored_vdisks = []
        target_sections = self.conf.get('sections', ['Ops and Randomness', 'Hot Tier Accesses', 'Read Source', 'VDisk Write Stats'])
        
        for section in raw_data:
            if not section.strip() or not section.startswith('VDisk'):
                continue
            
            try:
                header_line = section.split('</h2>')[0]
                parts = header_line.split(' ')
                vdisk_id = parts[1]
                
                if vdisk_id in ignored_vdisks:
                    continue

                if hasattr(self.job, 'vdisk_ids') and vdisk_id in self.job.vdisk_ids:
                    vdisk_name = self.job.vdisk_ids[vdisk_id]
                else:
                    continue

                item_name = ' '.join(parts[2:]).strip()
                if not any(s in item_name for s in target_sections):
                    continue

                table_content = self.table_parser(section)
                
                # Check for zero traffic to optimize
                if 'Ops and Randomness' in item_name:
                    if table_content.get('IOPS (IO/s)', {}).get('Total', 0) == 0:
                        ignored_vdisks.append(vdisk_id)
                        continue

                if table_content:
                    data.append(self.create_json(vdisk_name, vdisk_id, item_name, self.file_time, self.cvm_ip, table_content))
            except:
                continue

        if data:
            write_to_influx(data, self.job, "2009-vdisk-stats")

    def create_json(self, vdisk, vdisk_id, section, time, cvm_ip, data):
        measurement = section.replace(' ', '_').lower()
        json_dict = {
            "measurement": measurement,
            "tags": {
                "vdisk": str(vdisk),
                "vdisk_id": str(vdisk_id),
                "cluster": self.job.cluster_uuid,
                "job": self.job.id,
                "cvm": cvm_ip
            },
            "time": time,
            "fields": {}
        }

        # Dashboard Mapping (Internal Header -> Grafana Field Name)
        field_map = {
            "Read_IOPS_(IO/s)": "read_iops",
            "Write_IOPS_(IO/s)": "write_iops",
            "Total_IOPS_(IO/s)": "total_iops",
            "Read_IO_Rate_(Bytes/s)": "read_throughput",
            "Write_IO_Rate_(Bytes/s)": "write_throughput",
            "Total_IO_Rate_(Bytes/s)": "total_throughput",
            "Read_Avg_Latency_(Microseconds)": "read_latency",
            "Write_Avg_Latency_(Microseconds)": "write_latency"
        }

        for row_label, cols in data.items():
            for col_label, val in cols.items():
                raw_name = f"{row_label}_{col_label}".replace(' ', '_').replace('.', '')
                clean_name = field_map.get(raw_name, raw_name.lower())
                
                try:
                    # Cast to float to avoid InfluxDB type errors
                    json_dict["fields"][clean_name] = float(val)
                except:
                    continue
                        
        return json_dict

    def table_parser(self, html):
        soup = BeautifulSoup(html, features="lxml")
        table = soup.find('table')
        if not table: return {}
        rows = table.find_all('tr')
        if not rows: return {}
        headers = [th.text.strip() for th in rows[0].find_all(['th', 'td'])]
        
        table_dict = {}
        for row in rows[1:]:
            cells = row.find_all(['td', 'th'])
            if not cells: continue
            row_title = cells[0].text.strip()
            row_values = {}
            for i in range(1, len(headers)):
                if i < len(cells):
                    mod_row, mod_col, mod_val = self.special_modifier(row_title, headers[i], cells[i].text.strip())
                    row_values[mod_col] = mod_val
                    row_title = mod_row 
            table_dict[row_title] = row_values
        return table_dict

    def special_modifier(self, row_title, column_title, column_value):
        clean_val = str(column_value).split(',')[0].split('/')[0].strip().strip('%')
        if clean_val == 'inf%': val = 100.0
        elif clean_val == '-': val = 0.0
        else:
            try: val = float(fast_float(clean_val))
            except: val = 0.0

        multiplier = 1.0
        if 'IOPS' in row_title or 'IO/s' in row_title:
            if 'kIO/s' in row_title: multiplier = 1000.0
            row_title = row_title.split('(')[0].strip() + " (IO/s)"
        elif 'Rate' in row_title or 'B/s' in row_title:
            if 'MB/s' in row_title: multiplier = 1048576.0
            elif 'kB/s' in row_title: multiplier = 1024.0
            row_title = row_title.split('(')[0].strip() + " (Bytes/s)"
            
        return row_title, column_title, val * multiplier
