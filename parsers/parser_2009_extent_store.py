from bs4 import BeautifulSoup
from fastnumbers import fast_float
from tools import write_to_influx
from parsers.parser import GlobalParser, GlobalParseFile

class Parser2009ExtentStore(GlobalParser):
    def __init__(self, job):
        super().__init__(job)
        self.nfs_slave_containers = []
        self.extent_store = []

        self.execute(ParseFile, callback=self.callback)
        self.write_data()
        self.finish()

    def callback(self, data):
        self.nfs_slave_containers.extend(data["nfs_slave_containers"])
        self.extent_store.extend(data["extent_store"])

    def process_normalized_fields(self, data_dict):
        normalized_dict = {}
        for field, val in data_dict.items():
            # Keep metadata as is
            if field in ['Disk Id', 'Container', 'time', 'cvm_ip']:
                normalized_dict[field] = val
                continue

            # Force parse
            raw_str = str(val).split(',')[0].split('/')[0].strip().strip('%')
            try:
                numeric_val = fast_float(raw_str)
                multiplier = 1.0
                base_field = field.split('_value_')[0]
                clean_base = base_field.split('(')[0].strip()

                if 'Rate' in base_field or 'B/s' in base_field:
                    if 'MB/s' in base_field: multiplier = 1048576.0
                    elif 'kB/s' in base_field: multiplier = 1024.0
                    new_field = field.replace(base_field, f"{clean_base} (Bytes/s)")
                elif 'Latency' in base_field:
                    if 'ms' in base_field: multiplier = 1000.0
                    new_field = field.replace(base_field, f"{clean_base} (Microseconds)")
                else:
                    new_field = f"{field}_val"

                normalized_dict[new_field] = float(numeric_val) * multiplier
            except:
                continue
        return normalized_dict

    def write_data(self):
        tmp_list = []
        for disk in self.extent_store:
            clean = self.process_normalized_fields(disk)
            tags = {
                "disk_id": str(clean.pop("Disk Id", "unknown")),
                "cvm": clean.pop('cvm_ip', "unknown"),
                "cluster": self.job.cluster_uuid,
                "job": self.job.id,
                "file_type": "2009_extent_store_hack"
            }
            time = clean.pop('time')
            tmp_list.append({"measurement": "extent_store", "tags": tags, "time": time, "fields": clean})
            
        for container in self.nfs_slave_containers:
            clean = self.process_normalized_fields(container)
            tags = {
                "container": str(clean.pop("Container", "unknown")),
                "cvm": clean.pop('cvm_ip', "unknown"),
                "cluster": self.job.cluster_uuid,
                "job": self.job.id,
                "file_type": "2009_extent_store_hack"
            }
            time = clean.pop('time')
            tmp_list.append({"measurement": "nfs_slave_containers", "tags": tags, "time": time, "fields": clean})
            
        return write_to_influx(tmp_list, self.job, "2009")

class ParseFile(GlobalParseFile):
    def run(self):
        data = self.splitby('<table')
        res = {"nfs_slave_containers": [], "extent_store": []}
        for i in range(len(data)):
            if 'size="+2">NFS' in data[i]:
                res["nfs_slave_containers"] = self.table_parser_double_head(data[i+2])
            if 'size="+2">Extent' in data[i]:
                res["extent_store"] = self.table_parser_double_head(data[i+1])
        self.finish()
        return res

    def table_parser_double_head(self, html):
        soup = BeautifulSoup(html, features="lxml")
        table = soup.find('table')
        if not table: return []
        rows = table.find_all('tr')
        if len(rows) < 2: return []

        h1 = rows[0].find_all('th')
        h2 = list(rows[1].find_all('th'))
        
        cols, col_count = [], 0
        for th in h1:
            rs = int(th.attrs.get("rowspan", 1))
            cs = int(th.attrs.get("colspan", 1))
            if rs == 2:
                h2.insert(col_count, "")
            for _ in range(cs):
                sub = h2[col_count].text.strip() if not isinstance(h2[col_count], str) else ""
                name = th.text.strip()
                cols.append(f"{name} - {sub}" if sub else name)
                col_count += 1

        results = []
        for row in rows[2:]:
            tds = row.find_all('td')
            if len(tds) == col_count:
                d = {}
                for i in range(col_count):
                    val = tds[i].text.strip()
                    # Custom split for "value1 / value2" headers
                    if '/' in val and any(c.isdigit() for c in val) and i != 0:
                        parts = val.split('/')
                        for idx, p in enumerate(parts):
                            d[f"{cols[i]}_value_{idx}"] = p.strip()
                    else:
                        d[cols[i]] = val
                d['time'] = self.file_time
                d['cvm_ip'] = self.cvm_ip
                results.append(d)
        return results
