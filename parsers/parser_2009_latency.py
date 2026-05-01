from bs4 import BeautifulSoup
from fastnumbers import fast_float
from tools import write_to_influx
from parsers.parser import GlobalParser, GlobalParseFile

# Wanted tables: (MM: This should be moved to CouchDB)
tables = {
    "nfs_readsnfs_adapter": "nfs_reads nfs_adapter",
    "nfs_readsadmctl":"nfs_reads admctl",
    "nfs_readsvdisk_controller": "nfs_reads vdisk_controller",
    "nfs_readsoplog_store": "nfs_reads oplog_store",
    "nfs_readsextent_store": "nfs_reads extent_store",

    "nfs_writesnfs_adapter": "nfs_writes nfs_adapter",
    "nfs_writesadmctl": "nfs_writes admctl",
    "nfs_writesvdisk_controller": "nfs_writes vdisk_controller",
    "nfs_writesoplog_store": "nfs_writes oplog_store",
    "nfs_writesextent_store": "nfs_writes extent_store"
}

class Parser2009Latency(GlobalParser):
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
        data = self.splitby('<table')

        # Parse through each table
        final_json = []
        for counter in range(len(data)):
            for key, value in tables.items():
                if not 'name="' + key in data[counter]:
                    continue
                tmp = self.table_parser_double_head(data[counter+1], value, self.cvm_ip, self.file_time)
                final_json = final_json + tmp
                            
        write_to_influx(final_json, self.job, "2009-latency")
        
        self.finish()


    def table_parser_double_head(self, html, table_name, cvm_ip, file_time):

        soup = BeautifulSoup(html, features="lxml")
        columns = []

        table = soup.find('table')
        rows = table.find_all('tr')

        first_row = rows[0].find_all('th')
        second_row = rows[1].find_all('th')

        col_counter = 0
        for counter in range(len(first_row)):
            if "colspan" in first_row[counter].attrs:
                span = int(first_row[counter].attrs["colspan"])
            else:
                span = 1

            for i in range(span):
                if second_row[col_counter].text:
                    columns.append(second_row[col_counter].text + " - " + first_row[counter].text)
                else:
                    columns.append(first_row[counter].text)
                col_counter = col_counter + 1
        
        json_list = []
        for row in rows[2:]:
            cols = row.find_all('td')
            if len(cols) == col_counter:
                tmp_dict = {}
                for i in range(col_counter):
                    tmp_dict[columns[i]] = fast_float(cols[i].text)
                # Extract field name and remove some strange artifact.
                component = tmp_dict.pop('Stage').replace("\xa0", "")

                json_list.append({
                    "measurement": table_name,
                    "tags": {
                        "file_type": "2009-latency",
                        "cluster": self.job.cluster_uuid,
                        "job": self.job.id,
                        "cvm": cvm_ip,
                        "component": component
                    },
                    "time": file_time,
                    "fields": tmp_dict
                })
                
        return json_list