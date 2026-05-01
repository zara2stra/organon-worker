from bs4 import BeautifulSoup
import time
import logging
from fastnumbers import fast_float
from tools import write_to_influx
from parsers.parser import GlobalParser, GlobalParseFile


class Parser2009AdmctlQueueStats(GlobalParser):
    def __init__(self, job):
        super().__init__(job)
    
        # Prepare disk table:
        self.job.disk_table = {}
        
        # Start parsing
        self.execute(ParseFile)

        # Finish the job
        self.finish()

class ParseFile(GlobalParseFile):
    def __init__(self, file_name, parser):
        super().__init__(file_name, parser)

    def run(self):
        # Prepare json list
        json_list = []

        data = self.splitby('<h4')
        
        # Parse the first table, which has no title or headers:
        header = self.table_parser_no_header(data[0])
        json_list.append({
            "measurement": "header",
            "tags": {
                "file_type": "2009-admctl-queue-stats",
                "cluster": self.job.cluster_uuid,
                "job": self.job.id,
                "cvm": self.cvm_ip,
            },
            "time": self.file_time,
            "fields": header
        })
                
        for raw in data[1:]:

            # Ignore section if this doesn't contain a table
            if not "table" in raw:
                continue
        
            # Parse the table and correct the title
            title, table = self.table_parser(raw)
            title = title.split('(')[0].strip()

            # Create measurements
            for queue, fields in table.items():
                # Fix blank queue name
                if queue == "":
                    queue = "Blank"
                    
                json_list.append({
                    "measurement": title,
                    "tags": {
                        "file_type": "2009-admctl-queue-stats",
                        "cluster": self.job.cluster_uuid,
                        "job": self.job.id,
                        "queue": queue,
                        "cvm": self.cvm_ip,
                    },
                    "time": self.file_time,
                    "fields": fields
                })

                
        write_to_influx(json_list, self.job, "2009-admctl-queue-stats")        

        self.finish()
        
    def table_parser(self, soup):
        soup = BeautifulSoup(soup, features="lxml")
        data = []

        title = soup.find('h4').text

        table = soup.find('table')

        rows = table.find_all('tr')
        for row in rows:
            cols = row.find_all(['td', 'th'])
            data.append([_.text.strip() for _ in cols])

        final_dict = {}
        for row in range(1, len(data)):
            tmp_dict = {}
            for col in range(1, len(data[0])):
                column_title, column_value = data[0][col], data[row][col]
                tmp_dict[column_title] = fast_float(column_value)

            final_dict[data[row][0]] = tmp_dict

        return title, final_dict

    def table_parser_no_header(self, soup):
        soup = BeautifulSoup(soup, features="lxml")
        data = []
        
        # Skip the title table
        table = soup.find_all('table')
        table = table[1]

        rows = table.find_all('tr')
        for row in rows:
            cols = row.find_all('td')
            data.append([_.text.strip() for _ in cols])
            
        final_dict = {}
        for row in range(0, len(data)):
            final_dict[data[row][0]] = fast_float(data[row][1])

        return final_dict