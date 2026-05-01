import time
from tools import write_to_influx
import traceback
import dateutil
from parsers.parser import GlobalParser, GlobalParseFile


class ParserMPstat(GlobalParser):
    def __init__(self, job):
        super().__init__(job, version=2)
    
        # Execute the parser
        self.execute(ParseFile)
        
        # Complete the parser
        self.finish()


class ParseFile(GlobalParseFile):
    def __init__(self, file_name, parser):
        super().__init__(file_name, parser)

    def run(self):
        data = self.splitby('\n')

        final = []
        timedelta = None
        
        # Parse through each line
        for line in data:
            row = line.split()
            
            # Completely ignore lines with less than 10 columns
            if len(row) < 10:
                continue
            
            # Check if the timedelta has already been established:
            if timedelta == None:
                file_time = dateutil.parser.parse(self.file_time)
                if row[1].lower() == "am" or row[1].lower() == 'pm':
                    table_time = dateutil.parser.parse(f"{file_time.year}-{file_time.month}-{file_time.day} {row[0]} {row[1]}")
                    ampm = True
                else:
                    table_time = dateutil.parser.parse(f"{file_time.year}-{file_time.month}-{file_time.day} {row[0]}")
                    ampm = False

                timedelta = file_time - table_time
            
            # Ignore header lines, but capture headers
            if row[1 + ampm].lower() == "cpu":
                current_header = row
                continue

            # Check if this is a regular or average table
            if row[0].lower() == "average":
                prefix = "average_"
                timestamp = self.file_time
            else:
                prefix = ""
                timestamp = file_time - timedelta
                
            # Create field list:
            fields = {}
            for field in range(len(row[2:])):
                fields[current_header[field + 2]] = row[field+2]
                            
            final.append({
                "measurement": "mpstat",
                "tags": {
                    "file_type": "mpstat",
                    "cpu": row[1+ampm],
                    "cluster": self.job.cluster_uuid,
                    "job": self.job.id,
                    "cvm": self.cvm_ip
                },
                "time": timestamp,
                "fields": fields
            })

        write_to_influx(final, self.job, "cvm")    
        self.finish()