import glob
import logging
import time
import concurrent.futures
from tools import ParserConfig, write_to_influx
import traceback
import pandas
import io
import html
import math
from fastnumbers import fast_float
from queue import Queue
import os
import boto3
from botocore.config import Config
import gzip

return_queue = Queue()

class GlobalParser:
    def __init__(self, job, version=1):
        # Set starting variables
        self.start = time.time()
        self.name =  self.__class__.__name__
        self.version = version
        self.job = job
        self.job_success_counter = 0
        self.job_failures = []
        self.job_total = 0
        self.conf = ParserConfig(self.name)
        self.logger = logging.getLogger(self.name)
                                    
        # Clear the queue to prevent items from previous parsers to appear
        return_queue.queue.clear()

        if not self.conf:
            self.logger.critical(f"{self.name} no configuration present in database!")
            raise

        if self.conf.get('file_patterns'):
            self.find_files()
        else:
            self.logger.debug(f"{self.name}: No pattern defined to find files")
            self.paths = []

    @staticmethod
    def _path_or_filename(path):
        """Return on-disk path or the object's filename, whichever applies."""
        if isinstance(path, dict):
            return path.get("filename", "")
        return path

    def find_files(self):
        # Check if files are available in objects:
        if self.job.objects:
            self.paths = [ obj for obj in self.job.objects if obj.get("file_type") == self.conf.get("file_type")]
        else:
            if self.conf.get("file_type") == "*":
                self.glob_path = f'/*/collect/*'
            else:
                self.glob_path = f'/*/collect/*_{self.conf.get("file_type")}.*'
        
            # Find all files in the provided path
            glob_path = self.job.data_location.rstrip('/') + self.glob_path
            self.logger.debug(f"{self.name}: searching for files using: {glob_path}")
            self.paths = glob.glob(glob_path)

        if len(self.paths) < 1:
            self.logger.error(f"{self.name}: no files found")
            return

        self.job_total = len(self.paths)
        self.logger.info(f"{self.name}: found {len(self.paths)} files.")

    def _executer(self, parser, path, callback):
        # Init the file parser
        try:
            handle = parser(path, self)
            # Execute the file parser and return any data generated
            return handle.run()
        except Exception as e:
            self.logger.error(f"{self.name}: exception encountered while processing file {path}\n{traceback.format_exc()}")
            raise


    def execute(self, parser, callback = False, data=True, single=False):
        self.send_data = data
        self.single = single
        tasks = []
        file_name_tracker = {}

        # No threading while debugging or in single mode:
        if self.job.threading and not single:
            # Decide which concurrent futures executor to use: 
            if self.conf.concurrency == "mt":
                concurrency_type = concurrent.futures.ThreadPoolExecutor
            elif self.conf.concurrency == "mp":
                concurrency_type = concurrent.futures.ProcessPoolExecutor

            with concurrency_type(max_workers=self.conf.max_workers) as executor:
                # Add jobs to queue, for some reason this is very slow!
                # Proper solution would probably be to create a new queue :) 
                last_update = time.time()
                counter = 0
                for path in self.paths:
                    if last_update + self.conf.progress_update_frequency < time.time():
                        self.logger.debug(f"{self.name}: {counter} out of {self.job_total} tasks submitted")
                        last_update = time.time()

                    tasks.append(executor.submit(self._executer, parser, path, self))
                    file_name_tracker[tasks[-1]] = path
                    
                    counter = counter + 1
                    
                last_update = time.time()
                self.job_total
                # Initial log entry
                self.update_status()
                while tasks:
                    # Update progress every x seconds
                    if last_update + self.conf.progress_update_frequency < time.time():
                        self.update_status()
                        last_update = time.time()
                    # Sleep to preserve CPU
                    time.sleep(1)
                    # Find any completed tasks:
                    for task in (task for task in tasks if task.done()):
                        # Remove the completed task from the list
                        try:
                            tmp = task.result()
                            if tmp and callback:
                                callback(tmp)
                            elif tmp:
                                return_queue.put(tmp)
                            self.job_success_counter = self.job_success_counter + 1
                        except Exception:
                            tb = traceback.format_exc()
                            self.job_failures.append({
                                'file': file_name_tracker[task],
                                'traceback': tb
                            })
                            self.logger.error(f"{self.name}: exception encountered while processing file {file_name_tracker[task]}\n{tb}")

                        tasks.remove(task)
                # Final log update
                self.update_status()
        else:
            for path in self.paths:
                tmp = self._executer(parser, path, self)
                if tmp and callback:
                    callback(tmp)
                    self.job_success_counter = self.job_success_counter + 1
                elif tmp:
                    return_queue.put(tmp)
                    self.job_success_counter = self.job_success_counter + 1
                    # Stop processing after a single success
                    if single:
                        break
                # Don't count False result as a successful job
                elif tmp == False:
                    continue
                self.job_success_counter = self.job_success_counter + 1

    def update_status(self, status="Parsing", log=True):
        if log:
            counter = self.job_success_counter + len(self.job_failures)
            self.logger.debug(f"{self.name}: {counter} out of {self.job_total} files done")

        self.job.parser_status[self.name] = {
            "success_counter": self.job_success_counter,
            "failed_counter": len(self.job_failures),
            "total_files": self.job_total,
            "status": status
        }

        self.job.update({"parser_status": self.job.parser_status})

    def finish(self, status="Done"):
        self.update_status(status=status, log=False)

        total_time = time.time() - self.start
        if self.job_total > 0:
            average_time = round(total_time / self.job_total, 3)
        else:
            average_time = "N/A"

        self.logger.info(
            f'{self.name}: finished {self.job_total} files '
            f'with {len(self.job_failures)} failures '
            f'in {round(total_time)} seconds ({average_time} seconds per file)'
            )
        
        if self.job_failures:
            self.logger.critical(
                f'{self.name}: FIRST FAILURE: file={self.job_failures[0]["file"]}\n'
                f'{self.job_failures[0]["traceback"]}'
            )
    
    @property
    def return_data(self):
        tmp = []
        while return_queue.qsize() > 0:
            data = return_queue.get()                    
            tmp.append(data)

        return tmp

class GlobalParseFile():
    def __init__(self, file_name, parser):
        self.single_start_time = time.time()
        self.file_name = file_name
        self.parser = parser
        self.job = parser.job
        self.measurements = []
        self.logger = parser.logger
        self.conf = parser.conf

        # Read the data    
        if not self.parser.send_data:
            self.data = None
        # A string signifies an actual file name
        elif isinstance(self.file_name, str):
            self._read_file()
        # A dict signifies an object
        elif isinstance(self.file_name, dict):
            self._read_object()
        else:
            logging.critical("File was neither a string nor object")
          
    def _read_object(self):
        s3_config = Config(
            signature_version='s3v4',
            s3={'payload_signing_enabled': False},
            request_checksum_calculation='when_required',
            response_checksum_validation='when_required',
        )
        client = boto3.client('s3', config=s3_config, **self.conf.objects_server)
        obj = client.get_object(Bucket="organon-prod", Key=self.file_name.get('filename'))

        self.data = obj.get('Body').read()
        if self.file_name.get('filename').endswith(".gz"):
            self.data = gzip.decompress(self.data)

        self.data = self.data.decode('utf-8')        

    def _read_file(self):
        if self.file_name.endswith(".gz"):
            with gzip.open(self.file_name, "r") as file:
                self.data = file.read()
                self.data = self.data.decode("utf-8")
        else:
            with open(self.file_name, "r") as file:
                self.data = file.read()

        if '<html>' in self.data:
            self.data = html.unescape(self.data)
            
    @property
    def cvm_ip(self):  
        # If file_name is a dict, it's an Object type
        if isinstance(self.file_name, dict):
            return self.file_name.get("cvm_ip")

        # First attempt to use the SVM ID in the directory using job.node_list, created by ParserZeus  
        # This fixes esxtop and zeus-config not having the CVM IP in the file name
        try:
            svm = self.file_name.split("/")[-3].lstrip("svm-")
            ip = self.job.node_list.get(int(svm))
        except:
            ip = False
            
        # If that fails, use the IP in the file name
        if not ip:
            try:
                file_name = self.file_name.split('_')[-2]
            except:
                file_name = None
            return file_name
        else:
            return ip

    @property
    def file_time(self):
        # If it's a dict:
        if isinstance(self.file_name, dict):
            return self.file_name.get("file_time")

        try:
            file_time = self.file_name.split('_')[0].split('/')[-1]
        except:
            file_time = None
        return file_time

    def splitby(self, split_string):
        tmp = self.data.split(split_string)
        # Don't add newlines back
        if not split_string == "\n":
            tmp = [split_string + _ for _ in tmp]
        return tmp

    def table_parser_combine(self, html, name):
        section = self.parser.conf.section(name)

        try:
            # Convert the html to dataframe
            table = pandas.read_html(io.StringIO(html), header=section['header'], index_col=section['index_col'])
        except Exception as e:
            # Catch ValueError for "No tables found" or other issues like missing html5lib
            return {}
        df = table[0]

        # Convert the dataframe to a dictionary
        new = df.to_dict(orient=section['orient'])
        final_dict = {}
        for index_key, index_value in new.items():
            # Join the index key if it's a tuple
            if isinstance(index_key, tuple):
                index_key = " - ".join(index_key)
            
            # Iterate over each column and combine its key with the index key
            for col_key, col_value in index_value.items():
                # Stop if cell is empty
                if isinstance(col_value, float) and math.isnan(col_value):
                    continue
                # Debugging
                # Combine the column index if it's a tuple
                if isinstance(col_key, tuple):
                    col_key = ' - '.join(col_key)
                # Unless index_key in unnamed or zero, combine it with col_key
                if not "Unnamed:" in index_key and col_key != 0:
                    col_key = f"{index_key} - {col_key}"
                elif col_key == 0:
                    col_key = index_key
                # Remove any required strings from col_key
                for string in section['remove_strings']:
                    col_key = col_key.replace(string, '')
                # Remove col number from header if it's present
                if "." in col_key and col_key.split('.')[-1].isnumeric():
                    col_key = ".".join(col_key.split(".")[:-1])
                # Write the combined index and value to final_dict
                final_dict[col_key] = self.clean_value(col_value)

        return final_dict
    
    def clean_value(self, value):
        # If the value is already a float or int, return it without modification
        if isinstance(value, float):
            return value
        elif isinstance(value, int):
            return fast_float(value)
        
        # If the value is a percentage, extract the number.
        if "%" in value:
            return fast_float(value.replace("%", ""))

    def create_measurement(self, name):
        section = self.parser.conf.get('sections').get(name)
        if section.get('name'):
            name = section.get('name')
        
        return Measurement(name, self)

    def finish(self, return_data = False):
        # report single time if enabled or if debugging
        if not self.job.threading or self.conf.log_single_time:
            self.logger.debug(f"{self.parser.name}: single time: {time.time() - self.single_start_time}")

    def find_section(self, table):
        for i in self.parser.conf.get('sections').keys():
            if i in table:
                return i
    
        return False

    def write_to_influx(self):
        write_to_influx(self.measurements, self.job, self.parser.conf.get('database'))


class Measurement:
    def __init__(self, name, parsefile):   
        self.parsefile = parsefile     
        self.raw = {
            "measurement": name,
            "tags": {
                "cluster": parsefile.job.cluster_uuid,
                "job": parsefile.job.id,
                "cvm": parsefile.cvm_ip,
            },
            "time": parsefile.file_time,
            "fields": {}
        }
    
    def add_tags(self, tags):
        self.raw['tags'].update(tags)
    
    def add_fields(self, fields):
        self.raw['fields'].update(fields)

    def finish(self):
        self.parsefile.measurements.append(self.raw)