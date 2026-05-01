import logging
import boto3
from botocore.config import Config
import urllib3
import os
import json
import gzip
from parsers.parser import GlobalParser, GlobalParseFile

client = None

# Supress debug logs from other packages
logging.getLogger('boto3').setLevel(logging.CRITICAL)
logging.getLogger('botocore').setLevel(logging.CRITICAL)
logging.getLogger('s3transfer').setLevel(logging.CRITICAL)
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

# Disable automatic checksums added in boto3 1.36+ which cause
# "Invalid streaming signature v4 headers" on S3-compatible stores
s3_config = Config(
    signature_version='s3v4',
    s3={'payload_signing_enabled': False},
    request_checksum_calculation='when_required',
    response_checksum_validation='when_required',
)

class ParserObjectsUpload(GlobalParser):
    def __init__(self, job):
        # Init the GlobalParser class using the above variables.
        super().__init__(job)
    
        # Create variables
        self.file_types = []
        self.files = []

        self.client = boto3.client('s3', config=s3_config, **self.conf.get('objects'))

        # Execute the parser
        self.execute(ParseFile, callback=self.callback, data=False)

        # Update database
        self.job.update({'objects_filetypes': self.file_types})
        self.conf.couch.add_attachment(job.id, "objects.json", json.dumps(self.files, indent=4))

        # Complete the parser
        self.finish()

    def callback(self, result):
        if result:
            self.files.append(result)
            if not result["file_type"] in self.file_types:
                self.file_types.append(result["file_type"])    
        

class ParseFile(GlobalParseFile):
    def __init__(self, file_name, parser):
        super().__init__(file_name, parser)

    def run(self):
        if not isinstance(self.file_name, str) or not os.path.isfile(self.file_name):
            return False
        
        key = self.file_name.replace("/mnt/datastore1/", "")
        
        # Connect to S3 and upload
        self.parser.client.upload_file(self.file_name, "organon-prod", key)

        # Stop if the file has no metadata
        if len(self.file_name.split("_")) < 3:
            return {
                "filename": key,
                "file_type": "other"
            }
        
        # Find filetype
        tmp = "_".join(self.file_name.split('_')[2:])
        file_type = tmp.split(".")[0]

        # For MPSTAT, check if the CVM IP is part of the file name. 
        # If not, its a host mpstat
        if "mpstat" in self.file_name and not self.cvm_ip in self.file_name:
            file_type = file_type + "_host"

        return {
            "filename": key,
            "cvm_ip": self.cvm_ip,
            "file_type": file_type,
            "file_time": self.file_time
        }
