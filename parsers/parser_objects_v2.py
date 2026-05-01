import logging
import boto3
import urllib3
import os
import json
# from parsers.parser import GlobalParser, GlobalParseFile

client = None

# Supress debug logs from other packages
logging.getLogger('boto3').setLevel(logging.CRITICAL)
logging.getLogger('botocore').setLevel(logging.CRITICAL)
logging.getLogger('s3transfer').setLevel(logging.CRITICAL)
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

class ParserObjectsUpload(GlobalParser):
    def __init__(self, job):
        # Init the GlobalParser class using the above variables.
        super().__init__(job)
    
        # Create variables
        self.file_types = []
        self.files = []

        # Execute the parser
#         self.execute(ParseFile, callback=self.callback, data=False, precall=self.precall)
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
        
    def precall(self):
        return boto3.session.Session().client('s3', **self.conf.get('objects'))
#         return boto3.client('s3', **self.conf.get('objects'))


class ParseFile(GlobalParseFile):
    def __init__(self, file_name, parser):
        super().__init__(file_name, parser)

    def run(self):
        
        if not os.path.isfile(self.file_name):
            return False
        
        key = self.file_name.replace("/mnt/datastore1/", "test")
        
        # Skip actual uploading if in Debug mode
        if not self.job.current_status == "debug":
            client = boto3.session.Session().client('s3', **self.conf.get('objects'))
            client.upload_file(self.file_name, "organon-prod", key )

        # Stop if the file has no metadata
        if len(self.file_name.split("_")) < 3:
            return {
                "filename": key,
                "file_type": "other"
            }
        
        # Find filetype
        tmp = "_".join(self.file_name.split('_')[2:])
        file_type = tmp.split(".")[0]
        
        self.finish()

        return {
            "filename": key,
            "cvm_ip": self.cvm_ip,
            "file_type": file_type,
            "file_time": self.file_time
        }
    
job.current_status = "NotDebug"
_ = ParserObjectsUpload(job)