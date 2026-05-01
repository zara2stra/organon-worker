import logging
import json
import traceback
from parsers.parser import GlobalParser, GlobalParseFile

class ParserZeus(GlobalParser):
    def __init__(self, job):
        # Init the GlobalParser class using the above variables.
        super().__init__(job, version=2)
        
        # Set defaults to be overwritten by parser later on. 
        job.cluster_uuid = False
        job.cluster_name = "Unknown"
        job.cluster_id = False        
        
        # Start parser, but stop after a single file as successful 
        self.execute(ParseFile, single=True)
        self.finish()


class ParseFile(GlobalParseFile):
    def __init__(self, file_name, parser):
        super().__init__(file_name, parser)

    def run(self):        
        self._raw = self.splitby('\n')

        try:
            result, _ = self._box(0, len(self._raw)-1)
        except:
            logging.error(f"Failed to parse Zeus config file: {self.file_name}\n{traceback.format_exc()}")
            return False

        # Attempt to apply the data
        try:
            self.job.cluster_uuid = result['cluster_uuid']
            self.job.cluster_name = result['cluster_name']
            self.job.cluster_id = result['cluster_id']
        except:
            logging.error(f"Could not find required keys in Zeus file: {self.file_name}")
            self.job_failures.append(self.file_name)
            return False

        # Ensure that there is a node list, create a blank one if there isn't and ensure it's a list
        if not result.get('node_list'):
            result['node_list'] = []
        elif not isinstance(result['node_list'], list):
            result['node_list'] = [result['node_list']]

        # Create a node list in the job
        self.job.node_list = {}

        for node in result['node_list']:
            self.job.node_list[node.get('service_vm_id', "No ID")] = node.get('service_vm_external_ip', "No IP")
            
        # Update the job in CouchDB:
        self.job.update({
            "cluster_uuid": self.job.cluster_uuid,
            "cluster_name": self.job.cluster_name,
            "cluster_id": self.job.cluster_id,
            "node_list": self.job.node_list
        })

        # Add Attachment to job doc and wrap up
        self.conf.couch.add_attachment(self.job.id, "zeus.json", json.dumps(result, indent=4))
        self.job_success_counter = 1
        self.job_total = 1

        # Finish the parser
        self.finish()
                
        return True
        
    def _box(self, start, end = 0):
        indent = len(self._raw[start]) - len(self._raw[start].lstrip())
        start = start + 1

        # Find end of box
        counter = start
        while end < 1:
            if self._raw[counter].startswith(" " * indent + "}"):
                end = counter - 1
                break
            counter = counter + 1

        result = {}
        line = start
        while line <= end:
            item = self._raw[line].split(":")
            if len(item) > 1:
                tmp = item[1].strip().strip('"')
                if tmp.isdecimal() and item[0] != "cluster_id":
                    result[item[0].strip()] = int(tmp)
                elif tmp == "true":
                    result[item[0].strip()] = True
                elif tmp == "false":
                    result[item[0].strip()] = False
                else:
                    result[item[0].strip()] = tmp
            elif "{" in self._raw[line]:
                name = self._raw[line].replace("{", "").strip()

                tmp, line = self._box(line)
                # Check if this needs to be become a list
                if isinstance(result.get(name), list):
                    result[name].append(tmp)
                elif result.get(name):
                    result[name] = [result[name], tmp]
                else:
                    result[name] = tmp
            line = line + 1
            
        return result, end
