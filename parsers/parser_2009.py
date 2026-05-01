from bs4 import BeautifulSoup
from fastnumbers import fast_float
import logging
from tools import write_to_influx
from itertools import chain
import traceback
from parsers.parser import GlobalParseFile, GlobalParser


class Parser2009(GlobalParser):
    def __init__(self, job):
        # Init the GlobalParser class using the above variables.
        super().__init__(job)

        # Create timestamp:
        try:
            self.job.timerange(self.paths)
        except:
            logging.critical(f"Failed to generate time range:\n{traceback.format_exc()}")
            # Can't do anything without a time range!
            logging.critical("Can't continue without time range, killing working...")
            raise

        # Execute the parser
        self.execute(Parse)

        # Dump all data in once to influx and complete the parser
        if not self.write_data():
            self.finish(status="Failed to write to InfluxDB")
        else:
            self.finish()

    def write_data(self):
        # Note: nfs_slave_containers is not currently writtn to dB!

        # Update current status
        self.job.parser_status[self.name]["status"] = "Uploading to InfluxDB"
        self.job.update({"parser_status": self.job.parser_status})

        # Processing the return queue
        self.hosted_active_live_vdisks = []
        self.nfs_slave_vdisks = []
        self.nfs_slave_containers = []
        for data in self.return_data:
            self.hosted_active_live_vdisks.extend(data.get('hosted_active_live_vdisks',[]))
            self.nfs_slave_vdisks.extend(data.get('nfs_slave_vdisks',[]))
            self.nfs_slave_containers.extend(data.get('nfs_slave_containers',[]))
  
        # Create table of vdisk IDs to names:
        self.job.vdisk_ids = {vdisk['VDisk Id']: vdisk['VDisk Name'] for vdisk in self.hosted_active_live_vdisks if vdisk.get('VDisk Id')}

        # Run through all vdisk data:
        tmp_list = []
        for vdisk in chain(self.nfs_slave_vdisks, self.hosted_active_live_vdisks):
            # Store vdisk_name, vdisk_id and time and remove them from the dict
            time = vdisk['time']
            del vdisk['time']
            vdisk_name = vdisk['VDisk Name']

            # Stop processing if there is no valid name
            if not vdisk_name:
                continue
        
            del vdisk['VDisk Name']
            cvm_ip = vdisk['cvm_ip']
            del vdisk['cvm_ip']

            if 'VDisk Id' in vdisk.keys():
                vdisk_id = vdisk['VDisk Id']
                section = 'hosted_active_live_vdisks'
            else:
                vdisk_id = False
                section = 'nfs_slave_vdisk'

            # Clean up data:
            # NOTE: newer AOS releases emit composite values for some 2009
            # columns, e.g. "Outstanding ops - Read" -> "0, 0KB" (op count
            # then byte size).  Pull the leading numeric out so the field
            # is always a float compatible with InfluxDB 3 column types.
            import re as _re
            for field in list(vdisk.keys()):
                v = vdisk[field]
                if v == "" or v is None:
                    vdisk[field] = 0.0
                    continue
                v = str(v).strip().rstrip("%")
                m = _re.match(r"-?\d+(?:\.\d+)?", v)
                vdisk[field] = fast_float(m.group(0)) if m else 0.0

            # Create tmp_list entry:
            tmp_list.append({
                "measurement": section,
                "tags": {
                    "vdisk": vdisk_name,
                    "vdisk_id": vdisk_id,
                    "file_type": "2009",
                    "cluster": self.job.cluster_uuid,
                    "job": self.job.id,
                    "cvm": cvm_ip
                },
                "time": time,
                "fields": vdisk
            })
            
            # Check if we can match a VM:
            try:
                if hasattr(self.job, 'vm_disks') and vdisk_name.split(" ")[0] in self.job.vm_disks.keys():
                    tmp_list[-1]['tags']['vm'] = f"(VM) {self.job.vm_disks[vdisk_name.split(' ')[0]]}"
                    tmp_list[-1]['tags']['vm-name-orig'] = self.job.vm_disks[vdisk_name.split(' ')[0]]
            except:
                print (vdisk_name, vdisk_id)
                logging.error(f"Failed to split vdisk name: {vdisk_name} {vdisk_id}")

            # Check if we can match a VG and add it's attributed:
            try:
                if hasattr(self.job, 'vg_disks') and vdisk_name.split()[1].strip("()") in self.job.vg_disks.keys():
                    tmp_list[-1]['tags'] = {**tmp_list[-1]['tags'], **self.job.vg_disks[vdisk_name.split()[1].strip("()")]}
            except:
                print (vdisk_name, vdisk_id)
                logging.error(f"Failed to split vdisk name: {vdisk_name} {vdisk_id}")

            # Check if we can match an iSCSI initiator:
            try:
                if hasattr(self.job, 'iscsi_disks') and self.job.iscsi_disks.get(vdisk_name.split()[0]):
                    counter = 0
                    tmp_list[-1]['tags']["initiator"] = ""
                    # Add each IQN seperately to a tag and add all of them to initiator tag.
                    for iqn in self.job.iscsi_disks[vdisk_name.split()[0]]:
                        tmp_list[-1]['tags'][f"initiator_{counter}"] = f"(IQN) {iqn}"
                        tmp_list[-1]['tags']["initiator"] = tmp_list[-1]['tags']["initiator"] + f"(IQN) {iqn}" + ", "
                        counter = counter + 1
            except Exception as e:
                logging.error(f"Failed to split vdisk name: {vdisk_name} {vdisk_id}")

        return write_to_influx(tmp_list, self.job, "2009")
        

class Parse(GlobalParseFile):
    def __init__(self, file_name, parser):
        super().__init__(file_name, parser)

    def run(self):
        # Convert data to a list of tables
        self.data = self.splitby('<table')

        return_data = {}
        for counter in range(len(self.data)):
            content = self.data[counter].replace(u'\xa0', ' ')
            
            # ---> MODIFICATION: Check for both "NFS slave" and "NFS worker"
            if 'NFS slave' in content or 'NFS worker' in content:
                # Update nfs_slave_vdisks
                return_data['nfs_slave_vdisks'] = self.table_parser_double_head(
                    self.data[counter+1], self.file_time, self.cvm_ip
                )
                return_data['nfs_slave_containers'] = self.table_parser_double_head(
                    self.data[counter+2], self.file_time, self.cvm_ip
                )
                
            if 'Hosted active live vdisks' in content:
                return_data['hosted_active_live_vdisks'] = self.table_parser_double_head(
                    self.data[counter+1], 
                    self.file_time, 
                    self.cvm_ip
                )
            # Fix for some AOS releases which have a different name:
            elif 'Hosted Active VDisks' in content:
                return_data['hosted_active_live_vdisks'] = self.table_parser_double_head(
                    self.data[counter+1], 
                    self.file_time, 
                    self.cvm_ip
                )

        self.finish()
        
        return return_data

    def table_parser_double_head(self, html, file_time, cvm_ip):

        soup = BeautifulSoup(html, features="lxml")
        columns = []
        table = soup.find('table')
        
        # Adding a minor safety check in case a table is empty
        if not table: return []
        
        rows = table.find_all('tr')
        if len(rows) < 2: return []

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
                    columns.append(first_row[counter].text + " - " + second_row[col_counter].text)
                else:
                    columns.append(first_row[counter].text)
                col_counter = col_counter + 1

        final_dict = []
        for row in rows[2:]:
            cols = row.find_all('td')
            # This check safely bypasses the new repeated <th> headers in the middle of tables
            if len(cols) == col_counter:
                tmp_dict = {}
                for i in range(col_counter):
                    tmp_dict[columns[i]] = cols[i].text
                    # File time fix
                    tmp_dict['time'] = file_time
                    tmp_dict['cvm_ip'] = self.cvm_ip
                final_dict.append(tmp_dict)

        return final_dict
