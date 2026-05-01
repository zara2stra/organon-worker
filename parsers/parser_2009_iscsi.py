from bs4 import BeautifulSoup
from parsers.parser import GlobalParser, GlobalParseFile


class Parser2009iSCSI(GlobalParser):
    def __init__(self, job):
        # Init the GlobalParser class using the above variables.
        super().__init__(job, version=2)
    
        # Create temporary storage
        self.vdisk_initiators = {}

        # Run parser
        self.execute(ParseFile, callback=self.job_callback)
        
        # Create job.iscsi_disks
        self.job.iscsi_disks = self.vdisk_initiators

        # Complete parser
        self.finish()

    def job_callback(self, result):
        for vdisk in result.keys():
            self.vdisk_initiators[vdisk] = list(set(self.vdisk_initiators.get(vdisk, []) + result[vdisk]))


class ParseFile(GlobalParseFile):
    def __init__(self, file_name, parser):
        super().__init__(file_name, parser)

    def run(self):
        data = self.splitby('<table')
        
        active_sessions = []
        sessions = []
        for counter in range(len(data)):
            if 'iSCSI Logical Units from Active Sessions' in data[counter]:
                active_sessions = self.table_parser(data[counter+1])
                
            elif 'iSCSI Sessions' in data[counter]:
                sessions = self.table_parser(data[counter+1])
                
        vdisk_to_initiator_table = {}
        # Go through all active sessions
        for session in sessions:
            # If the initiator is 192.168.5.1, ignore it
            if session.get('Initiator IP') == '192.168.5.1':
                continue
            # Note the Initiator for later use
            initiator = session.get('Initiator Name')

            if "iqn.2010-06.com.nutanix" in initiator or "iqn.2015-12.com.nutanix:frodo" in initiator:
                continue
            # Check all active session for our target
            for active in active_sessions:
                if active.get('Target') == session.get('Target', "NeverMatch"):
                    vdisk = active.get('VDisk')
                    # Create or append entry in vdisk_to_initiator_table
                    vdisk_to_initiator_table[vdisk] = list(set(vdisk_to_initiator_table.get(vdisk, [])) | set([initiator]))

        self.finish()
        
        return vdisk_to_initiator_table

    def table_parser(self, soup):
        soup = BeautifulSoup(soup, features="lxml")
        data = []
        table = soup.find('table')

        rows = table.find_all('tr')
        for row in rows:
            cols = row.find_all(['td', 'th'])
            data.append([_.text.strip() for _ in cols])

        final_list = []
        for row in range(1, len(data)):
            tmp_dict = {}
            for col in range(0, len(data[0])):
                column_title, column_value = data[0][col], data[row][col]
                tmp_dict[column_title] = column_value

            final_list.append(tmp_dict)
        return final_list