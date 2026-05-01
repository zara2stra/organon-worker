from parsers.parser import GlobalParser, GlobalParseFile
#TODO fix parser
#from tools import write_to_influx

class Parser2009CacheStats(GlobalParser):
    def __init__(self, job):
        # Init the GlobalParser class using the above variables.
        super().__init__(job)

        # Execute the parser
        self.execute(ParseFile, callback=False)

        # Complete the parser
        self.finish()

class ParseFile(GlobalParseFile):
    def __init__(self, file_name, parser):
        super().__init__(file_name, parser)

    def run(self):
        for table in self.splitby('<h2'):
            section = self.find_section(table)
            # Ignore if no section was matched
            if not section:
                continue
                                                
            # Create measurement
            measurement = self.create_measurement(section)
            measurement.add_fields(self.table_parser_combine(table, section))
            measurement.finish()

        # Upload the measuremens to InFluxDB
        #TODO fix parser
        self.write_to_influx()
            