import threading
import os
from queue import Queue
from parser import GlobalParser
import logging 
import time

queue = Queue()
return_queue = Queue()
lock = threading.Lock()

class GlobalQueueParser(GlobalParser):
    def __init__(self, job, version=1):
        super().__init__(job, version)
        
    def execute(self, parser, callback = False, data=True, single=False, precall = False):
        self.workers = []
        self.send_data = data
        self.single = single
        self.precall = precall

        last_update = time.time()
        self.update_status()
        
        for path in self.paths:
            queue.put([parser, path])

        while not queue.empty():
            for i in self.workers:
                if not i.is_alive():
                    logging.error("Lost a worker thread")
                    self.workers.remove(i)
                
            # Create workers (this should be a config parameter)
            for i in range(8):
                worker = threading.Thread(target=self._executor)
                worker.start()
                self.workers.append(worker)
                
            time.sleep(1)
            
            if last_update + self.conf.progress_update_frequency < time.time():
                self.update_status()
                last_update = time.time()
            
        # Handle callback, this should be removed!
        if callback and not return_queue.empty():
            while return_queue.qsize() > 0:
                callback(return_queue.get())
                
            
            
    def _executor(self):
        # Check if there is a pre-call
        if self.precall:
            precalldata = self.precall()
        else:
            precalldata = False
        
        while not queue.empty():
            task = queue.get()
            # Don't do anything if no task was fetched
            if not task:
                continue
                print ("No task found!")
            # Execute parser
            handle = task[0](task[1], self, precalldata)
#             start = time.time()
            return_data = handle.run()
#             print (f"Single time: {time.time() - start}")
            with lock:
                self.job_success_counter = self.job_success_counter + 1
                if return_data:
                    return_queue.put(return_data)
                queue.task_done()
