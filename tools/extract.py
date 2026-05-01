import subprocess
import concurrent.futures
import time
import tarfile
import zipfile
import os
import logging
import pathlib
import traceback
import signal
import sys
from tools import WorkerConfig

# Python 3 Fix: Tuples must have a trailing comma if they contain only one element.
# Without the comma, ("zip") is treated as a string, making .endswith() check individual characters.
tar_files = ("tgz", "tar", "tar.gz")
zip_files = ("zip",) 

config = WorkerConfig()

# Set an overall timer of 30 minutes.
timeout = 60 * 30

def raise_timeout(signum, frame):
    logging.critical(f"Timeout of {timeout / 60} minutes exceeded!")
    # In Python 3, it's better to raise a system exit or a specific exception
    # that the main thread can catch.
    raise TimeoutError("Extraction timeout expired")


class File():
    def __init__(self, path, extract_path=False, first_file=False):
        self.first_file = first_file
        self.path = path
        # Use pathlib for more robust cross-platform path handling
        p = pathlib.Path(path)
        self.name = p.name

        # Check extensions against our tuples
        if path.lower().endswith(tar_files):
            self.type = "tar"
        elif path.lower().endswith(zip_files):
            self.type = "zip"
        else:
            self.type = False

        if not extract_path:
            self.extract_path = str(p.parent)
        else:
            self.extract_path = extract_path.rstrip('/')

def extract(file):
    new_files_list = []
    # Open the compressed file
    if file.type == "tar":
        logging.info(f"extracting: {file.name} to: {file.extract_path}")
        try:
            with tarfile.open(file.path) as tar:
                # filter='data' is a Python 3.12+ security feature for tar extraction
                # We use a standard extractall here for compatibility
                tar.extractall(path=file.extract_path)
                new_files_list = tar.getnames()
        except FileNotFoundError:
            logging.critical(f"File not found: {file.name}")
            return []
        except Exception as e:
            logging.error(f"Error extracting tar {file.name}: {e}")
            return []

    elif file.type == "zip":
        logging.info(f"extracting: {file.name} to: {file.extract_path}")
        try:
            with zipfile.ZipFile(file.path) as zip_ref:
                zip_ref.extractall(path=file.extract_path)
                new_files_list = zip_ref.namelist()
        except FileNotFoundError:
            logging.critical(f"File not found: {file.name}")
            return []
        except Exception as e:
            logging.error(f"Error extracting zip {file.name}: {e}")
            return []

    else:
        logging.error(f"unknown file type: {file.path}")
        return []

    # Cleanup: Remove the archive after extraction unless it's the original source
    if not file.first_file:
        try:
            os.remove(file.path)
        except Exception:
            logging.error(f"failed to delete {file.path}")

    # Transform list of strings into list of File objects for recursive extraction
    result_objects = []
    for f in new_files_list:
        # Construct full path and check if it's another archive
        full_path = os.path.join(file.extract_path, f)
        new_obj = File(full_path, extract_path=file.extract_path)
        if new_obj.type:
            result_objects.append(new_obj)

    return result_objects

def run(job):
    start_time = time.time()
    destination_dir = os.path.join(config.datastore, job.uuid)
    source_file = File(job.source_location, extract_path=destination_dir, first_file=True)
    
    pathlib.Path(destination_dir).mkdir(parents=True, exist_ok=True)

    # Configure timeout signal
    # Note: SIGALRM is only available on Unix-based systems
    if sys.platform != "win32":
        signal.signal(signal.SIGALRM, raise_timeout)
        signal.alarm(timeout)
    
    tasks = []
    # Using ProcessPoolExecutor for CPU-bound extraction
    with concurrent.futures.ProcessPoolExecutor() as executor:
        tasks.append(executor.submit(extract, source_file))

        while tasks:
            # Check for completed tasks
            done, not_done = concurrent.futures.wait(tasks, timeout=1, return_when=concurrent.futures.FIRST_COMPLETED)
            
            for task in done:
                tasks.remove(task)
                try:
                    new_found_archives = task.result()
                    for arch in new_found_archives:
                        tasks.append(executor.submit(extract, arch))
                except TimeoutError:
                    logging.error("Job timed out during extraction.")
                    executor.shutdown(wait=False, cancel_futures=True)
                    return
                except Exception:
                    logging.error(f"Extraction task failed:\n{traceback.format_exc()}")

    # Disable the alarm
    if sys.platform != "win32":
        signal.alarm(0)

    logging.info(f"Extraction complete. Total time: {time.time() - start_time:.2f} seconds")
    job.data_location = destination_dir
