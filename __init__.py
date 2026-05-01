# This is only used when running in Jupyter
import os

if os.getcwd().startswith("/notebooks"):
    print ("Starting from Jupyter notebook!")
    os.chdir("/notebooks/backend")

from .worker import *