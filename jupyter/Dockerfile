FROM python:3.9.1
ADD requirements-jupyter.txt /
ADD requirements-backend.txt /

RUN pip install -r /requirements-jupyter.txt
RUN pip install -r /requirements-backend.txt

ENV JUPYTER_TOKEN="nutanix/4u"

RUN mkdir /notebooks
CMD jupyter notebook --no-browser --ip 0.0.0.0 --port 8888 --allow-root /notebooks