FROM python:3.12-bookworm

# Install Python requirements
ADD ./requirements.txt /
RUN pip install pip --upgrade
RUN pip install -r /requirements.txt

# Install required APT pacakges
RUN apt-get install gzip ca-certificates --yes

CMD [ "python", "/opt/organon-backend/worker.py" ]
