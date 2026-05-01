import json
import logging
from urllib.parse import quote, unquote

import requests


class CouchDB:
    """Thin CouchDB client used by the worker.

    All requests use the same headers and certificate; ``log_db_access`` can
    be flipped on at runtime to dump (sanitised) URLs to the log.
    """

    _HEADERS = {
        "Content-Type": "application/json",
        "Accept": "application/json",
    }

    def __init__(self, url, rootcert="/root_ca.pem"):
        self.url = url
        self.root_cert = rootcert
        self.log_db_access = False

    def _log_url(self, method, url):
        if self.log_db_access:
            # Strip any inline credentials before emitting the URL.
            logging.debug(f"{method}: {unquote(url.split('@')[-1])}")

    def get(self, doc, key=False):
        url = self.url + quote(doc).strip("/")
        self._log_url("GET", url)

        params = {"key": f'"{key}"'} if key else None
        response = requests.get(url, headers=self._HEADERS, params=params, verify=self.root_cert)

        if response.status_code == 200:
            entry = response.json()
        elif response.status_code == 404:
            logging.error(f"Failed to read from database: {response.status_code}")
            return False
        else:
            logging.error(f"Failed to find record in database: {doc}")
            return False

        if "error" in entry:
            logging.error(f"Failed to read from database: {entry['error']}")
            return False
        return entry

    def write(self, doc, data):
        url = self.url + doc
        self._log_url("PUT", url)

        body = json.dumps(data, separators=(",", ":"))
        response = requests.put(url, headers=self._HEADERS, data=body, verify=self.root_cert)
        if response.status_code == 201:
            return True
        logging.error(f"Failed to write to database: {response.status_code} {body}")
        return False

    def add_attachment(self, doc, name, data):
        rev = self.get(doc)["_rev"]
        url = self.url + doc + "/" + name
        self._log_url("PUT", url)

        headers = {
            "Content-Type": "application/octet-stream",
            "Accept": "application/json",
        }
        response = requests.put(
            url,
            headers=headers,
            data=data,
            params={"rev": rev},
            verify=self.root_cert,
        )
        if response.status_code == 201:
            return True
        logging.error(f"Failed to write to database: {response.status_code} {response.text}")
        return False
