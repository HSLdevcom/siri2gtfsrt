#!/usr/bin/python

import logging

from google.protobuf import text_format
from flask import Flask
from flask import jsonify
from flask import request
from urllib.request import urlopen
import os
import threading
import time
from io import BytesIO
import gzip

import foli


logging.basicConfig(level=os.environ.get('LOGLEVEL', 'INFO'))

# Turku realtime siri feed
FOLI_URL = os.environ.get('FOLI_URL', "http://data.foli.fi/siri/vm")

# Seconds after which the last successfully converted feed is no longer served, 0 disables the limit
STALE_AFTER = int(os.environ.get('STALE_AFTER', 600))
GZIP_MAGIC = b'\x1f\x8b'


class Poll(object):
    """Polls a url in a background thread and keeps the last successfully converted feed.

    A failed poll leaves the previous feed in place.
    """

    def __init__(self, url, interval, fn, gzipped=False):
        self.url = url
        self.interval = interval
        self.stopped = threading.Event()
        self.result = None
        self.payload = None
        self.updated = None
        self.fn = fn
        self.gzipped = gzipped
        thread = threading.Thread(target=self.run)
        thread.daemon = True
        thread.start()

    def run(self):
        while True:
            try:
                logging.debug("fetching data from %s", self.url)

                raw = urlopen(self.url, timeout=60).read()
                if self.gzipped:
                    if not raw.startswith(GZIP_MAGIC):
                        # e.g. {"status":"SIRI_NO_DATA"}: upstream has no data to give
                        logging.warning("%s returned no gzipped data: %.200r", self.url, raw)
                        self.stopped.wait(self.interval)
                        continue
                    raw = gzip.GzipFile(fileobj=BytesIO(raw)).read()
                logging.debug("processing url %s", self.url)
                result = self.fn(raw)
                payload = result.SerializeToString()
                self.result = result
                self.payload = payload
                self.updated = time.time()
            except Exception:
                logging.exception("fetching %s failed", self.url)

            self.stopped.wait(self.interval)

    def age(self):
        """Seconds since the last successful poll, or None when there has been none."""
        return None if self.updated is None else time.time() - self.updated

    def is_fresh(self):
        age = self.age()
        return age is not None and (STALE_AFTER == 0 or age <= STALE_AFTER)


FOLI_poll = Poll(FOLI_URL, 60, foli.handle_journeys, gzipped=True)

app = Flask(__name__)


@app.route('/FOLI')
def turku_data():
    if FOLI_poll.payload is None:
        return 'No data yet', 503
    if not FOLI_poll.is_fresh():
        return 'Data is stale', 503
    if 'debug' in request.args:
        return text_format.MessageToString(FOLI_poll.result)
    return FOLI_poll.payload


@app.route('/health')
def health():
    """Ready to serve: there is a recent feed."""
    age = FOLI_poll.age()
    status = 200 if FOLI_poll.is_fresh() else 503
    return jsonify(fresh=FOLI_poll.is_fresh(), age=None if age is None else round(age)), status


@app.route('/live')
def live():
    """Cheap liveness check that does not depend on the data."""
    return 'ok'


if __name__ == '__main__':
    port = int(os.environ.get('PORT', 5000))
#    app.debug = True
    app.run(host='0.0.0.0', port=port, threaded=True)
