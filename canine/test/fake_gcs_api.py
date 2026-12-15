"""
A fake of the part of the GCS JSON API that bucket_renew.py uses, for tests that run
canine's emitted shell: the script it calls finds this server through
STORAGE_EMULATOR_HOST, which the `fake_gcs_api` fixture sets.

The bucket's objects are in a JSON file, so that a stand-in gcloud run by the same
script can keep them too: {key: {"gen": generation, "ct": customTime in epoch seconds
or None, "meta": other metadata}}. A key is the object's URL, or just its name.

`modes` selects how the bucket behaves:

  compose      "ok"; "fail" refuses every compose and changes nothing; "raced" has
               another job give the object its new generation first; "gone" has the
               object deleted first.
  listing      "ok"; "fail" refuses every listing, and every lookup of one object.
  rule         "ok"; "fail" refuses to describe the bucket.
  expiry_days  the days of the bucket's daysSinceCustomTime rule ("1"); "" for no rule.
  page_size    how many objects a listing returns at a time (1000).

Every request is recorded in `calls`: "bucket", "list <prefix>", "get <name>" and
"compose <name> <ifGenerationMatch>".
"""
import calendar
import fcntl
import json
import os
import threading
import time
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

FAKE_TOKEN = "fake-token"
# What a stand-in gcloud must do for the script's client to authenticate: print a token.
GCLOUD_TOKEN_LINES = '''
if "print-access-token" in args:
    print("{}")
    sys.exit(0)
'''.format(FAKE_TOKEN)


class FakeGcsApi:
    # the running test's, for helpers that set a bucket up without the fixture in hand
    current = None

    def __init__(self):
        self.store = None
        self.lock = None
        self.modes = {}
        self.calls = []
        self._calls_lock = threading.Lock()
        api = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_GET(self):
                api.handle(self)

            def do_POST(self):
                api.handle(self)

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        # shutdown() waits out one poll: at the default half second, a test file's worth
        self.thread = threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.01},
                                       daemon=True)
        self.thread.start()

    @property
    def url(self):
        return "http://127.0.0.1:{}".format(self.server.server_address[1])

    def serve(self, store, lock=None, **modes):
        """Answer from the objects file `store`, taking the file lock `lock` around each request."""
        self.store, self.lock, self.modes = str(store), lock and str(lock), modes
        self.calls = []

    def close(self):
        self.server.shutdown()
        self.server.server_close()

    def composes(self):
        return [c for c in self.calls if c.startswith("compose ")]

    # -- the objects file -------------------------------------------------------

    def _load(self):
        try:
            with open(self.store) as f:
                return json.load(f)
        except (OSError, ValueError, TypeError):
            return {}

    def _save(self, objects):
        with open(self.store + ".tmp", "w") as f:
            json.dump(objects, f)
        os.replace(self.store + ".tmp", self.store)

    @staticmethod
    def _key(objects, bucket, name):
        for key in ("gs://{}/{}".format(bucket, name), name):
            if key in objects:
                return key

    @staticmethod
    def _names(objects, bucket):
        head = "gs://{}/".format(bucket)
        return sorted(key[len(head):] if key.startswith(head) else key
                      for key in objects if key.startswith(head) or not key.startswith("gs://"))

    @staticmethod
    def _resource(name, entry):
        resource = dict(entry.get("meta") or {}, name=name, generation=str(entry["gen"]))
        if entry.get("ct") is not None:
            resource["customTime"] = time.strftime("%Y-%m-%dT%H:%M:%S.000Z", time.gmtime(entry["ct"]))
        return resource

    # -- requests ---------------------------------------------------------------

    def handle(self, request):
        lock = open(self.lock, "a") if self.lock else None
        try:
            if lock:
                fcntl.flock(lock, fcntl.LOCK_EX)
            status, body = self.answer(request)
        finally:
            if lock:
                lock.close()
        payload = json.dumps(body).encode("utf-8")
        request.send_response(status)
        request.send_header("Content-Type", "application/json")
        request.send_header("Content-Length", str(len(payload)))
        request.end_headers()
        request.wfile.write(payload)

    def record(self, call):
        with self._calls_lock:
            self.calls.append(call)

    def answer(self, request):
        parsed = urllib.parse.urlsplit(request.path)
        query = dict(urllib.parse.parse_qsl(parsed.query))
        parts = parsed.path.split("/")                 # "", storage, v1, b, <bucket>, [o, [<name>, [compose]]]
        if self.store is None or parts[1:4] != ["storage", "v1", "b"] or len(parts) < 5:
            return 404, {}
        bucket = urllib.parse.unquote(parts[4])
        mode = lambda name, default="ok": self.modes.get(name, default)
        if len(parts) == 5:
            self.record("bucket")
            if mode("rule") == "fail":
                return 403, {}
            days = mode("expiry_days", "1")
            return 200, ({"lifecycle": {"rule": [{"action": {"type": "Delete"},
                                                  "condition": {"daysSinceCustomTime": int(days)}}]}}
                         if days else {})
        objects = self._load()
        if len(parts) == 6:
            self.record("list {}".format(query.get("prefix", "")))
            if mode("listing") == "fail":
                return 403, {}
            names = [n for n in self._names(objects, bucket) if n.startswith(query.get("prefix", ""))]
            start, size = int(query.get("pageToken", "0")), int(mode("page_size", 1000))
            listing = {"items": [self._resource(n, objects[self._key(objects, bucket, n)])
                                 for n in names[start:start + size]]}
            if start + size < len(names):
                listing["nextPageToken"] = str(start + size)
            return 200, listing
        name = urllib.parse.unquote(parts[6])
        key = self._key(objects, bucket, name)
        if len(parts) == 7:
            self.record("get {}".format(name))
            if mode("listing") == "fail":
                return 403, {}
            return (200, self._resource(name, objects[key])) if key else (404, {})
        wanted = query.get("ifGenerationMatch")
        self.record("compose {} {}".format(name, wanted))
        length = int(request.headers.get("Content-Length") or 0)
        asked = json.loads(request.rfile.read(length).decode("utf-8") or "{}")
        if mode("compose") == "fail":
            return 403, {}
        if mode("compose") == "gone" and key:
            del objects[key]
            self._save(objects)
            return 404, {}
        if mode("compose") == "raced" and key:
            objects[key] = dict(objects[key], gen=objects[key]["gen"] + 1, ct=int(time.time()))
            self._save(objects)
        if not key:
            return 404, {}
        source = (asked.get("sourceObjects") or [{}])[0]
        if str(objects[key]["gen"]) != str(wanted) or str(source.get("generation")) != str(wanted) \
                or source.get("name") != name:
            return 412, {}
        destination = dict(asked.get("destination") or {})
        stamp = destination.pop("customTime", None)
        destination.pop("name", None)
        # a new generation has only the metadata its own write supplied
        objects[key] = {"gen": objects[key]["gen"] + 1, "meta": destination,
                        "ct": None if stamp is None else calendar.timegm(time.strptime(stamp[:19], "%Y-%m-%dT%H:%M:%S"))}
        self._save(objects)
        return 200, self._resource(name, objects[key])


@pytest.fixture(autouse=True)
def fake_gcs_api(monkeypatch):
    """
    One fake API per test, which every script the test runs finds: no test may reach
    the real one. Until a test calls serve(), it has no bucket at all.
    """
    api = FakeGcsApi.current = FakeGcsApi()
    monkeypatch.setenv("STORAGE_EMULATOR_HOST", api.url)
    try:
        yield api
    finally:
        FakeGcsApi.current = None
        api.close()
