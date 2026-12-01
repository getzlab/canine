"""
Keeps the content of a localization bucket from being relied on at or near its expiry.

    python3 bucket_renew.py [--check] <bucket> <margin> <URL>...

Exits 0 if no object the URLs match is within <margin> seconds of its expiry, or past
it, having first given each such object a new generation. Exits 10 if one still is,
with their URLs on stdout, one a line. Any other exit means that the bucket's rule or
its objects could not be read, and says nothing about them. With --check nothing is
changed: an object that would be given a new generation is reported instead.

A URL is gs://<bucket>/<name> for one object, or gs://<bucket>/<prefix>/** for every
object under a prefix (gs://<bucket>/** for the whole bucket). One that matches no
object is not an error.

The expiry is the bucket's own: the days of its daysSinceCustomTime rule, which is
what it was created with, whoever created it and with whatever setting. A job also
mounts the buckets that hold moved outputs, which have an expiry of their own. A
bucket with no such rule has nothing to check. "Old", below, is a customTime that
expiry less <margin> ago, or earlier.

Refreshing customTime does not save an object that is already past its expiry. The
lifecycle rule acts some time after its condition is met, and deletes the object
even if its customTime was moved forward in between: content found in its bucket
hours past its expiry, and refreshed at once and again by the jobs reading it, was
deleted under those jobs. So an object that old, or close to it, is replaced by a new
generation of itself before anything relies on it, by composing it onto itself. That
is a server-side operation of a couple of seconds whatever the object's size, and the
result is a composite object, with a CRC32C and no MD5, like the parallel
downloader's.

One request does all of it for an object: the compose names the generation that was
listed as its only source, is conditional on that still being the live generation,
and sets the new generation's customTime to now. So a new generation never exists
with an old customTime, and a compose that fails leaves the object exactly as it was,
still old, for the next check to try again. The metadata a compose would otherwise
drop is carried over from the listing.

Being conditional, the compose is safe without a lock. Jobs that find the same object
old at the same moment each try, one succeeds, and the others are refused, so a
generation a job has begun to read is never replaced under it. An object whose
compose did not succeed is looked at again: with another generation than the one
listed, another job has renewed it, and it is not reported.

The composes run in parallel threads of this one process, so a directory of thousands
of objects takes seconds. Run once per object from the shell, the same work took
three gcloud commands and three seconds an object, an hour and a half for a
reference directory of 1,700, in every workflow that found it old.

An object still old and still the generation listed is reported with that generation
(gs://<bucket>/<name>#<generation>), so that whoever removes it removes that
generation and nothing newer. One that has gone in the meantime is reported by its
plain URL. An object with no customTime never meets the lifecycle rule and is left
alone, as are the mount leases and the upload claim, which are bookkeeping and meant
to expire.

Like parallel_download.py, whose client this uses, it must not import canine: it is
staged for nodes, where canine is not installed.
"""

import calendar
import json
import os
import random
import sys
import time
import urllib.parse
from concurrent.futures import ThreadPoolExecutor

# parallel_download.py is installed, and staged, next to this file
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import parallel_download as pdl

# Exit codes. STALE is not 1, which is also how the interpreter exits on an error of
# its own: that must read as "could not check", never as a list of objects to remove.
FRESH = 0
STALE = 10
UNREADABLE = 2

# Bookkeeping, not content: mount leases, and the claim of whoever is uploading.
LEASE_PREFIX = "_MOUNTS/"
CLAIM_OBJECT = ".wolf_claim"

# What a compose does not keep unless it is given again.
CARRIED = ("contentType", "contentEncoding", "contentDisposition", "contentLanguage",
           "cacheControl", "metadata", "storageClass")
LISTED = ("name", "generation", "customTime") + CARRIED

WORKERS = 32
ATTEMPTS = 4


def retried(call):
    """`call`, again after a transient failure, a few times with a growing, jittered wait."""
    for attempt in range(ATTEMPTS):
        try:
            return call()
        except pdl.TransientError:
            if attempt == ATTEMPTS - 1:
                raise
            time.sleep(2 ** attempt * (0.5 + random.random()))


def api_url(bucket, name=None, suffix="", **query):
    url = "{}/b/{}".format(pdl.GCS_API_ROOT, urllib.parse.quote(bucket, safe=""))
    if name is not None:
        url += "/o/{}{}".format(urllib.parse.quote(name, safe=""), suffix)
    if query:
        url += "?" + urllib.parse.urlencode(query)
    return url


def expiry_days(client, bucket):
    """The days of the bucket's daysSinceCustomTime rule (the fewest, should it have several), or None."""
    _, _, body = retried(lambda: client.request("GET", api_url(bucket, fields="lifecycle")))
    rules = (json.loads(body.decode("utf-8")).get("lifecycle") or {}).get("rule") or []
    days = [int(rule["condition"]["daysSinceCustomTime"]) for rule in rules
            if "daysSinceCustomTime" in (rule.get("condition") or {})]
    return min(days) if days else None


def old_after(days, margin):
    """
    How many seconds after its customTime an object is old: <margin> short of the
    expiry. For an expiry no longer than twice the margin, half of it, so that recent
    content stays recent.
    """
    expiry = days * 86400
    return expiry - margin if expiry > 2 * margin else expiry // 2


def split_url(bucket, url):
    """(whether `url` is a prefix, the prefix or the object's name)."""
    head = "gs://{}/".format(bucket)
    if not url.startswith(head):
        raise ValueError("{} is not in gs://{}".format(url, bucket))
    rest = url[len(head):]
    if rest == "**":
        return True, ""
    if rest.endswith("/**"):
        return True, rest[:-2]
    return False, rest


def under_prefix(client, bucket, prefix):
    """Every object under `prefix`, as the API lists it."""
    found, page = [], None
    while True:
        query = {"prefix": prefix, "maxResults": "1000",
                 "fields": "items({}),nextPageToken".format(",".join(LISTED))}
        if page:
            query["pageToken"] = page
        _, _, body = retried(lambda: client.request("GET", api_url(bucket) + "/o?" + urllib.parse.urlencode(query)))
        listing = json.loads(body.decode("utf-8"))
        found += listing.get("items") or []
        page = listing.get("nextPageToken")
        if not page:
            return found


def named(client, bucket, name):
    """The object `name`, as the API lists it, or None if there is none."""
    status, _, body = retried(lambda: client.request(
        "GET", api_url(bucket, name, fields=",".join(LISTED)), expect=(200, 404)))
    return json.loads(body.decode("utf-8")) if status == 200 else None


def matched(client, bucket, urls, pool):
    """{name: the object}, for every object the URLs match."""
    prefixes, names = [], []
    for url in urls:
        is_prefix, rest = split_url(bucket, url)
        (prefixes if is_prefix else names).append(rest)
    objects = {}
    for found in pool.map(lambda prefix: under_prefix(client, bucket, prefix), sorted(set(prefixes))):
        objects.update((item["name"], item) for item in found)
    for item in pool.map(lambda name: named(client, bucket, name), sorted(set(names) - set(objects))):
        if item is not None:
            objects[item["name"]] = item
    return objects


def age(item, now):
    """Seconds since the object's customTime, or None if it has none."""
    stamp = item.get("customTime")
    if not stamp:
        return None
    return now - calendar.timegm(time.strptime(stamp[:19], "%Y-%m-%dT%H:%M:%S"))


def is_old(item, limit, now):
    name = item["name"]
    if name.startswith(LEASE_PREFIX) or name == CLAIM_OBJECT:
        return False
    seconds = age(item, now)
    return seconds is not None and seconds >= limit


def renew(client, bucket, item):
    """
    Compose the object onto itself, if it is still the generation listed, with a
    customTime of now. True if that made a new generation; False if the compose was
    refused or failed, which leaves the object as it was.
    """
    destination = dict((key, item[key]) for key in CARRIED if key in item)
    destination["customTime"] = pdl.gcs_custom_time()
    body = json.dumps({
        "sourceObjects": [{"name": item["name"], "generation": item["generation"]}],
        "destination": destination,
    }).encode("utf-8")
    url = api_url(bucket, item["name"], "/compose", ifGenerationMatch=item["generation"])
    try:
        status, _, _ = retried(lambda: client.request(
            "POST", url, body=body, headers={"Content-Type": "application/json"},
            expect=(200, 404, 412)))
    except (pdl.PermanentError, pdl.TransientError):
        return False
    return status == 200


def versioned(bucket, item):
    return "gs://{}/{}#{}".format(bucket, item["name"], item["generation"])


def check(bucket, margin, urls, change=True, out=sys.stdout, err=sys.stderr):
    client = pdl.GcsClient()
    days = expiry_days(client, bucket)
    if not days or days <= 0:
        return FRESH
    limit = old_after(days, margin)
    with ThreadPoolExecutor(max_workers=WORKERS) as pool:
        objects = matched(client, bucket, urls, pool)
        now = time.time()
        old = sorted((item for item in objects.values() if is_old(item, limit, now)),
                     key=lambda item: item["name"])
        if not old:
            return FRESH
        if not change:
            err.write("INFO: {} object(s) in gs://{} are at or near their expiry\n".format(len(old), bucket))
            out.write("".join("gs://{}/{}\n".format(bucket, item["name"]) for item in old))
            return STALE
        renewed = list(pool.map(lambda item: renew(client, bucket, item), old))
        refused = [item for item, done in zip(old, renewed) if not done]
        stale = []
        if refused:
            # Refused is not failed: another job may have renewed the object first.
            # Only the generation says, so it is read again; a listing that fails here
            # raises, and nothing is reported about objects it could not see.
            current = matched(client, bucket, urls, pool)
            for item in refused:
                now_there = current.get(item["name"])
                if now_there is None:
                    stale.append("gs://{}/{}".format(bucket, item["name"]))
                elif now_there["generation"] == item["generation"]:
                    stale.append(versioned(bucket, item))
    done = len(old) - len(stale)
    if done:
        err.write("INFO: {} object(s) in gs://{} were at or near their expiry, and now have new generations"
                  "{}\n".format(done, bucket,
                                " ({} of them from another job)".format(len(refused) - len(stale))
                                if len(refused) > len(stale) else ""))
    if stale:
        out.write("".join(url + "\n" for url in stale))
        return STALE
    return FRESH


def main(argv):
    change = argv[:1] != ["--check"]
    if not change:
        argv = argv[1:]
    if len(argv) < 2 or not argv[1].isdigit():
        sys.stderr.write("usage: bucket_renew.py [--check] <bucket> <margin> <URL>...\n")
        return UNREADABLE
    bucket, margin, urls = argv[0], int(argv[1]), argv[2:]
    if not urls:
        return FRESH
    # the emulator variable Google's own storage clients take
    emulator = os.environ.get("STORAGE_EMULATOR_HOST")
    if emulator:
        pdl.GCS_API_ROOT = "{}/storage/v1".format(
            (emulator if "://" in emulator else "http://" + emulator).rstrip("/"))
    # The client says which identity it authenticates as each time it is made, which
    # matters only if the check then fails: kept, and shown with the failure.
    said = []
    pdl.log = said.append
    try:
        return check(bucket, margin, urls, change=change)
    except Exception as e:
        sys.stderr.write("".join("[k9pdl] {}\n".format(pdl.redact(line)) for line in said))
        sys.stderr.write("WARNING: could not check the age of the content of gs://{}: {}: {}\n".format(
            bucket, type(e).__name__, pdl.redact(e)))
        return UNREADABLE


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

# k9renew-eof
