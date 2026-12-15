import abc
import csv
import os
import sys
import typing
import glob
import hashlib
import shlex
import tempfile
import random
import subprocess
import threading
import time
import traceback
import shutil
import stat
import warnings
import crayons
import re
import json
from uuid import uuid4
from collections import namedtuple
from contextlib import ExitStack, contextmanager
from . import file_handlers
from ..backends import AbstractSlurmBackend, AbstractTransport, LocalSlurmBackend
from ..utils import get_default_gcp_project, get_default_gcp_zone, check_call, canine_logging, localization_bucket_name, get_project_number, _zone_to_region
from hound.client import _getblob_bucket
import pandas as pd
import google.cloud.compute_v1, google.api_core.exceptions

DISK_CLIENT = None
disk_client_creation_lock = threading.Lock()

def gcloud_disk_client():
    global DISK_CLIENT
    with disk_client_creation_lock:
        if DISK_CLIENT is None:
            # this is the expensive operation
            DISK_CLIENT = google.cloud.compute_v1.DisksClient()
    return DISK_CLIENT

PROJECT = get_default_gcp_project()

Localization = namedtuple("Localization", ['type', 'path'])

# A file at the root of each scratch disk naming the job that wrote it (see
# _scratch_disk_provenance_lines). Dot-named, so output globs don't match it.
SCRATCH_DISK_PROVENANCE = ".canine_provenance"

# Read-ahead for the disks canine attaches, in 512-byte sectors (16 MiB). A
# persistent disk answers each request in milliseconds, so a sequential reader
# is limited by how many requests are in flight: at the kernel's default of
# 128 KiB a pd-standard disk read a 100 GB file at 68 MB/s, at 16 MiB at 453 MB/s.
# The setting belongs to the device, so it is made each time a disk is mounted.
# It only affects speed, so failing to set it doesn't fail the job.
DISK_READ_AHEAD_SECTORS = 32768

# Read-ahead for a disk in the job that creates and writes it (3 MiB). A tool
# reads its own temporary files many at a time, beside the memory it holds, and
# each open file keeps a read-ahead window in the page cache: a merge of 208
# files on a node with 5 GB of page cache read them 3.2 times over at 16 MiB,
# the windows dropped before they were used, and once at 1 MiB, in a third of
# the time. With 3 to 5 GB of page cache, pages are read again once the windows
# together (files times read-ahead) pass about 1.5 GB: 470 streams read nothing
# again at 3 MiB, a little at 3.5 MiB, and were read 1.9 times over at 4 MiB
# and 2.5 at 6 MiB. So 3 MiB allows some 500 files. One stream reads within 4%
# of the disk's limit on a 700 GB pd-standard, and at three quarters of
# 16 MiB's speed on a 4,000 GB one. Later jobs read the disk's finished files
# at DISK_READ_AHEAD_SECTORS.
WRITTEN_DISK_READ_AHEAD_SECTORS = 6144

def read_ahead_line(device, sectors = DISK_READ_AHEAD_SECTORS):
    """The shell line that sets a device's read-ahead (see DISK_READ_AHEAD_SECTORS)."""
    return "sudo blockdev --setra {} {} || true".format(sectors, device)

# How long a scratch disk's mount may take. A disk resumed after a preemption is
# mounted with its ext4 journal still to replay; on a hard-clipping shard's
# 133 GB disk (2026-11-06) that took longer than the 30 s allowed before.
SCRATCH_DISK_MOUNT_TIMEOUT_S = 900

# Scripts staged into CANINE_ROOT so the compute node can run them. They ride the shared
# staging directory rather than the worker image: baking them in would need a fleet-wide
# rebuild and would version-skew against the installed canine.
#
# Mode matters for two of them. debug.sh and parallel_download.py are committed 0755 and
# are invoked directly; delocalization.py, bucketmount_check.py and bucket_renew.py are
# 0644 with no shebang and are only ever run as `python3 <path>`.
STAGED_SCRIPTS = ("delocalization.py", "debug.sh", "parallel_download.py", "bucketmount_check.py",
                  "bucket_renew.py")

# Emitted localization commands are authored as bash and use constructs -- [[ ]], process
# substitution -- that shell=True's default /bin/sh rejects outright. On the controller
# image /bin/sh is dash, so anything running an emitted command must name bash explicitly.
BASH = "/bin/bash"

# The object in a localization bucket whose owner is uploading into it (see
# bucket_upload_script). Its generation is the compare-and-swap token for taking an upload
# over, and its server-side update time is the owner's heartbeat: refreshed every
# BUCKET_HEARTBEAT_INTERVAL seconds, and considered dead once BUCKET_HEARTBEAT_STALE seconds
# old -- long enough that a few failed refreshes cannot look like a dead owner, far
# shorter than waiting out bucket_upload_wait_tries. Dotted, like the downloader's
# sidecars, so nothing mistakes it for content.
BUCKET_CLAIM_OBJECT = ".wolf_claim"
# Phrases the emitted bucket scripts print, and resolve_on_controller reads back to say
# what a localization job settled on the controller actually did.
BUCKET_ALREADY_POPULATED = "already populated"
BUCKET_WAITING = "another job is uploading into"
BUCKET_HEARTBEAT_INTERVAL = 60
# How many heartbeats between refreshes of the uploaded objects' customTime: hourly,
# well inside the lifecycle rule's localization_expiry_days.
BUCKET_CONTENT_REFRESH_BEATS = 60
BUCKET_HEARTBEAT_STALE = 600
# Where the controller's NFS share is mounted, on the controller and every worker alike
# (slurm_gcp_docker). A path under it is the same file on a worker; any other local path
# is on a disk of the controller that workers cannot see. Decided by this prefix, not by
# comparing devices: the share is usually on the same block device as /, so a `df` or
# st_dev comparison calls every controller path shared.
SHARED_MOUNT = "/mnt/nfs"

def on_shared_mount(path) -> bool:
    """Whether local `path`, symlinks resolved, is on the NFS share workers see."""
    return os.path.realpath(path).startswith(SHARED_MOUNT.rstrip("/") + "/")

def shared_mount_path(path) -> str:
    """
    `path` as a worker should read it, for a path on_shared_mount() accepts: as given
    if it already names a place on the share, otherwise the share path it resolves to
    (a symlink elsewhere on the controller would dangle on a worker).
    """
    path = os.path.abspath(path)
    return path if path.startswith(SHARED_MOUNT.rstrip("/") + "/") else os.path.realpath(path)

def local_copy(item):
    """
    Commands uploading "local" UploadItem `item` from the controller, rerun on a lost
    race. Needs $CANINE_BUCKET_CT, as both scripts that use it set.
    """
    # a directory is copied into its parent, or it would land at dest/<name>
    dest = os.path.dirname(item.dest) + "/" if os.path.isdir(item.fh.path) else item.dest
    return retried_copy(
      'gcloud storage cp -r -n --custom-time="$CANINE_BUCKET_CT" {src} {dst}'.format(
        src = shlex.quote(item.fh.path), dst = shlex.quote(dest))
    )

def _is_dir_item(item):
    """Whether UploadItem `item` places a directory, whose dest is then a prefix."""
    if item.kind == "local":
        return os.path.isdir(item.fh.path)
    return getattr(item.fh, "is_dir", False) is True

def _expected_members(item):
    """
    For a directory item, the names (relative to its dest) of every object it must
    leave in the bucket, or None where they are not known in advance.
    """
    if item.kind == "local":
        root = item.fh.path
        return sorted(
          os.path.relpath(os.path.join(d, f), root)
          for d, _, files in os.walk(root) for f in files
        )
    names = getattr(item.fh, "member_names", None)
    return list(names) if isinstance(names, (list, tuple)) else None

def bucket_object_patterns(upload_plan):
    """
    Every object of `upload_plan`, as URLs for `gcloud storage objects update`: a
    directory as <prefix>/**. The bare prefix matches no object, so it refreshed
    nothing, and a directory input expired while still in use.
    """
    return " ".join(shlex.quote(x.dest + "/**" if _is_dir_item(x) else x.dest) for x in upload_plan)

def bucket_complete_function(upload_plan):
    """
    A shell function, canine_bucket_complete, that returns 0 only if every object of
    `upload_plan` is in the bucket.

    A file is checked by name: `gcloud storage ls` fails if any of its URLs matches no
    object. A directory is checked file by file against the names expected under it:
    `ls` of the prefix alone passes while anything is left there, so a directory part
    of which had expired (its gzip members carry a later customTime than the rest, and
    the lifecycle rule deletes gradually) read as complete, and was never repopulated.
    Only missing names count: extra objects under the prefix are harmless.
    """
    files = [x for x in upload_plan if not _is_dir_item(x)]
    lines = ['canine_bucket_complete() {']
    if files:
        lines.append('  gcloud storage ls {} > /dev/null 2>&1 || return 1'.format(
          " ".join(shlex.quote(x.dest) for x in files)))
    for x in upload_plan:
        if not _is_dir_item(x):
            continue
        pattern = shlex.quote(x.dest + "/**")
        names = _expected_members(x)
        if names is None:
            lines.append('  gcloud storage ls {} > /dev/null 2>&1 || return 1'.format(pattern))
            continue
        lines += (
          ["  LC_ALL=C comm -23 <(LC_ALL=C sort -u <<'CANINE_EXPECTED_EOF'"]
          + [n for n in names if "\n" not in n]
          + ['CANINE_EXPECTED_EOF',
             # names are cut by byte offset, not matched as a pattern: an input name
             # may hold regex characters
             '  ) <(gcloud storage ls {pat} 2> /dev/null | cut -b{off}- | LC_ALL=C sort -u) | grep -q . && return 1'.format(
               pat = pattern, off = len((x.dest + "/").encode()) + 1)]
        )
    lines += ['  return 0', '}']
    return lines

# How many consumer heartbeats before its expiry an object stops being used as it is
# (bucket_renew_function): enough that one failed beat cannot let an object a job has
# just mounted reach its deadline.
BUCKET_STALE_BEATS = 3

# The staged script that gives old content new generations, the line it ends with (a
# copy cut short is not run), and how it exits when content is still old afterwards.
BUCKET_RENEW_SCRIPT = "bucket_renew.py"
BUCKET_RENEW_EOF = "# k9renew-eof"
BUCKET_RENEW_STALE = 10

def bucket_renew_function():
    """
    A shell function, canine_bucket_renew [--check] <bucket> <margin> <URL>..., that
    returns 0 only if no object the URLs match is within <margin> seconds of its
    expiry, or past it, having first given each such object a new generation. With
    --check it changes nothing, and returns 1 for content it would have renewed.

    The work is bucket_renew.py's: see it for why refreshing customTime is not enough
    for such an object, and how it is given a new generation. One process does a whole
    bucket, in parallel, so the function costs seconds whatever it finds.

    Returns 1 if an object is still old afterwards, with the URLs the script printed
    in the array CANINE_BUCKET_STALE: each names the generation that is old, so that
    removing it removes nothing newer. Returns 2 if the check could not be made: the
    bucket's rule or its objects could not be read, or the script could not be run.

    The script is the installed package's where that is present, as on the
    controller, and the staged copy otherwise, as on a node. It is run by canine's
    own interpreter where there is one: a controller's python3 need not be the one
    canine is installed for, and the script's client imports what canine depends on.
    """
    return [
      'canine_bucket_renew() {',
      '  local tool= py p out rc=0',
      '  CANINE_BUCKET_STALE=()',
      '  for p in {installed} "${{CANINE_ROOT:-}}/{name}"; do'.format(
        installed = shlex.quote(os.path.join(os.path.dirname(os.path.abspath(__file__)), BUCKET_RENEW_SCRIPT)),
        name = BUCKET_RENEW_SCRIPT),
      "    if [ -f \"$p\" ] && tail -n1 \"$p\" | grep -q '^{eof}$'; then tool=$p; break; fi".format(eof = BUCKET_RENEW_EOF),
      '  done',
      '  if [ -z "$tool" ]; then echo "WARNING: no usable {name} was found, so the age of localized content was not checked" >&2; return 2; fi'.format(
        name = BUCKET_RENEW_SCRIPT),
      '  for py in {exe} python3; do command -v "$py" > /dev/null 2>&1 && break; done'.format(
        exe = shlex.quote(sys.executable)),
      '  out=$("$py" "$tool" "$@") || rc=$?',
      '  [ $rc -ne 0 ] || return 0',
      '  [ $rc -eq {stale} ] || return 2'.format(stale = BUCKET_RENEW_STALE),
      '  while IFS= read -r p; do [ -z "$p" ] || CANINE_BUCKET_STALE+=("$p"); done <<< "$out"',
      '  return 1',
      '}',
    ]

def retried_copy(copy):
    """
    `copy`, rerun up to three times.

    Two jobs can populate one bucket at once: both find an expired or stale
    bucket and take it over, since only creation is a mutex. `-n` then does
    not make the second copy a no-op. It checks for the destination before
    copying, and a sibling that writes the object in between makes it fail
    with a 412, which failed localization in production. A rerun sees the
    object and skips it with exit 0, so retrying settles the race. The
    gcloud_exp_backoff alias only retries on "Quota exceeded", so it does not.
    """
    return [
      '    for CANINE_COPY_TRY in 1 2 3; do',
      '      {} && break'.format(copy.strip()),
      '      if [ $CANINE_COPY_TRY -eq 3 ]; then echo "ERROR: copy failed 3 times" >&2; exit 1; fi',
      '      echo "WARNING: copy failed (attempt $CANINE_COPY_TRY of 3); another job may be populating this bucket. Retrying; -n skips what is already there" >&2',
      '      sleep 10',
      '    done',
    ]

# Flags every localization bucket is created with, on a node or on the controller.
# --soft-delete-duration=0 disables GCS soft delete, which new buckets otherwise get at 7
# days: every expired or deleted object would be retained and *billed* for a further week,
# for a cache with nothing worth undeleting. --public-access-prevention and
# --uniform-bucket-level-access keep the bucket private, since localized inputs include
# protected data such as BAMs. Created that way, the project's owners and editors can still
# write its objects and its viewers read them (legacyObjectOwner and legacyObjectReader),
# and project-level storage roles still apply, so nodes and users see no difference.
BUCKET_CREATE_FLAGS = "--soft-delete-duration=0 --public-access-prevention --uniform-bucket-level-access"

# Written by delocalization.py in a job's output directory once it has moved the
# job's outputs to a bucket (move_to_bucket): the gs:// URL of every moved
# object, one per line. Its presence is what lets teardown delete the disk.
MOVED_MARKER = ".moved_to_bucket"

# Where a worker mounts a bucket read-only: /mnt/bucketmounts/<bucket>
BUCKET_MOUNT_ROOT = "/mnt/bucketmounts"

def scratch_output_url(link_target):
    """
    The URL a scratch-disk job's output is returned as, from where its symlink
    in the job's output directory points: bucketmount://<bucket>/<path> for an
    output move_to_bucket moved into a bucket, otherwise rodisk://<disk>/<path>
    on the job's scratch disk.
    """
    if link_target.startswith(BUCKET_MOUNT_ROOT + "/"):
        return "bucketmount://" + link_target[len(BUCKET_MOUNT_ROOT) + 1:]
    return "rodisk://" + re.match(r".*(canine-scratch.*)", link_target)[1]

# types: stream, download, ro_disk, None
# indicates what kind of action needs to be taken during job startup
PathType = namedtuple(
    'PathType',
    ['localpath', 'remotepath']
)

class UploadItem(namedtuple("UploadItem", ["fh", "dest", "kind", "exclude"], defaults = ((),))):
    """
    One input to be placed in a localization bucket by the worker.

    fh:      the FileType handler for the source.
    dest:    the full gs:// destination URL.
    kind:    how the bytes get there.

             * "server_side": a gs:// source copied by a GCS rewrite, with no VM in the
               data path at all.
             * "mount": downloaded through the worker's read-write gcsfuse mount and
               never staged on local disk. This covers remote non-gs:// sources and
               gzip-encoded gs:// objects, which must be decoded.
             * "local": a local path not on the NFS share, which workers cannot
               read. The controller uploads it when the job is localized
               (local_upload_script); the node only checks that it arrived. Paths
               on the share are not uploaded at all: they pass through as paths.
    exclude: for a "server_side" directory only, the names (relative to the directory)
             left out of its copy because they are gzip-encoded. Each one has its own
             "mount" item.
    """
    __slots__ = ()


class OverrideValueError(ValueError):
    def __init__(self, override, arg, value):
        super().__init__("'{}' override is invalid for input {} with value {}".format(override, arg, value))

class AbstractLocalizer(abc.ABC):
    """
    Base class for localization.
    """


    def __init__(
        self, backend: AbstractSlurmBackend, transfer_bucket: typing.Optional[str] = None,
        common: bool = True, staging_dir: str = None,
        project: typing.Optional[str] = None,
        token: typing.Optional[str] = None,
        localize_to_persistent_disk = False, persistent_disk_type: str = "standard",
        use_scratch_disk = False, scratch_disk_size: int = 10, scratch_disk_type: str = "standard", scratch_disk_job_avoid=True, scratch_disk_name = None,
        protect_disk = False,
        files_to_copy_to_outputs = {},
        move_to_bucket = False,
        move_to_bucket_expiry_days: int = 7,
        persistent_disk_dry_run = False,
        cleanup_job_workdir = False,
        parallel_download = True,
        download_connections = file_handlers.DEFAULT_DOWNLOAD_CONNECTIONS,
        download_min_chunk = file_handlers.DEFAULT_DOWNLOAD_MIN_CHUNK,
        check_hash = None,
        allow_requester_pays: bool = False,
        bucket_upload_wait_tries: int = 90,
        localization_expiry_days: int = 1,
        bucketmount_heartbeat_seconds: int = 3600,
        resolve_on_controller: bool = True,
        rodisk_max_parallel_calls: int = 16,
        **kwargs
    ):
        """
        Initializes the Localizer using the given transport.
        Localizer assumes that the SLURMBackend is connected and functional during
        the localizer's entire life cycle.
        If staging_dir is not provided, a random directory is chosen.
        localize_to_persistent_disk: if True, will create a new GCP persistent disk and
          localize all files there
        persistent_disk_type: "standard" or "ssd". Default "standard".
        use_scratch_disk: if True, will create a new GCP persistent disk to which
          all job outputs will be written
        scratch_disk_type: "standard" or "ssd". Default "standard".
        scratch_disk_size: size of scratch disk, in gigabytes. Default 10GB
        scratch_disk_name: name of scratch disk. Default is a random string
        scratch_disk_job_avoid: whether to bypass running job script if scratch disk
          already exists. Default True; set to False if you want to retroactively
          modify contents of a scratch disk after it's been created and populated by
          another task.
        protect_disk: add label "protect : yes" to disk; this will prevent it
          from being automatically deleted
        files_to_copy_to_outputs: if using a scratch disk, copy these output keys
          to the NFS from the scratch disk
        move_to_bucket: if using a scratch disk, move the job's outputs to a
          bucket when it succeeds, and delete the disk. They are returned as
          bucketmount:// URLs instead of rodisk:// ones, which downstream tasks
          read through a bucket mount, as they read localized inputs. Outputs in
          files_to_copy_to_outputs still go to the NFS instead. A job that fails
          keeps its disk and its rodisk:// outputs, so a retry resumes from it.
          A rerun avoids the job while its moved outputs are still in the
          bucket. See MOVE_TO_BUCKET.md.
        move_to_bucket_expiry_days: days since last touch after which a moved
          output is deleted by its bucket's lifecycle rule. Default 7. Moved
          outputs are the only copy, so this is longer than
          localization_expiry_days; consumers refresh the clock while they hold
          the mount, and DeleteDisk frees them as soon as nothing needs them.
        persistent_disk_dry_run: don't actually create a persistent disk; just
          return the paths to the files on the disk that would be created
        cleanup_job_workdir: remove files in the job working directory that aren't
          denoted as outputs
        parallel_download: download remote URLs with N simultaneous ranged GETs rather
          than a single stream. Default True; set False for the legacy single-stream
          commands, which remain the fallback for anything the chunked path declines.
        download_connections: how many ranged GETs are in flight per input. Default 16,
          measured against the real source rather than derived from vCPU count -- the
          streams are IO-blocked, and throughput is linear to 16 with no knee against the
          source (13.85x over a single stream, BENCHMARK_RUNBOOK.md §6.2). Raising it
          further requires raising MAX_CONNECTIONS, and would only pay on a destination
          faster than the pd-standard localization disk, which binds at ~44 MiB/s (§6.5i).
          0 or 1 means the legacy single stream. Note this controls concurrency only --
          the chunk layout deliberately does not depend on it, so a requeued task on a
          differently-configured node still resumes rather than starting over.
        download_min_chunk: chunk size in bytes, default 64 MiB. Below this, per-request
          setup and TLS overhead dominate, so a smaller object is fetched in one piece.
        check_hash: verify downloaded files against the source's declared hash. A
          per-input `check_hash`/`check_md5` takes precedence; left as None here so that
          not setting it does not conflict with an input that does.
        allow_requester_pays: if False (default), downloading from a requester-pays
          GCS bucket raises instead of silently billing self.project
        bucket_upload_wait_tries: how many 60s polls a job waits for a sibling's
          upload to finish before declaring the claim stale and requeueing (exit 5).
          Default 90 -- a 1.5 hour ceiling -- and now derived from a measurement rather
          than guessed.

          Too short and the timeout stops being an error path: a healthy upload is
          declared dead and taken over mid-flight on every large input, costing a
          duplicate transfer reported only as a warning. Too long and it is the recovery
          time when an uploader genuinely dies, which on preemptible workers is routine.
          The value has to sit above the first and as close to it as that allows.

          It was 60, then briefly 180. 180 was a placeholder chosen on risk asymmetry
          when this route's throughput was unknown (PARALLEL_LOCALIZATION.md §13.49), and
          against the pd-standard's 1.62 h it was defensible. The bucket route measured
          at **0.57 h** for the largest real input (BENCHMARK_RUNBOOK.md §6.6, two runs
          agreeing to 0.7%), so: 0.57 h + the 60 s bucket-create ceiling, doubled for
          safety, is 71 polls. 90 rounds that up without turning a preemption into a
          three-hour stall.

          **Scale it by BYTES if your largest localization is bigger.** The timeout
          covers a whole `LocalizeToBucket` set, not one object -- `wolf=working` is set
          once and held until every input is uploaded. But the unit is bytes, not a
          count of inputs: one 279 GiB BAM plus a 9 MB index is four inputs and ~1.0x
          the time, while two BAMs is two inputs and 2.0x. And only non-GCS inputs
          count, since `gs://` sources take the server-side rewrite path and move no
          bytes through the VM. `pdl claim --localization-bytes` does this arithmetic.

        localization_expiry_days: days since last touch after which a localized
          object is deleted by the bucket's lifecycle rule. Default 1. Content is
          re-fetched automatically if something needs it again, and objects still
          in use have their clock refreshed on every localization, so this bounds
          idle storage rather than the lifetime of a running workflow. Raise it if
          you re-run the same inputs over several days and would rather pay for
          storage than re-transfer.

        resolve_on_controller: let a caller whose job would only localize (wolF's
          LocalizeToBucket) settle a localization job on the controller instead of submitting
          it to a worker node, when no node is needed: the bucket is already
          populated, or every input is a server-side gs:// copy. See
          resolve_on_controller(). Default True. The environment
          variable CANINE_DISABLE_CONTROLLER_LOCALIZATION, set on the controller,
          turns it off without a code change.

        rodisk_max_parallel_calls: the most gcloud calls a job makes at once to
          attach or detach its read-only disks, whatever the job's size.
          Default 16. Each call uses a few seconds of CPU, but even a 2-CPU job
          finishes sooner making 16 at once than 4; lower it if a cluster hits
          the Compute API's rate limits.
        """
        if rodisk_max_parallel_calls < 1:
            raise ValueError("rodisk_max_parallel_calls must be at least 1")
        self.rodisk_max_parallel_calls = rodisk_max_parallel_calls
        self.file_handler_defaults = self.build_file_handler_defaults(
            parallel_download, download_connections, download_min_chunk, check_hash,
            allow_requester_pays
        )

        self.transfer_bucket = transfer_bucket
        if transfer_bucket is not None and self.transfer_bucket.startswith('gs://'):
            self.transfer_bucket = self.transfer_bucket[5:]

        self.backend = backend

        self.common = common

        self._local_dir = tempfile.TemporaryDirectory()
        self.local_dir = self._local_dir.name
        # FIXME: This doesn't actually make sense. Unless we assume staging_dir == mount_path, then transport.normpath gives an inaccurate mount_path
        with self.backend.transport() as transport:
            self.staging_dir = transport.normpath(staging_dir if staging_dir is not None else str(uuid4()))
            # if transport.isdir(self.staging_dir) and not force:
            #     raise FileExistsError("{} already exists. Supply force=True to override".format(
            #         self.staging_dir
            #     ))
        self.inputs = {} # {jobId: {inputName: [(handle type, handle value), ...]}}
        self.input_array_flag = {} # {jobId: {inputName: <bool: is this an array?>}}

        self.clean_on_exit = True
        self.project = project if project is not None else PROJECT
        self.token = token

        # will be removed
        self.local_download_size = {} # {jobId: size}

        self.localize_to_persistent_disk = localize_to_persistent_disk
        self.persistent_disk_type = persistent_disk_type
        # do not use common inputs when localizing to persistent disk
        if self.localize_to_persistent_disk:
            self.common = False
        self.use_scratch_disk = use_scratch_disk
        self.scratch_disk_type = scratch_disk_type
        self.scratch_disk_size = scratch_disk_size
        self.scratch_disk_name = scratch_disk_name
        self.scratch_disk_job_avoid = scratch_disk_job_avoid
        self.protect_disk = protect_disk

        self.files_to_copy_to_outputs = files_to_copy_to_outputs

        if move_to_bucket and not use_scratch_disk:
            raise ValueError("move_to_bucket moves a job's outputs off its scratch disk, so it needs use_scratch_disk")
        self.move_to_bucket = bool(move_to_bucket)
        self.move_to_bucket_expiry_days = move_to_bucket_expiry_days

        self.persistent_disk_dry_run = persistent_disk_dry_run

        self.cleanup_job_workdir = cleanup_job_workdir

        self.allow_requester_pays = allow_requester_pays

        self.bucket_upload_wait_tries = bucket_upload_wait_tries
        self.localization_expiry_days = localization_expiry_days
        # A mount held longer than the expiry window would otherwise have its own
        # lease -- and its data objects -- deleted out from under it, so the
        # heartbeat has to fire well inside that window. Fail here rather than as
        # a mid-run deletion.
        if bucketmount_heartbeat_seconds >= localization_expiry_days * 86400 / 4:
            raise ValueError(
              "bucketmount_heartbeat_seconds ({}) must be well inside the {}-day expiry window; "
              "content held by a long-running job would expire between beats."
              .format(bucketmount_heartbeat_seconds, localization_expiry_days)
            )
        self.bucketmount_heartbeat_seconds = bucketmount_heartbeat_seconds
        # How long before its expiry an object in a bucket is no longer used as it
        # is (bucket_renew_function): a few heartbeats. The check above keeps this
        # under three quarters of this localizer's own expiry.
        self.bucket_stale_margin = int(BUCKET_STALE_BEATS * bucketmount_heartbeat_seconds)

        self.controller_resolution = resolve_on_controller

        # to extract rodisk URLs if we want to re-use disk(s) downstream for
        # other tasks
        # jobId : { input : [RODISK URLs] }
        self.rodisk_paths = {}
        # {jobId: how many persistent disks the job attaches}: its own scratch
        # disk, and other jobs' scratch disks read-only. Orchestrator requests
        # them from Slurm (see DISK_GRES).
        self.attached_disks = {}

        # jobId : (bucket_prefix, region, upload plan), kept from job_setup_teardown so
        # a job can be settled on the controller without re-planning it
        self.bucket_plans = {}

        # will be removed
        self.disk_key = os.urandom(4).hex()
        local_download_dir = None
        self.local_download_dir = local_download_dir if local_download_dir is not None else '/mnt/canine-local-downloads/{}'.format(self.disk_key)
        self.requester_pays = {}

    def get_requester_pays(self, path: str) -> bool:
        """
        Returns True if the requested gs:// object or bucket resides in a
        requester pays bucket
        """
        if path.startswith('gs://'):
            path = path[5:]
        bucket = path.split('/')[0]
        if bucket not in self.requester_pays:
            command = 'gcloud storage buckets describe gs://{} --format="value(requester_pays)"'.format(bucket)
            # We check on the remote host because scope differences may cause
            # a requester pays bucket owned by this account to require
            # --billing-project on the controller. Better safe than sorry.
            #
            rc, sout, serr = self.backend.invoke(command)
            text = serr.read()
            if rc == 0:
                self.requester_pays[bucket] = (
                    b'requester pays bucket but no user project provided' in text
                    or sout.read().strip() == b'True'
                )
            else:
                # Try again ls-ing the object itself
                # sometimes permissions can disallow bucket inspection
                # (e.g. missing storage.buckets.get, as with many third-party
                # requester-pays buckets) but allow object inspection -- retry
                # regardless of why the describe call failed, not just on 404
                command = 'gcloud storage ls gs://{}'.format(path)
                rc, sout, serr = self.backend.invoke(command)
                text = serr.read()
                self.requester_pays[bucket] = b'requester pays bucket but no user project provided' in text
            if rc != 0 and b'404' in text:
                canine_logging.error(text.decode())
                raise subprocess.CalledProcessError(rc, command)
        return bucket in self.requester_pays and self.requester_pays[bucket]

    def get_object_size(self, path: str) -> int:
        """
        Returns the total number of bytes of the given gs:// object.
        If a directory is given, this will return the total space used by all objects in the directory
        """
        cmd = 'gcloud storage du -s {} {}'.format(
            '--billing-project={}'.format(self.project) if self.get_requester_pays(path) else '',
            path
        )
        rc, sout, serr = self.backend.invoke(cmd)
        check_call(cmd, rc, sout, serr)
        return int(sout.read().split()[0])

    @contextmanager
    def transport_context(self, transport: typing.Optional[AbstractTransport] = None) -> typing.ContextManager[AbstractTransport]:
        """
        Opens a file transport in the context.
        If an existing transport is provided, it is passed through
        If None (default) is provided, a new transport is opened, and closed after the context
        """
        with ExitStack() as stack:
            if transport is None:
                transport = stack.enter_context(self.backend.transport())
            yield transport

    def environment(self, location: str) -> typing.Dict[str, str]:
        """
        Returns environment variables relative to the given location.
        Location must be one of {"local", "remote"}
        """
        if location not in {"local", "remote"}:
            raise ValueError('location must be one of {"local", "remote"}')
        if location == 'local':
            return {
                'CANINE_ROOT': self.local_dir,
                'CANINE_COMMON': os.path.join(self.local_dir, 'common'),
                'CANINE_OUTPUT': os.path.join(self.local_dir, 'outputs'), #outputs/jobid/outputname/...files...
                'CANINE_JOBS': os.path.join(self.local_dir, 'jobs'),
            }
        elif location == "remote":
            return {
                'CANINE_ROOT': self.staging_dir,
                'CANINE_COMMON': os.path.join(self.staging_dir, 'common'),
                'CANINE_OUTPUT': os.path.join(self.staging_dir, 'outputs'), #outputs/jobid/outputname/...files...
                'CANINE_JOBS': os.path.join(self.staging_dir, 'jobs'),
            }

    def gs_dircp(self, src: str, dest: str, context: str, transport: typing.Optional[AbstractTransport] = None):
        """
        gs_copy for directories
        context must be one of {'local', 'remote'}, which specifies
        where the command should be run
        When uploading to gs://, the destination gs:// director does not have to exist
        When downloading from gs:// the destination directory does not have to exist,
        but its parent does
        """
        assert context in {'local', 'remote'}
        gs_obj = src if src.startswith('gs://') else dest
        if not dest.startswith('gs://'):
            # Download
            if context == 'remote':
                with self.transport_context(transport) as transport:
                    if not transport.exists(dest):
                        transport.makedirs(dest)
            else:
                if not os.path.exists(dest):
                    os.makedirs(dest)
        if not src.startswith('gs://'):
            # Upload
            # Fix empty dirs by touching a file
            # Won't fix nested directory structure containing empty dirs,
            # but it seems inefficient to walk and touch directories
            if context == 'remote':
                self.backend.invoke('touch {}/.canine_dir_marker'.format(src))
            else:
                subprocess.run(['touch', '{}/.canine_dir_marker'.format(src)])
        requester_pays = self.get_requester_pays(gs_obj)
        if requester_pays and not dest.startswith('gs://') and not self.allow_requester_pays:
            raise ValueError(f"{gs_obj} resides in a requester-pays bucket, but access to "
                              "requester-pays buckets is disabled (allow_requester_pays=False)")
        command = "CLOUDSDK_STORAGE_PARALLEL_COMPOSITE_UPLOAD_THRESHOLD=150M gcloud storage cp -r {} {} {}".format(
            '--billing-project={}'.format(self.project) if requester_pays else '',
            src,
            dest
        )
        if context == 'remote':
            # Invoke interactively
            rc, sout, serr = self.backend.invoke(command, True)
            check_call(command, rc, sout, serr)
        else:
            subprocess.check_call(command, shell=True)
        if not dest.startswith('gs://'):
            # Clean up .dir file
            if context == 'remote':
                self.backend.invoke('rm -f {}/*/.canine_dir_marker'.format(dest))
            else:
                subprocess.run(['rm', '-f', '{}/*/.canine_dir_marker'.format(dest)])

    def gs_copy(self, src: str, dest: str, context: str):
        """
        Copy a google storage (gs://) object
        context must be one of {'local', 'remote'}, which specifies
        where the command should be run
        When uploading to gs://, the destination gs:// directory does not have to exist
        When downloading from gs:// the destination parent directory must exist
        """
        assert context in {'local', 'remote'}
        gs_obj = src if src.startswith('gs://') else dest
        try:
            components = gs_obj[5:].split('/')
            bucket = _getblob_bucket(None, components[0], None)
            blobs = {
                blob.name
                for page in bucket.list_blobs(prefix='/'.join(components[1:]), fields='items/name,nextPageToken').pages
                for blob in page
            }
            if len([blob for blob in blobs if blob == '/'.join(components[1:])]) == 0:
                # This is a directory
                canine_logging.print("Copying directory:", gs_obj)
                return self.gs_dircp(src, os.path.dirname(dest), context)
        except:
            # If there is an exception, or the above condition is false
            # Procede as a regular gs_copy
            traceback.print_exc()

        requester_pays = self.get_requester_pays(gs_obj)
        if requester_pays and not dest.startswith('gs://') and not self.allow_requester_pays:
            raise ValueError(f"{gs_obj} resides in a requester-pays bucket, but access to "
                              "requester-pays buckets is disabled (allow_requester_pays=False)")
        command = "CLOUDSDK_STORAGE_PARALLEL_COMPOSITE_UPLOAD_THRESHOLD=150M gcloud storage cp {} {} {}".format(
            '--billing-project={}'.format(self.project) if requester_pays else '',
            src,
            dest
        )
        if context == 'remote':
            rc, sout, serr = self.backend.invoke(command, True)
            check_call(command, rc, sout, serr)
        else:
            subprocess.check_call(command, shell=True)

    def sendtree(self, src: str, dest: str, transport: typing.Optional[AbstractTransport] = None, exist_okay=False):
        """
        Transfers the given local folder to the given remote destination.
        Source must be a local folder, and destination must not exist
        """
        if isinstance(self.backend, LocalSlurmBackend):
            if exist_okay:
                canine_logging.warning("exist_okay not supported by LocalSlurmBackend")
            return shutil.copytree(src, dest)
        with self.transport_context(transport) as transport:
            if not os.path.isdir(src):
                raise ValueError("Not a directory: "+src)
            if transport.exists(dest) and not exist_okay:
                raise ValueError("Destination already exists: "+dest)
            dest = transport.normpath(dest)
            if self.transfer_bucket is not None:
                canine_logging.print("Transferring through bucket", self.transfer_bucket)
                path = os.path.join(str(uuid4()), os.path.basename(dest))
                self.gs_dircp(
                    src,
                    'gs://{}/{}'.format(self.transfer_bucket, path),
                    'local',
                    transport=transport
                )
                if not transport.isdir(os.path.dirname(dest)):
                    transport.makedirs(os.path.dirname(dest))
                try:
                    self.gs_dircp(
                        'gs://{}/{}'.format(self.transfer_bucket, path),
                        os.path.dirname(dest),
                        'remote',
                        transport=transport
                    )
                except:
                    canine_logging.print(
                        crayons.red("ERROR:", bold=True),
                        "Failed to download the data on the remote system."
                        "Your files are still saved in",
                        'gs://{}/{}'.format(self.transfer_bucket, path),
                        file=sys.stderr, type = "error"
                    )
                    raise
                cmd = "gcloud storage rm -r {} gs://{}/{}".format(
                    '--billing-project={}'.format(self.project) if self.get_requester_pays(self.transfer_bucket) else '',
                    self.transfer_bucket,
                    os.path.dirname(path),
                )
                canine_logging.info1(cmd)
                subprocess.check_call(
                    cmd,
                    shell=True
                )
            else:
                canine_logging.info1("Transferring directly over SFTP")
                transport.sendtree(src, dest)

    def receivetree(self, src: str, dest: str, transport: typing.Optional[AbstractTransport] = None, exist_okay=False):
        """
        Transfers the given remote folder to the given local destination.
        Source must be a remote folder, and dest must not exist
        """
        if isinstance(self.backend, LocalSlurmBackend):
            if exist_okay:
                canine_logging.warning("exist_okay not supported by LocalSlurmBackend")
            return shutil.copytree(src, dest)
        with self.transport_context(transport) as transport:
            if not transport.isdir(src):
                raise ValueError("Not a directory: "+src)
            if os.path.exists(dest) and not exist_okay:
                raise ValueError("Destination already exists: "+dest)
            dest = os.path.abspath(dest)
            if self.transfer_bucket is not None:
                canine_logging.print("Transferring through bucket", self.transfer_bucket)
                path = os.path.join(str(uuid4()), os.path.basename(dest))
                self.gs_dircp(
                    src,
                    'gs://{}/{}'.format(self.transfer_bucket, path),
                    'remote',
                    transport=transport
                )
                if not os.path.isdir(os.path.dirname(dest)):
                    os.makedirs(os.path.dirname(dest))
                try:
                    self.gs_dircp(
                        'gs://{}/{}'.format(self.transfer_bucket, path),
                        os.path.dirname(dest),
                        'local',
                        transport=transport
                    )
                except:
                    canine_logging.print(
                        crayons.red("ERROR:", bold=True),
                        "Failed to download the data on the local system."
                        "Your files are still saved in",
                        'gs://{}/{}'.format(self.transfer_bucket, path),
                        file=sys.stderr, type="error"
                    )
                    raise
                cmd = "gcloud storage rm -r {} gs://{}/{}".format(
                    '--billing-project={}'.format(self.project) if self.get_requester_pays(self.transfer_bucket) else '',
                    self.transfer_bucket,
                    os.path.dirname(path),
                )
                canine_logging.info1(cmd)
                subprocess.check_call(
                    cmd,
                    shell=True
                )
            else:
                canine_logging.info1("Transferring directly over SFTP")
                transport.receivetree(src, dest)

    def reserve_path(self, *args: typing.Any) -> PathType:
        """
        Takes any number of path components, relative to the CANINE_ROOT directory
        Returns a PathType object which can be used to view the path relative to
        local, compute, or controller contexts
        """
        return PathType(
            os.path.join(self.environment('local')['CANINE_ROOT'], *(str(component) for component in args)),
            os.path.join(self.environment('remote')['CANINE_ROOT'], *(str(component) for component in args)),
        )

    def build_manifest(self, transport: typing.Optional[AbstractTransport] = None) -> pd.DataFrame:
        """
        Returns the job output manifest from this pipeline.
        Builds the manifest if it does not exist
        """
        with self.transport_context() as transport:
            output_dir = transport.normpath(self.environment('remote')['CANINE_OUTPUT'])
            if not transport.isfile(os.path.join(output_dir, '.canine_pipeline_manifest.tsv')):
                script_path = self.backend.pack_batch_script(
                    'export CANINE_OUTPUTS={}'.format(output_dir),
                    'cat <(echo "jobId\tfield\tpattern\tpath") $CANINE_OUTPUTS/*/.canine_job_manifest > $CANINE_OUTPUTS/.canine_pipeline_manifest.tsv',
                    script_path=os.path.join(output_dir, 'manifest.sh')
                )
                check_call(
                    script_path,
                    *self.backend.invoke(os.path.abspath(script_path))
                )
                transport.remove(script_path)
            with transport.open(os.path.join(output_dir, '.canine_pipeline_manifest.tsv'), 'r') as r:
                return pd.read_csv(r, sep='\t', dtype='str').set_index(['jobId', 'field'])

    def delocalize(self, patterns: typing.Dict[str, str], output_dir: str = 'canine_output') -> typing.Dict[str, typing.Dict[str, str]]:
        """
        Delocalizes output from all jobs
        """
        # this seems to be crashing pipelines; since we don't use it anywhere,
        # let's disable it for now
        #self.build_manifest()
        self.receivetree(
            self.environment('remote')['CANINE_OUTPUT'],
            output_dir,
            exist_okay=True
        )
        output_files = {}
        for jobId in os.listdir(output_dir):
            start_dir = os.path.join(output_dir, jobId)
            if not os.path.isdir(start_dir):
                continue
            output_files[jobId] = {}
            for outputname in os.listdir(start_dir):
                dirpath = os.path.join(start_dir, outputname)
                if os.path.isdir(dirpath):
                    if outputname not in patterns:
                        warnings.warn("Detected output directory {} which was not declared".format(dirpath))
                    output_files[jobId][outputname] = glob.glob(os.path.join(dirpath, patterns[outputname]))

                    # if we're using a scratch disk, outputs should be RODISK
                    # objects for downstream tasks to mount, or bucket mounts if
                    # they were moved to a bucket. read symlinks to their URLs
                    if self.use_scratch_disk and outputname not in self.files_to_copy_to_outputs:
                        output_files[jobId][outputname] = [scratch_output_url(os.readlink(x)) for x in output_files[jobId][outputname]]
                elif outputname in {'stdout', 'stderr'} and os.path.isfile(dirpath):
                    output_files[jobId][outputname] = [dirpath]
        return output_files

    def get_destination_path(self, filename, transport, *destdir):
        basename = os.path.basename(os.path.abspath(filename))
        path = self.reserve_path(*destdir, basename)
        n = 2
        with self.transport_context(transport) as transport:
            while transport.exists(path.remotepath):
                if n == 2:
                    basename += "_2"
                else:
                    basename = re.sub(r"_\d+$", "_" + str(n), basename)
                n += 1
                path = self.reserve_path(*destdir, basename)

        return path

    def common_copy(self, url, transport):
        """
        The common/ file an earlier staging of this directory downloaded `url` to, from
        the gcloud manifest the downloads keep there (a row per attempt: Source,
        Destination as a file:// URL, and Result, OK once written). None if there is
        none, or it is gone.
        """
        manifest = self.reserve_path('common', '.gcloud_manifest')
        with self.transport_context(transport) as transport:
            if not transport.isfile(manifest.remotepath):
                return None
            with transport.open(manifest.remotepath, 'r') as fh:
                rows = list(csv.DictReader(fh))
            for row in rows:
                if row.get("Source") == url and row.get("Result") == "OK":
                    copy = self.reserve_path('common', os.path.basename(row["Destination"]))
                    if transport.isfile(copy.remotepath):
                        return copy
        return None

    def pick_common_inputs(self, inputs: typing.Dict[str, typing.Dict[str, str]], overrides: typing.Dict[str, typing.Optional[str]], transport: typing.Optional[AbstractTransport] = None) -> typing.Dict[str, str]:
        """
        Scans input configuration and overrides to choose inputs which should be treated as common,
        namely URLs common to all job shards that should only be localized once
        on the controller node, rather than multiple times for each shard on
        worker nodes.
        Returns the dictionary of common inputs {input path: common path}
        """
        with self.transport_context(transport) as transport:
            common_inputs = {}
            seen = set()

            # 1. scan for any duplicate values across inputs
            for jobId, values in inputs.items():
                # noop; this shard was avoided
                if values is None:
                    continue

                for arg, paths in values.items():
                    paths = [paths] if not isinstance(paths, list) else paths
                    if arg not in overrides:
                        for p in paths:
                            fh = file_handlers.get_file_handler(
                                p, project = self.project, token = self.token,
                                **self.file_handler_defaults
                            )

                            # only pick common inputs that are URLs; it does not
                            # save time for any other input types, and only leads
                            # to complications down the road.
                            if fh.localization_mode != "url":
                                continue

                            # if hash has already been precomputed, use it
                            # this will be the case if FileType objects are 
                            # given directly to Canine, and then expanded by
                            # adapter into dense non-ragged job arrays
                            if fh._hash is not None:
                                if fh.hash in seen:
                                    common_inputs[fh.hash] = fh
                                seen.add(fh.hash)

                            # otherwise, use filename: dense job arrays would
                            # require hashing everything
                            else:
                                if fh.path in seen:
                                    common_inputs[fh.path] = fh
                                seen.add(fh.path)

            # 2. if any of these duplicate values can be immediately localized,
            #    do it, and mark them as localized so that subsequent functions
            #    won't touch them
            common_dests = {} # original path -> FileType object
            for file_handler in common_inputs.values():
                path = file_handler.path
                # this path is either a URL that we know how to download, or
                # a local path
                if file_handler.localization_mode in {"url", "local"}:
                    # a URL an earlier staging of this directory already downloaded is
                    # reused: gcloud skips a source its manifest lists as completed,
                    # so a copy under a new name would never be written
                    dest_path = self.common_copy(path, transport) if file_handler.localization_mode == "url" else None
                    reused = dest_path is not None
                    if not reused:
                        dest_path = self.get_destination_path(
                          path,
                          transport,
                          'common'
                        )

                    try:
                        if not reused:
                            self.localize_file(file_handler, dest_path, transport=transport)

                        # this is now a regular file, residing at dest_path.remotepath
                        common_dests[path] = file_handlers.HandleRegularFile(dest_path.remotepath)
                        common_dests[path].localized_path = dest_path.remotepath
                        # copy over hash if it's been precomputed
                        if file_handler._hash is not None:
                            common_dests[path]._hash = file_handler._hash
                    except:
                        canine_logging.error("Unknown error localizing common file {}".format(path))
                        raise
            return common_dests

    def finalize_staging_dir(self, jobs: typing.Iterable[str], transport: typing.Optional[AbstractTransport] = None) -> str:
        """
        Finalizes the staging directory by building any missing directory trees
        (such as those dropped during transfer for being empty).
        Returns the absolute path of the remote staging directory on the controller node.
        """
        controller_env = self.environment('remote')
        with self.transport_context(transport) as transport:
            if not transport.isdir(controller_env['CANINE_COMMON']):
                transport.mkdir(controller_env['CANINE_COMMON'])
            if not transport.isdir(controller_env['CANINE_JOBS']):
                transport.mkdir(controller_env['CANINE_JOBS'])
            if len(jobs) and not transport.isdir(controller_env['CANINE_OUTPUT']):
                transport.mkdir(controller_env['CANINE_OUTPUT'])
            return self.staging_dir

    def prepare_job_inputs(self, jobId: str, job_inputs: typing.Dict[str, str], common_dests: typing.Dict[str, str], overrides: typing.Dict[str, typing.Optional[str]], transport: typing.Optional[AbstractTransport] = None):
        """
        Prepares job-specific inputs.
        Fills self.inputs[jobId] with file_handler objects for each input
        """

        def handle_input(value, mode):
            nonlocal transport
            
            ## if input is a string, convert it to the appropriate FileType object
            if isinstance(value, str):
                value = file_handlers.get_file_handler(
                    value, project = self.project, token = self.token,
                    **self.file_handler_defaults
                )
            else:
                assert isinstance(value, file_handlers.FileType)

            # if user overrode the handling mode, make sure it's compatible
            # with the file type
            if mode is not False: 
                # user wants to stream a URL, rather than download it
                if mode == 'stream' and value.localization_mode != "stream":
                    # if handler itself does not have localization_mode == "stream",
                    # check if we can stream this, by seeing if any subclasses
                    # implement localization_mode == "stream"
                    stream_subclass = None
                    for subcls in value.__class__.__subclasses__():
                        if subcls.localization_mode == "stream":
                            stream_subclass = subcls
                            break # we assume that only one subclass implements streaming
                    if stream_subclass is None:
                        raise ValueError(f"Input type {value.__class__.__name__} cannot be streamed!")

                    # monkey patch the stream subclass to replace its parent
                    value.__class__ = stream_subclass

                    return value

                # user wants to treat this path as a string literal
                elif mode is None or mode == 'null' or mode == 'string':
                    return file_handlers.StringLiteral(value.path)

            # common file has already been localized and handling mode has not
            # been overridden; we can thus return its file handler object
            # created during pick_common_inputs()
            if value.path in common_dests:
                return common_dests[value.path]

            # otherwise, return whatever file type was inferred
            return value

        if 'CANINE_JOB_ALIAS' in job_inputs and 'CANINE_JOB_ALIAS' not in overrides:
            overrides['CANINE_JOB_ALIAS'] = None
        self.inputs[jobId] = {}
        self.input_array_flag[jobId] = {}
        for arg, value in job_inputs.items():
            mode = overrides[arg] if arg in overrides else False
            self.input_array_flag[jobId][arg] = isinstance(value, list)
            value = [value] if not self.input_array_flag[jobId][arg] else value

            self.inputs[jobId][arg] = [None]*len(value)

            for i, v in enumerate(value):
                self.inputs[jobId][arg][i] = handle_input(v, mode)

    @staticmethod
    def build_file_handler_defaults(parallel_download, download_connections,
                                    download_min_chunk, check_hash,
                                    allow_requester_pays=False):
        """
        Options handed to every file handler this localizer constructs.

        A per-input value in extra_args wins over these. check_hash is only included when
        it was actually set: forwarding False by default would sit alongside an input's own
        check_md5=True and look like contradictory flags, which is treated as a caller bug
        and raises.

        allow_requester_pays arrives here rather than being passed at each call site.
        Both branches' versions of those call sites carried a `TODO: pass through other
        file handler arguments here`; this is that pass-through, so the next option is
        added in one place instead of two that can drift.
        """
        defaults = {
            "parallel_download": parallel_download,
            "download_connections": download_connections,
            "download_min_chunk": download_min_chunk,
            "allow_requester_pays": allow_requester_pays,
        }
        if check_hash is not None:
            defaults["check_hash"] = check_hash
        return defaults

    @staticmethod
    def staged_script_source(name):
        return os.path.join(os.path.dirname(__file__), name)

    @staticmethod
    def copy_staged_scripts(staging_root):
        """
        Copy the staged scripts into `staging_root`, preserving the executable bit.

        copyfile copies contents only, so debug.sh and parallel_download.py would land
        non-executable even though both are committed 0755, and the staged copy is
        invoked directly. The mode is therefore restored explicitly.

        Note it is copyfile plus an explicit chmod rather than shutil.copy: copy calls
        copymode internally, i.e. it chmods outside our control. On a mount that cannot
        represent an exec bit (gcsfuse cannot at all; NFS root_squash may refuse the
        call) that raises and fails localization -- which is the opposite of what is
        wanted here. Doing the chmod ourselves lets a refusal degrade to the
        `python3 <path>` invocation, which is always available.
        """
        for script in STAGED_SCRIPTS:
            source = AbstractLocalizer.staged_script_source(script)
            destination = os.path.join(staging_root, script)
            shutil.copyfile(source, destination)
            if os.stat(source).st_mode & stat.S_IXUSR:
                try:
                    os.chmod(destination, 0o755)
                except OSError as e:
                    canine_logging.warning(
                        "Could not make {} executable ({}); it will be invoked via "
                        "python3 instead.".format(destination, e)
                    )

    @staticmethod
    def _disk_resize_daemon_lines(
      disk_kind: str,
      poll_interval_sec: int = 10,
      min_free_pct: int = 30,
      headroom_sec: int = 0,
      grow_pct: int = 160,
      min_grow_gb: int = 0,
      max_grow_gb: int = 0,
    ) -> typing.List[str]:
        """
        Emit the shell lines that write and background a disk-autoresize daemon on
        the compute node.

        The daemon grows the disk when either trigger fires:
          * free space falls below `min_free_pct`, or
          * (only when `headroom_sec` > 0) the observed write rate projects the disk
            filling within `headroom_sec` seconds.

        The rate trigger exists for the localization disk. Parallel download streams
        can consume 30% of a 100GB disk in ~15s, comparable to one poll interval plus
        a control-plane resize, so a free-percentage trigger alone loses the race.
        `min_grow_gb`/`max_grow_gb` (0 = unset) bound each step: the localization disk
        persists as a RODISK for downstream tasks, so overshoot is a permanent storage
        cost and it is better to resize repeatedly than to over-provision once.

        It also records the most space it has seen used on the disk, in MB, in
        `$CANINE_JOB_ROOT/.<disk_kind>_disk_peak_used_mb`: what the job needed,
        to size the disk from the start next time. A requeued job carries on from
        the recorded value, so it covers every attempt on the disk. Sampled each
        poll, so a peak shorter than a poll can be missed.

        The heredoc is deliberately unquoted (`<<EOF`) so that GCP_DISK_NAME and
        GCP_TSNT_DISKS_DIR are baked in at file-write time: they are plain shell
        assignments rather than exports (see the localization_script preamble above),
        so a backgrounded child `bash` would not inherit them. Everything the daemon
        evaluates at run time is therefore escaped as `\\$`.
        """
        return [
          'cat <<EOF > $CANINE_JOB_ROOT/.diskresizedaemon.sh',
          'DISK_DIR=$GCP_TSNT_DISKS_DIR/$GCP_DISK_NAME',
          'POLL={}'.format(poll_interval_sec),
          'MIN_FREE_PCT={}'.format(min_free_pct),
          'HEADROOM_SEC={}'.format(headroom_sec),
          'GROW_PCT={}'.format(grow_pct),
          'MIN_GROW_GB={}'.format(min_grow_gb),
          'MAX_GROW_GB={}'.format(max_grow_gb),
          'PREV_FREE_MB=-1',
          'PEAK_FILE=$CANINE_JOB_ROOT/.' + disk_kind + '_disk_peak_used_mb',
          'PEAK_MB=\$(cat \$PEAK_FILE 2> /dev/null)',
          '[[ \$PEAK_MB =~ ^[0-9]+\$ ]] || PEAK_MB=0',
          'while true; do',
          '  sleep \$POLL',
          '  if ! mountpoint "\$DISK_DIR" &> /dev/null; then',
          '    echo "No disk mounted to \$DISK_DIR" >&2',
          '    PREV_FREE_MB=-1',
          '    continue',
          '  fi',
          '  TOTAL_MB=\$(df -B1M "\$DISK_DIR" | awk \'NR == 2 { print int(\$3 + \$4) }\')',
          '  FREE_MB=\$(df -B1M "\$DISK_DIR" | awk \'NR == 2 { print int(\$4) }\')',
          '  if [[ -z \$TOTAL_MB || \$TOTAL_MB -le 0 ]]; then continue; fi',
          '  if [[ \$((TOTAL_MB - FREE_MB)) -gt \$PEAK_MB ]]; then',
          '    PEAK_MB=\$((TOTAL_MB - FREE_MB))',
          '    echo \$PEAK_MB > \$PEAK_FILE.tmp && mv \$PEAK_FILE.tmp \$PEAK_FILE',
          '  fi',
          '  NEED_RESIZE=0; REASON=; RATE_MB_S=0',
          '  if [[ \$((100*FREE_MB/TOTAL_MB)) -lt \$MIN_FREE_PCT ]]; then',
          '    NEED_RESIZE=1; REASON="free space below \${MIN_FREE_PCT}%"',
          '  fi',
          '  if [[ \$HEADROOM_SEC -gt 0 && \$PREV_FREE_MB -ge 0 ]]; then',
          '    DELTA_MB=\$((PREV_FREE_MB - FREE_MB))',
          '    if [[ \$DELTA_MB -gt 0 ]]; then',
          '      RATE_MB_S=\$((DELTA_MB / POLL))',
          # guarded as a nested if, not `&&` inside [[ ]]: arithmetic expansion happens
          # during word expansion, before [[ short-circuits, so an inline
          # $((FREE_MB / RATE_MB_S)) would still divide by zero
          '      if [[ \$RATE_MB_S -gt 0 ]]; then',
          '        ETA_SEC=\$((FREE_MB / RATE_MB_S))',
          '        if [[ \$ETA_SEC -lt \$HEADROOM_SEC ]]; then',
          '          NEED_RESIZE=1; REASON="projected full in \${ETA_SEC}s at \${RATE_MB_S}MB/s"',
          '        fi',
          '      fi',
          '    fi',
          '  fi',
          '  PREV_FREE_MB=\$FREE_MB',
          '  if [[ \$NEED_RESIZE -eq 1 ]]; then',
          '    TOTAL_GB=\$(( (TOTAL_MB + 1023) / 1024 ))',
          # Steps are sized from the disk, not its filesystem, which reports less
          # than the disk's size, and less still if a resize grew the disk but was
          # interrupted (e.g. by preemption) before resize2fs. GCE rejects a size
          # that isn't larger than the disk's, so sizing from the filesystem could
          # then never grow it; growing the filesystem to the disk comes first.
          '    DEV=/dev/disk/by-id/google-${GCP_DISK_NAME}',
          '    DISK_B=\$(sudo blockdev --getsize64 \$DEV 2> /dev/null)',
          '    DISK_GB=\$(( \${DISK_B:-0} / 1073741824 ))',
          '    if [[ \$DISK_GB -le 0 ]]; then DISK_GB=\$TOTAL_GB; fi',
          '    FS_GB=\$(sudo dumpe2fs -h \$DEV 2> /dev/null | awk -F: \'/^Block count/ { c = \$2 } /^Block size/ { s = \$2 } END { if (c && s) print int(c * s / 1073741824) }\')',
          '    if [[ -n \$FS_GB && \$DISK_GB -gt \$FS_GB ]] && sudo resize2fs \$DEV; then',
          '      echo "' + disk_kind + ' disk $GCP_DISK_NAME: \$REASON (\${FREE_MB}MB free of \${TOTAL_MB}MB); filesystem grown from \${FS_GB}GB to the disk size, \${DISK_GB}GB" >&2',
          '      PREV_FREE_MB=-1',
          '      continue',
          '    fi',
          '    NEW_GB=\$(( DISK_GB * GROW_PCT / 100 ))',
          '    if [[ \$RATE_MB_S -gt 0 && \$HEADROOM_SEC -gt 0 ]]; then',
          '      RATE_GB=\$(( DISK_GB + (RATE_MB_S * HEADROOM_SEC + 1023) / 1024 ))',
          '      if [[ \$RATE_GB -gt \$NEW_GB ]]; then NEW_GB=\$RATE_GB; fi',
          '    fi',
          '    if [[ \$MIN_GROW_GB -gt 0 && \$((NEW_GB - DISK_GB)) -lt \$MIN_GROW_GB ]]; then NEW_GB=\$((DISK_GB + MIN_GROW_GB)); fi',
          '    if [[ \$MAX_GROW_GB -gt 0 && \$((NEW_GB - DISK_GB)) -gt \$MAX_GROW_GB ]]; then NEW_GB=\$((DISK_GB + MAX_GROW_GB)); fi',
          '    echo "' + disk_kind + ' disk $GCP_DISK_NAME: \$REASON (\${FREE_MB}MB free of \${TOTAL_MB}MB); resizing \${DISK_GB}GB -> \${NEW_GB}GB" >&2',
          '    if gcloud_exp_backoff compute disks resize $GCP_DISK_NAME --quiet --zone $CANINE_NODE_ZONE --size \$NEW_GB; then',
          '      sudo resize2fs /dev/disk/by-id/google-${GCP_DISK_NAME}',
          '    else',
          '      echo "' + disk_kind + ' disk $GCP_DISK_NAME: resize failed; retrying next poll" >&2',
          '    fi',
          '    PREV_FREE_MB=-1',
          '  fi',
          'done',
          'EOF',
          'set +e; bash $CANINE_JOB_ROOT/.diskresizedaemon.sh &',
          'echo $! > $CANINE_JOB_ROOT/.diskresizedaemon_pid',
          'set -e',
        ]

    # A job's read-only disks are attached, and detached, by concurrent gcloud
    # calls. GCE works through one VM's attach/detach calls roughly in turn, but
    # concurrent calls still finish sooner: 120 disks on one VM (2026-10-30) took
    # about 780 s to attach one call at a time, 373 s 4 at once, 252 s 8 at
    # once and 165 s 16 at once (detach: 272, 182 and 120 s). A call waits its
    # turn, so a single call can take far longer than it does alone (up to 53 s
    # seen); RODISK_CALL_TIMEOUT allows for that, and still catches a hung call.
    RODISK_CALL_TIMEOUT = 120

    def rodisk_parallel_calls(self):
        """
        Shell lines setting CANINE_RODISK_CALLS: how many attach/detach calls to
        make at once, rodisk_max_parallel_calls, whatever the job's size: the
        jobs with the most disks to attach, like a MarkDuplicates gathering
        every BWA shard, may have only 2 CPUs.
        """
        return ["CANINE_RODISK_CALLS={}".format(self.rodisk_max_parallel_calls)]

    def rodisk_attach(self):
        """
        Shell lines that attach every read-only disk (CANINE_RODISK_1..N) not
        already attached, CANINE_RODISK_CALLS at a time. Each disk's gcloud
        output goes to ${CANINE_RODISK_DIAG_DIR}/<disk>, for the mount loop's
        error messages. As when they were attached one at a time:
        - another job may be attaching the same disk, so a failed attach isn't
          an error here; the mount loop fails if the device never appears;
        - but quota exhaustion (gcloud exit 5) or a hung attach (timeout's 124)
          requeues the job (exit 5).
        """
        return self.rodisk_parallel_calls() + [
          "CANINE_RODISK_DIAG_DIR=$(mktemp -d)",
          "for i in $(seq ${CANINE_N_RODISKS}); do",
          "  CANINE_RODISK=CANINE_RODISK_${i}",
          "  [[ -e /dev/disk/by-id/google-${!CANINE_RODISK} ]] || echo ${!CANINE_RODISK}",
          "done | xargs -r -P $CANINE_RODISK_CALLS -I {{}} bash -c 'timeout -k 30 {t} gcloud compute instances attach-disk \"$0\" --zone \"$1\" --disk \"$2\" --device-name \"$2\" --mode ro >> \"$3/$2\" 2>&1; ec=$?; [[ $ec == 5 || $ec == 124 ]] && exit 1 || exit 0' \"$CANINE_NODE_NAME\" \"$CANINE_NODE_ZONE\" {{}} \"$CANINE_RODISK_DIAG_DIR\" || {{ echo 'ERROR: attaching read-only disks hit a quota limit or timed out; retrying.' >&2; exit 5; }}".format(
            t = self.RODISK_CALL_TIMEOUT),
        ]

    def rodisk_detach(self):
        """
        Shell lines that detach the read-only disks named in the
        CANINE_RODISKS_TO_DETACH array, CANINE_RODISK_CALLS at a time. A failed
        detach is logged with gcloud's output, and isn't fatal.
        """
        return self.rodisk_parallel_calls() + [
          'if [ ${#CANINE_RODISKS_TO_DETACH[@]} -gt 0 ]; then',
          '  printf "%s\\n" "${{CANINE_RODISKS_TO_DETACH[@]}}" | xargs -P $CANINE_RODISK_CALLS -I {{}} bash -c \'out=$(timeout -k 30 {t} gcloud compute instances detach-disk "$0" --zone "$1" --disk "$2" 2>&1) && echo "Unmounted $2" >&2 || echo "Error detaching disk $2 (exit $?): $out" >&2\' "$CANINE_NODE_NAME" "$CANINE_NODE_ZONE" {{}}'.format(
            t = self.RODISK_CALL_TIMEOUT),
          'fi',
        ]

    @staticmethod
    def _scratch_disk_provenance_lines(disk_dir):
        """
        Shell lines that record, at the root of a scratch disk (disk_dir, a
        shell expression), the root of the job writing to it: its task's
        directory and shard, <task dir>/jobs/<shard>. Whatever later reads the
        disk, e.g. to copy its files elsewhere, can tell where they came from.
        """
        return [
          'echo "$CANINE_JOB_ROOT" > {}/{}'.format(disk_dir, SCRATCH_DISK_PROVENANCE),
        ]

    def create_persistent_disk(self,
      file_paths_arrays: typing.Dict[str, typing.List[file_handlers.FileType]] = {},
      disk_name: str = None,
      disk_size: int = 0,
      dry_run = False,
      moved_marker = None
    ):
        """
        Generates the commands to (i) create and (ii) destroy a persistent disk.
        If a dict of inputs -> [FileTypes] is provided, disk will be named
        according to the FileType hashes, and sized according to the filesizes.
        moved_marker: for a scratch disk under move_to_bucket, the file
        delocalization.py writes once it has moved the job's outputs off the
        disk; if it's there when the job succeeded, the disk is deleted rather
        than labelled finished.
        """
        is_scratch_disk = len(file_paths_arrays) == 0
        #
        # if we already have files in mind to localize
        if not is_scratch_disk:
            # flatten file_paths dict
            # for non-array inputs, { inputName : path }
            # disambiguate array inputs with numerical suffix, e.g. { inputName + "_0" : path }
            file_paths = []
            for k, v in file_paths_arrays.items(): 
                n_suff = 0
                for x in v:
                    file_paths.append([k, n_suff, x.path, x.hash, x.size, not (isinstance(x, file_handlers.StringLiteral) or isinstance(x, file_handlers.HandleRODISKURL or x.localization_mode == "stream")), isinstance(x, file_handlers.HandleRODISKURL)])
                    n_suff += 1

            ## Create dataframe of files' attributes
            F = pd.DataFrame(file_paths, columns = ["input", "array_idx", "path", "hash", "size", "localize", "rdpassthru"])
            F["file_basename"] = F["path"].apply(os.path.basename)

            ## if there are no files to localize, throw an error
            if len(F) > 0 and (~(F["localize"] | F["rdpassthru"])).all():
                raise ValueError("You requested to localize files to disk, but no localizable inputs were given:\n{}\nInputs must be valid local paths or supported remote URLs.".format(", ".join([f"{input} : \"{path}\"" for _, path, input in F[["path", "input"]].itertuples()])))

            ## if some files cannot be localized, throw a warning
            if (~(F["localize"] | F["rdpassthru"])).any():
                canine_logging.warning("You requested to localize files to disk, but some inputs cannot be localized. Inputs must be valid local paths or supported remote URLs. The following inputs will be skipped:\n{}".format(", ".join([f"{input} : \"{path}\"" for _, path, input in F.loc[~(F["localize"] | F["rdpassthru"]), ["path", "input"]].itertuples()])))

            ## handle special case if we are only passing through rodisk URLs; this is like a dry run
            if F["rdpassthru"].any() and not F["localize"].any():
                return None, [], [], F.loc[F["rdpassthru"], :].groupby("input")["path"].agg(list).to_dict()

            ## Disk name is determined by input names, files' basenames, and hashes
            disk_name = "canine-" + \
              file_handlers.hash_set(set(
                F.loc[F["localize"], "input"] + "_" + \
                F.loc[F["localize"], "file_basename"] + "_" + \
                F.loc[F["localize"], "hash"]
              ))

            canine_logging.info1("Disk name is {}".format(disk_name))

            ## create RODISK URLs for files being localized to disk
            F["disk_path"] = F["path"]
            F.loc[F["localize"], "disk_path"] = "rodisk://" + disk_name + "/" + F.loc[F["localize"], ["input", "file_basename"]].apply(lambda x: "/".join(x), axis = 1)

            ## Calculate disk size
            disk_size = F.loc[F["localize"], "size"].sum()
            #There used to be a bug here: Note that GB is 10^9, while gibibyte is 2^30, so when 
            #a disk is allocated in google cloud, the size is in GB. So, don't divide the size by
            #0.95*2**30 (as was done before) but instead with 0.95*10**9
            disk_size = max(10, 1 + int(disk_size / (0.95*10**9))) # bytes -> gigabytes (not gibibytes) with 5% safety margin

            ## Save RODISK paths for subsequent use by downstream tasks
            rodisk_paths = F.loc[F["localize"], :].groupby("input")["disk_path"].agg(list).to_dict()

            # if we are passing through any rodisk paths, add them to the rodisk_paths dict
            if F["rdpassthru"].any():
                rodisk_paths = {**rodisk_paths, **F.loc[F["rdpassthru"], :].groupby("input")["path"].agg(list).to_dict()}

        #
        # otherwise, we create a blank disk with a given name (if specified),
        # otherwise random
        else:
            disk_name = "canine-scratch-{}".format(disk_name if disk_name is not None else os.urandom(4).hex())
            disk_size = max(10, disk_size)
            rodisk_paths = None

        ## this is a dry run (i.e., don't actually make disk, just return paths)
        if dry_run:
            return None, [], [], rodisk_paths

        ## mount prefix
        mount_prefix = "/mnt/rwdisks"
        disk_mountpoint = mount_prefix + "/" + disk_name

        ## Check if the disk already exists
        # resolved here rather than at import time so that importing canine does
        # not require a discoverable zone; once outside the retry loop so the
        # backoff path doesn't re-query the metadata server on every iteration
        zone = get_default_gcp_zone()
        disk_client = gcloud_disk_client()
        disk_exists = False
        backoff = 60 + random.randint(0, 10)
        while True:
            try:
                disk_attrs = disk_client.get(disk = disk_name, zone = zone, project = PROJECT)
                disk_exists = True
                break
            except google.api_core.exceptions.NotFound:
                break
            except google.api_core.exceptions.Forbidden as e:
                # trigger exponential backoff if quota exceeded
                if "Quota exceeded" in e.message:
                    time.sleep(backoff)
                    backoff *= 2
                    if backoff > 1200:
                        raise RuntimeError("Persistent disk {} cannot be queried due to gcloud quota limit.".format(disk_name))

        # disk exists
        if disk_exists:
            # disk has been finalized
            if "finished" in disk_attrs.labels:
                canine_logging.info1("Found existing disk {}".format(disk_name))

                # no additional localization or teardown commands necessary
                # if this is a localization disk, inputs will be transformed into
                # rodisk *inputs*, whose localization commands to mount will
                # be handled downstream
                # if this is a scratch disk, it will be mounted read-only, and
                # the script will be skipped
                return disk_mountpoint, [], [], (rodisk_paths if not is_scratch_disk else "rodisk://" + disk_name)
            
            # check if disk is currently being built by another instance; notify user
            elif len(disk_attrs.users):
                canine_logging.info1("Persistent disk {} is already being constructed by another instance; waiting to finalize ...".format(disk_name))
                # blocking will happen automatically in localization script

            # disk has not been finalized; finish it
            else:
                canine_logging.info1("Resuming creation of persistent disk {}".format(disk_name))

        # disk does not exist; create it
        else: 
            canine_logging.info1("Creating new persistent disk {}".format(disk_name))

        ## Generate disk creation script
        localization_script = [
            'set -eux',
            'GCP_DISK_NAME={}'.format(disk_name), # TODO: save these as exports that get sourced in setup.sh
            'GCP_DISK_SIZE={}'.format(disk_size),
            'GCP_TSNT_DISKS_DIR={}'.format(mount_prefix),

            'echo "Saving outputs to scratch disk ${GCP_DISK_NAME}" >&2' if is_scratch_disk else 'echo "Localizing inputs to cache disk ${GCP_DISK_NAME} (${GCP_DISK_SIZE}GB)" >&2',

            ## create disk
            'if ! gcloud compute disks describe "${GCP_DISK_NAME}" --zone ${CANINE_NODE_ZONE}; then',
            'gcloud compute disks create "${GCP_DISK_NAME}" --size "${GCP_DISK_SIZE}GB" --type pd-standard --zone "${CANINE_NODE_ZONE}" --labels wolf=canine',
            'fi',

            ## if this is a scratch disk, label it as such
            'gcloud compute disks add-labels "${GCP_DISK_NAME}" --zone "$CANINE_NODE_ZONE" --labels scratch=yes' if is_scratch_disk else '',

            ## attach as read-write, using same device-name as disk-name
            'if [[ ! -e /dev/disk/by-id/google-${GCP_DISK_NAME} ]]; then',
            'gcloud compute instances attach-disk "$CANINE_NODE_NAME" --zone "$CANINE_NODE_ZONE" --disk "$GCP_DISK_NAME" --device-name "$GCP_DISK_NAME" || { [ $? == 5 ] && exit 5 || true; }',
            'fi',

            ## wait for disk to attach, with exponential backoff up to 2 minutes
            'DELAY=1',
            'while [ ! -b /dev/disk/by-id/google-${GCP_DISK_NAME} ]; do',
              ## check if disk is being created by _another_ instance (grep -qv $CANINE_NODE_NAME)
              'if gcloud compute disks describe $GCP_DISK_NAME --zone $CANINE_NODE_ZONE --format "csv(users)[no-heading]" | grep \'^http\' | grep -qv "$CANINE_NODE_NAME"\'$\'; then',
                'echo "ERROR: Disk being created by another instances. Will retry when finished." >&2',
                'exit 5', # cause task to be requeued
              'fi',
              # TODO: what if the task exited on the other
              #       instance without running the teardown script
              #       (e.g. task was cancelled), in which case we'd want to forcibly
              #       detach the disk from the other instance
              #       are there any scenarios in which this would be a bad idea?

              ## if disk is not being created by another instance, it might just be taking a bit to attach. give it a chance to appear in /dev
              '[ $DELAY -gt 128 ] && { echo "ERROR: Exceeded timeout trying to attach disk" >&2; exit 5; } || :',
              'sleep $DELAY; ((DELAY *= 2))',

              # try attaching again if delay has exceeded 8 seconds
              # if disk has attached successfully according to GCP, but disk doesn't appear in /dev,
              # this means that the node is bad
              'if [ $DELAY -gt 8 ]; then',
                'gcloud compute instances attach-disk "$CANINE_NODE_NAME" --zone "$CANINE_NODE_ZONE" --disk "$GCP_DISK_NAME" --device-name "$GCP_DISK_NAME" || :',
                'if gcloud compute disks describe $GCP_DISK_NAME --zone $CANINE_NODE_ZONE --format "csv(users)[no-heading]" | grep \'^http\' | grep -q $CANINE_NODE_NAME\'$\' && [ ! -b /dev/disk/by-id/google-${GCP_DISK_NAME} ]; then',
                  'sudo touch /.fatal_disk_issue_sentinel',
                  'echo "ERROR: Node cannot attach disk; node is likely bad. Tagging for deletion. Will retry localization on another node." >&2',
                  'exit 5',
                'fi',
              'fi',
            'done',

            ## format disk
            'if [[ $(sudo blkid -o value -s TYPE /dev/disk/by-id/google-${GCP_DISK_NAME}) != "ext4" ]]; then',
            'sudo mkfs.ext4 -m 0 -E lazy_itable_init=0,lazy_journal_init=0,discard /dev/disk/by-id/google-${GCP_DISK_NAME}',
            'fi',
            read_ahead_line('/dev/disk/by-id/google-"${GCP_DISK_NAME}"', WRITTEN_DISK_READ_AHEAD_SECTORS),

            ## mount
            'if [[ ! -d "$GCP_TSNT_DISKS_DIR/$GCP_DISK_NAME" ]]; then',
            'sudo mkdir -p "$GCP_TSNT_DISKS_DIR/$GCP_DISK_NAME"',
            'fi',
            'if ! mountpoint -q "$GCP_TSNT_DISKS_DIR/$GCP_DISK_NAME"; then',
            # a disk resumed from a node that stopped without unmounting it (a
            # preemption) has its ext4 journal replayed as it mounts, which can
            # take longer than a minute; at 30 s the timeout gave up while the
            # kernel went on to mount it, and the job failed (exit 124). A mount
            # that finishes after the timeout still counts.
            'sudo timeout -k 30 {} mount -o discard,defaults /dev/disk/by-id/google-"${{GCP_DISK_NAME}}" "$GCP_TSNT_DISKS_DIR/$GCP_DISK_NAME" || mountpoint -q "$GCP_TSNT_DISKS_DIR/$GCP_DISK_NAME"'.format(SCRATCH_DISK_MOUNT_TIMEOUT_S),
            'sudo chown $(id -u):$(id -g) "${GCP_TSNT_DISKS_DIR}/${GCP_DISK_NAME}"',
            'sudo chmod 774 "${GCP_TSNT_DISKS_DIR}/${GCP_DISK_NAME}"',
            'fi',
            ## grow the filesystem to the disk, if an earlier attempt's resize grew
            ## the disk but was interrupted before resize2fs (a no-op otherwise)
            'sudo resize2fs /dev/disk/by-id/google-"${GCP_DISK_NAME}" || :',

            ## lock the disk
            # will be unlocked during teardown script (or if script crashes). this
            # is a way of other processes surveying if this is a hanging disk.
            'flock -os "$GCP_TSNT_DISKS_DIR/$GCP_DISK_NAME" sleep infinity & echo $! >> ${CANINE_JOB_INPUTS}/.scratchdisk_lock_pids',
        ] + (self._scratch_disk_provenance_lines('"$GCP_TSNT_DISKS_DIR/$GCP_DISK_NAME"') if is_scratch_disk else [])

        # Disks dynamically resize as they get full.
        #
        # Scratch disks have always done this. The *localization* disk needs it too:
        # it is sized from `disk_size` above with only a 5% margin, and that estimate
        # comes from GCS `size` metadata — which for an object stored with
        # `Content-Encoding: gzip` is the *stored, compressed* byte count, while
        # `gcloud storage cp` writes the object back out decompressed. Genomics text
        # (VCF/BED/GTF/FASTA) routinely compresses 4-10x, so the margin is nowhere
        # near enough and localization dies on ENOSPC partway through. Growing on
        # demand is correct without having to predict the decompressed size at all.
        if is_scratch_disk:
            # Preserves the long-standing scratch-disk tuning: 10s poll, grow 60% when
            # under 30% free, rate trigger disabled (headroom_sec = 0).
            localization_script += self._disk_resize_daemon_lines("scratch")
        else:
            # The localization disk persists as a RODISK consumed by downstream tasks
            # (optionally protect=yes), so overshoot is a permanent storage cost:
            # prefer a smaller step with a faster poll and a per-step cap, resizing
            # repeatedly rather than over-provisioning once.
            localization_script += self._disk_resize_daemon_lines(
              "localization",
              poll_interval_sec = 5,
              min_free_pct = 25,
              headroom_sec = 60,
              grow_pct = 125,
              min_grow_gb = 20,
              max_grow_gb = 100,
            )

        # * disk unmount or deletion script (to append to teardown_script)
        #   -> need to be able to pass option to not delete, if using as a RODISK later
        teardown_script = [
          ## sync any cached data
          'sync',

          ## release all locks obtained by this job
          'if [ -f ${CANINE_JOB_INPUTS}/.scratchdisk_lock_pids ]; then',
          '  while read -r pid; do',
          '    kill $pid',
          '  done < ${CANINE_JOB_INPUTS}/.scratchdisk_lock_pids',
          '  rm -f ${CANINE_JOB_INPUTS}/.scratchdisk_lock_pids',
          'fi',

          ## unmount disk, with exponential backoff up to 2 minutes
          'DELAY=1',
          'while mountpoint {}/{} > /dev/null; do'.format(mount_prefix, disk_name),
          '  (cd /; sudo umount {}/{}) || :'.format(mount_prefix, disk_name),
          '  [ $DELAY -gt 4 ] && {{ echo "Warning: attempting lazy unmount!" >&2; (cd /; sudo umount -l {}/{}); }} || :'.format(mount_prefix, disk_name),
          '  [ $DELAY -gt 128 ] && { echo "Exceeded timeout trying to unmount disk" >&2; exit 1; } || :',
          '  sleep $DELAY; ((DELAY *= 2))',
          'done',

          ## detach disk
          'gcloud compute instances detach-disk $CANINE_NODE_NAME --zone $CANINE_NODE_ZONE --disk {}'.format(disk_name),

          ## kill disk resizing daemon, if running
          # NB: absolute path. The daemon writes $CANINE_JOB_ROOT/.diskresizedaemon_pid,
          # but this kill used a bare relative path, so it only ever worked if the
          # teardown script happened to be running with $CANINE_JOB_ROOT as its cwd —
          # which the scratch-disk path arranges ('cd $CANINE_JOB_ROOT' is prepended
          # below) but the localization-disk path does not.
          'kill $(cat $CANINE_JOB_ROOT/.diskresizedaemon_pid) || : &> /dev/null'
        ]

        # scratch disks get labeled "finalized" if the task ran OK.
        if is_scratch_disk:
            label = 'gcloud compute disks add-labels "{disk_name}" --zone "$CANINE_NODE_ZONE" --labels finished=yes{protect_string}'.format(
              disk_name = disk_name,
              protect_string = (",protect=yes" if self.protect_disk else "")
            )
            if moved_marker is None:
                teardown_script += [
                  'if [[ ! -z $CANINE_JOB_RC && $CANINE_JOB_RC -eq 0 ]]; then {}; fi'.format(label)
                ]
            # move_to_bucket: if they weren't moved (a copy failed), the
            # outputs are still on the disk, which is kept and labelled as
            # without move_to_bucket
            else:
                teardown_script += self.moved_disk_teardown(disk_name, moved_marker, otherwise = label)

            # we also need to leave the job workspace directory before anything else
            # in the scratch disk teardown script to allow the disk to unmount
            teardown_script = ["cd $CANINE_JOB_ROOT"] + teardown_script

        return disk_mountpoint, localization_script, teardown_script, rodisk_paths

    def moved_disk_teardown(self, disk_name, moved_marker, otherwise = None):
        """
        Teardown commands for a scratch disk under move_to_bucket, once it is
        detached: if the job succeeded and delocalization.py moved its outputs
        (moved_marker is there), nothing needs the disk, so it's deleted;
        otherwise `otherwise` runs, if given. A failed delete only warns: the
        disk may still be attached read-only to another node, by a job reading
        it, and GCE refuses to delete an attached disk. It's then left for the
        lab's cleanup.
        """
        return [
          'if [[ ! -z $CANINE_JOB_RC && $CANINE_JOB_RC -eq 0 ]]; then',
          '  if [ -f {} ]; then'.format(shlex.quote(moved_marker)),
          '    echo "Outputs moved to a bucket; deleting scratch disk {}" >&2'.format(disk_name),
          '    gcloud compute disks delete "{}" --zone "$CANINE_NODE_ZONE" --quiet || echo "WARNING: could not delete scratch disk {}; it may still be attached to another node" >&2'.format(disk_name, disk_name),
        ] + (['  else', '    ' + otherwise] if otherwise else []) + [
          '  fi',
          'fi',
        ]

    def backend_zone(self):
        """
        Zone this cluster's nodes live in, used to pick the localization bucket's
        region. gcpTransient records it under "zone"; imageTransient -- and
        therefore DockerTransient -- under "compute_zone", so both keys have to
        be consulted or the configured zone is silently ignored. Auto-detection
        is the last resort and raises if it can't determine one.
        """
        return (
          self.backend.config.get("zone")
          or self.backend.config.get("compute_zone")
          or get_default_gcp_zone()
        )

    def move_bucket_name(self):
        """
        The bucket move_to_bucket moves this task's outputs to: one for all of
        the task's shards, not one per shard, since a scatter of hundreds of
        shards would otherwise create hundreds of buckets, against GCS's
        bucket-creation rate limit. Its hash is taken from scratch_disk_name,
        the name all the task's shards share (each shard's disk is that name
        plus "-<job ID>", see job_setup_teardown); that name comes from the
        task's script, image and inputs, so a rerun of the same task finds the
        same bucket. Each shard's outputs are under its job ID in it (see
        delocalization.py).
        """
        return localization_bucket_name(
          get_project_number(self.project),
          _zone_to_region(self.backend_zone()),
          hashlib.sha256(("move_to_bucket:" + self.scratch_disk_name).encode()).hexdigest()
        )

    def move_bucket_script(self, bucket):
        """
        Commands, run on the worker before delocalization when the job
        succeeded, that create move_to_bucket's bucket if it doesn't exist, as
        a localization bucket is created (BUCKET_CREATE_FLAGS: private, no soft
        delete), with move_to_bucket_expiry_days in its lifecycle rule. Every
        shard of a task races to create it; a 409 is a sibling creating it at
        the same moment, so this waits for it to become readable. If it never
        does, delocalization.py's copies fail and the outputs stay on the disk.
        """
        burl = shlex.quote("gs://" + bucket)
        return self._lifecycle_file_lines(self.move_to_bucket_expiry_days) + [
          'if ! gcloud storage buckets describe {burl} > /dev/null 2>&1; then'.format(burl = burl),
          '  gcloud storage buckets create {burl} --location={region} {flags} --lifecycle-file="$CANINE_BUCKET_LC" > /dev/null 2>&1 || :'.format(
            burl = burl, region = shlex.quote(_zone_to_region(self.backend_zone())), flags = BUCKET_CREATE_FLAGS),
          '  CANINE_BUCKET_TRIES=0',
          '  until gcloud storage buckets describe {burl} > /dev/null 2>&1; do'.format(burl = burl),
          '    if [ $CANINE_BUCKET_TRIES -gt 30 ]; then echo "ERROR: bucket {b} for the moved outputs never became readable" >&2; break; fi'.format(b = bucket),
          '    sleep 2; CANINE_BUCKET_TRIES=$((CANINE_BUCKET_TRIES+1))',
          '  done',
          'fi',
          'rm -f "$CANINE_BUCKET_LC"',
        ]

    def create_bucket_mount(self,
      file_paths_arrays: typing.Dict[str, typing.List[file_handlers.FileType]] = {},
      dry_run = False
    ):
        """
        Replaces create_persistent_disk() for the localize_to_persistent_disk
        case only (use_scratch_disk is unaffected and continues to use
        create_persistent_disk()). Each localization gets its own regional
        bucket, named wolf-<project_number>-<region>-<content hash> -- the direct
        analogue of the old content-addressed RODISK, created on demand, labelled
        with its state, consumed via a read-only gcsfuse mount, and never
        explicitly deleted (objects age out under the lifecycle rule applied at
        creation).

        Emits no script commands of its own; bucket_upload_script() turns the
        returned plan into the worker-side commands. Returns
        (bucket_prefix, skip_upload, bucketmount_paths, upload_plan):
          * bucket_prefix: "gs://<bucket>". None on a dry run.
          * skip_upload: True only on a dry run, where the caller wants the
            bucketmount URLs as string literals and will not mount anything.
            Otherwise False: whether an upload is actually needed is decided
            worker-side, since bucket creation is the mutex and the bucket label
            carries the state (see bucket_upload_script).
          * bucketmount_paths: dict of input name -> [bucketmount:// URLs], with
            paths on the NFS share passed through unchanged, for the caller to save in self.rodisk_paths (same attribute
            used for disk-backed RODISKs, since wolf.localization.LocalizeToBucket
            reads it generically regardless of backing mechanism).
          * upload_plan: list of UploadItem for bucket_upload_script() to emit,
            and for upload_local_paths() for its local paths. Paths on the NFS
            share are not in it: workers read them where they are.

        No byte of a url-mode input transits the shared NFS mount: gs:// sources
        are copied server-side and everything else is written through a
        read-write gcsfuse mount on the worker. Sending them across the
        controller's disk twice -- once on download, once on re-upload -- is the
        regression this replaced.
        """
        # flatten file_paths dict (same scheme as create_persistent_disk).
        # NB: reading x.size here is load-bearing beyond the size itself --
        # HandleGSURL._get_size() goes through blob(), which is also what sets
        # x.is_dir, and the upload destination shaping below depends on it.
        file_paths = []
        for k, v in file_paths_arrays.items():
            n_suff = 0
            for x in v:
                file_paths.append([
                  k, n_suff, x, x.path, x.hash, x.size,
                  not (
                    isinstance(x, file_handlers.StringLiteral)
                    or isinstance(x, (file_handlers.HandleRODISKURL, file_handlers.HandleBucketMountURL))
                    or x.localization_mode == "stream"
                  ),
                  isinstance(x, (file_handlers.HandleRODISKURL, file_handlers.HandleBucketMountURL))
                ])
                n_suff += 1

        F = pd.DataFrame(file_paths, columns = ["input", "array_idx", "fh", "path", "hash", "size", "localize", "rdpassthru"])
        F["file_basename"] = F["path"].apply(os.path.basename)

        # A file on the NFS share is already where every worker can read it, so it
        # passes through as its path, like a bucketmount:// URL, and is left out of
        # the bucket (and of its content hash). That covers a string literal too:
        # NFSLocalizer turns share paths that are not canine outputs into those.
        F["shared"] = F["fh"].apply(lambda fh:
          fh.localization_mode in ("local", "string")
          and isinstance(fh.path, str) and fh.path.startswith("/")
          and on_shared_mount(fh.path)
        )
        F.loc[F["shared"], "localize"] = False
        F.loc[F["shared"], "path"] = F.loc[F["shared"], "path"].apply(shared_mount_path)
        F["passthru"] = F["rdpassthru"] | F["shared"]

        if len(F) > 0 and (~(F["localize"] | F["passthru"])).all():
            raise ValueError("You requested to localize files to a bucket, but no localizable inputs were given:\n{}\nInputs must be valid local paths or supported remote URLs.".format(", ".join([f"{input} : \"{path}\"" for _, path, input in F[["path", "input"]].itertuples()])))

        if (~(F["localize"] | F["passthru"])).any():
            canine_logging.warning("You requested to localize files to a bucket, but some inputs cannot be localized. Inputs must be valid local paths or supported remote URLs. The following inputs will be skipped:\n{}".format(", ".join([f"{input} : \"{path}\"" for _, path, input in F.loc[~(F["localize"] | F["passthru"]), ["path", "input"]].itertuples()])))

        # handle special case if we are only passing through NFS paths or bucketmount/RODISK URLs; this is like a dry run
        if F["passthru"].any() and not F["localize"].any():
            return None, True, F.loc[F["passthru"], :].groupby("input", sort = False)["path"].agg(list).to_dict(), []

        # Every file is stored as <input>/<basename>, so different files of one input
        # that share a basename (an array of per-sample files all called
        # all.weird.pairs.mat) would be one object: the copies are no-clobber, so the
        # first would be stored and every URL would read it, with no error. Refuse
        # them. The same file given twice is one object, rightly. The links in a job's
        # inputs directory are told apart by a suffix (job_setup_teardown), but nothing
        # does that for the objects, whose names must not depend on the order given:
        # the bucket is named from the set of files.
        clashes = F.loc[F["localize"], :].groupby(["input", "file_basename"], sort = False)["hash"].nunique()
        clashes = clashes[clashes > 1]
        if len(clashes):
            raise ValueError(
              "Cannot localize to a bucket: {} would each be stored as <input>/<file name>, so all but one "
              "of them would be lost. Give each file its own input name, e.g. "
              "wolf.LocalizeToBucket(files = {{\"f%d\" % i : f for i, f in enumerate(files)}}).".format(
                "; ".join(
                  "the {} different files named \"{}\" of input \"{}\"".format(n, basename, inp)
                  for (inp, basename), n in list(clashes.items())[:5]
                ) + (" (and {} more such names)".format(len(clashes) - 5) if len(clashes) > 5 else "")
              )
            )

        # content is addressed by input names, files' basenames, and hashes --
        # same scheme as create_persistent_disk's disk_name, so identical input
        # sets converge on the same location
        content_hash = file_handlers.hash_set(set(
          F.loc[F["localize"], "input"] + "_" + \
          F.loc[F["localize"], "file_basename"] + "_" + \
          F.loc[F["localize"], "hash"]
        ))

        # one bucket per localization, treated the way a RODISK used to be:
        # created on demand, labelled with its state, mounted read-only by
        # consumers, never explicitly deleted (objects age out via the lifecycle
        # rule applied at creation).
        zone = self.backend_zone()
        bucket = localization_bucket_name(
          get_project_number(self.project), _zone_to_region(zone), content_hash
        )
        canine_logging.info1("Localization bucket is {}".format(bucket))

        # relative path of each object within its bucket. Both the
        # bucketmount:// URL and the upload destination are built from this one
        # column, so they cannot disagree -- the destination used to be built
        # from the possibly-mangled basename in job_setup_teardown while the URL
        # used the unmangled one.
        F["object_path"] = F["path"]
        F.loc[F["localize"], "object_path"] = \
          F.loc[F["localize"], ["input", "file_basename"]].apply(lambda x: "/".join(x), axis = 1)

        F["bucket_path"] = F["path"]
        F.loc[F["localize"], "bucket_path"] = \
          "bucketmount://" + bucket + "/" + F.loc[F["localize"], "object_path"]

        # One list per input, in array order. An input whose array mixes passthrough
        # paths with localized files keeps both; merging two dicts lost one of them.
        bucketmount_paths = F.loc[F["localize"] | F["passthru"], :].groupby(
          "input", sort = False)["bucket_path"].agg(list).to_dict()

        if dry_run:
            return None, True, bucketmount_paths, []

        # nothing is checked controller-side: the worker decides whether to
        # upload, since bucket creation is the mutex and the bucket label carries
        # the state. Emitting the plan unconditionally is what makes a concurrent
        # sibling wait rather than re-upload.
        upload_plan = [
          UploadItem(
            fh = r.fh,
            dest = "gs://{}/{}".format(bucket, r.object_path),
            kind = (
              # A gzip-encoded gs:// object cannot take the server-side copy: a rewrite
              # copies the stored bytes and metadata verbatim and cannot decode, so every
              # reader of the mount would get the gzip stream. It needs a node, and gets
              # the downloader's streaming, verified decode (HandleGSURL.transport_gzip).
              # Classified here from metadata planning already fetched -- no extra calls.
              "mount" if isinstance(r.fh, file_handlers.HandleGSURL) and r.fh.transport_gzip
              else "server_side" if isinstance(r.fh, file_handlers.HandleGSURL)
              else "local" if r.fh.localization_mode == "local"
              else "mount"
            ),
          )
          for r in F.loc[F["localize"], :].itertuples()
        ]
        # The same holds one level down: a directory's gzip-encoded objects are cut out of
        # its server-side copy (`exclude`) and each takes the decode as its own item, at
        # its path within the copy.
        expanded = []
        for item in upload_plan:
            expanded.append(item)
            if item.kind == "server_side" and item.fh.is_dir:
                gzip_encoded = list(item.fh.gzip_members)
                if gzip_encoded:
                    names = tuple(item.fh.relative_name(m) for m in gzip_encoded)
                    expanded[-1] = item._replace(exclude = names)
                    expanded += [
                      UploadItem(fh = m, dest = item.dest + "/" + name, kind = "mount")
                      for m, name in zip(gzip_encoded, names)
                    ]
        return "gs://{}".format(bucket), False, bucketmount_paths, expanded

    def _lifecycle_file_lines(self, expiry_days = None):
        """
        Commands writing the bucket's lifecycle rule to the file "$CANINE_BUCKET_LC":
        objects expire expiry_days after their customTime, localization_expiry_days
        unless given.
        """
        days = self.localization_expiry_days if expiry_days is None else expiry_days
        return [
          'CANINE_BUCKET_LC=$(mktemp)',
          # the lifecycle rule must be applied at creation: a second call to set
          # it might never happen if this job dies in between
          "cat > \"$CANINE_BUCKET_LC\" <<'CANINE_LIFECYCLE_EOF'",
          '{{"rule":[{{"action":{{"type":"Delete"}},"condition":{{"daysSinceCustomTime":{days}}}}}]}}'.format(
            days = int(days)),
          'CANINE_LIFECYCLE_EOF',
        ]

    def bucket_upload_script(self, upload_plan, bucket_prefix, region, upload_local = False):
        """
        Worker-side commands that place every input in `upload_plan` into the
        localization bucket without any of it transiting the shared NFS mount.

        gs:// sources are copied server-side (a GCS rewrite -- no bytes touch
        any VM at all). Everything else is downloaded straight into a read-write
        gcsfuse mount of the same bucket, so the bytes stream up as they arrive
        instead of being staged on local disk. Both paths keep the shared NFS
        mount entirely out of the data path, which is the point of this method.

        The rw mount relies on gcsfuse streaming writes (--enable-streaming-writes,
        default true since gcsfuse 3.x; the worker image pins 3.11.2). Without
        them gcsfuse buffers the whole object under --temp-dir on the 25GB boot
        disk and ENOSPCs on a large input. Streaming writes are append-only from
        offset 0, so the download must be sequential -- canine's handlers are
        (`aws s3api get-object --range` piped through `cat >>`, `curl -C - -o`),
        but a multipart/parallel writer would silently fall back to staging.

        Concurrency is coordinated entirely through the bucket itself:

          * `buckets create` is the mutex. Bucket names are globally unique, so
            of N racers exactly one creates it and the rest get HTTP 409. No
            compare-and-swap on an object is needed (and `gcloud storage buckets
            update` has no --if-metageneration-match to offer one anyway).
          * The `wolf` bucket label carries the state: "working" while an upload
            is in flight, "success" once every object has landed.
          * Objects are written with --custom-time so the daysSinceCustomTime
            lifecycle rule applied at creation can actually match them; without
            it the rule never fires and the bucket grows forever.
        """
        bucket = bucket_prefix[len("gs://"):] if bucket_prefix.startswith("gs://") else bucket_prefix
        burl = shlex.quote("gs://" + bucket)

        mount_dir = "/mnt/localize/{}".format(bucket)

        retried = retried_copy

        uploads = []
        for item in upload_plan:
            if item.kind == "local" and upload_local:
                # Run on the controller (resolve_on_controller), which can read it:
                # upload it here, under the claim. Normally a no-op, since the
                # controller uploaded it when the job was localized.
                uploads += local_copy(item)
            elif item.kind == "server_side":
                # -n so a requeued shard does not re-copy. rp_string because the
                # *source* may be requester-pays even though our bucket is not.
                # A directory source is copied into its parent: `cp -r gs://a/d
                # gs://B/k/d` would otherwise produce gs://B/k/d/d/...
                is_dir = getattr(item.fh, "is_dir", False)
                dest = os.path.dirname(item.dest) + "/" if is_dir else item.dest
                plain_cp = '    gcloud storage cp -r -n{rp} --custom-time="$CANINE_BUCKET_CT" {src} {dst}'.format(
                  rp = item.fh.rp_string, src = shlex.quote(item.fh.path), dst = shlex.quote(dest),
                )
                # Plain server-side copy, always. A gzip-ENCODED single object never
                # reaches this branch: the planner routes it to the "mount" kind, where the
                # downloader streams the stored bytes through a verified decode
                # (HandleGSURL.transport_gzip). That replaced a runtime `describe` +
                # `gcloud storage cat | gunzip > $(mktemp)` + re-upload here, which staged
                # the whole decompressed object on the boot disk (ENOSPC at gnomAD scale),
                # decoded mislabelled .vcf.gz files into plain text, fell through to this
                # plain copy -- reproducing the bug -- whenever the describe call failed,
                # and relied on `gcloud storage cat` never transcoding.
                #
                # A directory's gzip-encoded objects arrive here as `exclude`, each with
                # its own "mount" item (HandleGSURL.gzip_members). `cp` has no exclusion,
                # so that copy is an rsync -- also server-side between buckets -- into the
                # directory itself; its --exclude is a Python regex over names relative
                # to the source. Copying everything and decoding over the top would
                # instead leave encoded objects readable until the decode lands.
                if item.exclude:
                    pattern = "^(?:{})$".format("|".join(re.escape(n) for n in item.exclude))
                    uploads += retried(
                      '    gcloud storage rsync -r -n{rp} --custom-time="$CANINE_BUCKET_CT" --exclude={pat} {src} {dst}'.format(
                        rp = item.fh.rp_string, pat = shlex.quote(pattern),
                        src = shlex.quote(item.fh.path), dst = shlex.quote(item.dest),
                      )
                    )
                    continue
                uploads += retried(plain_cp)
            elif item.kind == "local":
                # A local path this worker cannot read. The controller uploaded it
                # when the job was localized (local_upload_script), so only check
                # that it is there. It may be missing if it expired while the job was
                # queued, which the controller cannot know about. Exit 1, not 5: a
                # requeue reruns only this script, but a rerun of the task localizes
                # again, and so uploads it again.
                uploads += [
                  '    gcloud storage ls {dst} > /dev/null 2>&1 || {{ echo "ERROR:" {dst} "is missing. It is a local path on the controller, which uploads it when the task is localized; rerun the task to upload it again" >&2; exit 1; }}'.format(
                    dst = shlex.quote(item.dest)),
                ]

        # Sources with no server-side copy (s3://, drs://, GDC, http) have to be
        # moved by this VM -- but they still never touch the shared NFS mount.
        # The bucket is mounted read-write and the download is written straight
        # into it, so gcsfuse streams the bytes up as they arrive rather than
        # staging a copy on local disk.
        indirect = [x for x in upload_plan if x.kind == "mount"]
        if indirect:
            uploads += [
              # Clear a mount a previous job left at this path. A cancelled or
              # killed upload leaves its gcsfuse mount behind with the daemon dead,
              # and every later job for this bucket on this node then failed at the
              # mkdir below: FUSE mounts refuse other users, root included, so it
              # got "cannot stat ... Permission denied" (wolf2 tonly-dih,
              # 2026-10-06, 15 such mounts across 13 nodes after a run was stopped).
              #
              # canine_rw_unmount unmounts the upload mount at $CANINE_BUCKET_RW_MOUNT,
              # if one is there; the release trap calls it too. Found through
              # mountinfo, not mountpoint or stat, which the FUSE mount refuses.
              # Lazy, so a dead daemon or a process still in the directory can't
              # block it.
              #
              # Whatever is mounted here is always cleared, even with a gcsfuse
              # still attached. Only the job holding this bucket's upload claim gets
              # this far, and it took the claim only after the previous holder's
              # heartbeat had been dead for BUCKET_HEARTBEAT_STALE, so nothing still
              # mounted here owns the upload. LocalizeToBucket's jobs are also
              # exclusive, so there no other job is even on the node.
              '    canine_rw_unmount() {',
              '      local mp="${CANINE_BUCKET_RW_MOUNT:-}"',
              '      [ -n "$mp" ] || return 0',
              '      awk -v m="$mp" \'$5 == m {f = 1} END {exit !f}\' "${CANINE_MOUNTINFO:-/proc/self/mountinfo}" || return 0',
              '      [ "$1" == "leftover" ] && echo "INFO: unmounting $mp, left by an earlier job" >&2',
              '      fusermount -zu "$mp" 2> /dev/null || sudo umount -l "$mp" 2> /dev/null || :',
              '    }',
              '    CANINE_BUCKET_RW_MOUNT={md}'.format(md = shlex.quote(mount_dir)),
              '    canine_rw_unmount leftover',
              '    sudo mkdir -p {md}'.format(md = shlex.quote(mount_dir)),
              '    sudo chown $(id -u):$(id -g) {md}'.format(md = shlex.quote(mount_dir)),
              # NO `--o ro` here, unlike the consumer mount. Kept on its own
              # mountpoint (/mnt/localize/...) rather than reusing
              # /mnt/bucketmounts: the consumer loop's "mount if not already
              # mounted, no backoff" logic is only safe because those mounts are
              # read-only, and nothing writable should outlive this block.
              '    timeout -k 60 60 gcsfuse --implicit-dirs {b} {md} || {{ echo "ERROR: rw bucket mount failed!" >&2; exit 1; }}'.format(
                b = shlex.quote(bucket), md = shlex.quote(mount_dir)),
              # from here on the mount is this job's, for the release trap to undo
              '    CANINE_BUCKET_RW_MOUNTED=1',
            ]
            for item in indirect:
                in_mount = os.path.join(mount_dir, item.dest[len("gs://" + bucket + "/"):])
                # A gs:// input only lands here when it is gzip-encoded; its ordinary
                # localization_command is a `gcloud storage cp`, whose sliced download
                # is not sequential and would stage the whole object on local disk.
                command = (item.fh.downloader_command(in_mount)
                           if isinstance(item.fh, file_handlers.HandleGSURL)
                           else item.fh.localization_command(in_mount))
                uploads += ["    " + line for line in command.split("\n")]
            uploads += [
              # unmount before anything else runs: finalizes every object, and
              # leaves no writable mount exposed to the task script
              '    fusermount -u {md} || {{ echo "ERROR: could not unmount rw bucket mount" >&2; exit 1; }}'.format(
                md = shlex.quote(mount_dir)),
            ]
            # objects are only visible after the unmount finalizes them, so this
            # is what makes the wolf=success label mean "the content is there"
            uploads += [
              '    gcloud storage ls {obj} > /dev/null || {{ echo "ERROR: {obj} missing after upload" >&2; exit 1; }}'.format(
                obj = shlex.quote(x.dest)) for x in indirect
            ]
            # gcsfuse cannot set customTime on write, and an object without it is
            # invisible to the daysSinceCustomTime lifecycle rule -- it would
            # never expire and the bucket would grow forever. The gs:// path gets
            # this from `cp --custom-time`; this path has to set it afterwards.
            #
            # What matters is that every object HAS a customTime, not that it is
            # $CANINE_BUCKET_CT. The parallel downloader stamps its own, at compose
            # time, which is later than $CANINE_BUCKET_CT, and GCS refuses to move a
            # customTime earlier ("Custom time cannot be decreased", HTTP 400). So a
            # failed update is only an error for an object left with no customTime at
            # all. gcloud still updates the other objects in the batch when one fails.
            objs = " ".join(shlex.quote(x.dest) for x in indirect)
            uploads += [
              '    if ! gcloud storage objects update {objs} --custom-time="$CANINE_BUCKET_CT" > /dev/null 2>&1; then'.format(objs = objs),
              '      echo "INFO: not every object took customTime $CANINE_BUCKET_CT; the downloader stamps a later one of its own. Checking that each has one" >&2',
              '      for CANINE_OBJ in {objs}; do'.format(objs = objs),
              '        [ -n "$(gcloud storage objects describe "$CANINE_OBJ" --format="value(custom_time)" 2>/dev/null)" ] || { echo "ERROR: $CANINE_OBJ has no customTime, so the lifecycle rule would never expire it" >&2; exit 1; }',
              '      done',
              '    fi',
            ]

        all_objects = bucket_object_patterns(upload_plan)

        return [
          'CANINE_BUCKET_CT=$(date -u +%Y-%m-%dT%H:%M:%SZ)',
        ] + self._lifecycle_file_lines() + bucket_complete_function(upload_plan) + bucket_renew_function() + [
          # Content that is all there is reused only if none of it is at or near
          # its expiry. Called with --check it only looks; without, it first gives
          # any that is a new generation.
          'canine_bucket_reusable() {',
          '  canine_bucket_complete && canine_bucket_renew "$@" {b} {limit} {objs}'.format(
            b = shlex.quote(bucket), limit = self.bucket_stale_margin, objs = all_objects),
          '}',
          'CANINE_BUCKET_WAITS=0',
          'CANINE_BUCKET_CLAIM={claim}'.format(claim = shlex.quote("gs://{}/{}".format(bucket, BUCKET_CLAIM_OBJECT))),
          'CANINE_BUCKET_CLAIM_BODY=$(mktemp)',
          # Who holds the claim. A SLURM requeue keeps SLURM_JOB_ID, so a requeued
          # attempt can recognize the claim its dead predecessor left. Job IDs
          # restart on every cluster, hence the submitting controller's host too. A
          # controller-side run is never requeued, and gets an owner no job matches.
          'CANINE_BUCKET_OWNER=${SLURM_JOB_ID:+${SLURM_SUBMIT_HOST:-}:${SLURM_JOB_ID}}',
          'CANINE_BUCKET_OWNER=${CANINE_BUCKET_OWNER:-controller-$(hostname)-$$}',
          # Label writes are rate-limited per bucket (about one a second), and at
          # 50-100 jobs sharing a bucket they returned HTTP 429 -- which
          # gcloud_exp_backoff does not retry, since it looks only for "Quota
          # exceeded". So they are retried here, with jitter.
          'canine_bucket_label() {',
          '  local try',
          '  for try in 1 2 3 4 5 6 7 8; do',
          '    gcloud storage buckets update {burl} "$@" > /dev/null 2>&1 && return 0'.format(burl = burl),
          '    sleep $(( RANDOM % 5 + try ))',
          '  done',
          '  echo "WARNING: could not update the labels of {b}: $*" >&2'.format(b = bucket),
          '  return 1',
          '}',
          # Take the upload over, exclusively. Only bucket creation used to be a
          # mutex, so an expired or stale bucket was taken over by every job that
          # saw it at once: at 100 jobs, 40-50 uploaded the same inputs and a
          # tenth failed on label rate limits. The claim object is a
          # compare-and-swap instead: its write is conditional on the generation
          # just read (0 if absent), so exactly one racer wins. A claim is held
          # while its server-side update time is under BUCKET_HEARTBEAT_STALE
          # old; the owner refreshes it every BUCKET_HEARTBEAT_INTERVAL. A failed
          # describe reads as "absent", which is safe: the conditional write then
          # fails against the object that is there.
          'canine_bucket_claim() {',
          '  local gen updated owner',
          '  read -r gen updated owner < <(gcloud storage objects describe "$CANINE_BUCKET_CLAIM" --format="value(generation,update_time.date(%s),custom_fields.canine_owner)" 2> /dev/null || :)',
          '  updated=${updated%%.*}',
          '  case "$gen" in ""|*[!0-9]*) gen=0;; esac',
          '  case "$updated" in ""|*[!0-9]*) updated=0;; esac',
          '  if [ "$gen" != "0" ] && [ $(( $(date +%s) - updated )) -le {stale} ]; then'.format(stale = BUCKET_HEARTBEAT_STALE),
          # A live-looking claim that is this job's own was left by an attempt a
          # requeue replaced -- SLURM runs one attempt at a time -- and its heartbeat
          # has only not aged out yet. Waiting for that cost up to
          # BUCKET_HEARTBEAT_STALE per preemption whenever the trap did not run.
          '    [ "$owner" == "$CANINE_BUCKET_OWNER" ] || return 1',
          '    echo "INFO: the claim on {b} is this job\'s own, left by an attempt before a requeue; taking it back" >&2'.format(b = bucket),
          '  fi',
          '  echo "$(hostname) ${SLURM_JOB_ID:-$$}.${SLURM_ARRAY_TASK_ID:-0} $(date -u +%Y-%m-%dT%H:%M:%SZ)" > "$CANINE_BUCKET_CLAIM_BODY"',
          '  gcloud storage cp --if-generation-match=$gen --custom-time="$(date -u +%Y-%m-%dT%H:%M:%SZ)" --custom-metadata=canine_owner="$CANINE_BUCKET_OWNER" "$CANINE_BUCKET_CLAIM_BODY" "$CANINE_BUCKET_CLAIM" > /dev/null 2>&1 || return 1',
          '  CANINE_BUCKET_CLAIM_GEN=$(gcloud storage objects describe "$CANINE_BUCKET_CLAIM" --format="value(generation)" 2> /dev/null)',
          '}',
          'while :; do',
          '  CANINE_BUCKET_UPLOAD=0',
          # BUCKET_CREATE_FLAGS: no soft delete, and private
          '  if gcloud storage buckets create {burl} --location={region} {flags} --lifecycle-file="$CANINE_BUCKET_LC" > /dev/null 2>&1; then'.format(
            burl = burl, region = shlex.quote(region), flags = BUCKET_CREATE_FLAGS),
          # Creating the bucket makes this job the natural uploader, but it still
          # takes the claim like anyone else: a waiter that finds a new, unlabelled
          # bucket with no claim may otherwise take it first.
          '    CANINE_BUCKET_STATE=created',
          '  else',
          # Two different 409s land here, and under real contention the transient
          # one dominates: "A conflicting operation is currently in progress ...
          # Please try again" means the create is still in flight, NOT that the
          # bucket is readable yet. So wait for it to resolve before reading the
          # label, rather than racing straight to describe.
          '    CANINE_BUCKET_TRIES=0',
          '    until gcloud storage buckets describe {burl} > /dev/null 2>&1; do'.format(burl = burl),
          '      if [ $CANINE_BUCKET_TRIES -gt 30 ]; then echo "ERROR: localization bucket {b} never became readable" >&2; exit 5; fi'.format(b = bucket),
          '      sleep 2; CANINE_BUCKET_TRIES=$((CANINE_BUCKET_TRIES+1))',
          '    done',
          '    CANINE_BUCKET_STATE=$(gcloud storage buckets describe {burl} --format="value(labels.wolf)" 2>/dev/null)'.format(burl = burl),
          '  fi',
          # "success" with the content present, and none of it at or near its expiry,
          # is the only state that needs no upload. The content may have aged out
          # under the lifecycle rule, so the label alone is not enough.
          #
          # This look changes nothing. Content found old is renewed by whoever
          # holds the claim, below, so once for the bucket: every workflow that
          # shares a reference bucket finds it old at the same moment, and each
          # used to renew all of it.
          '  if [ "$CANINE_BUCKET_STATE" == "success" ] && canine_bucket_reusable --check; then',
          '    echo "INFO: localization bucket {b} {populated}" >&2'.format(b = bucket, populated = BUCKET_ALREADY_POPULATED),
          '  elif canine_bucket_claim; then',
          # Look again now that the claim is ours. The label was read before the
          # claim, and an uploader finishing in between sets "success" and then
          # releases its claim -- so a claim won after that release always sees
          # "success" here. Without this, that late job uploaded a second time.
          # Content that is all there but old is given new generations here, and
          # then needs no upload either.
          '    if [ "$(gcloud storage buckets describe {burl} --format="value(labels.wolf)" 2>/dev/null)" == "success" ] && canine_bucket_reusable; then'.format(
            burl = burl),
          '      echo "INFO: localization bucket {b} {populated}, as found once this job held the claim on it" >&2'.format(
            b = bucket, populated = BUCKET_ALREADY_POPULATED),
          '      gcloud storage rm --if-generation-match="$CANINE_BUCKET_CLAIM_GEN" "$CANINE_BUCKET_CLAIM" > /dev/null 2>&1 || :',
          '    else',
          '      case "$CANINE_BUCKET_STATE" in',
          '        created) ;;',
          '        success) echo "INFO: localization bucket {b} expired; repopulating" >&2 ;;'.format(b = bucket),
          '        stale) echo "INFO: taking over stale localization bucket {b}" >&2 ;;'.format(b = bucket),
          '        *) echo "INFO: the upload into {b} has no live claim; taking it over" >&2 ;;'.format(b = bucket),
          '      esac',
          '      CANINE_BUCKET_UPLOAD=1',
          '    fi',
          '  else',
          # Another job holds a live claim, so wait for it. Timing out requeues
          # this job, but no longer marks the bucket stale: a live claim is a live
          # uploader, and taking it over would only duplicate the work.
          '    if [ $CANINE_BUCKET_WAITS -ge {tries} ]; then'.format(tries = self.bucket_upload_wait_tries),
          '      echo "WARNING: timed out waiting for {b}; retrying elsewhere" >&2'.format(b = bucket),
          '      exit 5',
          '    fi',
          '    [ $CANINE_BUCKET_WAITS -gt 0 ] || echo "INFO: {waiting} {b}; waiting" >&2'.format(waiting = BUCKET_WAITING, b = bucket),
          '    sleep 60; CANINE_BUCKET_WAITS=$((CANINE_BUCKET_WAITS+1))',
          '    continue',
          '  fi',
          '  if [ "$CANINE_BUCKET_UPLOAD" == "1" ]; then',
          # Informational now, for older canine versions still reading labels:
          # the claim decides who uploads.
          #
          # The same call enforces public access prevention, so a bucket created
          # before BUCKET_CREATE_FLAGS made buckets private becomes so the next
          # time it is populated. Buckets are never deleted, only their objects.
          # Not uniform access: turned on for an existing bucket, it drops the
          # object ACLs that project editors and viewers read through, and adds no
          # IAM role in their place (tested: a 403 reading the bucket's own object).
          '    canine_bucket_label --update-labels=wolf=working --public-access-prevention || :',
          # An object left by an earlier upload is skipped, not rewritten, by the
          # copies below. One at or near its expiry is given a new generation here
          # like any other; one that could not be is removed, so that it is
          # uploaded again and not left to be deleted under whatever reads it.
          # What is removed is the generation found old, by name: a newer one,
          # which a job that mounts the bucket may have made meanwhile, stays.
          '    canine_bucket_renew {b} {limit} {objs} || for CANINE_OBJ in "${{CANINE_BUCKET_STALE[@]}}"; do'.format(
            b = shlex.quote(bucket), limit = self.bucket_stale_margin, objs = all_objects),
          '      echo "INFO: removing $CANINE_OBJ, which is at or near its expiry, so that it is uploaded again" >&2',
          '      gcloud storage rm "$CANINE_OBJ" > /dev/null 2>&1 || :',
          '    done',
          # The heartbeat. It refreshes the claim's update time, conditional on
          # this job's generation, so it can never keep someone else's claim alive.
          #
          # Every BUCKET_CONTENT_REFRESH_BEATS beats it also refreshes customTime on
          # the upload's objects that already exist. An input finished by an earlier
          # attempt is skipped, not rewritten, so its customTime is that attempt's,
          # and a long download alongside it can outlast the lifecycle rule: a .bai
          # finished on the first run was deleted while its 340 GB BAM downloaded,
          # failing the upload's final check ("missing after upload"). One object per
          # command, so one that does not exist yet cannot stop the rest.
          '    ( CANINE_BEATS=0; while sleep {interval}; do'.format(interval = BUCKET_HEARTBEAT_INTERVAL),
          '      gcloud storage objects update "$CANINE_BUCKET_CLAIM" --if-generation-match="$CANINE_BUCKET_CLAIM_GEN" --custom-time="$(date -u +%Y-%m-%dT%H:%M:%SZ)" > /dev/null 2>&1 || :',
          '      CANINE_BEATS=$((CANINE_BEATS+1)); [ $((CANINE_BEATS % {n})) -eq 0 ] || continue'.format(n = BUCKET_CONTENT_REFRESH_BEATS),
          '      for CANINE_OBJ in {objs}; do gcloud storage objects update "$CANINE_OBJ" --custom-time="$(date -u +%Y-%m-%dT%H:%M:%SZ)" > /dev/null 2>&1 || :; done'.format(
            objs = bucket_object_patterns(upload_plan)),
          '    done ) &',
          '    CANINE_BUCKET_HB_PID=$!',
          # A failed or cancelled upload used to leave the bucket "working", so the
          # next job waited out the whole limit before taking over -- seen in
          # production when a workflow was cancelled and restarted. scancel sends
          # SIGTERM with KillWait (300 s) before SIGKILL, so the trap has time to
          # run. Releasing the claim lets exactly one waiter take over at once. It
          # does not change the exit code: the requeue-vs-fail meaning of 5 and 1
          # survives.
          '    canine_bucket_release() {',
          '      kill $CANINE_BUCKET_HB_PID 2> /dev/null || :',
          # Before anything else: a mount left behind blocks every later upload
          # of this bucket on this node (see canine_rw_unmount). Only one this job
          # made: a job requeueing because another job's mount is live must not
          # take that one down on its way out. Best effort: SIGKILL, which scancel
          # sends once KillWait runs out, skips the trap, which is why the next
          # job also clears a leftover before it mounts.
          '      [ "${CANINE_BUCKET_RW_MOUNTED:-0}" != "1" ] || canine_rw_unmount',
          '      if [ "${CANINE_BUCKET_DONE:-0}" != "1" ]; then',
          '        echo "WARNING: the upload into {b} did not finish; releasing it so the next job takes over at once" >&2'.format(b = bucket),
          '        canine_bucket_label --update-labels=wolf=stale || :',
          '        gcloud storage rm --if-generation-match="$CANINE_BUCKET_CLAIM_GEN" "$CANINE_BUCKET_CLAIM" > /dev/null 2>&1 || :',
          '      fi',
          '    }',
          '    trap canine_bucket_release EXIT',
          # So that a signal ends the script through the EXIT trap, with the
          # conventional 128+N code.
          '    trap "exit 143" TERM',
          '    trap "exit 130" INT',
        ] + uploads + [
          '    kill $CANINE_BUCKET_HB_PID 2> /dev/null || :',
          '    wait $CANINE_BUCKET_HB_PID 2> /dev/null || :',
          '    canine_bucket_label --update-labels=wolf=success',
          '    CANINE_BUCKET_DONE=1',
          '    trap - EXIT TERM INT',
          # Only after "success": released first, a waiter could find no claim and
          # the bucket still "working", and upload it again.
          '    gcloud storage rm --if-generation-match="$CANINE_BUCKET_CLAIM_GEN" "$CANINE_BUCKET_CLAIM" > /dev/null 2>&1 || :',
          '  else',
          # refresh the expiry clock so content still in use is not reclaimed
          '    gcloud storage objects update {objs} --custom-time="$CANINE_BUCKET_CT" > /dev/null 2>&1 || :'.format(objs = all_objects),
          '  fi',
          '  break',
          'done',
          'rm -f "$CANINE_BUCKET_LC" "$CANINE_BUCKET_CLAIM_BODY"',
        ]

    def bucket_populated_script(self, upload_plan, bucket_prefix):
        """
        Commands that exit 0 only if the localization bucket is already populated,
        refreshing its objects' customTime as a node job finding it populated would,
        and like it giving any object at or near its expiry a new generation first
        (bucket_renew_function). No claim is taken for that: this script has none,
        the renewal is safe without one, and it costs each of the jobs that find the
        same content old a request an object.

        It transfers nothing, so it is safe to run for a job with inputs a node must
        move: they need one only when the bucket still has to be filled.
        """
        bucket = bucket_prefix[len("gs://"):] if bucket_prefix.startswith("gs://") else bucket_prefix
        burl = shlex.quote("gs://" + bucket)
        all_objects = bucket_object_patterns(upload_plan)
        return bucket_complete_function(upload_plan) + bucket_renew_function() + [
          'if [ "$(gcloud storage buckets describe {burl} --format="value(labels.wolf)" 2>/dev/null)" == "success" ] && canine_bucket_complete && canine_bucket_renew {b} {limit} {objs}; then'.format(
            burl = burl, b = shlex.quote(bucket), limit = self.bucket_stale_margin, objs = all_objects),
          '  echo "INFO: localization bucket {b} {populated}" >&2'.format(b = bucket, populated = BUCKET_ALREADY_POPULATED),
          # refresh the expiry clock, as the node job this replaces would have
          '  gcloud storage objects update {objs} --custom-time="$(date -u +%Y-%m-%dT%H:%M:%SZ)" > /dev/null 2>&1 || :'.format(objs = all_objects),
          '  exit 0',
          'fi',
          'exit 1',
        ]

    def local_upload_script(self, upload_plan, bucket_prefix, region):
        """
        Commands, run on the controller, that upload the "local" inputs in
        `upload_plan`: local paths that are not on the NFS share, so no worker can
        read them. The rest of the plan is left to the job's bucket_upload_script.

        No claim is taken. The objects are content-addressed, so every job
        uploading one uploads the same bytes, and `cp -n` skips what is already
        there. The bucket is created if absent, as the node would create it; the
        node's own create then finds it and takes the claim as usual.
        """
        bucket = bucket_prefix[len("gs://"):] if bucket_prefix.startswith("gs://") else bucket_prefix
        burl = shlex.quote("gs://" + bucket)
        lines = ['CANINE_BUCKET_CT=$(date -u +%Y-%m-%dT%H:%M:%SZ)'] + self._lifecycle_file_lines() + [
          'if ! gcloud storage buckets describe {burl} > /dev/null 2>&1; then'.format(burl = burl),
          # A 409 here is another job creating it at the same moment, so wait for
          # the bucket to become readable rather than failing.
          '  gcloud storage buckets create {burl} --location={region} {flags} --lifecycle-file="$CANINE_BUCKET_LC" > /dev/null 2>&1 || :'.format(
            burl = burl, region = shlex.quote(region), flags = BUCKET_CREATE_FLAGS),
          '  CANINE_BUCKET_TRIES=0',
          '  until gcloud storage buckets describe {burl} > /dev/null 2>&1; do'.format(burl = burl),
          '    if [ $CANINE_BUCKET_TRIES -gt 30 ]; then echo "ERROR: localization bucket {b} never became readable" >&2; exit 1; fi'.format(b = bucket),
          '    sleep 2; CANINE_BUCKET_TRIES=$((CANINE_BUCKET_TRIES+1))',
          '  done',
          'fi',
          'rm -f "$CANINE_BUCKET_LC"',
        ]
        for item in upload_plan:
            if item.kind == "local":
                lines += local_copy(item)
        return lines

    def upload_local_paths(self, upload_plan, bucket_prefix, region):
        """
        Run local_upload_script here on the controller, for a plan with any "local"
        input. Raises if the upload fails, which fails localizing the task.
        """
        local = [item for item in upload_plan if item.kind == "local"]
        if not local:
            return
        canine_logging.info1("Uploading {} local path(s) from the controller into {}".format(
          len(local), bucket_prefix))
        proc = subprocess.run(
          [BASH, "-c", "set -e\n" + "\n".join(self.local_upload_script(upload_plan, bucket_prefix, region)) + "\n"],
          capture_output = True, text = True)
        if proc.returncode != 0:
            raise RuntimeError("Could not upload local path(s) {} into {}:\n{}".format(
              ", ".join(item.fh.path for item in local), bucket_prefix, proc.stdout + proc.stderr))

    def resolve_on_controller(self, jobId) -> bool:
        """
        Settle job `jobId`'s bucket localization here on the controller, and say
        whether it worked. A job settled here needs no worker node at all.

        **Only for a job that does nothing but localize** -- wolF's LocalizeToBucket.
        The caller drops a settled job from the batch, so for any other task this
        would skip the task's own script.

        Every LocalizeToBucket used to take an exclusive n1-standard-8, even to find
        the bucket already populated, or to copy gs:// objects server-side with no
        bytes through the node. With 50-100 workflows sharing reference files, 99
        nodes booted to do nothing.

        **The controller moves no data here.** It is shared by every workflow in a
        large run, so only work that is metadata or a GCS server-side copy happens
        here. (Local paths are the exception, uploaded before this runs, since no
        worker can read them: see upload_local_paths.)

          * every input is a server-side gs:// copy or a local path: run the job's
            whole emitted claim-and-upload block here. The claim, heartbeat, release
            trap and retries all apply unchanged, so this competes fairly with
            uploaders on nodes. It waits on another job's live claim here too,
            holding a thread rather than a node. Local paths are uploaded again
            under the claim (upload_local), a no-op unless one went missing since
            localization: a node could only fail on it.
          * some input is a download onto the mount: settle only if the bucket is
            already populated (bucket_populated_script); otherwise the job goes to a
            node, which moves the bytes.

        Any failure returns False and the job goes to a node as before, which runs
        the same protocol with the node path's requeue behavior. Turned off by
        resolve_on_controller=False, or by CANINE_DISABLE_CONTROLLER_LOCALIZATION set
        on the controller.

        A settled job's stdout and stderr are the script's output, written where
        delocalization.py would put them, so delocalize() and callers building
        results from it see an ordinary finished job.
        """
        if os.environ.get("CANINE_DISABLE_CONTROLLER_LOCALIZATION"):
            reason = "CANINE_DISABLE_CONTROLLER_LOCALIZATION is set"
        elif not self.controller_resolution:
            reason = "resolve_on_controller is off"
        elif jobId not in self.bucket_plans and self._passes_everything_through(jobId):
            # Every input already is where a worker reads it -- a path on the NFS
            # share, or an existing bucketmount:// URL -- so there is no bucket and
            # nothing to do. A node would boot only to run the no-op script.
            self._write_settled_output(jobId, "", "")
            canine_logging.info1("localization job {}: every input passes through as is (paths on the "
                                 "NFS share or existing bucket mounts); no node needed".format(jobId))
            return True
        elif jobId not in self.bucket_plans:
            reason = "it has no bucket upload"
        else:
            reason = None
        if reason:
            canine_logging.info1("localization job {}: submitting it to a node: {}".format(jobId, reason))
            return False

        bucket_prefix, region, upload_plan = self.bucket_plans[jobId]
        # Anything that moves bytes goes to a node: see the docstring.
        needs_node = [item for item in upload_plan if item.kind == "mount"]
        if needs_node:
            lines = self.bucket_populated_script(upload_plan, bucket_prefix)
        else:
            lines = self.bucket_upload_script(upload_plan, bucket_prefix, region, upload_local = True)
        proc = subprocess.run([BASH, "-c", "set -e\n" + "\n".join(lines) + "\n"],
                              capture_output = True, text = True)

        env = self.environment("local")
        job_root = os.path.join(env["CANINE_JOBS"], jobId)
        os.makedirs(job_root, exist_ok = True)
        if proc.returncode != 0:
            with open(os.path.join(job_root, "controller_localization.log"), "w") as log:
                log.write(proc.stdout + proc.stderr)
            if needs_node:
                canine_logging.info1("localization job {}: bucket not yet populated, and {} input(s) must "
                                     "be moved by a node; submitting it to a node".format(jobId, len(needs_node)))
            else:
                canine_logging.warning("localization job {}: localizing on the controller exited {}; "
                                       "submitting it to a node instead (see {})".format(
                                         jobId, proc.returncode,
                                         os.path.join(job_root, "controller_localization.log")))
            return False

        self._write_settled_output(jobId, proc.stdout, proc.stderr)
        # Say what happened, not just that no node was needed: most jobs settled here
        # transfer nothing -- another workflow's job, earlier or concurrent, already
        # filled the shared bucket -- and "localized on the controller" would claim a
        # transfer that never happened.
        if BUCKET_ALREADY_POPULATED not in proc.stderr:
            how = [label for kind, label in (("server_side", "server-side copies"),
                                             ("local", "local paths uploaded from the controller"))
                   if any(item.kind == kind for item in upload_plan)]
            what = "transferred on the controller into {} ({})".format(bucket_prefix, ", ".join(how))
        elif BUCKET_WAITING in proc.stderr:
            what = "localized in {} by another job, waited for its upload".format(bucket_prefix)
        else:
            what = "already localized in {}, found complete".format(bucket_prefix)
        canine_logging.info1("localization job {}: {}; no node needed".format(jobId, what))
        return True

    def _passes_everything_through(self, jobId) -> bool:
        """
        Whether bucket localization planned job `jobId` and found nothing to upload:
        every input passed through as is. Not on a dry run, which plans no upload
        either but has not localized anything.
        """
        return (
          self.localize_to_persistent_disk and not self.persistent_disk_dry_run
          and bool(self.rodisk_paths.get(jobId))
        )

    def _write_settled_output(self, jobId, stdout, stderr):
        """
        Write a job settled on the controller's stdout and stderr where
        delocalization.py would put them, so delocalize() sees an ordinary finished job.
        """
        env = self.environment("local")
        job_root = os.path.join(env["CANINE_JOBS"], jobId)
        out_root = os.path.join(env["CANINE_OUTPUT"], jobId)
        os.makedirs(job_root, exist_ok = True)
        os.makedirs(out_root, exist_ok = True)
        for name, text in (("stdout", stdout), ("stderr", stderr)):
            path = os.path.join(job_root, name)
            with open(path, "w") as f:
                f.write(text)
            link = os.path.join(out_root, name)
            if not os.path.lexists(link):
                os.symlink(os.path.relpath(path, out_root), link)

    def bucketmount_lease_register(self):
        """
        Commands registering this job as a live consumer of the bucket it just
        mounted, so DeleteLocalizedFiles will refuse to delete content another
        worker is still reading.

        GCS has no server-side notion of "who has this gcsfuse-mounted" --
        gcsfuse is just a client -- so the bucket itself is the only state every
        VM can see. Each consumer drops a marker under _MOUNTS/ and removes it
        during teardown (see bucketmount_lease_release).

        Written with --custom-time so a lease orphaned by a crashed job is
        reaped by the same lifecycle rule as everything else, rather than
        blocking deletion of that content forever. Failure to write one is a
        warning, never fatal: this is bookkeeping, and losing it costs a
        redundant re-localization at worst.

        MUST be emitted unconditionally, outside the "mount if not already
        mounted" block. A second job landing on a node where the bucket is
        already mounted does no mounting of its own, but is every bit as much a
        consumer -- if it skipped taking a lease, the first job's teardown would
        free the content while the second was still reading it.

        The key is hostname + job + array task so it is unique across VMs and
        across array shards co-scheduled on one VM; teardown removes the exact
        URLs it recorded, never a pattern, so it can only ever free its own.
        """
        return [
          'CANINE_BUCKETMOUNT_LEASE=gs://${CANINE_BUCKETMOUNT}/_MOUNTS/$(hostname)-${SLURM_JOB_ID:-$$}-${SLURM_ARRAY_TASK_ID:-0}',
          'gcloud storage cp --custom-time="$(date -u +%Y-%m-%dT%H:%M:%SZ)" /dev/null "${CANINE_BUCKETMOUNT_LEASE}" > /dev/null 2>&1 || echo "WARNING: could not register mount lease for ${CANINE_BUCKETMOUNT}" >&2',
          'echo "${CANINE_BUCKETMOUNT_LEASE}" >> ${CANINE_JOB_INPUTS}/.bucketmount_leases',
        ]

    def bucketmount_heartbeat_start(self):
        """
        Commands starting a background loop that re-stamps customTime on this
        bucket's contents for as long as the job holds the mount.

        customTime is otherwise written once and never renewed, so a job holding
        a mount longer than localization_expiry_days loses two things at once:

          * its own _MOUNTS/ lease, after which a sibling flow's
            DeleteLocalizedFiles sees no holder and deletes content that is
            actively mounted; and
          * the data objects themselves -- the lifecycle rule carries no prefix
            filter, so GCS deletes the inputs out from under gcsfuse with no
            second flow involved at all. gcsfuse pins the object generation at
            open(), so an in-flight read fails rather than returning wrong
            bytes, but it fails.

        One bucket-wide update covers the lease and the data objects together.
        Failure to refresh is never fatal -- same reasoning as the lease write --
        and if the worker dies the loop dies with it, so content expires on the
        normal schedule rather than being pinned forever.
        """
        return [
          'CANINE_BUCKETMOUNT_HB=${CANINE_JOB_INPUTS}/.bucketmount_heartbeat_${CANINE_BUCKETMOUNT}.sh',
          # Quoted heredoc: the body is written verbatim, so $(date) is evaluated
          # per beat rather than frozen at write time. That also means the bucket
          # cannot come from CANINE_BUCKETMOUNT -- it is a plain shell variable,
          # never exported, so the child would see an empty string and update
          # "gs:///**". Pass it as $1 instead.
          # The first beat is at once, not an interval after the mount: an object
          # that is close to its expiry when it is mounted would pass it in between.
          "cat > \"${CANINE_BUCKETMOUNT_HB}\" <<'CANINE_HEARTBEAT_EOF'",
          'while true; do',
          '  gcloud storage objects update "gs://$1/**" --custom-time="$(date -u +%Y-%m-%dT%H:%M:%SZ)" > /dev/null 2>&1 || :',
          '  sleep {}'.format(int(self.bucketmount_heartbeat_seconds)),
          'done',
          'CANINE_HEARTBEAT_EOF',
          'set +e; bash "${CANINE_BUCKETMOUNT_HB}" "${CANINE_BUCKETMOUNT}" & echo $! >> ${CANINE_JOB_INPUTS}/.bucketmount_heartbeat_pids; set -e',
        ]

    def bucketmount_heartbeat_stop(self):
        """
        Teardown counterpart to bucketmount_heartbeat_start(): stops this job's
        refresh loops so the content resumes ageing normally once nobody holds it.
        """
        return [
          'if [ -f ${CANINE_JOB_INPUTS}/.bucketmount_heartbeat_pids ]; then',
          '  while read -r pid; do',
          '    kill $pid 2> /dev/null || :',
          '  done < ${CANINE_JOB_INPUTS}/.bucketmount_heartbeat_pids',
          '  rm -f ${CANINE_JOB_INPUTS}/.bucketmount_heartbeat_pids',
          'fi',
        ]

    def bucketmount_lease_release(self):
        """
        Teardown counterpart to bucketmount_lease_register(): drops this job's
        mount leases so the content becomes deletable once no worker holds it.
        """
        return [
          'if [ -f ${CANINE_JOB_INPUTS}/.bucketmount_leases ]; then',
          '  while read -r CANINE_LEASE; do',
          '    gcloud storage rm "${CANINE_LEASE}" > /dev/null 2>&1 || :',
          '  done < ${CANINE_JOB_INPUTS}/.bucketmount_leases',
          '  rm -f ${CANINE_JOB_INPUTS}/.bucketmount_leases',
          'fi',
        ]

    def bucketmount_log_mark(self):
        """
        Commands recording where this bucket's gcsfuse log ends as this job
        starts, for bucketmount_check.py to read what gcsfuse logged while the
        job ran.

        A read gcsfuse cannot serve reaches the job as an I/O error, which a tool
        may swallow and exit 0 with partial output: getdRangerSupportingReads
        reported success after pysam's "IOError: truncated file" on a mounted
        bam, and the half-finished file failed a later task on every retry.
        gcsfuse runs as a daemon with nowhere to log by default, and the node is
        deleted afterwards, so its account of the error was lost. The log lives
        on the node. After the job exits 0, the entrypoint runs the check, which
        copies this job's part of the log into the job's stderr and fails the
        job if gcsfuse failed a read of one of its inputs.

        Emitted unconditionally, like the lease: a job reusing a mount reads
        through it just the same.
        """
        return [
          'echo "${CANINE_BUCKETMOUNT} ${CANINE_BUCKETMOUNT_LOG} $([ -f ${CANINE_BUCKETMOUNT_LOG} ] && wc -c < ${CANINE_BUCKETMOUNT_LOG} | tr -d " " || echo 0) ${CANINE_BUCKETMOUNT_DIR}" >> ${CANINE_JOB_INPUTS}/.bucketmount_logs',
        ]

    @staticmethod
    def bucketmount_log_report(canine_root):
        """
        Teardown counterpart to bucketmount_log_mark(), for a job that failed
        and so never reached the entrypoint's check: copies what gcsfuse logged
        while it ran into the job's stderr, without changing its outcome.
        """
        return [
          'if [ -f ${CANINE_JOB_INPUTS}/.bucketmount_logs ]; then',
          '  python3 {} ${{CANINE_JOB_INPUTS}} --report-only || :'.format(
            os.path.join(canine_root, 'bucketmount_check.py')),
          'fi',
        ]

    def bucketmount_freshness_check(self):
        """
        Commands that keep this job from relying on content, in the bucket mount
        currently being processed, that is at or near its expiry: each such object
        is given a new generation first (bucket_renew_function).

        The task that localized an input checks it the same way, but a job can
        mount it long after: its heartbeat would then refresh an object already
        past its expiry, which does not save it, and the job would lose it
        part-way through.

        The whole bucket is checked, not this job's inputs alone, because the
        heartbeat refreshes the whole bucket: an object it refreshed unchecked
        would look recent to the next job, whatever its state.

        An object that is still old afterwards, or that went while it was being
        renewed, fails the job before it has run anything. A bucket that could not
        be listed is only warned of: like the lease, this is bookkeeping, and the
        lookup failing says nothing about the objects.

        No claim is taken, here either: shards that mount the same bucket together
        each try, and each object is renewed by one of them.
        Expects CANINE_BUCKETMOUNT to be set -- i.e. this belongs inside the
        per-bucket mount loop, before the heartbeat starts.
        """
        return bucket_renew_function() + [
          'CANINE_BM_FRESH=0',
          'canine_bucket_renew "${{CANINE_BUCKETMOUNT}}" {limit} "gs://${{CANINE_BUCKETMOUNT}}/**" || CANINE_BM_FRESH=$?'.format(
            limit = self.bucket_stale_margin),
          'if [ $CANINE_BM_FRESH == 1 ]; then',
          '  echo "ERROR: ${CANINE_BUCKET_STALE[*]} is at or past its expiry in ${CANINE_BUCKETMOUNT} and could not be given a new generation, so it may be deleted at any time; rerun the task that localized it" >&2',
          '  exit 1',
          'elif [ $CANINE_BM_FRESH != 0 ]; then',
          '  echo "WARNING: could not check the age of the content of ${CANINE_BUCKETMOUNT}" >&2',
          'fi',
        ]

    def bucketmount_reachability_check(self):
        """
        Commands verifying that every input symlinked into the bucket mount
        currently being processed actually resolves.

        A mounted-but-empty bucket is gcsfuse's nastiest failure mode: the mount
        succeeds, `mountpoint -q` passes, and reads come back ENOENT far away
        from the cause. Two ways to land there -- the objects were never written,
        or this node already had the bucket mounted from before they were (the
        loop skips remounting an existing mountpoint) and its metadata cache is
        stale.

        Those causes are node-local or transient, so the shard exits 5 and is
        retried elsewhere. But a link also fails to resolve when its object is
        gone from the bucket itself, e.g. deleted by another workflow's
        DeleteLocalizedFiles while this job waited. No node can fix that, and
        exit 5 isn't counted against the preemption limit, so the shard would
        requeue forever. So the bucket is asked directly: an object it doesn't
        have exits 1, failing the shard; one it has, or a lookup that itself
        fails, exits 5 as before. The whole bucket is mounted, so a link's path
        under the mount is its object's name in the bucket.
        Expects CANINE_JOB_INPUTS, CANINE_BUCKETMOUNT and CANINE_BUCKETMOUNT_DIR
        to be set -- i.e. this belongs inside the per-bucket mount loop.
        """
        return [
          'for CANINE_BM_LINK in $(find ${CANINE_JOB_INPUTS} -maxdepth 1 -type l 2> /dev/null); do',
          '  CANINE_BM_TARGET=$(readlink "$CANINE_BM_LINK")',
          '  if [[ "$CANINE_BM_TARGET" == ${CANINE_BUCKETMOUNT_DIR}/* && ! -e "$CANINE_BM_LINK" ]]; then',
          '    CANINE_BM_OBJECT="gs://${CANINE_BUCKETMOUNT}/${CANINE_BM_TARGET#${CANINE_BUCKETMOUNT_DIR}/}"',
          '    if ! CANINE_BM_LS_ERR=$(gcloud storage ls "$CANINE_BM_OBJECT" 2>&1 > /dev/null) && [[ "$CANINE_BM_LS_ERR" == *"matched no objects"* ]]; then',
          '      echo "ERROR: $CANINE_BM_LINK: $CANINE_BM_OBJECT is not in the bucket (deleted, or never written); no node can resolve it" >&2',
          '      exit 1',
          '    fi',
          '    echo "ERROR: $CANINE_BM_LINK does not resolve inside bucket mount ${CANINE_BUCKETMOUNT}; retrying on another node" >&2',
          '    exit 5',
          '  fi',
          'done',
        ]

    def job_setup_teardown(self, jobId: str, patterns: typing.Dict[str, str], transport = None) -> typing.Tuple[str, str, str, typing.Dict[str, typing.List[str]]]:
        """
        Returns a tuple of (setup script, localization script, teardown script) for the given job id.
        Must call after pre-scanning inputs
        """

        # generate job variable, exports, and localization_tasks arrays
        # - job variables and exports are set when setup.sh is _sourced_
        # - localization tasks are run when localization.sh is _run_
        job_vars = set()
        exports = [
            'export CANINE_NODE_NAME=$(curl -H "Metadata-Flavor: Google" http://metadata.google.internal/computeMetadata/v1/instance/name 2> /dev/null)',
            'export CANINE_NODE_ZONE=$(basename $(curl -H "Metadata-Flavor: Google" http://metadata.google.internal/computeMetadata/v1/instance/zone 2> /dev/null))'
        ]
        array_exports = {}
        canine_rodisks = []
        canine_bucketmounts = []
        docker_args = ['-v $CANINE_ROOT:$CANINE_ROOT']
        localization_tasks = [
            'if [[ -d $CANINE_JOB_INPUTS ]]; then cd $CANINE_JOB_INPUTS; fi'
        ]

        #
        # create creation script for persistent disk, if specified
        if self.localize_to_persistent_disk or self.use_scratch_disk:
            localization_tasks += ["[ -f .scratchdisk_lock_pids ] && rm .scratchdisk_lock_pids || :"]

        if self.localize_to_persistent_disk:
            # FIXME: we don't have an easy way of parsing which inputs are common
            #        to all shards at this point. if every localizable input is
            #        common to each shard, then we'll upload the same content
            #        multiple times, once per shard. thus, for now we suboptimally
            #        just localize the same file multiple times.

            bucket_prefix, _, bucketmount_paths, upload_plan = self.create_bucket_mount(self.inputs[jobId], dry_run = self.persistent_disk_dry_run)

            # save bucketmount:// URLs for files saved to the bucket for later use
            self.rodisk_paths[jobId] = bucketmount_paths

            # The worker decides for itself whether to upload -- bucket creation
            # is the mutex and the bucket label carries the state -- so the
            # script is emitted unconditionally. That is exactly what makes a
            # concurrent sibling wait instead of re-uploading the same content.
            if not self.persistent_disk_dry_run and len(upload_plan):
                zone = self.backend_zone()
                self.bucket_plans[jobId] = (bucket_prefix, _zone_to_region(zone), upload_plan)
                # local paths no worker can read go up now, from here
                self.upload_local_paths(upload_plan, bucket_prefix, _zone_to_region(zone))
                localization_tasks += self.bucket_upload_script(
                  upload_plan, bucket_prefix, _zone_to_region(zone)
                )

            # every localizable input is now bucket-resident (or will be, by the
            # time the script above finishes), so consume them all through the
            # read-only mount rather than as files to download
            for k, v_array in self.rodisk_paths[jobId].items():
                # If prepare_job_inputs already made a redundant copy of this
                # input, drop it -- the content is going to the bucket instead.
                #
                # The localized_path != path guard is load-bearing:
                # FileType.__init__ seeds localized_path with the *original*
                # path, and localize_file() is what later repoints it at the
                # copy. Under this flow local inputs are turned into bucket
                # mounts before that ever runs, so an unguarded rm here deletes
                # the upstream task's own output -- which is exactly how a
                # previous run destroyed its produce/ outputs and left only the
                # .crc32c sidecars behind.
                for v in self.inputs[jobId][k]:
                    if v.localization_mode == "local" and v.localized_path != v.path:
                        localization_tasks += ["if [ -f {0} -o -d {0} ]; then rm -f {0}; fi".format(v.localized_path)]

                # transform this input into a bucket-mount FileType, to be mounted.
                # A path on the NFS share passed through as itself; like any share
                # path NFSLocalizer sees, it is handed to the task as a string.
                if not self.persistent_disk_dry_run:
                    self.inputs[jobId][k] = [
                      file_handlers.HandleBucketMountURL(v) if "://" in v else file_handlers.StringLiteral(v)
                      for v in v_array
                    ]

                # if this is a dry run, we are only interested in the bucketmount URL string literals;
                # we will not actually be attempting to mount it. this is mainly
                # for wolf.LocalizeToBucket, which returns bucketmount path inputs
                # as its outputs. this would likely not be useful for most others
                # tasks, since they would have no idea what to do with a bucketmount string
                # literal
                else:
                    self.inputs[jobId][k] = [file_handlers.StringLiteral(v) for v in v_array]

        #
        # create creation/teardown scripts for scratch disk, if specified
        scratch_disk_already_exists = False
        if self.use_scratch_disk:
            scratch_disk_prefix, \
            scratch_disk_creation_script, \
            scratch_disk_teardown_script, \
            finished_scratch_disk_url = self.create_persistent_disk(
              disk_name = self.scratch_disk_name + "-" + jobId, # one scratch disk per shard
              disk_size = self.scratch_disk_size,
              moved_marker = os.path.join(self.environment('remote')['CANINE_OUTPUT'], jobId, MOVED_MARKER) if self.move_to_bucket else None
            )

            localization_tasks += scratch_disk_creation_script

            # if scratch disk already exists and is finalized (as indicated by
            # blank disk creation script), mount it read-only using the same
            # machinery we use to mount any other RODISK.
            if len(scratch_disk_creation_script) == 0:
                scratch_disk_already_exists = True

                canine_rodisks.append(finished_scratch_disk_url[9:]) # strip 'rodisk://' prefix
                exports += ["export CANINE_RODISK_{}={}".format(len(canine_rodisks), finished_scratch_disk_url[9:])] # strip 'rodisk://' prefix
                exports += ["export CANINE_RODISK_DIR_{}={}".format(len(canine_rodisks), scratch_disk_prefix)]

                # we also need to bypass running the script if scratch_disk_job_avoid
                # is True. this will happen later

        # the job's output is already on its finished scratch disk, so
        # localization ends with exit 15 and the job is skipped
        skips_job = self.use_scratch_disk and scratch_disk_already_exists and self.scratch_disk_job_avoid

        local_download_size = self.local_download_size.get(jobId, 0)
        disk_name = None
        if local_download_size > 0 and self.temporary_disk_type is not None:
            #There used to be a bug here: Note that GB is 10^9, while gibibyte is 2^30, so when 
            #the size is calculated, don't divide the size by
            #0.95*2**30 (as was done before) but instead with 0.95*10**9
            local_download_size = max(
                10,
                1+int(local_download_size / (0.95*10**9)) # bytes -> gigabytes (not gibibytes) with 5% safety margin
            )
            if local_download_size > 65535:
                raise ValueError("Cannot provision {} GB disk for job {}".format(local_download_size, jobId))
            disk_name = 'canine-{}-{}-{}'.format(self.disk_key, os.urandom(4).hex(), jobId)
            device_name = 'cn{}{}'.format(os.urandom(2).hex(), jobId)
            exports += [
                'export CANINE_LOCAL_DISK_SIZE={}GB'.format(local_download_size),
                'export CANINE_LOCAL_DISK_TYPE={}'.format(self.temporary_disk_type),
                'export CANINE_LOCAL_DISK_DIR={}/{}'.format(self.local_download_dir, disk_name),
            ]
            localization_tasks += [
                'sudo mkdir -p $CANINE_LOCAL_DISK_DIR',
                'if [[ -z "$CANINE_NODE_NAME" ]]; then echo "Unable to provision disk (not running on GCE instance). Attempting download to directory on boot disk" >&2; else',
                'echo Provisioning and mounting temporary disk {}'.format(disk_name),
                'gcloud compute disks create {} --size {} --type pd-{} --zone $CANINE_NODE_ZONE'.format(
                    disk_name,
                    local_download_size,
                    self.temporary_disk_type
                ),
                'gcloud compute instances attach-disk $CANINE_NODE_NAME --zone $CANINE_NODE_ZONE --disk {} --device-name {}'.format(
                    disk_name,
                    device_name
                ),
                'gcloud compute instances set-disk-auto-delete $CANINE_NODE_NAME --zone $CANINE_NODE_ZONE --disk {}'.format(disk_name),
                'sudo mkfs.ext4 -m 0 -E lazy_itable_init=0,lazy_journal_init=0,discard /dev/disk/by-id/google-{}'.format(device_name),
                read_ahead_line('/dev/disk/by-id/google-{}'.format(device_name)),

                'sudo timeout -k 30 30 mount -o discard,defaults /dev/disk/by-id/google-{} $CANINE_LOCAL_DISK_DIR'.format(
                    device_name,
                ),
                'sudo chmod -R a+rwX {}'.format(self.local_download_dir),
                'fi'
            ]
            docker_args.append('-v $CANINE_LOCAL_DISK_DIR:$CANINE_LOCAL_DISK_DIR')

        def export_writer(key, value, is_array):
            if not is_array:
                exports.append("export {}={}".format(key, value))
            else:
                if key not in array_exports:
                    array_exports[key] = []
                array_exports[key].append(value)

        def sensitive_ext_extract(basename):
            """
            Many bioinformatics tools require a index file to exist in the same directory
            as its data file and have the same basename. Basename mangling must be sensitive
            to these namespace constraints.
            """
            # non exhaustive set of sensitive bioinformatic extensions
            search = re.search('.*?(\.bam|\.bam\.bai|\.fa|\.fa\.fai|\.fasta|\.fasta\.fai|\.vcf\.gz|\.vcf\.gz\.tbi|\.vcf\.gz\.csi)$', basename)
            if search is None:
                return None
            else:
                # return sensitive ext
                return search.groups()[0]

        ## now generate exports/localization commands

        # keep running list of basenames, in order to mangle them if duplicate
        # basenames exist. this keeps destination paths unique.
        basenames = {}

        compute_env = self.environment('remote')
        for key, file_handler_array in self.inputs[jobId].items():
            is_array = self.input_array_flag[jobId][key]
            for file_handler in file_handler_array: 
                # mangle basename if necessary
                basename = os.path.basename(os.path.abspath(file_handler.path))
                if basename in basenames:
                    basenames[basename] += 1
                    sensitive_ext = sensitive_ext_extract(basename)
                    if sensitive_ext is None:
                        basename = basename + "_" + str(basenames[basename])
                    else:
                        basename = basename[:-len(sensitive_ext)] + "_" + str(basenames[basename]) + sensitive_ext
                else:
                    basenames[basename] = 1

                #dest_path = self.reserve_path('jobs', jobId, 'inputs', basename)

                # identical to URL, but we don't have the option of localizing to
                # a persistent disk, since localization_command will create
                # some kind of FIFO
                if file_handler.localization_mode == 'stream':
                    job_vars.add(shlex.quote(key))
                    dest = self.reserve_path('jobs', jobId, 'inputs', basename)
                    localization_tasks += [file_handler.localization_command(dest.remotepath)]
                    export_writer(key, dest.remotepath, is_array)

                # this is a URL; create command to download it
                elif file_handler.localization_mode == 'url':
                    job_vars.add(shlex.quote(key))

                    exportpath = self.reserve_path('jobs', jobId, 'inputs', basename)

                    # download to the shared mount. Note this branch is NOT
                    # reached under localize_to_persistent_disk: those inputs are
                    # placed in their localization bucket by bucket_upload_script
                    # and then transformed into bucket_mount FileTypes, so they
                    # take the bucket_mount branch above instead. Routing them
                    # through here is what used to send every byte across the
                    # controller's disk twice.
                    localization_tasks += [file_handler.localization_command(exportpath.remotepath)]
                    file_handler.localized_path = exportpath

                    export_writer(key, exportpath.remotepath, is_array)

                # this is a read-only disk URL; export variables for subsequent mounting
                # and command to symlink file mount path to inputs directory
                elif file_handler.localization_mode == 'ro_disk':
                    assert file_handler.path.startswith("rodisk://")

                    job_vars.add(shlex.quote(key))

                    dgrp = re.search(r"rodisk://(.*?)/(.*)", file_handler.path)
                    disk = dgrp[1]
                    file = dgrp[2]

                    disk_dir = "/mnt/rodisks/{}".format(disk)

                    if disk not in canine_rodisks:
                        canine_rodisks.append(disk)
                        exports += ["export CANINE_RODISK_{}={}".format(len(canine_rodisks), disk)]
                        exports += ["export CANINE_RODISK_DIR_{}={}".format(len(canine_rodisks), disk_dir)]

                    dest = self.reserve_path('jobs', jobId, 'inputs', basename)

                    localization_tasks += [
                      # symlink the future RODISK path into the Canine inputs directory
                      # NOTE: it will be broken upon creation, since the RODISK will
                      #   be mounted subsequently.
                      # NOTE: it might already exist if we are retrying this task
                      # NOTE: the task also might have overwritten the symlink with its own file
                      "if [[ -e {path} && ! -L {path} ]]; then echo 'Warning: task overwrote symlink to {file} on RODISK' >&2; elif [[ ! -L {path} ]]; then ln -s {disk_dir}/{file} {path}; fi".format(disk_dir=disk_dir, file=file, path=dest.remotepath),
                    ]

                    export_writer(key, dest.remotepath, is_array)

                # this is a bucket-mounted (RODISK-replacement) URL; export
                # variables for subsequent gcsfuse mounting and a command to
                # symlink the future mount path into the inputs directory
                elif file_handler.localization_mode == 'bucket_mount':
                    assert file_handler.path.startswith("bucketmount://")

                    job_vars.add(shlex.quote(key))

                    # bucketmount://<bucket>/<object path>. The whole bucket is
                    # mounted and the symlink carries the object path, so one
                    # gcsfuse process serves every input from a given bucket --
                    # previously the second URL segment was consumed as an
                    # --only-dir, which under the one-bucket-per-localization
                    # layout would mount the bucket once per *input key*.
                    dgrp = re.search(r"bucketmount://([^/]+)/(.+)", file_handler.path)
                    bkt = dgrp[1]
                    file = dgrp[2]

                    bucketmount_key = bkt
                    mount_dir = "{}/{}".format(BUCKET_MOUNT_ROOT, bucketmount_key)

                    if bucketmount_key not in canine_bucketmounts:
                        canine_bucketmounts.append(bucketmount_key)
                        exports += ["export CANINE_BUCKETMOUNT_{}={}".format(len(canine_bucketmounts), bucketmount_key)]
                        exports += ["export CANINE_BUCKETMOUNT_DIR_{}={}".format(len(canine_bucketmounts), mount_dir)]

                    dest = self.reserve_path('jobs', jobId, 'inputs', basename)

                    localization_tasks += [
                      # symlink the future bucket-mount path into the Canine inputs directory
                      # NOTE: it will be broken upon creation, since the bucket will
                      #   be mounted subsequently.
                      # NOTE: it might already exist if we are retrying this task
                      # NOTE: the task also might have overwritten the symlink with its own file
                      "if [[ -e {path} && ! -L {path} ]]; then echo 'Warning: task overwrote symlink to {file} on bucket mount' >&2; elif [[ ! -L {path} ]]; then ln -s {mount_dir}/{file} {path}; fi".format(mount_dir=mount_dir, file=file, path=dest.remotepath),
                    ]

                    export_writer(key, dest.remotepath, is_array)

                # this is a local file; copy or symlink it to the inputs directory.
                # if we are localizing to a persistent disk, create commands
                # to copy it there.
                elif file_handler.localization_mode == "local":
                    job_vars.add(shlex.quote(key))

                    dest = self.reserve_path('jobs', jobId, 'inputs', basename)

                    with self.transport_context(transport) as transport:
                        self.localize_file(
                            file_handler,
                            dest,
                            transport=transport
                        )

                    # update localized_path
                    file_handler.localized_path = dest.remotepath

                    exportpath = dest.remotepath

                    # NB: unreachable under localize_to_persistent_disk -- those
                    # inputs are uploaded by upload_local_paths (kind="local") or
                    # passed through as NFS paths, and transformed before this
                    # loop runs.

                    export_writer(
                      key,
                      exportpath,
                      is_array
                    )

                # this is a string literal
                elif file_handler.localization_mode == "string":
                    job_vars.add(shlex.quote(key))

                    export_writer(
                      key,
                      shlex.quote(file_handler.path), # not actually a path, per se
                      is_array
                    )

                else:
                    canine_logging.print("Unknown localization command:", file_handler.localization_mode, "skipping", key, file_handler.path,
                        file=sys.stderr, type="warning"
                    )

        #
        # add paths to array job files to exports
        for k in array_exports.keys():
            dest = self.reserve_path('jobs', jobId)
            exports += ['export {0}="{1}/{0}_array.txt"'.format(k, dest.remotepath)]

        # A finished scratch disk is among the read-only disks; an unfinished one
        # is attached read-write, which counts as well.
        self.attached_disks[jobId] = len(canine_rodisks) + \
          int(self.use_scratch_disk and not scratch_disk_already_exists)

        #
        # Mount RO disks if any
        exports += ["export CANINE_N_RODISKS={}".format(len(canine_rodisks))]
        if len(canine_rodisks):
            localization_tasks += [
              "[ -f .rodisk_lock_pids ] && rm .rodisk_lock_pids || :",
              'echo "INFO: $(date -u +%T) Attaching ${CANINE_N_RODISKS} read-only disk(s) ..." >&2',
            ] + self.rodisk_attach() + [
              'echo "INFO: $(date -u +%T) Attach calls done; mounting ..." >&2',
              # then wait for each disk's device, and mount it
              "for i in `seq ${CANINE_N_RODISKS}`; do",
              "CANINE_RODISK=CANINE_RODISK_${i}",
              "CANINE_RODISK=${!CANINE_RODISK}",
              "CANINE_RODISK_DIR=CANINE_RODISK_DIR_${i}",
              "CANINE_RODISK_DIR=${!CANINE_RODISK_DIR}",

              "if [[ ! -d ${CANINE_RODISK_DIR} ]]; then",
              "sudo mkdir -p ${CANINE_RODISK_DIR}",
              "fi",

              # this disk's attach output, if it needed attaching
              "DIAG_FILE=${CANINE_RODISK_DIAG_DIR}/${CANINE_RODISK}",

              # mount the disk if it's not already
              # as before, we can run into a race condition here, so we again
              # force a zero exit
              "if ! mountpoint -q ${CANINE_RODISK_DIR}; then",
              # wait for device to attach
              "tries=0",
              "while [ ! -b /dev/disk/by-id/google-${CANINE_RODISK} ]; do",
                'if [ $tries -gt 12 ]; then',
                  # check if the disk has attached successfully, but doesn't appear in /dev
                  # this means the node is likely bad
                  'if [ ! -b /dev/disk/by-id/google-${CANINE_RODISK} ] && gcloud compute disks describe ${CANINE_RODISK} --zone $CANINE_NODE_ZONE --format "csv(users)[no-heading]" | grep \'^http\' | grep -q $CANINE_NODE_NAME\'$\'; then',
                    'sudo touch /.fatal_disk_issue_sentinel',
                    'echo "ERROR: Node cannot attach disk; node is likely bad. Tagging for deletion. Will retry on another node." >&2',
                    'exit 5', # retry on another node
                  'fi',
                  # otherwise, it didn't attach for some other reason
                  'echo "ERROR: Read-only disk could not be attached!" >&2; [ -s $DIAG_FILE ] && { echo "The following error message may contain insight:" >&2; cat $DIAG_FILE >&2; } || :',
                  'exit 1',
                'fi',
                "sleep 10; ((++tries))",
              "done",

              read_ahead_line("/dev/disk/by-id/google-${CANINE_RODISK}"),
              # mount within Slurm worker container
              "sudo timeout -k 30 30 mount -o noload,ro,defaults /dev/disk/by-id/google-${CANINE_RODISK} ${CANINE_RODISK_DIR} || true",
              "fi",

              # because we forced zero exits for the previous commands,
              # we need to verify that the mount actually exists
              'mountpoint -q ${CANINE_RODISK_DIR} || { echo "ERROR: Read-only disk mount failed!" >&2; [ -s $DIAG_FILE ] && { echo "The following error message may contain insight:" >&2; cat $DIAG_FILE >&2; } || :; exit 1; }',

              # also verify that the filesystem is OK
              "timeout -k 30 30 ls ${CANINE_RODISK_DIR} > /dev/null || { echo 'WARNING: Read-only disk did not properly mount on this node; retrying.' >&2; exit 5; }",

              # lock the disk; will be unlocked during teardown script (or if script crashes)
              # this is to ensure that we don't unmount the disk during teardown
              # if other processes are still using it
              "flock -os ${CANINE_RODISK_DIR} sleep infinity & echo $! >> ${CANINE_JOB_INPUTS}/.rodisk_lock_pids",

              'echo "INFO: $(date -u +%T) Successfully attached read-only disk ${CANINE_RODISK}." >&2',

              "done",
              'echo "INFO: $(date -u +%T) Mounted ${CANINE_N_RODISKS} read-only disk(s)." >&2',
            ]

        #
        # Mount bucket-mounted (RODISK-replacement) inputs, if any
        exports += ["export CANINE_N_BUCKETMOUNTS={}".format(len(canine_bucketmounts))]
        if len(canine_bucketmounts):
            localization_tasks += [
              "for i in `seq ${CANINE_N_BUCKETMOUNTS}`; do",
              "CANINE_BUCKETMOUNT=CANINE_BUCKETMOUNT_${i}",
              "CANINE_BUCKETMOUNT=${!CANINE_BUCKETMOUNT}",
              "CANINE_BUCKETMOUNT_DIR=CANINE_BUCKETMOUNT_DIR_${i}",
              "CANINE_BUCKETMOUNT_DIR=${!CANINE_BUCKETMOUNT_DIR}",

              'echo "INFO: Mounting bucket ${CANINE_BUCKETMOUNT} ..." >&2',

              # Bucket mounts are node-lifetime: once mounted, a bucket stays
              # mounted until the VM is deleted and no job ever unmounts it. Any
              # unmount in teardown races the other shards sharing the mount on
              # this node, and no lock closes that race cheaply.
              #
              # The lock file lives beside the mountpoint, not inside it, so it
              # stays openable whatever state the mount is in. mkdir -p/touch/
              # chown are idempotent under concurrent shards, so no lock needed.
              "sudo mkdir -p $(dirname ${CANINE_BUCKETMOUNT_DIR})",
              "CANINE_BUCKETMOUNT_MOUNTLOCK=$(dirname ${CANINE_BUCKETMOUNT_DIR})/.$(basename ${CANINE_BUCKETMOUNT_DIR}).mountlock",
              "sudo touch ${CANINE_BUCKETMOUNT_MOUNTLOCK} && sudo chown $(id -u):$(id -g) ${CANINE_BUCKETMOUNT_MOUNTLOCK}",
              # gcsfuse's log, read by bucketmount_log_mark and _report, beside the
              # mountpoints for the same reason as the lock -- but in a directory of
              # its own that the mounting user owns. Daemonized, gcsfuse also creates
              # <log>.stderr next to the log, and the mountpoints' directory is root's:
              # with the log there, every mount failed "open ....gcsfuse.log.stderr:
              # permission denied".
              "CANINE_BUCKETMOUNT_LOGDIR=$(dirname ${CANINE_BUCKETMOUNT_DIR})/.gcsfuse-logs",
              "sudo mkdir -p ${CANINE_BUCKETMOUNT_LOGDIR} && sudo chown $(id -u):$(id -g) ${CANINE_BUCKETMOUNT_LOGDIR}",
              "CANINE_BUCKETMOUNT_LOG=${CANINE_BUCKETMOUNT_LOGDIR}/$(basename ${CANINE_BUCKETMOUNT_DIR}).log",
              "touch ${CANINE_BUCKETMOUNT_LOG}",

              # Fast path: already mounted and live on this node, so skip the
              # lock entirely. timeout guards stat against a hung FUSE daemon.
              "if ! { mountpoint -q ${CANINE_BUCKETMOUNT_DIR} && timeout 10 stat ${CANINE_BUCKETMOUNT_DIR} > /dev/null 2>&1; }; then",

              # Multiple shards of the same scatter job routinely start on the
              # same node in the same instant, and each independently checks
              # "is this already mounted?" -- everything from here through the
              # gcsfuse invocation must run under this lock so only one shard
              # ever actually mounts; every other shard just waits briefly here,
              # then finds mountpoint -q already true once it gets the lock.
              # This only serializes that brief setup race, not any actual job
              # work -- once mounted, every shard reads from the same mount
              # fully concurrently for the rest of its run. No shard ever
              # holds CANINE_BUCKETMOUNT_MOUNTLOCK past this subshell, so a
              # fresh shard's exclusive acquisition here only ever contends
              # with other shards currently IN this same setup race, never
              # with ones already past it and running their own job -- and
              # since the lock is scoped to this subshell's own fd, it's
              # released automatically the instant the holder exits for any
              # reason, including a crash or preemption, so there's no
              # scenario where it's held forever by a dead process. -w is
              # purely a defensive bound against a holder that's genuinely
              # still alive but hung; it is NOT there to bound normal
              # contention, so it errs generous rather than tight.
              #
              # Confirmed live: without this lock, several shards starting
              # together on one node raced to run gcsfuse on the identical
              # path concurrently, and every one of them failed --
              # fusermount3 reported "the user doesn't have write-access on
              # the mount point: read-only file system" for all of them,
              # which has nothing to do with the mountpoint's real permissions
              # or a stale mount; it's what a racing concurrent mount attempt
              # looks like from the losing side. Also confirmed live: an
              # earlier, tighter 90s bound was itself too tight -- one shard
              # among just 8 contenders on one node still timed out waiting,
              # even though another shard on the same node mounted the same
              # bucket in under a second, moments earlier. flock gives no
              # fairness guarantee among waiters, so real wait times under
              # ordinary contention can run well past what a single mount's
              # own duration would suggest.
              "(",
              'flock -x -w 300 200 || { echo "ERROR: timed out waiting for bucketmount lock" >&2; exit 1; }',

              # The mountpoint must be WRITABLE BY THE USER THAT RUNS gcsfuse.
              # fusermount3 refuses otherwise ("the user doesn't have
              # write-access on the mount point: permission denied"), and
              # gcsfuse below runs unprivileged.
              #
              # This differs from the RODISK path above, which `sudo mount`s and
              # so can leave the mountpoint owned by root. The bucketmount path
              # inherited the `sudo mkdir` from it but not the `sudo` on the
              # mount itself, which made every bucket mount fail.
              #
              # Deliberately NOT fixed by running `sudo gcsfuse`: mounting as
              # the invoking user keeps the mount readable by that user without
              # needing `-o allow_other`, and podman maps the task container's
              # root to this same UID (--uidmap in wolf/task.py), so the task
              # container can read it too.
              # A job that finished on this node moments ago may have unmounted
              # this same path from under us, leaving a stale FUSE endpoint.
              # Every subsequent operation on it -- stat, mkdir, even flock --
              # then fails with ENOTCONN or EACCES rather than ENOENT, so it must
              # be cleared before the path is touched at all. Observed live as
              # "mkdir: cannot stat ...: Permission denied" followed by
              # "flock: ...: Transport endpoint is not connected".
              'if ! stat ${CANINE_BUCKETMOUNT_DIR} > /dev/null 2>&1 && mount | grep -qF " ${CANINE_BUCKETMOUNT_DIR} "; then',
              '  echo "WARNING: clearing stale FUSE mount at ${CANINE_BUCKETMOUNT_DIR}" >&2',
              '  fusermount -uz ${CANINE_BUCKETMOUNT_DIR} 2> /dev/null || sudo umount -l ${CANINE_BUCKETMOUNT_DIR} 2> /dev/null || :',
              'fi',

              "if [[ ! -d ${CANINE_BUCKETMOUNT_DIR} ]]; then",
              "sudo mkdir -p ${CANINE_BUCKETMOUNT_DIR}",
              "fi",
              # only before it's mounted: a live mount is the job user's, and
              # root is refused access to it ("chown: cannot access")
              "mountpoint -q ${CANINE_BUCKETMOUNT_DIR} || sudo chown $(id -u):$(id -g) ${CANINE_BUCKETMOUNT_DIR}",

              # unlike RODISK, mounting has no cross-node attach race to
              # protect against: gcsfuse supports many concurrent read-only
              # mounts of the same bucket/prefix, so we can just mount if
              # not already mounted, with no backoff/retry dance
              "if ! mountpoint -q ${CANINE_BUCKETMOUNT_DIR}; then",
              # CANINE_BUCKETMOUNT is the bucket name; the whole bucket is
              # mounted and each input's object path lives in its symlink, so
              # one gcsfuse process serves every input from this bucket
              "CANINE_BUCKETMOUNT_BUCKET=${CANINE_BUCKETMOUNT}",
              # gcsfuse resolves credentials via ADC and does NOT read
              # CLOUDSDK_CONFIG, so point it explicitly at the credentials the
              # image stages there. Without this the authenticating identity
              # depends on whatever ADC happens to resolve to (metadata-server
              # SA vs. the copied user credentials), which silently works in
              # one project and fails in another. Mirrors the rclone path in
              # backends/dockerTransient.py. Scoped to this subshell only --
              # nothing else in this script reads GOOGLE_APPLICATION_CREDENTIALS.
              'if [ -z "${GOOGLE_APPLICATION_CREDENTIALS:-}" ] && [ -f "${CLOUDSDK_CONFIG}/application_default_credentials.json" ]; then export GOOGLE_APPLICATION_CREDENTIALS=${CLOUDSDK_CONFIG}/application_default_credentials.json; fi',
              # 200>&-: the gcsfuse daemon must not inherit the mountlock fd. It
              # lives for the node's lifetime, so an inherited fd would hold the
              # lock forever and every other shard waiting here would time out.
              "timeout -k 60 60 gcsfuse -o ro --implicit-dirs --log-file ${CANINE_BUCKETMOUNT_LOG} --log-severity warning --log-format text ${CANINE_BUCKETMOUNT_BUCKET} ${CANINE_BUCKETMOUNT_DIR} 200>&- || { echo 'ERROR: Bucket mount failed!' >&2; exit 1; }",

              # Slurm (proctrack/cgroup) kills every process in a job's cgroup
              # when the job ends, including this gcsfuse daemon -- which would
              # leave every other shard on the node reading a dead mount
              # ("Transport endpoint is not connected"). Move the daemon to the
              # root cgroup of each controller Slurm tracks so it outlives the
              # job that started it. Confirmed live: without this the mount dies
              # with its first job; with it, a later job still reads it.
              'for CANINE_GCSFUSE_PID in $(pgrep -f -- "gcsfuse.* ${CANINE_BUCKETMOUNT_DIR}$"); do',
              '  for CANINE_CG in freezer cpuset memory devices; do',
              '    [ -f /sys/fs/cgroup/${CANINE_CG}/cgroup.procs ] && echo ${CANINE_GCSFUSE_PID} | sudo tee /sys/fs/cgroup/${CANINE_CG}/cgroup.procs > /dev/null || :',
              '  done',
              '  [ -f /sys/fs/cgroup/cgroup.controllers ] && echo ${CANINE_GCSFUSE_PID} | sudo tee /sys/fs/cgroup/cgroup.procs > /dev/null || :',
              'done',
              "fi",

              'mountpoint -q ${CANINE_BUCKETMOUNT_DIR} || { echo "ERROR: Bucket mount did not appear!" >&2; exit 1; }',
              ") 200>${CANINE_BUCKETMOUNT_MOUNTLOCK} || exit 1",
              "fi",

            # a skipped job doesn't read its inputs, so one that's gone, or at its
            # expiry, mustn't fail it
            ] + (self.bucketmount_freshness_check() + self.bucketmount_reachability_check() if not skips_job else []) + self.bucketmount_lease_register() + self.bucketmount_heartbeat_start() + self.bucketmount_log_mark() + [

              'echo "INFO: Successfully mounted bucket ${CANINE_BUCKETMOUNT}." >&2',

              "done",
            ]

        ## Symlink common inputs to job inputs
        localization_tasks += [
            'find "$CANINE_COMMON"/ -mindepth 1 -maxdepth 1 -exec sh -c "ln -s {} "$CANINE_JOB_INPUTS"/ || echo \'Could not symlink common input {}\' >&2" \;'
        ]

        # generate setup script
        setup_script = '\n'.join(
            line.rstrip()
            for line in [
                '#!/bin/bash',
                'export CANINE_JOB_VARS={}'.format(':'.join(job_vars)),
                'export CANINE_JOB_INPUTS="{}"'.format(os.path.join(compute_env['CANINE_JOBS'], jobId, 'inputs')),
                'export CANINE_JOB_WORKSPACE="{}"'.format(
                  os.path.join(compute_env['CANINE_JOBS'], jobId, 'workspace') if not self.use_scratch_disk else scratch_disk_prefix
                ),
                'export CANINE_JOB_ROOT="{}"'.format(os.path.join(compute_env['CANINE_JOBS'], jobId)),
                'export CANINE_JOB_SETUP="{}"'.format(os.path.join(compute_env['CANINE_JOBS'], jobId, 'setup.sh')),
                'export CANINE_JOB_LOCALIZATION="{}"'.format(os.path.join(compute_env['CANINE_JOBS'], jobId, 'localization.sh')),
                'export CANINE_JOB_TEARDOWN="{}"'.format(os.path.join(compute_env['CANINE_JOBS'], jobId, 'teardown.sh')),
                'export CANINE_DOCKER_ARGS="{docker} $CANINE_DOCKER_ARGS"'.format(docker=' '.join(set(docker_args))),
                'mkdir -p $CANINE_JOB_INPUTS',
                # a scratch disk's workspace is its mountpoint, which localization
                # makes as root: the job's user can't, and failed on every job
                'mkdir -p $CANINE_JOB_WORKSPACE' if not self.use_scratch_disk else '',
                'chmod 755 $CANINE_JOB_LOCALIZATION'
            ]
            # all exported job variables
            + exports
        ) + "\n"

        # generate localization script
        localization_script = '\n'.join(
          [
            "#!/bin/bash",
            "set -e",
            "shopt -s expand_aliases #DEBUG_OMIT",
            "alias gcloud=gcloud_exp_backoff #DEBUG_OMIT"
          ] + localization_tasks +
          ( # skip running task script if finished scratch disk already exists via special localizer exit code
            ["exit 15 #DEBUG_OMIT"] if skips_job else []
          )
        ) + "\nset +e\n"

        # generate teardown script
        move_bucket = self.move_bucket_name() if self.move_to_bucket else None
        teardown_script = '\n'.join(
            line.rstrip()
            for line in [
                '#!/bin/bash',
                'set -e',
                'shopt -s expand_aliases #DEBUG_OMIT',
                'alias gcloud=gcloud_exp_backoff #DEBUG_OMIT',
                'if [[ -d $CANINE_JOB_WORKSPACE ]]; then cd $CANINE_JOB_WORKSPACE; fi',
            ] + (
                # move_to_bucket: the bucket delocalization moves the outputs to,
                # created only for a job that succeeded. Not indented: its
                # lifecycle heredoc's terminator must start the line.
                ['if [[ -z $CANINE_DEBUG_MODE && $CANINE_JOB_RC == 0 ]]; then'] +
                self.move_bucket_script(move_bucket) +
                ['fi'] if move_bucket else []
            ) + [
                # 'mv ../stderr ../stdout .',
                # do not run delocalization script if we're in debug mode
                'if [[ -z $CANINE_DEBUG_MODE ]]; then if which python3 2>/dev/null >/dev/null; then python3 {script_path} {output_root} {shard} {patterns} {copyflags} {scratchflag} {finishedflag} {moveflags}; else python {script_path} {output_root} {shard} {patterns} {copyflags} {scratchflag} {finishedflag} {moveflags}; fi; fi'.format(
                    script_path = os.path.join(compute_env['CANINE_ROOT'], 'delocalization.py'),
                    output_root = compute_env['CANINE_OUTPUT'],
                    shard = jobId,
                    patterns = ' '.join(
                        '-p {} {}'.format(name, shlex.quote(pattern) if name not in {"stdout", "stderr"} else pattern)
                        for name, pattern in patterns.items()
                    ),
                    copyflags = ' '.join(
                        '-c {}'.format(name)
                        for name in self.files_to_copy_to_outputs 
                    ),
                    scratchflag = "--scratch" if self.use_scratch_disk else "",
                    finishedflag = "--finished_scratch" if self.use_scratch_disk and scratch_disk_already_exists and self.scratch_disk_job_avoid else "",
                    moveflags = "--move-bucket {} --move-mount {}".format(move_bucket, BUCKET_MOUNT_ROOT + "/" + move_bucket) if move_bucket else "",
                ),

                # remove stream dir
                'if [[ -n "$CANINE_STREAM_DIR" ]]; then rm -rf $CANINE_STREAM_DIR; fi',

                # remove all files in workspace directory not captured by outputs
                f'comm -23 <(find $CANINE_JOB_WORKSPACE ! -type d | sort) <(find {compute_env["CANINE_OUTPUT"]}/{jobId} -mindepth 2 -type l -exec readlink -f {{}} \; | sort) | xargs rm -f' if self.cleanup_job_workdir and not self.use_scratch_disk else '',

                # unmount all RODISKs, if they're not in use
                # first, release all locks obtained by this job
                'if [ -f ${CANINE_JOB_INPUTS}/.rodisk_lock_pids ]; then',
                '  while read -r pid; do',
                '    kill $pid',
                '  done < ${CANINE_JOB_INPUTS}/.rodisk_lock_pids',
                '  rm -f ${CANINE_JOB_INPUTS}/.rodisk_lock_pids',
                'fi',
                # unmount each, then detach the unmounted ones together
                '(cd /',
                'CANINE_RODISKS_TO_DETACH=()',
                'echo "INFO: $(date -u +%T) Unmounting ${CANINE_N_RODISKS} read-only disk(s) ..." >&2',
                'for i in $(seq ${CANINE_N_RODISKS}); do',
                '  CANINE_RODISK=CANINE_RODISK_${i}',
                '  CANINE_RODISK=${!CANINE_RODISK}',
                '  CANINE_RODISK_DIR=CANINE_RODISK_DIR_${i}',
                '  CANINE_RODISK_DIR=${!CANINE_RODISK_DIR}',
                '  echo "Unmounting read-only disk ${CANINE_RODISK}" >&2',
                '  if flock -n ${CANINE_RODISK_DIR} true && mountpoint -q ${CANINE_RODISK_DIR} && sudo umount ${CANINE_RODISK_DIR}; then',
                '    CANINE_RODISKS_TO_DETACH+=(${CANINE_RODISK})',
                '  else',
                '    echo "Read-only disk ${CANINE_RODISK} is busy and will not be unmounted during teardown. It is likely in use by another job." >&2',
                '  fi',
                'done',
                'echo "INFO: $(date -u +%T) Detaching ${#CANINE_RODISKS_TO_DETACH[@]} read-only disk(s) ..." >&2',
            ] + self.rodisk_detach() + [
                'echo "INFO: $(date -u +%T) Detach calls done." >&2',
                ')',

                # Bucket mounts are node-lifetime and are never unmounted here
                # (see the mount loop). Only this job's own bookkeeping is undone:
                # stop refreshing customTime, then drop its mount leases.
            ] + self.bucketmount_heartbeat_stop() + self.bucketmount_lease_release() + self.bucketmount_log_report(compute_env['CANINE_ROOT']) + [
            ] + ( scratch_disk_teardown_script if self.use_scratch_disk else [] ) + (
                # a job skipped on its finished scratch disk mounts it read-only,
                # like any read-only disk, and has no scratch-disk teardown; under
                # move_to_bucket its delocalization moves the outputs off it, so
                # once it's detached above, nothing needs it
                self.moved_disk_teardown(finished_scratch_disk_url[len("rodisk://"):],
                  os.path.join(compute_env['CANINE_OUTPUT'], jobId, MOVED_MARKER))
                if self.move_to_bucket and skips_job else []
            )
        )
        return setup_script, localization_script, teardown_script, array_exports

    @abc.abstractmethod
    def __enter__(self):
        """
        Enter localizer context.
        May take any setup action required
        """
        pass

    def __exit__(self, *args):
        """
        Exit localizer context
        May take any cleanup action required
        """
        if self._local_dir is not None:
            self._local_dir.cleanup()
        if self.clean_on_exit:
            try:
                with self.backend.transport() as transport:
                    transport.rmdir(self.staging_dir)
            except:
                pass

    @abc.abstractmethod
    def localize_file(self, src: str, dest: PathType, transport: typing.Optional[AbstractTransport] = None):
        """
        Localizes the given file.
        """
        pass

    @abc.abstractmethod
    def localize(self, inputs: typing.Dict[str, typing.Dict[str, str]], patterns: typing.Dict[str, str], overrides: typing.Optional[typing.Dict[str, typing.Optional[str]]] = None) -> str:
        """
        3 phase task:
        1) Pre-scan inputs to determine proper localization strategy for all inputs
        2) Begin localizing job inputs. For each job, check the predetermined strategy
        and set up the job's setup, localization, and teardown scripts
        3) Finally, finalize the localization. This may include broadcasting the
        staging directory or copying a batch of gcloud storage files
        Returns the remote staging directory, which is now ready for final startup
        """
        pass
