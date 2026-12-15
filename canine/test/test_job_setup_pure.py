"""
Job setup lines that failed harmlessly on every job, each printing an error to its
stderr that a scan of job output then had to tell from real ones (2026-11-23):

- setup.sh made the job's workspace as the job's user, but a scratch disk's workspace
  is the disk's mountpoint under a root-owned directory, which localization makes
  with sudo: "mkdir: cannot create directory '/mnt/rwdisks': Permission denied".
- A bucket mount's directory was chowned even when the bucket was already mounted,
  as it stays for the node's lifetime, and root is refused access to the job user's
  live FUSE mount: "chown: cannot access '/mnt/bucketmounts/...': Permission denied".
"""
import shutil
import subprocess
from unittest.mock import MagicMock, patch

import google.api_core.exceptions
import pytest

from canine.localization import base
from canine.localization.file_handlers import HandleBucketMountURL
from canine.localization.local import BatchedLocalizer

BASH = shutil.which("bash")
CHOWN = "sudo chown $(id -u):$(id -g) ${CANINE_BUCKETMOUNT_DIR}"


def scripts(use_scratch_disk):
    """setup.sh and localization.sh of a job reading a bucket-mounted input."""
    loc = BatchedLocalizer(MagicMock(), use_scratch_disk = use_scratch_disk, scratch_disk_name = "canine-scratch-abc")
    loc.clean_on_exit = False
    loc.inputs = {"0": {"bam": [HandleBucketMountURL("bucketmount://wolf-1-us-central1-abc/bam/x.bam")]}}
    loc.input_array_flag = {"0": {"bam": False}}
    disk = ("/mnt/rwdisks/canine-scratch-abc-0", ["echo create"], ["echo teardown"], None)
    with patch.object(loc, "create_persistent_disk", return_value = disk):
        setup, localization, _, _ = loc.job_setup_teardown("0", {"stdout": "../stdout", "stderr": "../stderr"}, MagicMock())
    return setup, localization


class TestTheWorkspace:

    def test_a_scratch_disk_workspace_is_left_to_localization(self):
        setup, localization = scripts(use_scratch_disk = True)
        assert 'export CANINE_JOB_WORKSPACE="/mnt/rwdisks/canine-scratch-abc-0"' in setup
        assert "mkdir -p $CANINE_JOB_WORKSPACE" not in setup
        assert "echo create" in localization

    def test_localization_makes_the_scratch_disks_mountpoint_as_root(self):
        loc = BatchedLocalizer(MagicMock(), use_scratch_disk = True, scratch_disk_name = "canine-scratch-abc")
        disk_client = MagicMock()
        disk_client.get.side_effect = google.api_core.exceptions.NotFound("no disk")
        with patch.object(base, "get_default_gcp_zone", return_value = "us-central1-a"), \
             patch.object(base, "gcloud_disk_client", return_value = disk_client):
            mountpoint, create, _, _ = loc.create_persistent_disk(disk_name = "abc", disk_size = 10)
        assert mountpoint.startswith("/mnt/rwdisks/")
        assert 'sudo mkdir -p "$GCP_TSNT_DISKS_DIR/$GCP_DISK_NAME"' in create

    def test_a_workspace_on_nfs_is_made_by_setup(self):
        setup, _ = scripts(use_scratch_disk = False)
        assert "mkdir -p $CANINE_JOB_WORKSPACE" in setup
        assert "mkdir -p $CANINE_JOB_INPUTS" in setup


@pytest.mark.skipif(BASH is None, reason = "bash not available")
class TestTheBucketMountsOwner:

    @staticmethod
    def chown_line():
        _, localization = scripts(use_scratch_disk = False)
        lines = [l.strip() for l in localization.splitlines() if CHOWN in l]
        assert len(lines) == 1
        return lines[0]

    def run(self, mounted):
        """What the chown line runs, with mountpoint and sudo stubbed."""
        proc = subprocess.run([BASH], capture_output = True, text = True, input = "\n".join([
          "mountpoint() {{ return {}; }}".format(0 if mounted else 1),
          "sudo() { echo \"sudo $*\"; }",
          "CANINE_BUCKETMOUNT_DIR=/mnt/bucketmounts/b",
          self.chown_line(),
        ]))
        assert proc.returncode == 0, proc.stderr
        return proc.stdout

    def test_a_new_mount_directory_is_given_to_the_job_user(self):
        assert self.run(mounted = False).startswith("sudo chown ")

    def test_a_live_mount_is_left_alone(self):
        assert self.run(mounted = True) == ""
