"""
A URL input shared by a task's shards is localized once, into common/, and each shard's
input points at it. When a shard fails, job avoidance removes only that shard's jobs/
directory (Orchestrator.job_avoid) and the task is staged again into the same staging
directory, beside the common/ copy left from before. The restaged shard's input has to
point at a file that exists.

Staging runs over the local filesystem with a stand-in for `gcloud storage cp` that
keeps its -L manifest the way gcloud does: a source the manifest lists as completed is
skipped, whatever the destination.
"""

import os
import re
import shutil
import stat
from unittest.mock import MagicMock

import pytest

from canine.backends.local import LocalTransport
from canine.localization import base
from canine.localization.file_handlers import HandleGSURL
from canine.localization.nfs import NFSLocalizer

SHARED = "gs://refs-bucket/ref/genome.dict"

FAKE_GCLOUD = r"""#!/bin/bash
# gcloud storage cp [flags] -L <manifest> <src> <dest>: skips a source its manifest
# lists as completed, otherwise writes it and records it
[ "$1 $2" = "storage cp" ] || exit 1
shift 2
args=()
while [ $# -gt 0 ]; do
    case $1 in
        -L) manifest=$2; shift 2;;
        -*) shift;;
        *) args+=("$1"); shift;;
    esac
done
src=${args[0]}; dest=${args[1]}
# gcloud's own columns
[ -f "$manifest" ] || echo "Source,Destination,Start,End,Md5,Source Size,Bytes Transferred,Result,Description" > "$manifest"
if grep -q "^$src,.*,OK,$" "$manifest"; then
    skipped="Skipping item $src because manifest marks it as skipped or completed."
    echo "$skipped" >&2
    echo "$src,file://$dest,t0,t0,,17,0,skip,$skipped" >> "$manifest"
    exit 0
fi
echo "contents of $src" > "$dest"
echo "$src,file://$dest,t0,t1,md5,17,17,OK," >> "$manifest"
"""


@pytest.fixture
def staging(tmp_path, monkeypatch):
    """A staging directory on a stand-in for the NFS share, and the fake gcloud."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    gcloud = bin_dir / "gcloud"
    gcloud.write_text(FAKE_GCLOUD)
    gcloud.chmod(gcloud.stat().st_mode | stat.S_IXUSR)
    monkeypatch.setenv("PATH", "{}:{}".format(bin_dir, os.environ["PATH"]))
    monkeypatch.setattr(HandleGSURL, "get_requester_pays", lambda self: False)
    share = tmp_path / "nfs"
    share.mkdir()
    monkeypatch.setattr(base, "SHARED_MOUNT", str(share))
    return str(share / "task")


def stage(staging_dir, inputs):
    backend = MagicMock()
    backend.transport = LocalTransport
    # as Orchestrator.localize_inputs_and_script calls it: not entered as a context
    NFSLocalizer(backend, staging_dir = staging_dir).localize(inputs, {"stdout": "../stdout"})


def exported(staging_dir, job, name):
    """The path a job's setup script exports for an input."""
    with open(os.path.join(staging_dir, "jobs", job, "setup.sh")) as fh:
        match = re.search(r"^export {}=\"?([^\"\n]+)\"?$".format(name), fh.read(), re.M)
    assert match, "no export of {} for job {}".format(name, job)
    return match[1]


def readable(staging_dir, job, name):
    """
    Whether a job's input will be there when it runs: staged already (a common input,
    linked into the job's inputs), or downloaded by the job's localization script.
    """
    path = exported(staging_dir, job, name)
    with open(os.path.join(staging_dir, "jobs", job, "localization.sh")) as fh:
        return os.path.isfile(path) or " {}".format(path) in fh.read()


def common_files(staging_dir):
    """common/'s localized files, without gcloud's manifest."""
    return sorted(f for f in os.listdir(os.path.join(staging_dir, "common")) if not f.startswith("."))


def fail(staging_dir, job):
    """What job avoidance does to a failed shard before it is staged again."""
    shutil.rmtree(os.path.join(staging_dir, "jobs", job))


SHARDS = {"0": {"ref": SHARED, "n": "0"}, "1": {"ref": SHARED, "n": "1"}}


class TestASharedInputIsLocalizedOnce:

    def test_each_shard_reads_it(self, staging):
        stage(staging, SHARDS)
        for job in SHARDS:
            assert readable(staging, job, "ref"), job

    def test_it_lands_in_common(self, staging):
        stage(staging, SHARDS)
        assert common_files(staging) == ["genome.dict"]


class TestRestagingAFailedShard:

    def test_its_input_is_downloaded_when_no_other_shard_shares_it(self, staging):
        stage(staging, SHARDS)
        fail(staging, "0")
        stage(staging, {"0": SHARDS["0"], "1": None})
        assert readable(staging, "0", "ref")

    def test_every_failed_shard_reads_it(self, staging):
        stage(staging, SHARDS)
        for job in SHARDS:
            fail(staging, job)
        stage(staging, SHARDS)
        for job in SHARDS:
            assert readable(staging, job, "ref"), job

    def test_it_is_not_localized_again(self, staging):
        stage(staging, SHARDS)
        for job in SHARDS:
            fail(staging, job)
        stage(staging, SHARDS)
        assert common_files(staging) == ["genome.dict"]


class TestTwoSourcesWithOneBasename:
    """The renaming common/ exists for: different sources must not share a copy."""

    INPUTS = {
        "0": {"a": "gs://bucket-one/x/genome.dict", "b": "gs://bucket-two/y/genome.dict"},
        "1": {"a": "gs://bucket-one/x/genome.dict", "b": "gs://bucket-two/y/genome.dict"},
    }

    def _contents(self, staging, job):
        return {name: open(exported(staging, job, name)).read() for name in ("a", "b")}

    def test_each_reads_its_own_source(self, staging):
        stage(staging, self.INPUTS)
        for job in self.INPUTS:
            contents = self._contents(staging, job)
            assert contents["a"] == "contents of gs://bucket-one/x/genome.dict\n"
            assert contents["b"] == "contents of gs://bucket-two/y/genome.dict\n"

    def test_each_reads_its_own_source_after_restaging(self, staging):
        stage(staging, self.INPUTS)
        for job in self.INPUTS:
            fail(staging, job)
        stage(staging, self.INPUTS)
        for job in self.INPUTS:
            contents = self._contents(staging, job)
            assert contents["a"] == "contents of gs://bucket-one/x/genome.dict\n"
            assert contents["b"] == "contents of gs://bucket-two/y/genome.dict\n"
