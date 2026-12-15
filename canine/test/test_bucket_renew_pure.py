"""
bucket_renew.py: the staged script that gives content at or near its expiry a new
generation. What it does to a bucket is tested through the shell that calls it, in
test_localizer_bucket_upload_pure.py and test_localizer_reachability_pure.py; here,
what it shares with canine, and the parts that need no bucket.
"""
import ast
import os
import stat
import sys

import pytest

import canine.localization.base as base
import canine.localization.bucket_renew as renew

SCRIPT = base.AbstractLocalizer.staged_script_source(base.BUCKET_RENEW_SCRIPT)


class TestWhatItSharesWithCanine:
    def test_it_is_staged(self):
        assert base.BUCKET_RENEW_SCRIPT in base.STAGED_SCRIPTS
        assert "parallel_download.py" in base.STAGED_SCRIPTS, "whose client it imports, from beside it"

    def test_the_exit_code_for_old_content(self):
        assert renew.STALE == base.BUCKET_RENEW_STALE
        assert renew.STALE not in (0, 1, 2), "1 and 2 are how an interpreter exits on an error of its own"

    def test_it_ends_with_the_line_a_whole_copy_is_known_by(self):
        with open(SCRIPT) as fh:
            assert fh.read().rstrip("\n").splitlines()[-1] == base.BUCKET_RENEW_EOF

    def test_it_is_run_by_an_interpreter_and_not_directly(self):
        assert not os.stat(SCRIPT).st_mode & stat.S_IXUSR
        with open(SCRIPT) as fh:
            assert not fh.readline().startswith("#!")

    def test_it_does_not_import_canine(self):
        """It is staged for nodes, where canine is not installed."""
        with open(SCRIPT) as fh:
            tree = ast.parse(fh.read())
        imported = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                imported |= {alias.name.split(".")[0] for alias in node.names}
            elif isinstance(node, ast.ImportFrom):
                assert node.level == 0, "a relative import needs the package"
                imported.add(node.module.split(".")[0])
        assert imported - set(sys.stdlib_module_names) == {"parallel_download"}

    def test_the_bookkeeping_it_leaves_alone(self):
        assert renew.CLAIM_OBJECT == base.BUCKET_CLAIM_OBJECT
        assert renew.LEASE_PREFIX == "_MOUNTS/"
        register = "\n".join(base.AbstractLocalizer.bucketmount_lease_register(None))
        assert "/_MOUNTS/" in register


class TestWhenAnObjectIsOld:
    DAY = 86400

    def test_the_margin_short_of_the_expiry(self):
        assert renew.old_after(1, 3 * 3600) == 21 * 3600
        assert renew.old_after(7, 3 * 3600) == 7 * self.DAY - 3 * 3600

    def test_half_an_expiry_no_longer_than_twice_the_margin(self):
        """So that recent content stays recent: a one-day bucket, and three heartbeats that come to 30 h."""
        assert renew.old_after(1, 30 * 3600) == 12 * 3600
        assert renew.old_after(1, 12 * 3600) == 12 * 3600

    @pytest.mark.parametrize("stamp", ["2026-11-30T16:14:18.123Z", "2026-11-30T16:14:18Z"])
    def test_a_custom_time_is_read_with_or_without_a_fraction(self, stamp):
        assert renew.age({"customTime": stamp}, 1796055258 + 100) == 100

    def test_an_object_with_no_custom_time_is_not_old(self):
        assert renew.age({"name": "a"}, 0) is None
        assert not renew.is_old({"name": "a"}, 10, 10 ** 10)

    def test_the_limit_is_inclusive(self):
        item = {"name": "a", "customTime": "2026-11-30T16:14:18Z"}
        assert renew.is_old(item, 100, 1796055258 + 100)
        assert not renew.is_old(item, 100, 1796055258 + 99)

    @pytest.mark.parametrize("name", ["_MOUNTS/node1-12-0", ".wolf_claim"])
    def test_bookkeeping_is_never_old(self, name):
        assert not renew.is_old({"name": name, "customTime": "2020-01-01T00:00:00Z"}, 100, 1796055258)

    def test_content_named_like_the_claim_elsewhere_is_content(self):
        assert renew.is_old({"name": "inp/.wolf_claim", "customTime": "2020-01-01T00:00:00Z"}, 100, 1796055258)


class TestTheURLsItTakes:
    def test_one_object(self):
        assert renew.split_url("b", "gs://b/inp/my reads.bam") == (False, "inp/my reads.bam")

    def test_everything_under_a_prefix(self):
        assert renew.split_url("b", "gs://b/data/ref/**") == (True, "data/ref/")

    def test_the_whole_bucket(self):
        assert renew.split_url("b", "gs://b/**") == (True, "")

    def test_a_wildcard_inside_a_name_is_part_of_the_name(self):
        """An input's name may hold one; only a trailing /** means a directory."""
        assert renew.split_url("b", "gs://b/inp/a*b[1].txt") == (False, "inp/a*b[1].txt")

    def test_another_buckets_url_is_refused(self):
        with pytest.raises(ValueError):
            renew.split_url("b", "gs://bb/inp/reads.bam")

    def test_names_are_quoted_whole_in_a_request(self):
        url = renew.api_url("b", "inp/my reads#1.bam", "/compose", ifGenerationMatch="7")
        assert url.endswith("/b/b/o/inp%2Fmy%20reads%231.bam/compose?ifGenerationMatch=7")


class TestItsArguments:
    def test_no_urls_is_nothing_to_check(self):
        assert renew.main(["b", "10800"]) == renew.FRESH

    @pytest.mark.parametrize("argv", [[], ["b"], ["b", "soon", "gs://b/**"], ["--check"]])
    def test_a_call_it_cannot_read_is_not_a_pass(self, argv, capsys):
        assert renew.main(argv) == renew.UNREADABLE
        assert "usage" in capsys.readouterr().err
