"""
copies_mapped_outputs: a scratch-disk task's outputs that output_map functions
read are copied to the NFS, so make_output_DF reads them there, not from a
rodisk:// or bucketmount:// URL the controller can't open.
"""
from canine.orchestrator import copies_mapped_outputs

MAP = {"size": int, "contamination": float}


def test_scratch_disk_copies_mapped_outputs():
    args = copies_mapped_outputs({"strategy": "NFS", "use_scratch_disk": True}, MAP)
    assert args["files_to_copy_to_outputs"] == {"size", "contamination"}


def test_moved_outputs_are_copied_too():
    args = copies_mapped_outputs({"use_scratch_disk": True, "move_to_bucket": True}, MAP)
    assert args["files_to_copy_to_outputs"] == {"size", "contamination"}
    assert args["move_to_bucket"]


def test_keeps_the_outputs_already_copied():
    args = copies_mapped_outputs({"use_scratch_disk": True, "files_to_copy_to_outputs": ["metrics"]}, MAP)
    assert args["files_to_copy_to_outputs"] == {"metrics", "size", "contamination"}


def test_without_a_scratch_disk_nothing_changes():
    # its outputs are already on the NFS
    for args in ({"strategy": "NFS"}, {"use_scratch_disk": False}):
        assert copies_mapped_outputs(args, MAP) is args


def test_without_mapped_outputs_nothing_changes():
    args = {"use_scratch_disk": True, "files_to_copy_to_outputs": {"metrics"}}
    assert copies_mapped_outputs(args, {}) is args


def test_the_task_config_is_not_changed():
    args = {"use_scratch_disk": True, "files_to_copy_to_outputs": {"metrics"}}
    copies_mapped_outputs(args, MAP)
    assert args == {"use_scratch_disk": True, "files_to_copy_to_outputs": {"metrics"}}
