import copy
import json
import typing
import os
import re
import time
from math import ceil
import sys
import warnings
import traceback
from importlib.metadata import version as _pkg_version
from subprocess import CalledProcessError
from .adapters import AbstractAdapter, ManualAdapter, FirecloudAdapter
from .backends import AbstractSlurmBackend, LocalSlurmBackend, RemoteSlurmBackend, DummySlurmBackend, TransientGCPSlurmBackend, TransientImageSlurmBackend, DockerTransientImageSlurmBackend, LocalDockerSlurmBackend
from .localization import AbstractLocalizer, BatchedLocalizer, LocalLocalizer, RemoteLocalizer, NFSLocalizer, file_handlers
from .localization.base import MOVED_MARKER
from .utils import check_call, pandas_write_hdf5_buffered, canine_logging
import yaml
import numpy as np
import pandas as pd
from operator import itemgetter
from itertools import groupby


ADAPTERS = {
    'Manual': ManualAdapter,
    'Firecloud': FirecloudAdapter,
    'Terra': FirecloudAdapter
}

BACKENDS = {
    'Local': LocalSlurmBackend,
    'Remote': RemoteSlurmBackend,
    'TransientGCP': TransientGCPSlurmBackend,
    'TransientImage': TransientImageSlurmBackend,
    'DockerTransientImage': DockerTransientImageSlurmBackend,
    'LocalDocker': LocalDockerSlurmBackend,
    'Dummy': DummySlurmBackend
}

LOCALIZERS = {
    'Batched': BatchedLocalizer,
    'Local': LocalLocalizer,
    'Remote': RemoteLocalizer,
    'NFS': NFSLocalizer
}

ENTRYPOINT = """#!/bin/bash
export CANINE="{version}"
export CANINE_BACKEND="{{backend}}"
export CANINE_ADAPTER="{{adapter}}"
export CANINE_RETRY_LIMIT={{retry_limit}}
export CANINE_PREEMPT_LIMIT=5 # hardcoded to 5 for now, since preemptible VMs are ~1/5 the cost of nonpreemptible
export CANINE_ROOT="{{CANINE_ROOT}}"
export CANINE_COMMON="{{CANINE_COMMON}}"
export CANINE_OUTPUT="{{CANINE_OUTPUT}}"
export CANINE_JOBS="{{CANINE_JOBS}}"
# This job, to requeue: <array>_<task> for a job array's task. The array's last
# task has the array's own ID as its SLURM_JOB_ID, which would requeue them all.
[ -n "$SLURM_ARRAY_JOB_ID" ] && CANINE_SLURM_JOB=$SLURM_ARRAY_JOB_ID"_"$SLURM_ARRAY_TASK_ID || CANINE_SLURM_JOB=$SLURM_JOB_ID
echo -n '---- STARTING JOB SETUP ... ' >&2
source $CANINE_JOBS/$SLURM_ARRAY_TASK_ID/setup.sh
echo 'COMPLETE ----' >&2
# restarts that weren't preemptions: requeues after a recoverable localization failure or a job failure
if [ $((${{{{SLURM_RESTART_COUNT:-0}}}}-$([ -f $CANINE_JOB_ROOT/.localization_failure_count ] && cat $CANINE_JOB_ROOT/.localization_failure_count || echo -n 0)-$([ -f $CANINE_JOB_ROOT/.job_failure_count ] && cat $CANINE_JOB_ROOT/.job_failure_count || echo -n 0))) -ge $CANINE_PREEMPT_LIMIT ]; then
  # localization must have completed successfully and job must not have exited with a failure
  if [[ ( -e $CANINE_JOB_ROOT/.localizer_exit_code && $(cat $CANINE_JOB_ROOT/.job_exit_code) -eq 0) && \
        (( -e $CANINE_JOB_ROOT/.job_exit_code && $(cat $CANINE_JOB_ROOT/.job_exit_code) -eq 0 ) || \
         ! -e $CANINE_JOB_ROOT/.job_exit_code) \
  ]]; then
    echo "Preemption limit exceeded; requeueing on non-preemptible nodes" >&2
    exit 123 # special exit code indicating excessive preemption
  fi
fi
rm -f $CANINE_JOB_ROOT/.*exit_code || :
CANINE_CLEANUP_RC=
echo '~~~~ STARTING JOB LOCALIZATION ~~~~' >&2
$CANINE_JOBS/$SLURM_ARRAY_TASK_ID/localization.sh >&2
export LOCALIZER_JOB_RC=$?
if [ $LOCALIZER_JOB_RC -eq 0 ]; then
  echo '~~~~ LOCALIZATION COMPLETE ~~~~' >&2
  echo -n 0 > $CANINE_JOB_ROOT/.localizer_exit_code
  cd $CANINE_JOB_WORKSPACE
  while true; do
    CANINE_CLEANUP_RC=
    echo '======================' >&2
    echo '==== STARTING JOB ====' >&2
    echo '======================' >&2
    {{pipeline_script}}
    export CANINE_JOB_RC=$?
    # a tool can exit 0 after gcsfuse failed one of its reads; see bucketmount_check.py
    if [ $CANINE_JOB_RC == 0 ] && [ -f $CANINE_JOB_INPUTS/.bucketmount_logs ]; then
      python3 $CANINE_ROOT/bucketmount_check.py $CANINE_JOB_INPUTS >&2
      [ $? == 3 ] && export CANINE_JOB_RC=74 || : # EX_IOERR
    fi
    if [ $CANINE_JOB_RC == 0 ]; then
      echo '====================================' >&2
      echo '==== JOB COMPLETED SUCCESSFULLY ====' >&2
      echo '====================================' >&2
      break
    else
      echo    "!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!" >&2
      printf  "!!!! JOB FAILED! (EXIT CODE %-16s!!!!\n" "$CANINE_JOB_RC)" >&2
      echo    "!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!" >&2
      echo $(($([ -f $CANINE_JOB_ROOT/.job_failure_count ] && cat $CANINE_JOB_ROOT/.job_failure_count || echo -n 0)+1)) > $CANINE_JOB_ROOT/.job_failure_count
      echo '++++ STARTING JOB CLEANUP ++++' >&2
      $CANINE_JOBS/$SLURM_ARRAY_TASK_ID/teardown.sh >&2
      TEARDOWN_RC=$?
      CANINE_CLEANUP_RC=$TEARDOWN_RC
      [ $TEARDOWN_RC == 0 ] && echo '++++ CLEANUP COMPLETE ++++' >&2 || echo '!+++ CLEANUP FAILURE +++!' >&2
      # failures, not restarts, are counted against the limit: restarts include
      # preemptions, which have their own (CANINE_PREEMPT_LIMIT)
      CANINE_JOB_FAILURES=$(cat $CANINE_JOB_ROOT/.job_failure_count)
      [[ $CANINE_JOB_FAILURES -gt $CANINE_RETRY_LIMIT ]] && {{{{ echo "ERROR: Retry limit of $CANINE_RETRY_LIMIT retries exceeded" >&2; break; }}}} || :
      if [[ $CANINE_JOB_RC -eq 137 ]]; then
        echo "INFO: job ran out of memory; will not attempt to requeue." >&2
        break
      fi
      echo "INFO: Retrying job (attempt $CANINE_JOB_FAILURES/$CANINE_RETRY_LIMIT)" >&2
      [ -f $CANINE_JOB_ROOT/stdout ] && mv $CANINE_JOB_ROOT/stdout $CANINE_JOB_ROOT/stdout_${{{{SLURM_RESTART_COUNT:-0}}}} || :
      [ -f $CANINE_JOB_ROOT/stderr ] && mv $CANINE_JOB_ROOT/stderr $CANINE_JOB_ROOT/stderr_${{{{SLURM_RESTART_COUNT:-0}}}} || :
      scontrol requeue $CANINE_SLURM_JOB
    fi
  done
  echo -n $CANINE_JOB_RC > $CANINE_JOB_ROOT/.job_exit_code
# these are special exit codes that localization.sh can explicitly return
elif [ $LOCALIZER_JOB_RC -eq 5 ]; then # localization failed due to recoverable reason (e.g. quota); requeue the job
  echo "WARNING: localization will be retried" >&2
  echo $(($([ -f $CANINE_JOB_ROOT/.localization_failure_count ] && cat $CANINE_JOB_ROOT/.localization_failure_count || echo -n 0)+1)) > $CANINE_JOB_ROOT/.localization_failure_count
  scontrol requeue $CANINE_SLURM_JOB
elif [ $LOCALIZER_JOB_RC -eq 15 ]; then # localization and job can be skipped (to facilitate avoidance of scratch disk tasks)
  echo '~~~~ LOCALIZATION SKIPPED ~~~~' >&2
  export CANINE_JOB_RC=0
  echo -n "DNR" > $CANINE_JOB_ROOT/.job_exit_code
  echo -n $LOCALIZER_JOB_RC > $CANINE_JOB_ROOT/.localizer_exit_code
else
  echo '!~~~ LOCALIZATION FAILURE! JOB CANNOT RUN! ~~~!' >&2
  echo -n "DNR" > $CANINE_JOB_ROOT/.job_exit_code
  echo -n $LOCALIZER_JOB_RC > $CANINE_JOB_ROOT/.localizer_exit_code
  export CANINE_JOB_RC=$LOCALIZER_JOB_RC
fi
# a failed job that isn't requeued has already run the teardown, as its
# cleanup; a second run would fail, detaching a scratch disk already detached
if [ -n "$CANINE_CLEANUP_RC" ]; then
  echo "INFO: the job's cleanup already ran its teardown" >&2
  DELOC_RC=$CANINE_CLEANUP_RC
else
  echo '++++ STARTING JOB DELOCALIZATION ++++' >&2
  cd $CANINE_JOB_ROOT
  $CANINE_JOBS/$SLURM_ARRAY_TASK_ID/teardown.sh >&2
  DELOC_RC=$?
  [ $DELOC_RC == 0 ] && echo '++++ DELOCALIZATION COMPLETE ++++' >&2 || echo '!+++ DELOCALIZATION FAILURE +++!' >&2
fi
echo -n $DELOC_RC > $CANINE_JOB_ROOT/.teardown_exit_code
exit $CANINE_JOB_RC
""".format(version=_pkg_version("canine"))

def _numeric_sacct_columns(acct):
    """
    sacct's counts as nullable integers, and PlannedCPURAW (where queried) as a float.
    A row can come back with a count missing: at the end of a CTSP run a plain int cast
    raised "cannot convert float NaN to integer" and the whole cost summary was lost.
    Such a row keeps <NA>, which resolve_job_resources() treats as unknown.
    """
    for column in ("CPUTimeRAW", "ReqCPUS", "NCPUS"):
        if column in acct.columns:
            acct[column] = pd.to_numeric(acct[column], errors = "coerce").astype("Int64")
    if "PlannedCPURAW" in acct.columns:
        acct["PlannedCPURAW"] = pd.to_numeric(acct["PlannedCPURAW"], errors = "coerce")
    return acct


# The Slurm GRES that counts each node's attachable persistent disks. GCE allows
# 128 per VM, the boot disk among them, and Slurm doesn't otherwise know how many
# a node already has, so jobs that attach many (e.g. reading every BWA shard's
# scratch disk) could land on one node together and fail to attach. A cluster
# that defines it (slurm_gcp_docker, from v0.18.7) gets each job's request
# added; on one that doesn't, nothing is requested, as a job requesting an
# undefined GRES could never run.
DISK_GRES = "pdisk"

def _with_gres(existing: typing.Optional[str], name: str, count: int) -> str:
    """A --gres value: the existing one, if any, with name:count added."""
    return "{}:{}".format(name, count) if not existing else "{},{}:{}".format(existing, name, count)

def _job_indices_to_array_str(indices: typing.List[int]) -> str:
    """Convert a sorted list of job indices into a compact SLURM array range string.

    e.g. [0, 1, 2, 5, 6, 9] -> "0-2,5-6,9"
    """
    array_range = []
    for _, g in groupby(enumerate(indices), lambda i: i[0] - i[1]):
        group = list(map(itemgetter(1), g))
        if len(group) > 1:
            array_range.append(f"{group[0]}-{group[-1]}")
        else:
            array_range.append(str(group[0]))
    return ",".join(array_range)

def stringify(obj: typing.Any, safe: bool = True) -> typing.Any:
    """
    Recurses through the dictionary, converting objects to strings
    """
    if isinstance(obj, list):
        return [
            stringify(elem)
            for elem in obj
        ]
    elif isinstance(obj, dict):
        return {
            key:stringify(val)
            for key, val in obj.items()
        }
    elif isinstance(obj, pd.core.series.Series) or \
         isinstance(obj, pd.core.indexes.base.Index) or \
         isinstance(obj, np.ndarray):
        return [
            stringify(elem)
            for elem in obj.tolist()
        ]
    elif isinstance(obj, pd.core.frame.DataFrame):
        return stringify(obj.to_dict(orient = "list"))
    # pass through FileType objects as-is
    elif isinstance(obj, file_handlers.FileType):
        return obj

    if safe:
        if "\n" in str(obj):
            raise TypeError('Unsupported type "{}"'.format(type(obj)))

    return str(obj)

class StringifyTypeError(TypeError):
    pass

# sacct's placeholders for a job that hasn't started/finished yet -- real,
# not hypothetical, since the whole batch's sacct data gets grouped on every
# poll of wait_for_jobs_to_finish, not just once a job is confirmed done.
_SACCT_TIME_PLACEHOLDERS = {"Unknown": "", "-": ""}


def _attempt_sort_key(start_col):
    """
    Sort key for ordering a job's preemption/requeue attempts chronologically
    by Start. Deliberately NOT Submit: Submit is the original job submission
    time and stays constant across every requeue of the same JobID (a
    requeue doesn't get a new Submit), so sorting on it doesn't reliably
    produce chronological order -- pandas' sort isn't guaranteed stable for
    tied keys, so picking iloc[-1] afterward wasn't actually guaranteed to
    land on the chronologically last attempt, even though it often would by
    chance. Start genuinely varies per attempt, so it doesn't have this
    problem. Maps sacct's "Unknown"/"-" placeholders to "" so an attempt that
    hasn't started yet sorts *before* every real ISO timestamp string, rather
    than after (plain lexicographic comparison would otherwise put "Unknown"
    last, since "U" > any digit).
    """
    return start_col.replace(_SACCT_TIME_PLACEHOLDERS)


def general_partition(partition):
    """
    The partition with every node type of a one-type partition's kind, as
    slurm_gcp_docker names them: "main" for a preemptible type's (named for the
    type, e.g. n1-highcpu-16), "nonpreemptible" for a non-preemptible one's
    (n1-highcpu-16-nonp). None for any other partition, a GPU type's included.
    A job too big for its node type can run there, on whichever type its node
    weights pick.
    """
    if not isinstance(partition, str) or partition in {"", "main", "nonpreemptible", "all", "gpu"}:
        return None
    if re.search(r"-nonp-\d", partition):
        return None
    return "nonpreemptible" if partition.endswith("-nonp") else "main"


def copies_mapped_outputs(localizer_args, output_map):
    """
    The localization arguments, with every output an output_map function reads
    added to files_to_copy_to_outputs if the task uses a scratch disk. Its outputs
    are otherwise returned as rodisk:// URLs (or bucketmount:// ones, if
    move_to_bucket moves them), which only a worker can read; make_output_DF runs
    the functions on the controller, which reads only the NFS copies.
    """
    if not output_map or not localizer_args.get("use_scratch_disk"):
        return localizer_args
    return {
      **localizer_args,
      "files_to_copy_to_outputs" : set(localizer_args.get("files_to_copy_to_outputs") or ()) | set(output_map)
    }


class Orchestrator(object):
    """
    Main class
    Parses a configuration object, initializes, runs, and cleans up a Canine Pipeline
    """

    @staticmethod
    def fill_config(cfg: typing.Union[str, typing.Dict[str, typing.Any]]) -> typing.Dict[str, typing.Any]:
        """
        Loads the given config object (or reads from the given filepath)
        Applies Canine defaults, then returns the final config dictionary
        """
        if isinstance(cfg, str):
            with open(cfg) as r:
                cfg = yaml.load(r, Loader=yaml.loader.SafeLoader)
        DEFAULTS = {
            'name': 'canine',
            'adapter': {
                'type': 'Manual',
            },
            'backend': {
                'type': 'Local'
            },
            'localization': {
                'strategy': 'Batched'
            },
            'outputs': {}
        }
        for key, value in DEFAULTS.items():
            if key not in cfg:
                cfg[key] = value
            elif isinstance(value, dict):
                cfg[key] = {**value, **cfg[key]}
        return cfg

    @staticmethod
    def load_acct_from_disk(job_spec, localizer, batch_id):
        """
        Read in accounting information saved to disk, and convert to format
        equivalent to backend.sacct().
        Used for retrieving accounting information for avoided jobs.
        """

        jobs_dir = localizer.environment("local")["CANINE_JOBS"]
        acct = {}
        # fields added for cost estimation (Start/End/Elapsed/AllocTRES/Account/
        # attempts) default to placeholders when reading .sacct files written before
        # this schema existed, or when no accounting info is available at all --
        # canine.cost degrades visibly (missing_capacity_data/is_provisional) rather
        # than guessing when it sees these.
        new_field_placeholders = { "Start" : pd.NaT, "End" : pd.NaT, "Elapsed" : "-", "AllocTRES" : "-", "Account" : "-", "attempts" : [] }
        # scalar-only fields, suitable for pd.DataFrame(dict, index=[0]) construction --
        # "attempts" is list-valued and would break that constructor's row-broadcasting
        # (a length-0 list doesn't broadcast to a length-1 index), so it's assigned
        # separately wherever placeholder_fields is used to build a placeholder row.
        placeholder_fields = { "State" : np.nan, "ExitCode": "-", "CPUTimeRAW" : -1, "Submit": pd.NaT, "NodeList" : "-", "Partition" : "-","ReqCPUS" : -1, "NCPUS" : -1, "ReqMem" : "-", "n_preempted" : -1,
          **{k: v for k, v in new_field_placeholders.items() if k != "attempts"}}

        def placeholder_row():
            row = pd.DataFrame(placeholder_fields, index = [0])
            row["attempts"] = [[]]
            return row

        FULL_COLUMNS = ["State", "ExitCode", "CPUTimeRAW", "Submit","NodeList","Partition","ReqCPUS","NCPUS","ReqMem",
                        "Start", "End", "Elapsed", "AllocTRES", "Account", "n_preempted", "attempts"]
        # keyed by how many tab-separated fields are actually present on disk --
        # NOT a try/except cascade: pd.read_csv silently pads/misaligns columns
        # rather than raising when `names=` is longer than the data, so detecting
        # the format from a downstream .astype() failure (the previous approach)
        # would silently accept misaligned garbage instead of falling through to
        # the right column set.
        FORMAT_COLUMNS_BY_WIDTH = {
          16 : FULL_COLUMNS,
          10 : ["State", "ExitCode", "CPUTimeRAW", "Submit","NodeList","Partition","ReqCPUS","NCPUS","ReqMem", "n_preempted"],
          5  : ["State", "ExitCode", "CPUTimeRAW", "Submit", "n_preempted"],
        }

        with localizer.transport_context() as tr:
            for j, v in job_spec.items():
                sacct_path = os.path.join(jobs_dir, j, ".sacct")
                jid = str(batch_id) + "_" + j
                if tr.exists(sacct_path):
                    try:
                        with tr.open(sacct_path, "r") as f:
                            raw = pd.read_csv(f, header = None, sep = "\t")
                        columns = FORMAT_COLUMNS_BY_WIDTH[raw.shape[1]]
                        raw.columns = columns
                        raw = raw.astype({
                          'CPUTimeRAW': int,
                          "Submit" : "datetime64[ns]",
                          **({"ReqCPUS": int, "NCPUS": int} if "ReqCPUS" in columns else {}),
                        })
                        if "attempts" in columns:
                            raw["attempts"] = raw["attempts"].apply(json.loads)
                        for field, default in { "NodeList": "-", "Partition": "-", "ReqCPUS": -1, "NCPUS": -1, "ReqMem": "-" }.items():
                            if field not in columns:
                                raw[field] = default
                        for field, placeholder in new_field_placeholders.items():
                            if field not in columns:
                                raw[field] = [placeholder] * len(raw) if field == "attempts" else placeholder
                        acct[jid] = raw[FULL_COLUMNS]
                    # unrecognized column count, or genuinely malformed/corrupt file --
                    # treat the same as "sacct never got written" below rather than
                    # guessing at a format.
                    except Exception:
                        acct[jid] = placeholder_row()

                    # sacct info is blank (write error?)
                    if acct[jid].empty:
                        acct[jid] = placeholder_row()

                # sacct never got written
                else:
                    acct[jid] = placeholder_row()

                # if job_spec[j] is None, this indicates a noop (job was avoided)
                # override state to completed, regardless of what got loaded from disk
                if v is None:
                    acct[jid]["State"] = "COMPLETED"

        return pd.concat(acct).droplevel(1).rename_axis("JobID")

    @staticmethod
    def query_sacct_for_nodes(backend, node_names, start, end):
        """
        Query sacct for every job -- any account, any user -- that ran on any of
        the given nodes during [start, end]. Unlike wait_for_jobs_to_finish(),
        which is scoped to one canine batch's own jobs (and thus blind to other
        jobs/tenants sharing the same node), this is used to reconstruct how much
        of a node's capacity was actually occupied during a window, for cost/
        undersubscription estimation.

        node_names: iterable of node hostnames. Returns an empty DataFrame,
          without querying, if empty.
        start, end: datetime-like (anything pd.Timestamp() accepts).
        """
        node_names = list(node_names)
        if not node_names:
            return pd.DataFrame()

        def _fmt(t):
            return pd.Timestamp(t).strftime("%Y-%m-%dT%H:%M:%S")

        acct = backend.sacct(
          "D",
          allusers = True,
          nodelist = ",".join(node_names),
          starttime = _fmt(start),
          endtime = _fmt(end),
          format = "JobId%50,State,ExitCode,CPUTimeRAW,Submit,NodeList%50,Partition%50,ReqCPUS,NCPUS,ReqMem,Start,End,Elapsed,AllocTRES,Account"
        )

        if len(acct) == 0:
            return acct

        # drop SLURM's own per-job ".batch" substep accounting rows (they
        # duplicate the parent job's resource usage under a distinct JobID
        # suffix). Deliberately NOT also requiring "_" in the JobID the way
        # wait_for_jobs_to_finish() does -- that filter assumes every job is one
        # of wolF/canine's own array-job shards, which doesn't hold here since
        # this query can see other tools'/accounts' jobs sharing the same node.
        # Start/End are left as raw sacct strings (may be "Unknown" for jobs
        # still running/pending), same reasoning as wait_for_jobs_to_finish().
        #
        # The counts are nullable: a row can come back with no ReqCPUS (seen at the
        # end of a CTSP run, where the plain int cast raised "cannot convert float
        # NaN to integer" and the whole cost summary was lost). Such a row stays,
        # with <NA>, and resolve_job_resources() treats it as unknown.
        acct = acct.loc[~acct.index.str.endswith("batch")].astype({"Submit" : "datetime64[ns]"})
        return _numeric_sacct_columns(acct).copy()

    def _batch_in_queue(self, batch_id):
        """True if squeue still has any job of the batch; False if not, or if it fails."""
        try:
            return len(self.backend.squeue(jobs = batch_id)) > 0
        except Exception:
            return False

    def __init__(self, config: typing.Union[
      str,
      typing.Dict[str, typing.Any],
      pd.core.frame.DataFrame,
      pd.core.series.Series
    ]):
        """
        Initializes the Orchestrator from a given config
        """
        config = Orchestrator.fill_config(config)
        self.name = config['name']

        #
        # script
        if 'script' not in config:
            raise KeyError("Config missing required key 'script'")
        self.script = config['script']
        if isinstance(self.script, str):
            if not os.path.isfile(self.script):
                raise FileNotFoundError(self.script)
        elif not isinstance(self.script, list):
            raise TypeError("script must be a path to a bash script or a list of bash commands")

        #
        # inputs/resources
        inputs_to_void = { k for k, v in config["inputs"].items() if v is None }
        for k in inputs_to_void:
            canine_logging.warning('Input "{}" was specified as None, ignoring.'.format(k)) 
        config["inputs"] = { k : config["inputs"][k] for k in config["inputs"].keys() - inputs_to_void }
        try:
            self.raw_inputs = stringify(config['inputs']) if 'inputs' in config else {}
        except TypeError:
            raise StringifyTypeError("Unsupported input type! Inputs can only consist of lists, dicts, and Pandas series/dataframes/indices")
        self.resources = stringify(config['resources']) if 'resources' in config else {}

        # retries
        if "retry" in config:
            if type(config["retry"]) != int:
                raise TypeError("Retry count must be an int")
            if config["retry"] < 0:
                raise ValueError("Retry count must be >= 0")
        self.retry_limit = stringify(config['retry']) if 'retry' in config else 0

        # out-of-memory requeues (see requeue_out_of_memory)
        if "oom_requeue" in config:
            if type(config["oom_requeue"]) != int:
                raise TypeError("oom_requeue must be an int")
            if config["oom_requeue"] < 0:
                raise ValueError("oom_requeue must be >= 0")
        self.oom_requeue = config.get("oom_requeue", 0)

        # avoidance
        if "avoid" in config:
            if type(config["avoid"]) != bool:
                raise TypeError("job avoid flag must be a bool!")
        self.force_avoid = not config["avoid"] if "avoid" in config else False

        #
        # adapter
        adapter = config['adapter']
        if adapter['type'] not in ADAPTERS:
            raise ValueError("Unknown adapter type '{type}'".format(**adapter))
        self._adapter_type=adapter['type']
        self.adapter = ADAPTERS[adapter['type']](**{arg:val for arg,val in adapter.items() if arg != 'type'})
        self.job_spec = self.adapter.parse_inputs(self.raw_inputs)

        # if no inputs were provided, assume this is a standalone task
        if not self.job_spec:
            canine_logging.warning("No inputs provided; assuming this is a standalone task")
            self.job_spec = { "0" : { "null" : "null" } }
            self.force_avoid = True # standalone tasks cannot job avoid, since they have no inputs

        #
        # backend
        backend = config['backend']
        if backend['type'] not in BACKENDS:
            raise ValueError("Unknown backend type '{type}'".format(**backend))
        self._backend_type = backend['type']
        self._slurmconf_path = backend['slurm_conf_path'] if 'slurm_conf_path' in backend else None
        self.backend = BACKENDS[self._backend_type](**backend)

        #
        # localizer
        self.localizer_args = config['localization'] if 'localization' in config else {}
        if self.localizer_args['strategy'] not in LOCALIZERS:
            raise ValueError("Unknown localization strategy '{}'".format(self.localizer_args))
        self._localizer_type = LOCALIZERS[self.localizer_args['strategy']]
        self.localizer_overrides = {}
        if 'overrides' in self.localizer_args:
            self.localizer_overrides = {**self.localizer_args['overrides']}

        #
        # outputs
        self.output_map = {}
        if "outputs" in config:
            # process optional output postprocessing functions
            for k, v in config["outputs"].items():
                if type(v) == tuple and callable(v[1]):
                    self.output_map[k] = v[1]
                    config["outputs"][k] = v[0]

            self.raw_outputs = stringify(config['outputs'])
        else:
            self.raw_outputs = {}
        self.localizer_args = copies_mapped_outputs(self.localizer_args, self.output_map)

        if len(self.raw_outputs) == 0:
            warnings.warn("No outputs declared", stacklevel=2)
        if 'stdout' not in self.raw_outputs:
            self.raw_outputs['stdout'] = '$CANINE_JOB_ROOT/stdout'
        if 'stderr' not in self.raw_outputs:
            self.raw_outputs['stderr'] = '$CANINE_JOB_ROOT/stderr'

        # placeholder for dataframe containing previous results that were
        # job avoided
        self.df_avoided = None

    def run_pipeline(self, output_dir: str = 'canine_output', dry_run: bool = False) -> pd.DataFrame:
        """
        Runs the configured pipeline
        Returns a pandas DataFrame containing job inputs, outputs, and runtime information
        """
        if isinstance(self.backend, LocalSlurmBackend) and os.path.exists(output_dir):
            raise FileExistsError("Output directory {} already exists".format(output_dir))

        if len(self.job_spec) == 0:
            raise ValueError("You didn't specify any jobs!")
        elif len(self.job_spec) > 4000000:
            raise ValueError("Cannot exceed 4000000 jobs in one pipeline")

        canine_logging.print("Preparing pipeline of", len(self.job_spec), "jobs")
        canine_logging.info1("Connecting to backend...")
        if isinstance(self.backend, RemoteSlurmBackend):
            self.backend.load_config_args()
        start_time = time.monotonic()
        with self.backend:
            canine_logging.info1("Initializing pipeline workspace")
            with self._localizer_type(self.backend, **self.localizer_args) as localizer:
                #
                # localize inputs
                n_avoided, original_job_spec = self.job_avoid(localizer = localizer, overwrite = self.force_avoid)
                entrypoint_path = self.localize_inputs_and_script(localizer)

                if dry_run:
                    localizer.clean_on_exit = False
                    return self.job_spec

                canine_logging.info1("Waiting for cluster to finish startup...")
                self.backend.wait_for_cluster_ready()

                # perform hard reset of cluster; some backends do this own their
                # own, in which case we skip.  we also can't do this if path to slurm.conf
                # is unknown.
                if self.backend.hard_reset_on_orch_init and self._slurmconf_path:
                    active_jobs = self.backend.squeue('all')
                    if len(active_jobs):
                        canine_logging.warning("There are active jobs. Skipping slurmctld restart")
                    else:
                        try:
                            canine_logging.info1("Stopping slurmctld")
                            rc, stdout, stderr = self.backend.invoke(
                                'sudo pkill slurmctld',
                                True
                            )
                            check_call('sudo pkill slurmctld', rc, stdout, stderr)
                            canine_logging.print("Loading configurations", self._slurmconf_path)
                            rc, stdout, stderr = self.backend.invoke(
                                'sudo slurmctld -c -f {}'.format(self._slurmconf_path),
                                True
                            )
                            check_call('sudo slurmctld -c -f {}'.format(self._slurmconf_path), rc, stdout, stderr)
                            canine_logging.info1("Restarting slurmctl")
                            rc, stdout, stderr = self.backend.invoke(
                                'sudo slurmctld reconfigure',
                                True
                            )
                            check_call('sudo slurmctld reconfigure', rc, stdout, stderr)
                        except CalledProcessError:
                            traceback.print_exc()
                            canine_logging.error("Slurmctld restart failed")

                #
                # submit job
                canine_logging.info1("Submitting batch job")
                batch_id = self.submit_batch_job(entrypoint_path, localizer.environment('remote'),
                                                 extra_sbatch_args = self.disk_gres_args(localizer))
                if batch_id != -2:
                    canine_logging.print("Batch id:", batch_id)

                #
                # wait for jobs to finish
                completed_jobs = []
                cpu_time = {}
                uptime = {}
                prev_acct = None
                try:
                    if batch_id != -2: # check if all shards were avoided
                        completed_jobs, uptime, acct = self.wait_for_jobs_to_finish(batch_id)
                except:
                    canine_logging.error("Encountered unhandled exception. Cancelling batch job")
                    self.backend.scancel(batch_id)
                    localizer.clean_on_exit = False
                    raise
                finally:
                    # if some jobs were avoided, read the Slurm accounting info from disk
                    if n_avoided != 0:
                        acct = Orchestrator.load_acct_from_disk(self.job_spec, localizer, batch_id)

                    # Check if fully job-avoided so we still delocalize
                    if batch_id == -2 or len(completed_jobs):
                        canine_logging.info1("Delocalizing outputs")
                        outputs = localizer.delocalize(self.raw_outputs, output_dir)

                canine_logging.info1("Parsing output data")
                self.adapter.parse_outputs(outputs)

                df = self.make_output_DF(batch_id, original_job_spec, outputs, acct, localizer)

        try:
            runtime = time.monotonic() - start_time
            canine_logging.print("Estimated total cluster cost:", self.backend.estimate_cost(
                runtime/3600,
                node_uptime=sum(uptime.values())/120
            )[0])
            job_cost = self.backend.estimate_cost(job_cpu_time=(df[('job', 'cpu_seconds')]/3600).to_dict())[1]
            df['est_cost'] = [job_cost[job_id] for job_id in df.index] if job_cost is not None else [0] * len(df)
        except:
            traceback.print_exc()
        return df

    def localize_inputs_and_script(self, localizer) -> str:
        canine_logging.info1("Localizing inputs...")
        abs_staging_dir = localizer.localize(
            self.job_spec,
            self.raw_outputs,
            self.localizer_overrides
        )
        canine_logging.print("Task staged in", abs_staging_dir)
        env = localizer.environment('remote')
        root_dir = env['CANINE_ROOT']
        entrypoint_path = os.path.join(root_dir, 'entrypoint.sh')
        if isinstance(self.script, str):
            pipeline_path = os.path.join(root_dir, os.path.basename(self.script))
        else:
            pipeline_path = self.backend.pack_batch_script(
                *self.script,
                script_path=os.path.join(root_dir, 'script.sh')
            )
        with self.backend.transport() as transport:
            if isinstance(self.script, str):
                transport.send(self.script, pipeline_path)
                transport.chmod(pipeline_path, 0o775)
            with transport.open(entrypoint_path, 'w') as w:
                w.write(ENTRYPOINT.format(
                    backend=self._backend_type,
                    adapter=self._adapter_type,
                    pipeline_script=pipeline_path,
                    retry_limit=self.retry_limit,
                    **env
                ))
            transport.chmod(entrypoint_path, 0o775)
            transport.chmod(pipeline_path, 0o775)

        return entrypoint_path

    OOM_REQUEUE_FACTOR = 1.5

    def requeue_out_of_memory(self, jid, req_mem, partition = None, cpus = None):
        """
        Requeues a job that ran out of memory, at once, with OOM_REQUEUE_FACTOR
        times the memory it had (req_mem, as sacct gives it): held, its memory
        raised, released. Otherwise it would wait for every other job of the
        batch before the caller (wolF) could retry it with more: a hard-clip
        shard out of memory an hour in waited 6 h for the slowest shard
        (2026-11-12). The job resumes as after a preemption, from whatever it
        kept on its scratch disk. Slurm lets a user do this to their own job
        (checked on the cluster, 2026-11-13). Returns the memory in MB it runs
        again with (its own, if it couldn't be raised), or None if it couldn't
        be requeued, leaving the job as it was.

        Slurm refuses a new job no node of its partition can run, but not a
        held job raised past them: released, it stays pending
        (BadConstraints) for good. So the raised memory is first tried as a
        new job would be (sbatch --test-only, with the job's partition and
        CPUs); if no node could run it, the job moves to the partition of every
        node type of its kind (general_partition), if one there could. Otherwise
        it isn't requeued, and the caller's retry is refused at submission as
        before.
        """
        m = re.match(r"^(\d+(?:\.\d+)?)([KMGT]?)", str(req_mem))
        if m is None:
            canine_logging.warning("Job {} ran out of memory, but its memory ({}) couldn't be read; not requeued".format(jid, req_mem))
            return None
        mb = float(m[1]) * {"K" : 1 / 1024, "" : 1, "M" : 1, "G" : 1024, "T" : 1024 ** 2}[m[2]]
        new_mb = int(ceil(mb * self.OOM_REQUEUE_FACTOR))
        def fits(p):
            rc, _, _ = self.backend.invoke("sbatch --test-only{}{} --mem={}M --wrap true".format(
              " -p {}".format(p) if isinstance(p, str) and p else "",
              " -c {}".format(int(cpus)) if cpus is not None and not pd.isna(cpus) else "",
              new_mb))
            return rc == 0
        # a job too big for its partition's node type moves to the partition
        # of every type of its kind
        new_partition = None
        if not fits(partition):
            new_partition = general_partition(partition)
            if new_partition is None or not fits(new_partition):
                canine_logging.warning("Job {} ran out of memory, but no node of its partition has {} MB; not requeued".format(jid, new_mb))
                return None
        rc, _, _ = self.backend.invoke("scontrol requeuehold {}".format(jid))
        if rc != 0:
            canine_logging.warning("Job {} ran out of memory, but couldn't be requeued".format(jid))
            return None
        rc, _, _ = self.backend.invoke("scontrol update JobId={} MinMemoryNode={}{}".format(
          jid, new_mb, " Partition={}".format(new_partition) if new_partition else ""))
        if rc == 0 and new_partition:
            canine_logging.warning("Job {} needs more memory than its partition {} has; moved to {}".format(jid, partition, new_partition))
        self.backend.invoke("scontrol release {}".format(jid))
        if rc != 0:
            canine_logging.warning("Job {} ran out of memory; requeued, but its memory couldn't be raised".format(jid))
            return int(ceil(mb))
        return new_mb

    def wait_for_jobs_to_finish(self, batch_id, localizer = None, track_uptime = False):
        def grouper(g):
            g = g.sort_values("Start", key = _attempt_sort_key)
            final = g.iloc[-1].copy()
            final.at["CPUTimeRAW"] = g["CPUTimeRAW"].sum()
            final.at["Submit"] = g.loc[:, "Submit"].iloc[0]
            final["n_preempted"] = len(g) - 1
            # per-attempt breakdown: the fields above collapse every preemption/
            # requeue attempt into a single row (last attempt's NodeList, summed
            # CPUTimeRAW), which loses which specific node(s)/time window(s) this
            # job actually occupied -- needed to prorate cost per node, not just
            # know total CPU-seconds consumed. Each attempt's State and ExitCode
            # say why it ended: n_preempted counts every requeue, whatever its
            # cause (preemption, running out of memory, a retried failure).
            final["attempts"] = g[["NodeList", "Start", "End", "AllocTRES", "CPUTimeRAW", "NCPUS", "ReqMem", "State", "ExitCode"]].to_dict("records")

            return final

        acct = None
        completed_jobs = []
        uptime = {}
        # jobs requeued out of memory: how many times, and when the attempt
        # each requeue answered ended, since sacct shows that attempt as the
        # job's last for a while after the requeue
        oom_requeues = {}
        oom_requeued_end = {}

        waiting_jobs = {
            '{}_{}'.format(batch_id, k)
            for k, v in self.job_spec.items() if v is not None
            # exclude noop'd jobs from waiting set
        }

        save_acct = False
        if isinstance(localizer, AbstractLocalizer):
            save_acct = True
            jobs_dir = localizer.environment("local")["CANINE_JOBS"]

        while len(waiting_jobs):
            backoff_factor = 1
            while True:
                time.sleep(30*backoff_factor)
                # A failed sacct is no answer, like an empty one, so it takes the same
                # backoff. It used to propagate at once: on a CTSP controller sacct
                # briefly could not reach slurmdbd ("Resource temporarily
                # unavailable"), wolF fell back to reading the jobs' state from disk,
                # declared two running downloads "catastrophically lost", and retried
                # the task while they were still running.
                try:
                    acct = _numeric_sacct_columns(self.backend.sacct(
                      "D",
                      job = batch_id,
                      format = "JobId%50,State,ExitCode,CPUTimeRAW,PlannedCPURAW,Submit,NodeList%50,Partition%50,ReqCPUS,NCPUS,ReqMem,Start,End,Elapsed,AllocTRES,Account"
                      ).astype({"Submit" : "datetime64[ns]"}))
                except CalledProcessError as e:
                    canine_logging.warning("sacct failed ({}); retrying".format(
                      " ".join(str(e.stderr or "").split())[:300]))
                    acct = pd.DataFrame()
                # Start/End/Elapsed are deliberately NOT cast to datetime here: sacct
                # reports "Unknown" for jobs that haven't started/finished yet, and this
                # query includes still-in-progress jobs from the same batch on every
                # poll. Left as raw sacct strings; parsed downstream (in canine.cost)
                # once a job has actually reached a terminal state.
                # sometimes sacct can lag when the cluster is under load and return nothing; retry with exponential backoff
                if len(acct) > 0:
                    break
                elif backoff_factor >= 31:
                    # Out of patience with the accounting database, but the scheduler
                    # answers separately: while it still has jobs of this batch, they
                    # are not lost, so keep waiting rather than give up on them.
                    if self._batch_in_queue(batch_id):
                        canine_logging.warning("Still no job accounting information for batch {}, but its jobs are in the queue; still waiting".format(batch_id))
                        backoff_factor = 1
                        continue
                    raise Exception("Timeout exceeded waiting to query job accounting information; cluster is likely under extreme load!")
                else:
                    backoff_factor *= 1.1
            acct = acct.loc[~(acct.index.str.endswith("batch") | ~acct.index.str.contains("_"))].copy()
            acct.loc[acct["PlannedCPURAW"].isna(), "PlannedCPURAW"] = 0
            acct.loc[:, "CPUTimeRAW"] = acct.loc[:, "CPUTimeRAW"].fillna(0) + acct.loc[:, "PlannedCPURAW"].astype(int)
            acct = acct.drop(columns = ["PlannedCPURAW"])
            acct = acct.groupby(acct.index).apply(grouper)

            for jid in [*waiting_jobs]:
                if jid in acct.index:
                    job = jid.split('_')[1]

                    # out of memory: requeued at once with more, oom_requeue times
                    if str(acct['State'][jid]).startswith("OUT_OF_ME") and self.job_spec[job] is not None:
                        if oom_requeued_end.get(jid) == acct['End'][jid]:
                            continue # already requeued; sacct hasn't caught up
                        if oom_requeues.get(jid, 0) < getattr(self, "oom_requeue", 0):
                            mb = self.requeue_out_of_memory(jid, acct['ReqMem'][jid], acct['Partition'][jid], acct['ReqCPUS'][jid])
                            if mb is not None:
                                oom_requeues[jid] = oom_requeues.get(jid, 0) + 1
                                oom_requeued_end[jid] = acct['End'][jid]
                                canine_logging.warning("Job {} ran out of memory; requeued with {} MB ({}/{})".format(
                                  jid, mb, oom_requeues[jid], self.oom_requeue))
                                continue

                    # job has completed
                    if acct['State'][jid] not in {'RUNNING', 'PENDING', 'NODE_FAIL', 'REQUEUED'} or self.job_spec[job] is None:
#                        print("Job",job, "completed with status", acct['State'][jid], acct['ExitCode'][jid].split(':')[0])
                        completed_jobs.append((job, jid))
                        waiting_jobs.remove(jid)

                    # TODO: run this on each worker node
                    # save sacct info for each shard if it's not a noop (None)
                    if save_acct and self.job_spec[job] is not None:
                        with localizer.transport_context() as transport:
                            with transport.open(os.path.join(jobs_dir, job, ".sacct"), 'w') as w:
                                # "attempts" holds a list of per-attempt dicts, which
                                # to_csv would otherwise stringify via repr(); JSON-encode
                                # it explicitly so load_acct_from_disk() can parse it back
                                # unambiguously.
                                row = acct.loc[[jid]].copy()
                                row["attempts"] = row["attempts"].apply(json.dumps)
                                row.to_csv(w, sep = "\t", header = False, index = False)

            # track node uptime
            # this is an expensive operation, so only track if requested
            if track_uptime:
                try:
                    for node in {node for node in self.backend.squeue(jobs=batch_id)['NODELIST(REASON)'] if not node.startswith('(')}:
                        if node in uptime:
                            uptime[node] += 1
                        else:
                            uptime[node] = 1
                # squeue can fail here if the job completed by the time we call it,
                # so we catch any errors.
                # TODO: make something less heavy-handed; this may hide true failures
                except CalledProcessError:
                    pass

        return completed_jobs, uptime, acct

    def make_output_DF(self, batch_id, job_spec, outputs, acct, localizer = None) -> pd.DataFrame:
        df = pd.DataFrame()

        try:
            # we cannot assume that all outputs were properly delocalized, i.e.
            # self.job_spec.keys() == outputs.keys()
            #
            # this could happen if a preemptible job runs out of preemption
            # attempts, so delocalization.py never gets a chance to run

            # sanity check: outputs cannot contain more keys than inputs
            if outputs.keys() - job_spec.keys():
                raise ValueError("{} job outputs discovered, but only {} job(s) specified!".format(
                  len(outputs), len(job_spec)
                ))

            # for jobs that failed to delocalize any outputs, pad the outputs
            # dict with blanks
            missing_outputs = job_spec.keys() - outputs.keys()
            if missing_outputs:
                # A job stopped by the entrypoint for exceeding CANINE_PREEMPT_LIMIT
                # (exit 123) never reaches delocalization either, but it isn't lost:
                # say so, rather than leave the real cause to the next log line.
                array_ids = { job_id : i for i, job_id in enumerate(job_spec) }
                def exit_code(job_id):
                    try:
                        return str(acct['ExitCode'][str(batch_id) + '_' + str(array_ids[job_id])]).split(":")[0]
                    except Exception:
                        return ""
                over_limit = sorted(j for j in missing_outputs if exit_code(j) == "123")
                lost = len(missing_outputs) - len(over_limit)
                if over_limit:
                    canine_logging.error("{}/{} job(s) stopped after reaching the preemption limit (exit 123), before producing outputs: {}".format(
                      len(over_limit), len(job_spec), ", ".join(over_limit)
                    ))
                if lost:
                    canine_logging.error("{}/{} job(s) were catastrophically lost (no stdout/stderr available)".format(
                      lost, len(job_spec)
                    ))
                outputs = { **outputs, **{ k : {} for k in missing_outputs } }

            batch_id = str(batch_id) # in case it's set to special value -2

            # make the output dataframe
            df = pd.DataFrame.from_dict(
                data={
                    job_id: {
                        ('job', 'slurm_state'): acct['State'][batch_id+'_'+str(array_id)],
                        ('job', 'exit_code'): acct['ExitCode'][batch_id+'_'+str(array_id)],
                        ('job', 'cpu_seconds'): acct['CPUTimeRAW'][batch_id+'_'+str(array_id)],
                        ('job', 'submit_time'): acct['Submit'][batch_id+'_'+str(array_id)],
                        ('job', 'n_preempted'): acct['n_preempted'][batch_id+'_'+str(array_id)],
                        **{ ('inputs', key) : str(val) for key, val in job_spec[job_id].items() },
                        **{
                            ('outputs', key) : val[0] if isinstance(val, list) and len(val) == 1 else val
                            for key, val in outputs[job_id].items()
                        }
                    }
                    for array_id, job_id in enumerate(job_spec)
                },
                orient = "index"
            ).rename_axis(index = "_job_id").astype({('job', 'cpu_seconds'): int, ('job', 'n_preempted'): int})

            #
            # apply functions to output columns (if any)
            if len(self.output_map) > 0:
                # columns that receive no (i.e., identity) transformation
                identity_map = { x : lambda y : y for x in set(df.columns.get_loc_level("outputs")[1]) - self.output_map.keys() }

                # we get back all columns from the dataframe by combining columns
                # that don't receive any transformation with transformed columns.
                # transform() (not agg()) since every function here is elementwise,
                # not a reduction -- pandas 2.x deprecated relying on agg() to fall
                # back to transform()-like behavior for this case.
                df["outputs"] = df["outputs"].transform({ **self.output_map, **identity_map })
        except:
            canine_logging.error("There were some errors generating output dataframe; see stack trace for details.")
            canine_logging.error(traceback.format_exc())

        # save DF to disk
        if isinstance(localizer, AbstractLocalizer):
            with localizer.transport_context() as transport:
                dest = localizer.reserve_path("results.k9df.hdf5").remotepath
                if not transport.isdir(os.path.dirname(dest)):
                    transport.makedirs(os.path.dirname(dest))
                with transport.open(dest, 'wb') as w:
                    pandas_write_hdf5_buffered(df, buf = w, key = "results")
        return df

    def cluster_counts_disks(self) -> bool:
        """Whether the cluster defines DISK_GRES (asked once per Orchestrator)."""
        if not hasattr(self, "_cluster_counts_disks"):
            try:
                rc, stdout, stderr = self.backend.invoke("scontrol show config")
                config = stdout.read().decode() if rc == 0 else ""
            except Exception:
                config = ""
            types = [l.split("=", 1)[1] for l in config.splitlines() if l.split("=", 1)[0].strip() == "GresTypes"]
            self._cluster_counts_disks = bool(types) and DISK_GRES in [t.strip() for t in types[0].split(",")]
        return self._cluster_counts_disks

    def disk_gres_args(self, localizer, job_spec = None) -> typing.Dict[str, str]:
        """
        extra_sbatch_args requesting the persistent disks the batch's jobs
        attach, if the cluster counts them (see DISK_GRES). One request covers
        the job array, so it's the most any job being run attaches.
        """
        if job_spec is None:
            job_spec = self.job_spec
        attached = getattr(localizer, "attached_disks", {})
        most = max([attached.get(k, 0) for k, v in job_spec.items() if v is not None] or [0])
        if most == 0 or not self.cluster_counts_disks():
            return {}
        return { "gres" : _with_gres(self.resources.get("gres"), DISK_GRES, most) }

    def submit_batch_job(self, entrypoint_path, compute_env, extra_sbatch_args = {}, job_spec = None) -> int:
        if job_spec is None:
            job_spec = self.job_spec

        # all shards in this job were avoided
        if all([x is None for x in job_spec.values()]):
            return -2

        # remove noop'd jobs from array spec
        op_idx = sorted(int(k) for k, v in job_spec.items() if v is not None)
        array_str = _job_indices_to_array_str(op_idx)

        # parse out flags vs. params in extra_sbatch_args
        flags = [k for k, v in extra_sbatch_args.items() if v is None]
        params = { k : v for k, v in extra_sbatch_args.items() if v is not None }

        # submit to sbatch
        batch_id = self.backend.sbatch(
            entrypoint_path,
            *stringify(flags),
            **{
                'requeue': True,
                'job_name': self.name,
                'array': array_str,
                'output': "{}/%a/stdout".format(compute_env['CANINE_JOBS']),
                'error': "{}/%a/stderr".format(compute_env['CANINE_JOBS']),
                **self.resources,
                **stringify(params)
            }
        )

        n_jobs = np.array([v is not None for v in job_spec.values()])
        n_submitted = n_jobs.sum()
        n_avoided = (~n_jobs).sum()
        canine_logging.print("{n_submitted} job{plural} submitted{avoid_string}.".format(
          n_submitted = n_submitted,
          plural = "s" if n_submitted > 1 else "",
          avoid_string = f" ({n_avoided} avoided)" if n_avoided > 0 else ""
        ))

        return batch_id

    def resolve_localizations_on_controller(self, localizer: AbstractLocalizer) -> int:
        """
        Drop from the batch every job whose bucket localization the localizer could
        settle on the controller (AbstractLocalizer.resolve_on_controller), marking it
        None the way job avoidance does, so it is never submitted. Returns how many.

        Call after localize_inputs_and_script, and only for a task whose job does
        nothing but localize (wolF's LocalizeToBucket): a dropped job's script never
        runs.
        """
        settled = 0
        for jobId, spec in self.job_spec.items():
            if spec is not None and localizer.resolve_on_controller(jobId):
                self.job_spec[jobId] = None
                settled += 1
        if settled:
            canine_logging.info1("{} of {} localization job(s) needed no worker node".format(
                                 settled, len(self.job_spec)))
        return settled

    def job_avoid(self, localizer: AbstractLocalizer, overwrite: bool = False, warn_overwrite: bool = True) -> int: #TODO: add params for type of avoidance (force, only if failed, etc.)
        """
        Detects jobs which have previously been run in this staging directory.
        Succeeded jobs are skipped. Failed jobs are reset and rerun
        warn_overwrite: warn when overwrite clears previous jobs. A caller that
          avoids jobs its own way (wolF's LocalizeToBucket checks its bucket)
          passes False, since its jobs may not rerun.
        """
        old_job_spec = copy.deepcopy(self.job_spec)
        n_avoided = 0

        with localizer.transport_context() as transport:
            # remove all output if specified
            if overwrite:
                (canine_logging.warning if warn_overwrite else canine_logging.info1)(
                  "Job avoidance disabled for this task; clearing its previous jobs and rerunning them."
                  if warn_overwrite else
                  "Clearing staging directory {}; its previous jobs are not reused.".format(localizer.staging_dir)
                )
                if transport.isdir(localizer.staging_dir):
                    transport.rmtree(localizer.staging_dir)
                    transport.makedirs(localizer.staging_dir)
                return n_avoided, old_job_spec

            # check for preexisting jobs' outputs
            # NOTE: this directory will not exist if the task used a scratch disk,
            #       which implicitly disables job avoidance for scratch disks.
            #       Scratch disk tasks will avoid via a different method by having the 
            #       localizer exit early.
            if transport.exists(localizer.staging_dir):
                try:
                    js_df = pd.DataFrame.from_dict(self.job_spec, orient = "index").rename_axis(index = "_job_id") 
                    js_df["failed"] = False
                    js_df["output_ok"] = False
                    jobs_dir = localizer.environment("local")["CANINE_JOBS"]
                    output_dir = localizer.environment("local")["CANINE_OUTPUT"]

                    # if everything succeeded, with matching outputs, we're done
                    # TODO

                    # A scratch-disk job's workspace is on its disk, so jobs/<id>/workspace
                    # never exists on NFS, and such a job used to be avoidable only while
                    # its disk survived -- which the lab's cost-monitoring app deletes about
                    # a day after last use, so a later rerun redid the work. If every
                    # output it declares is copied back to NFS (files_to_copy_to_outputs),
                    # those copies are a complete record of it: avoid it on them instead.
                    # Likewise if its outputs are moved to a bucket (move_to_bucket),
                    # which deletes its disk: avoid it while they're still there.
                    moves_outputs = bool(getattr(localizer, "use_scratch_disk", False)) and \
                      bool(getattr(localizer, "move_to_bucket", False))
                    scratch_outputs_on_nfs = bool(getattr(localizer, "use_scratch_disk", False)) and (moves_outputs or \
                      set(self.raw_outputs) - {"stdout", "stderr"} <= set(getattr(localizer, "files_to_copy_to_outputs", None) or ()))

                    # check for failed shards
                    for i in js_df.index:
                        # if workspace directory is missing, consider shard failed
                        # this is to disable job avoidance for jobs that write to scratch
                        # directories, which do not generate a workspace directory.
                        if not scratch_outputs_on_nfs and not transport.isdir(os.path.join(jobs_dir, i, "workspace")):
                            js_df.at[i, "failed"] = True

                        # otherwise, make sure all three exit code are OK
                        else:
                            for e in [".job_exit_code", ".localizer_exit_code", ".teardown_exit_code"]:
                                exit_code = os.path.join(jobs_dir, i, e)
                                if transport.isfile(exit_code):
                                    with transport.open(exit_code, "r") as ec:
                                        js_df.at[i, "failed"] = (ec.read() != "0") | js_df.at[i, "failed"]
                                else:
                                    js_df.at[i, "failed"] = True
                                    break

                    # check for matching outputs
                    # name and pattern must both match
                    for i in js_df.loc[~js_df["failed"]].index:
                        o_df = pd.read_csv(
                          os.path.join(output_dir, i, ".canine_job_manifest"),
                          header = None,
                          names = ["shard", "output", "pattern", "path"],
                          sep = "\t"
                        )

                        # the manifest records patterns as the job saw them, with
                        # $CANINE_JOB_ROOT (stdout/stderr's default) expanded
                        job_root = os.path.join(localizer.environment("remote")["CANINE_JOBS"], i)
                        declared = {
                          k : v.replace("${CANINE_JOB_ROOT}", job_root).replace("$CANINE_JOB_ROOT", job_root)
                          for k, v in self.raw_outputs.items()
                        }
                        if o_df.set_index("output").loc[:, "pattern"].to_dict() == declared:
                            js_df.at[i, "output_ok"] = True

                        # ...and for a scratch-disk job, only if its copies are really there.
                        # Its delocalizer cannot be rerun without the disk, so one with
                        # anything missing is rerun in full rather than re-delocalized.
                        if scratch_outputs_on_nfs:
                            copied = set(getattr(localizer, "files_to_copy_to_outputs", None) or ())
                            copies = o_df.loc[o_df["output"].isin(copied), "path"]
                            # a moved output's symlink points into a bucket mount, which
                            # isn't on the controller: its object is checked instead. One
                            # that wasn't moved (a copy failed) is on the disk, which was
                            # kept; then there's no marker, and the job reruns, resuming
                            # from its disk.
                            moved = moves_outputs and \
                              (~o_df["output"].isin(copied | {"stdout", "stderr"}) & (o_df["path"] != "//not_found")).any()
                            if not (js_df.at[i, "output_ok"] and all(
                              transport.exists(os.path.join(output_dir, p)) for p in copies) and
                              (not moved or localizer.moved_outputs_present(os.path.join(output_dir, i, MOVED_MARKER), transport))):
                                js_df.at[i, "output_ok"] = False
                                js_df.at[i, "failed"] = True

                    # shards that both succeeded and have matching outputs can be noop'd
                    # in the job spec
                    js_df["noop"] = ~js_df["failed"] & js_df["output_ok"]

                    # shards that succeeded but don't have matching outputs must have their
                    # delocalizer rerun
                    js_df["re_deloc"] = ~js_df["failed"] & ~js_df["output_ok"]

                    # either way, these jobs will be noop'd; deloc. only jobs will be
                    # submitted separately
                    for i in js_df.index[js_df["noop"] | js_df["re_deloc"]]:
                        self.job_spec[i] = None

                    # shards that failed must have their output directories purged
                    for k in js_df.index[js_df["failed"]]:
                        transport.rmtree(
                            localizer.reserve_path('jobs', k).remotepath
                        )

                    # if we are re-running any jobs, we also have to remove the common
                    # inputs directory, so that the localizer can regenerate it
                    # I don't think we need this anymore, since the localizer checks for noops
            #		if (~js_df["noop"]).any():
            #			transport.rmtree(
            #				localizer.reserve_path('common').remotepath
            #			)

                    n_avoided += (js_df["noop"] | js_df["re_deloc"]).sum()
                except (ValueError, OSError) as e:
                    canine_logging.debug("Cannot recover preexisting task outputs: " + str(e))
                    canine_logging.debug("Overwriting output and aborting job avoidance.")
                    self.job_spec = old_job_spec
                    transport.rmtree(localizer.staging_dir)
                    transport.makedirs(localizer.staging_dir)
                    return 0, old_job_spec

        return n_avoided, old_job_spec
