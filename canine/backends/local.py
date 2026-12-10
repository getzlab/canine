import typing
import glob
import os
import io
import sys
import subprocess
import shutil
import threading
from .base import AbstractSlurmBackend, AbstractTransport
from ..utils import ArgumentHelper, check_call, isatty
import pandas as pd

class _OutputCollector(object):
    """
    Collects everything written to a pipe on a background thread (optionally echoing
    it to our stdout), for a subprocess's stdout or stderr.

    Replaces agutil.StdOutAdapter, which reads 64 bytes at a time and appends each
    read with `bytes += chunk`: every append copies the whole buffer, so reading N
    bytes costs O(N^2 / 64). That's invisible for small outputs, but a large sacct
    query (e.g. the end-of-run cost summary's sacct over every node of a ~140k-job
    run, tens of MB) took hours. This reads up to 1 MiB at a time and joins once.
    """
    CHUNK = 1 << 20

    def __init__(self, display: bool = False):
        self.display = display
        self.readFD, self.writeFD = os.pipe()
        self._chunks = []
        self._thread = threading.Thread(target = self._worker, daemon = True)
        self._thread.start()

    def _worker(self):
        while True:
            chunk = os.read(self.readFD, self.CHUNK)
            if not chunk:
                break
            if self.display:
                os.write(sys.stdout.fileno(), chunk)
            self._chunks.append(chunk)

    def kill(self):
        """
        Call once the subprocess has exited: closes our copy of the write end so the
        reader sees EOF, waits for it to drain the pipe, and closes the read end.
        """
        try:
            os.close(self.writeFD)
        except OSError:
            pass
        self._thread.join()
        try:
            os.close(self.readFD)
        except OSError:
            pass

    @property
    def buffer(self) -> bytes:
        return b"".join(self._chunks)

class LocalTransport(AbstractTransport):
    """
    Dummy file transport for working with the local filesystem
    """
    def __enter__(self):
        """
        Allows the Transport to function as a context manager
        No action is taken
        """
        return self

    def __exit__(self, *args):
        """
        Allows the Transport to function as a context manager
        No action is taken
        """
        pass

    def open(self, filename: str, mode: str = 'r', bufsize: int = -1) -> typing.IO:
        """
        Returns a File-Like object open on the slurm cluster
        """
        return open(filename, mode, buffering=bufsize)

    def listdir(self, path: str) -> typing.List[str]:
        """
        Lists the contents of the requested path
        """
        return os.listdir(path)

    def mkdir(self, path: str):
        """
        Creates the requested directory
        """
        return os.mkdir(path)

    def stat(self, path: str, follow_symlinks: bool = True) -> typing.Any:
        """
        Returns stat information
        """
        return os.stat(path, follow_symlinks=follow_symlinks)

    def glob(self, path: str) -> typing.List[str]:
        return glob.glob(path)

    def chmod(self, path: str, mode: int):
        """
        Change file permissions
        """
        os.chmod(path, mode)

    def normpath(self, path: str) -> str:
        """
        Returns a normalized path relative to the transport
        """
        return os.path.abspath(os.path.normpath(path))

    def remove(self, path: str):
        """
        Removes the file at the given path
        """
        os.remove(path)

    def rmdir(self, path: str):
        """
        Removes the directory at the given path
        """
        os.rmdir(path)

    def mklink(self, src: str, dest: str):
        """
        Creates a symlink from dest->src
        """
        os.symlink(src, dest)

    def copy(self, src: str, dest: str):
        """
        Copies from src to dest. Can handle both files and directories.
        """
        if os.path.isdir(src):
            shutil.copytree(src, dest, symlinks = True)
        else:
            shutil.copy(src, dest, follow_symlinks = False)

    def rename(self, src: str, dest: str):
        """
        Move the file or folder 'src' to 'dest'
        Will overwrite dest if it exists
        """
        os.rename(src, dest)

    def walk(self, path: str) -> typing.Generator[typing.Tuple[str, typing.List[str], typing.List[str]], None, None]:
        """
        Walk through a directory tree
        Each iteration yields a 3-tuple:
        (dirpath, dirnames, filenames) ->
        * dirpath: The current filepath relative to the starting path
        * dirnames: The base names of all subdirectories in the current directory
        * filenames: The base names of all files in the current directory
        """
        yield from os.walk(path)

    def _rmtree(self, path: str, pathstat: os.stat_result):
        """
        (Internal)
        Recursively remove the directory tree rooted at the given path.
        Automatically retries failures after a brief timeout
        """
        shutil.rmtree(path)

class LocalSlurmBackend(AbstractSlurmBackend):
    """
    SLURM backend for interacting with a local slurm node
    """

    def invoke(self, command: str, interactive: bool = False, **kwargs) -> typing.Tuple[int, typing.BinaryIO, typing.BinaryIO]:
        """
        Invoke an arbitrary command on the Slurm controller node
        Returns a tuple containing (exit status, byte stream of standard out from the command, byte stream of stderr from the command).
        If interactive is True, stdin, stdout, and stderr should all be connected live to the user's terminal.
        """
        stdinFD = None
        if not isatty(sys.stdout, sys.stdin):
            interactive = False
        if interactive:
            stdinFD = os.dup(sys.stdin.fileno())
        stdout = _OutputCollector(interactive)
        stderr = _OutputCollector(interactive)
        proc = subprocess.Popen(
            command,
            shell=True,
            stdout=stdout.writeFD,
            stderr=stderr.writeFD,
            stdin=stdinFD,
            universal_newlines=False,
            executable='/bin/bash'
        )
        proc.wait()
        stdout.kill()
        stderr.kill()
        if stdinFD is not None:
            os.close(stdinFD)
        return (
            proc.returncode,
            io.BytesIO(stdout.buffer),
            io.BytesIO(stderr.buffer)
        )

    def __enter__(self):
        """
        Allows the Local backend to serve as a context manager
        No action is taken
        """
        return self

    def __exit__(self, *args):
        """
        Allows the Local backend to serve as a context manager
        No action is taken
        """
        pass

    def transport(self) -> LocalTransport:
        """
        Return a Transport object suitable for moving files between the
        SLURM cluster and the local filesystem
        """
        return LocalTransport()
