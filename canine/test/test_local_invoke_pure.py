"""
LocalSlurmBackend.invoke must return a command's full stdout/stderr, exactly, and read
large outputs in linear time (the agutil.StdOutAdapter it replaced was quadratic, which
made the end-of-run cost summary's sacct take hours on a large run).
"""
import time
import unittest

from canine.backends.local import LocalSlurmBackend, _OutputCollector


class TestLocalInvoke(unittest.TestCase):
    def setUp(self):
        # invoke() uses no backend state, so skip __init__ (which wants a Slurm config)
        self.backend = LocalSlurmBackend.__new__(LocalSlurmBackend)

    def test_stdout_stderr_and_status(self):
        status, out, err = self.backend.invoke("printf 'a\\nb\\n'; printf 'oops' >&2; exit 3")
        self.assertEqual(status, 3)
        self.assertEqual(out.read(), b"a\nb\n")
        self.assertEqual(err.read(), b"oops")

    def test_empty_output(self):
        status, out, err = self.backend.invoke("true")
        self.assertEqual((status, out.read(), err.read()), (0, b"", b""))

    def test_binary_output_is_exact(self):
        status, out, _ = self.backend.invoke("head -c 3000000 /dev/urandom | tee /tmp/_canine_invoke_test.bin > /dev/null; cat /tmp/_canine_invoke_test.bin")
        with open("/tmp/_canine_invoke_test.bin", "rb") as f:
            self.assertEqual(out.read(), f.read())

    def test_large_output_is_fast(self):
        # 64 MB in sacct-sized lines; the old reader needed minutes for this much
        n_bytes = 64 * 1024 * 1024
        t0 = time.monotonic()
        status, out, _ = self.backend.invoke(f"yes 'JobId COMPLETED 0:0 worker3001 nonpreemptible 4 16G' | head -c {n_bytes}")
        elapsed = time.monotonic() - t0
        self.assertEqual(status, 0)
        self.assertEqual(len(out.read()), n_bytes)
        self.assertLess(elapsed, 30, f"reading {n_bytes} bytes took {elapsed:.1f}s")

    def test_collector_joins_chunks(self):
        c = _OutputCollector()
        import os
        os.write(c.writeFD, b"x" * (3 * _OutputCollector.CHUNK + 5))
        c.kill()
        self.assertEqual(len(c.buffer), 3 * _OutputCollector.CHUNK + 5)


if __name__ == "__main__":
    unittest.main()
