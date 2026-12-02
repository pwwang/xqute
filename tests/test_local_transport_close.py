"""Regression tests for local subprocess transport cleanup."""

import asyncio
import subprocess
import sys
from pathlib import Path

from xqute import Xqute
from xqute.defaults import JobStatus


async def test_local_process_transports_are_closed(tmp_path, monkeypatch):
    processes = []
    create_subprocess_exec = asyncio.create_subprocess_exec

    async def capture_process(*args, **kwargs):
        proc = await create_subprocess_exec(*args, **kwargs)
        processes.append(proc)
        return proc

    monkeypatch.setattr(asyncio, "create_subprocess_exec", capture_process)
    xqute = Xqute("local", forks=2, workdir=tmp_path)
    await xqute.feed(["sleep", "0.5"])
    await xqute.feed(["sleep", "0.5"])
    await xqute.run_until_complete(keep_feeding=True)
    while not all(job._status >= JobStatus.SUBMITTED for job in xqute.jobs):
        await asyncio.sleep(0.01)

    xqute.cancel()
    await xqute.stop_feeding()

    assert len(processes) == 2
    assert all(proc._transport.is_closing() for proc in processes)
    assert xqute.scheduler._processes == {}


def test_local_subprocess_transports_close_before_event_loop(tmp_path):
    script = """
import asyncio
import gc
import sys
import time
from xqute import Xqute
from xqute.defaults import JobStatus

async def main():
    xqute = Xqute("local", forks=2, workdir=sys.argv[1])
    await xqute.feed(["sleep", "0.3"])
    await xqute.feed(["sleep", "0.3"])
    await xqute.run_until_complete(keep_feeding=True)
    while not all(job._status >= JobStatus.SUBMITTED for job in xqute.jobs):
        await asyncio.sleep(0.01)
    xqute.cancel()
    await xqute.stop_feeding()

asyncio.run(main())
time.sleep(1.0)
gc.collect()
print("LOCAL_TRANSPORTS_CLOSED")
"""
    result = subprocess.run(
        [sys.executable, "-c", script, str(tmp_path)],
        cwd=Path(__file__).resolve().parents[1],
        capture_output=True,
        text=True,
        timeout=30,
    )

    assert result.returncode == 0, result.stderr
    assert "LOCAL_TRANSPORTS_CLOSED" in result.stdout
    assert "Event loop is closed" not in result.stderr
    assert "BaseSubprocessTransport" not in result.stderr
