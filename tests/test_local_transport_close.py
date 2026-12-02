"""Regression tests for local subprocess transport cleanup."""

import asyncio
import os
import signal
import subprocess
import sys
from pathlib import Path

from panpath import PanPath

from xqute import Xqute
from xqute.defaults import JobStatus
from xqute.schedulers.gbatch_scheduler import GbatchScheduler
from xqute.schedulers.local_scheduler import LocalScheduler, _pid_exists

from .conftest import BUCKET

MOCKS = Path(__file__).parent / "mocks"


async def test_cleanup_does_not_kill_running_job(tmp_path):
    scheduler = LocalScheduler(workdir=tmp_path)
    job = await scheduler.create_job(0, ["sleep", "5"])
    pid = None
    try:
        await scheduler.submit_job_and_update_status(job)
        while job._status < JobStatus.SUBMITTED:
            await asyncio.sleep(0.01)
        pid = int(await job.get_jid())
        assert _pid_exists(pid)

        await scheduler.cleanup()
        # Give a SIGKILL from cleanup time to take effect: a not-yet-reaped
        # zombie also satisfies os.kill(pid, 0).
        await asyncio.sleep(0.2)

        assert _pid_exists(pid)
    finally:
        if pid is not None:
            try:
                os.killpg(pid, signal.SIGKILL)
            except ProcessLookupError:
                pass


async def test_cancel_reaps_and_closes_killed_children(tmp_path, monkeypatch):
    processes = []
    create_subprocess_exec = asyncio.create_subprocess_exec

    async def capture_process(*args, **kwargs):
        proc = await create_subprocess_exec(*args, **kwargs)
        processes.append(proc)
        return proc

    monkeypatch.setattr(asyncio, "create_subprocess_exec", capture_process)
    xqute = Xqute("local", forks=4, workdir=tmp_path)
    await xqute.run_until_complete(keep_feeding=True)

    async def wait_for_pid_file(name):
        for _ in range(500):
            try:
                return int((tmp_path / name).read_text().strip())
            except (FileNotFoundError, ValueError):
                await asyncio.sleep(0.01)
        raise AssertionError(f"{name} was not written")

    await xqute.feed(
        [
            "sh",
            "-c",
            f"sleep 30 >/dev/null 2>&1 & "
            f"echo \\$! > {tmp_path / 'running_grandchild.pid'}; wait",
        ]
    )
    await xqute.feed(["sleep", "5"])
    while not all(job._status >= JobStatus.SUBMITTED for job in xqute.jobs):
        await asyncio.sleep(0.01)

    # Hold the next two jobs in the submission sleep so the cancel arrives
    # while they are still SUBMITTING, which base kill_running_jobs skips.
    monkeypatch.setattr(LocalScheduler, "SUBMIT_JOB_SLEEP", 1.0)
    await xqute.feed(["sleep", "5"])
    await xqute.feed(
        [
            "sh",
            "-c",
            f"sleep 30 >/dev/null 2>&1 & "
            f"echo \\$! > {tmp_path / 'submitting_grandchild.pid'}; wait",
        ]
    )
    while len(xqute.scheduler._processes) < 4:
        await asyncio.sleep(0.01)
    pids = [proc.pid for proc in processes]
    # Both wrappers are session leaders; their group ids equal their pids.
    running_grandchild = await wait_for_pid_file("running_grandchild.pid")
    submitting_grandchild = await wait_for_pid_file("submitting_grandchild.pid")

    try:
        xqute.cancel(signal.SIGTERM)
        await asyncio.wait_for(xqute.stop_feeding(), timeout=15)

        assert len(processes) == 4
        assert xqute.scheduler._processes == {}
        assert all(proc._transport.is_closing() for proc in processes)
        for pid in pids:
            for _ in range(50):
                if not _pid_exists(pid):
                    break
                await asyncio.sleep(0.01)
            assert not _pid_exists(pid)
        for pid in (running_grandchild, submitting_grandchild):
            for _ in range(100):
                if not _pid_exists(pid):
                    break
                await asyncio.sleep(0.01)
            assert not _pid_exists(pid)
    finally:
        for pid in [*pids, running_grandchild, submitting_grandchild]:
            try:
                os.kill(pid, signal.SIGKILL)
            except ProcessLookupError:
                pass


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
    processes = []
    create_subprocess_exec = asyncio.create_subprocess_exec

    async def capture_process(*args, **kwargs):
        proc = await create_subprocess_exec(*args, **kwargs)
        processes.append(proc)
        return proc

    asyncio.create_subprocess_exec = capture_process
    xqute = Xqute("local", forks=2, workdir=sys.argv[1])
    await xqute.feed(["sleep", "0.3"])
    await xqute.feed(["sleep", "0.3"])
    await xqute.run_until_complete(keep_feeding=True)
    while not all(job._status >= JobStatus.SUBMITTED for job in xqute.jobs):
        await asyncio.sleep(0.01)
    await xqute.stop_feeding()
    assert all(proc._transport.is_closing() for proc in processes)
    assert xqute.scheduler._processes == {}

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


async def test_gbatch_cli_subprocess_transports_are_closed(monkeypatch):
    class FakeTransport:
        def __init__(self):
            self.closed = False

        def is_closing(self):
            return self.closed

        def close(self):
            self.closed = True

    class FakeProcess:
        def __init__(self):
            self._transport = FakeTransport()
            self.returncode = None

        async def communicate(self):
            self.returncode = 0
            return b"", b""

        async def wait(self):
            self.returncode = 0
            return 0

    processes = []

    async def fake_create_subprocess_exec(*args, **kwargs):
        proc = FakeProcess()
        processes.append(proc)
        return proc

    monkeypatch.setattr(asyncio, "create_subprocess_exec", fake_create_subprocess_exec)

    workdir = PanPath(f"{BUCKET}/xqute_gbatch_transport/test")
    await workdir.a_mkdir(exist_ok=True, parents=True)
    try:
        scheduler = GbatchScheduler(
            project="test-project",
            location="us-central1",
            gcloud=str(MOCKS / "gcloud"),
            workdir=workdir,
            api="cli",
        )
        job = await scheduler.create_job(0, ["echo", "1"])
        assert (await scheduler.submit_job(job)).startswith("gbatch-")

        assert processes
        assert all(proc._transport.is_closing() for proc in processes)
    finally:
        await workdir.a_rmtree(ignore_errors=True)
