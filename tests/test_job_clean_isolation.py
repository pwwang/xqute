"""Regression tests for _check_job_done forced failure status reporting."""

import asyncio
import logging
from pathlib import Path
import pytest

from xqute import plugin
from xqute.defaults import JobStatus
from xqute.schedulers.local_scheduler import LocalScheduler


async def _dead_pid() -> int:
    """Spawn a short-lived process, wait for exit, and return its dead pid."""
    proc = await asyncio.create_subprocess_exec("sleep", "0.01")
    await proc.wait()
    return proc.pid


async def _assert_dead_pid_forced_failed(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
    initial_status: int,
) -> None:
    """Assert _check_job_done transitions a dead-pid job to FAILED and returns True."""
    caplog.set_level(logging.DEBUG)
    failed_jobs: list[int] = []

    class FailedHookPlugin:
        @plugin.impl
        async def on_job_failed(scheduler, job):
            failed_jobs.append(job.index)

    scheduler = LocalScheduler(workdir=tmp_path, recheck_interval=1)
    job = await scheduler.create_job(0, ["echo", "1"])
    await job.set_jid(await _dead_pid())
    await job.set_status(initial_status)
    assert not await job.rc_file.a_is_file()

    with plugin.plugins_context([FailedHookPlugin]):
        done = await scheduler._check_job_done(job, polling_counter=0)

    assert done is True
    assert job._status == JobStatus.FAILED
    assert failed_jobs == [0]
    assert "Not all jobs are done yet" not in caplog.text


async def test_check_job_done_running_dead_pid(tmp_path, caplog):
    """Preempted RUNNING job with dead pid and no rc_file finishes as FAILED."""
    await _assert_dead_pid_forced_failed(tmp_path, caplog, JobStatus.RUNNING)


async def test_check_job_done_submitted_dead_pid(tmp_path, caplog):
    """Pre-run failed SUBMITTED job with dead pid and no rc_file finishes as FAILED."""
    await _assert_dead_pid_forced_failed(tmp_path, caplog, JobStatus.SUBMITTED)
