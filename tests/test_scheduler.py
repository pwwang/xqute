"""Tests for Scheduler prefetch hooks in check_all_done."""

from __future__ import annotations

from xqute.defaults import JobStatus
from xqute.job import Job
from xqute.scheduler import Scheduler
from xqute.schedulers.local_scheduler import LocalScheduler


async def test_check_all_done_uses_prefetch_statuses(tmp_path, monkeypatch):
    """When prefetch_statuses supplies a status, get_status is skipped and
    the transition still runs.
    """

    class PrefetchScheduler(LocalScheduler):
        async def prefetch_statuses(self, jobs, polling_counter=0):
            return {0: JobStatus.FINISHED}

    scheduler = PrefetchScheduler(workdir=tmp_path)
    job = await scheduler.create_job(0, ["echo", "1"])
    await job.set_status(JobStatus.SUBMITTED)

    async def fail_get_status(self, refresh=False):
        raise AssertionError("get_status should not be called when prefetched")

    monkeypatch.setattr(Job, "get_status", fail_get_status)

    done = await scheduler.check_all_done([job], polling_counter=0)

    assert done is True
    assert job._status == JobStatus.FINISHED


async def test_check_all_done_falls_back_when_prefetch_returns_none(
    tmp_path, monkeypatch
):
    """When prefetch_statuses returns None, the per-job get_status path runs."""

    class BasePrefetchScheduler(LocalScheduler):
        prefetch_statuses = Scheduler.prefetch_statuses

    scheduler = BasePrefetchScheduler(workdir=tmp_path)
    job = await scheduler.create_job(0, ["echo", "1"])
    await job.set_status(JobStatus.SUBMITTED)
    await job.status_file.a_write_text(str(JobStatus.FINISHED))

    calls = []
    orig_get_status = Job.get_status

    async def tracked_get_status(self, refresh=False):
        calls.append((self.index, refresh))
        return await orig_get_status(self, refresh=refresh)

    monkeypatch.setattr(Job, "get_status", tracked_get_status)

    assert await scheduler.prefetch_statuses([job]) is None
    done = await scheduler.check_all_done([job], polling_counter=0)

    assert done is True
    assert job._status == JobStatus.FINISHED
    assert calls == [(0, True)]


async def test_read_status_file_skips_is_file_probe(tmp_path, monkeypatch):
    """_read_status_file reads directly via a_read_text without a_is_file."""
    scheduler = LocalScheduler(workdir=tmp_path)
    job = await scheduler.create_job(0, ["echo", "1"])

    async def fail_is_file(self):
        raise AssertionError("a_is_file should not be called by _read_status_file")

    monkeypatch.setattr(type(job.status_file), "a_is_file", fail_is_file)

    assert await job._read_status_file() is None

    await job.status_file.a_write_text(str(JobStatus.RUNNING))
    assert await job._read_status_file() == JobStatus.RUNNING
