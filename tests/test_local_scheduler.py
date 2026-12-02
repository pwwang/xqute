import asyncio
import pytest
from pathlib import Path

from xqute.defaults import JobStatus
from xqute.schedulers.local_scheduler import LocalScheduler

from .conftest import BUCKET

MOCKS = Path(__file__).parent / "mocks"


async def test_with_cloud_workdir():
    scheduler = LocalScheduler(workdir=f"{BUCKET}/xqute_local_test")
    assert scheduler.subm_batch == 8
    job = await scheduler.create_job(0, ["echo", "1"])
    assert str(job.metadir) == f"{BUCKET}/xqute_local_test/0"


async def test_scheduler(tmp_path):
    scheduler = LocalScheduler(tmp_path)
    job = await scheduler.create_job(0, ["echo", "1"])
    pid = await scheduler.submit_job(job)
    assert isinstance(pid, int)


async def test_immediate_submission_failure(tmp_path, monkeypatch):

    processes = []
    create_subprocess_exec = asyncio.create_subprocess_exec

    async def capture_process(*args, **kwargs):
        proc = await create_subprocess_exec(*args, **kwargs)
        processes.append(proc)
        return proc

    monkeypatch.setattr(asyncio, "create_subprocess_exec", capture_process)

    class BadLocalScheduler(LocalScheduler):
        SUBMIT_JOB_SLEEP = 1

        async def wrapped_job_script(self, job, _mounted=False):
            wrapped_script = job.metadir / f"job.wrapped.{self.name}"
            await wrapped_script.a_write_text("bad_non_existent_command")
            return wrapped_script

    scheduler = BadLocalScheduler(tmp_path)
    job = await scheduler.create_job(0, ["echo", "1"])
    await job.stderr_file.a_unlink(missing_ok=True)
    await job.stdout_file.a_unlink(missing_ok=True)

    with pytest.raises(RuntimeError, match=r"bad_non_existent_command.+not found"):
        await scheduler.submit_job(job)

    assert scheduler._processes == {}
    assert processes[0]._transport.is_closing()


async def test_killing_running_jobs(tmp_path):

    scheduler = LocalScheduler(forks=2, workdir=tmp_path)
    job1 = await scheduler.create_job(0, ["sleep", "10"])
    job2 = await scheduler.create_job(1, ["sleep", "10"])
    await scheduler.submit_job_and_update_status(job1)
    await scheduler.submit_job_and_update_status(job2)

    while (
        await job1.get_status(True) == JobStatus.INIT
        or await job2.get_status(True) == JobStatus.INIT
    ):
        await asyncio.sleep(0.1)
    await scheduler.kill_running_jobs([job1, job2])

    assert await job1.get_status(True) == JobStatus.FINISHED
    assert await job2.get_status(True) == JobStatus.FINISHED
    assert await job1.get_rc() != 0
    assert await job2.get_rc() != 0
    assert scheduler._watchers == set()


async def test_cwd(tmp_path):
    cwd = tmp_path / "cwd"
    cwd.mkdir()
    scheduler = LocalScheduler(workdir=tmp_path, cwd=cwd)
    job = await scheduler.create_job(0, ["pwd"])
    await scheduler.submit_job_and_update_status(job)
    while await job.get_status(True) != JobStatus.FINISHED:
        await asyncio.sleep(0.1)

    assert (await job.stdout_file.a_read_text()).strip() == str(cwd)


async def test_job_fails_before_running_no_jid(tmp_path):
    scheduler = LocalScheduler(tmp_path)
    job = await scheduler.create_job(0, ["echo", "1"])
    assert await scheduler.job_fails_before_running(job) is False


async def test_job_fails_before_running_invalid_jid(tmp_path):
    scheduler = LocalScheduler(tmp_path)
    job = await scheduler.create_job(0, ["echo", "1"])
    await job.set_jid("not-a-number")
    assert await scheduler.job_fails_before_running(job) is False


async def _dead_pid() -> int:
    proc = await asyncio.create_subprocess_exec("sleep", "0.01")
    await proc.wait()
    return proc.pid


async def test_job_fails_before_running_missing_status(tmp_path):
    scheduler = LocalScheduler(tmp_path)
    job = await scheduler.create_job(0, ["echo", "1"])
    await job.set_jid(await _dead_pid())
    assert await scheduler.job_fails_before_running(job) is True


async def test_job_fails_before_running_status_submitted(tmp_path):
    scheduler = LocalScheduler(tmp_path)
    job = await scheduler.create_job(0, ["echo", "1"])
    await job.set_jid(await _dead_pid())
    await job.status_file.a_write_text(str(JobStatus.SUBMITTED))
    assert await scheduler.job_fails_before_running(job) is True


async def test_job_fails_before_running_status_running(tmp_path):
    scheduler = LocalScheduler(tmp_path)
    job = await scheduler.create_job(0, ["echo", "1"])
    await job.set_jid(await _dead_pid())
    await job.status_file.a_write_text(str(JobStatus.RUNNING))
    assert await scheduler.job_fails_before_running(job) is False


async def test_set_status_is_monotonic(tmp_path):
    scheduler = LocalScheduler(tmp_path)
    job = await scheduler.create_job(0, ["true"])

    await job.set_status(JobStatus.FINISHED)
    assert int(await job.status_file.a_read_text()) == JobStatus.FINISHED

    # A late SUBMITTED must not downgrade the file written by the wrapper.
    await job.set_status(JobStatus.SUBMITTED)
    assert int(await job.status_file.a_read_text()) == JobStatus.FINISHED

    # FAILED outranks FINISHED, so a real failure is still recorded.
    await job.set_status(JobStatus.FAILED)
    assert int(await job.status_file.a_read_text()) == JobStatus.FAILED


async def test_local_prefetch_statuses(tmp_path):
    # Use a distinct mounted_workdir to prove prefetch reads the on-disk host path
    # rather than the mounted path.
    scheduler = LocalScheduler(
        workdir=tmp_path,
        mounted_workdir="/nonexistent/mounted",
    )
    j0 = await scheduler.create_job(0, ["echo", "0"])
    j1 = await scheduler.create_job(1, ["echo", "1"])
    j2 = await scheduler.create_job(2, ["echo", "2"])
    j3 = await scheduler.create_job(3, ["echo", "3"])

    j0._status = JobStatus.SUBMITTED
    j1._status = JobStatus.RUNNING
    j2._status = JobStatus.KILLING
    j3._status = JobStatus.INIT

    assert str(j0.status_file) == str(tmp_path / "0" / "job.status")
    assert str(j0.status_file.mounted) == "/nonexistent/mounted/0/job.status"

    await j0.status_file.a_write_text(str(JobStatus.RUNNING))
    await j1.status_file.a_write_text(str(JobStatus.FINISHED))
    await j2.status_file.a_write_text(str(JobStatus.FAILED))
    await j3.status_file.a_write_text(str(JobStatus.FINISHED))

    statuses = await scheduler.prefetch_statuses([j0, j1, j2, j3])
    assert statuses == {
        0: JobStatus.RUNNING,
        1: JobStatus.FINISHED,
        2: JobStatus.FAILED,
    }
    # _status must not be mutated by prefetch_statuses
    assert j0._status == JobStatus.SUBMITTED
    assert j1._status == JobStatus.RUNNING
    assert j2._status == JobStatus.KILLING
    assert j3._status == JobStatus.INIT

    # Corrupt status file is skipped without failing the sweep
    await j1.status_file.a_write_text("not-an-int")
    statuses = await scheduler.prefetch_statuses([j0, j1, j2, j3])
    assert statuses == {
        0: JobStatus.RUNNING,
        2: JobStatus.FAILED,
    }

    # No active jobs -> None
    assert await scheduler.prefetch_statuses([j3]) is None

    # Non-local (cloud) status file -> None
    cloud_sched = LocalScheduler(workdir=f"{BUCKET}/xqute_local_prefetch_test")
    cj = await cloud_sched.create_job(0, ["echo", "0"])
    cj._status = JobStatus.SUBMITTED
    assert await cloud_sched.prefetch_statuses([cj]) is None


async def test_local_prefetch_one_thread_hop(tmp_path, monkeypatch):
    scheduler = LocalScheduler(workdir=tmp_path)
    jobs = []
    for i, st in enumerate(
        (JobStatus.SUBMITTED, JobStatus.RUNNING, JobStatus.KILLING)
    ):
        job = await scheduler.create_job(i, ["echo", str(i)])
        job._status = st
        await job.status_file.a_write_text(str(JobStatus.RUNNING))
        jobs.append(job)

    orig_to_thread = asyncio.to_thread
    calls = 0

    async def counting_to_thread(func, *args, **kwargs):
        nonlocal calls
        calls += 1
        return await orig_to_thread(func, *args, **kwargs)

    monkeypatch.setattr(asyncio, "to_thread", counting_to_thread)

    await scheduler.check_all_done(jobs, polling_counter=0)
    assert calls == 1
