# pyright: reportAttributeAccessIssue=false
import os
import sys
import time
import asyncio
import signal
import pytest
from panpath import PanPath
from simplug import NoSuchPlugin
from xqute import Xqute, plugin
from xqute import xqute as xqute_mod
from xqute.defaults import JobStatus
from xqute.schedulers.local_scheduler import LocalScheduler
from .conftest import BUCKET


class EchoPlugin:
    @plugin.impl
    def on_init(xqute):
        print("init from echoplugin")

    @plugin.impl
    async def on_job_init(scheduler, job):
        print(await job.get_jid())
        print(repr(job))
        await job.jid_file.a_write_text("-1")

    @plugin.impl
    async def on_job_started(scheduler, job):
        print("Job %s started" % job.index)

    @plugin.impl
    async def on_job_polling(scheduler, job, counter):
        print("Job %s polling" % job.index)

    @plugin.impl
    def on_shutdown(xqute, sig):
        print("DONE", sig)

    # @plugin.impl
    # async def on_jobsched_started(args):
    #     Path(args.metadir).joinpath("jobsched.log").write_text("jobsched started")

    # @plugin.impl
    # async def on_jobsched_ended(args, rc):
    #     Path(args.metadir).joinpath("jobsched.log").write_text("jobsched ended")


class CancelShutdownPlugin:
    @plugin.impl
    def on_shutdown(xqute, sig):
        print("Cancelling shutdown")
        xqute._tasks.cancel()
        return False


class JobFailPlugin:
    @plugin.impl
    async def on_job_failed(scheduler, job):
        print("Job Failed: %s" % job)

    @plugin.impl
    async def on_job_killing(scheduler, job):
        if job.index == 0:
            await scheduler.kill_job(job)
            await job.set_status(JobStatus.FINISHED)
            return False

    @plugin.impl
    async def on_job_succeeded(scheduler, job):
        print("Job Succeeded: %s" % job)


class JobIsRunningPlugin:
    @plugin.impl
    async def on_job_init(scheduler, job):
        await job.jid_file.a_write_text(str(os.getpid()))


class JobCancelPlugin:
    @plugin.impl
    async def on_job_submitting(scheduler, job):
        await job.clean()
        await job.set_jid(await scheduler.submit_job(job))
        await job.set_status(JobStatus.SUBMITTED)
        return False


async def test_main(tmp_path, capsys):
    with plugin.plugins_context([EchoPlugin]):
        xqute = Xqute(LocalScheduler, forks=2, workdir=tmp_path)
        await xqute.feed(["bash", "-c", "echo 1"])
        await xqute.feed(["echo", "2"])
        await xqute.run_until_complete()
        assert await xqute.jobs[0].get_rc() == 0

        await xqute.stop_feeding()
        out = capsys.readouterr().out
        assert "stop_feeding() called" in out


async def test_keep_feeding(tmp_path):
    xqute = Xqute(LocalScheduler, forks=2, workdir=tmp_path)
    await xqute.run_until_complete(keep_feeding=True)
    for i in range(2):
        await xqute.feed(["echo", str(i)])
    await xqute.stop_feeding()


async def test_del_without_stop_feeding(tmp_path, caplog):
    xqute = Xqute(LocalScheduler, forks=2, workdir=tmp_path)
    await xqute.run_until_complete(keep_feeding=True)
    for i in range(2):
        await xqute.feed(["echo", str(i)])

    xqute.__del__()
    assert "Did you forget to call 'await xqute.stop_feeding()'?" in caplog.text


async def test_xqute_cloud_workdir(request):
    assert os.environ.get("STORAGE_EMULATOR_HOST", "").startswith("http://127.0.0.1:")
    assert "GOOGLE_APPLICATION_CREDENTIALS" not in os.environ
    # generate a unique request id based on sys.executable and the python version
    requestid = (
        hash((request.node.name, sys.executable, sys.version_info)) & 0xFFFFFFFF
    )
    workdir = f"{BUCKET}/xqute_local_test.{requestid}"
    try:
        xqute = Xqute(LocalScheduler, workdir=workdir)
        await xqute.feed(["echo", "1"])
        job = await xqute.scheduler.create_job(1, ["echo", "1"])
        await xqute.feed(job)
        await xqute.run_until_complete()
        assert await xqute.jobs[0].get_rc() == 0
        assert await xqute.jobs[1].get_rc() == 0
    finally:
        await PanPath(workdir).a_rmtree()


async def test_plugin(tmp_path, capsys):
    with plugin.plugins_context([EchoPlugin, JobFailPlugin]):
        xqute = Xqute("local", forks=1, workdir=tmp_path)
        await xqute.feed("echo 2")
        await xqute.feed(["sleep", "5"])
        await xqute.run_until_complete()

        out = capsys.readouterr().out
        assert "init from echoplugin" in out
        assert "Job 1 started" in out
        assert out.count("Job 1 polling") > 1
        assert "DONE" in out


def test_not_init_in_loop():
    with pytest.raises(RuntimeError):
        Xqute()


async def test_shutdown(tmp_path, caplog):
    with plugin.plugins_context([EchoPlugin, JobFailPlugin]):
        xqute = Xqute(forks=2, workdir=tmp_path)
        await xqute.feed(["sleep", "1"])
        await xqute.feed(["echo", "2"])
        asyncio.get_event_loop().call_later(0.5, xqute.cancel, signal.SIGTERM)
        await xqute.run_until_complete()
        assert "Got signal 'SIGTERM'" in caplog.text


async def test_cancel_shutdown(tmp_path, caplog, capsys):
    with plugin.plugins_context([EchoPlugin, CancelShutdownPlugin, JobFailPlugin]):
        xqute = Xqute(workdir=tmp_path)
        await xqute.feed(["sleep", "1"])
        await xqute.feed(["echo", "2"])
        asyncio.get_running_loop().call_later(0.5, xqute.cancel, signal.SIGTERM)
        await xqute.run_until_complete()
        assert capsys.readouterr().out.count("Cancelling shutdown") == 1
        assert caplog.text.count("Got signal 'SIGTERM'") == 1


async def test_fast_jobs_all_finish(tmp_path):
    """Jobs that finish before the poller sees RUNNING must not be lost."""
    # The wrapper writes RUNNING and FINISHED/FAILED itself, while xqute writes
    # SUBMITTED after submit_job returns. If the late SUBMITTED write is not
    # rejected as a downgrade, it overwrites the wrapper's FINISHED and
    # run_until_complete() never returns.
    xqute = Xqute("local", forks=4, workdir=tmp_path)
    for _ in range(24):
        await xqute.feed(["true"])

    await asyncio.wait_for(xqute.run_until_complete(), timeout=60)

    assert [job._status for job in xqute.jobs] == [JobStatus.FINISHED] * 24
    for job in xqute.jobs:
        assert int(await job.status_file.a_read_text()) == JobStatus.FINISHED


async def test_job_failed_hook(tmp_path, caplog, capsys):
    with plugin.plugins_context([JobFailPlugin]):
        xqute = Xqute(
            error_strategy="retry",
            num_retries=1,
            workdir=tmp_path,
        )
        await xqute.feed(["echo1", "1"])
        await xqute.feed(["echo", "1"])
        await xqute.run_until_complete()
        assert "Job Failed: <Job-0" in capsys.readouterr().out
        assert "/Job-0 Status changed: 'SUBMITTED' -> 'RUNNING'" in caplog.text
        assert "/Job-0 Status changed: 'RUNNING' -> 'FAILED'" in caplog.text
        assert "/Job-0 Status changed: 'FAILED' -> 'QUEUED'" in caplog.text
        assert "/Job-0 Status changed: 'QUEUED' -> 'SUBMITTED'" in caplog.text
        assert "/Job-1 Status changed: 'SUBMITTED' -> 'RUNNING'" in caplog.text
        assert "/Job-1 Status changed: 'RUNNING' -> 'FINISHED'" in caplog.text

        # should clean retry directories
        xqute = Xqute(
            error_strategy="retry", num_retries=1, workdir=tmp_path
        )
        await xqute.feed(["echo1", "1"])
        await xqute.feed(["echo", "1"])
        await xqute.run_until_complete()


async def test_job_is_running(tmp_path, caplog):
    with plugin.plugins_context([JobIsRunningPlugin]):
        xqute = Xqute(workdir=tmp_path)
        await xqute.feed(["echo", "1"])
        loop = asyncio.get_event_loop()
        loop.call_later(2.0, xqute.cancel)
        await xqute.run_until_complete()
        assert "Skip submitting" in caplog.text


async def test_job_set_rc_jid(tmp_path):
    xqute = Xqute(workdir=tmp_path)
    await xqute.feed(["bash", "-c", "exit 3"])
    await xqute.run_until_complete()
    job = xqute.jobs[0]
    assert await job.get_rc() == 3

    await job.set_rc(5)
    assert await job.get_rc() == 5

    await job.set_jid(12345)
    job._jid = None  # force reload
    assert await job.get_jid() == "12345"


async def test_halt(tmp_path, caplog):
    await asyncio.sleep(1)
    with plugin.plugins_context([JobFailPlugin]):
        xqute = Xqute(
            error_strategy="halt", workdir=tmp_path, forks=3
        )
        await xqute.feed(["sleep", "10"])
        await xqute.feed(["echo1", "1"])
        await xqute.feed(["sleep", "3"])
        await xqute.run_until_complete()
        assert "Pipeline will halt" in caplog.text


async def test_cancel_submitting(tmp_path, caplog):
    xqute = Xqute(workdir=tmp_path, plugins=[JobCancelPlugin])
    await xqute.feed("echo 1")
    await xqute.run_until_complete()
    assert "Job 0 submitted" not in caplog.text


async def test_plugin_context():
    with pytest.raises(NoSuchPlugin):
        Xqute(plugins=["+a", "-b"])

    xqute = Xqute(plugins=["-a", "-b"])
    await xqute.run_until_complete()


async def test_put_job_with_envs(tmp_path):
    xqute = Xqute(workdir=tmp_path)
    await xqute.feed("echo $MYVAR", envs={"MYVAR": "123"})

    job2 = await xqute.scheduler.create_job(1, "echo $MYVAR", envs={"MYVAR": "111"})
    await xqute.feed(job2, envs={"MYVAR": "456"})
    await xqute.run_until_complete()
    job = xqute.jobs[0]
    assert await job.get_rc() == 0
    assert (await job.stdout_file.a_read_text()).strip() == "123"

    assert await job2.get_rc() == 0
    assert (await job2.stdout_file.a_read_text()).strip() == "456"


async def test_poller_wakes_before_interval(tmp_path, monkeypatch):
    poll_interval = 5.0
    monkeypatch.setattr(xqute_mod, "SLEEP_INTERVAL_POLLING_JOBS", poll_interval)
    xqute = Xqute("local", forks=1, workdir=tmp_path)
    await xqute.feed(["sleep", "0.05"])

    t0 = time.monotonic()
    await xqute.run_until_complete()
    elapsed = time.monotonic() - t0

    # If the poller slept out the patched interval instead of waking on child
    # exit, elapsed would be at least poll_interval. Half the interval leaves
    # headroom for a loaded CI runner while still proving early wakeup.
    assert elapsed < poll_interval / 2
    assert xqute.jobs[0]._status == JobStatus.FINISHED


async def test_poller_wakes_on_child_exit_after_submit_sleep(tmp_path, monkeypatch):
    poll_interval = 5.0
    monkeypatch.setattr(xqute_mod, "SLEEP_INTERVAL_POLLING_JOBS", poll_interval)
    xqute = Xqute("local", forks=1, workdir=tmp_path)
    await xqute.feed(["sleep", "0.25"])

    t0 = time.monotonic()
    await xqute.run_until_complete()
    elapsed = time.monotonic() - t0

    # Had the poller missed the child-exit wakeup and slept for the patched
    # interval, elapsed would be at least poll_interval. Half the interval
    # tolerates runner jitter while still proving early wakeup.
    assert elapsed < poll_interval / 2
    assert xqute.jobs[0]._status == JobStatus.FINISHED


async def test_producer_wakes_on_freed_slot(tmp_path, monkeypatch):
    producer_interval = 5.0
    monkeypatch.setattr(
        xqute_mod, "SLEEP_INTERVAL_PRODUCER_MAX_FORKS", producer_interval
    )
    xqute = Xqute("local", forks=1, workdir=tmp_path)
    for _ in range(4):
        await xqute.feed(["sleep", "0.05"])

    t0 = time.monotonic()
    await xqute.run_until_complete()
    elapsed = time.monotonic() - t0

    # With forks=1 and 4 jobs, sleeping the producer interval even once would
    # take at least producer_interval. Half the interval leaves headroom for a
    # loaded CI runner while still proving the producer woke on freed slots.
    assert elapsed < producer_interval / 2
    assert [job._status for job in xqute.jobs] == [JobStatus.FINISHED] * 4


def _pause_target():
    """An Xqute exposing only `_wake`, without __init__ side effects."""
    xqute = Xqute.__new__(Xqute)
    xqute._wake = asyncio.Event()
    return xqute


async def test_pause_does_not_lose_a_pre_signalled_wakeup():
    xqute = _pause_target()
    xqute._wake.set()  # the racing set() the buggy clear() used to discard

    t0 = time.monotonic()
    await xqute._pause(5.0)
    elapsed = time.monotonic() - t0

    # A correct pause consumes the pending wakeup and returns at once; the
    # buggy version clears it and sleeps the whole interval.
    assert elapsed < 0.2


async def test_pause_still_sleeps_without_a_wakeup():
    xqute = _pause_target()

    t0 = time.monotonic()
    await xqute._pause(0.2)
    elapsed = time.monotonic() - t0

    # Guards against an over-fix that returns immediately and destroys the
    # throttling these pauses exist for.
    assert elapsed >= 0.15


async def test_pause_wakes_partway_through():
    xqute = _pause_target()

    async def set_wakeup():
        await asyncio.sleep(0.05)
        xqute._wake.set()

    setter = asyncio.create_task(set_wakeup())
    t0 = time.monotonic()
    await xqute._pause(5.0)
    elapsed = time.monotonic() - t0
    await setter

    assert elapsed < 1.0
    assert not xqute._wake.is_set()


async def test_submitted_transition_does_not_rewrite_wrapped_script(
    tmp_path, monkeypatch
):
    """transition_job_status(SUBMITTED) must not rewrite a live wrapped script."""

    scheduler = LocalScheduler(workdir=tmp_path)
    job = await scheduler.create_job(0, ["true"])
    script_path = await scheduler.wrapped_job_script(job)
    await job.set_jid("12345")

    async def forbid_rewrite(_self, _job):
        raise AssertionError("wrapped_job_script must not be called on SUBMITTED")

    monkeypatch.setattr(LocalScheduler, "wrapped_job_script", forbid_rewrite)
    await scheduler.transition_job_status(job, JobStatus.SUBMITTED)
    assert scheduler.wrapped_job_script_path(job) == script_path


async def test_local_watchers_not_leaked(tmp_path):
    xqute = Xqute("local", forks=2, workdir=tmp_path)
    await xqute.feed(["sleep", "0.05"])
    await xqute.feed(["sleep", "0.05"])
    await xqute.run_until_complete()

    assert xqute.scheduler._watchers == set()
    assert xqute._wake is None
    assert xqute.scheduler._notify_wakeup is None


async def test_status_flush_higher_overwrites_lower(tmp_path):
    """A higher status overwrites a lower status already on disk."""
    scheduler = LocalScheduler(workdir=tmp_path)
    job = await scheduler.create_job(0, ["true"])
    await job.status_file.a_write_text(str(JobStatus.QUEUED))

    await job.set_status(JobStatus.SUBMITTED)

    assert await job.status_file.a_read_text() == str(JobStatus.SUBMITTED)


async def test_status_flush_lower_does_not_overwrite_higher(tmp_path):
    """A lower status must not downgrade a higher status on disk."""
    scheduler = LocalScheduler(workdir=tmp_path)
    job = await scheduler.create_job(0, ["true"])
    await job.status_file.a_write_text(str(JobStatus.FINISHED))

    await job.set_status(JobStatus.SUBMITTED)

    assert await job.status_file.a_read_text() == str(JobStatus.FINISHED)


async def test_status_flush_creates_missing_file(tmp_path):
    """Flushing status creates job.status when it does not yet exist."""
    scheduler = LocalScheduler(workdir=tmp_path)
    job = await scheduler.create_job(0, ["true"])
    assert not await job.status_file.a_exists()

    await job.set_status(JobStatus.QUEUED)

    assert await job.status_file.a_exists()
    assert await job.status_file.a_read_text() == str(JobStatus.QUEUED)


async def test_status_flush_replaces_garbage_file(tmp_path):
    """An unparsable status file is replaced rather than raising."""
    scheduler = LocalScheduler(workdir=tmp_path)
    job = await scheduler.create_job(0, ["true"])
    await job.status_file.a_write_text("abc")

    await job.set_status(JobStatus.SUBMITTED)

    assert await job.status_file.a_read_text() == str(JobStatus.SUBMITTED)


async def test_status_flush_exact_content_and_no_temp_files(tmp_path):
    """After a write, job.status has exact integer text and no temp files remain."""
    scheduler = LocalScheduler(workdir=tmp_path)
    job = await scheduler.create_job(0, ["true"])
    await job.status_file.a_write_text("000000")

    await job.set_status(JobStatus.SUBMITTED)

    assert await job.status_file.a_read_text() == str(JobStatus.SUBMITTED)
    temp_files = [
        name
        for name in os.listdir(os.fspath(job.metadir))
        if name.startswith(".job.status.")
    ]
    assert temp_files == []
