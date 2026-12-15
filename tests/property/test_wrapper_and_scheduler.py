"""Property tests for job wrapper rendering, scheduler status lifecycle and retries."""

from __future__ import annotations

import asyncio
import hashlib
import logging
import os
import shlex
import shutil
import tempfile
from pathlib import Path

from hypothesis import HealthCheck, given, settings, strategies as st

from xqute import plugin
from xqute.defaults import JobStatus
from xqute.job import Job
from xqute.path import SpecPath
from xqute.scheduler import Scheduler
from xqute.schedulers.local_scheduler import LocalScheduler
from xqute.schedulers.slurm_scheduler import SlurmScheduler

SETTINGS = dict(
    max_examples=50,
    deadline=None,
    database=None,
    suppress_health_check=[HealthCheck.function_scoped_fixture],
)
WORD = st.from_regex(r"[A-Za-z][A-Za-z0-9_\-]{0,12}", fullmatch=True)
ENV_KEY = st.from_regex(r"[A-Za-z_][A-Za-z0-9_]{0,10}", fullmatch=True).filter(
    lambda k: not k.startswith("XQUTE_")
)
ENV_VAL = st.text(
    alphabet=st.characters(
        blacklist_categories=("Cs",), blacklist_characters="\x00"
    ),
    min_size=0,
    max_size=16,
)


def _tmpdir(base: str) -> str:
    return tempfile.mkdtemp(dir=base, prefix="case-")


class _JobHookPlugin:
    @plugin.impl
    def on_jobcmd_init(scheduler, job):
        return f"# init {scheduler.name} {job.index} {job.cmd[0]}"

    @plugin.impl
    def on_jobcmd_prep(scheduler, job):
        return f"# prep {job.index} {job.cmd[0]}"

    @plugin.impl
    def on_jobcmd_end(scheduler, job):
        return f"# end {job.index} {job.cmd[0]}"


class _QueuedRecorder:
    seen = []

    @plugin.impl
    async def on_job_queued(scheduler, job):
        _QueuedRecorder.seen.append(job._status)


@settings(**SETTINGS)
@given(
    prescript_word=st.from_regex(r"[A-Za-z0-9_]{1,12}", fullmatch=True),
    postscript_word=st.from_regex(r"[A-Za-z0-9_]{1,12}", fullmatch=True),
    cwd=st.one_of(st.none(), st.from_regex(r"/[A-Za-z0-9_\-/]{1,20}", fullmatch=True)),
    timeout=st.integers(0, 120),
    index=st.integers(0, 100),
    tokens=st.lists(WORD, min_size=1, max_size=3),
    envs=st.dictionaries(ENV_KEY, ENV_VAL, max_size=3),
)
def test_job_wrapper_template_order_and_rc_propagation(
    prescript_word, postscript_word, cwd, timeout, index, tokens, envs
):
    """The wrapper registers cleanup before prescript, runs prescript before
    the job command, propagates its exit code, and quotes env exports."""
    prescript = f"echo PRESCRIPT_{prescript_word}_$?"
    postscript = f"echo POSTSCRIPT_{postscript_word}"
    workdir = SpecPath("/tmp/xqute_prop_work", mounted="/mnt/xqute_prop_work")
    scheduler = LocalScheduler(
        workdir=workdir,
        prescript=prescript,
        postscript=postscript,
        cwd=cwd,
        timeout=timeout,
    )
    job = Job(index=index, cmd=tokens, workdir=workdir, envs=dict(envs))
    script = scheduler.wrap_job_script(job)

    trap_pos = script.index('trap "cleanup" EXIT')
    pre_pos = script.index(prescript)
    post_pos = script.index(postscript)
    cmd_pos = script.index("cmd=$(compose_cmd")
    eval_pos = script.index('eval "$cmd"')
    assert trap_pos < pre_pos < cmd_pos < eval_pos
    assert post_pos < trap_pos or post_pos > eval_pos
    assert "exit $rc" in script
    assert "\nsync\n" not in script
    assert "set -e" not in script
    assert 'mv -f "$file" "${file}.used"' in script
    assert 'mv -f "$tmp" "$file"' in script
    assert "dd if=/dev/zero of=\"$spaceholder_file\"" in script
    assert 'rm -f "$spaceholder_file"' in script
    running_line = f'update_metafile "{JobStatus.RUNNING}"'
    stdout_line = f'update_metafile "" "{job.stdout_file.mounted}"'
    assert running_line in script
    assert script.index(running_line) < script.index(stdout_line)

    if cwd is None:
        assert "\ncd " not in script
    else:
        assert f"cd {shlex.quote(cwd)}" in script
    if timeout > 0:
        assert f"timeout {timeout} bash -c" in script
    else:
        assert "timeout 0 bash" not in script

    for key, value in job.envs.items():
        assert f"export {key}={shlex.quote(str(value))}" in script


@settings(**SETTINGS)
@given(index=st.integers(0, 1000), token=WORD, content=st.text(max_size=20))
def test_jobcmd_plugin_hooks_receive_job(index, token, content):
    """All wrapper plugin hooks receive the live job and their code is embedded."""
    workdir = SpecPath("/tmp/xqute_prop_work")
    scheduler = LocalScheduler(workdir=workdir)
    job = Job(index=index, cmd=[token], workdir=workdir, envs={"VAR": content})
    with plugin.plugins_context([_JobHookPlugin]):
        script = scheduler.wrap_job_script(job)
    assert f"# init {scheduler.name} {index} {token}" in script
    assert f"# prep {index} {token}" in script
    assert f"# end {index} {token}" in script
    assert f"export VAR={shlex.quote(str(content))}" in script


@settings(max_examples=25, deadline=None, database=None,
          suppress_health_check=[HealthCheck.function_scoped_fixture])
@given(
    trial=st.integers(0, 5),
    index=st.integers(0, 1000),
    pending=st.text(max_size=10),
)
def test_retry_job_requeues_with_hook_and_cleans_metadata(
    tmp_path, trial, index, pending
):
    """retry_job bumps the trial count, moves old metadata to the retry dir,
    transitions to QUEUED and fires the queued hook before resubmitting."""
    base = str(tmp_path)

    class RetryScheduler(LocalScheduler):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self.submitted = []

        async def submit_job(self, job):
            self.submitted.append(job)
            return "new-jid"

    async def run():
        d = _tmpdir(base)
        _QueuedRecorder.seen = []
        try:
            scheduler = RetryScheduler(workdir=d)
            job = await scheduler.create_job(index, ["true"])
            job.trial_count = trial
            job._status = JobStatus.FAILED
            await job.set_jid("old-jid")
            Path(os.fspath(job.stdout_file)).write_bytes(pending.encode("utf-8"))
            Path(os.fspath(job.rc_file)).write_text("3", encoding="utf-8")

            with plugin.plugins_context([_QueuedRecorder]):
                await scheduler.retry_job(job)

            assert job.trial_count == trial + 1
            assert _QueuedRecorder.seen == [JobStatus.QUEUED]
            assert scheduler.submitted == [job]
            assert await job.get_jid() == "new-jid"
            assert job._status == JobStatus.SUBMITTED
            moved = Path(os.fspath(job.retry_dir)) / str(trial) / "job.stdout"
            assert moved.read_bytes() == pending.encode("utf-8")
            assert not Path(os.fspath(job.stdout_file)).exists()
        finally:
            shutil.rmtree(d, ignore_errors=True)

    asyncio.run(run())


@settings(max_examples=25, deadline=None, database=None,
          suppress_health_check=[HealthCheck.function_scoped_fixture])
@given(
    index=st.integers(0, 1000),
    message=st.from_regex(r"[A-Za-z0-9_\-]{1,30}", fullmatch=True),
)
def test_submit_failure_marks_failed_logs_and_writes_traceback(
    tmp_path, caplog, index, message
):
    """Submission failures transition to FAILED with rc -2, persist a traceback,
    and emit an error log naming the scheduler failure and stderr file."""
    base = str(tmp_path)

    class FailingScheduler(LocalScheduler):
        async def submit_job(self, job):
            raise RuntimeError(message)

    async def run():
        d = _tmpdir(base)
        try:
            scheduler = FailingScheduler(workdir=d)
            job = await scheduler.create_job(index, ["true"])
            caplog.clear()
            with caplog.at_level(logging.ERROR, logger="XQUTE"):
                await scheduler.submit_job_and_update_status(job)
            assert job._status == JobStatus.FAILED
            assert await job.get_rc() == -2
            stderr = await job.stderr_file.a_read_text()
            assert "RuntimeError" in stderr
            assert message in stderr
            assert "Traceback" in stderr
            errors = [
                r.getMessage()
                for r in caplog.records
                if r.levelno == logging.ERROR
                and "Failed to submit to scheduler" in r.getMessage()
            ]
            assert len(errors) == 1
            assert message in errors[0]
            assert str(job.stderr_file) in errors[0]
        finally:
            shutil.rmtree(d, ignore_errors=True)

    asyncio.run(run())


@settings(max_examples=20, deadline=None, database=None,
          suppress_health_check=[HealthCheck.function_scoped_fixture])
@given(
    inactive=st.lists(
        st.sampled_from(
            [JobStatus.INIT, JobStatus.QUEUED, JobStatus.KILLING,
             JobStatus.FINISHED, JobStatus.FAILED]
        ),
        max_size=3,
    ),
    more_active=st.lists(
        st.sampled_from([JobStatus.SUBMITTED, JobStatus.RUNNING]),
        min_size=1,
        max_size=3,
    ),
)
def test_kill_running_jobs_continues_after_one_failure(
    tmp_path, caplog, inactive, more_active
):
    """One failing kill does not strand the remaining active jobs."""
    base = str(tmp_path)

    class FlakyKillScheduler(LocalScheduler):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self.killed = []

        async def kill_job(self, job):
            if job.index == 0:
                raise RuntimeError("cancel failed")
            self.killed.append(job.index)

    async def run():
        d = _tmpdir(base)
        try:
            scheduler = FlakyKillScheduler(workdir=d)
            statuses = [JobStatus.SUBMITTED, *inactive, *more_active]
            jobs = []
            for idx, status in enumerate(statuses):
                job = await scheduler.create_job(idx, ["true"])
                await job.set_status(status, flush=False)
                job._status = status
                jobs.append(job)
            caplog.clear()
            with caplog.at_level(logging.WARNING, logger="XQUTE"):
                await scheduler.kill_running_jobs(jobs)

            active_after = [
                idx for idx, st_ in enumerate(statuses) if idx > 0
                and st_ in (JobStatus.SUBMITTED, JobStatus.RUNNING)
            ]
            assert scheduler.killed == active_after
            assert jobs[0]._status == JobStatus.KILLING
            for idx in active_after:
                assert jobs[idx]._status == JobStatus.FINISHED
            for idx, st_ in enumerate(statuses):
                if idx > 0 and st_ not in (JobStatus.SUBMITTED, JobStatus.RUNNING):
                    assert jobs[idx]._status == st_
            assert any(
                "Failed to kill running job" in r.getMessage()
                for r in caplog.records
            )
        finally:
            shutil.rmtree(d, ignore_errors=True)

    asyncio.run(run())


@settings(max_examples=20, deadline=None, database=None,
          suppress_health_check=[HealthCheck.function_scoped_fixture])
@given(
    initial=st.sampled_from([JobStatus.SUBMITTED, JobStatus.RUNNING]),
    index=st.integers(0, 1000),
)
def test_check_job_done_forced_failure_reports_terminal(tmp_path, initial, index):
    """A forced pre-run/running failure is reported as a terminal FAILED job
    (returns done) and records rc -3 instead of staying 'not done'."""
    base = str(tmp_path)

    class ForcedFailureScheduler(LocalScheduler):
        submitted_recheck_interval = 1

        async def job_fails_before_running(self, job):
            return True

        async def job_is_running(self, job):
            return False

    async def run():
        d = _tmpdir(base)
        try:
            scheduler = ForcedFailureScheduler(workdir=d, recheck_interval=1)
            job = await scheduler.create_job(index, ["true"])
            Path(os.fspath(job.status_file)).write_text(str(initial), encoding="utf-8")
            job._status = initial
            assert not await job.rc_file.a_is_file()

            done = await scheduler._check_job_done(job, polling_counter=0)
            assert done is True
            assert job._status == JobStatus.FAILED
            assert await job.get_rc() == -3
        finally:
            shutil.rmtree(d, ignore_errors=True)

    asyncio.run(run())


@settings(max_examples=25, deadline=None, database=None,
          suppress_health_check=[HealthCheck.function_scoped_fixture])
@given(
    initial_rc=st.booleans(),
    create_in_check=st.booleans(),
    rc_content=st.text(max_size=10),
    index=st.integers(0, 1000),
)
def test_check_job_done_running_false_negative_guarded_by_rc(
    tmp_path, initial_rc, create_in_check, rc_content, index
):
    """A RUNNING job that reports not-running is only failed when its rc file
    is still absent *after* job_is_running returns; an rc file appearing
    during the liveness check prevents a false-negative failure."""
    base = str(tmp_path)

    class NotRunningScheduler(LocalScheduler):
        async def job_is_running(self, job):
            rc_path = Path(os.fspath(job.rc_file))
            if create_in_check and not rc_path.exists():
                rc_path.write_text(rc_content, encoding="utf-8")
            return False

    async def run():
        d = _tmpdir(base)
        try:
            scheduler = NotRunningScheduler(workdir=d, recheck_interval=1)
            job = await scheduler.create_job(index, ["true"])
            Path(os.fspath(job.status_file)).write_text(
                str(JobStatus.RUNNING), encoding="utf-8"
            )
            job._status = JobStatus.RUNNING
            rc_path = Path(os.fspath(job.rc_file))
            if initial_rc:
                rc_path.write_text(rc_content, encoding="utf-8")

            done = await scheduler._check_job_done(job, polling_counter=0)
            if initial_rc or create_in_check:
                assert done is False
                assert job._status == JobStatus.RUNNING
            else:
                assert done is True
                assert job._status == JobStatus.FAILED
                assert await job.get_rc() == -3
        finally:
            shutil.rmtree(d, ignore_errors=True)

    asyncio.run(run())


@settings(**SETTINGS)
@given(
    cwd=st.one_of(
        st.none(),
        st.from_regex(r"/[A-Za-z0-9_\-/]{1,20}", fullmatch=True),
    ),
    index=st.integers(0, 1000),
    prefix=st.from_regex(r"[A-Za-z][A-Za-z0-9\-]{0,10}", fullmatch=True),
    tokens=st.lists(WORD, min_size=1, max_size=3),
)
def test_slurm_cwd_option_conditional(cwd, index, prefix, tokens):
    """Slurm emits --chdir only when cwd is defined and never mutates config."""
    workdir = SpecPath("/tmp/xqute_slurm_work")
    scheduler = SlurmScheduler(
        workdir=workdir,
        cwd=cwd,
        jobname_prefix=prefix,
        partition="general",
    )
    job = Job(index=index, cmd=tokens, workdir=workdir)
    shebang = scheduler.jobcmd_shebang(job)
    lines = shebang.splitlines()
    sha = hashlib.sha256(str(scheduler.workdir).encode()).hexdigest()[:8]
    assert lines[0] == "/bin/bash"
    assert f"#SBATCH --job-name={prefix}-{sha}-{index}" in lines
    assert "#SBATCH --partition=general" in lines
    chdir_lines = [line for line in lines if "--chdir=" in line]
    if cwd is None:
        assert chdir_lines == []
    else:
        assert chdir_lines == [f"#SBATCH --chdir={cwd}"]
    assert "job-name" not in scheduler.config
    assert "chdir" not in scheduler.config
