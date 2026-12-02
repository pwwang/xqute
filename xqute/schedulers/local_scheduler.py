"""The scheduler to run jobs locally"""

from __future__ import annotations

import asyncio
import os
import shlex
import signal
from typing import Any, List

from panpath import LocalPath

from ..defaults import JobStatus
from ..job import Job
from ..scheduler import Scheduler
from ..utils import close_subprocess


def _pid_exists(pid: int) -> bool:
    """Check if a process with a given pid exists"""
    try:
        os.kill(pid, 0)
    except Exception:  # pragma: no cover
        return False
    return True


class LocalScheduler(Scheduler):
    """The local scheduler

    Attributes:
        name: The name of the scheduler
        job_class: The job class
    """

    __slots__ = ("_watchers", "_processes")

    name = "local"
    SUBMIT_JOB_SLEEP = 0.1
    KILL_REAP_TIMEOUT = 5.0
    CLEANUP_REAP_GRACE = 0.5

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._watchers: set[asyncio.Task[Any]] = set()
        self._processes: dict[int, asyncio.subprocess.Process] = {}

    async def _watch_child(self, job: Job, proc: asyncio.subprocess.Process) -> None:
        """Wait for a child process to exit and wake the scheduler loop."""
        try:
            await proc.wait()
        finally:
            # Cancelling proc.wait() leaves a running child alive. Closing
            # its transport would SIGKILL the job, so only close transports
            # whose child has actually exited.
            if proc.returncode is not None:
                close_subprocess(proc)
                self._processes.pop(job.index, None)
            self._notify()

    def _start_watcher(self, job: Job, proc: asyncio.subprocess.Process) -> None:
        task = asyncio.create_task(self._watch_child(job, proc))
        self._watchers.add(task)
        task.add_done_callback(self._watchers.discard)

    async def cleanup(self) -> None:
        """Cancel and await any remaining child watcher tasks."""
        watchers = list(self._watchers)
        for task in watchers:
            task.cancel()
        self._watchers.clear()

        # Close only transports whose children have already exited. Closing a
        # running child's transport kills it. This must stay before the first
        # await so completed children are released even if cleanup is
        # cancelled while gathering the watchers.
        for index, proc in list(self._processes.items()):
            if proc.returncode is not None:
                close_subprocess(proc)
                self._processes.pop(index, None)

        if watchers:
            await asyncio.gather(*watchers, return_exceptions=True)

        # A child that exited microseconds before shutdown may not have been
        # reaped yet, so returncode is still None even though it is gone. Give
        # those one shared bounded chance to be reaped, so their transports are
        # closed instead of being left to GC after the event loop is closed.
        # wait() never kills: a live child simply keeps its transport.
        pending = [
            proc for proc in self._processes.values() if proc.returncode is None
        ]
        if pending:
            waiters = [asyncio.ensure_future(proc.wait()) for proc in pending]
            await asyncio.wait(waiters, timeout=self.CLEANUP_REAP_GRACE)
            for waiter in waiters:
                waiter.cancel()
            await asyncio.gather(*waiters, return_exceptions=True)

        # Watchers have already closed and forgotten the children that
        # exited. Close anything that exited during the grace period, and
        # forget the rest without closing them: a still-running child keeps
        # its transport (as on master) rather than being killed. That is also
        # what happens if cleanup is cancelled during the grace. Do not
        # "simplify" this into closing every transport.
        for index, proc in list(self._processes.items()):
            if proc.returncode is not None:
                close_subprocess(proc)
            self._processes.pop(index, None)

    async def kill_running_jobs(self, jobs: List[Job]):
        await super().kill_running_jobs(jobs)
        for index, proc in list(self._processes.items()):
            if proc.returncode is None:
                # proc is the wrapper and the session leader, so its pid is
                # also the process group id. Kill the group so the real
                # command (a child of the wrapper) is not left orphaned.
                try:
                    os.killpg(proc.pid, signal.SIGKILL)
                except (ProcessLookupError, PermissionError):
                    try:
                        proc.kill()
                    except ProcessLookupError:
                        pass
                try:
                    await asyncio.wait_for(proc.wait(), self.KILL_REAP_TIMEOUT)
                except (asyncio.TimeoutError, ProcessLookupError):
                    pass
            close_subprocess(proc)
            self._processes.pop(index, None)
        await self.cleanup()

    async def transition_job_status(
        self,
        job: Job,
        new_status: int,
        *args,
        **kwargs,
    ):
        await super().transition_job_status(job, new_status, *args, **kwargs)
        if new_status == JobStatus.SUBMITTED:
            # A fast child may have exited during SUBMIT_JOB_SLEEP or set_jid
            # before job._status reached SUBMITTED, so its _watch_child wakeup
            # fired while check_all_done still skipped this job.
            self._notify()

    async def prefetch_statuses(
        self,
        jobs: List[Job],
        polling_counter: int = 0,
    ) -> dict[int, int] | None:
        """Read all active local job.status files in a single thread hop."""
        active = [
            job
            for job in jobs
            if job._status
            in (JobStatus.SUBMITTED, JobStatus.RUNNING, JobStatus.KILLING)
        ]
        if not active:
            return None

        targets: list[tuple[int, str]] = []
        for job in active:
            status_file = job.status_file
            # Fall back to the base per-job path if any active job uses a
            # non-local path (e.g. a cloud workdir on LocalScheduler).
            if not isinstance(status_file, LocalPath):
                return None
            targets.append((job.index, os.fspath(status_file)))

        def _read_all() -> dict[int, int]:
            result: dict[int, int] = {}
            for index, path in targets:
                try:
                    with open(path, "r", encoding="utf-8") as f:
                        result[index] = int(f.read())
                except (OSError, ValueError, TypeError):
                    pass
            return result

        return await asyncio.to_thread(_read_all)

    async def submit_job(self, job: Job) -> int:
        """Submit a job locally

        Args:
            job: The job

        Returns:
            The process id
        """
        job_script = await self.wrapped_job_script(job)
        wrapt_script_path = await job_script.get_fspath()
        # In case the process exits very quickly
        if not await job.jid_file.a_exists():
            await job.jid_file.a_write_text("0")

        proc = await asyncio.create_subprocess_exec(
            *shlex.split(self.jobcmd_shebang(job)),
            wrapt_script_path,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.STDOUT,
            start_new_session=True,
            # Changing the working directory here may cause wrapped_job_script to fail
            # to be found, so we don't set cwd here.
            # The cwd is changed in the wrapper script instead.
            # cwd=self.cwd
        )
        self._processes[job.index] = proc

        # wait for a while to make sure the process is running
        # this is to avoid the real command is not run when proc is recycled too early
        # this happens for python < 3.12
        await asyncio.sleep(self.SUBMIT_JOB_SLEEP)

        if await job.stdout_file.a_exists():  # pragma: no cover
            # job submitted successfully and already started very soon
            self._start_watcher(job, proc)
            return proc.pid

        if proc.returncode is not None and proc.returncode != 0:
            # The process has already finished and no stdout/stderr files are
            # generated
            # Something went wrong with the wrapper script?
            stderr = await proc.stdout.read()  # type: ignore
            self._processes.pop(job.index, None)
            close_subprocess(proc)
            raise RuntimeError(
                f"Failed to submit job #{job.index} (rc={proc.returncode}): "
                f"{stderr.decode()}\n"
                f"Command: {self.jobcmd_shebang(job)} "
                f"{wrapt_script_path}\n"
            )

        # don't await for the results, as this will run the real command
        self._start_watcher(job, proc)
        return proc.pid

    async def kill_job(self, job: Job):
        """Kill a job asynchronously

        Args:
            job: The job
        """
        try:
            os.killpg(int(await job.get_jid()), 9)  # type: ignore
        except Exception:  # pragma: no cover
            pass

    async def job_is_running(self, job: Job) -> bool:
        """Tell if a job is really running, not only the job.jid_file

        In case where the jid file is not cleaned when job is done.

        Args:
            job: The job

        Returns:
            True if it is, otherwise False
        """
        try:
            jid = int((await job.jid_file.a_read_text()).strip())
        except (ValueError, TypeError, FileNotFoundError):
            return False

        if jid <= 0:
            return False

        return _pid_exists(jid)

    async def job_fails_before_running(self, job: Job) -> bool:
        """Check if the job fails before running.

        The wrapped script is executed as a local process. If the process
        is already dead but the job is still SUBMITTED (i.e. the wrapped
        script never wrote the RUNNING status), the job must have failed
        before running, e.g. the wrapper script crashed at startup.

        Args:
            job: The job

        Returns:
            True if the job fails before running, otherwise False.
        """
        jid = await job.get_jid()
        if jid is None:
            return False

        try:
            jid_int = int(jid)
        except (ValueError, TypeError):
            return False

        if jid_int <= 0 or _pid_exists(jid_int):
            return False

        # The process is dead. Check the status file: if it was never
        # updated beyond SUBMITTED (i.e. the wrapped script never wrote
        # RUNNING), the job must have failed before running.
        try:
            status = int(await job.status_file.a_read_text())
        except (FileNotFoundError, ValueError, TypeError):
            return True

        return status < JobStatus.RUNNING
