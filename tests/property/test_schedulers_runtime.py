"""Property tests for local/container/SSH runtime behaviour."""
from __future__ import annotations

import asyncio
import os
import shutil
import sys
import tempfile
from pathlib import Path

from hypothesis import HealthCheck, given, settings, strategies as st

from xqute.defaults import JobStatus
from xqute.job import Job
from xqute.path import SpecPath
from xqute.schedulers.local_scheduler import LocalScheduler
from xqute.schedulers.ssh_scheduler.client import SSHClient
from xqute.schedulers.ssh_scheduler.scheduler import SshScheduler

SETTINGS = dict(
    max_examples=50,
    deadline=None,
    database=None,
    suppress_health_check=[HealthCheck.function_scoped_fixture],
)
WORD = st.from_regex(r"[A-Za-z0-9_.\-]{1,12}", fullmatch=True)
SERVER = st.from_regex(r"[A-Za-z0-9_.\-]{1,12}", fullmatch=True)
JID_TEXT = st.one_of(
    st.none(),
    st.sampled_from(["", "0", "1", "-5", "not-a-jid", "  42  "]),
    st.text(
        alphabet=st.characters(
            blacklist_categories=("Cs",), blacklist_characters="\x00/@"
        ),
        min_size=0,
        max_size=15,
    ),
)


def _tmpdir(base: str) -> str:
    return tempfile.mkdtemp(dir=base, prefix="case-")


def test_local_job_fails_before_running_predicate(tmp_path, monkeypatch):
    """A local job fails before running iff its jid is a dead positive pid
    and its status never reached RUNNING."""
    import xqute.schedulers.local_scheduler as lm

    holder = {}

    monkeypatch.setattr(lm, "_pid_exists", lambda pid: holder["alive"])
    base = str(tmp_path)

    @settings(**SETTINGS)
    @given(
        jid=st.one_of(
            st.none(),
            st.sampled_from(["", "0", "-1", "abc", "12345", "999999"]),
        ),
        alive=st.booleans(),
        status=st.one_of(
            st.none(),
            st.sampled_from(
                [
                    JobStatus.INIT,
                    JobStatus.QUEUED,
                    JobStatus.SUBMITTED,
                    JobStatus.RUNNING,
                    JobStatus.KILLING,
                    JobStatus.FINISHED,
                    JobStatus.FAILED,
                ]
            ),
        ),
    )
    def check(jid, alive, status):
        holder["alive"] = alive

        async def run():
            d = _tmpdir(base)
            try:
                scheduler = LocalScheduler(workdir=d)
                job = await scheduler.create_job(0, ["true"])
                if jid is not None:
                    await job.set_jid(jid)
                if status is not None:
                    Path(os.fspath(job.status_file)).write_text(
                        str(status), encoding="utf-8"
                    )
                expected = False
                if jid is not None and not alive:
                    try:
                        jid_int = int(jid)
                    except (ValueError, TypeError):
                        jid_int = 0
                    if jid_int > 0:
                        expected = status is None or status < JobStatus.RUNNING
                result = await scheduler.job_fails_before_running(job)
                assert result is expected
            finally:
                shutil.rmtree(d, ignore_errors=True)

        asyncio.run(run())

    check()


def test_local_submit_failure_reports_and_cleans_up(tmp_path, monkeypatch):
    """An immediately failing local submit raises a descriptive RuntimeError,
    forgets the process, and includes rc/stderr/index."""
    import xqute.schedulers.local_scheduler as lm

    holder = {}
    monkeypatch.setattr(lm.LocalScheduler, "SUBMIT_JOB_SLEEP", 0)

    class FakeStream:
        def __init__(self, data):
            self.data = data

        async def read(self):
            return self.data

    class FakeProc:
        def __init__(self, pid, rc, err):
            self.pid = pid
            self.returncode = rc
            self.stdout = FakeStream(err)
            self._transport = None

    async def fake_exec(*args, **kwargs):
        return holder["proc"]

    monkeypatch.setattr(lm.asyncio, "create_subprocess_exec", fake_exec)
    base = str(tmp_path)

    @settings(**SETTINGS)
    @given(
        index=st.integers(0, 1000),
        rc=st.one_of(st.integers(1, 255), st.integers(-9, -1)),
        stderr=st.from_regex(r"[A-Za-z0-9 _.\-]{1,40}", fullmatch=True),
    )
    def check(index, rc, stderr):
        enc = stderr.encode("utf-8")
        holder["proc"] = FakeProc(1000 + index, rc, enc)

        async def run():
            d = _tmpdir(base)
            try:
                scheduler = LocalScheduler(workdir=d)
                job = await scheduler.create_job(index, ["true"])
                try:
                    await scheduler.submit_job(job)
                except RuntimeError as exc:
                    text = str(exc)
                    assert f"#{index}" in text
                    assert str(rc) in text
                    assert stderr in text
                    assert "Failed to submit job" in text
                else:
                    raise AssertionError("immediate submit failure was not raised")
                assert scheduler._processes == {}
                assert not Path(os.fspath(job.stdout_file)).exists()
            finally:
                shutil.rmtree(d, ignore_errors=True)

        asyncio.run(run())

    check()


def test_local_cleanup_keeps_running_child_and_closes_exited(tmp_path, monkeypatch):
    """cleanup closes transports only for exited children, leaving still
    running children alive, and forgets all tracked processes."""
    import xqute.schedulers.local_scheduler as lm

    closed = []
    monkeypatch.setattr(lm, "close_subprocess", lambda proc: closed.append(proc.pid))
    base = str(tmp_path)

    class FakeProc:
        def __init__(self, pid, returncode):
            self.pid = pid
            self.returncode = returncode

        async def wait(self):
            return self.returncode

    @settings(**SETTINGS)
    @given(exited=st.lists(st.booleans(), min_size=1, max_size=4))
    def check(exited):
        closed.clear()

        async def run():
            d = _tmpdir(base)
            try:
                scheduler = LocalScheduler(workdir=d)
                procs = {}
                for i, is_exited in enumerate(exited):
                    procs[i] = FakeProc(5000 + i, 0 if is_exited else None)
                scheduler._processes = dict(procs)
                await scheduler.cleanup()
                expected_closed = [
                    5000 + i for i, is_exited in enumerate(exited) if is_exited
                ]
                assert sorted(closed) == sorted(expected_closed)
                assert scheduler._processes == {}
            finally:
                shutil.rmtree(d, ignore_errors=True)

        asyncio.run(run())

    check()


def test_container_submit_tracks_process_and_closes_on_exit(tmp_path, monkeypatch):
    """ContainerScheduler tracks a still-running submission process and closes
    its transport once the child exits."""
    import xqute.schedulers.local_scheduler as lm
    from xqute.schedulers.container_scheduler import ContainerScheduler

    closed = []
    holder = {}
    monkeypatch.setattr(lm, "close_subprocess", lambda proc: closed.append(proc.pid))
    monkeypatch.setattr(ContainerScheduler, "SUBMIT_JOB_SLEEP", 0)

    class FakeProc:
        def __init__(self, pid):
            self.pid = pid
            self.returncode = None
            self.event = asyncio.Event()
            self._transport = None

        async def wait(self):
            if self.returncode is None:
                await self.event.wait()
            return self.returncode

    async def fake_exec(*args, **kwargs):
        return holder["proc"]

    monkeypatch.setattr(lm.asyncio, "create_subprocess_exec", fake_exec)
    base = str(tmp_path)

    async def run():
        d = _tmpdir(base)
        try:
            proc = FakeProc(9001)
            holder["proc"] = proc
            scheduler = ContainerScheduler(
                bin=sys.executable,
                image="example/img",
                workdir=d,
            )
            job = await scheduler.create_job(0, ["true"])
            pid = await scheduler.submit_job(job)
            assert pid == 9001
            assert scheduler._processes[0] is proc
            watchers = list(scheduler._watchers)
            assert watchers

            proc.returncode = 0
            proc.event.set()
            await asyncio.wait_for(asyncio.gather(*watchers), timeout=1.0)
            await asyncio.sleep(0)
            assert 0 not in scheduler._processes
            assert 9001 in closed
            assert scheduler._watchers == set()
        finally:
            shutil.rmtree(d, ignore_errors=True)

    asyncio.run(run())


def test_ssh_job_is_running_handles_invalid_or_foreign_jid(tmp_path):
    """SshScheduler.job_is_running returns False (never raises) for missing,
    malformed or foreign-server jids, and delegates valid jids."""
    base = str(tmp_path)

    class FakeServer:
        def __init__(self, alive):
            self.alive = alive
            self.calls = []

        async def is_running(self, pid):
            self.calls.append(pid)
            return self.alive

        async def disconnect(self):
            return None

    @settings(max_examples=50, deadline=None, database=None)
    @given(
        pid=WORD,
        alive=st.booleans(),
        kind=st.sampled_from(
            ["missing", "empty", "valid", "malformed", "foreign", "padded"]
        ),
    )
    def check(pid, alive, kind):
        async def run():
            d = _tmpdir(base)
            try:
                scheduler = SshScheduler(
                    workdir=d,
                    servers={"myserver": {"ctrl_dir": d}},
                )
                server_name = next(iter(scheduler.servers))
                fake = FakeServer(alive)
                scheduler.servers = {server_name: fake}
                job = await scheduler.create_job(0, ["true"])
                if kind == "missing":
                    expected = False
                elif kind == "empty":
                    await job.set_jid("")
                    expected = False
                elif kind == "valid":
                    await job.set_jid(f"{pid}@{server_name}")
                    expected = alive
                elif kind == "padded":
                    await job.set_jid(f"  {pid}@{server_name}  ")
                    expected = alive
                elif kind == "malformed":
                    await job.set_jid(f"{pid}-no-at-sign")
                    expected = False
                else:
                    await job.set_jid(f"{pid}@other:22")
                    expected = False
                result = await scheduler.job_is_running(job)
                assert result is expected
                if expected:
                    assert fake.calls == [pid]
            finally:
                shutil.rmtree(d, ignore_errors=True)

        asyncio.run(run())

    check()


def test_ssh_client_connect_uses_control_master_auto(tmp_path, monkeypatch):
    """SSHClient.connect builds a ControlMaster=auto command, creates the
    control socket, and skips reconnecting when connected."""
    import xqute.schedulers.ssh_scheduler.client as cm

    calls = []
    holder = {}

    class FakeProc:
        def __init__(self, rc):
            self.returncode = rc
            self._transport = None

        async def wait(self):
            return self.returncode

    async def fake_exec(*args, **kwargs):
        calls.append(list(args))
        client = holder.get("client")
        if client is not None:
            os.makedirs(os.path.dirname(os.fspath(client.ctrl_file)), exist_ok=True)
            Path(os.fspath(client.ctrl_file)).write_text("", encoding="utf-8")
        return FakeProc(0)

    monkeypatch.setattr(cm.asyncio, "create_subprocess_exec", fake_exec)
    base = str(tmp_path)

    @settings(**SETTINGS)
    @given(
        server=SERVER,
        port=st.one_of(st.none(), st.integers(1, 65535)),
        user=st.one_of(st.none(), SERVER),
        keyfile=st.one_of(st.none(), WORD),
    )
    def check(server, port, user, keyfile):
        calls.clear()

        async def run():
            d = _tmpdir(base)
            try:
                client = SSHClient(
                    ssh="ssh",
                    server=server,
                    port=port,
                    user=user,
                    keyfile=keyfile,
                    ctrl_dir=d,
                )
                holder["client"] = client
                await client.connect()
                await client.connect()
                assert len(calls) == 1
                argv = calls[0]
                assert "-o" in argv
                assert "ControlMaster=auto" in argv
                assert any(a.startswith("ControlPath=") for a in argv)
                assert any(a.startswith("ControlPersist=") for a in argv)
                if port:
                    assert "-p" in argv and str(port) in argv
                if keyfile:
                    assert "-i" in argv and keyfile in argv
                if user:
                    assert f"{user}@{server}" in argv
                else:
                    assert server in argv
                assert argv[-1] == "true"
            finally:
                shutil.rmtree(d, ignore_errors=True)

        asyncio.run(run())

    check()
