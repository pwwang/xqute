"""Property tests for Job metadata, environment, status and rc handling."""

from __future__ import annotations

import asyncio
import os
import shutil
import tempfile
from pathlib import Path

from hypothesis import HealthCheck, given, settings, strategies as st

from xqute.defaults import JobStatus
from xqute.job import Job
from xqute.path import SpecPath
from xqute.schedulers.local_scheduler import LocalScheduler

SETTINGS = dict(max_examples=50, deadline=None, database=None, suppress_health_check=[HealthCheck.function_scoped_fixture])
STATUS = st.sampled_from(
    [
        JobStatus.INIT,
        JobStatus.QUEUED,
        JobStatus.SUBMITTED,
        JobStatus.RUNNING,
        JobStatus.KILLING,
        JobStatus.FINISHED,
        JobStatus.FAILED,
    ]
)
SAFE_SEG = st.from_regex(r"[A-Za-z0-9_\-]{1,8}", fullmatch=True)
ENV_KEY = st.from_regex(r"[A-Za-z_][A-Za-z0-9_]{0,12}", fullmatch=True).filter(
    lambda k: not k.startswith("XQUTE_")
)
ENV_VAL = st.text(
    alphabet=st.characters(
        blacklist_categories=("Cs",), blacklist_characters="\x00"
    ),
    min_size=0,
    max_size=20,
)
CMD_TOKEN = st.from_regex(r"[A-Za-z0-9_.\-]{1,10}", fullmatch=True)


def _tmpdir(base: str) -> str:
    return tempfile.mkdtemp(dir=base, prefix="case-")


@settings(**SETTINGS)
@given(
    work_tail=st.lists(SAFE_SEG, min_size=0, max_size=3),
    mount_tail=st.lists(SAFE_SEG, min_size=0, max_size=3),
    index=st.integers(0, 1000),
    tokens=st.lists(CMD_TOKEN, min_size=1, max_size=4),
    envs=st.dictionaries(ENV_KEY, ENV_VAL, max_size=4),
)
def test_job_env_uses_mounted_paths_and_metadata(
    work_tail, mount_tail, index, tokens, envs
):
    """Job env vars expose mounted workdir/metadir paths, preserve user envs,
    and keep all metadata files under the indexed metadir."""
    local = "/work" + (("/" + "/".join(work_tail)) if work_tail else "")
    mounted = "/mnt/remote" + (("/" + "/".join(mount_tail)) if mount_tail else "")
    workdir = SpecPath(local, mounted=mounted)
    user_envs = dict(envs)

    job = Job(index=index, cmd=tokens, workdir=workdir, envs=user_envs)

    assert job.index == index
    assert job.cmd == tuple(map(str, tokens))
    for key, val in envs.items():
        assert job.envs[key] == val
    assert job.envs["XQUTE_JOB_INDEX"] == str(index)
    assert job.envs["XQUTE_METADIR"] == str(workdir.mounted)
    assert job.envs["XQUTE_JOB_METADIR"] == str(job.metadir.mounted)
    assert job.envs["XQUTE_METADIR"] == mounted
    assert job.envs["XQUTE_JOB_METADIR"] == f"{mounted}/{index}"

    assert str(job.metadir) == f"{local}/{index}"
    assert str(job.metadir.mounted) == f"{mounted}/{index}"
    for attr, name in [
        (job.stdout_file, "job.stdout"),
        (job.stderr_file, "job.stderr"),
        (job.status_file, "job.status"),
        (job.rc_file, "job.rc"),
        (job.jid_file, "job.jid"),
    ]:
        assert str(attr) == f"{local}/{index}/{name}"
        assert str(attr.mounted) == f"{mounted}/{index}/{name}"

    # A str command is shell-split into the same tuple form.
    job2 = Job(
        index=index,
        cmd=" ".join(tokens),
        workdir=SpecPath(local, mounted=mounted),
        envs=None,
    )
    assert job2.cmd == tuple(tokens)
    assert job2.envs["XQUTE_JOB_INDEX"] == str(index)


def test_job_metadata_with_cloud_workdir_preserves_mounted_paths():
    """Cloud workdirs produce cloud spec paths but mounted paths in envs."""
    workdir = SpecPath("gs://bucket/work", mounted="/mnt/cloud")
    job = Job(index=7, cmd=["true"], workdir=workdir)
    assert str(job.metadir) == "gs://bucket/work/7"
    assert job.envs["XQUTE_METADIR"] == "/mnt/cloud"
    assert job.envs["XQUTE_JOB_METADIR"] == "/mnt/cloud/7"


@settings(max_examples=25, deadline=None, database=None, suppress_health_check=[HealthCheck.function_scoped_fixture])
@given(
    statuses=st.lists(STATUS, max_size=8),
    initial=st.one_of(st.none(), STATUS, st.just("garbage")),
)
def test_job_status_flush_monotonic_and_atomic(tmp_path, statuses, initial):
    """Flushing status never downgrades a higher status already on disk, and
    leaves no temporary files behind."""
    base = str(tmp_path)

    async def run():
        d = _tmpdir(base)
        try:
            scheduler = LocalScheduler(workdir=d)
            job = await scheduler.create_job(0, ["true"])
            path = os.fspath(job.status_file)
            if initial == "garbage":
                Path(path).write_text("not-an-int", encoding="utf-8")
                expected = "garbage"
            elif initial is not None:
                Path(path).write_text(str(initial), encoding="utf-8")
                expected = initial
            else:
                expected = None

            prev = JobStatus.INIT
            for stat in statuses:
                await job.set_status(stat)
                if stat != prev:
                    prev = stat
                    if expected is None or expected == "garbage" or stat >= expected:
                        expected = stat
                if expected is None:
                    assert not Path(path).exists()
                elif expected == "garbage":
                    assert Path(path).read_text(encoding="utf-8") == "not-an-int"
                else:
                    assert int(Path(path).read_text(encoding="utf-8")) == expected
                leftovers = [
                    n for n in os.listdir(os.path.dirname(path))
                    if n.startswith(".job.status.")
                ]
                assert leftovers == []
            if statuses:
                assert job._status == statuses[-1]
            else:
                assert job._status == JobStatus.INIT
        finally:
            shutil.rmtree(d, ignore_errors=True)

    asyncio.run(run())


@settings(**SETTINGS)
@given(
    content=st.one_of(
        st.none(), st.integers(-9, 300).map(str), st.text(max_size=20)
    )
)
def test_job_rc_missing_or_corrupt_returns_sentinel(tmp_path, content):
    """A missing or unparsable rc file yields -9; valid integers round-trip."""
    base = str(tmp_path)

    async def run():
        d = _tmpdir(base)
        try:
            scheduler = LocalScheduler(workdir=d)
            job = await scheduler.create_job(0, ["true"])
            rc_path = Path(os.fspath(job.rc_file))
            if content is None:
                if rc_path.exists():
                    rc_path.unlink()
                assert await job.get_rc() == -9
            else:
                rc_path.write_text(content, encoding="utf-8")
                try:
                    expected = int(content)
                except (ValueError, TypeError):
                    expected = -9
                assert await job.get_rc() == expected

            for value in (-1, 0, 1, 255):
                await job.set_rc(value)
                assert await job.get_rc() == value
        finally:
            shutil.rmtree(d, ignore_errors=True)

    asyncio.run(run())


@settings(max_examples=25, deadline=None, database=None, suppress_health_check=[HealthCheck.function_scoped_fixture])
@given(
    status=st.sampled_from(
        [JobStatus.INIT, JobStatus.QUEUED, JobStatus.FINISHED, JobStatus.FAILED]
    ),
    disk=STATUS,
)
def test_job_get_status_refresh_skips_io_for_inactive(
    tmp_path, monkeypatch, status, disk
):
    """get_status(refresh=True) returns cached status without touching the
    filesystem when the job is not in an active state."""
    base = str(tmp_path)

    async def boom(*args, **kwargs):
        raise AssertionError("filesystem read attempted for inactive job")

    from xqute.path import SpecPath as SP
    monkeypatch.setattr(SP, "a_is_file", boom)
    monkeypatch.setattr(SP, "a_read_text", boom)

    async def run():
        d = _tmpdir(base)
        try:
            scheduler = LocalScheduler(workdir=d)
            job = await scheduler.create_job(0, ["true"])
            Path(os.fspath(job.status_file)).write_text(str(disk), encoding="utf-8")
            job._status = status
            assert await job.get_status(refresh=True) == status
            assert job._status == status
            assert await job.get_status(refresh=False) == status
        finally:
            shutil.rmtree(d, ignore_errors=True)

    asyncio.run(run())


@settings(max_examples=25, deadline=None, database=None, suppress_health_check=[HealthCheck.function_scoped_fixture])
@given(
    existing=st.lists(
        st.sampled_from(["stdout", "stderr", "status", "rc"]),
        unique=True,
        max_size=4,
    ),
    trial=st.integers(0, 5),
    contents=st.lists(st.text(max_size=12), min_size=4, max_size=4),
    retry=st.booleans(),
)
def test_job_clean_retry_moves_metadata_isolated(
    tmp_path, existing, trial, contents, retry
):
    """clean(retry=...) only affects its own metadata: retry moves existing
    files into the trial dir, non-retry deletes them, unrelated files and
    other jobs stay untouched."""
    base = str(tmp_path)

    async def run():
        d = _tmpdir(base)
        try:
            scheduler = LocalScheduler(workdir=d)
            job = await scheduler.create_job(0, ["true"])
            other = await scheduler.create_job(1, ["true"])
            job.trial_count = trial
            mapping = {
                "stdout": job.stdout_file,
                "stderr": job.stderr_file,
                "status": job.status_file,
                "rc": job.rc_file,
            }
            other_paths = [other.stdout_file, other.rc_file]
            for idx, p in enumerate(other_paths):
                Path(os.fspath(p)).write_text(f"other-{idx}", encoding="utf-8")
            unrelated = Path(os.fspath(job.metadir)) / "keep.me"
            unrelated.write_text("keep", encoding="utf-8")

            expected_content = {}
            for name, content in zip(
                ["stdout", "stderr", "status", "rc"], contents
            ):
                if name in existing:
                    p = Path(os.fspath(mapping[name]))
                    p.write_bytes(content.encode("utf-8"))
                    expected_content[name] = content

            await job.clean(retry=retry)

            if retry:
                trial_dir = Path(os.fspath(job.retry_dir)) / str(trial)
                for name in ["stdout", "stderr", "status", "rc"]:
                    orig = Path(os.fspath(mapping[name]))
                    moved = trial_dir / orig.name
                    if name in expected_content:
                        assert not orig.exists()
                        assert moved.read_bytes() == expected_content[name].encode("utf-8")
                    else:
                        assert not orig.exists()
                        assert not moved.exists()
                # Re-running clean(retry=True) must recreate the trial dir
                # without resurrecting old content.
                await job.clean(retry=True)
                for name in ["stdout", "stderr", "status", "rc"]:
                    orig = Path(os.fspath(mapping[name]))
                    assert not orig.exists()
            else:
                for name in ["stdout", "stderr", "status", "rc"]:
                    orig = Path(os.fspath(mapping[name]))
                    assert not orig.exists()

            assert unrelated.read_text(encoding="utf-8") == "keep"
            for idx, p in enumerate(other_paths):
                assert Path(os.fspath(p)).read_text(encoding="utf-8") == f"other-{idx}"
        finally:
            shutil.rmtree(d, ignore_errors=True)

    asyncio.run(run())
