"""Property tests for mount sanitization, container post_init and Xqute pause."""

from __future__ import annotations

import asyncio
import os
import shutil
import sys
import tempfile

from hypothesis import HealthCheck, given, settings, strategies as st

from xqute.job import Job
from xqute.path import SpecPath
from xqute.schedulers.container_scheduler import ContainerScheduler
from xqute.utils import sanitize_mounts
from xqute.xqute import Xqute

SETTINGS = dict(
    max_examples=50,
    deadline=None,
    database=None,
    suppress_health_check=[HealthCheck.function_scoped_fixture],
)
NAME = st.from_regex(r"[A-Za-z0-9_.\-]{1,10}", fullmatch=True)


def _tmpdir(base: str) -> str:
    return tempfile.mkdtemp(dir=base, prefix="case-")


@settings(max_examples=30, deadline=None, database=None)
@given(
    mounts_data=st.lists(
        st.tuples(NAME, NAME, st.sampled_from([None, "ro", "rw"])),
        min_size=1,
        max_size=3,
    ),
    duplicate=st.booleans(),
    drive=st.sampled_from(["C:/data", r"C:\data"]),
    mode=st.sampled_from([None, "ro", "rw"]),
)
def test_sanitize_mounts_modes_dedupe_and_validation(
    mounts_data, duplicate, drive, mode
):
    """Mounts preserve order/modes, dedupe exact repeats, handle drive letters
    without treating them as modes, keep nested unrelated hosts, and reject
    invalid/conflicting forms."""
    specs = []
    expected = []
    expected_modes = {}
    for i, (host_part, target_part, mount_mode) in enumerate(mounts_data):
        host = f"/host/{host_part}_{i}"
        target = f"/mnt/{target_part}_{i}"
        spec = f"{host}:{target}"
        if mount_mode:
            spec += f":{mount_mode}"
        specs.append(spec)
        expected.append((host, target))
        if mount_mode:
            expected_modes[target] = mount_mode
    if duplicate:
        specs.append(specs[0])

    async def check():
        modes = {}
        mounts, named = await sanitize_mounts(specs, "/root", mount_modes=modes)
        assert named == {}
        assert [(str(h), str(m)) for h, m in mounts] == expected
        assert {str(k): v for k, v in modes.items()} == expected_modes

        drive_spec = f"{drive}:/mnt/drive"
        if mode:
            drive_spec += f":{mode}"
        d_modes = {}
        drive_mounts, _ = await sanitize_mounts(
            drive_spec, "/root", mount_modes=d_modes
        )
        assert [(str(h), str(m)) for h, m in drive_mounts] == [
            (drive, "/mnt/drive")
        ]
        assert {str(k): v for k, v in d_modes.items()} == (
            {"/mnt/drive": mode} if mode else {}
        )

        nested, _ = await sanitize_mounts(
            ["/data:/mnt/data", "/other:/mnt/data/sub"], "/root"
        )
        assert [(str(h), str(m)) for h, m in nested] == [
            ("/data", "/mnt/data"),
            ("/other", "/mnt/data/sub"),
        ]

        try:
            await sanitize_mounts(["/a:/mnt/a:bad"], "/root")
        except ValueError:
            pass
        else:
            raise AssertionError("invalid mode accepted")
        try:
            await sanitize_mounts(["/a:/mnt/a:ro", "/b:/mnt/a:rw"], "/root")
        except ValueError:
            pass
        else:
            raise AssertionError("conflicting duplicate mount accepted")

    asyncio.run(check())


@settings(max_examples=20, deadline=None, database=None,
          suppress_health_check=[HealthCheck.function_scoped_fixture])
@given(
    mounts_data=st.lists(
        st.tuples(NAME, st.sampled_from([None, "ro", "rw"])),
        min_size=1,
        max_size=3,
    ),
    repeats=st.integers(1, 3),
    workdir=NAME,
)
def test_container_post_init_idempotent_and_volumes(
    tmp_path, mounts_data, repeats, workdir
):
    """Repeated ContainerScheduler.post_init yields identical volumes with
    each mount and its mode preserved once; docker args include them."""
    base = str(tmp_path)

    async def check():
        d = _tmpdir(base)
        try:
            specs = []
            expected_vols = []
            for i, (target_part, mode) in enumerate(mounts_data):
                host = f"/host/{target_part}_{i}"
                target = f"/mnt/{target_part}_{i}"
                spec = f"{host}:{target}"
                vol = spec
                if mode:
                    spec += f":{mode}"
                    vol += f":{mode}"
                specs.append(spec)
                expected_vols.append(vol)
            scheduler = ContainerScheduler(
                bin=sys.executable,
                image="example/image:tag",
                workdir=f"{workdir}_{repeats}",
                volumes=specs,
            )
            previous = None
            for _ in range(repeats):
                await scheduler.post_init()
                current = list(scheduler.volumes)
                if previous is not None:
                    assert current == previous
                previous = current
            for vol in expected_vols:
                assert scheduler.volumes.count(vol) == 1
            job = Job(index=0, cmd=["true"], workdir=scheduler.workdir)
            shebang = scheduler.jobcmd_shebang(job)
            for vol in scheduler.volumes:
                assert f"-v {vol}" in shebang
        finally:
            shutil.rmtree(d, ignore_errors=True)

    asyncio.run(check())


@settings(max_examples=30, deadline=None, database=None)
@given(
    mode=st.sampled_from(["preset", "nonpositive", "concurrent"]),
    seconds=st.integers(10, 1000),
)
def test_xqute_pause_preserves_pending_wakeup(mode, seconds):
    """A wakeup signalled before or during _pause is consumed rather than
    lost; nonpositive pauses return immediately."""

    async def check():
        xqute = Xqute.__new__(Xqute)
        xqute._wake = asyncio.Event()
        ev = xqute._wake
        if mode == "preset":
            ev.set()
            await asyncio.wait_for(xqute._pause(seconds), timeout=0.5)
            assert not ev.is_set()
        elif mode == "nonpositive":
            ev.clear()
            await asyncio.wait_for(xqute._pause(-seconds), timeout=0.5)
            assert not ev.is_set()
        else:
            task = asyncio.create_task(xqute._pause(seconds))
            asyncio.get_running_loop().call_soon(ev.set)
            await asyncio.wait_for(task, timeout=1.0)
            assert not ev.is_set()

    asyncio.run(check())
