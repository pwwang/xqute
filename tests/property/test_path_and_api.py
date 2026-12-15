"""Property tests for SpecPath, cloud fspath defaults and public exports."""

from __future__ import annotations

import asyncio
import os
import subprocess
import sys
from pathlib import Path

from hypothesis import given, settings, strategies as st
from panpath import PanPath

from xqute.path import (
    MountedLocalPath,
    SpecLocalPath,
    SpecPath,
)

SETTINGS = dict(max_examples=50, deadline=None, database=None)
SEG = st.from_regex(r"[A-Za-z0-9_\-]{1,8}", fullmatch=True)
LOCAL_SEG = st.from_regex(r"[A-Za-z0-9._\-é ]{1,8}", fullmatch=True).filter(
    lambda s: s.strip() and s not in (".", "..")
)


def _local_path(segments: list[str], root: str = "/") -> str:
    return root + "/".join(segments)


@settings(**SETTINGS)
@given(
    tail=st.lists(LOCAL_SEG, min_size=1, max_size=4),
    mounted_tail=st.lists(LOCAL_SEG, min_size=1, max_size=4),
    use_mount=st.booleans(),
)
def test_specpath_never_mounted_is_self_mounted_hashable(tail, mounted_tail, use_mount):
    """A directly-constructed SpecPath is its own mounted path and remains
    hashable/repr-able; derived paths preserve the mounted relationship."""
    path = _local_path(tail)
    mounted = _local_path(mounted_tail, "/mnt/") if use_mount else None

    direct = SpecLocalPath(path)
    assert direct._mounted is None
    mounted_obj = direct.mounted
    assert isinstance(mounted_obj, MountedLocalPath)
    assert str(mounted_obj) == str(direct) == path
    assert mounted_obj.is_mounted() is False
    assert "SpecLocalPath(" in repr(direct)
    assert len({direct, SpecPath(path)}) == 1
    assert hash(direct) == hash(SpecPath(path))

    child = direct / "child"
    assert str(child) == str(Path(path) / "child")
    assert child.mounted == child
    assert child._mounted is not None
    assert hash(child) is not None

    renamed = direct.with_name("renamed.txt")
    assert renamed.name == "renamed.txt"
    assert str(renamed.mounted) == str(renamed)
    suffixed = direct.with_suffix(".py")
    assert suffixed.suffix == ".py"
    assert suffixed.mounted == suffixed
    parent = direct.parent
    assert parent.mounted == parent

    if mounted is not None:
        spec = SpecPath(path, mounted=mounted)
        assert str(spec) == path
        assert str(spec.mounted) == mounted
        child_spec = spec / "x"
        assert str(child_spec.mounted) == str(PanPath(mounted) / "x")
        assert str(spec.with_name("y.txt").mounted) == str(
            Path(mounted).with_name("y.txt")
        )
        assert str(spec.parent.mounted) == str(Path(mounted).parent)


@settings(max_examples=4, deadline=None, database=None)
@given(user=st.sampled_from([None, "", "alice", "user-ü"]))
def test_cloud_fspath_default_includes_username(user):
    """The default cloud cache root includes USER (or uid fallback) and can be
    imported cleanly in a fresh interpreter."""
    env = os.environ.copy()
    if user is None:
        env.pop("USER", None)
        suffix = f"u{os.getuid()}"
    else:
        env["USER"] = user
        suffix = user
    repo_root = str(Path(__file__).resolve().parents[2])
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            "from xqute.defaults import DEFAULT_CLOUD_FSPATH;"
            "print(DEFAULT_CLOUD_FSPATH)",
        ],
        cwd=repo_root,
        env=env,
        capture_output=True,
        text=True,
        timeout=20,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == os.path.join(
        os.sep, "tmp", f"xqute_cloud_cache_{suffix}"
    )


def test_public_api_exports_status_and_strategy():
    """JobStatus and JobErrorStrategy are importable from xqute and listed in
    __all__ for wildcard imports."""
    import xqute

    for name in ("JobStatus", "JobErrorStrategy"):
        assert name in xqute.__all__
        assert getattr(xqute, name) is not None
