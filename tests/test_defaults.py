"""Import-time defaults work as expected on POSIX systems."""

from __future__ import annotations

import os
import subprocess  # nosec B404
import sys

import pytest


def run_python(code: str, env: dict[str, str] | None = None) -> str:
    result = subprocess.run(  # nosec B603
        [sys.executable, "-c", code],
        env=env,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr
    return result.stdout.strip()


def test_import_with_uvloop_installs_its_policy():
    output = run_python(
        """
import asyncio
import xqute
import uvloop

policy = asyncio.get_event_loop_policy()
assert isinstance(policy, uvloop.EventLoopPolicy)
print(type(policy))
"""
    )
    assert "uvloop" in output


@pytest.mark.parametrize("user", [None, "", "example-user"])
def test_cloud_cache_user_fallback_preserves_posix_behavior(user):
    env = os.environ.copy()
    if user is None:
        env.pop("USER", None)
        suffix = f"u{os.getuid()}"
    else:
        env["USER"] = user
        suffix = user
    output = run_python(
        """
from xqute.defaults import DEFAULT_CLOUD_FSPATH
print(DEFAULT_CLOUD_FSPATH)
""",
        env,
    )
    assert output == os.path.join(os.sep, "tmp", f"xqute_cloud_cache_{suffix}")
