"""Import-time defaults work with and without platform-specific facilities."""

from __future__ import annotations

import importlib.util
import os
import subprocess
import sys

import pytest


def run_python(code: str, env: dict[str, str] | None = None) -> str:
    result = subprocess.run(
        [sys.executable, "-c", code],
        env=env,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr
    return result.stdout.strip()


def test_import_without_uvloop_keeps_default_policy():
    output = run_python(
        """
import asyncio
import sys

policy = asyncio.get_event_loop_policy()
sys.modules["uvloop"] = None
import xqute
assert asyncio.get_event_loop_policy() is policy
print(type(policy))
"""
    )
    assert "EventLoopPolicy" in output


@pytest.mark.parametrize(
    "error",
    [
        'ImportError("broken uvloop")',
        'ModuleNotFoundError("broken uvloop", name="uvloop.loop")',
    ],
)
def test_broken_uvloop_import_is_not_silently_ignored(error):
    output = run_python(
        f"""
import builtins

original_import = builtins.__import__
def broken_import(name, *args, **kwargs):
    if name == "uvloop":
        raise {error}
    return original_import(name, *args, **kwargs)
builtins.__import__ = broken_import
try:
    import xqute
except ImportError as exc:
    assert str(exc) == "broken uvloop"
    print("broken uvloop import propagated")
else:
    raise AssertionError("broken uvloop import was silently ignored")
"""
    )
    assert output == "broken uvloop import propagated"


def test_import_without_getuid_uses_windows_username():
    env = os.environ.copy()
    env.pop("USER", None)
    env["USERNAME"] = "WindowsUser"
    output = run_python(
        """
import os

if hasattr(os, "getuid"):
    del os.getuid
import xqute
from xqute.defaults import DEFAULT_CLOUD_FSPATH
assert DEFAULT_CLOUD_FSPATH == "/tmp/xqute_cloud_cache_WindowsUser"
print(DEFAULT_CLOUD_FSPATH)
""",
        env,
    )
    assert output == "/tmp/xqute_cloud_cache_WindowsUser"


def test_import_with_uvloop_installs_its_policy():
    if importlib.util.find_spec("uvloop") is None:
        pytest.skip("uvloop is not installed on this platform")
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
    if not hasattr(os, "getuid"):
        pytest.skip("POSIX uid is unavailable")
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
    assert output == f"/tmp/xqute_cloud_cache_{suffix}"
