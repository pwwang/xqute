"""A subclass that overrides post_init without super() must still work.

Regression test for xqute 2.3.2: 2.3.0 moved _resolve_transport() into
post_init and routed every Batch call through self._api_client. A downstream
scheduler that overrides post_init without calling super() (as pipen-cli-gbatch
does in its test mock) then had _api_client = None forever and crashed with
    AttributeError: 'NoneType' object has no attribute 'get_job_state'
In 2.2.2 this was impossible because those paths called gcloud directly.
"""

import os
import stat
from pathlib import Path

import pytest

from xqute.schedulers.gbatch_scheduler import GbatchScheduler

MOCKS = Path(__file__).parent / "mocks"


@pytest.fixture(scope="module")
def gcloud():
    cmd = str(MOCKS / "gcloud")
    st = os.stat(cmd)
    os.chmod(cmd, st.st_mode | stat.S_IEXEC)
    return cmd


class NoSuperPostInit(GbatchScheduler):
    """Deliberately does not call super().post_init()."""

    async def post_init(self):  # noqa: D102
        # The minimum a real subclass does: reset its kwargs.
        self._kwargs = dict(self._kwargs_orig)
        self.workdir = self._kwargs["workdir"]


def _sched(gcloud, tmp_path, **kwargs):
    return NoSuperPostInit(
        project="test-project",
        location="us-central1",
        workdir=f"gs://my-bucket/{tmp_path.name}",
        api="cli",
        gcloud=gcloud,
        **kwargs,
    )


async def test_client_resolves_lazily_when_post_init_skipped(gcloud, tmp_path):
    """_client() must resolve the transport even if post_init never ran."""
    sched = _sched(gcloud, tmp_path)
    await sched.post_init()

    # post_init was overridden, so nothing resolved the transport yet.
    assert sched._api_client is None
    assert sched._transport is None

    client = await sched._client()
    assert client is not None
    assert sched._transport == "cli"
    # And it is the same client on the next call, not a fresh one.
    assert await sched._client() is client
