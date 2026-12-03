"""Tests for the Google Cloud Batch v1 REST API client and transport selection."""

from __future__ import annotations

import builtins
import importlib
import json
import logging
import os
import shutil
import stat
import sys
from pathlib import Path
from urllib.parse import parse_qs

import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer
from panpath import PanPath

from xqute.defaults import JobStatus
from xqute.schedulers import gbatch_scheduler as gbatch_mod
from xqute.schedulers.gbatch_api import GBatchApiClient, GBatchApiError
from xqute.schedulers.gbatch_cli import GBatchCliClient
from xqute.schedulers.gbatch_scheduler import GbatchScheduler
from xqute.utils import logger as xqute_logger

from .conftest import BUCKET

MOCKS = Path(__file__).parent / "mocks"
PROJECT = "test-project"
LOCATION = "us-central1"
BASE_PATH = f"/v1/projects/{PROJECT}/locations/{LOCATION}/jobs"


class DummyToken:
    """Fake async token provider that avoids ADC/network calls."""

    def __init__(self, value: str = "test-bearer-token") -> None:
        self.value = value
        self.calls = 0

    async def get(self) -> str:
        self.calls += 1
        return self.value


@pytest.fixture
async def workdir(request):
    """Per-test GCS workdir cleaned up after each test."""
    requestid = hash((request.node.name, sys.executable, sys.version_info)) & 0xFFFFFFFF
    outdir = PanPath(f"{BUCKET}/xqute_batch_api_test/test-{requestid}")
    await outdir.a_mkdir(exist_ok=True, parents=True)
    yield outdir
    await outdir.a_rmtree(ignore_errors=True)


@pytest.fixture(scope="module")
def gcloud():
    cmd = str(MOCKS / "gcloud")
    st = os.stat(cmd)
    os.chmod(cmd, st.st_mode | stat.S_IEXEC)
    return cmd


async def test_rest_submit_sends_post_with_job_json_and_returns_jid(workdir):
    """Submit sends POST .../jobs?jobId=<jid> with Job JSON and returns jid."""
    recorded = []

    async def handle_submit(request: web.Request) -> web.Response:
        body = await request.json()
        recorded.append(
            {
                "method": request.method,
                "path": request.path,
                "query": dict(request.query),
                "auth": request.headers.get("Authorization"),
                "body": body,
            }
        )
        jid = request.query["jobId"]
        return web.json_response({"name": f"{BASE_PATH.lstrip('/v1/')}/{jid}"})

    async def handle_get(request: web.Request) -> web.Response:
        return web.json_response(
            {"error": {"code": 404, "message": "not found"}}, status=404
        )

    async def handle_delete(request: web.Request) -> web.Response:
        return web.json_response(
            {"error": {"code": 404, "message": "not found"}}, status=404
        )

    app = web.Application()
    app.router.add_post(BASE_PATH, handle_submit)
    app.router.add_get(f"{BASE_PATH}/{{jid}}", handle_get)
    app.router.add_delete(f"{BASE_PATH}/{{jid}}", handle_delete)

    async with TestServer(app) as server:
        endpoint = str(server.make_url("")).rstrip("/")
        token = DummyToken()
        scheduler = GbatchScheduler(
            project=PROJECT,
            location=LOCATION,
            workdir=workdir,
            api="rest",
            jobname_prefix="restjob",
        )
        scheduler._api_client = GBatchApiClient(
            PROJECT, LOCATION, endpoint=endpoint, token=token
        )
        try:
            job = await scheduler.create_job(0, ["echo", "hello"])
            jid = await scheduler.submit_job(job)

            assert jid.startswith("restjob-")
            assert jid.endswith("-0")
            assert len(recorded) == 1
            req = recorded[0]
            assert req["method"] == "POST"
            assert req["path"] == BASE_PATH
            assert req["query"] == {"jobId": jid}
            assert req["auth"] == "Bearer test-bearer-token"
            assert req["body"]["labels"]["xqute"] == "true"
            assert "taskGroups" in req["body"]
        finally:
            await scheduler.cleanup()


async def test_rest_get_job_requests_fields_and_parses_state(workdir):
    """get_job sends fields=name,status/state and scheduler parses status.state."""
    seen = []

    async def handle_get(request: web.Request) -> web.Response:
        seen.append(
            {
                "path": request.path,
                "query": dict(request.query),
                "auth": request.headers.get("Authorization"),
            }
        )
        jid = request.match_info["jid"]
        return web.json_response(
            {
                "name": f"projects/{PROJECT}/locations/{LOCATION}/jobs/{jid}",
                "status": {"state": "RUNNING"},
            }
        )

    app = web.Application()
    app.router.add_get(f"{BASE_PATH}/{{jid}}", handle_get)

    async with TestServer(app) as server:
        endpoint = str(server.make_url("")).rstrip("/")
        client = GBatchApiClient(
            PROJECT, LOCATION, endpoint=endpoint, token=DummyToken()
        )
        scheduler = GbatchScheduler(
            project=PROJECT,
            location=LOCATION,
            workdir=workdir,
            api="rest",
        )
        scheduler._api_client = client
        try:
            data = await client.get_job("job-abc-0")
            assert data is not None
            assert data["status"]["state"] == "RUNNING"
            assert seen[0]["path"] == f"{BASE_PATH}/job-abc-0"
            assert seen[0]["query"] == {"fields": "name,status/state"}
            assert seen[0]["auth"] == "Bearer test-bearer-token"

            job = await scheduler.create_job(0, ["echo", "1"])
            await job.set_jid("job-abc-0")
            assert await scheduler._get_job_status(job) == "RUNNING"
            assert await scheduler.job_is_running(job) is True
        finally:
            await scheduler.cleanup()


async def test_rest_list_jobs_paginates_and_encodes_filter_once(workdir):
    """list_jobs follows nextPageToken across two pages and URL-encodes filter once."""
    requests_log = []

    async def handle_list(request: web.Request) -> web.Response:
        requests_log.append(
            {
                "raw_query": request.query_string,
                "query": dict(request.query),
            }
        )
        page_token = request.query.get("pageToken")
        if page_token is None:
            return web.json_response(
                {
                    "jobs": [
                        {
                            "name": f"projects/{PROJECT}/locations/{LOCATION}/jobs/j-0",
                            "status": {"state": "RUNNING"},
                        },
                    ],
                    "nextPageToken": "page-2-token",
                }
            )
        assert page_token == "page-2-token"
        return web.json_response(
            {
                "jobs": [
                    {
                        "name": f"projects/{PROJECT}/locations/{LOCATION}/jobs/j-1",
                        "status": {"state": "SCHEDULED"},
                    },
                ],
            }
        )

    app = web.Application()
    app.router.add_get(BASE_PATH, handle_list)

    async with TestServer(app) as server:
        endpoint = str(server.make_url("")).rstrip("/")
        client = GBatchApiClient(
            PROJECT, LOCATION, endpoint=endpoint, token=DummyToken()
        )
        scheduler = GbatchScheduler(
            project=PROJECT,
            location=LOCATION,
            workdir=workdir,
            api="rest",
        )
        scheduler._api_client = client
        try:
            job0 = await scheduler.create_job(0, ["echo", "0"])
            job1 = await scheduler.create_job(1, ["echo", "1"])
            await job0.set_jid("j-0")
            await job1.set_jid("j-1")
            await job0.set_status(JobStatus.SUBMITTED)
            await job1.set_status(JobStatus.SUBMITTED)

            states = await scheduler.prefetch_job_states(
                [job0, job1], polling_counter=0
            )

            assert states == {0: "RUNNING", 1: "SCHEDULED"}
            assert len(requests_log) == 2

            for entry in requests_log:
                # Decoded filter must be quoted: labels.xqute="true"
                assert entry["query"]["filter"] == 'labels.xqute="true"'
                assert (
                    entry["query"]["fields"]
                    == "jobs(name,status/state),nextPageToken"
                )
                # Raw query string must be URL-encoded once (no double-encoding %2522)
                assert "%2522" not in entry["raw_query"]
                parsed = parse_qs(entry["raw_query"], strict_parsing=True)
                assert parsed["filter"] == ['labels.xqute="true"']

            assert "pageToken" not in requests_log[0]["query"]
            assert requests_log[1]["query"]["pageToken"] == "page-2-token"
        finally:
            await scheduler.cleanup()


async def test_rest_list_403_triggers_describe_fallback(
    gcloud, workdir, tmp_path, monkeypatch
):
    """A 403 from list returns None and falls back to REST get_job, never CLI."""
    log_file = tmp_path / "gcloud.log"
    monkeypatch.setenv("MOCK_GCLOUD_LOG", str(log_file))
    calls = []

    async def handle_list(request: web.Request) -> web.Response:
        calls.append(("list", request.path))
        return web.json_response(
            {
                "error": {
                    "code": 403,
                    "message": "Permission 'batch.jobs.list' denied",
                }
            },
            status=403,
        )

    async def handle_get(request: web.Request) -> web.Response:
        jid = request.match_info["jid"]
        calls.append(("get", jid))
        if jid == "xqute-permission-probe":
            return web.json_response(
                {"error": {"code": 404, "message": "not found"}}, status=404
            )
        return web.json_response(
            {
                "name": f"projects/{PROJECT}/locations/{LOCATION}/jobs/{jid}",
                "status": {"state": "FAILED"},
            }
        )

    app = web.Application()
    app.router.add_get(BASE_PATH, handle_list)
    app.router.add_get(f"{BASE_PATH}/{{jid}}", handle_get)

    async with TestServer(app) as server:
        endpoint = str(server.make_url("")).rstrip("/")
        scheduler = GbatchScheduler(
            project=PROJECT,
            location=LOCATION,
            gcloud=gcloud,
            workdir=workdir,
            api="rest",
        )
        scheduler._api_client = GBatchApiClient(
            PROJECT, LOCATION, endpoint=endpoint, token=DummyToken()
        )
        try:
            job = await scheduler.create_job(0, ["echo", "0"])
            assert scheduler._transport == "rest"
            await job.set_jid("j-denied-0")
            await job.set_status(JobStatus.SUBMITTED)

            prefetched = await scheduler.prefetch_job_states([job], polling_counter=0)
            assert prefetched is None

            done = await scheduler.check_all_done([job], polling_counter=0)
            assert done is True
            assert job._status == JobStatus.FAILED
            assert ("get", "xqute-permission-probe") in calls
            assert ("get", "j-denied-0") in calls
            assert not log_file.exists()
        finally:
            await scheduler.cleanup()


async def test_rest_404_on_get_returns_none_and_delete_succeeds():
    """A 404 on get returns None; a 404 on delete is treated as success."""
    async def handle_404(request: web.Request) -> web.Response:
        return web.json_response(
            {"error": {"code": 404, "message": "Job not found"}},
            status=404,
        )

    app = web.Application()
    app.router.add_get(f"{BASE_PATH}/{{jid}}", handle_404)
    app.router.add_delete(f"{BASE_PATH}/{{jid}}", handle_404)

    async with TestServer(app) as server:
        endpoint = str(server.make_url("")).rstrip("/")
        client = GBatchApiClient(
            PROJECT, LOCATION, endpoint=endpoint, token=DummyToken()
        )
        try:
            assert await client.get_job("does-not-exist") is None
            assert await client.delete_job("does-not-exist") is None
        finally:
            await client.close()


async def test_api_cli_uses_mock_gcloud_and_never_builds_rest_client(
    gcloud, workdir, tmp_path, monkeypatch
):
    """api='cli' uses mock gcloud and never imports/builds GBatchApiClient."""
    def forbid_rest():
        raise AssertionError("REST client must not be built when api='cli'")

    monkeypatch.setattr(gbatch_mod, "_import_gbatch_api", forbid_rest)

    log_file = tmp_path / "gcloud.log"
    monkeypatch.setenv("MOCK_GCLOUD_LOG", str(log_file))
    monkeypatch.setenv(
        "MOCK_GCLOUD_JOBS", json.dumps({"gbatch-cli-0": "RUNNING"})
    )

    scheduler = GbatchScheduler(
        project=PROJECT,
        location=LOCATION,
        gcloud=gcloud,
        workdir=workdir,
        api="cli",
    )

    job = await scheduler.create_job(0, ["echo", "1"])
    assert scheduler._transport == "cli"
    assert isinstance(scheduler._api_client, GBatchCliClient)
    jid = await scheduler.submit_job(job)
    assert jid.startswith("gbatch-")

    await job.set_jid("gbatch-cli-0")
    await job.set_status(JobStatus.SUBMITTED)
    states = await scheduler.prefetch_job_states([job], polling_counter=0)
    assert states == {0: "RUNNING"}

    calls = log_file.read_text(encoding="utf-8").splitlines()
    assert any(c.startswith("batch jobs submit") for c in calls)
    assert any(c.startswith("batch jobs list") for c in calls)


async def test_api_auto_with_gcloud_selects_cli(
    gcloud, workdir, tmp_path, monkeypatch
):
    """api='auto' with explicit gcloud= selects CLI without building REST client."""
    def forbid_rest():
        raise AssertionError(
            "REST client must not be built when gcloud= is passed with api='auto'"
        )

    monkeypatch.setattr(gbatch_mod, "_import_gbatch_api", forbid_rest)

    log_file = tmp_path / "gcloud.log"
    monkeypatch.setenv("MOCK_GCLOUD_LOG", str(log_file))

    scheduler = GbatchScheduler(
        project=PROJECT,
        location=LOCATION,
        gcloud=gcloud,
        workdir=workdir,
        api="auto",
    )

    job = await scheduler.create_job(0, ["echo", "1"])
    assert scheduler._transport == "cli"
    assert isinstance(scheduler._api_client, GBatchCliClient)
    jid = await scheduler.submit_job(job)
    assert jid.startswith("gbatch-")
    calls = log_file.read_text(encoding="utf-8").splitlines()
    assert any(c.startswith("batch jobs submit") for c in calls)


async def test_api_rest_with_gcloud_still_selects_rest(gcloud, workdir):
    """Explicit api='rest' overrides an explicit gcloud= path."""
    async def handle_get(request: web.Request) -> web.Response:
        return web.json_response(
            {"error": {"code": 404, "message": "not found"}}, status=404
        )

    app = web.Application()
    app.router.add_get(f"{BASE_PATH}/{{jid}}", handle_get)

    async with TestServer(app) as server:
        endpoint = str(server.make_url("")).rstrip("/")
        scheduler = GbatchScheduler(
            project=PROJECT,
            location=LOCATION,
            gcloud=gcloud,
            workdir=workdir,
            api="rest",
        )
        scheduler._api_client = GBatchApiClient(
            PROJECT, LOCATION, endpoint=endpoint, token=DummyToken()
        )
        try:
            await scheduler.post_init()
            assert scheduler._transport == "rest"
            assert scheduler._api_client is not None
        finally:
            await scheduler.cleanup()


async def test_rest_cancel_job_and_kill_job(workdir):
    """cancel_job sends POST .../jobs/{jid}:cancel."""
    cancelled = []

    async def handle_cancel(request: web.Request) -> web.Response:
        cancelled.append((request.method, request.path))
        return web.json_response({"name": "operations/op-1"})

    app = web.Application()
    app.router.add_post(f"{BASE_PATH}/{{jid}}:cancel", handle_cancel)

    async with TestServer(app) as server:
        endpoint = str(server.make_url("")).rstrip("/")
        scheduler = GbatchScheduler(
            project=PROJECT,
            location=LOCATION,
            workdir=workdir,
            api="rest",
        )
        scheduler._api_client = GBatchApiClient(
            PROJECT, LOCATION, endpoint=endpoint, token=DummyToken()
        )
        try:
            job = await scheduler.create_job(0, ["echo", "1"])
            await job.set_jid("j-cancel-0")
            await scheduler.kill_job(job)
            assert cancelled == [("POST", f"{BASE_PATH}/j-cancel-0:cancel")]
        finally:
            await scheduler.cleanup()


async def test_rest_retries_429_and_5xx_then_raises_batch_api_error(monkeypatch):
    """Client retries 429 and 5xx three times and raises GBatchApiError on
    exhaustion."""
    monkeypatch.setattr(GBatchApiClient, "_RETRY_BASE_DELAY", 0.0)

    attempts = {"flaky": 0, "always_500": 0}

    async def handle_flaky(request: web.Request) -> web.Response:
        attempts["flaky"] += 1
        if attempts["flaky"] <= 2:
            return web.json_response(
                {"error": {"code": 429, "message": "Rate limited"}},
                status=429,
            )
        if attempts["flaky"] == 3:
            return web.json_response(
                {"error": {"code": 503, "message": "Backend unavailable"}},
                status=503,
            )
        return web.json_response(
            {
                "name": f"projects/{PROJECT}/locations/{LOCATION}/jobs/flaky",
                "status": {"state": "RUNNING"},
            }
        )

    async def handle_fail(request: web.Request) -> web.Response:
        attempts["always_500"] += 1
        return web.json_response(
            {"error": {"code": 500, "message": "Internal failure"}},
            status=500,
        )

    app = web.Application()
    app.router.add_get(f"{BASE_PATH}/flaky", handle_flaky)
    app.router.add_get(f"{BASE_PATH}/always_500", handle_fail)

    async with TestServer(app) as server:
        endpoint = str(server.make_url("")).rstrip("/")
        client = GBatchApiClient(
            PROJECT, LOCATION, endpoint=endpoint, token=DummyToken()
        )
        try:
            # 1 initial + 3 retries -> succeeds on 4th attempt
            data = await client.get_job("flaky")
            assert data is not None
            assert data["status"]["state"] == "RUNNING"
            assert attempts["flaky"] == 4

            # Exhausting retries raises GBatchApiError with status and message
            with pytest.raises(GBatchApiError) as exc_info:
                await client.get_job("always_500")
            assert exc_info.value.status == 500
            assert exc_info.value.message == "Internal failure"
            assert attempts["always_500"] == 4
        finally:
            await client.close()


async def test_api_auto_falls_back_to_cli_on_initial_401(
    gcloud, workdir, tmp_path, monkeypatch
):
    """api='auto' resolves to CLI in post_init when the probe returns 401."""
    log_file = tmp_path / "gcloud.log"
    monkeypatch.setenv("MOCK_GCLOUD_LOG", str(log_file))
    http_calls = []

    async def handle_401(request: web.Request) -> web.Response:
        http_calls.append(request.match_info["jid"])
        return web.json_response(
            {"error": {"code": 401, "message": "Unauthenticated"}},
            status=401,
        )

    app = web.Application()
    app.router.add_get(f"{BASE_PATH}/{{jid}}", handle_401)

    async with TestServer(app) as server:
        endpoint = str(server.make_url("")).rstrip("/")
        scheduler = GbatchScheduler(
            project=PROJECT,
            location=LOCATION,
            workdir=workdir,
            api="auto",
        )
        scheduler.gcloud = gcloud
        scheduler._api_client = GBatchApiClient(
            PROJECT, LOCATION, endpoint=endpoint, token=DummyToken()
        )
        try:
            job = await scheduler.create_job(0, ["echo", "1"])
            assert scheduler._transport == "cli"
            assert isinstance(scheduler._api_client, GBatchCliClient)
            assert http_calls == ["xqute-permission-probe"]

            await job.set_jid("gbatch-abc-0")
            status = await scheduler._get_job_status(job)
            assert status == "RUNNING"
            assert http_calls == ["xqute-permission-probe"]
            calls = log_file.read_text(encoding="utf-8").splitlines()
            assert any(c.startswith("batch jobs describe") for c in calls)
        finally:
            await scheduler.cleanup()


async def test_missing_extra_and_invalid_api_mode(workdir, monkeypatch):
    """api='rest' raises when extra missing; api='auto' resolves to CLI."""
    def missing_deps():
        raise ImportError("No module named 'aiohttp'")

    monkeypatch.setattr(gbatch_mod, "_import_gbatch_api", missing_deps)

    rest_sched = GbatchScheduler(
        project=PROJECT,
        location=LOCATION,
        workdir=workdir,
        api="rest",
    )
    with pytest.raises(ImportError, match="xqute\\[gcs\\]"):
        await rest_sched.post_init()

    auto_sched = GbatchScheduler(
        project=PROJECT,
        location=LOCATION,
        workdir=workdir,
        api="auto",
    )
    await auto_sched.post_init()
    assert auto_sched._transport == "cli"
    assert isinstance(auto_sched._api_client, GBatchCliClient)

    with pytest.raises(ValueError, match="Invalid 'api' option"):
        GbatchScheduler(
            project=PROJECT,
            location=LOCATION,
            workdir=workdir,
            api="bogus",
        )


def test_batch_api_importable_without_gcs_extra(monkeypatch):
    """The module imports without optional deps and reports why it is unusable."""
    blocked = ("aiohttp", "gcloud.aio.auth")
    mod_name = "xqute.schedulers.gbatch_api"
    real_import = builtins.__import__

    def block_optional_deps(name, *args, **kwargs):
        if name in blocked:
            raise ImportError(f"blocked {name}")
        return real_import(name, *args, **kwargs)

    missing = object()
    saved = {name: sys.modules.get(name, missing) for name in (*blocked, mod_name)}
    try:
        with monkeypatch.context() as patched:
            patched.setattr(builtins, "__import__", block_optional_deps)
            sys.modules.pop(mod_name, None)
            importlib.invalidate_caches()
            module = importlib.import_module(mod_name)
            assert module.HAS_DEPS is False
            with pytest.raises(ImportError, match="gcs"):
                module.GBatchApiClient("project", "location")
    finally:
        for name, value in saved.items():
            if value is missing:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = value
    importlib.invalidate_caches()
    assert importlib.import_module(mod_name).HAS_DEPS is True


async def test_api_auto_403_on_list_keeps_rest_when_get_succeeds(
    gcloud, workdir, tmp_path, monkeypatch
):
    """In api='auto', probe resolves to REST and 403 on list falls back to REST get."""
    log_file = tmp_path / "gcloud.log"
    monkeypatch.setenv("MOCK_GCLOUD_LOG", str(log_file))
    calls = []

    async def handle_list(request: web.Request) -> web.Response:
        calls.append("list")
        return web.json_response(
            {"error": {"code": 403, "message": "batch.jobs.list denied"}},
            status=403,
        )

    async def handle_get(request: web.Request) -> web.Response:
        jid = request.match_info["jid"]
        if jid == "xqute-permission-probe":
            calls.append("probe")
            return web.json_response(
                {"error": {"code": 404, "message": "not found"}}, status=404
            )
        calls.append("get")
        return web.json_response(
            {
                "name": f"projects/{PROJECT}/locations/{LOCATION}/jobs/{jid}",
                "status": {"state": "RUNNING"},
            }
        )

    app = web.Application()
    app.router.add_get(BASE_PATH, handle_list)
    app.router.add_get(f"{BASE_PATH}/{{jid}}", handle_get)

    async with TestServer(app) as server:
        endpoint = str(server.make_url("")).rstrip("/")
        scheduler = GbatchScheduler(
            project=PROJECT,
            location=LOCATION,
            workdir=workdir,
            api="auto",
        )
        scheduler.gcloud = gcloud
        scheduler._api_client = GBatchApiClient(
            PROJECT, LOCATION, endpoint=endpoint, token=DummyToken()
        )
        try:
            job = await scheduler.create_job(0, ["echo", "0"])
            assert scheduler._transport == "rest"
            assert not hasattr(scheduler, "_rest_confirmed")
            await job.set_jid("j-auto-0")
            await job.set_status(JobStatus.SUBMITTED)

            done = await scheduler.check_all_done([job], polling_counter=0)
            assert done is False
            assert calls == ["probe", "list", "get"]
            assert scheduler._transport == "rest"
            assert not log_file.exists()
        finally:
            await scheduler.cleanup()


async def test_api_auto_falls_back_to_cli_on_initial_403(
    gcloud, workdir, tmp_path, monkeypatch
):
    """api='auto' resolves to CLI in post_init when the probe returns 403."""
    log_file = tmp_path / "gcloud.log"
    monkeypatch.setenv("MOCK_GCLOUD_LOG", str(log_file))
    http_calls = []

    async def handle_403(request: web.Request) -> web.Response:
        http_calls.append(request.match_info["jid"])
        return web.json_response(
            {"error": {"code": 403, "message": "Forbidden"}},
            status=403,
        )

    app = web.Application()
    app.router.add_get(f"{BASE_PATH}/{{jid}}", handle_403)

    async with TestServer(app) as server:
        endpoint = str(server.make_url("")).rstrip("/")
        scheduler = GbatchScheduler(
            project=PROJECT,
            location=LOCATION,
            workdir=workdir,
            api="auto",
        )
        scheduler.gcloud = gcloud
        scheduler._api_client = GBatchApiClient(
            PROJECT, LOCATION, endpoint=endpoint, token=DummyToken()
        )
        try:
            job = await scheduler.create_job(0, ["echo", "1"])
            assert scheduler._transport == "cli"
            assert isinstance(scheduler._api_client, GBatchCliClient)
            assert http_calls == ["xqute-permission-probe"]

            await job.set_jid("gbatch-abc-0")
            status = await scheduler._get_job_status(job)
            assert status == "RUNNING"
            assert http_calls == ["xqute-permission-probe"]
            calls = log_file.read_text(encoding="utf-8").splitlines()
            assert any(c.startswith("batch jobs describe") for c in calls)
        finally:
            await scheduler.cleanup()


async def test_list_jobs_respects_max_pages_and_reuses_session():
    """list_jobs stops at max_pages and reuses one pooled ClientSession."""
    page_count = 0

    async def handle_list(request: web.Request) -> web.Response:
        nonlocal page_count
        page_count += 1
        return web.json_response(
            {
                "jobs": [
                    {
                        "name": (
                            f"projects/{PROJECT}/locations/{LOCATION}"
                            f"/jobs/j-{page_count}"
                        ),
                        "status": {"state": "RUNNING"},
                    }
                ],
                "nextPageToken": f"tok-{page_count + 1}",
            }
        )

    app = web.Application()
    app.router.add_get(BASE_PATH, handle_list)

    async with TestServer(app) as server:
        endpoint = str(server.make_url("")).rstrip("/")
        client = GBatchApiClient(
            PROJECT, LOCATION, endpoint=endpoint, token=DummyToken()
        )
        try:
            jobs = await client.list_jobs(
                filter='labels.xqute="true"', page_size=1, max_pages=2
            )
            assert page_count == 2
            assert jobs == {"j-1": "RUNNING", "j-2": "RUNNING"}
            session_before = client._session
            assert session_before is not None
            assert not session_before.closed

            await client.list_jobs(
                filter='labels.xqute="true"', page_size=1, max_pages=1
            )
            assert client._session is session_before
        finally:
            await client.close()
        assert session_before.closed


async def test_api_auto_resolves_to_rest_with_single_probe(
    workdir, monkeypatch, caplog
):
    """auto with extra present and no gcloud= resolves to rest with 1 probe."""
    probe_calls = []

    async def handle_get(request: web.Request) -> web.Response:
        probe_calls.append(request.match_info["jid"])
        return web.json_response(
            {"error": {"code": 404, "message": "not found"}}, status=404
        )

    app = web.Application()
    app.router.add_get(f"{BASE_PATH}/{{jid}}", handle_get)

    async with TestServer(app) as server:
        endpoint = str(server.make_url("")).rstrip("/")

        def make_client(project: str, location: str) -> GBatchApiClient:
            return GBatchApiClient(
                project, location, endpoint=endpoint, token=DummyToken()
            )

        monkeypatch.setattr(
            gbatch_mod, "_import_gbatch_api", lambda: (make_client, GBatchApiError)
        )
        scheduler = GbatchScheduler(
            project=PROJECT,
            location=LOCATION,
            workdir=workdir,
            api="auto",
        )
        assert scheduler._transport is None
        assert scheduler.api == "auto"
        try:
            with caplog.at_level(logging.INFO, logger=xqute_logger.name):
                await scheduler.post_init()
                await scheduler.post_init()

            assert scheduler._transport == "rest"
            assert scheduler.api == "auto"
            assert probe_calls == ["xqute-permission-probe"]
            resolved_logs = [
                rec.getMessage()
                for rec in caplog.records
                if rec.levelno == logging.INFO and "Resolved transport:" in rec.message
            ]
            assert len(resolved_logs) == 1
            assert "rest" in resolved_logs[0]
        finally:
            await scheduler.cleanup()


async def test_rest_401_on_later_submit_raises_without_spawning_gcloud(
    gcloud, workdir, tmp_path, monkeypatch
):
    """After resolving to rest, a later 401 on submit_job raises with zero gcloud."""
    log_file = tmp_path / "gcloud.log"
    monkeypatch.setenv("MOCK_GCLOUD_LOG", str(log_file))
    requests_seen = []

    async def handle_get(request: web.Request) -> web.Response:
        requests_seen.append(("GET", request.match_info["jid"]))
        return web.json_response(
            {"error": {"code": 404, "message": "not found"}}, status=404
        )

    async def handle_delete(request: web.Request) -> web.Response:
        requests_seen.append(("DELETE", request.match_info["jid"]))
        return web.json_response(
            {"error": {"code": 404, "message": "not found"}}, status=404
        )

    async def handle_submit(request: web.Request) -> web.Response:
        requests_seen.append(("POST", request.query.get("jobId")))
        return web.json_response(
            {"error": {"code": 401, "message": "Token revoked"}},
            status=401,
        )

    app = web.Application()
    app.router.add_get(f"{BASE_PATH}/{{jid}}", handle_get)
    app.router.add_delete(f"{BASE_PATH}/{{jid}}", handle_delete)
    app.router.add_post(BASE_PATH, handle_submit)

    async with TestServer(app) as server:
        endpoint = str(server.make_url("")).rstrip("/")
        scheduler = GbatchScheduler(
            project=PROJECT,
            location=LOCATION,
            workdir=workdir,
            api="auto",
        )
        scheduler.gcloud = gcloud
        scheduler._api_client = GBatchApiClient(
            PROJECT, LOCATION, endpoint=endpoint, token=DummyToken()
        )
        try:
            job = await scheduler.create_job(0, ["echo", "hello"])
            assert scheduler._transport == "rest"

            with pytest.raises(GBatchApiError) as exc_info:
                await scheduler.submit_job(job)

            assert exc_info.value.status == 401
            assert scheduler._transport == "rest"
            assert ("GET", "xqute-permission-probe") in requests_seen
            assert any(method == "POST" for method, _ in requests_seen)
            assert not log_file.exists()
        finally:
            await scheduler.cleanup()


async def test_api_auto_probe_403_resolves_to_cli_with_no_further_http(
    gcloud, workdir, tmp_path, monkeypatch
):
    """auto with probe returning 403 resolves to cli and makes no further HTTP calls."""
    log_file = tmp_path / "gcloud.log"
    monkeypatch.setenv("MOCK_GCLOUD_LOG", str(log_file))
    monkeypatch.setenv(
        "MOCK_GCLOUD_JOBS", json.dumps({"gbatch-probe403-0": "RUNNING"})
    )
    http_calls = []

    async def handle_any(request: web.Request) -> web.Response:
        http_calls.append((request.method, request.path))
        return web.json_response(
            {"error": {"code": 403, "message": "Forbidden"}},
            status=403,
        )

    app = web.Application()
    app.router.add_route("*", BASE_PATH, handle_any)
    app.router.add_route("*", f"{BASE_PATH}/{{tail:.*}}", handle_any)

    async with TestServer(app) as server:
        endpoint = str(server.make_url("")).rstrip("/")
        scheduler = GbatchScheduler(
            project=PROJECT,
            location=LOCATION,
            workdir=workdir,
            api="auto",
        )
        scheduler.gcloud = gcloud
        scheduler._api_client = GBatchApiClient(
            PROJECT, LOCATION, endpoint=endpoint, token=DummyToken()
        )
        try:
            job = await scheduler.create_job(0, ["echo", "0"])
            assert scheduler._transport == "cli"
            assert scheduler.api == "auto"
            assert isinstance(scheduler._api_client, GBatchCliClient)
            assert http_calls == [("GET", f"{BASE_PATH}/xqute-permission-probe")]

            await job.set_jid("gbatch-probe403-0")
            await job.set_status(JobStatus.SUBMITTED)
            done = await scheduler.check_all_done([job], polling_counter=0)
            assert done is False
            assert await scheduler._get_job_status(job) == "RUNNING"
            assert http_calls == [("GET", f"{BASE_PATH}/xqute-permission-probe")]

            cli_calls = log_file.read_text(encoding="utf-8").splitlines()
            assert any(c.startswith("batch jobs list") for c in cli_calls)
            assert any(c.startswith("batch jobs describe") for c in cli_calls)
        finally:
            await scheduler.cleanup()


async def test_api_rest_probe_failure_raises_and_never_touches_cli(
    gcloud, workdir, tmp_path, monkeypatch
):
    """api='rest' raises when the probe fails and never touches the gcloud CLI."""
    log_file = tmp_path / "gcloud.log"
    monkeypatch.setenv("MOCK_GCLOUD_LOG", str(log_file))

    async def handle_403(request: web.Request) -> web.Response:
        return web.json_response(
            {"error": {"code": 403, "message": "Forbidden"}},
            status=403,
        )

    app = web.Application()
    app.router.add_get(f"{BASE_PATH}/{{jid}}", handle_403)

    async with TestServer(app) as server:
        endpoint = str(server.make_url("")).rstrip("/")
        scheduler = GbatchScheduler(
            project=PROJECT,
            location=LOCATION,
            gcloud=gcloud,
            workdir=workdir,
            api="rest",
        )
        scheduler._api_client = GBatchApiClient(
            PROJECT, LOCATION, endpoint=endpoint, token=DummyToken()
        )
        try:
            with pytest.raises(GBatchApiError) as exc_info:
                await scheduler.post_init()

            assert exc_info.value.status == 403
            assert scheduler._transport is None
            assert scheduler._api_client is None
            assert not log_file.exists()
        finally:
            await scheduler.cleanup()


async def test_api_cli_builds_no_rest_client_and_zero_http_across_sweep(
    gcloud, workdir, tmp_path, monkeypatch
):
    """api='cli' builds no REST client and makes zero HTTP calls across a sweep."""
    def forbid_rest():
        raise AssertionError("REST client must not be imported/built for api='cli'")

    monkeypatch.setattr(gbatch_mod, "_import_gbatch_api", forbid_rest)

    log_file = tmp_path / "gcloud.log"
    monkeypatch.setenv("MOCK_GCLOUD_LOG", str(log_file))
    monkeypatch.setenv(
        "MOCK_GCLOUD_JOBS", json.dumps({"gbatch-cli-sweep-0": "SCHEDULED"})
    )

    scheduler = GbatchScheduler(
        project=PROJECT,
        location=LOCATION,
        gcloud=gcloud,
        workdir=workdir,
        api="cli",
    )
    assert scheduler._transport is None

    job = await scheduler.create_job(0, ["echo", "0"])
    assert scheduler._transport == "cli"
    assert isinstance(scheduler._api_client, GBatchCliClient)

    await job.set_jid("gbatch-cli-sweep-0")
    await job.set_status(JobStatus.SUBMITTED)
    done = await scheduler.check_all_done([job], polling_counter=0)

    assert done is False
    calls = log_file.read_text(encoding="utf-8").splitlines()
    assert any(c.startswith("batch jobs list") for c in calls)


async def test_api_rest_zero_gcloud_across_sweep_including_failed_list(
    gcloud, workdir, tmp_path, monkeypatch
):
    """api='rest' makes zero gcloud calls across check_all_done even if list fails."""
    log_file = tmp_path / "gcloud.log"
    monkeypatch.setenv("MOCK_GCLOUD_LOG", str(log_file))
    http_calls = []

    async def handle_list(request: web.Request) -> web.Response:
        http_calls.append(("list", request.path))
        return web.json_response(
            {"error": {"code": 403, "message": "batch.jobs.list denied"}},
            status=403,
        )

    async def handle_get(request: web.Request) -> web.Response:
        jid = request.match_info["jid"]
        http_calls.append(("get", jid))
        if jid == "xqute-permission-probe":
            return web.json_response(
                {"error": {"code": 404, "message": "not found"}}, status=404
            )
        return web.json_response(
            {
                "name": f"projects/{PROJECT}/locations/{LOCATION}/jobs/{jid}",
                "status": {"state": "FAILED"},
            }
        )

    app = web.Application()
    app.router.add_get(BASE_PATH, handle_list)
    app.router.add_get(f"{BASE_PATH}/{{jid}}", handle_get)

    async with TestServer(app) as server:
        endpoint = str(server.make_url("")).rstrip("/")
        scheduler = GbatchScheduler(
            project=PROJECT,
            location=LOCATION,
            gcloud=gcloud,
            workdir=workdir,
            api="rest",
        )
        scheduler._api_client = GBatchApiClient(
            PROJECT, LOCATION, endpoint=endpoint, token=DummyToken()
        )
        try:
            job = await scheduler.create_job(0, ["echo", "0"])
            assert scheduler._transport == "rest"
            await job.set_jid("j-rest-sweep-0")
            await job.set_status(JobStatus.SUBMITTED)

            done = await scheduler.check_all_done([job], polling_counter=0)
            assert done is True
            assert job._status == JobStatus.FAILED
            assert http_calls == [
                ("get", "xqute-permission-probe"),
                ("list", BASE_PATH),
                ("get", "j-rest-sweep-0"),
            ]
            assert not log_file.exists()
        finally:
            await scheduler.cleanup()


async def test_api_auto_probe_403_without_gcloud_raises_both_failures(
    workdir, monkeypatch
):
    """auto raises naming both REST and CLI failures when 403 and gcloud is missing."""
    monkeypatch.setattr(shutil, "which", lambda _cmd: None)

    async def handle_403(request: web.Request) -> web.Response:
        return web.json_response(
            {"error": {"code": 403, "message": "Permission denied"}},
            status=403,
        )

    app = web.Application()
    app.router.add_get(f"{BASE_PATH}/{{jid}}", handle_403)

    async with TestServer(app) as server:
        endpoint = str(server.make_url("")).rstrip("/")
        scheduler = GbatchScheduler(
            project=PROJECT,
            location=LOCATION,
            workdir=workdir,
            api="auto",
        )
        scheduler._api_client = GBatchApiClient(
            PROJECT, LOCATION, endpoint=endpoint, token=DummyToken()
        )
        try:
            with pytest.raises(RuntimeError) as exc_info:
                await scheduler.post_init()

            msg = str(exc_info.value)
            assert "403" in msg
            assert "Permission denied" in msg
            assert "gcloud" in msg
            assert scheduler._api_client is None
        finally:
            await scheduler.cleanup()


async def test_api_auto_probe_500_raises_without_cli_fallback(
    gcloud, workdir, monkeypatch
):
    """auto raises non-401/403 probe errors instead of falling back to CLI."""
    monkeypatch.setattr(GBatchApiClient, "_RETRY_BASE_DELAY", 0.0)

    async def handle_500(request: web.Request) -> web.Response:
        return web.json_response(
            {"error": {"code": 500, "message": "Internal error"}},
            status=500,
        )

    app = web.Application()
    app.router.add_get(f"{BASE_PATH}/{{jid}}", handle_500)

    async with TestServer(app) as server:
        endpoint = str(server.make_url("")).rstrip("/")
        scheduler = GbatchScheduler(
            project=PROJECT,
            location=LOCATION,
            workdir=workdir,
            api="auto",
        )
        scheduler.gcloud = gcloud
        scheduler._api_client = GBatchApiClient(
            PROJECT, LOCATION, endpoint=endpoint, token=DummyToken()
        )
        try:
            with pytest.raises(GBatchApiError) as exc_info:
                await scheduler.post_init()

            assert exc_info.value.status == 500
            assert scheduler._transport is None
            assert scheduler._api_client is None
        finally:
            await scheduler.cleanup()


async def test_rest_delete_job_propagates_error(workdir):
    """REST _delete_job propagates GBatchApiError instead of swallowing it."""
    async def handle_get(request: web.Request) -> web.Response:
        return web.json_response(
            {"error": {"code": 404, "message": "not found"}}, status=404
        )

    async def handle_delete(request: web.Request) -> web.Response:
        return web.json_response(
            {"error": {"code": 403, "message": "delete denied"}}, status=403
        )

    app = web.Application()
    app.router.add_get(f"{BASE_PATH}/{{jid}}", handle_get)
    app.router.add_delete(f"{BASE_PATH}/{{jid}}", handle_delete)

    async with TestServer(app) as server:
        endpoint = str(server.make_url("")).rstrip("/")
        scheduler = GbatchScheduler(
            project=PROJECT,
            location=LOCATION,
            workdir=workdir,
            api="rest",
        )
        scheduler._api_client = GBatchApiClient(
            PROJECT, LOCATION, endpoint=endpoint, token=DummyToken()
        )
        try:
            job = await scheduler.create_job(0, ["echo", "0"])
            await job.set_jid("j-del-0")
            with pytest.raises(GBatchApiError) as exc_info:
                await scheduler._delete_job(job)
            assert exc_info.value.status == 403
        finally:
            await scheduler.cleanup()
