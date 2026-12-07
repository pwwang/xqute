"""Tests for the Google Cloud Batch gcloud CLI transport."""

from __future__ import annotations

import inspect
import json
import os
import stat
import sys
import time
from pathlib import Path

import pytest
from panpath import PanPath

from xqute.defaults import JobStatus
from xqute.schedulers import gbatch_scheduler as gbatch_mod
from xqute.schedulers.gbatch_cli import GBatchCliClient, GBatchCliError
from xqute.schedulers.gbatch_transport import GBatchTransportError
from xqute.schedulers.gbatch_scheduler import GbatchScheduler

from .conftest import BUCKET

MOCKS = Path(__file__).parent / "mocks"
PROJECT = "test-project"
LOCATION = "us-central1"

# Verbatim from a real GCP run (xqute 2.3.3): the absence phrase is
# "was not found" with spaces, not the "not_found" underscore token.
REAL_DESCRIBE_NOT_FOUND = (
    "ERROR: (gcloud.batch.jobs.describe) Could not fetch resource: Resource "
    "'projects/ml-fpt-rsa-aproject1-p-581c/locations/us-central1/jobs/"
    "immunopipe-gbatch-cc910e56-0' was not found. This command is "
    "authenticated as someone@example.com."
)


@pytest.fixture(scope="module")
def gcloud():
    cmd = str(MOCKS / "gcloud")
    st = os.stat(cmd)
    os.chmod(cmd, st.st_mode | stat.S_IEXEC)
    return cmd


@pytest.fixture
async def workdir(request):
    """Per-test GCS workdir cleaned up after each test."""
    requestid = hash((request.node.name, sys.executable, sys.version_info)) & 0xFFFFFFFF
    outdir = PanPath(f"{BUCKET}/xqute_batch_cli_test/test-{requestid}")
    await outdir.a_mkdir(exist_ok=True, parents=True)
    yield outdir
    await outdir.a_rmtree(ignore_errors=True)


def _make_script(tmp_path: Path, name: str, body: str) -> str:
    script = tmp_path / name
    script.write_text(f"#!{sys.executable}\n{body}", encoding="utf-8")
    script.chmod(script.stat().st_mode | stat.S_IEXEC)
    return str(script)


async def test_cli_argv_shapes_and_close(gcloud, tmp_path, monkeypatch):
    """All five operations emit the expected gcloud CLI argv shapes."""
    log_file = tmp_path / "gcloud.log"
    monkeypatch.setenv("MOCK_GCLOUD_LOG", str(log_file))
    monkeypatch.setenv(
        "MOCK_GCLOUD_JOBS", json.dumps({"job-abc-0": "RUNNING"})
    )

    client = GBatchCliClient(gcloud, PROJECT, LOCATION)
    jid = await client.submit_job("job-abc-0", {"labels": {"xqute": "true"}})
    assert jid == "job-abc-0"

    assert await client.get_job_state("job-abc-0") == "RUNNING"
    assert await client.list_job_states() == {"job-abc-0": "RUNNING"}
    await client.cancel_job("job-abc-0")
    await client.delete_job("job-abc-0")
    await client.close()

    calls = log_file.read_text(encoding="utf-8").splitlines()
    assert len(calls) == 5

    submit_argv = calls[0].split()
    assert submit_argv[:5] == ["batch", "jobs", "submit", "job-abc-0", "--config"]
    assert submit_argv[6:] == ["--project", PROJECT, "--location", LOCATION]

    assert calls[1].split() == [
        "batch",
        "jobs",
        "describe",
        "job-abc-0",
        "--project",
        PROJECT,
        "--location",
        LOCATION,
    ]
    assert calls[2].split() == [
        "batch",
        "jobs",
        "list",
        "--project",
        PROJECT,
        "--location",
        LOCATION,
        "--filter",
        "labels.xqute=true",
        "--format=json",
    ]
    assert calls[3].split() == [
        "batch",
        "jobs",
        "cancel",
        "job-abc-0",
        "--project",
        PROJECT,
        "--location",
        LOCATION,
        "--quiet",
    ]
    assert calls[4].split() == [
        "batch",
        "jobs",
        "delete",
        "job-abc-0",
        "--project",
        PROJECT,
        "--location",
        LOCATION,
    ]


async def test_cancel_job_uses_ga_command_argv(tmp_path):
    """cancel_job invokes the GA ``gcloud batch jobs cancel`` argv (no alpha)."""
    argv_file = tmp_path / "cancel_argv.json"
    fake_gcloud = _make_script(
        tmp_path,
        "fake_gcloud_cancel",
        "import json, pathlib, sys\n"
        f"pathlib.Path({str(argv_file)!r}).write_text(\n"
        "    json.dumps(sys.argv[1:]), encoding='utf-8'\n"
        ")\n",
    )
    client = GBatchCliClient(fake_gcloud, PROJECT, LOCATION)
    await client.cancel_job("job-ga-0")

    argv = json.loads(argv_file.read_text(encoding="utf-8"))
    assert argv == [
        "batch",
        "jobs",
        "cancel",
        "job-ga-0",
        "--project",
        PROJECT,
        "--location",
        LOCATION,
        "--quiet",
    ]


async def test_submit_writes_json_tempfile_and_cleans_up_on_success_and_error(
    tmp_path,
):
    """submit_job writes job_dict to a temp JSON file and unlinks it in finally."""
    captured = tmp_path / "captured.json"
    path_record = tmp_path / "config_path.txt"
    payload = {"labels": {"xqute": "true"}, "taskGroups": [{"taskCount": 1}]}

    body = (
        "import os, pathlib, sys\n"
        "args = sys.argv[1:]\n"
        "cfg = args[args.index('--config') + 1]\n"
        f"pathlib.Path({str(path_record)!r}).write_text(cfg, encoding='utf-8')\n"
        f"pathlib.Path({str(captured)!r}).write_text(\n"
        "    pathlib.Path(cfg).read_text(encoding='utf-8'), encoding='utf-8'\n"
        ")\n"
        "if os.environ.get('FAIL_SUBMIT'):\n"
        "    print('submit boom', file=sys.stderr)\n"
        "    sys.exit(3)\n"
    )
    fake_gcloud = _make_script(tmp_path, "fake_gcloud_submit", body)
    client = GBatchCliClient(fake_gcloud, PROJECT, LOCATION)

    assert await client.submit_job("job-tmp-0", payload) == "job-tmp-0"
    cfg_path_ok = Path(path_record.read_text(encoding="utf-8"))
    assert not cfg_path_ok.exists()
    assert json.loads(captured.read_text(encoding="utf-8")) == payload

    os.environ["FAIL_SUBMIT"] = "1"
    try:
        with pytest.raises(GBatchCliError) as exc_info:
            await client.submit_job("job-tmp-1", payload)
        assert exc_info.value.returncode == 3
        assert "submit boom" in exc_info.value.stderr
    finally:
        os.environ.pop("FAIL_SUBMIT", None)

    cfg_path_err = Path(path_record.read_text(encoding="utf-8"))
    assert not cfg_path_err.exists()


async def test_describe_state_parsing_and_unknown_cases(
    gcloud, tmp_path, monkeypatch
):
    """get_job_state returns UNKNOWN on NOT_FOUND/missing line and raises on errors."""
    client = GBatchCliClient(gcloud, PROJECT, LOCATION)
    assert await client.get_job_state("job-good-0") == "RUNNING"
    assert await client.get_job_state("notfound") == "UNKNOWN"

    monkeypatch.setenv("MOCK_GCLOUD_FAIL", "describe-not-found")
    assert await client.get_job_state("job-good-0") == "UNKNOWN"

    monkeypatch.setenv("MOCK_GCLOUD_FAIL", "describe-was-not-found")
    assert await client.get_job_state("job-good-0") == "UNKNOWN"

    monkeypatch.setenv("MOCK_GCLOUD_FAIL", "describe")
    with pytest.raises(GBatchCliError) as err_info:
        await client.get_job_state("job-good-0")
    assert err_info.value.returncode == 2
    assert "mock gcloud describe failed" in err_info.value.stderr
    monkeypatch.delenv("MOCK_GCLOUD_FAIL")

    no_state_gcloud = _make_script(
        tmp_path,
        "gcloud_no_state",
        "print('name: projects/p/locations/l/jobs/j-0')\n",
    )
    assert await GBatchCliClient(no_state_gcloud, PROJECT, LOCATION).get_job_state(
        "j-0"
    ) == "UNKNOWN"

    missing_client = GBatchCliClient(
        str(tmp_path / "does_not_exist_gcloud"), PROJECT, LOCATION
    )
    with pytest.raises(GBatchCliError) as exc_info:
        await missing_client.get_job_state("job-good-0")
    assert isinstance(exc_info.value, GBatchTransportError)
    assert exc_info.value.returncode is None


@pytest.mark.parametrize(
    "stderr",
    [
        pytest.param(REAL_DESCRIBE_NOT_FOUND, id="real-was-not-found"),
        pytest.param(
            "ERROR: (gcloud.batch.jobs.describe) NOT_FOUND: job not found",
            id="not-found-token",
        ),
        pytest.param(
            "ERROR: (gcloud.batch.jobs.describe) Could not fetch resource: "
            "Resource 'projects/p/locations/l/jobs/x' was not found.",
            id="could-not-fetch-resource",
        ),
        pytest.param(
            "ERROR: (gcloud.batch.jobs.describe) job not found",
            id="generic-not-found",
        ),
        pytest.param(
            "ERROR: (gcloud.batch.jobs.delete) job does not exist",
            id="does-not-exist",
        ),
    ],
)
async def test_get_job_state_absent_job_returns_unknown(monkeypatch, stderr):
    """Absence is recognised from every real gcloud wording, case-insensitively."""
    client = GBatchCliClient("gcloud", PROJECT, LOCATION)

    async def fake_run(*args, **kwargs):
        return 1, "", stderr

    monkeypatch.setattr(client, "_run", fake_run)
    assert await client.get_job_state("x") == "UNKNOWN"


@pytest.mark.parametrize(
    "stderr",
    [
        pytest.param(
            "ERROR: (gcloud.batch.jobs.describe) invalid_grant: "
            "Invalid JWT Signature.",
            id="invalid-grant",
        ),
        pytest.param(
            "ERROR: (gcloud.batch.jobs.describe) PERMISSION_DENIED: "
            "caller does not have permission",
            id="permission-denied",
        ),
        pytest.param(
            "ERROR: (gcloud.batch.jobs.describe) You do not currently have "
            "an active account selected.",
            id="no-active-account",
        ),
        pytest.param(
            "ERROR: Token expired: run 'gcloud auth login'.",
            id="token-expired",
        ),
        pytest.param("ERROR: (gcloud) HTTP 401: Unauthorized", id="http-401"),
        pytest.param("ERROR: (gcloud) HTTP 403: Forbidden", id="http-403"),
        pytest.param(
            "ERROR: gcloud could not be found on PATH", id="missing-binary"
        ),
    ],
)
async def test_get_job_state_access_failures_raise(monkeypatch, stderr):
    """Access/credential failures must raise, never masquerade as absence."""
    client = GBatchCliClient("gcloud", PROJECT, LOCATION)

    async def fake_run(*args, **kwargs):
        return 1, "", stderr

    monkeypatch.setattr(client, "_run", fake_run)
    with pytest.raises(GBatchCliError) as exc_info:
        await client.get_job_state("x")
    assert exc_info.value.returncode == 1
    assert exc_info.value.stderr == stderr


async def test_list_json_parsing_and_malformed_outputs(tmp_path):
    """list_job_states extracts valid entries and raises on invalid/non-list JSON."""
    mixed_items = [
        {
            "name": f"projects/{PROJECT}/locations/{LOCATION}/jobs/j-1",
            "status": {"state": "RUNNING"},
        },
        "not-a-dict",
        {"name": "no-jobs-segment", "status": {"state": "RUNNING"}},
        {
            "name": f"projects/{PROJECT}/locations/{LOCATION}/jobs/j-2",
            "status": {"state": "SCHEDULED"},
        },
        {
            "name": f"projects/{PROJECT}/locations/{LOCATION}/jobs/j-bad",
            "status": "not-a-dict",
        },
    ]
    mixed_gcloud = _make_script(
        tmp_path,
        "gcloud_list_mixed",
        f"import json; print(json.dumps({mixed_items!r}))\n",
    )
    states = await GBatchCliClient(mixed_gcloud, PROJECT, LOCATION).list_job_states()
    assert states == {"j-1": "RUNNING", "j-2": "SCHEDULED"}

    bad_json_gcloud = _make_script(
        tmp_path, "gcloud_bad_json", "print('not valid json')\n"
    )
    with pytest.raises(GBatchCliError, match="Failed to parse"):
        await GBatchCliClient(bad_json_gcloud, PROJECT, LOCATION).list_job_states()

    non_list_gcloud = _make_script(
        tmp_path, "gcloud_non_list", 'print(\'{"jobs": []}\')\n'
    )
    with pytest.raises(GBatchCliError, match="Expected JSON list"):
        await GBatchCliClient(non_list_gcloud, PROJECT, LOCATION).list_job_states()


async def test_submit_failure_raises_batch_cli_error(gcloud, monkeypatch):
    """MOCK_GCLOUD_FAIL=submit makes submit_job raise GBatchCliError."""
    monkeypatch.setenv("MOCK_GCLOUD_FAIL", "submit")
    client = GBatchCliClient(gcloud, PROJECT, LOCATION)
    with pytest.raises(GBatchCliError) as exc_info:
        await client.submit_job("job-fail-0", {"labels": {"xqute": "true"}})
    assert isinstance(exc_info.value, GBatchTransportError)
    assert exc_info.value.returncode == 2
    assert "mock gcloud submit failed" in exc_info.value.stderr


async def test_cancel_failure_raises_batch_cli_error(gcloud, monkeypatch):
    """MOCK_GCLOUD_FAIL=cancel makes cancel_job raise GBatchCliError."""
    monkeypatch.setenv("MOCK_GCLOUD_FAIL", "cancel")
    client = GBatchCliClient(gcloud, PROJECT, LOCATION)
    with pytest.raises(GBatchCliError) as exc_info:
        await client.cancel_job("job-fail-0")
    assert isinstance(exc_info.value, GBatchTransportError)
    assert exc_info.value.returncode == 2
    assert "mock gcloud cancel failed" in exc_info.value.stderr


async def test_delete_failure_raises_batch_cli_error(gcloud, monkeypatch):
    """MOCK_GCLOUD_FAIL=delete makes delete_job raise GBatchCliError."""
    monkeypatch.setenv("MOCK_GCLOUD_FAIL", "delete")
    client = GBatchCliClient(gcloud, PROJECT, LOCATION)
    with pytest.raises(GBatchCliError) as exc_info:
        await client.delete_job("job-fail-0")
    assert isinstance(exc_info.value, GBatchTransportError)
    assert exc_info.value.returncode == 2
    assert "mock gcloud delete failed" in exc_info.value.stderr


@pytest.mark.parametrize(
    "fail_mode", ["delete-not-found", "delete-was-not-found"]
)
async def test_delete_absent_job_is_success(gcloud, monkeypatch, fail_mode):
    """A not-found delete means the job is already absent, so it succeeds."""
    monkeypatch.setenv("MOCK_GCLOUD_FAIL", fail_mode)
    client = GBatchCliClient(gcloud, PROJECT, LOCATION)
    await client.delete_job("job-absent-0")


async def test_delete_permission_denied_raises_batch_cli_error(tmp_path):
    """A delete failing for a reason other than absence still raises."""
    denied_gcloud = _make_script(
        tmp_path,
        "gcloud_delete_denied",
        "import sys\n"
        "print(\n"
        "    'ERROR: (gcloud.batch.jobs.delete) PERMISSION_DENIED: "
        "caller does not have permission',\n"
        "    file=sys.stderr,\n"
        ")\n"
        "sys.exit(1)\n",
    )
    client = GBatchCliClient(denied_gcloud, PROJECT, LOCATION)
    with pytest.raises(GBatchCliError) as exc_info:
        await client.delete_job("job-denied-0")
    assert exc_info.value.returncode == 1
    assert "PERMISSION_DENIED" in exc_info.value.stderr


async def test_scheduler_delete_absent_job_is_success(
    gcloud, workdir, monkeypatch
):
    """A pre-submit delete of an absent job must not abort the scheduler."""
    monkeypatch.setenv("MOCK_GCLOUD_FAIL", "delete-not-found")
    scheduler = GbatchScheduler(
        project=PROJECT,
        location=LOCATION,
        gcloud=gcloud,
        workdir=workdir,
        api="cli",
    )
    job = await scheduler.create_job(0, ["echo", "0"])
    # describe() reports no state for this jid, so the delete targets a job
    # that does not exist yet.
    await job.set_jid("absent")
    await scheduler._delete_job(job)


async def test_submit_with_absent_delete_succeeds(
    gcloud, workdir, monkeypatch
):
    """submit_job completes when the pre-submit delete hits NOT_FOUND."""
    monkeypatch.setenv("MOCK_GCLOUD_FAIL", "delete-not-found")
    scheduler = GbatchScheduler(
        project=PROJECT,
        location=LOCATION,
        gcloud=gcloud,
        workdir=workdir,
        api="cli",
    )
    job = await scheduler.create_job(0, ["echo", "0"])
    assert (await scheduler.submit_job(job)).startswith("gbatch-")


async def test_submit_job_does_not_fail_when_job_does_not_exist(
    gcloud, workdir, monkeypatch
):
    """The pre-submit describe of an absent job must not abort submission.

    Regression for 2.3.3: the real gcloud wording is "was not found" (spaces),
    not the "not_found" token, so every first-ever gbatch submit raised and the
    consumer died instead of submitting.
    """
    monkeypatch.setenv("MOCK_GCLOUD_FAIL", "describe-was-not-found")
    scheduler = GbatchScheduler(
        project=PROJECT,
        location=LOCATION,
        gcloud=gcloud,
        workdir=workdir,
        api="cli",
    )
    job = await scheduler.create_job(0, ["echo", "0"])
    assert (await scheduler.submit_job(job)).startswith("gbatch-")


async def test_list_failure_raises_batch_cli_error(gcloud, monkeypatch):
    """MOCK_GCLOUD_FAIL=list makes list_job_states raise GBatchCliError."""
    monkeypatch.setenv("MOCK_GCLOUD_FAIL", "list")
    client = GBatchCliClient(gcloud, PROJECT, LOCATION)
    with pytest.raises(GBatchCliError) as exc_info:
        await client.list_job_states()
    assert isinstance(exc_info.value, GBatchTransportError)
    assert exc_info.value.returncode == 2
    assert "mock gcloud list failed" in exc_info.value.stderr


async def test_cli_describe_error_falls_back_in_prefetch_job_states(
    gcloud, workdir, tmp_path, monkeypatch
):
    """A failing describe makes prefetch_job_states return None."""
    log_file = tmp_path / "gcloud.log"
    monkeypatch.setenv("MOCK_GCLOUD_LOG", str(log_file))
    monkeypatch.setenv("MOCK_GCLOUD_FAIL", "describe")

    scheduler = GbatchScheduler(
        project=PROJECT,
        location=LOCATION,
        gcloud=gcloud,
        workdir=workdir,
        api="cli",
    )
    job = await scheduler.create_job(0, ["echo", "0"])
    await job.set_jid("gbatch-cli-fb-0")
    await job.set_status(JobStatus.SUBMITTED)

    prefetched = await scheduler.prefetch_job_states([job], polling_counter=0)
    assert prefetched is None

    monkeypatch.delenv("MOCK_GCLOUD_FAIL")
    done = await scheduler.check_all_done([job], polling_counter=0)
    assert done is False

    calls = log_file.read_text(encoding="utf-8").splitlines()
    assert not any(c.startswith("batch jobs list") for c in calls)
    assert any(
        c.startswith("batch jobs describe gbatch-cli-fb-0") for c in calls
    )


async def test_cli_timeout_is_bounded_and_counted(workdir, tmp_path, monkeypatch):
    """A hanging gcloud is killed, reaped, and counted instead of blocking forever."""
    assert GBatchCliClient.DEFAULT_CLI_TIMEOUT == 60.0
    default = inspect.signature(GBatchCliClient._run).parameters["timeout"].default
    assert default == GBatchCliClient.DEFAULT_CLI_TIMEOUT

    slow_gcloud = _make_script(
        tmp_path, "gcloud_slow", "import time\ntime.sleep(30)\n"
    )
    # Shorten the effective default so the hang is proven without a 60 s wait;
    # the production default itself is asserted above.
    monkeypatch.setitem(GBatchCliClient._run.__kwdefaults__, "timeout", 0.2)

    scheduler = GbatchScheduler(
        project=PROJECT,
        location=LOCATION,
        gcloud=slow_gcloud,
        workdir=workdir,
        api="cli",
    )
    job = await scheduler.create_job(0, ["echo", "0"])
    await job.set_jid("gbatch-timeout-0")

    start = time.monotonic()
    with pytest.raises(GBatchCliError) as exc_info:
        await scheduler._get_job_status(job)
    elapsed = time.monotonic() - start

    assert "timed out after 0.2s" in str(exc_info.value)
    assert elapsed < 5
    assert scheduler._consecutive_status_failures == 1


async def test_cli_explicit_none_timeout_opts_out(gcloud):
    """timeout=None explicitly opts out of the default subprocess timeout."""
    client = GBatchCliClient(gcloud, PROJECT, LOCATION)
    returncode, stdout, stderr = await client._run(
        ["batch", "jobs", "describe", "job-abc-0"], timeout=None
    )
    assert returncode == 0
    assert "state: RUNNING" in stdout
    assert stderr == ""


async def test_scheduler_cli_kill_and_delete_propagate_batch_cli_error(
    gcloud, workdir, monkeypatch
):
    """GbatchScheduler.kill_job and _delete_job propagate GBatchCliError on CLI."""
    scheduler = GbatchScheduler(
        project=PROJECT,
        location=LOCATION,
        gcloud=gcloud,
        workdir=workdir,
        api="cli",
    )
    job = await scheduler.create_job(0, ["echo", "0"])
    await job.set_jid("gbatch-cli-err-0")

    monkeypatch.setenv("MOCK_GCLOUD_FAIL", "cancel")
    with pytest.raises(GBatchCliError) as exc_info:
        await scheduler.kill_job(job)
    assert exc_info.value.returncode == 2

    monkeypatch.setenv("MOCK_GCLOUD_FAIL", "delete")
    with pytest.raises(GBatchCliError) as exc_info:
        await scheduler._delete_job(job)
    assert exc_info.value.returncode == 2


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
    assert not any(c.startswith("batch jobs list") for c in calls)
    assert any(c.startswith("batch jobs describe gbatch-cli-0") for c in calls)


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
    assert not any(c.startswith("batch jobs list") for c in calls)
    assert any(
        c.startswith("batch jobs describe gbatch-cli-sweep-0") for c in calls
    )
