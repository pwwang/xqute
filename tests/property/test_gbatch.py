"""Property tests for Google Cloud Batch transports, config and polling."""

from __future__ import annotations

import asyncio
import json
import os
import shutil
import tempfile
from pathlib import Path

from hypothesis import HealthCheck, given, settings, strategies as st

from xqute.defaults import JobStatus
from xqute.job import Job
from xqute.path import SpecPath

SETTINGS = dict(
    max_examples=50,
    deadline=None,
    database=None,
    suppress_health_check=[HealthCheck.function_scoped_fixture],
)
WORD = st.from_regex(r"[A-Za-z0-9][A-Za-z0-9_.\-]{0,11}", fullmatch=True)
NAME = st.from_regex(r"[A-Za-z][A-Za-z0-9\-]{0,12}", fullmatch=True)
ALL_STATUSES = [
    JobStatus.INIT,
    JobStatus.QUEUED,
    JobStatus.SUBMITTED,
    JobStatus.RUNNING,
    JobStatus.KILLING,
    JobStatus.FINISHED,
    JobStatus.FAILED,
]


def _tmpdir(base: str) -> str:
    return tempfile.mkdtemp(dir=base, prefix="case-")


@settings(**SETTINGS)
@given(
    marker=st.sampled_from(
        ["was not found", "NOT_FOUND", "not_found", "not found",
         "does not exist"]
    ),
    access=st.sampled_from(
        [
            None,
            "permission denied",
            "PERMISSION_DENIED",
            "invalid_grant",
            "token expired",
            "HTTP 401",
            "HTTP 403",
            "gcloud could not be found",
        ]
    ),
    rc=st.integers(1, 255),
    jid=WORD,
    project=WORD,
    location=WORD,
    upper=st.booleans(),
    state=st.one_of(st.none(), st.from_regex(r"[A-Z_]{1,15}", fullmatch=True)),
    noise=st.from_regex(r"[0-9]{0,10}", fullmatch=True),
)
def test_gbatch_cli_not_found_vs_access_failure(
    marker, access, rc, jid, project, location, upper, state, noise
):
    """Absent-job wording yields UNKNOWN/success, access failures raise, and
    missing state lines parse as UNKNOWN without crashing."""
    from xqute.schedulers.gbatch_cli import GBatchCliClient, GBatchCliError

    class Client(GBatchCliClient):
        def __init__(self):
            super().__init__("gcloud", project, location)
            self.response = (0, "", "")

        async def _run(self, args, *, check=False, timeout=None):
            return self.response

    client = Client()

    msg = (
        f"ERROR: (gcloud.batch.jobs.describe) Could not fetch resource: "
        f"Resource 'projects/{project}/locations/{location}/jobs/{jid}' {marker}"
    )
    if access:
        msg = f"{msg}\n{access}"
    if upper:
        msg = msg.upper()
    client.response = (rc, "", msg)

    async def check():
        absent = access is None
        if absent:
            assert await client.get_job_state(jid) == "UNKNOWN"
            assert await client.delete_job(jid) is None
        else:
            for fn in (client.get_job_state, client.delete_job):
                try:
                    await fn(jid)
                except GBatchCliError as exc:
                    assert exc.returncode == rc
                    assert msg in exc.stderr
                else:
                    raise AssertionError("access failure was swallowed")
        client.response = (0, f"{noise}\nstate: {state}\n" if state else noise, "")
        expected = state if state else "UNKNOWN"
        assert await client.get_job_state(jid) == expected

    asyncio.run(check())


@settings(**SETTINGS)
@given(jid=WORD, project=WORD, location=WORD)
def test_gbatch_cli_command_argv_shapes(jid, project, location):
    """CLI cancel uses the GA command without 'alpha'; describe/delete/list
    use their documented argv and cancellation returns None."""
    from xqute.schedulers.gbatch_cli import GBatchCliClient

    class Client(GBatchCliClient):
        def __init__(self):
            super().__init__("gcloud", project, location)
            self.calls = []

        async def _run(self, args, *, check=False, timeout=None):
            self.calls.append(list(args))
            if args[:3] == ["batch", "jobs", "list"]:
                return 0, "[]", ""
            if "describe" in args:
                return 0, "state: RUNNING", ""
            return 0, "", ""

    client = Client()

    async def check():
        assert await client.cancel_job(jid) is None
        assert await client.delete_job(jid) is None
        assert await client.get_job_state(jid) == "RUNNING"
        assert await client.list_job_states() == {}

    asyncio.run(check())
    assert client.calls[0] == [
        "batch", "jobs", "cancel", jid, "--project", project,
        "--location", location, "--quiet",
    ]
    assert "alpha" not in client.calls[0]
    assert client.calls[1] == [
        "batch", "jobs", "delete", jid, "--project", project,
        "--location", location,
    ]
    assert client.calls[2] == [
        "batch", "jobs", "describe", jid, "--project", project,
        "--location", location,
    ]
    assert client.calls[3][:3] == ["batch", "jobs", "list"]
    assert "--filter" in client.calls[3]
    assert "labels.xqute=true" in client.calls[3]
    assert "--format=json" in client.calls[3]


@settings(**SETTINGS)
@given(cleanups=st.integers(1, 5), project=WORD, location=WORD)
def test_gbatch_cleanup_reuses_client_across_runs(cleanups, project, location):
    """cleanup closes the client without discarding it; repeated cleanup and
    subsequent client lookup keep returning the same usable transport."""
    from xqute.schedulers.gbatch_scheduler import GbatchScheduler

    class FakeClient:
        def __init__(self):
            self.close_count = 0

        async def close(self):
            self.close_count += 1

    scheduler = GbatchScheduler(
        workdir="gs://bucket/work", project=project, location=location, api="cli"
    )
    fake = FakeClient()
    scheduler._transport = "cli"
    scheduler._api_client = fake

    async def check():
        for _ in range(cleanups):
            await scheduler.cleanup()
        assert scheduler._api_client is fake
        assert fake.close_count == cleanups
        assert await scheduler._client() is fake
        await scheduler.cleanup()
        assert scheduler._api_client is fake
        assert fake.close_count == cleanups + 1

    asyncio.run(check())


@settings(**SETTINGS)
@given(
    prefix=st.lists(st.booleans(), max_size=4),
    suffix=st.lists(st.booleans(), max_size=4),
    index=st.integers(0, 1000),
)
def test_gbatch_consecutive_status_failure_bound_and_reset(tmp_path, prefix, suffix, index):
    """Consecutive status-query failures are bounded and any success resets
    the failure streak."""
    from xqute.schedulers.gbatch_scheduler import GbatchScheduler
    from xqute.schedulers.gbatch_transport import GBatchTransportError

    base = str(tmp_path)
    sequence = prefix + [False] * 5 + suffix
    limit = 5

    async def check():
        d = _tmpdir(base)
        try:
            scheduler = GbatchScheduler(
                workdir="gs://bucket/work",
                project="proj",
                location="loc",
                api="cli",
            )
            workdir = SpecPath(d)
            job = Job(index=index, cmd=["true"], workdir=workdir)
            os.makedirs(os.fspath(job.metadir), exist_ok=True)
            Path(os.fspath(job.jid_file)).write_text(f"jid-{index}", encoding="utf-8")

            outcomes = list(sequence)

            class FakeTransport:
                async def get_job_state(self, jid):
                    ok = outcomes.pop(0)
                    if not ok:
                        raise GBatchTransportError("boom")
                    return "RUNNING"

            scheduler._transport = "cli"
            scheduler._api_client = FakeTransport()

            streak = 0
            for step, ok in enumerate(sequence):
                if ok:
                    assert await scheduler._get_job_status(job) == "RUNNING"
                    streak = 0
                    assert scheduler._consecutive_status_failures == 0
                else:
                    streak += 1
                    try:
                        await scheduler._get_job_status(job)
                    except GBatchTransportError as exc:
                        text = str(exc)
                        if streak >= limit:
                            assert str(streak) in text
                            assert "limit" in text.lower() or "consecutive" in text.lower()
                        else:
                            assert "boom" in text
                    else:
                        raise AssertionError(f"failure at step {step} was not raised")
                    assert scheduler._consecutive_status_failures == streak
        finally:
            shutil.rmtree(d, ignore_errors=True)

    asyncio.run(check())


@settings(max_examples=30, deadline=None, database=None,
          suppress_health_check=[HealthCheck.function_scoped_fixture])
@given(
    statuses=st.lists(st.sampled_from(ALL_STATUSES), min_size=1, max_size=4),
    moved=st.lists(st.booleans(), min_size=1, max_size=4),
    counter=st.integers(0, 20),
    sri=st.integers(1, 4),
    ri=st.integers(1, 4),
    use_prefetched=st.booleans(),
)
def test_gbatch_prefetch_scope_and_cadence(
    tmp_path, statuses, moved, counter, sri, ri, use_prefetched
):
    """Only active jobs on cadence (and not already moved on disk) are queried;
    inactive jobs and moved jobs are skipped."""
    from xqute.schedulers.gbatch_scheduler import GbatchScheduler

    base = str(tmp_path)
    moved = (moved * 4)[: len(statuses)]

    async def check():
        d = _tmpdir(base)
        try:
            Sched = type(
                "Sched", (GbatchScheduler,), {"submitted_recheck_interval": sri}
            )
            scheduler = Sched(
                workdir="gs://bucket/work",
                project="proj",
                location="loc",
                api="cli",
                recheck_interval=ri,
            )
            workdir = SpecPath(d)
            jobs = []
            for i, status in enumerate(statuses):
                job = Job(index=i, cmd=["true"], workdir=workdir)
                os.makedirs(os.fspath(job.metadir), exist_ok=True)
                Path(os.fspath(job.jid_file)).write_text(f"j-{i}", encoding="utf-8")
                job._status = status
                jobs.append(job)

            queried = []
            queried_set = set()

            class FakeTransport:
                async def get_job_state(self, jid):
                    queried.append(jid)
                    queried_set.add(jid)
                    return "RUNNING"

                async def list_job_states(self):
                    raise AssertionError("polling must not call list_job_states")

            scheduler._transport = "cli"
            scheduler._api_client = FakeTransport()

            prefetched = None
            if use_prefetched:
                prefetched = {}
                for i, status in enumerate(statuses):
                    if moved[i]:
                        prefetched[i] = (status + 1) % 8

            result = await scheduler.prefetch_job_states(
                jobs,
                polling_counter=counter,
                prefetched_statuses=prefetched,
            )
            expected_indices = []
            for i, status in enumerate(statuses):
                if (
                    prefetched is not None
                    and prefetched.get(i) is not None
                    and prefetched.get(i) != status
                ):
                    continue
                if status == JobStatus.SUBMITTED and counter % sri == 0:
                    expected_indices.append(i)
                elif status == JobStatus.RUNNING and (counter + 1) % ri == 0:
                    expected_indices.append(i)
            expected_jids = {f"j-{i}" for i in expected_indices}
            assert queried_set == expected_jids
            assert len(queried) == len(expected_jids)
            assert set(result or {}) == set(expected_indices)
            for i in expected_indices:
                assert result[i] == "RUNNING"
        finally:
            shutil.rmtree(d, ignore_errors=True)

    asyncio.run(check())


@settings(**SETTINGS)
@given(project=WORD, location=WORD)
def test_gbatch_lazy_client_resolution_when_post_init_skipped(project, location):
    """A subclass overriding post_init without super() still gets a resolved,
    cached client on first client access."""
    from xqute.schedulers.gbatch_cli import GBatchCliClient
    from xqute.schedulers.gbatch_scheduler import GbatchScheduler

    class SkipPostInit(GbatchScheduler):
        async def post_init(self):
            return None

    scheduler = SkipPostInit(
        workdir="gs://bucket/work",
        project=project,
        location=location,
        api="cli",
    )
    assert scheduler._api_client is None
    assert scheduler._transport is None

    async def check():
        c1 = await scheduler._client()
        c2 = await scheduler._client()
        assert c1 is not None
        assert c1 is c2
        assert isinstance(c1, GBatchCliClient)
        assert scheduler._transport == "cli"

    asyncio.run(check())


def test_gbatch_transport_resolution_fallback_and_verification(monkeypatch):
    """Auto mode falls back to CLI on REST 401/403 or unreachable ADC only
    when gcloud exists and passes an auth probe; rest mode never falls back."""
    import aiohttp
    import xqute.schedulers.gbatch_scheduler as gm
    from xqute.schedulers.gbatch_api import GBatchApiError
    from xqute.schedulers.gbatch_cli import GBatchCliClient, GBatchCliError
    from xqute.schedulers.gbatch_scheduler import GbatchScheduler

    holder = {}

    class FakeRest:
        def __init__(self, project, location):
            self.project = project
            self.location = location
            self.closed = 0

        async def get_job(self, jid):
            holder["probes"] = holder.get("probes", 0) + 1
            failure = holder["failure"]
            if failure == "adc":
                raise aiohttp.ClientError("metadata server unreachable")
            if failure == "401":
                raise GBatchApiError(401, "unauthorized")
            if failure == "403":
                raise GBatchApiError(403, "forbidden")
            raise GBatchApiError(500, "server error")

        async def close(self):
            self.closed += 1
            holder["closed"] = holder.get("closed", 0) + 1

    def fake_import():
        return FakeRest, GBatchApiError

    monkeypatch.setattr(gm, "_import_gbatch_api", fake_import)
    monkeypatch.setattr(
        gm.shutil,
        "which",
        lambda name: "/usr/bin/gcloud" if holder.get("which") else None,
    )

    async def fake_check_auth(self, timeout=30.0):
        holder["auth_checks"] = holder.get("auth_checks", 0) + 1
        if not holder["auth_ok"]:
            raise GBatchCliError(
                1, "You do not currently have an active account selected."
            )

    monkeypatch.setattr(GBatchCliClient, "check_auth", fake_check_auth)

    @settings(max_examples=50, deadline=None, database=None)
    @given(
        failure=st.sampled_from(["adc", "401", "403", "500"]),
        api=st.sampled_from(["auto", "rest"]),
        which=st.booleans(),
        auth_ok=st.booleans(),
        project=NAME,
        location=WORD,
    )
    def check(failure, api, which, auth_ok, project, location):
        holder.clear()
        holder.update(
            failure=failure, which=which, auth_ok=auth_ok, probes=0, closed=0,
            auth_checks=0,
        )
        scheduler = GbatchScheduler(
            workdir="gs://bucket/work",
            project=project,
            location=location,
            api=api,
        )

        async def run():
            try:
                await scheduler._resolve_transport()
            except Exception as exc:
                return exc
            return None

        exc = asyncio.run(run())

        if api == "rest":
            assert isinstance(exc, (GBatchApiError, aiohttp.ClientError))
            assert scheduler._transport is None
            assert scheduler._api_client is None
            assert holder["auth_checks"] == 0
            assert holder["closed"] == 1
            return

        if failure == "500":
            assert isinstance(exc, GBatchApiError)
            assert scheduler._transport is None
            assert holder["auth_checks"] == 0
            assert holder["closed"] == 1
            return

        if not which:
            assert isinstance(exc, RuntimeError)
            assert "gcloud" in str(exc)
            assert scheduler._transport is None
            assert holder["auth_checks"] == 0
            assert holder["closed"] == 1
            return

        assert holder["auth_checks"] == 1
        assert holder["closed"] == 1
        if not auth_ok:
            assert isinstance(exc, RuntimeError)
            assert "active account" in str(exc) and "not usable" in str(exc)
            assert scheduler._transport is None
            assert scheduler._api_client is None
            return

        assert exc is None
        assert scheduler._transport == "cli"
        assert isinstance(scheduler._api_client, GBatchCliClient)
        assert holder["probes"] == 1

    check()


@settings(max_examples=25, deadline=None, database=None)
@given(
    tail=st.lists(WORD, min_size=0, max_size=2),
    host_tail=st.lists(WORD, min_size=1, max_size=2),
    target_tail=st.lists(WORD, min_size=1, max_size=2),
    mode=st.sampled_from([None, "rw", "ro"]),
    repeats=st.integers(1, 3),
    has_user_volume=st.booleans(),
)
def test_gbatch_post_init_idempotent_and_mount_policy(
    tail, host_tail, target_tail, mode, repeats, has_user_volume
):
    """Repeated post_init keeps config volumes identical, preserves user
    volumes and mount entries, and rejects read-only mounts."""
    from xqute.schedulers.gbatch_scheduler import GbatchScheduler

    workdir = "gs://bucket/" + "/".join(tail or ["work"])
    mount_spec = (
        f"gs://host-bucket/{'/'.join(host_tail)}:"
        f"/mnt/disks/{'/'.join(target_tail)}"
    )
    if mode is not None:
        mount_spec += f":{mode}"
    user_vol = {
        "gcs": {"remotePath": "user-bucket/object"},
        "mountPath": "/mnt/user",
    }
    kwargs = {}
    if has_user_volume:
        kwargs["taskGroups"] = [{"taskSpec": {"volumes": [dict(user_vol)]}}]

    scheduler = GbatchScheduler(
        workdir=workdir,
        project="proj",
        location="loc",
        api="cli",
        mount=mount_spec,
        **kwargs,
    )

    async def check():
        configs = []
        if mode == "ro":
            try:
                await scheduler.post_init()
            except ValueError as exc:
                assert "read-only" in str(exc).lower() or "ro" in str(exc)
            else:
                raise AssertionError("read-only mount was accepted")
            return
        for _ in range(repeats):
            await scheduler.post_init()
            configs.append(json.loads(json.dumps(scheduler.config)))
        first = configs[0]
        for cfg in configs[1:]:
            assert cfg == first
        volumes = first["taskGroups"][0]["taskSpec"]["volumes"]
        if has_user_volume:
            assert user_vol in volumes
        expected_mount = {
            "gcs": {"remotePath": f"host-bucket/{'/'.join(host_tail)}"},
            "mountPath": f"/mnt/disks/{'/'.join(target_tail)}",
        }
        assert volumes.count(expected_mount) == 1
        pairs = [(v.get("gcs", {}).get("remotePath"), v.get("mountPath")) for v in volumes]
        assert len(pairs) == len(set(pairs))

    asyncio.run(check())


@settings(max_examples=30, deadline=None, database=None)
@given(
    localpart=st.from_regex(r"[A-Za-z0-9._\-]{1,120}", fullmatch=True),
    domain=st.from_regex(r"[A-Za-z0-9.\-]{1,30}", fullmatch=True),
    with_sa=st.booleans(),
    custom_value=WORD,
)
def test_gbatch_service_account_labels_are_bounded(
    localpart, domain, with_sa, custom_value
):
    """The service-account label is the 63-char local part under 'sacct'; no
    'email' label is emitted and user labels survive."""
    from xqute.schedulers.gbatch_scheduler import GbatchScheduler

    kwargs = {"labels": {"custom": custom_value}}
    if with_sa:
        kwargs["service_account"] = f"{localpart}@{domain}"
    scheduler = GbatchScheduler(
        workdir="gs://bucket/work",
        project="proj",
        location="loc",
        api="cli",
        **kwargs,
    )
    labels = scheduler.config["labels"]
    assert "email" not in labels
    assert labels["xqute"] == "true"
    assert labels["custom"] == custom_value
    if with_sa:
        assert labels["sacct"] == localpart[:63]
        assert len(labels["sacct"]) <= 63
    else:
        assert "sacct" not in labels


@settings(max_examples=20, deadline=None, database=None,
          suppress_health_check=[HealthCheck.function_scoped_fixture])
@given(
    index=st.integers(0, 1000),
    image=WORD,
    entrypoint=st.one_of(st.none(), st.from_regex(r"/[A-Za-z0-9/_.-]{1,20}", fullmatch=True)),
    commands=st.sampled_from(
        [None, [], ["-c"], ["echo hi"], ["{lang} {script}"], ["{script}"]]
    ),
)
def test_gbatch_container_commands_include_entrypoint_and_script(
    tmp_path, index, image, entrypoint, commands
):
    """Container job configs always have a non-empty entrypoint, include the
    wrapped script path, and do not mutate shared scheduler config."""
    from xqute.schedulers.gbatch_scheduler import GbatchScheduler

    base = str(tmp_path)

    async def check():
        d = _tmpdir(base)
        try:
            workdir = SpecPath(d)
            scheduler = GbatchScheduler(
                workdir=d,
                project="proj",
                location="loc",
                api="cli",
                image_uri=image,
                entrypoint=entrypoint,
                commands=None if commands is None else list(commands),
            )
            job = Job(index=index, cmd=["true"], workdir=workdir)
            os.makedirs(os.fspath(job.metadir), exist_ok=True)
            conf_file = await scheduler.job_config_file(job)
            assert isinstance(conf_file, SpecPath)
            cfg = json.loads(Path(os.fspath(conf_file)).read_text(encoding="utf-8"))
            container = cfg["taskGroups"][0]["taskSpec"]["runnables"][0]["container"]
            assert container.get("entrypoint")
            script_path = str(
                scheduler.wrapped_job_script_path(job).mounted
            )
            cmds = container["commands"]
            assert any(script_path in str(c) for c in cmds)
            if entrypoint and any("{script}" in str(c) for c in commands or []):
                assert all("{script}" not in str(c) for c in cmds)
            # Shared config must not accumulate job-specific commands.
            original = scheduler.config["taskGroups"][0]["taskSpec"]["runnables"][0]
            assert script_path not in json.dumps(original)
        finally:
            shutil.rmtree(d, ignore_errors=True)

    asyncio.run(check())
