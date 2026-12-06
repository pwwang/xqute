"""Tests for container scheduler"""

import asyncio
import os
import signal
import stat
import pytest  # type: ignore
import shlex
import tempfile
from panpath import PanPath
from unittest.mock import patch, MagicMock
from xqute.defaults import JobStatus
from xqute.utils import close_subprocess

from xqute.schedulers.container_scheduler import ContainerScheduler


@pytest.fixture(scope="module")
def mock_bin_path():
    """Fixture to provide path to mock binaries"""
    p = PanPath(__file__).parent / "mocks"
    docker_bin = p / "docker"
    docker_bin.chmod(docker_bin.stat().st_mode | stat.S_IEXEC)
    apptainer_bin = p / "apptainer"
    apptainer_bin.chmod(apptainer_bin.stat().st_mode | stat.S_IEXEC)
    return str(p)


async def test_init_docker(mock_bin_path, temp_workdir):
    """Test initialization with docker"""
    scheduler = ContainerScheduler(
        image="ubuntu:20.04",
        workdir=temp_workdir,
        bin=mock_bin_path + "/docker",
    )
    assert scheduler.image == "ubuntu:20.04"
    assert scheduler.bin.endswith("docker")  # type: ignore
    assert isinstance(scheduler.entrypoint, list)
    assert isinstance(scheduler.volumes, list)
    # assert isinstance(scheduler.envs, dict)

    scheduler = ContainerScheduler(
        image="docker://ubuntu:20.04",
        workdir=temp_workdir,
        volumes=["/tmp:/container/path"],
        # envs={"VAR1": "value1", "VAR2": "value2"},
        bin_args=["--privileged", "--network=host"],
        bin=mock_bin_path + "/docker",
    )
    await scheduler.post_init()
    assert scheduler.image == "ubuntu:20.04"
    assert "/tmp:/container/path" in scheduler.volumes
    # assert scheduler.envs["VAR1"] == "value1"
    # assert scheduler.envs["VAR2"] == "value2"
    assert "--privileged" in scheduler.bin_args
    assert "--network=host" in scheduler.bin_args


def test_init_scheduler_using_mount_and_volumes():
    """Test initialization with 'mount' and 'volumes'"""
    expected_msg = (
        "You can't specify both 'mount' and 'volumes' arguments. "
        "Use only one of them."
    )
    with pytest.raises(ValueError, match=expected_msg):
        ContainerScheduler(
            image="ubuntu:20.04",
            workdir="/tmp",
            mount=["/host/path:/container/path"],  # type: ignore
            volumes=["/host/path:/container/path"],  # type: ignore
        )

    expected_msg = (
        "You can't specify both 'mount_as_cwd' and 'volume_as_cwd' arguments. "
        "Use only one of them."
    )
    with pytest.raises(ValueError, match=expected_msg):
        ContainerScheduler(
            image="ubuntu:20.04",
            workdir="/tmp",
            mount_as_cwd="/host/path",  # type: ignore
            volume_as_cwd="/host/path",  # type: ignore
        )

    expected_msg = (
        "You can't specify both 'volume_as_cwd' and 'cwd' arguments. "
        "Use only one of them."
    )
    with pytest.raises(ValueError, match=expected_msg):
        ContainerScheduler(
            image="ubuntu:20.04",
            workdir="/tmp",
            volume_as_cwd="/host/path",
            cwd="/container/path",
        )


async def test_named_volume_handling(temp_workdir, mock_bin_path):
    """Test handling of named volumes"""
    host_dir = temp_workdir / "dir1"
    await host_dir.a_mkdir(parents=True, exist_ok=True)
    host_file = temp_workdir / "dir2" / "file.txt"
    await host_file.parent.a_mkdir(parents=True, exist_ok=True)
    await host_file.a_write_text("test content")
    scheduler = ContainerScheduler(
        image="ubuntu:20.04",
        workdir=temp_workdir,
        volumes=[f"DIR={host_dir}", f"FILE={host_file}"],
        bin=mock_bin_path + "/docker",
    )
    await scheduler.post_init()
    assert len(scheduler.volumes) == 3
    assert (
        scheduler.volumes[0]
        == f"{str(host_dir)}:{ContainerScheduler.DEFAULT_MOUNTED_ROOT}/NAMED_MOUNTS/DIR"
    )
    assert scheduler.volumes[1] == (
        f"{str(host_file.parent)}:{ContainerScheduler.DEFAULT_MOUNTED_ROOT}/"
        "NAMED_MOUNTS/FILE/dir2"
    )
    assert (
        scheduler._path_envs["DIR"]
        == f"{ContainerScheduler.DEFAULT_MOUNTED_ROOT}/NAMED_MOUNTS/DIR"
    )
    assert (
        scheduler._path_envs["FILE"]
        == f"{ContainerScheduler.DEFAULT_MOUNTED_ROOT}/NAMED_MOUNTS/FILE/dir2/file.txt"
    )

    job = await scheduler.create_job(0, ["echo", "Hello"])
    init_cmd = scheduler.jobcmd_init(job)
    assert f"export DIR={shlex.quote(scheduler._path_envs['DIR'])}" in init_cmd
    assert f"export FILE={shlex.quote(scheduler._path_envs['FILE'])}" in init_cmd


@pytest.mark.parametrize("runtime, flag", [("docker", "-v"), ("apptainer", "--bind")])
async def test_named_volume_modes(temp_workdir, mock_bin_path, runtime, flag):
    """Named mounts accept :ro and :rw and pass them through to runtime bindings."""
    host_dir = temp_workdir / "dir1"
    await host_dir.a_mkdir(parents=True, exist_ok=True)
    host_file = temp_workdir / "dir2" / "file.txt"
    await host_file.parent.a_mkdir(parents=True, exist_ok=True)
    await host_file.a_write_text("test content")
    scheduler = ContainerScheduler(
        image="ubuntu:20.04",
        workdir=temp_workdir,
        volumes=[f"DIR:rw={host_dir}", f"FILE:ro={host_file}"],
        bin=f"{mock_bin_path}/{runtime}",
    )
    await scheduler.post_init()

    root = ContainerScheduler.DEFAULT_MOUNTED_ROOT
    assert f"{host_dir}:{root}/NAMED_MOUNTS/DIR:rw" in scheduler.volumes
    assert f"{host_file.parent}:{root}/NAMED_MOUNTS/FILE/dir2:ro" in scheduler.volumes

    job = await scheduler.create_job(0, ["echo", "Hello"])
    command = shlex.split(scheduler.jobcmd_shebang(job))
    bindings = [command[i + 1] for i, item in enumerate(command) if item == flag]
    assert f"{host_dir}:{root}/NAMED_MOUNTS/DIR:rw" in bindings
    assert f"{host_file.parent}:{root}/NAMED_MOUNTS/FILE/dir2:ro" in bindings

    init_cmd = scheduler.jobcmd_init(job)
    assert f"export DIR={root}/NAMED_MOUNTS/DIR" in init_cmd
    assert f"export FILE={root}/NAMED_MOUNTS/FILE/dir2/file.txt" in init_cmd

    # sched = ContainerScheduler(
    #     image="ubuntu:20.04",
    #     workdir=temp_workdir,
    #     volumes=["DATA=/non/existent/path"],
    # )
    # with pytest.raises(FileNotFoundError):
    #     await sched.post_init()


@pytest.mark.parametrize(
    "kwargs",
    [{}, {"volume_as_cwd": "/work"}],
    ids=["plain", "volume_as_cwd"],
)
async def test_post_init_is_idempotent(mock_bin_path, kwargs):
    """A repeated post_init() must not duplicate mounts."""
    scheduler = ContainerScheduler(
        image="ubuntu:20.04",
        volumes=["/data:/mnt/data:ro"],
        bin=mock_bin_path + "/docker",
        **kwargs,
    )
    await scheduler.post_init()
    first = list(scheduler.volumes)
    await scheduler.post_init()
    assert scheduler.volumes == first
    assert scheduler.volumes.count("/data:/mnt/data:ro") == 1


async def test_volume_as_cwd_no_workdir(mock_bin_path):
    """Test that volume_as_cwd without workdir"""
    scheduler = ContainerScheduler(
        image="ubuntu:20.04",
        volume_as_cwd="/tmp",
        bin=mock_bin_path + "/docker",
    )
    await scheduler.post_init()
    assert scheduler.cwd == "/mnt/disks/.cwd"
    assert "cd /mnt/disks/.cwd" in scheduler.jobcmd_wrapper_init
    assert str(scheduler.workdir) == "/tmp/.xqute"
    assert str(scheduler.workdir.mounted) == "/mnt/disks/.cwd/.xqute"
    volumes = scheduler.volumes
    assert len(volumes) == 1
    assert volumes[0] == "/tmp:/mnt/disks/.cwd"


async def test_volume_as_cwd_and_workdir(temp_workdir, mock_bin_path):
    """Test that volume_as_cwd and workdir are handled correctly"""
    scheduler = ContainerScheduler(
        image="ubuntu:20.04",
        workdir=temp_workdir,
        volume_as_cwd="/tmp",
        bin=mock_bin_path + "/docker",
    )
    await scheduler.post_init()
    assert scheduler.cwd == "/mnt/disks/.cwd"
    assert "cd /mnt/disks/.cwd" in scheduler.jobcmd_wrapper_init
    assert scheduler.workdir == temp_workdir
    assert str(scheduler.workdir.mounted) == "/mnt/disks/.xqute"
    volumes = scheduler.volumes
    assert len(volumes) == 2
    assert f"{temp_workdir}:/mnt/disks/.xqute" in volumes
    assert "/tmp:/mnt/disks/.cwd" in volumes


async def test_volume_as_cwd_and_mounted_workdir(temp_workdir, mock_bin_path):
    """Test that volume_as_cwd and mounted_workdir are handled correctly"""
    scheduler = ContainerScheduler(
        image="ubuntu:20.04",
        mounted_workdir="/container/workdir",
        volume_as_cwd="/tmp",
        bin=mock_bin_path + "/docker",
    )
    await scheduler.post_init()
    assert scheduler.cwd == "/mnt/disks/.cwd"
    assert "cd /mnt/disks/.cwd" in scheduler.jobcmd_wrapper_init
    assert str(scheduler.workdir) == "/tmp/.xqute"
    assert str(scheduler.workdir.mounted) == "/container/workdir"
    volumes = scheduler.volumes
    assert len(volumes) == 2
    assert "/tmp/.xqute:/container/workdir" in volumes
    assert "/tmp:/mnt/disks/.cwd" in volumes


def test_init_binary_not_found(temp_workdir):
    """Test initialization with non-existent binary"""
    expected_msg = "Container runtime binary 'docker_not_exist' not found"
    with pytest.raises(ValueError, match=expected_msg):
        ContainerScheduler(
            image="ubuntu:20.04",
            workdir=temp_workdir,
            bin="docker_not_exist",
        )


async def test_jobcmd_shebang_docker(temp_workdir, mock_bin_path):
    """Test job command shebang generation for docker"""
    scheduler = ContainerScheduler(
        image="ubuntu:20.04",
        volumes=["/tmp:/container"],
        workdir=temp_workdir,
        bin=mock_bin_path + "/docker",
    )
    await scheduler.post_init()

    job = MagicMock(envs={"TEST_ENV": "test_value"})
    job.workdir = temp_workdir

    shebang = scheduler.jobcmd_shebang(job)

    assert "docker" in shebang
    assert "run --rm" in shebang
    assert "-e TEST_ENV=test_value" in shebang
    assert "-v /tmp:/container" in shebang
    assert "--workdir" in shebang
    assert "ubuntu:20.04" in shebang


@pytest.mark.parametrize("runtime, flag", [("docker", "-v"), ("apptainer", "--bind")])
async def test_jobcmd_shebang_preserves_volume_modes(
    mock_bin_path, temp_workdir, runtime, flag
):
    scheduler = ContainerScheduler(
        image="ubuntu:20.04",
        bin=f"{mock_bin_path}/{runtime}",
        workdir=temp_workdir,
        volumes=[
            "/read:/container/read:ro",
            "/write:/container/write:rw",
            "/default:/container/default",
            "a:/container/letter:ro",
        ],
    )
    await scheduler.post_init()
    command = shlex.split(scheduler.jobcmd_shebang(MagicMock(envs={})))
    bindings = [command[i + 1] for i, item in enumerate(command) if item == flag]
    assert "/read:/container/read:ro" in bindings
    assert "/write:/container/write:rw" in bindings
    assert "/default:/container/default" in bindings
    assert "a:/container/letter:ro" in bindings


async def test_jobcmd_shebang_preserves_nested_modes(mock_bin_path, temp_workdir):
    scheduler = ContainerScheduler(
        image="ubuntu:20.04",
        bin=f"{mock_bin_path}/docker",
        workdir=temp_workdir,
        volumes=[
            "/data:/mnt/data",
            "/data/sub:/mnt/data/sub:ro",
            "/data/sub/leaf:/mnt/data/sub/leaf:rw",
        ],
    )
    await scheduler.post_init()
    command = shlex.split(scheduler.jobcmd_shebang(MagicMock(envs={})))
    bindings = [command[i + 1] for i, item in enumerate(command) if item == "-v"]
    assert "/data:/mnt/data" in bindings
    assert "/data/sub:/mnt/data/sub:ro" in bindings
    assert "/data/sub/leaf:/mnt/data/sub/leaf:rw" in bindings


async def test_jobcmd_shebang_apptainer(mock_bin_path, temp_workdir):
    """Test job command shebang generation for apptainer"""
    apptainer_bin = PanPath(mock_bin_path) / "apptainer"

    scheduler = ContainerScheduler(
        image="ubuntu:20.04",
        bin=str(apptainer_bin),
        # envs={"TEST_ENV": "test_value"},
        volumes=["/tmp:/container"],
        workdir=temp_workdir,
    )
    await scheduler.post_init()
    job = MagicMock(envs={"TEST_ENV": "test_value"})
    job.workdir = temp_workdir

    shebang = scheduler.jobcmd_shebang(job)

    assert "apptainer run " in shebang
    assert "--env TEST_ENV=test_value" in shebang
    assert "--bind /tmp:/container" in shebang
    assert "--pwd" in shebang
    assert "ubuntu:20.04" in shebang


def test_jobcmd_shebang_with_entrypoint_list(mock_bin_path, temp_workdir):
    """Test job command shebang with entrypoint as list"""
    with patch.dict(os.environ, {"PATH": mock_bin_path}):
        scheduler = ContainerScheduler(
            image="ubuntu:20.04", entrypoint=["python3", "-u"], workdir=temp_workdir
        )

        job = MagicMock()
        job.workdir = temp_workdir

        shebang = scheduler.jobcmd_shebang(job)

        assert "python3 -u" in shebang


def test_docker_cwd(mock_bin_path, temp_workdir):
    """Test that Apptainer uses the correct working directory"""
    docker_bin = PanPath(mock_bin_path) / "docker"

    scheduler = ContainerScheduler(
        image="ubuntu:20.04",
        bin=str(docker_bin),
        workdir=temp_workdir,
        cwd="/custom/cwd",
    )

    job = MagicMock()
    job.workdir = temp_workdir

    shebang = scheduler.jobcmd_shebang(job)

    assert "--workdir /custom/cwd" in shebang


@pytest.fixture
def temp_workdir():
    """Fixture to provide temporary working directory"""
    with tempfile.TemporaryDirectory() as tmpdir:
        yield PanPath(tmpdir)


async def test_scheduler(mock_bin_path, temp_workdir):

    docker_bin = PanPath(mock_bin_path) / "docker"

    host_dir = temp_workdir / "host"
    mounted_dir = temp_workdir / "mounted"
    host_dir.mkdir(parents=True, exist_ok=True)
    mounted_dir.symlink_to(host_dir)

    scheduler = ContainerScheduler(
        bin=str(docker_bin),
        image="ubuntu:20.04",
        workdir=host_dir,
        mounted_workdir=mounted_dir,
    )
    job = await scheduler.create_job(0, ["echo", "1"])
    wrapt_script = str((await scheduler.wrapped_job_script(job)).mounted)
    assert wrapt_script == str(mounted_dir / "0" / "job.wrapped.container-docker")

    pid = await scheduler.submit_job(job)
    assert isinstance(pid, int)


async def test_submit_job_before_stdout_exists(mock_bin_path, temp_workdir):
    """Return pid when stdout_file does not exist after sleep."""
    docker_bin = PanPath(mock_bin_path) / "docker"

    host_dir = temp_workdir / "host"
    mounted_dir = temp_workdir / "mounted"
    host_dir.mkdir(parents=True, exist_ok=True)
    mounted_dir.symlink_to(host_dir)

    class SlowStartContainerScheduler(ContainerScheduler):
        SUBMIT_JOB_SLEEP = 0.05

    scheduler = SlowStartContainerScheduler(
        bin=str(docker_bin),
        image="ubuntu:20.04",
        workdir=host_dir,
        mounted_workdir=mounted_dir,
        entrypoint=["bash", "-c", 'sleep 0.8; exec bash "$1"', "_"],
    )
    job = await scheduler.create_job(0, ["echo", "1"])

    pid = await scheduler.submit_job(job)
    assert isinstance(pid, int)
    assert not await job.stdout_file.a_exists()

    await job.set_jid(pid)
    await job.set_status(JobStatus.SUBMITTED)

    async def wait_finished():
        while await job.get_status(True) != JobStatus.FINISHED:
            await asyncio.sleep(0.05)

    await asyncio.wait_for(wait_finished(), timeout=10)
    assert await job.get_rc() == 0

    # The wrapper writes FINISHED just before it exits, so the child may still
    # be alive here. Wait for the watcher to reap it and close its transport
    # before the test's event loop is torn down.
    for _ in range(1000):
        if job.index not in scheduler._processes:
            break
        await asyncio.sleep(0.01)
    assert job.index not in scheduler._processes


async def test_submission_failure(temp_workdir):

    host_dir = temp_workdir / "host"
    mounted_dir = temp_workdir / "mounted"
    host_dir.mkdir(parents=True, exist_ok=True)
    mounted_dir.symlink_to(host_dir)

    scheduler = ContainerScheduler(
        bin="false",
        image="ubuntu:20.04",
        workdir=host_dir,
        mounted_workdir=mounted_dir,
    )
    job = await scheduler.create_job(0, ["echo", "1"])

    assert await scheduler.submit_job_and_update_status(job) is None
    assert await scheduler.job_is_running(job) is False
    assert await job.get_status(True) == JobStatus.FAILED
    assert "Failed to submit job" in await job.stderr_file.a_read_text()


async def test_using_cwd(mock_bin_path):
    """Test that using cwd is handled correctly"""
    scheduler = ContainerScheduler(
        image="ubuntu:20.04",
        mounted_workdir="/tmp/workdir",
        mount="/tmp:/container",
        cwd="/container/cwd",
        bin=mock_bin_path + "/docker",
    )
    await scheduler.post_init()
    assert scheduler.cwd == "/container/cwd"
    assert "cd /container/cwd" in scheduler.jobcmd_wrapper_init
    assert str(scheduler.workdir) == "/tmp/cwd/.xqute"
    assert str(scheduler.workdir.mounted) == "/tmp/workdir"
    volumes = scheduler.volumes
    assert len(volumes) == 2
    assert volumes[0] == "/tmp:/container"
    assert volumes[1] == "/tmp/cwd/.xqute:/tmp/workdir"


async def test_using_cwd_but_mount_not_found(mock_bin_path):
    """Test that using cwd with a non-existent mount raises an error"""
    scheduler = ContainerScheduler(
        image="ubuntu:20.04",
        mount="/tmp:/container",
        cwd="/nonexisting/cwd",
        bin=mock_bin_path + "/docker",
    )
    with pytest.raises(ValueError):
        await scheduler.post_init()


async def test_submit_job_tracks_and_closes_finished_process(
    mock_bin_path, temp_workdir, monkeypatch
):
    """A submitted child is tracked and its transport closed when it exits."""
    processes = []
    create_subprocess_exec = asyncio.create_subprocess_exec

    async def capture_process(*args, **kwargs):
        proc = await create_subprocess_exec(*args, **kwargs)
        processes.append(proc)
        return proc

    monkeypatch.setattr(asyncio, "create_subprocess_exec", capture_process)

    docker_bin = PanPath(mock_bin_path) / "docker"
    host_dir = temp_workdir / "host"
    mounted_dir = temp_workdir / "mounted"
    host_dir.mkdir(parents=True, exist_ok=True)
    mounted_dir.symlink_to(host_dir)

    class FastContainerScheduler(ContainerScheduler):
        SUBMIT_JOB_SLEEP = 0.05

    scheduler = FastContainerScheduler(
        bin=str(docker_bin),
        image="ubuntu:20.04",
        workdir=host_dir,
        mounted_workdir=mounted_dir,
    )
    job = await scheduler.create_job(0, ["echo", "1"])

    pid = await scheduler.submit_job(job)
    assert isinstance(pid, int)
    assert processes
    proc = processes[-1]
    # The child is recorded so cleanup/kill paths can reach it.
    assert scheduler._processes[job.index] is proc

    for _ in range(1000):
        if job.index not in scheduler._processes:
            break
        await asyncio.sleep(0.01)

    # The watcher closed the transport and forgot the finished child.
    assert job.index not in scheduler._processes
    assert proc._transport.is_closing()


async def test_submit_job_tracks_still_running_process(
    mock_bin_path, temp_workdir, monkeypatch
):
    """A child still running after submission stays tracked and survives cleanup."""
    processes = []
    create_subprocess_exec = asyncio.create_subprocess_exec

    async def capture_process(*args, **kwargs):
        proc = await create_subprocess_exec(*args, **kwargs)
        processes.append(proc)
        return proc

    monkeypatch.setattr(asyncio, "create_subprocess_exec", capture_process)

    docker_bin = PanPath(mock_bin_path) / "docker"
    host_dir = temp_workdir / "host"
    mounted_dir = temp_workdir / "mounted"
    host_dir.mkdir(parents=True, exist_ok=True)
    mounted_dir.symlink_to(host_dir)

    class SlowStartContainerScheduler(ContainerScheduler):
        SUBMIT_JOB_SLEEP = 0.05
        CLEANUP_REAP_GRACE = 0.05

    scheduler = SlowStartContainerScheduler(
        bin=str(docker_bin),
        image="ubuntu:20.04",
        workdir=host_dir,
        mounted_workdir=mounted_dir,
        entrypoint=["bash", "-c", 'sleep 5; exec bash "$1"', "_"],
    )
    job = await scheduler.create_job(0, ["echo", "1"])

    pid = await scheduler.submit_job(job)
    assert isinstance(pid, int)
    assert not await job.stdout_file.a_exists()
    assert processes
    proc = processes[-1]
    # A live child that produced no stdout_file is tracked, not abandoned.
    assert scheduler._processes[job.index] is proc

    try:
        await scheduler.cleanup()
        # cleanup() only closes transports of exited children; it must not
        # kill a still-running one.
        assert proc.returncode is None
    finally:
        try:
            os.killpg(pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        await proc.wait()
        close_subprocess(proc)

    assert proc._transport.is_closing()
