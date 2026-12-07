import asyncio
import logging
import os
import json
import shutil
import stat
import sys
import time
import aiohttp
import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer
from panpath import PanPath
from pathlib import Path
from unittest.mock import patch

from xqute import Xqute, plugin
from xqute.job import Job
from xqute.schedulers import gbatch_scheduler as gbatch_mod
from xqute.schedulers.gbatch_api import GBatchApiClient, GBatchApiError
from xqute.schedulers.gbatch_cli import GBatchCliClient, GBatchCliError
from xqute.schedulers.gbatch_scheduler import (
    GbatchScheduler,
    MAX_CONSECUTIVE_STATUS_FAILURES,
)
from xqute.schedulers.gbatch_transport import GBatchTransportError
from xqute.defaults import JobStatus
from xqute.utils import logger as xqute_logger

from .conftest import BUCKET
from .test_gbatch_api import BASE_PATH, LOCATION, PROJECT, DummyToken

MOCKS = Path(__file__).parent / "mocks"


class _UnreachableAdcToken:
    """Token provider that fails the way an unreachable metadata server does."""

    async def get(self) -> str:
        raise aiohttp.ClientError("Cannot connect to the GCE metadata server")


@pytest.fixture
async def workdir(request):
    """Fixture to auto-clean test artifacts after test."""
    requestid = hash((request.node.name, sys.executable, sys.version_info)) & 0xFFFFFFFF
    outdir = PanPath(f"{BUCKET}/xqute_gbatch_test/test-{requestid}")
    await outdir.a_mkdir(exist_ok=True, parents=True)
    yield outdir
    # Cleanup
    await outdir.a_rmtree(ignore_errors=True)


@pytest.fixture(scope="module")
def gcloud():
    cmd = str(MOCKS / "gcloud")
    st = os.stat(cmd)
    os.chmod(cmd, st.st_mode | stat.S_IEXEC)
    return cmd


async def test_error_with_non_gs_workdir(tmp_path):
    sched = GbatchScheduler(tmp_path, location="us-central1", project="test-project")
    with pytest.raises(ValueError):
        await sched.post_init()


def test_error_with_invalid_jobname_prefix(workdir):
    with pytest.raises(ValueError):
        GbatchScheduler(
            project="test-project",
            location="us-central1",
            workdir=workdir,
            jobname_prefix="1",
        )


def test_error_with_non_list_volumes_config(workdir):
    with pytest.raises(ValueError):
        GbatchScheduler(
            project="test-project",
            location="us-central1",
            workdir=workdir,
            jobname_prefix="jobnameprefix",
            taskGroups=[{"taskSpec": {"volumes": 1}}],
        )


def test_cwd(workdir):
    """Test that the job script uses the correct working directory"""
    scheduler = GbatchScheduler(
        project="test-project",
        location="us-central1",
        workdir=workdir,
        cwd="/custom/cwd",
    )
    assert "cd /custom/cwd" in scheduler.jobcmd_wrapper_init


async def test_labels(workdir):
    """Test that the job script includes labels"""
    scheduler = GbatchScheduler(
        project="test-project",
        location="us-central1",
        workdir=workdir,
        api="cli",
        labels={"key1": "value1", "key2": "value2"},
        allocationPolicy={"serviceAccount": {"email": "test-account"}},
    )
    job = await scheduler.create_job(0, ["echo", "1"])
    conf_file = await scheduler.job_config_file(job)
    conf = json.loads(await conf_file.a_read_text())
    assert conf["labels"]["key1"] == "value1"
    assert conf["labels"]["key2"] == "value2"
    assert conf["labels"]["xqute"] == "true"
    assert conf["labels"]["sacct"] == "test-account"


async def test_config_shortcuts(workdir):
    """Test that the job script includes config shortcuts"""
    scheduler = GbatchScheduler(
        project="test-project",
        location="us-central1",
        workdir=workdir,
        api="cli",
        mount="gs://my-bucket:/mnt/my-bucket",
        service_account="test-account@example.com",
        network="default-network",
        subnetwork="regions/us-central1/subnetworks/default",
        no_external_ip_address=True,
        machine_type="e2-standard-4",
        provisioning_model="SPOT",
        image_uri="ubuntu-2004-lts",
        entrypoint="/bin/bash",
        commands=["-c"],
        labels={"key1": "value1"},
    )
    job = await scheduler.create_job(0, ["echo", "1"])
    conf_file = await scheduler.job_config_file(job)
    conf = json.loads(await conf_file.a_read_text())
    assert conf["taskGroups"][0]["taskSpec"]["volumes"][-1] == {
        "gcs": {"remotePath": "my-bucket"},
        "mountPath": "/mnt/my-bucket",
    }

    assert conf["allocationPolicy"]["serviceAccount"]["email"] == (
        "test-account@example.com"
    )
    assert (
        conf["allocationPolicy"]["network"]["networkInterfaces"][0]["network"]
        == "default-network"
    )
    assert (
        conf["allocationPolicy"]["network"]["networkInterfaces"][0]["subnetwork"]
        == "regions/us-central1/subnetworks/default"
    )
    assert (
        conf["allocationPolicy"]["network"]["networkInterfaces"][0][
            "noExternalIpAddress"
        ]
        is True
    )
    assert conf["allocationPolicy"]["instances"][0]["policy"]["machineType"] == (
        "e2-standard-4"
    )
    assert (
        conf["allocationPolicy"]["instances"][0]["policy"]["provisioningModel"]
        == "SPOT"
    )
    assert (
        conf["taskGroups"][0]["taskSpec"]["runnables"][0]["container"]["image_uri"]
        == "ubuntu-2004-lts"
    )
    assert (
        conf["taskGroups"][0]["taskSpec"]["runnables"][0]["container"]["entrypoint"]
        == "/bin/bash"
    )
    assert conf["taskGroups"][0]["taskSpec"]["runnables"][0]["container"][
        "commands"
    ] == [
        "-c",
        "/bin/bash /mnt/disks/.xqute/0/job.wrapped.gbatch",
    ]
    assert conf["labels"]["key1"] == "value1"
    assert conf["labels"]["xqute"] == "true"


async def test_shortcuts_not_overwrite_config(workdir):
    """Test that the job script includes config shortcuts"""
    scheduler = GbatchScheduler(
        project="test-project",
        location="us-central1",
        workdir=workdir,
        api="cli",
        mount="gs://my-bucket:/mnt/my-bucket",
        service_account="test-account@example.com",
        network="default-network",
        subnetwork="regions/us-central1/subnetworks/default",
        no_external_ip_address=True,
        machine_type="e2-standard-4",
        provisioning_model="SPOT",
        image_uri="ubuntu-2004-lts",
        entrypoint="/bin/bash",
        labels={"key1": "value1"},
        commands=["-d"],
        allocationPolicy={
            "serviceAccount": {"email": "other-account@example.com"},
            "network": {
                "networkInterfaces": [
                    {
                        "network": "other-network",
                        "subnetwork": "regions/us-central1/subnetworks/other",
                        "noExternalIpAddress": False,
                    }
                ]
            },
            "instances": [
                {
                    "policy": {
                        "machineType": "n1-standard-1",
                        "provisioningModel": "STANDARD",
                    }
                }
            ],
        },
        taskGroups=[
            {
                "taskSpec": {
                    "runnables": [
                        {
                            "container": {
                                "image_uri": "other-image",
                                "entrypoint": "/bin/bash2",
                                "commands": ["-c"],
                            }
                        }
                    ],
                    "volumes": [
                        {
                            "gcs": {"remotePath": "other-bucket"},
                            "mountPath": "/mnt/other-bucket",
                        }
                    ],
                }
            }
        ],
    )
    job = await scheduler.create_job(0, ["echo", "1"])
    conf_file = await scheduler.job_config_file(job)
    conf = json.loads(await conf_file.a_read_text())
    assert conf["taskGroups"][0]["taskSpec"]["volumes"][-2] == {
        "gcs": {"remotePath": "other-bucket"},
        "mountPath": "/mnt/other-bucket",
    }
    assert conf["taskGroups"][0]["taskSpec"]["volumes"][-1] == {
        "gcs": {"remotePath": "my-bucket"},
        "mountPath": "/mnt/my-bucket",
    }
    assert conf["allocationPolicy"]["serviceAccount"]["email"] == (
        "other-account@example.com"
    )
    assert (
        conf["allocationPolicy"]["network"]["networkInterfaces"][0]["network"]
        == "other-network"
    )
    assert (
        conf["allocationPolicy"]["network"]["networkInterfaces"][0]["subnetwork"]
        == "regions/us-central1/subnetworks/other"
    )
    assert (
        conf["allocationPolicy"]["network"]["networkInterfaces"][0][
            "noExternalIpAddress"
        ]
        is False
    )
    assert conf["allocationPolicy"]["instances"][0]["policy"]["machineType"] == (
        "n1-standard-1"
    )
    assert (
        conf["allocationPolicy"]["instances"][0]["policy"]["provisioningModel"]
        == "STANDARD"
    )
    assert (
        conf["taskGroups"][0]["taskSpec"]["runnables"][0]["container"]["image_uri"]
        == "other-image"
    )
    assert (
        conf["taskGroups"][0]["taskSpec"]["runnables"][0]["container"]["entrypoint"]
        == "/bin/bash2"
    )
    assert conf["taskGroups"][0]["taskSpec"]["runnables"][0]["container"][
        "commands"
    ] == [
        "-c",
        "/bin/bash /mnt/disks/.xqute/0/job.wrapped.gbatch",
    ]
    assert conf["labels"]["key1"] == "value1"
    assert conf["labels"]["xqute"] == "true"


async def test_named_mount_handling_in_gbatch(workdir):
    """Test handling of named mounts in GbatchScheduler"""

    # patch gbatch_scheduler.PanPath to avoid actual GCS access
    # PanPath.is_file should return True for bucket_file and False for bucket_dir
    # PanPath.parent should return the parent path correctly, which is also an PanPath
    # PanPath._no_prefix should return the path without the "gs://" prefix
    # PanPath.name should return the name of the path
    # PanPath.__str__ should return the full path
    # isinstance should return True for GSPath if path_str starts with "gs://",
    # otherwise False
    # Create a simple mock class that behaves like PanPath
    class MockAnyPathMeta(type):
        def __instancecheck__(cls, obj):
            # isinstance should return True if path_str starts with "gs://",
            # otherwise False
            return str(obj).startswith("gs://")

    class MockAnyPath(metaclass=MockAnyPathMeta):
        def __init__(self, path_str):
            self.path_str = str(path_str)
            self._path_obj = Path(self.path_str.replace("gs://", ""))

        def __str__(self):
            return self.path_str

        def is_file(self):
            return self.path_str.endswith("file.txt")

        async def a_is_file(self):
            return self.is_file()

        @property
        def parts(self):
            if self.path_str.startswith("gs://"):
                return ("gs:",) + self._path_obj.parts
            return self._path_obj.parts

        @property
        def parent(self):
            if self.path_str.startswith("gs://"):
                parent_path = "gs://" + str(self._path_obj.parent)
            else:
                parent_path = str(self._path_obj.parent)
            return MockAnyPath(parent_path)

        @property
        def name(self):
            return self._path_obj.name

    with patch("xqute.utils.PanPath", MockAnyPath), patch(
        "xqute.schedulers.gbatch_scheduler.GSPath", MockAnyPath
    ):
        bucket = "gs://my-bucket"
        bucket_dir = f"{bucket}/dir1"
        bucket_file = f"{bucket}/dir2/file.txt"

        assert await MockAnyPath(bucket_file).a_is_file()

        scheduler = GbatchScheduler(
            project="test-project",
            location="us-central1",
            workdir=workdir,
            api="cli",
            mount=[f"DIR={bucket_dir}", f"FILE={bucket_file}"],
        )
        await scheduler.post_init()
        volumes = scheduler.config["taskGroups"][0]["taskSpec"]["volumes"]
        assert len(volumes) == 3
        assert volumes[1] == {
            "gcs": {"remotePath": "my-bucket/dir1"},
            "mountPath": "/mnt/disks/NAMED_MOUNTS/DIR",
        }
        assert volumes[2] == {
            "gcs": {"remotePath": "my-bucket/dir2"},
            "mountPath": "/mnt/disks/NAMED_MOUNTS/FILE/dir2",
        }
        assert scheduler._path_envs["DIR"] == "/mnt/disks/NAMED_MOUNTS/DIR"
        assert (
            scheduler._path_envs["FILE"]
            == "/mnt/disks/NAMED_MOUNTS/FILE/dir2/file.txt"
        )

        job = await scheduler.create_job(0, ["echo", "1"])
        init_cmd = scheduler.jobcmd_init(job)
        assert "export DIR=/mnt/disks/NAMED_MOUNTS/DIR" in init_cmd
        assert "export FILE=/mnt/disks/NAMED_MOUNTS/FILE/dir2/file.txt" in init_cmd


async def test_mount_as_cwd_no_workdir():
    """Test that the job script uses the correct working directory"""
    scheduler = GbatchScheduler(
        project="test-project",
        location="us-central1",
        api="cli",
        mount_as_cwd="gs://my-bucket",
    )
    await scheduler.post_init()
    assert scheduler.cwd == "/mnt/disks/.cwd"
    assert "cd /mnt/disks/.cwd" in scheduler.jobcmd_wrapper_init
    assert scheduler.workdir == PanPath("gs://my-bucket/.xqute")
    assert str(scheduler.workdir.mounted) == "/mnt/disks/.cwd/.xqute"
    volumes = scheduler.config["taskGroups"][0]["taskSpec"]["volumes"]
    assert len(volumes) == 1
    assert volumes[0] == {
        "gcs": {"remotePath": "my-bucket"},
        "mountPath": "/mnt/disks/.cwd",
    }


async def test_mount_as_cwd_with_workdir(workdir):
    """Test that the job script uses the correct working directory"""
    scheduler = GbatchScheduler(
        project="test-project",
        location="us-central1",
        workdir=workdir,
        api="cli",
        mount_as_cwd="gs://my-bucket",
    )
    await scheduler.post_init()
    assert scheduler.cwd == "/mnt/disks/.cwd"
    assert "cd /mnt/disks/.cwd" in scheduler.jobcmd_wrapper_init
    assert scheduler.workdir == workdir
    assert str(scheduler.workdir.mounted) == "/mnt/disks/.xqute"
    volumes = scheduler.config["taskGroups"][0]["taskSpec"]["volumes"]
    assert volumes[0] == {
        "gcs": {"remotePath": "my-bucket"},
        "mountPath": "/mnt/disks/.cwd",
    }
    assert volumes[1] == {
        "gcs": {"remotePath": str(workdir)[5:]},
        "mountPath": "/mnt/disks/.xqute",
    }


async def test_mount_as_cwd_with_mounted_workdir():
    """Test that the job script uses the correct working directory"""
    scheduler = GbatchScheduler(
        project="test-project",
        location="us-central1",
        mounted_workdir="/mnt/disks/.mounted",
        api="cli",
        mount_as_cwd="gs://my-bucket",
    )
    await scheduler.post_init()
    assert scheduler.cwd == "/mnt/disks/.cwd"
    assert "cd /mnt/disks/.cwd" in scheduler.jobcmd_wrapper_init
    assert str(scheduler.workdir) == "gs://my-bucket/.xqute"
    assert str(scheduler.workdir.mounted) == "/mnt/disks/.mounted"
    volumes = scheduler.config["taskGroups"][0]["taskSpec"]["volumes"]
    assert len(volumes) == 2
    assert volumes[0] == {
        "gcs": {"remotePath": "my-bucket"},
        "mountPath": "/mnt/disks/.cwd",
    }
    assert volumes[1] == {
        "gcs": {"remotePath": "my-bucket/.xqute"},
        "mountPath": "/mnt/disks/.mounted",
    }


async def test_using_cwd():
    """Test that the job script uses the correct working directory"""
    scheduler = GbatchScheduler(
        project="test-project",
        location="us-central1",
        workdir="workdir",
        mounted_workdir="/mnt/disks/workdir",
        mount="gs://my-bucket:/custom",
        cwd="/custom/cwd",
        api="cli",
    )
    await scheduler.post_init()
    assert scheduler.cwd == "/custom/cwd"
    assert "cd /custom/cwd" in scheduler.jobcmd_wrapper_init
    assert str(scheduler.workdir) == "gs://my-bucket/cwd/workdir"
    assert str(scheduler.workdir.mounted) == "/mnt/disks/workdir"
    volumes = scheduler.config["taskGroups"][0]["taskSpec"]["volumes"]
    assert len(volumes) == 2
    assert volumes[0] == {
        "gcs": {"remotePath": "my-bucket/cwd/workdir"},
        "mountPath": "/mnt/disks/workdir",
    }
    assert volumes[1] == {
        "gcs": {"remotePath": "my-bucket"},
        "mountPath": "/custom",
    }


async def test_using_cwd_but_mount_not_found():
    """Test using cwd but mount not found"""
    scheduler = GbatchScheduler(
        project="test-project",
        location="us-central1",
        workdir="workdir",
        mount="gs://my-bucket:/custom",
        cwd="/other/cwd",
    )
    with pytest.raises(ValueError):
        await scheduler.post_init()


def test_mount_as_cwd_is_not_gs_path(workdir):
    """Test error is raised if named mount is not a gs:// path"""
    expected_msg = "'mount_as_cwd' should be a GCS path"
    with pytest.raises(ValueError, match=expected_msg):
        GbatchScheduler(
            project="test-project",
            location="us-central1",
            workdir=workdir,
            mount_as_cwd="/local/path",
        )


def test_mount_as_cwd_and_cwd_are_given(workdir):
    """Test error is raised if named mount is not a gs:// path"""
    expected_msg = "'mount_as_cwd' and 'cwd' cannot be specified at the same time"
    with pytest.raises(ValueError, match=expected_msg):
        GbatchScheduler(
            project="test-project",
            location="us-central1",
            workdir=workdir,
            mount_as_cwd="gs://my-bucket",
            cwd="/custom/cwd",
        )


async def test_named_mount_is_not_gs_path(workdir):
    """Test error is raised if named mount is not a gs:// path"""
    expected_msg = "Mount source '/local/path' is not a GCS path"
    sched = GbatchScheduler(
        project="test-project",
        location="us-central1",
        workdir=workdir,
        mount=["DIR=/local/path"],
    )
    with pytest.raises(ValueError, match=expected_msg):
        await sched.post_init()


@pytest.mark.parametrize("mode", ["", ":rw"])
async def test_gbatch_accepts_rw_modes_without_changing_mount_path(mode):
    scheduler = GbatchScheduler(
        project="p",
        location="us-central1",
        workdir="gs://bucket/wd",
        mount=f"gs://bucket/data:/mnt/data{mode}",
        api="cli",
    )
    await scheduler.post_init()
    assert scheduler.config["taskGroups"][0]["taskSpec"]["volumes"][-1] == {
        "gcs": {"remotePath": "bucket/data"},
        "mountPath": "/mnt/data",
    }


@pytest.mark.parametrize(
    "mount",
    ["gs://bucket/data:/mnt/data:ro", "DATA:ro=gs://bucket/data"],
)
async def test_gbatch_rejects_read_only_mode(mount):
    scheduler = GbatchScheduler(
        project="p",
        location="us-central1",
        workdir="gs://bucket/wd",
        mount=mount,
    )
    with pytest.raises(ValueError, match="(?i)(cloud batch|gbatch).*read.only"):
        await scheduler.post_init()


async def test_gbatch_accepts_named_rw_mode():
    scheduler = GbatchScheduler(
        project="p",
        location="us-central1",
        workdir="gs://bucket/wd",
        mount="DATA:rw=gs://bucket/data",
        api="cli",
    )
    await scheduler.post_init()
    assert scheduler.config["taskGroups"][0]["taskSpec"]["volumes"][-1] == {
        "gcs": {"remotePath": "bucket/data"},
        "mountPath": "/mnt/disks/NAMED_MOUNTS/DATA",
    }
    assert scheduler._path_envs == {"DATA": "/mnt/disks/NAMED_MOUNTS/DATA"}


@pytest.mark.parametrize("parameter", ["volumes", "mount"])
async def test_mount_aliases_add_gcs_volume(parameter):
    mounts = ["gs://bucket/data:/mnt/data"]
    scheduler = GbatchScheduler(
        project="p",
        location="us-central1",
        workdir="gs://bucket/wd",
        api="cli",
        **{parameter: mounts},
    )
    assert scheduler._kwargs["mount"] == mounts
    await scheduler.post_init()
    assert scheduler.config["taskGroups"][0]["taskSpec"]["volumes"] == [
        {"gcs": {"remotePath": "bucket/wd"}, "mountPath": "/mnt/disks/.xqute"},
        {"gcs": {"remotePath": "bucket/data"}, "mountPath": "/mnt/data"},
    ]


@pytest.mark.parametrize(
    "kwargs",
    [{"workdir": "gs://bucket/wd"}, {"mount_as_cwd": "gs://bucket"}],
    ids=["plain", "mount_as_cwd"],
)
async def test_post_init_is_idempotent(kwargs):
    """A repeated post_init() must not duplicate volumes."""
    scheduler = GbatchScheduler(
        project="p",
        location="us-central1",
        mount="gs://bucket/data:/mnt/data",
        api="cli",
        taskGroups=[
            {
                "taskSpec": {
                    "volumes": [
                        {
                            "gcs": {"remotePath": "bucket/keep"},
                            "mountPath": "/mnt/keep",
                        }
                    ]
                }
            }
        ],
        **kwargs,
    )
    await scheduler.post_init()
    first = list(scheduler.config["taskGroups"][0]["taskSpec"]["volumes"])
    await scheduler.post_init()
    assert scheduler.config["taskGroups"][0]["taskSpec"]["volumes"] == first
    data_volume = {"gcs": {"remotePath": "bucket/data"}, "mountPath": "/mnt/data"}
    keep_volume = {"gcs": {"remotePath": "bucket/keep"}, "mountPath": "/mnt/keep"}
    assert first.count(data_volume) == 1
    assert first.count(keep_volume) == 1


def test_init_scheduler_using_mount_and_volumes():
    expected_msg = (
        "You can't specify both 'mount' and 'volumes' arguments. "
        "Use only one of them."
    )
    with pytest.raises(ValueError, match=expected_msg):
        GbatchScheduler(
            project="test-project",
            location="us-central1",
            mount="gs://my-bucket:/mnt/my-bucket",
            volumes=["gs://my-bucket:/mnt/my-bucket"],
        )

    expected_msg = (
        "You can't specify both 'mount_as_cwd' and 'volume_as_cwd' arguments. "
        "Use only one of them."
    )
    with pytest.raises(ValueError, match=expected_msg):
        GbatchScheduler(
            project="test-project",
            location="us-central1",
            mount_as_cwd="gs://my-bucket",
            volume_as_cwd="gs://my-bucket",
        )


def test_cwd_not_local():
    """Test that cwd is not a local path"""
    expected_msg = "'cwd' should be a local path"
    with pytest.raises(ValueError, match=expected_msg):
        GbatchScheduler(
            project="test-project",
            location="us-central1",
            cwd="gs://my-bucket",
        )


async def test_job(workdir):
    scheduler = GbatchScheduler(
        project="test-project",
        location="us-central1",
        jobname_prefix="jobprefix",
        workdir=workdir,
        api="cli",
        submission_batch=1,
    )
    assert scheduler.subm_batch == 1
    job = await scheduler.create_job(0, ["echo", "1"])
    assert (
        await scheduler.wrapped_job_script(job)
        == scheduler.workdir / "0" / "job.wrapped.gbatch"
    )
    assert job.metadir.mounted == Path("/mnt/disks/.xqute/0")

    script = scheduler.wrap_job_script(job)
    assert "/mnt/disks/.xqute/0/job.status" in script


async def test_sched_with_container(workdir):
    scheduler = GbatchScheduler(
        project="test-project",
        location="us-central1",
        jobname_prefix="jobprefix",
        workdir=workdir,
        api="cli",
        taskGroups=[
            {"taskSpec": {"runnables": [{"container": {"image_uri": "ubuntu"}}]}}
        ],
    )
    job = await scheduler.create_job(0, ["echo", "1"])
    conf_file = await scheduler.job_config_file(job)
    assert conf_file.name == "job.wrapped.gbatch.json"
    conf = json.loads(await conf_file.a_read_text())
    container = conf["taskGroups"][0]["taskSpec"]["runnables"][0]["container"]
    assert container["image_uri"] == "ubuntu"
    assert container["commands"] == ["/mnt/disks/.xqute/0/job.wrapped.gbatch"]
    assert container["entrypoint"] == "/bin/bash"


async def test_sched_with_container_entrypoint(workdir):
    scheduler = GbatchScheduler(
        project="test-project",
        location="us-central1",
        jobname_prefix="jobprefix",
        workdir=workdir,
        api="cli",
        taskGroups=[
            {
                "taskSpec": {
                    "runnables": [
                        {
                            "container": {
                                "image_uri": "ubuntu",
                                "entrypoint": "/bin/bash2",
                                "commands": ["-c"],
                            }
                        }
                    ]
                }
            }
        ],
    )
    job = await scheduler.create_job(0, ["echo", "1"])
    conf_file = await scheduler.job_config_file(job)
    assert conf_file.name == "job.wrapped.gbatch.json"
    conf = json.loads(await conf_file.a_read_text())
    container = conf["taskGroups"][0]["taskSpec"]["runnables"][0]["container"]
    assert container["image_uri"] == "ubuntu"
    assert container["commands"] == [
        "-c",
        "/bin/bash /mnt/disks/.xqute/0/job.wrapped.gbatch",
    ]
    assert container["entrypoint"] == "/bin/bash2"


async def test_sched_with_container_command_template(workdir):
    scheduler = GbatchScheduler(
        project="test-project",
        location="us-central1",
        jobname_prefix="jobprefix",
        workdir=workdir,
        api="cli",
        taskGroups=[
            {
                "taskSpec": {
                    "runnables": [
                        {
                            "container": {
                                "image_uri": "ubuntu",
                                "entrypoint": "/bin/bash2",
                                "commands": ["-c", "{lang}3 {script}"],
                            }
                        }
                    ]
                }
            }
        ],
    )
    job = await scheduler.create_job(0, ["echo", "1"])
    conf_file = await scheduler.job_config_file(job)
    assert conf_file.name == "job.wrapped.gbatch.json"
    conf = json.loads(await conf_file.a_read_text())
    container = conf["taskGroups"][0]["taskSpec"]["runnables"][0]["container"]
    assert container["image_uri"] == "ubuntu"
    assert container["commands"] == [
        "-c",
        "/bin/bash3 /mnt/disks/.xqute/0/job.wrapped.gbatch",
    ]
    assert container["entrypoint"] == "/bin/bash2"


async def test_sched_with_script_runnable(workdir):
    """Test scheduler with script runnable (no container)"""
    scheduler = GbatchScheduler(
        project="test-project",
        location="us-central1",
        jobname_prefix="jobprefix",
        workdir=workdir,
        api="cli",
    )
    job = await scheduler.create_job(0, ["echo", "1"])
    conf_file = await scheduler.job_config_file(job)
    conf = json.loads(await conf_file.a_read_text())

    script_runnable = conf["taskGroups"][0]["taskSpec"]["runnables"][0]["script"]
    expected_text = "/bin/bash /mnt/disks/.xqute/0/job.wrapped.gbatch"
    assert script_runnable["text"] == expected_text
    # Ensure _commands is removed after text composition
    assert "_commands" not in script_runnable


async def test_sched_with_script_commands(workdir):
    """Test scheduler with script runnable and custom commands"""
    scheduler = GbatchScheduler(
        project="test-project",
        location="us-central1",
        jobname_prefix="jobprefix",
        workdir=workdir,
        api="cli",
        commands=["-c", "echo starting"],
    )
    job = await scheduler.create_job(0, ["echo", "1"])
    conf_file = await scheduler.job_config_file(job)
    conf = json.loads(await conf_file.a_read_text())

    script_runnable = conf["taskGroups"][0]["taskSpec"]["runnables"][0]["script"]
    expected_text = (
        "-c 'echo starting' " "'/bin/bash /mnt/disks/.xqute/0/job.wrapped.gbatch'"
    )
    assert script_runnable["text"] == expected_text
    assert "_commands" not in script_runnable


async def test_sched_with_script_commands_template(workdir):
    """Test scheduler with script runnable using command templates"""
    scheduler = GbatchScheduler(
        project="test-project",
        location="us-central1",
        jobname_prefix="jobprefix",
        workdir=workdir,
        api="cli",
        commands=["{lang}", "-u {script}"],
    )
    job = await scheduler.create_job(0, ["echo", "1"])
    conf_file = await scheduler.job_config_file(job)
    conf = json.loads(await conf_file.a_read_text())

    script_runnable = conf["taskGroups"][0]["taskSpec"]["runnables"][0]["script"]
    expected_text = "'/bin/bash' '-u /mnt/disks/.xqute/0/job.wrapped.gbatch'"
    assert script_runnable["text"] == expected_text
    assert "_commands" not in script_runnable


async def test_additional_runnables_basic(workdir):
    """Test basic additional runnables functionality"""
    runnables = [
        {"script": {"text": "echo setup"}},
        {"script": {"text": "echo cleanup"}},
    ]

    scheduler = GbatchScheduler(
        project="test-project",
        location="us-central1",
        jobname_prefix="jobprefix",
        workdir=workdir,
        api="cli",
        runnables=runnables,
    )
    job = await scheduler.create_job(0, ["echo", "1"])
    conf_file = await scheduler.job_config_file(job)
    conf = json.loads(await conf_file.a_read_text())

    task_runnables = conf["taskGroups"][0]["taskSpec"]["runnables"]
    assert len(task_runnables) == 3  # 2 additional + 1 main job

    # Check that the main job runnable is at the expected index
    assert scheduler.runnable_index == 0
    expected_script = "/bin/bash /mnt/disks/.xqute/0/job.wrapped.gbatch"
    assert task_runnables[scheduler.runnable_index]["script"]["text"] == expected_script


async def test_additional_runnables_with_ordering(workdir):
    """Test additional runnables with ordering"""
    runnables = [
        {"script": {"text": "echo after"}, "order": 1},
        {"script": {"text": "echo before"}, "order": -1},
        {"script": {"text": "echo middle"}, "order": 0},
    ]

    scheduler = GbatchScheduler(
        project="test-project",
        location="us-central1",
        jobname_prefix="jobprefix",
        workdir=workdir,
        api="cli",
        runnables=runnables,
    )
    job = await scheduler.create_job(0, ["echo", "1"])
    conf_file = await scheduler.job_config_file(job)
    conf = json.loads(await conf_file.a_read_text())

    task_runnables = conf["taskGroups"][0]["taskSpec"]["runnables"]
    assert len(task_runnables) == 4  # 3 additional + 1 main job

    # Check ordering: before (-1), main job, middle (0), after (1)
    assert task_runnables[0]["script"]["text"] == "echo before"
    expected_script = "/bin/bash /mnt/disks/.xqute/0/job.wrapped.gbatch"
    assert task_runnables[1]["script"]["text"] == expected_script
    assert task_runnables[2]["script"]["text"] == "echo middle"
    assert task_runnables[3]["script"]["text"] == "echo after"

    # Main job should be at index 1
    assert scheduler.runnable_index == 1


async def test_additional_runnables_with_container(workdir):
    """Test additional runnables work with container-based main job"""
    runnables = [
        {"script": {"text": "echo setup"}, "order": -1},
        {"script": {"text": "echo cleanup"}, "order": 1},
    ]

    scheduler = GbatchScheduler(
        project="test-project",
        location="us-central1",
        jobname_prefix="jobprefix",
        workdir=workdir,
        api="cli",
        image_uri="ubuntu",
        entrypoint="/bin/bash",
        commands=["-c"],
        runnables=runnables,
    )
    job = await scheduler.create_job(0, ["echo", "1"])
    conf_file = await scheduler.job_config_file(job)
    conf = json.loads(await conf_file.a_read_text())

    task_runnables = conf["taskGroups"][0]["taskSpec"]["runnables"]
    assert len(task_runnables) == 3

    # Check setup runnable
    assert task_runnables[0]["script"]["text"] == "echo setup"

    # Check main container job
    container = task_runnables[1]["container"]
    assert container["image_uri"] == "ubuntu"
    assert container["entrypoint"] == "/bin/bash"
    expected_commands = [
        "-c",
        "/bin/bash /mnt/disks/.xqute/0/job.wrapped.gbatch",
    ]
    assert container["commands"] == expected_commands

    # Check cleanup runnable
    assert task_runnables[2]["script"]["text"] == "echo cleanup"


async def test_additional_runnables_complex_ordering(workdir):
    """Test complex ordering scenarios"""
    runnables = [
        {"script": {"text": "echo step3"}, "order": 3},
        {"script": {"text": "echo step-2"}, "order": -2},
        {"script": {"text": "echo step1"}, "order": 1},
        {"script": {"text": "echo step-1"}, "order": -1},
        {"script": {"text": "echo step2"}, "order": 2},
    ]

    scheduler = GbatchScheduler(
        project="test-project",
        location="us-central1",
        jobname_prefix="jobprefix",
        workdir=workdir,
        api="cli",
        runnables=runnables,
    )
    job = await scheduler.create_job(0, ["echo", "1"])
    conf_file = await scheduler.job_config_file(job)
    conf = json.loads(await conf_file.a_read_text())

    task_runnables = conf["taskGroups"][0]["taskSpec"]["runnables"]
    assert len(task_runnables) == 6  # 5 additional + 1 main job

    # Check ordering: -2, -1, main job, 1, 2, 3
    assert task_runnables[0]["script"]["text"] == "echo step-2"
    assert task_runnables[1]["script"]["text"] == "echo step-1"
    expected_script = "/bin/bash /mnt/disks/.xqute/0/job.wrapped.gbatch"
    assert task_runnables[2]["script"]["text"] == expected_script
    assert task_runnables[3]["script"]["text"] == "echo step1"
    assert task_runnables[4]["script"]["text"] == "echo step2"
    assert task_runnables[5]["script"]["text"] == "echo step3"

    # Main job should be at index 2
    assert scheduler.runnable_index == 2


async def test_additional_runnables_no_order_key(workdir):
    """Test additional runnables without order key (defaults to 0)"""
    runnables = [
        {"script": {"text": "echo no-order-1"}},
        {"script": {"text": "echo no-order-2"}},
        {"script": {"text": "echo before"}, "order": -1},
    ]

    scheduler = GbatchScheduler(
        project="test-project",
        location="us-central1",
        jobname_prefix="jobprefix",
        workdir=workdir,
        api="cli",
        runnables=runnables,
    )
    job = await scheduler.create_job(0, ["echo", "1"])
    conf_file = await scheduler.job_config_file(job)
    conf = json.loads(await conf_file.a_read_text())

    task_runnables = conf["taskGroups"][0]["taskSpec"]["runnables"]
    assert len(task_runnables) == 4

    # Check ordering: before (-1), main job, no-order-1 (0), no-order-2 (0)
    assert task_runnables[0]["script"]["text"] == "echo before"
    expected_script = "/bin/bash /mnt/disks/.xqute/0/job.wrapped.gbatch"
    assert task_runnables[1]["script"]["text"] == expected_script
    assert task_runnables[2]["script"]["text"] == "echo no-order-1"
    assert task_runnables[3]["script"]["text"] == "echo no-order-2"


async def test_existing_runnable_with_additional(workdir):
    """Test that existing runnable configuration is preserved with
    additional runnables"""
    scheduler = GbatchScheduler(
        project="test-project",
        location="us-central1",
        jobname_prefix="jobprefix",
        workdir=workdir,
        api="cli",
        taskGroups=[
            {
                "taskSpec": {
                    "runnables": [
                        {"container": {"image_uri": "existing-image", "commands": []}}
                    ]
                }
            }
        ],
        runnables=[
            {"script": {"text": "echo setup"}, "order": -1},
            {"script": {"text": "echo cleanup"}, "order": 1},
        ],
    )
    job = await scheduler.create_job(0, ["echo", "1"])
    conf_file = await scheduler.job_config_file(job)
    conf = json.loads(await conf_file.a_read_text())

    task_runnables = conf["taskGroups"][0]["taskSpec"]["runnables"]
    assert len(task_runnables) == 3

    # Check that existing container configuration is preserved
    container = task_runnables[1]["container"]
    assert container["image_uri"] == "existing-image"
    assert container["entrypoint"] == "/bin/bash"
    assert container["commands"] == ["/mnt/disks/.xqute/0/job.wrapped.gbatch"]


async def test_scheduler(gcloud, workdir):

    scheduler = GbatchScheduler(
        project="test-project",
        location="us-central1",
        gcloud=gcloud,
        workdir=workdir,
    )
    job = await scheduler.create_job(0, ["echo", "1"])
    assert (await scheduler.submit_job(job)).startswith("gbatch-")
    await job.set_jid("gbatch-36760976-0")
    await scheduler.kill_job(job)
    if await job.jid_file.a_is_file():
        await job.jid_file.a_unlink()
    job._jid = None
    assert not await job.jid_file.a_is_file()
    assert await scheduler.job_is_running(job) is False

    await job.jid_file.a_write_text("gbatch-36760976-0")
    assert await scheduler.job_is_running(job) is True

    await job.jid_file.a_write_text("wrongjobid")
    assert await scheduler.job_is_running(job) is False
    await job.jid_file.a_unlink()


async def test_submission_failure(workdir):
    gcloud = str(MOCKS / "no_such_gcloud")

    scheduler = GbatchScheduler(
        project="test-project",
        location="us-central1",
        gcloud=gcloud,
        workdir=workdir,
    )
    job = await scheduler.create_job(0, ["echo", "1"])

    assert await scheduler.submit_job_and_update_status(job) is None
    assert await scheduler.job_is_running(job) is False
    assert await job.get_status(True) == JobStatus.FAILED
    assert "Failed to submit job" in await job.stderr_file.a_read_text()


async def test_prefetch_statuses_reads_active_without_mutating(gcloud, workdir):
    """prefetch_statuses returns active on-disk statuses and never mutates _status."""
    scheduler = GbatchScheduler(
        project="test-project",
        location="us-central1",
        gcloud=gcloud,
        workdir=workdir,
    )
    job0 = await scheduler.create_job(0, ["echo", "0"])
    job1 = await scheduler.create_job(1, ["echo", "1"])
    job2 = await scheduler.create_job(2, ["echo", "2"])
    job3 = await scheduler.create_job(3, ["echo", "3"])

    await job0.set_status(JobStatus.SUBMITTED)
    await job0.status_file.a_write_text(str(JobStatus.RUNNING))

    await job1.set_status(JobStatus.RUNNING)
    await job1.status_file.a_write_text(str(JobStatus.FINISHED))

    await job2.set_status(JobStatus.KILLING, flush=False)
    # No status_file on disk for job2 -> should be omitted.

    # job3 stays INIT (inactive) -> should be ignored even if a file exists.
    await job3.status_file.a_write_text(str(JobStatus.FINISHED))

    statuses = await scheduler.prefetch_statuses([job0, job1, job2, job3])

    assert statuses == {0: JobStatus.RUNNING, 1: JobStatus.FINISHED}
    assert job0._status == JobStatus.SUBMITTED
    assert job1._status == JobStatus.RUNNING
    assert job2._status == JobStatus.KILLING
    assert job3._status == JobStatus.INIT


async def test_prefetch_job_states_describes_every_submitted_job(
    gcloud, workdir, tmp_path, monkeypatch
):
    """One sweep over three SUBMITTED jobs issues 0 list and 3 describe calls."""
    log_file = tmp_path / "gcloud.log"
    monkeypatch.setenv("MOCK_GCLOUD_LOG", str(log_file))
    monkeypatch.setenv(
        "MOCK_GCLOUD_JOBS",
        json.dumps(
            {
                "gbatch-aaa-0": "SCHEDULED",
                "gbatch-aaa-1": "FAILED",
                "gbatch-aaa-2": "CANCELLED",
            }
        ),
    )

    scheduler = GbatchScheduler(
        project="test-project",
        location="us-central1",
        gcloud=gcloud,
        workdir=workdir,
    )
    jobs = []
    for i in range(3):
        job = await scheduler.create_job(i, ["echo", str(i)])
        await job.set_jid(f"gbatch-aaa-{i}")
        await job.set_status(JobStatus.SUBMITTED)
        jobs.append(job)

    done = await scheduler.check_all_done(jobs, polling_counter=0)

    assert done is False
    assert jobs[0]._status == JobStatus.SUBMITTED
    assert jobs[1]._status == JobStatus.FAILED
    assert jobs[2]._status == JobStatus.FAILED
    assert scheduler._prefetched_job_states == {}

    calls = log_file.read_text(encoding="utf-8").splitlines()
    list_calls = [c for c in calls if c.startswith("batch jobs list")]
    describe_calls = [c for c in calls if c.startswith("batch jobs describe")]
    assert len(list_calls) == 0
    assert len(describe_calls) == 3
    assert sorted(c.split()[3] for c in describe_calls) == [
        "gbatch-aaa-0",
        "gbatch-aaa-1",
        "gbatch-aaa-2",
    ]


async def test_prefetch_job_states_describes_jobs_with_disk_jids(
    gcloud, workdir, tmp_path, monkeypatch
):
    """Every job with a jid file is described; a job without one is not."""
    log_file = tmp_path / "gcloud.log"
    monkeypatch.setenv("MOCK_GCLOUD_LOG", str(log_file))
    monkeypatch.setenv(
        "MOCK_GCLOUD_JOBS",
        json.dumps({"gbatch-bbb-0": "QUEUED"}),
    )

    scheduler = GbatchScheduler(
        project="test-project",
        location="us-central1",
        gcloud=gcloud,
        workdir=workdir,
    )
    job0 = await scheduler.create_job(0, ["echo", "0"])
    await job0.set_jid("gbatch-bbb-0")
    await job0.set_status(JobStatus.SUBMITTED)

    job1 = await scheduler.create_job(1, ["echo", "1"])
    await job1.set_jid("gbatch-bbb-1")
    await job1.set_status(JobStatus.SUBMITTED)

    job2 = await scheduler.create_job(2, ["echo", "2"])
    await job2.set_status(JobStatus.SUBMITTED)

    done = await scheduler.check_all_done([job0, job1, job2], polling_counter=0)

    assert done is False
    calls = log_file.read_text(encoding="utf-8").splitlines()
    list_calls = [c for c in calls if c.startswith("batch jobs list")]
    describe_calls = [c for c in calls if c.startswith("batch jobs describe")]
    assert len(list_calls) == 0
    assert len(describe_calls) == 2
    assert sorted(c.split()[3] for c in describe_calls) == [
        "gbatch-bbb-0",
        "gbatch-bbb-1",
    ]


async def test_prefetch_job_states_describe_failure_returns_none(
    gcloud, workdir, tmp_path, monkeypatch
):
    """When every describe exits non-zero, prefetch returns None."""
    log_file = tmp_path / "gcloud.log"
    monkeypatch.setenv("MOCK_GCLOUD_LOG", str(log_file))
    monkeypatch.setenv("MOCK_GCLOUD_FAIL", "describe")

    scheduler = GbatchScheduler(
        project="test-project",
        location="us-central1",
        gcloud=gcloud,
        workdir=workdir,
    )
    job = await scheduler.create_job(0, ["echo", "0"])
    await job.set_jid("gbatch-ccc-0")
    await job.set_status(JobStatus.SUBMITTED)

    states = await scheduler.prefetch_job_states([job])
    assert states is None
    first_calls = log_file.read_text(encoding="utf-8").splitlines()
    assert len([c for c in first_calls if c.startswith("batch jobs list")]) == 0
    assert (
        len([c for c in first_calls if c.startswith("batch jobs describe")]) == 1
    )

    # The backend recovers; the sweep then reports the job is still active.
    monkeypatch.delenv("MOCK_GCLOUD_FAIL")
    log_file.write_text("", encoding="utf-8")
    done = await scheduler.check_all_done([job], polling_counter=0)
    assert done is False

    calls = log_file.read_text(encoding="utf-8").splitlines()
    list_calls = [c for c in calls if c.startswith("batch jobs list")]
    describe_calls = [c for c in calls if c.startswith("batch jobs describe")]
    assert len(list_calls) == 0
    assert len(describe_calls) == 1
    assert "gbatch-ccc-0" in describe_calls[0]


async def test_prefetch_job_states_skips_subprocess_when_no_active_jobs(
    gcloud, workdir, tmp_path, monkeypatch
):
    """No subprocess is spawned when no jobs are in SUBMITTED/RUNNING/KILLING."""
    log_file = tmp_path / "gcloud.log"
    monkeypatch.setenv("MOCK_GCLOUD_LOG", str(log_file))

    scheduler = GbatchScheduler(
        project="test-project",
        location="us-central1",
        gcloud=gcloud,
        workdir=workdir,
    )
    job = await scheduler.create_job(0, ["echo", "0"])
    await job.set_status(JobStatus.FINISHED)

    assert await scheduler.prefetch_job_states([job]) == {}
    assert not log_file.exists()


async def test_job_is_running_uses_prefetched_state_during_recheck(
    gcloud, workdir, tmp_path, monkeypatch
):
    """A recheck describes each RUNNING job once and reuses that result."""
    log_file = tmp_path / "gcloud.log"
    monkeypatch.setenv("MOCK_GCLOUD_LOG", str(log_file))
    monkeypatch.setenv(
        "MOCK_GCLOUD_JOBS",
        json.dumps({"gbatch-ddd-0": "RUNNING", "gbatch-ddd-1": "FAILED"}),
    )

    scheduler = GbatchScheduler(
        project="test-project",
        location="us-central1",
        gcloud=gcloud,
        workdir=workdir,
        recheck_interval=1,
    )
    job0 = await scheduler.create_job(0, ["echo", "0"])
    await job0.set_jid("gbatch-ddd-0")
    await job0.set_status(JobStatus.RUNNING)

    job1 = await scheduler.create_job(1, ["echo", "1"])
    await job1.set_jid("gbatch-ddd-1")
    await job1.set_status(JobStatus.RUNNING)

    done = await scheduler.check_all_done([job0, job1], polling_counter=0)

    assert done is False
    assert job0._status == JobStatus.RUNNING
    assert job1._status == JobStatus.FAILED
    calls = log_file.read_text(encoding="utf-8").splitlines()
    assert len([c for c in calls if c.startswith("batch jobs list")]) == 0
    describe_calls = [c for c in calls if c.startswith("batch jobs describe")]
    assert len(describe_calls) == 2
    assert sorted(c.split()[3] for c in describe_calls) == [
        "gbatch-ddd-0",
        "gbatch-ddd-1",
    ]


async def test_prefetch_job_states_steady_state_cadence(
    gcloud, workdir, tmp_path, monkeypatch
):
    """Over 61 sweeps (counters 1..61) with 3 RUNNING jobs and recheck_interval=60,
    the single recheck sweep describes each job once (3 describes) and
    non-recheck sweeps make no gcloud calls.
    """
    log_file = tmp_path / "gcloud.log"
    monkeypatch.setenv("MOCK_GCLOUD_LOG", str(log_file))
    monkeypatch.setenv(
        "MOCK_GCLOUD_JOBS",
        json.dumps(
            {
                "gbatch-cad-0": "RUNNING",
                "gbatch-cad-1": "RUNNING",
                "gbatch-cad-2": "RUNNING",
            }
        ),
    )

    scheduler = GbatchScheduler(
        project="test-project",
        location="us-central1",
        gcloud=gcloud,
        workdir=workdir,
        recheck_interval=60,
    )
    jobs = []
    for i in range(3):
        job = await scheduler.create_job(i, ["echo", str(i)])
        await job.set_jid(f"gbatch-cad-{i}")
        await job.set_status(JobStatus.RUNNING)
        jobs.append(job)

    prev_count = 0
    for counter in range(1, 62):
        done = await scheduler.check_all_done(jobs, polling_counter=counter)
        assert done is False
        calls = (
            log_file.read_text(encoding="utf-8").splitlines()
            if log_file.exists()
            else []
        )
        if (counter + 1) % 60 != 0:
            assert len(calls) == prev_count, (
                f"Unexpected gcloud call on non-recheck sweep {counter}: {calls}"
            )
        prev_count = len(calls)

    calls = log_file.read_text(encoding="utf-8").splitlines()
    assert len(calls) == 3
    assert all(c.startswith("batch jobs describe") for c in calls)
    assert not any(c.startswith("batch jobs list") for c in calls)
    assert sorted(c.split()[3] for c in calls) == [
        "gbatch-cad-0",
        "gbatch-cad-1",
        "gbatch-cad-2",
    ]


async def test_prefetch_job_states_resumed_job_uses_disk_jid(
    gcloud, workdir, tmp_path, monkeypatch
):
    """A resumed job (_jid=None, job.jid on disk) is described by its disk jid."""
    log_file = tmp_path / "gcloud.log"
    monkeypatch.setenv("MOCK_GCLOUD_LOG", str(log_file))
    monkeypatch.setenv(
        "MOCK_GCLOUD_JOBS",
        json.dumps({"gbatch-resumed-0": "RUNNING"}),
    )

    scheduler = GbatchScheduler(
        project="test-project",
        location="us-central1",
        gcloud=gcloud,
        workdir=workdir,
        recheck_interval=60,
    )
    job = await scheduler.create_job(0, ["echo", "0"])
    await job.jid_file.a_write_text("gbatch-resumed-0\n")
    job._jid = None
    await job.set_status(JobStatus.RUNNING)

    done = await scheduler.check_all_done([job], polling_counter=59)

    assert done is False
    assert job._status == JobStatus.RUNNING
    calls = log_file.read_text(encoding="utf-8").splitlines()
    list_calls = [c for c in calls if c.startswith("batch jobs list")]
    describe_calls = [c for c in calls if c.startswith("batch jobs describe")]
    assert len(list_calls) == 0
    assert len(describe_calls) == 1
    assert "gbatch-resumed-0" in describe_calls[0]


async def test_polling_never_lists_and_queries_each_job_concurrently(
    gcloud, workdir, monkeypatch
):
    """Polling never calls jobs.list; it describes each job, bounded by the limit."""
    scheduler = GbatchScheduler(
        project="test-project",
        location="us-central1",
        gcloud=gcloud,
        workdir=workdir,
        recheck_interval=1,
    )
    limit = scheduler.status_prefetch_concurrency
    num_jobs = max(12, limit * 3)
    jobs = []
    for i in range(num_jobs):
        job = await scheduler.create_job(i, ["echo", str(i)])
        await job.set_jid(f"gbatch-nolist-{i}")
        # Mix SUBMITTED and RUNNING jobs; both are queried on this sweep.
        status = JobStatus.SUBMITTED if i % 2 == 0 else JobStatus.RUNNING
        await job.set_status(status)
        jobs.append(job)

    in_flight = 0
    max_in_flight = 0

    async def tracked_get_job_state(self, jid):
        nonlocal in_flight, max_in_flight
        in_flight += 1
        max_in_flight = max(max_in_flight, in_flight)
        try:
            await asyncio.sleep(0.01)
            return "RUNNING"
        finally:
            in_flight -= 1

    async def forbidden_list(self):
        raise AssertionError("jobs.list must not be used while polling")

    monkeypatch.setattr(GBatchCliClient, "get_job_state", tracked_get_job_state)
    monkeypatch.setattr(GBatchCliClient, "list_job_states", forbidden_list)

    states = await scheduler.prefetch_job_states(jobs, polling_counter=0)

    assert states == {job.index: "RUNNING" for job in jobs}
    assert max_in_flight == limit


async def test_transitioned_status_file_skips_backend_entirely(
    gcloud, workdir, tmp_path, monkeypatch
):
    """An on-disk status that already moved transitions with zero backend calls."""
    log_file = tmp_path / "gcloud.log"
    monkeypatch.setenv("MOCK_GCLOUD_LOG", str(log_file))

    events = []

    class Recorder:
        @plugin.impl
        async def on_job_started(self, scheduler, job):
            events.append(("started", job.index))

        @plugin.impl
        async def on_job_succeeded(self, scheduler, job):
            events.append(("succeeded", job.index))

    scheduler = GbatchScheduler(
        project="test-project",
        location="us-central1",
        gcloud=gcloud,
        workdir=workdir,
    )
    job = await scheduler.create_job(0, ["echo", "0"])
    await job.set_jid("gbatch-skip-0")
    await job.set_status(JobStatus.SUBMITTED)
    await job.status_file.a_write_text(str(JobStatus.FINISHED))

    with plugin.plugins_context([Recorder()]):
        done = await scheduler.check_all_done([job], polling_counter=0)

    assert done is True
    assert job._status == JobStatus.FINISHED
    assert events == [("started", 0), ("succeeded", 0)]
    assert not log_file.exists()


class _FakeRestClient:
    """Minimal REST transport whose startup probe succeeds without network."""

    def __init__(self, project, location):
        self.project = project
        self.location = location
        self.closed = False

    async def get_job(self, jid):
        return None

    async def close(self):
        self.closed = True


async def test_api_auto_default_gcloud_name_does_not_force_cli(
    workdir, monkeypatch
):
    """gcloud='gcloud' is the default binary name, not an explicit CLI request."""
    monkeypatch.setattr(
        gbatch_mod,
        "_import_gbatch_api",
        lambda: (_FakeRestClient, GBatchApiError),
    )

    rest_scheduler = GbatchScheduler(
        project="test-project",
        location="us-central1",
        gcloud="gcloud",
        workdir=workdir,
        api="auto",
    )
    await rest_scheduler._resolve_transport()
    assert rest_scheduler._transport == "rest"

    custom_path_scheduler = GbatchScheduler(
        project="test-project",
        location="us-central1",
        gcloud="/custom/path/gcloud",
        workdir=workdir,
        api="auto",
    )
    await custom_path_scheduler._resolve_transport()
    assert custom_path_scheduler._transport == "cli"

    explicit_cli_scheduler = GbatchScheduler(
        project="test-project",
        location="us-central1",
        gcloud="gcloud",
        workdir=workdir,
        api="cli",
    )
    await explicit_cli_scheduler._resolve_transport()
    assert explicit_cli_scheduler._transport == "cli"


async def test_prefetch_partial_failure_keeps_success_and_resets_counter(
    gcloud, workdir, monkeypatch
):
    """One describe fails and one succeeds: keep the success and reset failures."""
    scheduler = GbatchScheduler(
        project="test-project",
        location="us-central1",
        gcloud=gcloud,
        workdir=workdir,
    )
    job0 = await scheduler.create_job(0, ["echo", "0"])
    await job0.set_jid("gbatch-partial-fail")
    await job0.set_status(JobStatus.SUBMITTED)

    job1 = await scheduler.create_job(1, ["echo", "1"])
    await job1.set_jid("gbatch-partial-ok")
    await job1.set_status(JobStatus.SUBMITTED)

    scheduler._consecutive_status_failures = 2

    async def flaky_get_job_state(self, jid):
        if jid == "gbatch-partial-fail":
            raise GBatchCliError(2, "mock gcloud describe failed")
        return "RUNNING"

    async def forbidden_list(self):
        raise AssertionError("jobs.list must not be used while polling")

    monkeypatch.setattr(GBatchCliClient, "get_job_state", flaky_get_job_state)
    monkeypatch.setattr(GBatchCliClient, "list_job_states", forbidden_list)

    states = await scheduler.prefetch_job_states([job0, job1], polling_counter=0)

    assert states == {1: "RUNNING"}
    assert scheduler._consecutive_status_failures == 0


async def test_prefetch_job_states_transport_resolution_failure_returns_none(
    gcloud, workdir, monkeypatch
):
    """A failed transport resolution returns None and is counted once."""
    scheduler = GbatchScheduler(
        project="test-project",
        location="us-central1",
        gcloud=gcloud,
        workdir=workdir,
    )
    job = await scheduler.create_job(0, ["echo", "0"])
    await job.set_jid("gbatch-resolve-fail-0")
    await job.set_status(JobStatus.SUBMITTED)

    async def failing_client(self):
        raise GBatchTransportError("no transport")

    monkeypatch.setattr(GbatchScheduler, "_client", failing_client)

    assert await scheduler.prefetch_job_states([job], polling_counter=0) is None
    assert scheduler._consecutive_status_failures == 1

    # An empty sweep must not reset the counter.
    assert await scheduler.prefetch_job_states([], polling_counter=0) == {}
    assert scheduler._consecutive_status_failures == 1


async def test_prefetch_statuses_respects_concurrency_limit(
    gcloud, workdir, monkeypatch
):
    """prefetch_statuses never has more than status_prefetch_concurrency reads
    in flight at once.
    """
    scheduler = GbatchScheduler(
        project="test-project",
        location="us-central1",
        gcloud=gcloud,
        workdir=workdir,
    )
    limit = scheduler.status_prefetch_concurrency
    num_jobs = max(12, limit * 3)
    jobs = []
    for i in range(num_jobs):
        job = await scheduler.create_job(i, ["echo", str(i)])
        job._status = JobStatus.RUNNING
        jobs.append(job)

    in_flight = 0
    max_in_flight = 0

    async def tracked_read(self):
        nonlocal in_flight, max_in_flight
        in_flight += 1
        max_in_flight = max(max_in_flight, in_flight)
        try:
            await asyncio.sleep(0.01)
            return JobStatus.RUNNING
        finally:
            in_flight -= 1

    monkeypatch.setattr(Job, "_read_status_file", tracked_read)

    statuses = await scheduler.prefetch_statuses(jobs, polling_counter=0)

    assert len(statuses) == num_jobs
    assert max_in_flight <= limit
    if limit > 1:
        assert max_in_flight == limit


async def _finish_job_after_submission(job: Job) -> None:
    """Simulate a Batch job that completes as soon as it is submitted."""
    while job._status not in (JobStatus.FINISHED, JobStatus.FAILED):
        if (
            job._status == JobStatus.SUBMITTED
            and await job._read_status_file() == JobStatus.SUBMITTED
        ):
            await job.status_file.a_write_text(str(JobStatus.FINISHED))
            return
        await asyncio.sleep(0.01)


async def test_xqute_reuses_gbatch_cli_transport_across_runs(
    gcloud, workdir, monkeypatch
):
    """A second run on the same Xqute object still has a usable CLI client."""
    xqute = Xqute(
        "gbatch",
        workdir=workdir,
        scheduler_opts={
            "project": "test-project",
            "location": "us-central1",
            "gcloud": gcloud,
            "api": "cli",
        },
    )

    # Skip gcloud submission so run 2 reaches the client-backed status poll.
    async def submit_job(self, job):
        return f"gbatch-test-{job.index}"

    monkeypatch.setattr(GbatchScheduler, "submit_job", submit_job)

    for cmd in (["echo", "1"], ["echo", "2"]):
        # run 1 ends the polling loop; reset so run 2 polls as well.
        xqute._cancelling = False
        await xqute.feed(cmd)
        job = xqute.jobs[-1]
        finisher = asyncio.create_task(_finish_job_after_submission(job))
        await asyncio.wait_for(xqute.run_until_complete(), timeout=10)
        await finisher

        assert job._status == JobStatus.FINISHED, await job.stderr_file.a_read_text()
        assert xqute.scheduler._transport == "cli"


async def test_gbatch_cleanup_is_idempotent_and_client_reusable(gcloud, workdir):
    """cleanup() can run repeatedly and leaves the transport callable."""
    scheduler = GbatchScheduler(
        project="test-project",
        location="us-central1",
        gcloud=gcloud,
        workdir=workdir,
        api="cli",
    )
    await scheduler.post_init()

    await scheduler.cleanup()
    await scheduler.cleanup()

    assert scheduler._api_client is not None
    assert await scheduler._api_client.list_job_states() == {}


def _failing_cancel_gcloud(gcloud, tmp_path):
    """Build a gcloud wrapper whose cancel always exits 1 and is logged."""
    wrapper = tmp_path / "gcloud_fail_cancel"
    wrapper.write_text(
        "#!/bin/sh\n"
        'if [ "$1" = "batch" ] && [ "$2" = "jobs" ] && [ "$3" = "cancel" ]; then\n'
        '  echo "$@" >> "$MOCK_GCLOUD_LOG"\n'
        "  exit 1\n"
        "fi\n"
        f'exec "{gcloud}" "$@"\n',
        encoding="utf-8",
    )
    wrapper.chmod(wrapper.stat().st_mode | stat.S_IEXEC)
    return str(wrapper)


async def test_kill_job_skips_cancel_for_terminal_state(
    gcloud, workdir, tmp_path, monkeypatch
):
    """A SUCCEEDED job is not cancelled, so its cancel failure cannot raise."""
    log_file = tmp_path / "gcloud.log"
    monkeypatch.setenv("MOCK_GCLOUD_LOG", str(log_file))
    monkeypatch.setenv("MOCK_GCLOUD_JOBS", json.dumps({"gbatch-done-0": "SUCCEEDED"}))

    scheduler = GbatchScheduler(
        project="test-project",
        location="us-central1",
        gcloud=str(_failing_cancel_gcloud(gcloud, tmp_path)),
        workdir=workdir,
        api="cli",
    )
    job = await scheduler.create_job(0, ["echo", "0"])
    await job.set_jid("gbatch-done-0")

    await scheduler.kill_job(job)

    calls = log_file.read_text(encoding="utf-8").splitlines()
    assert not any(c.startswith("batch jobs cancel") for c in calls)


async def test_kill_running_jobs_continues_after_one_failure(workdir, monkeypatch):
    """One failed kill is logged and the remaining RUNNING jobs are still killed."""
    attempted = []

    class FailingKillScheduler(GbatchScheduler):
        async def kill_job(self, job):
            attempted.append(job.index)
            if job.index == 0:
                raise RuntimeError("cancel failed for job 0")

    scheduler = FailingKillScheduler(
        project="test-project",
        location="us-central1",
        gcloud="/bin/true",
        workdir=workdir,
        api="cli",
    )
    jobs = []
    for index in range(3):
        job = await scheduler.create_job(index, ["echo", str(index)])
        await job.set_jid(f"gbatch-kill-{index}")
        await job.set_status(JobStatus.RUNNING)
        jobs.append(job)

    await scheduler.kill_running_jobs(jobs)

    assert attempted == [0, 1, 2]
    assert jobs[1]._status == JobStatus.FINISHED
    assert jobs[2]._status == JobStatus.FINISHED


async def test_terminal_job_skipping_cancel_reaches_finished(
    gcloud, workdir, tmp_path, monkeypatch
):
    """A terminal job whose cancel is skipped still transitions out of KILLING."""
    monkeypatch.setenv(
        "MOCK_GCLOUD_JOBS", json.dumps({"gbatch-finished-0": "SUCCEEDED"})
    )

    scheduler = GbatchScheduler(
        project="test-project",
        location="us-central1",
        gcloud=_failing_cancel_gcloud(gcloud, tmp_path),
        workdir=workdir,
        api="cli",
    )
    job = await scheduler.create_job(0, ["echo", "0"])
    await job.set_jid("gbatch-finished-0")

    await scheduler.kill_job_and_update_status(job)

    assert await job.get_status(True) == JobStatus.FINISHED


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
            assert calls.count("auth print-access-token") == 1
            assert any(c.startswith("batch jobs describe") for c in calls)
        finally:
            await scheduler.cleanup()


async def test_api_auto_falls_back_to_cli_when_adc_unreachable(
    gcloud, workdir, monkeypatch, caplog, tmp_path
):
    """api='auto' resolves to CLI when ADC cannot be obtained, warning about it."""
    log_file = tmp_path / "gcloud.log"
    monkeypatch.setenv("MOCK_GCLOUD_LOG", str(log_file))
    monkeypatch.setattr(shutil, "which", lambda _cmd: gcloud)
    rest = GBatchApiClient(PROJECT, LOCATION, token=_UnreachableAdcToken())

    scheduler = GbatchScheduler(
        project=PROJECT,
        location=LOCATION,
        workdir=workdir,
        api="auto",
    )
    scheduler.gcloud = gcloud
    scheduler._api_client = rest
    try:
        with caplog.at_level(logging.WARNING, logger=xqute_logger.name):
            await scheduler.post_init()

        assert scheduler._transport == "cli"
        assert isinstance(scheduler._api_client, GBatchCliClient)
        # The failed REST client is closed instead of leaked.
        assert rest._session is None
        calls = log_file.read_text(encoding="utf-8").splitlines()
        assert calls == ["auth print-access-token"]
        warnings = [
            rec.getMessage()
            for rec in caplog.records
            if rec.levelno == logging.WARNING
            and "ADC unavailable" in rec.getMessage()
        ]
        assert len(warnings) == 1
    finally:
        await scheduler.cleanup()


async def test_api_auto_adc_unreachable_but_gcloud_unauthenticated_raises(
    gcloud, workdir, monkeypatch
):
    """auto reports both the ADC failure and gcloud's missing-account diagnostic."""
    monkeypatch.setattr(shutil, "which", lambda _cmd: gcloud)
    monkeypatch.setenv("MOCK_GCLOUD_FAIL", "auth")
    rest = GBatchApiClient(PROJECT, LOCATION, token=_UnreachableAdcToken())

    scheduler = GbatchScheduler(
        project=PROJECT,
        location=LOCATION,
        workdir=workdir,
        api="auto",
    )
    scheduler.gcloud = gcloud
    scheduler._api_client = rest
    try:
        with pytest.raises(RuntimeError) as exc_info:
            await scheduler.post_init()

        msg = str(exc_info.value)
        assert "Application Default Credentials" in msg
        assert "Cannot connect to the GCE metadata server" in msg
        assert "You do not currently have an active account selected" in msg
        assert "not usable" in msg
        assert scheduler._transport is None
        assert scheduler._api_client is None
        assert rest._session is None
    finally:
        await scheduler.cleanup()


async def test_check_auth_timeout_raises(tmp_path):
    """A non-responsive gcloud is reported as a timeout, not left running."""
    slow_gcloud = tmp_path / "gcloud_slow"
    slow_gcloud.write_text("#!/bin/sh\nexec sleep 5\n", encoding="utf-8")
    slow_gcloud.chmod(slow_gcloud.stat().st_mode | stat.S_IEXEC)

    client = GBatchCliClient(str(slow_gcloud), PROJECT, LOCATION)
    start = time.monotonic()
    with pytest.raises(GBatchCliError, match="timed out"):
        await client.check_auth(timeout=0.1)
    assert time.monotonic() - start < 2


async def test_api_cli_does_not_probe_auth(gcloud, workdir, tmp_path, monkeypatch):
    """Explicit api='cli' stays unconditional even when the CLI cannot mint a token."""
    log_file = tmp_path / "gcloud.log"
    monkeypatch.setenv("MOCK_GCLOUD_LOG", str(log_file))
    monkeypatch.setenv("MOCK_GCLOUD_FAIL", "auth")

    scheduler = GbatchScheduler(
        project=PROJECT,
        location=LOCATION,
        gcloud=gcloud,
        workdir=workdir,
        api="cli",
    )
    await scheduler.post_init()

    assert scheduler._transport == "cli"
    assert isinstance(scheduler._api_client, GBatchCliClient)
    calls = (
        log_file.read_text(encoding="utf-8").splitlines()
        if log_file.exists()
        else []
    )
    assert not any(c.startswith("auth ") for c in calls)


async def test_api_auto_adc_unreachable_without_gcloud_raises(
    workdir, monkeypatch
):
    """auto raises naming both the ADC failure and the missing gcloud binary."""
    monkeypatch.setattr(shutil, "which", lambda _cmd: None)
    rest = GBatchApiClient(PROJECT, LOCATION, token=_UnreachableAdcToken())

    scheduler = GbatchScheduler(
        project=PROJECT,
        location=LOCATION,
        workdir=workdir,
        api="auto",
    )
    scheduler._api_client = rest
    try:
        with pytest.raises(RuntimeError) as exc_info:
            await scheduler.post_init()

        msg = str(exc_info.value)
        assert "Application Default Credentials" in msg
        assert "could not be found on PATH" in msg
        assert "'gcloud'" in msg
        assert scheduler._transport is None
        assert scheduler._api_client is None
        assert rest._session is None
    finally:
        await scheduler.cleanup()


async def test_api_rest_adc_unreachable_raises_without_fallback(
    gcloud, workdir, monkeypatch
):
    """Explicit api='rest' propagates the ADC error instead of falling back."""
    monkeypatch.setattr(shutil, "which", lambda _cmd: gcloud)
    rest = GBatchApiClient(PROJECT, LOCATION, token=_UnreachableAdcToken())

    scheduler = GbatchScheduler(
        project=PROJECT,
        location=LOCATION,
        workdir=workdir,
        api="rest",
    )
    scheduler.gcloud = gcloud
    scheduler._api_client = rest
    try:
        with pytest.raises(aiohttp.ClientError):
            await scheduler.post_init()

        assert scheduler._transport is None
        assert scheduler._api_client is None
        assert rest._session is None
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


async def test_api_auto_polls_over_rest_without_listing(
    gcloud, workdir, tmp_path, monkeypatch
):
    """In api='auto', the probe resolves to REST and polling uses per-job GET."""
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
            assert calls == ["probe", "get"]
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
            assert calls.count("auth print-access-token") == 1
            assert any(c.startswith("batch jobs describe") for c in calls)
        finally:
            await scheduler.cleanup()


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
            assert not any(
                c.startswith("batch jobs list") for c in cli_calls
            )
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


async def test_api_rest_zero_gcloud_across_sweep(
    gcloud, workdir, tmp_path, monkeypatch
):
    """api='rest' makes zero gcloud calls across check_all_done."""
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


async def test_get_job_state_raises_on_generic_gcloud_failure(gcloud, monkeypatch):
    """Generic gcloud describe failures raise GBatchCliError with stderr."""
    monkeypatch.setenv("MOCK_GCLOUD_FAIL", "describe")
    client = GBatchCliClient(gcloud, PROJECT, LOCATION)
    with pytest.raises(GBatchCliError) as exc_info:
        await client.get_job_state("gbatch-generic-0")
    assert exc_info.value.returncode == 2
    assert "mock gcloud describe failed" in str(exc_info.value)


async def test_get_job_state_returns_unknown_when_job_not_found(gcloud, monkeypatch):
    """NOT_FOUND from gcloud describe returns UNKNOWN (guards _delete_job)."""
    monkeypatch.setenv("MOCK_GCLOUD_FAIL", "describe-not-found")
    client = GBatchCliClient(gcloud, PROJECT, LOCATION)
    assert await client.get_job_state("gbatch-absent-0") == "UNKNOWN"


async def test_job_status_failures_are_bounded(gcloud, workdir, monkeypatch):
    """Repeated _get_job_status failures stop at the limit and reset on success."""
    monkeypatch.setenv("MOCK_GCLOUD_FAIL", "describe")
    scheduler = GbatchScheduler(
        project=PROJECT,
        location=LOCATION,
        gcloud=gcloud,
        workdir=workdir,
        api="cli",
    )
    job = await scheduler.create_job(0, ["echo", "0"])
    await job.set_jid("gbatch-bounded-0")

    for attempt in range(1, MAX_CONSECUTIVE_STATUS_FAILURES):
        with pytest.raises(GBatchCliError) as exc_info:
            await scheduler._get_job_status(job)
        assert "consecutive times" not in str(exc_info.value)
        assert scheduler._consecutive_status_failures == attempt

    with pytest.raises(GBatchTransportError) as limit_exc:
        await scheduler._get_job_status(job)
    msg = str(limit_exc.value)
    assert f"{MAX_CONSECUTIVE_STATUS_FAILURES} consecutive times" in msg
    assert "mock gcloud describe failed" in msg
    assert isinstance(limit_exc.value.__cause__, GBatchCliError)
    assert scheduler._consecutive_status_failures == MAX_CONSECUTIVE_STATUS_FAILURES

    # A successful read resets the consecutive-failure counter.
    monkeypatch.delenv("MOCK_GCLOUD_FAIL")
    assert await scheduler._get_job_status(job) == "RUNNING"
    assert scheduler._consecutive_status_failures == 0

    # After reset, a single failure is below the limit again.
    monkeypatch.setenv("MOCK_GCLOUD_FAIL", "describe")
    with pytest.raises(GBatchCliError) as after_reset:
        await scheduler._get_job_status(job)
    assert "consecutive times" not in str(after_reset.value)
    assert scheduler._consecutive_status_failures == 1


async def test_prefetch_failure_also_counts_toward_the_limit(
    gcloud, workdir, monkeypatch
):
    """Repeated per-job status failures hit the limit instead of returning None."""
    monkeypatch.setenv("MOCK_GCLOUD_FAIL", "describe")
    scheduler = GbatchScheduler(
        project=PROJECT,
        location=LOCATION,
        gcloud=gcloud,
        workdir=workdir,
        api="cli",
    )
    job = await scheduler.create_job(0, ["echo", "0"])
    await job.set_jid("gbatch-list-bounded-0")
    await job.set_status(JobStatus.SUBMITTED)

    for attempt in range(1, MAX_CONSECUTIVE_STATUS_FAILURES):
        assert await scheduler.prefetch_job_states([job], polling_counter=0) is None
        assert scheduler._consecutive_status_failures == attempt

    # Returning {} (e.g. no active jobs) must not reset the counter.
    assert await scheduler.prefetch_job_states([], polling_counter=0) == {}
    assert scheduler._consecutive_status_failures == MAX_CONSECUTIVE_STATUS_FAILURES - 1

    with pytest.raises(GBatchTransportError) as limit_exc:
        await scheduler.prefetch_job_states([job], polling_counter=0)
    msg = str(limit_exc.value)
    assert f"{MAX_CONSECUTIVE_STATUS_FAILURES} consecutive times" in msg
    assert "mock gcloud describe failed" in msg
    assert isinstance(limit_exc.value.__cause__, GBatchCliError)
