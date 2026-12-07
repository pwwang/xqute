from __future__ import annotations

import asyncio
import json
import re
import shlex
import shutil
import getpass
from pathlib import Path
from typing import Sequence
from copy import deepcopy
from hashlib import sha256
from panpath import GSPath, PanPath, LocalPath

from ..job import Job
from ..scheduler import Scheduler
from ..defaults import (
    DEFAULT_WORKDIR_NAME,
    JOBCMD_WRAPPER_LANG,
    JobStatus,
    SLEEP_INTERVAL_GBATCH_STATUS_CHECK,
)
from ..utils import logger, sanitize_mounts
from ..path import SpecPath
from .gbatch_cli import GBatchCliClient, GBatchCliError
from .gbatch_transport import GBatchTransport, GBatchTransportError

JOBNAME_PREFIX_RE = re.compile(r"^[a-zA-Z][a-zA-Z0-9-]{0,47}$")
_VALID_API_MODES = ("auto", "rest", "cli")
_TRANSPORT_PROBE_JOB_ID = "xqute-permission-probe"
_CLI_AUTH_PROBE_TIMEOUT = 30.0
# Bounded tolerance for consecutive Batch status-query failures.
# Each poll wait uses SLEEP_INTERVAL_GBATCH_STATUS_CHECK (and recheck_interval
# for running jobs), so 5 failures spans a persistently broken transport rather
# than a single transient blip.
MAX_CONSECUTIVE_STATUS_FAILURES = 5


def _import_gbatch_api():
    import aiohttp  # noqa: F401
    from gcloud.aio.auth import Token  # noqa: F401
    from .gbatch_api import GBatchApiClient, GBatchApiError

    return GBatchApiClient, GBatchApiError


class GbatchScheduler(Scheduler):
    """Scheduler for Google Cloud Batch

    You can pass extra configuration parameters to the constructor
    that will be used in the job configuration file.
    For example, you can pass `taskGroups` to specify the task groups
    and their specifications.

    For using containers, it is a little bit tricky to specify the commands.
    When no `entrypoint` is specified, the `commands` should be a list
    with the first element being the interpreter (e.g. `/bin/bash`)
    and the second element being the path to the wrapped job script.
    If the `entrypoint` is specified, we can use the `{lang}` and `{script}`
    placeholders in the `commands` list, where `{lang}` will be replaced
    with the interpreter (e.g. `/bin/bash`) and `{script}` will be replaced
    with the path to the wrapped job script.
    With `entrypoint` specified and no `{script}` placeholder, the joined command
    will be the interpreter followed by the path to the wrapped job script will be
    appended to the `commands` list.

    Args:
        project: GCP project ID
        location: GCP location (e.g. us-central1)
        volumes: GCS path to mount (e.g. gs://my-bucket:/mnt/my-bucket)
            You can pass a list of mounts. Read-only mode (:ro) is not supported.
            You can also use named mount like `NAME[:rw]=gs://bucket/dir`
            then it will be mounted to `/mnt/disks/NAME` in the container.
            You can use environment variable `NAME` in your job scripts to
            refer to the mounted path.
        mount: Alias for `volumes`
        volume_as_cwd: GCS path to mount as the working directory (e.g. gs://my-bucket)
            If specified, the working directory will be set to this path,
            and the job script will be executed in this directory (cwd).
            The `workdir` will default to `mount_as_cwd/.xqute`,
             and the `cwd` will default to `<DEFAULT_MOUNTED_ROOT>/.cwd/.xqute`.
            You can also specify `workdir` explicitly, but `cwd` will always be set to
            `<DEFAULT_MOUNTED_ROOT>/.xqute`.
        mount_as_cwd: Alias for `volume_as_cwd`
        service_account: GCP service account email (e.g. test-account@example.com)
        network: GCP network (e.g. default-network)
        subnetwork: GCP subnetwork (e.g. regions/us-central1/subnetworks/default)
        no_external_ip_address: Whether to disable external IP address
        machine_type: GCP machine type (e.g. e2-standard-4)
        provisioning_model: GCP provisioning model (e.g. SPOT)
        image_uri: Container image URI (e.g. ubuntu-2004-lts)
        entrypoint: Container entrypoint (e.g. /bin/bash)
        commands: The command list to run in the container.
            There are three ways to specify the commands:
            1. If no entrypoint is specified, the final command will be
            [commands, wrapped_script], where the entrypoint is the wrapper script
            interpreter that is determined by `JOBCMD_WRAPPER_LANG` (e.g. /bin/bash),
            commands is the list you provided, and wrapped_script is the path to the
            wrapped job script.
            2. You can specify something like "-c", then the final command
            will be ["-c", "wrapper_script_interpreter, wrapper_script"]
            3. You can use the placeholders `{lang}` and `{script}` in the commands
            list, where `{lang}` will be replaced with the interpreter (e.g. /bin/bash)
            and `{script}` will be replaced with the path to the wrapped job script.
            For example, you can specify ["{lang} {script}"] and the final command
            will be ["wrapper_interpreter, wrapper_script"]
        runnables: Additional runnables to run before or after the main job.
            Each runnable should be a dictionary that follows the
            [GCP Batch API specification](https://cloud.google.com/batch/docs/reference/rest/v1/projects.locations.jobs#runnable).
            You can also specify an "order" key in the dictionary to control the
            execution order of the runnables. Runnables with negative order
            will be executed before the main job, and those with non-negative
            order will be executed after the main job. The main job runnable
            will always be executed in the order it is defined in the list.
        api: Transport mode for talking to Google Cloud Batch: ``"auto"``
            (default), ``"rest"``, or ``"cli"``. ``"auto"`` resolves the
            transport once during ``post_init()`` and never switches
            afterwards; it selects ``"cli"`` without any network access when
            a non-default ``gcloud`` path is passed explicitly or the ``gcs``
            extra is unavailable. Otherwise it runs one REST probe and falls
            back to ``"cli"`` when

            1. the probe returns HTTP 401/403 (credentials that ADC can load
               are not accepted) and ``gcloud`` is resolvable on ``PATH``, or
            2. ADC credentials cannot be obtained at all — for example the GCE
               metadata server is unreachable because the code is not running
               on Google Cloud — and ``gcloud`` is resolvable on ``PATH``.

            In both fallbacks the switch is logged: HTTP 401/403 at INFO,
            an unreachable ADC at WARNING. Each fallback verifies the CLI with
            one ``gcloud auth print-access-token`` invocation; if it fails, the
            error names both the original failure and gcloud's own diagnostic,
            so an installed but unauthenticated CLI cannot silently become a
            transport that hangs. Because the REST transport (ADC) and the CLI
            transport (``gcloud``'s own account) authenticate through independent
            chains, falling back means the run uses the ``gcloud`` identity
            instead of the ADC one. If ``gcloud`` is not on ``PATH`` the failure
            is reported as a ``RuntimeError`` naming both problems, rather than
            a raw transport exception. ``"rest"`` and ``"cli"`` pin the
            transport and never fall back; explicit ``"cli"`` is not probed.
        *args, **kwargs: Other arguments passed to base Scheduler class
    """  # noqa: E501

    name = "gbatch"
    DEFAULT_MOUNTED_ROOT = "/mnt/disks"
    # Measured best on 160-job GCS-emulator sweep (10 runs): conc=1 141 ms,
    # conc=4 126 ms median / 129 ms mean (no stalls), conc=8 302 ms mean
    # (1 s tail spikes), conc=16/32 >1000 ms median.
    status_prefetch_concurrency = 4
    # Cloud Batch VMs take about two minutes to boot, so checking every 1 s
    # poll tick for a pre-run failure would issue ~120 gcloud describes per
    # submitted job. Check once every 15 ticks instead.
    submitted_recheck_interval = 15

    __slots__ = Scheduler.__slots__ + (
        "gcloud",
        "api",
        "project",
        "location",
        "runnable_index",
        "_path_envs",
        "_kwargs",
        "_kwargs_orig",
        "_gcloud_explicit",
        "_transport",
        "_api_client",
        "_consecutive_status_failures",
    )

    def __init__(
        self,
        *args,
        project: str,
        location: str,
        volumes: str | Sequence[str] | None = None,  # type: ignore
        mount: str | Sequence[str] | None = None,
        volume_as_cwd: str | None = None,
        mount_as_cwd: str | None = None,
        service_account: str | None = None,
        network: str | None = None,
        subnetwork: str | None = None,
        no_external_ip_address: bool | None = None,
        machine_type: str | None = None,
        provisioning_model: str | None = None,
        image_uri: str | None = None,
        entrypoint: str | None = None,
        commands: str | Sequence[str] | None = None,
        runnables: Sequence[dict] | None = None,
        api: str = "auto",
        **kwargs,
    ):
        """Construct the gbatch scheduler"""

        if api not in _VALID_API_MODES:
            raise ValueError(
                f"Invalid 'api' option: {api!r}. "
                f"Expected one of {', '.join(_VALID_API_MODES)}."
            )

        if mount and volumes:
            raise ValueError(
                "You can't specify both 'mount' and 'volumes' arguments. "
                "Use only one of them."
            )

        if mount_as_cwd and volume_as_cwd:
            raise ValueError(
                "You can't specify both 'mount_as_cwd' and 'volume_as_cwd' arguments. "
                "Use only one of them."
            )

        raw_gcloud = kwargs.pop("gcloud", None)
        # The default binary name is not an explicit CLI choice: callers that
        # forward ``gcloud="gcloud"`` from an argparse default must still let
        # ``api="auto"`` select REST.
        self._gcloud_explicit: bool = bool(
            raw_gcloud and raw_gcloud != "gcloud"
        )
        self.gcloud = raw_gcloud or "gcloud"
        self.api = api
        self.project = project
        self.location = location
        self._path_envs: dict[str, str] = {}
        self._transport: str | None = None
        self._api_client: GBatchTransport | None = None
        self._consecutive_status_failures: int = 0

        mount_as_cwd = mount_as_cwd or volume_as_cwd
        if mount_as_cwd and not mount_as_cwd.startswith("gs://"):
            raise ValueError(
                "'mount_as_cwd' should be a GCS path starting with 'gs://', "
                f"got '{mount_as_cwd}'."
            )

        cwd = kwargs.get("cwd")
        if mount_as_cwd and cwd:
            raise ValueError(
                "'mount_as_cwd' and 'cwd' cannot be specified at the same time."
            )

        if cwd:
            cwd = PanPath(cwd)
            if not isinstance(cwd, LocalPath):
                raise ValueError(
                    "'cwd' should be a local path from inside the VM, got "
                    f"'{cwd}' of type '{type(cwd).__name__}'."
                )

        if not args:
            kwargs.setdefault("workdir", DEFAULT_WORKDIR_NAME)
        super().__init__(*args, **kwargs)

        if not JOBNAME_PREFIX_RE.match(self.jobname_prefix):
            raise ValueError(
                "'jobname_prefix' for gbatch scheduler doesn't follow pattern "
                f"'^[a-zA-Z][a-zA-Z0-9-]{{0,47}}$', got '{self.jobname_prefix}'."
            )

        task_groups = self.config.setdefault("taskGroups", [])
        if not task_groups:
            task_groups.append({})
        if not task_groups[0]:
            task_groups[0] = {}

        task_spec = task_groups[0].setdefault("taskSpec", {})
        task_volumes: list[dict] = task_spec.setdefault("volumes", [])
        if not isinstance(task_volumes, list):
            raise ValueError(
                "'taskGroups[0].taskSpec.volumes' should be a list for "
                "gbatch configuration."
            )

        task_runnables = task_spec.setdefault("runnables", [])

        # Process additional runnables with ordering
        additional_runnables = []
        if runnables:
            for runnable_dict in runnables:
                runnable_copy = deepcopy(runnable_dict)
                order = runnable_copy.pop("order", 0)
                additional_runnables.append((order, runnable_copy))

        # Sort by order
        additional_runnables.sort(key=lambda x: x[0])

        # Create main job runnable
        if not task_runnables:
            task_runnables.append({})
        if not task_runnables[0]:
            task_runnables[0] = {}

        job_runnable = task_runnables[0]
        if "container" in job_runnable or image_uri:
            job_runnable.setdefault("container", {})
            if not isinstance(job_runnable["container"], dict):  # pragma: no cover
                raise ValueError(
                    "'taskGroups[0].taskSpec.runnables[0].container' should be a "
                    "dictionary for gbatch configuration."
                )
            if image_uri:
                job_runnable["container"].setdefault("image_uri", image_uri)
            if entrypoint:
                job_runnable["container"].setdefault("entrypoint", entrypoint)

            job_runnable["container"].setdefault("commands", commands or [])
        else:
            job_runnable["script"] = {
                "text": None,  # placeholder for job command
                "_commands": commands,  # Store commands for later use
            }

        # Clear existing runnables and rebuild with proper ordering
        task_runnables.clear()

        # Add runnables with negative order (before job)
        for order, runnable_dict in additional_runnables:
            if order < 0:
                task_runnables.append(runnable_dict)

        # Add the main job runnable
        task_runnables.append(job_runnable)
        self.runnable_index = len(task_runnables) - 1

        # Add runnables with positive order (after job)
        for order, runnable_dict in additional_runnables:
            if order >= 0:
                task_runnables.append(runnable_dict)

        # Only logs the stdout/stderr of submission (when wrapped script doesn't run)
        # The logs of the wrapped script are logged to stdout/stderr files
        # in the workdir.
        logs_policy = self.config.setdefault("logsPolicy", {})
        logs_policy.setdefault("destination", "CLOUD_LOGGING")

        # Add some labels for filtering by `gcloud batch jobs list`
        labels = self.config.setdefault("labels", {})
        labels.setdefault("xqute", "true")
        labels.setdefault("user", getpass.getuser())

        allocation_policy = self.config.setdefault("allocationPolicy", {})

        if service_account:
            allocation_policy.setdefault("serviceAccount", {}).setdefault(
                "email", service_account
            )

        if network or subnetwork or no_external_ip_address is not None:
            network_interface = allocation_policy.setdefault("network", {}).setdefault(
                "networkInterfaces", []
            )
            if not network_interface:
                network_interface.append({})
            network_interface = network_interface[0]
            if network:
                network_interface.setdefault("network", network)
            if subnetwork:
                network_interface.setdefault("subnetwork", subnetwork)
            if no_external_ip_address is not None:
                network_interface.setdefault(
                    "noExternalIpAddress", no_external_ip_address
                )

        if machine_type or provisioning_model:
            instances = allocation_policy.setdefault("instances", [])
            if not instances:
                instances.append({})
            policy = instances[0].setdefault("policy", {})
            if machine_type:
                policy.setdefault("machineType", machine_type)
            if provisioning_model:
                policy.setdefault("provisioningModel", provisioning_model)

        email = allocation_policy.get("serviceAccount", {}).get("email")
        if email:
            # 63 character limit, '@' is not allowed in labels
            # labels.setdefault("email", email[:63])
            labels.setdefault("sacct", email.split("@", 1)[0][:63])

        self._kwargs = {
            "mount": mount or volumes,
            "mount_as_cwd": mount_as_cwd,
            "workdir": kwargs.get("workdir"),
            "mounted_workdir": kwargs.get("mounted_workdir"),
            # Snapshot of the volumes given via config, so post_init() can
            # rebuild the config list instead of appending to it.
            "config_volumes": list(task_volumes),
        }
        self._kwargs_orig = dict(self._kwargs)

    async def post_init(self):
        # post_init() mutates _kwargs below; reset it so a repeated call
        # derives everything from the original arguments again.
        self._kwargs = dict(self._kwargs_orig)
        mount: list[str] = self._kwargs["mount"] or []
        if not isinstance(mount, Sequence) or isinstance(mount, str):
            mount = [mount]
        else:
            mount = list(mount)

        mount_as_cwd = self._kwargs["mount_as_cwd"]
        if mount_as_cwd:
            mount.insert(0, f"{mount_as_cwd}:{self.DEFAULT_MOUNTED_ROOT}/.cwd")

        mount_modes: dict[Path, str] = {}
        mounts, self._path_envs = await sanitize_mounts(
            mount,
            self.DEFAULT_MOUNTED_ROOT,
            mount_modes=mount_modes,
        )
        for mounted, mode in mount_modes.items():
            if mode == "ro":
                raise ValueError(
                    f"Cloud Batch cannot honor read-only mount: {mounted}"
                )

        workdir_path = PanPath(self._kwargs["workdir"] or DEFAULT_WORKDIR_NAME)
        if mount_as_cwd:
            self.cwd = f"{self.DEFAULT_MOUNTED_ROOT}/.cwd"

            workdir_mount_needed = workdir_path.is_absolute()
            if not workdir_mount_needed:
                self._kwargs["workdir"] = f"{mount_as_cwd}/{workdir_path}"
                self._kwargs["mounted_workdir"] = (
                    self._kwargs["mounted_workdir"]
                    or f"{self.cwd}/{workdir_path}"
                )

                # If mounted_workdir is set, and it is not under any mounted paths,
                # we need to mount the workdir as well
                if not any(
                    Path(self._kwargs["mounted_workdir"]).is_relative_to(mounted)
                    for _, mounted in mounts
                ):
                    workdir_mount_needed = True
        elif self.cwd:
            cwd = Path(self.cwd)
            workdir_mount_needed = workdir_path.is_absolute()
            if not workdir_mount_needed:
                # get the cloud cwd
                cloud_cwd = None
                for host, mounted in mounts:
                    if cwd.is_relative_to(mounted):
                        cloud_cwd = (
                            host / cwd.relative_to(mounted),
                            mounted / cwd.relative_to(mounted),
                        )
                        break

                if cloud_cwd is None:
                    raise ValueError(
                        "Can't determine workdir with a relative path to "
                        "the mounted cwd. Use an absolute path for workdir or ensure "
                        "`cwd` is under one of the mounted paths."
                    )

                self._kwargs["workdir"] = f"{cloud_cwd[0]}/{workdir_path}"
                self._kwargs["mounted_workdir"] = (
                    self._kwargs["mounted_workdir"]
                    or f"{cloud_cwd[1]}/{workdir_path}"
                )

                if not any(
                    Path(self._kwargs["mounted_workdir"]).is_relative_to(mounted)
                    for _, mounted in mounts
                ):
                    workdir_mount_needed = True
        else:
            workdir_mount_needed = True

        if workdir_mount_needed:
            self._kwargs["mounted_workdir"] = (
                self._kwargs["mounted_workdir"]
                or f"{self.DEFAULT_MOUNTED_ROOT}/{DEFAULT_WORKDIR_NAME}"
            )

        self.workdir = SpecPath(
            self._kwargs["workdir"],
            mounted=self._kwargs["mounted_workdir"],
        )

        if not isinstance(self.workdir, GSPath):
            raise ValueError(
                "'gbatch' scheduler requires google cloud storage 'workdir'."
            )

        # Rebuild from scratch so a repeated post_init() doesn't duplicate
        volumes: list[dict] = list(self._kwargs["config_volumes"])

        for host, mounted in mounts:
            if not isinstance(host, GSPath):
                raise ValueError(
                    f"Mount source '{host}' is not a GCS path. "
                    "Please specify a GCS path starting with 'gs://'."
                )

            volumes.append(
                {
                    "gcs": {"remotePath": "/".join(host.parts[1:])},
                    "mountPath": str(mounted),
                }
            )

        if workdir_mount_needed:
            volumes.insert(
                int(bool(mount_as_cwd)),
                {
                    "gcs": {"remotePath": str(self.workdir).split("://", 1)[1]},
                    "mountPath": str(self.workdir.mounted),
                },
            )

        self.config["taskGroups"][0]["taskSpec"]["volumes"] = volumes
        await self._resolve_transport()

    async def _resolve_transport(self) -> None:
        """Resolve and lock the REST vs gcloud CLI transport once.

        Selects ``"cli"`` immediately when ``api="cli"``, when a non-default
        ``gcloud`` path was passed explicitly, or when the ``gcs`` extra is
        unavailable. Otherwise probes the REST transport once with ``jobs.get``.

        Under ``api="auto"`` the probe fails over to ``"cli"`` on HTTP 401/403,
        and also when ADC cannot be obtained at all (an ``aiohttp.ClientError``
        or ``OSError``, e.g. an unreachable GCE metadata server). Both
        fallbacks require ``gcloud`` to be resolvable and verify it with one
        ``gcloud auth print-access-token`` invocation before selecting it. If
        that check fails, the error names both the original ADC/probe failure
        and gcloud's own diagnostic. This costs one CLI subprocess only on a
        fallback path; ``api="cli"`` is not probed because it is an explicit
        user choice and remains unconditional. If the CLI is not resolvable,
        the error names both the probe failure and the missing binary. Explicit
        ``api="rest"`` and ``api="cli"`` never fall back.

        The resolved transport is cached on ``self._transport`` and this method
        is a no-op on later calls. On failure the client is closed and
        ``_transport`` / ``_api_client`` are left as ``None``, so a failed
        resolution holds no half-initialised state.
        """
        if self._transport is not None:
            return

        if self.api == "cli":
            self._transport = "cli"
            self._api_client = GBatchCliClient(
                self.gcloud, self.project, self.location
            )
            logger.info(
                "/Sched-%s Resolved transport: %s (api='cli').",
                self.name,
                self._transport,
            )
            return

        if self.api == "auto" and self._gcloud_explicit:
            self._transport = "cli"
            self._api_client = GBatchCliClient(
                self.gcloud, self.project, self.location
            )
            logger.info(
                "/Sched-%s Resolved transport: %s (explicit gcloud=%r).",
                self.name,
                self._transport,
                self.gcloud,
            )
            return

        rest = self._api_client
        self._api_client = None
        if rest is None:
            try:
                client_cls, _ = _import_gbatch_api()
            except ImportError as exc:
                if self.api == "rest":
                    raise ImportError(
                        "Google Cloud Batch REST API requires the 'gcs' extra "
                        "(install with `pip install 'xqute[gcs]'`)."
                    ) from exc
                self._transport = "cli"
                self._api_client = GBatchCliClient(
                    self.gcloud, self.project, self.location
                )
                logger.info(
                    "/Sched-%s Resolved transport: %s "
                    "(gcs extra unavailable: %s).",
                    self.name,
                    self._transport,
                    exc,
                )
                return
            rest = client_cls(self.project, self.location)

        from .gbatch_api import GBatchApiError

        # aiohttp is only installed with the optional 'gcs' extra; this point is
        # reached only after a successful _import_gbatch_api() (or with an
        # injected client), so importing it here keeps the CLI path usable
        # without the extra.
        import aiohttp

        try:
            await rest.get_job(_TRANSPORT_PROBE_JOB_ID)  # type: ignore[attr-defined]
        except GBatchApiError as exc:
            await rest.close()
            if self.api == "auto" and exc.status in (401, 403):
                if shutil.which(self.gcloud) is not None:
                    cli = GBatchCliClient(
                        self.gcloud, self.project, self.location
                    )
                    try:
                        await cli.check_auth(timeout=_CLI_AUTH_PROBE_TIMEOUT)
                    except GBatchCliError as cli_exc:
                        raise RuntimeError(
                            f"Cannot resolve the Google Cloud Batch transport: "
                            f"the REST probe failed ({exc}), and the gcloud CLI "
                            f"at {self.gcloud!r} is installed but not usable "
                            f"({cli_exc}). Run 'gcloud auth login', configure "
                            f"ADC, or pass an explicit gcloud= path."
                        ) from exc
                    self._api_client = cli
                    self._transport = "cli"
                    logger.info(
                        "/Sched-%s Resolved transport: %s "
                        "(REST probe returned HTTP %s: %s).",
                        self.name,
                        self._transport,
                        exc.status,
                        exc.message,
                    )
                    return
                raise RuntimeError(
                    f"Google Cloud Batch REST probe failed ({exc}) and "
                    f"gcloud CLI binary {self.gcloud!r} could not be found."
                ) from exc
            raise
        except (aiohttp.ClientError, OSError) as exc:
            await rest.close()
            if self.api != "auto":
                raise
            if shutil.which(self.gcloud) is None:
                raise RuntimeError(
                    f"Cannot resolve the Google Cloud Batch transport: the REST "
                    f"transport could not obtain Application Default Credentials "
                    f"({exc}), and the gcloud CLI binary {self.gcloud!r} could "
                    f"not be found on PATH either. Install the gcloud CLI, "
                    f"configure ADC, or pass an explicit gcloud= path."
                ) from exc
            cli = GBatchCliClient(self.gcloud, self.project, self.location)
            try:
                await cli.check_auth(timeout=_CLI_AUTH_PROBE_TIMEOUT)
            except GBatchCliError as cli_exc:
                raise RuntimeError(
                    f"Cannot resolve the Google Cloud Batch transport: the REST "
                    f"transport could not obtain Application Default Credentials "
                    f"({exc}), and the gcloud CLI at {self.gcloud!r} is installed "
                    f"but not usable ({cli_exc}). Run 'gcloud auth login', "
                    f"configure ADC, or pass an explicit gcloud= path."
                ) from exc
            self._api_client = cli
            self._transport = "cli"
            logger.warning(
                "/Sched-%s Resolved transport: %s (ADC unavailable: %s).",
                self.name,
                self._transport,
                exc,
            )
            return
        except Exception:
            await rest.close()
            raise

        self._api_client = rest
        self._transport = "rest"
        logger.info(
            "/Sched-%s Resolved transport: %s (REST probe succeeded; api=%r).",
            self.name,
            self._transport,
            self.api,
        )

    async def job_config_file(self, job: Job) -> SpecPath:
        base = f"job.wrapped.{self.name}.json"
        conf_file = job.metadir / base

        wrapt_script = await self.wrapped_job_script(job)
        config = deepcopy(self.config)
        runnable = config["taskGroups"][0]["taskSpec"]["runnables"][self.runnable_index]
        if "container" in runnable:
            container = runnable["container"]
            if "entrypoint" not in container or not container["entrypoint"]:
                # supports only /bin/bash, but not /bin/bash -u
                container["entrypoint"] = JOBCMD_WRAPPER_LANG
                container["commands"].append(str(wrapt_script.mounted))
            elif any("{script}" in cmd for cmd in container["commands"]):
                # If the entrypoint is already set, we assume it is a script
                # that will be executed with the job command.
                container["commands"] = [
                    cmd.replace("{lang}", str(JOBCMD_WRAPPER_LANG)).replace(
                        "{script}", str(wrapt_script.mounted)
                    )
                    for cmd in container["commands"]
                ]
            else:
                container["commands"].append(
                    shlex.join(
                        shlex.split(JOBCMD_WRAPPER_LANG) + [str(wrapt_script.mounted)]
                    )
                )
        else:
            # Apply commands for script runnables as well
            stored_commands = runnable["script"].pop("_commands", None)
            if stored_commands:
                if any("{script}" in str(cmd) for cmd in stored_commands):
                    # Use commands with script placeholder replacement
                    command_parts = [
                        shlex.quote(cmd)
                        .replace("{lang}", str(JOBCMD_WRAPPER_LANG))
                        .replace("{script}", str(wrapt_script.mounted))
                        for cmd in stored_commands
                    ]
                else:
                    # Append script to commands
                    command_parts = [
                        *(shlex.quote(str(cmd)) for cmd in stored_commands),
                        shlex.quote(
                            shlex.join(
                                (
                                    *shlex.split(JOBCMD_WRAPPER_LANG),
                                    str(wrapt_script.mounted),
                                )
                            )
                        ),
                    ]
            else:
                command_parts = [
                    *shlex.split(JOBCMD_WRAPPER_LANG),
                    str(wrapt_script.mounted),
                ]

            runnable["script"]["text"] = " ".join(command_parts)

        async with conf_file.a_open("w") as f:
            jsons = json.dumps(config, indent=2)
            await f.write(jsons)

        return SpecPath(conf_file, mounted=await conf_file.get_fspath())

    async def cleanup(self) -> None:
        """Release the Batch transport's resources; the client stays reusable."""
        if self._api_client is not None:
            await self._api_client.close()

    async def _delete_job(self, job: Job) -> None:
        """Try to delete the job from google cloud's registry

        As google doesn't allow jobs to have the same id.

        Args:
            job: The job to delete
        """
        logger.debug(
            "/Sched-%s Try deleting job %r on GCP.",
            self.name,
            job,
        )
        status = await self._get_job_status(job)
        while status.endswith("_IN_PROGRESS"):  # pragma: no cover
            await asyncio.sleep(SLEEP_INTERVAL_GBATCH_STATUS_CHECK)
            status = await self._get_job_status(job)

        jid = await job.get_jid()
        if jid:
            client = await self._client()
            await client.delete_job(str(jid))

        status = await self._get_job_status(job)
        while status == "DELETION_IN_PROGRESS":  # pragma: no cover
            await asyncio.sleep(SLEEP_INTERVAL_GBATCH_STATUS_CHECK)
            status = await self._get_job_status(job)

        if status != "UNKNOWN":
            logger.warning(
                "/Sched-%s Failed to delete job %r on GCP, submision may fail.",
                self.name,
                job,
            )

    async def submit_job(self, job: Job) -> str:
        sha = sha256(str(self.workdir).encode()).hexdigest()[:8]
        jid = f"{self.jobname_prefix}-{sha}-{job.index}".lower()
        await job.set_jid(jid)
        await self._delete_job(job)

        conf_file = await self.job_config_file(job)
        job_dict = json.loads(await conf_file.mounted.a_read_text())
        client = await self._client()
        return await client.submit_job(jid, job_dict)

    async def kill_job(self, job: Job):
        jid = await job.get_jid()
        if not jid:
            return
        client = await self._client()
        state = await client.get_job_state(str(jid))
        if state in ("SUCCEEDED", "FAILED", "CANCELLED"):
            logger.debug(
                "/Sched-%s Job %r already in state %s; not cancelling.",
                self.name,
                job,
                state,
            )
            return
        client = await self._client()
        await client.cancel_job(str(jid))

    async def _client(self) -> GBatchTransport:
        """The resolved Batch transport client, resolving it if needed.

        ``post_init`` resolves the transport once, but a subclass may override
        ``post_init`` without calling ``super()``. Resolving lazily here keeps
        every client call site safe in that case.
        """
        if self._api_client is None:
            await self._resolve_transport()
        if self._api_client is None:  # pragma: no cover - defensive
            raise GBatchTransportError(
                "No Batch transport available: transport resolution failed."
            )
        return self._api_client

    def _record_status_failure(self, exc: GBatchTransportError) -> None:
        self._consecutive_status_failures += 1
        if self._consecutive_status_failures >= MAX_CONSECUTIVE_STATUS_FAILURES:
            raise GBatchTransportError(
                f"Google Cloud Batch status transport failed "
                f"{self._consecutive_status_failures} consecutive times "
                f"(limit: {MAX_CONSECUTIVE_STATUS_FAILURES}); giving up. "
                f"Last error: {exc}"
            ) from exc

    async def _get_job_status(self, job: Job) -> str:
        """Query the Batch backend for a single job's state string.

        Returns a Cloud Batch state string, or ``"UNKNOWN"`` when the jid file
        is not yet written or the job does not exist. Propagates
        :class:`GBatchTransportError` when the backend could not be queried —
        transport failures must never be converted into statuses.

        Consecutive transport failures are counted against
        :data:`MAX_CONSECUTIVE_STATUS_FAILURES`; once the limit is reached, a
        :class:`GBatchTransportError` naming the failure count and last error
        is raised. Any successful query resets the counter to ``0``.

        Args:
            job: The job whose backend state should be queried.

        Returns:
            Cloud Batch state string, or ``"UNKNOWN"`` when the jid is not yet
            written or the job does not exist.

        Raises:
            GBatchTransportError: The backend could not be queried.
        """
        if not await job.jid_file.a_is_file():
            return "UNKNOWN"

        # Do not rely on _jid, as it can be a obolete job.
        jid = (await job.jid_file.a_read_text()).strip()
        try:
            client = await self._client()
            state = await client.get_job_state(jid)
        except GBatchTransportError as exc:
            self._record_status_failure(exc)
            raise
        self._consecutive_status_failures = 0
        return state

    async def prefetch_statuses(
        self,
        jobs: list[Job],
        polling_counter: int = 0,
    ) -> dict[int, int] | None:
        """Read status files concurrently for active jobs without mutating them."""
        active = [
            job
            for job in jobs
            if job._status
            in (JobStatus.SUBMITTED, JobStatus.RUNNING, JobStatus.KILLING)
        ]
        if not active:
            return {}

        sem = asyncio.Semaphore(self.status_prefetch_concurrency)

        async def _read_one(job: Job) -> tuple[int, int | None]:
            async with sem:
                return job.index, await job._read_status_file()

        pairs = await asyncio.gather(*(_read_one(job) for job in active))
        return {idx: st for idx, st in pairs if st is not None}

    async def prefetch_job_states(
        self,
        jobs: list[Job],
        polling_counter: int = 0,
        prefetched_statuses: dict[int, int] | None = None,
    ) -> dict[int, str] | None:
        """Query each active job's backend state with a per-job ``jobs.get``.

        A project-wide ``jobs.list`` is never used while polling: Cloud Batch
        applies the filter after paginating through the whole 60-day project
        history, which can take hours on a large project. A ``jobs.get`` is an
        indexed lookup whose cost scales with the number of active jobs in this
        run, not with project history.

        Jobs whose on-disk status has already moved are skipped when
        ``prefetched_statuses`` is given: ``_check_job_done()`` applies that
        transition without a backend query. ``KILLING`` jobs are never queried.

        The result distinguishes "no data" (``None``, returned when every
        queried job failed below the consecutive-failure limit) from "nothing
        to query" (``{}``). Individually failed jobs are omitted from the
        returned mapping, so the caller's per-job fallback retries them.

        A transport failure is not silently absorbed: it is logged and recorded
        toward :data:`MAX_CONSECUTIVE_STATUS_FAILURES`. Once the limit is
        reached, a :class:`GBatchTransportError` is raised instead of returning
        ``None``. If at least one query succeeds the counter is reset; a ``{}``
        result never resets it.

        Args:
            jobs: All tracked jobs in the run.
            polling_counter: Current polling sweep counter.
            prefetched_statuses: Optional on-disk statuses from
                :meth:`prefetch_statuses`. When a job's on-disk status differs
                from its in-memory status, it is skipped because the sweep will
                apply the transition without a backend call.

        Returns:
            ``{job.index: state}`` for queried jobs that answered, ``{}`` when
            no job needs a query, or ``None`` when every queried job failed
            below the consecutive-failure limit.

        Raises:
            GBatchTransportError: Consecutive status-transport failures reached
                :data:`MAX_CONSECUTIVE_STATUS_FAILURES`.
        """
        to_query: list[Job] = []
        for job in jobs:
            if prefetched_statuses is not None:
                disk_status = prefetched_statuses.get(job.index)
                if disk_status is not None and disk_status != job._status:
                    # _check_job_done() will transition from the prefetched
                    # status without consulting the backend.
                    continue
            if job._status == JobStatus.SUBMITTED:
                if polling_counter % self.submitted_recheck_interval == 0:
                    to_query.append(job)
            elif job._status == JobStatus.RUNNING:
                if (polling_counter + 1) % self.recheck_interval == 0:
                    to_query.append(job)

        if not to_query:
            return {}

        try:
            client = await self._client()
        except GBatchTransportError as exc:
            self._record_status_failure(exc)
            logger.warning(
                "/Sched-%s Failed to resolve the status transport (%s); "
                "falling back to per-job status checks.",
                self.name,
                exc,
            )
            return None

        sem = asyncio.Semaphore(self.status_prefetch_concurrency)
        failures: list[GBatchTransportError] = []
        succeeded = 0

        async def _query_one(job: Job) -> tuple[int, str | None]:
            nonlocal succeeded
            async with sem:
                if not await job.jid_file.a_is_file():
                    return job.index, "UNKNOWN"
                # Do not rely on _jid, as it can be an obsolete job.
                jid = (await job.jid_file.a_read_text()).strip()
                try:
                    state = await client.get_job_state(jid)
                except GBatchTransportError as exc:
                    failures.append(exc)
                    return job.index, None
                succeeded += 1
                return job.index, state

        pairs = await asyncio.gather(*(_query_one(job) for job in to_query))
        result = {idx: state for idx, state in pairs if state is not None}

        if failures:
            if not succeeded:
                self._record_status_failure(failures[-1])
                logger.warning(
                    "/Sched-%s Failed to query Cloud Batch status via %s "
                    "(%s); falling back to per-job status checks.",
                    self.name,
                    self._transport or "batch",
                    failures[-1],
                )
                return None
            self._consecutive_status_failures = 0
        elif result:
            self._consecutive_status_failures = 0

        return result

    async def job_fails_before_running(self, job: Job) -> bool:
        status = self._prefetched_job_states.get(job.index)
        if status is None:
            status = await self._get_job_status(job)
        return status in ("FAILED", "DELETION_IN_PROGRESS", "CANCELLED")

    async def job_is_running(self, job: Job) -> bool:
        status = self._prefetched_job_states.get(job.index)
        if status is None:
            status = await self._get_job_status(job)
        return status in ("RUNNING", "QUEUED", "SCHEDULED")

    def jobcmd_init(self, job) -> str:
        init_cmd = super().jobcmd_init(job)
        path_envs_exports = [
            f"export {key}={shlex.quote(value)}"
            for key, value in self._path_envs.items()
        ]
        if path_envs_exports:
            path_envs_exports.insert(0, "# Mounted paths")
            init_cmd = "\n".join(path_envs_exports) + "\n" + init_cmd

        return init_cmd
