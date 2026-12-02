"""Async Google Cloud Batch transport backed by the ``gcloud`` CLI."""

from __future__ import annotations

import asyncio
import json
import os
import re
import tempfile
from typing import Any

from ..utils import close_subprocess
from .batch_transport import BatchTransport, BatchTransportError

_STATE_RE = re.compile(r"state: (.+)")


class BatchCliError(BatchTransportError):
    """Error returned by a ``gcloud`` CLI invocation.

    Args:
        returncode: Process exit code, or ``None`` if execution/parsing failed.
        stderr: Error output or failure message.
    """

    def __init__(self, returncode: int | None, stderr: str) -> None:
        self.returncode = returncode
        self.stderr = stderr
        detail = stderr.strip() or "no error output"
        if returncode is None:
            msg = f"gcloud CLI error: {detail}"
        else:
            msg = f"gcloud CLI exited with code {returncode}: {detail}"
        super().__init__(msg)


class BatchCliClient(BatchTransport):
    """Async client for Google Cloud Batch using the ``gcloud`` CLI.

    Args:
        gcloud: Path or command name of the ``gcloud`` binary.
        project: GCP project ID.
        location: GCP region/location (e.g. ``us-central1``).
    """

    def __init__(self, gcloud: str, project: str, location: str) -> None:
        self.gcloud = gcloud
        self.project = project
        self.location = location

    async def _run(
        self,
        args: list[str],
        *,
        check: bool = False,
    ) -> tuple[int, str, str]:
        """Run a ``gcloud`` subcommand and return ``(returncode, stdout, stderr)``."""
        try:
            proc = await asyncio.create_subprocess_exec(
                self.gcloud,
                *args,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
        except OSError as exc:
            raise BatchCliError(
                None, f"Failed to execute {self.gcloud!r}: {exc}"
            ) from exc

        try:
            stdout_bytes, stderr_bytes = await proc.communicate()
            returncode = proc.returncode if proc.returncode is not None else -1
        finally:
            close_subprocess(proc)

        stdout = stdout_bytes.decode(errors="replace")
        stderr = stderr_bytes.decode(errors="replace")
        if check and returncode != 0:
            raise BatchCliError(returncode, stderr if stderr.strip() else stdout)
        return returncode, stdout, stderr

    async def submit_job(self, jid: str, job_dict: dict[str, Any]) -> str:
        """Submit a job via ``gcloud batch jobs submit`` and return its job ID.

        Args:
            jid: Job ID to assign.
            job_dict: Cloud Batch Job JSON payload.

        Returns:
            The submitted job ID.
        """
        fd, tmp_path = tempfile.mkstemp(prefix="xqute-gbatch-", suffix=".json")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                json.dump(job_dict, fh, indent=2)
            returncode, stdout, stderr = await self._run(
                [
                    "batch",
                    "jobs",
                    "submit",
                    jid,
                    "--config",
                    tmp_path,
                    "--project",
                    self.project,
                    "--location",
                    self.location,
                ],
                check=False,
            )
            if returncode != 0:  # pragma: no cover
                output = stderr if stderr.strip() else stdout
                raise RuntimeError(
                    "Can't submit job to Google Cloud Batch: \n"
                    f"{output}\n"
                    f"Job ID: {jid}"
                )
        finally:
            try:
                os.unlink(tmp_path)
            except FileNotFoundError:
                pass
        return jid

    async def get_job_state(self, jid: str) -> str:
        """Describe a job via ``gcloud`` and return its state, or ``"UNKNOWN"``.

        Args:
            jid: Job ID.

        Returns:
            Cloud Batch state string, or ``"UNKNOWN"`` when absent or unparseable.
        """
        returncode, stdout, _ = await self._run(
            [
                "batch",
                "jobs",
                "describe",
                jid,
                "--project",
                self.project,
                "--location",
                self.location,
            ],
            check=False,
        )
        if returncode != 0:
            return "UNKNOWN"
        match = _STATE_RE.search(stdout)
        return match.group(1).strip() if match else "UNKNOWN"

    async def list_job_states(self) -> dict[str, str]:
        """List xqute-managed jobs via ``gcloud`` and return ``{jid: state}``.

        Returns:
            Mapping from job ID to Cloud Batch state string.
        """
        _, stdout, _ = await self._run(
            [
                "batch",
                "jobs",
                "list",
                "--project",
                self.project,
                "--location",
                self.location,
                "--filter",
                "labels.xqute=true",
                "--format=json",
            ],
            check=True,
        )
        try:
            items = json.loads(stdout)
        except Exception as exc:
            raise BatchCliError(
                None, f"Failed to parse gcloud list output: {exc}"
            ) from exc

        if not isinstance(items, list):
            raise BatchCliError(
                None,
                f"Expected JSON list from gcloud list, got {type(items).__name__}",
            )

        by_jid: dict[str, str] = {}
        for item in items:
            if not isinstance(item, dict):
                continue
            name = item.get("name")
            status = item.get("status")
            state = status.get("state") if isinstance(status, dict) else None
            if (
                isinstance(name, str)
                and "/jobs/" in name
                and isinstance(state, str)
            ):
                jid = name.rsplit("/jobs/", 1)[-1]
                if jid:
                    by_jid[jid] = state
        return by_jid

    async def cancel_job(self, jid: str) -> None:
        """Cancel a running or queued job via ``gcloud alpha batch jobs cancel``.

        Args:
            jid: Job ID.
        """
        # Exit code is intentionally ignored here to preserve existing behaviour;
        # the next commit starts checking it and raising BatchCliError.
        await self._run(
            [
                "alpha",
                "batch",
                "jobs",
                "cancel",
                jid,
                "--project",
                self.project,
                "--location",
                self.location,
                "--quiet",
            ],
            check=False,
        )

    async def delete_job(self, jid: str) -> None:
        """Delete a job via ``gcloud batch jobs delete``.

        Args:
            jid: Job ID.
        """
        # Exit code is intentionally ignored here to preserve existing behaviour;
        # the next commit starts checking it and raising BatchCliError.
        await self._run(
            [
                "batch",
                "jobs",
                "delete",
                jid,
                "--project",
                self.project,
                "--location",
                self.location,
            ],
            check=False,
        )

    async def close(self) -> None:
        """No-op; the CLI client holds no persistent resources."""
