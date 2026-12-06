"""Async Google Cloud Batch transport backed by the ``gcloud`` CLI."""

from __future__ import annotations

import asyncio
import json
import os
import re
import tempfile
from typing import Any

from ..utils import close_subprocess
from .gbatch_transport import GBatchTransport, GBatchTransportError

_STATE_RE = re.compile(r"state: (.+)")


class GBatchCliError(GBatchTransportError):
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


class GBatchCliClient(GBatchTransport):
    """Async client for Google Cloud Batch using the ``gcloud`` CLI.

    The client does not assume the CLI is usable just because the binary
    exists: ``check_auth()`` performs one ``gcloud auth print-access-token``
    invocation so a missing or expired account is reported before any job is
    submitted. Token acquisition is used instead of ``gcloud config`` inspection
    because it is the same mechanism every subsequent API call depends on.

    Args:
        gcloud: Path or command name of the ``gcloud`` binary.
        project: GCP project ID.
        location: GCP region/location (e.g. ``us-central1``).
    """

    def __init__(self, gcloud: str, project: str, location: str) -> None:
        self.gcloud = gcloud
        self.project = project
        self.location = location

    async def check_auth(self, timeout: float = 30.0) -> None:
        """Verify that ``gcloud`` can mint an access token.

        ``shutil.which`` proves only that a binary exists. A ``gcloud`` with no
        active account (never logged in, expired, or revoked) still exists and
        still fails every Batch call — and ``get_job_state`` maps that failure
        to ``"UNKNOWN"``, which leaves a pipeline polling forever. This runs
        ``gcloud auth print-access-token`` once so the problem surfaces at
        transport resolution instead.

        Args:
            timeout: Seconds to wait before treating the CLI as unusable.

        Raises:
            GBatchCliError: ``gcloud`` could not be executed, exited non-zero
                (stderr carries gcloud's own diagnostic, e.g. "You do not
                currently have an active account selected"), produced no
                token, or timed out.
        """
        returncode, stdout, stderr = await self._run(
            ["auth", "print-access-token"], check=False, timeout=timeout
        )
        if returncode != 0:
            raise GBatchCliError(returncode, stderr if stderr.strip() else stdout)
        if not stdout.strip():
            raise GBatchCliError(returncode, "gcloud produced an empty access token")

    async def _run(
        self,
        args: list[str],
        *,
        check: bool = False,
        timeout: float | None = None,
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
            raise GBatchCliError(
                None, f"Failed to execute {self.gcloud!r}: {exc}"
            ) from exc

        try:
            if timeout is None:
                stdout_bytes, stderr_bytes = await proc.communicate()
            else:
                stdout_bytes, stderr_bytes = await asyncio.wait_for(
                    proc.communicate(), timeout
                )
            returncode = proc.returncode if proc.returncode is not None else -1
        except asyncio.TimeoutError as exc:
            proc.kill()
            await proc.wait()
            raise GBatchCliError(
                None,
                f"gcloud {' '.join(args[:2])} timed out after {timeout}s",
            ) from exc
        finally:
            close_subprocess(proc)

        stdout = stdout_bytes.decode(errors="replace")
        stderr = stderr_bytes.decode(errors="replace")
        if check and returncode != 0:
            raise GBatchCliError(returncode, stderr if stderr.strip() else stdout)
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
            await self._run(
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
                check=True,
            )
        finally:
            try:
                os.unlink(tmp_path)
            except FileNotFoundError:
                pass
        return jid

    async def get_job_state(self, jid: str) -> str:
        """Describe a job via ``gcloud`` and return its Cloud Batch state.

        Returns ``"UNKNOWN"`` only when the job genuinely does not exist —
        ``gcloud`` exits non-zero with stderr containing ``NOT_FOUND``,
        matching :meth:`GBatchApiClient.get_job_state`'s HTTP 404 handling —
        or when ``gcloud`` succeeds (exit 0) but the state line cannot be
        parsed (a real answer about an existing job).

        Every other non-zero exit raises :class:`GBatchCliError` so that an
        expired account, network failure, or permission error is reported as a
        failure rather than disguised as a status. A status-shaped failure is
        indistinguishable from a real state in the polling loop and leaves the
        pipeline polling forever.

        Args:
            jid: Job ID.

        Returns:
            Cloud Batch state string, or ``"UNKNOWN"`` when the job does not
            exist or its state cannot be parsed from a successful response.

        Raises:
            GBatchCliError: ``gcloud`` could not be executed, timed out, or
                exited non-zero for any reason other than ``NOT_FOUND``.
        """
        returncode, stdout, stderr = await self._run(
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
            if "not_found" in stderr.lower():
                return "UNKNOWN"
            raise GBatchCliError(returncode, stderr if stderr.strip() else stdout)
        match = _STATE_RE.search(stdout)
        return match.group(1).strip() if match else "UNKNOWN"

    async def list_job_states(self) -> dict[str, str]:
        """List xqute-managed jobs via ``gcloud`` and return ``{jid: state}``.

        An empty mapping means ``gcloud`` listed successfully and there are no
        matching jobs; callers must not confuse an empty mapping with a
        failure.

        Returns:
            Mapping from job ID to Cloud Batch state string.

        Raises:
            GBatchCliError: ``gcloud`` failed (non-zero exit, execution error,
                or timeout) or returned unparseable / non-list output.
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
            raise GBatchCliError(
                None, f"Failed to parse gcloud list output: {exc}"
            ) from exc

        if not isinstance(items, list):
            raise GBatchCliError(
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
        """Cancel a running or queued job via ``gcloud batch jobs cancel``.

        Args:
            jid: Job ID.
        """
        await self._run(
            [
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
            check=True,
        )

    async def delete_job(self, jid: str) -> None:
        """Delete a job via ``gcloud batch jobs delete``.

        Deleting a job that does not exist is treated as success, matching
        :meth:`GBatchApiClient.delete_job`'s ``allow_404`` semantics.

        Args:
            jid: Job ID.
        """
        returncode, stdout, stderr = await self._run(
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
        if returncode == 0:
            return
        text = f"{stderr}\n{stdout}".lower()
        if "not_found" in text or "not found" in text or "does not exist" in text:
            return
        raise GBatchCliError(returncode, stderr if stderr.strip() else stdout)

    async def close(self) -> None:
        """No-op; the CLI client holds no persistent resources."""
