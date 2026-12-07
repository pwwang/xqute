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

# Lowercased signals that gcloud reports a job as absent. The real `describe`
# message is "Resource 'projects/.../jobs/x' was not found." (spaces); older
# or other versions emit "NOT_FOUND"/"not_found", and `delete` may say
# "does not exist". The "could not fetch resource" wrapper line in the real
# output always accompanies "was not found", which this list already covers.
_ABSENT_JOB_MARKERS = (
    "was not found",
    "not_found",
    "not found",
    "does not exist",
)
# Failures that must still raise, never be read as an absent job. A missing
# binary in particular ("gcloud could not be found") is not an absent job.
_ACCESS_FAILURE_MARKERS = (
    "permission denied",
    "permission_denied",
    "invalid_grant",
    "token expired",
    "you do not currently have an active account",
    "http 401",
    "http 403",
    "status 401",
    "status 403",
    "gcloud could not be found",
)


def _is_not_found(stderr: str) -> bool:
    """Whether gcloud's error output reports the job does not exist.

    Args:
        stderr: gcloud stderr (or concatenated stderr/stdout) to inspect.

    Returns:
        True if the text contains a real not-found form and no access-failure
        signal; False otherwise.
    """
    text = stderr.lower()
    if any(marker in text for marker in _ACCESS_FAILURE_MARKERS):
        return False
    return any(marker in text for marker in _ABSENT_JOB_MARKERS)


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

    DEFAULT_CLI_TIMEOUT: float = 60.0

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
        timeout: float | None = DEFAULT_CLI_TIMEOUT,
    ) -> tuple[int, str, str]:
        """Run a ``gcloud`` subcommand and return ``(returncode, stdout, stderr)``.

        ``timeout`` defaults to :attr:`DEFAULT_CLI_TIMEOUT` so a stalled CLI
        cannot pin the polling loop forever. Pass ``None`` explicitly to opt
        out of the timeout.
        """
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
                timeout=120.0,
            )
        finally:
            try:
                os.unlink(tmp_path)
            except FileNotFoundError:
                pass
        return jid

    async def get_job_state(self, jid: str) -> str:
        """Describe a job via ``gcloud`` and return its Cloud Batch state.

        On success (exit 0) the parsed Cloud Batch state string is returned.
        ``"UNKNOWN"`` is returned when ``gcloud`` succeeds but the state line
        cannot be parsed; that is a real answer about an existing job.

        ``"UNKNOWN"`` is also returned when the job does not exist. Absence is
        detected by a non-zero exit whose stderr matches any of gcloud's real
        not-found forms, case-insensitively: ``was not found``, ``NOT_FOUND``/
        ``not_found``, ``not found`` and ``does not exist``. The wording
        differs between gcloud versions and between ``describe`` and
        ``delete``. In particular, the real ``describe`` message is
        ``Resource 'projects/.../jobs/x' was not found.`` — ``was not found``
        with spaces — so a substring check for ``not_found`` alone is a bug
        and must not be reintroduced. Matching is deliberately narrow: a
        missing binary (``gcloud could not be found``) and credential or
        permission failures (``Permission denied``, ``PERMISSION_DENIED``,
        ``invalid_grant``, an expired token, no active account, HTTP 401/403)
        must never be mistaken for an absent job.

        This is on the pre-submit path: :meth:`GbatchScheduler._delete_job`
        queries the job before submitting to clear any stale job with the same
        ID. For a first-ever submit the job does not exist, so this method must
        return ``"UNKNOWN"`` rather than raise in that case.

        Every other non-zero exit raises :class:`GBatchCliError`: an expired
        account, a network failure, or a permission error is reported as a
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
                exited non-zero for any reason other than the job being absent.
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
            if _is_not_found(stderr):
                return "UNKNOWN"
            raise GBatchCliError(returncode, stderr if stderr.strip() else stdout)
        match = _STATE_RE.search(stdout)
        return match.group(1).strip() if match else "UNKNOWN"

    async def list_job_states(self) -> dict[str, str]:
        """List xqute-managed jobs via ``gcloud`` and return ``{jid: state}``.

        Retained for API compatibility, but must not be used in a polling loop:
        ``gcloud batch jobs list`` downloads the whole 60-day project history
        and filters client-side, so it can run for hours on a large project.
        Poll with per-job :meth:`get_job_state` instead.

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
        :meth:`GBatchApiClient.delete_job`'s ``allow_404`` semantics. Absence
        is recognised with the same :func:`_is_not_found` signals as
        :meth:`get_job_state`, so the two paths cannot disagree.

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
        if _is_not_found(f"{stderr}\n{stdout}"):
            return
        raise GBatchCliError(returncode, stderr if stderr.strip() else stdout)

    async def close(self) -> None:
        """No-op; the CLI client holds no persistent resources."""
