"""Transport protocol and base error for Google Cloud Batch."""

from __future__ import annotations

from typing import Any, Protocol


class GBatchTransportError(Exception):
    """Raised by any Google Cloud Batch transport."""


class GBatchTransport(Protocol):
    """Unified async transport interface for Google Cloud Batch."""

    async def submit_job(self, jid: str, job_dict: dict[str, Any]) -> str:
        """Submit a job definition and return its job ID."""
        ...  # pragma: no cover

    async def get_job_state(self, jid: str) -> str:
        """Return a job's state string, or ``"UNKNOWN"`` when absent."""
        ...  # pragma: no cover

    async def list_job_states(self) -> dict[str, str]:
        """List xqute-managed jobs as a ``{jid: state}`` mapping.

        Retained for API compatibility, but must not be used in a polling loop:
        Cloud Batch ``jobs.list`` scans the whole 60-day project history. Poll
        with :meth:`get_job_state` instead.
        """
        ...  # pragma: no cover

    async def cancel_job(self, jid: str) -> None:
        """Cancel a running or queued job."""
        ...  # pragma: no cover

    async def delete_job(self, jid: str) -> None:
        """Delete a job from Google Cloud Batch."""
        ...  # pragma: no cover

    async def close(self) -> None:
        """Release any resources owned by this transport."""
        ...  # pragma: no cover
