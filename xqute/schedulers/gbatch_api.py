"""Async Google Cloud Batch v1 REST API client."""

from __future__ import annotations

import asyncio
import json
from typing import Any
from urllib.parse import quote

from .gbatch_transport import GBatchTransportError

try:
    import aiohttp
    from gcloud.aio.auth import Token

    HAS_DEPS = True
except ImportError:  # pragma: no cover - exercised with a blocked-import test
    aiohttp = None  # type: ignore[assignment]
    Token = None  # type: ignore[assignment]
    HAS_DEPS = False

CLOUD_PLATFORM_SCOPE = "https://www.googleapis.com/auth/cloud-platform"
DEFAULT_ENDPOINT = "https://batch.googleapis.com"
DEFAULT_GET_FIELDS = "name,status/state"
LIST_FIELDS = "jobs(name,status/state),nextPageToken"
DEFAULT_LIST_FILTER = 'labels.xqute="true"'


class GBatchApiError(GBatchTransportError):
    """Error returned by the Google Cloud Batch REST API.

    Args:
        status: HTTP status code.
        message: Parsed error message from the response.
    """

    def __init__(self, status: int, message: str) -> None:
        self.status = status
        self.message = message
        super().__init__(f"Google Cloud Batch API error ({status}): {message}")


def _parse_error_message(body: str, reason: str) -> str:
    """Extract a readable error message from a Google API error response."""
    if body:
        try:
            data = json.loads(body)
        except Exception:
            data = None

        if isinstance(data, dict):
            err = data.get("error")
            if isinstance(err, dict):
                msg = err.get("message") or err.get("status")
                if isinstance(msg, str) and msg:
                    return msg
            elif isinstance(err, str) and err:
                return err

            msg = data.get("message")
            if isinstance(msg, str) and msg:
                return msg

        stripped = body.strip()
        if stripped:
            return stripped

    return reason or "Unknown error"


def _is_retryable_status(status: int) -> bool:
    """Return True if an HTTP status code should be retried."""
    return status == 429 or 500 <= status < 600


class GBatchApiClient:
    """Async client for the Google Cloud Batch v1 REST API.

    Uses a single pooled :class:`aiohttp.ClientSession` and authenticates via
    :class:`gcloud.aio.auth.Token` (Application Default Credentials).

    Args:
        project: GCP project ID.
        location: GCP region/location (e.g. ``us-central1``).
        endpoint: Base API endpoint URL.
        session: Optional existing :class:`aiohttp.ClientSession` to reuse.
        token: Optional token provider with an async ``get()`` method.
    """

    _MAX_RETRIES = 3
    _RETRY_BASE_DELAY = 0.2
    # Bound every request this client owns so a stalled connection fails fast
    # and engages the retry / consecutive-failure machinery instead of pinning
    # the polling loop for aiohttp's 300 s default.
    DEFAULT_HTTP_TIMEOUT: float = 60.0

    def __init__(
        self,
        project: str,
        location: str,
        *,
        endpoint: str = DEFAULT_ENDPOINT,
        session: aiohttp.ClientSession | None = None,
        token: Any | None = None,
    ) -> None:
        if not HAS_DEPS:
            raise ImportError(
                "GBatchApiClient requires the 'gcs' extra "
                "(install with `pip install 'xqute[gcs]'`)."
            )
        self.project = project
        self.location = location
        self.endpoint = endpoint.rstrip("/")
        self._session: aiohttp.ClientSession | None = session
        self._owns_session: bool = session is None
        self._token: Any | None = token
        self._owns_token: bool = token is None
        self._jobs_url = (
            f"{self.endpoint}/v1/projects/{quote(project, safe='')}"
            f"/locations/{quote(location, safe='')}/jobs"
        )

    def _get_session(self) -> aiohttp.ClientSession:
        """Return the pooled ClientSession, creating it lazily if needed."""
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(
                timeout=aiohttp.ClientTimeout(total=self.DEFAULT_HTTP_TIMEOUT)
            )
            self._owns_session = True
        return self._session

    async def _get_auth_headers(self) -> dict[str, str]:
        """Acquire a Bearer token header via ADC."""
        if self._token is None:
            self._token = Token(
                session=self._get_session(),
                scopes=[CLOUD_PLATFORM_SCOPE],
            )
            self._owns_token = True
        access_token = await self._token.get()
        if not access_token:
            raise GBatchApiError(401, "Failed to obtain ADC access token")
        return {"Authorization": f"Bearer {access_token}"}

    async def _request(
        self,
        method: str,
        url: str,
        *,
        params: dict[str, str] | None = None,
        json_body: dict[str, Any] | None = None,
        allow_404: bool = False,
    ) -> dict[str, Any] | None:
        """Perform an HTTP request with retry on 429 and 5xx responses."""
        session = self._get_session()

        for attempt in range(self._MAX_RETRIES + 1):
            headers = await self._get_auth_headers()
            kwargs: dict[str, Any] = {"headers": headers}
            if params:
                kwargs["params"] = params
            if json_body is not None:
                kwargs["json"] = json_body

            async with session.request(method, url, **kwargs) as resp:
                status = resp.status
                if allow_404 and status == 404:
                    return None

                text = await resp.text()
                if 200 <= status < 300:
                    if not text.strip():
                        return {}
                    data = json.loads(text)
                    return data if isinstance(data, dict) else {}

                message = _parse_error_message(text, resp.reason or "")
                if _is_retryable_status(status) and attempt < self._MAX_RETRIES:
                    await asyncio.sleep(self._RETRY_BASE_DELAY * (2**attempt))
                    continue

                raise GBatchApiError(status, message)

        raise GBatchApiError(500, "Exhausted retries")  # pragma: no cover

    async def submit_job(self, jid: str, job_dict: dict[str, Any]) -> str:
        """Submit a job and return its job ID.

        Args:
            jid: Job ID to assign.
            job_dict: Cloud Batch Job JSON payload.

        Returns:
            The submitted job ID.
        """
        data = await self._request(
            "POST",
            self._jobs_url,
            params={"jobId": jid},
            json_body=job_dict,
        )
        if isinstance(data, dict):
            name = data.get("name")
            if isinstance(name, str) and "/jobs/" in name:
                parsed = name.rsplit("/jobs/", 1)[-1]
                if parsed:
                    return parsed
        return jid

    async def get_job(
        self,
        jid: str,
        fields: str = DEFAULT_GET_FIELDS,
    ) -> dict[str, Any] | None:
        """Fetch a job resource, returning ``None`` on HTTP 404.

        Args:
            jid: Job ID.
            fields: Partial response field mask.

        Returns:
            Parsed job JSON dict, or ``None`` if the job does not exist.
        """
        url = f"{self._jobs_url}/{quote(jid, safe='')}"
        params = {"fields": fields} if fields else None
        return await self._request("GET", url, params=params, allow_404=True)

    async def get_job_state(self, jid: str) -> str:
        """Fetch a job and return its Cloud Batch state, or ``"UNKNOWN"``.

        Args:
            jid: Job ID.

        Returns:
            Cloud Batch state string, or ``"UNKNOWN"`` when absent or malformed.
        """
        data = await self.get_job(jid)
        if not isinstance(data, dict):
            return "UNKNOWN"
        status = data.get("status")
        state = status.get("state") if isinstance(status, dict) else None
        return state if isinstance(state, str) and state else "UNKNOWN"

    async def list_jobs(
        self,
        filter: str | None = None,
        page_size: int = 100,
        max_pages: int = 20,
    ) -> dict[str, str]:
        """List jobs across pages and return a merged ``{jid: state}`` map.

        Args:
            filter: Cloud Batch API list filter expression (e.g.
                ``'labels.xqute="true"'``).
            page_size: Maximum jobs per page.
            max_pages: Maximum number of pages to fetch.

        Returns:
            Mapping from job ID to Cloud Batch state string.
        """
        result: dict[str, str] = {}
        page_token: str | None = None

        for _ in range(max_pages):
            params: dict[str, str] = {
                "fields": LIST_FIELDS,
                "pageSize": str(page_size),
            }
            if filter:
                params["filter"] = filter
            if page_token:
                params["pageToken"] = page_token

            data = await self._request("GET", self._jobs_url, params=params)
            if not isinstance(data, dict):
                break

            items = data.get("jobs")
            if isinstance(items, list):
                for item in items:
                    if not isinstance(item, dict):
                        continue
                    name = item.get("name")
                    status = item.get("status")
                    state = (
                        status.get("state") if isinstance(status, dict) else None
                    )
                    if (
                        isinstance(name, str)
                        and "/jobs/" in name
                        and isinstance(state, str)
                    ):
                        jid = name.rsplit("/jobs/", 1)[-1]
                        if jid:
                            result[jid] = state

            next_token = data.get("nextPageToken")
            if not isinstance(next_token, str) or not next_token:
                break
            page_token = next_token

        return result

    async def list_job_states(self) -> dict[str, str]:
        """List xqute-managed jobs and return a ``{jid: state}`` map.

        Retained for API compatibility, but must not be used in a polling loop:
        Cloud Batch ``jobs.list`` scans the whole 60-day project history, so it
        is unsuitable for a recurring liveness check. Poll with per-job
        :meth:`get_job_state` instead.

        Returns:
            Mapping from job ID to Cloud Batch state string.
        """
        return await self.list_jobs(filter=DEFAULT_LIST_FILTER)

    async def cancel_job(self, jid: str) -> None:
        """Cancel a running or queued job.

        Args:
            jid: Job ID.
        """
        url = f"{self._jobs_url}/{quote(jid, safe='')}:cancel"
        await self._request("POST", url, json_body={})

    async def delete_job(self, jid: str) -> None:
        """Delete a job, treating HTTP 404 as success.

        Args:
            jid: Job ID.
        """
        url = f"{self._jobs_url}/{quote(jid, safe='')}"
        await self._request("DELETE", url, allow_404=True)

    async def close(self) -> None:
        """Close the owned token and pooled HTTP session."""
        if self._owns_token and self._token is not None:
            close_fn = getattr(self._token, "close", None)
            if close_fn is not None:
                await close_fn()
            self._token = None
        if self._owns_session and self._session is not None:
            if not self._session.closed:
                await self._session.close()
            self._session = None
