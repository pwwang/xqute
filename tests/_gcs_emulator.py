"""Lightweight in-process Google Cloud Storage JSON API emulator for tests."""

from __future__ import annotations

import email.parser
import email.policy
import json
import threading
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import parse_qs, quote, unquote, urlsplit


def _now_rfc3339() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


@dataclass
class _Blob:
    data: bytes
    content_type: str = "application/octet-stream"
    metadata: dict[str, str | None] = field(default_factory=dict)
    time_created: str = field(default_factory=_now_rfc3339)
    updated: str = field(default_factory=_now_rfc3339)

    def to_resource(self, bucket: str, name: str) -> dict[str, Any]:
        resource: dict[str, Any] = {
            "kind": "storage#object",
            "id": f"{bucket}/{name}",
            "name": name,
            "bucket": bucket,
            "size": str(len(self.data)),
            "contentType": self.content_type,
            "timeCreated": self.time_created,
            "updated": self.updated,
        }
        if self.metadata:
            resource["metadata"] = dict(self.metadata)
        return resource


class _GCSStore:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._buckets: dict[str, dict[str, _Blob]] = {}
        self._resumable: dict[str, tuple[str, str, str, dict[str, str | None]]] = {}

    def ensure_bucket(self, bucket: str) -> None:
        with self._lock:
            self._buckets.setdefault(bucket, {})

    def seed_object(
        self,
        bucket: str,
        name: str,
        data: bytes,
        content_type: str = "application/octet-stream",
        metadata: dict[str, str | None] | None = None,
    ) -> None:
        with self._lock:
            objects = self._buckets.setdefault(bucket, {})
            now = _now_rfc3339()
            objects[name] = _Blob(
                data=data,
                content_type=content_type,
                metadata=dict(metadata or {}),
                time_created=now,
                updated=now,
            )

    def has_bucket(self, bucket: str) -> bool:
        with self._lock:
            return bucket in self._buckets

    def list_objects(
        self,
        bucket: str,
        prefix: str = "",
        delimiter: str | None = None,
        max_results: int | None = None,
    ) -> tuple[list[dict[str, Any]], list[str]] | None:
        with self._lock:
            objects = self._buckets.get(bucket)
            if objects is None:
                return None
            items: list[dict[str, Any]] = []
            prefixes: set[str] = set()
            for name in sorted(objects):
                if not name.startswith(prefix):
                    continue
                if delimiter:
                    rest = name[len(prefix) :]
                    if delimiter in rest:
                        prefixes.add(prefix + rest.split(delimiter, 1)[0] + delimiter)
                        continue
                items.append(objects[name].to_resource(bucket, name))
            if max_results is not None:
                items = items[:max_results]
            return items, sorted(prefixes)

    def get_object(self, bucket: str, name: str) -> _Blob | None:
        with self._lock:
            objects = self._buckets.get(bucket)
            if objects is None:
                return None
            return objects.get(name)

    def put_object(
        self,
        bucket: str,
        name: str,
        data: bytes,
        content_type: str = "application/octet-stream",
        metadata: dict[str, str | None] | None = None,
    ) -> dict[str, Any] | None:
        with self._lock:
            objects = self._buckets.get(bucket)
            if objects is None:
                return None
            now = _now_rfc3339()
            existing = objects.get(name)
            created = existing.time_created if existing is not None else now
            blob = _Blob(
                data=data,
                content_type=content_type or "application/octet-stream",
                metadata=dict(metadata or {}),
                time_created=created,
                updated=now,
            )
            objects[name] = blob
            return blob.to_resource(bucket, name)

    def patch_object(
        self, bucket: str, name: str, patch: dict[str, Any]
    ) -> dict[str, Any] | None:
        with self._lock:
            objects = self._buckets.get(bucket)
            if objects is None or name not in objects:
                return None
            blob = objects[name]
            if "contentType" in patch and patch["contentType"] is not None:
                blob.content_type = str(patch["contentType"])
            if "metadata" in patch and isinstance(patch["metadata"], dict):
                updated_meta = dict(blob.metadata)
                for key, val in patch["metadata"].items():
                    if val is None:
                        updated_meta.pop(key, None)
                    else:
                        updated_meta[str(key)] = str(val)
                blob.metadata = updated_meta
            blob.updated = _now_rfc3339()
            return blob.to_resource(bucket, name)

    def delete_object(self, bucket: str, name: str) -> bool:
        with self._lock:
            objects = self._buckets.get(bucket)
            if objects is None or name not in objects:
                return False
            del objects[name]
            return True

    def compose_object(
        self,
        bucket: str,
        name: str,
        source_names: list[str],
        content_type: str | None = None,
    ) -> dict[str, Any] | None:
        with self._lock:
            objects = self._buckets.get(bucket)
            if objects is None:
                return None
            chunks: list[bytes] = []
            for src in source_names:
                blob = objects.get(src)
                if blob is None:
                    return None
                chunks.append(blob.data)
            now = _now_rfc3339()
            existing = objects.get(name)
            created = existing.time_created if existing is not None else now
            ct = content_type or (
                existing.content_type
                if existing is not None
                else "application/octet-stream"
            )
            composed = _Blob(
                data=b"".join(chunks),
                content_type=ct,
                metadata=dict(existing.metadata) if existing is not None else {},
                time_created=created,
                updated=now,
            )
            objects[name] = composed
            return composed.to_resource(bucket, name)

    def start_resumable(
        self,
        bucket: str,
        name: str,
        content_type: str,
        metadata: dict[str, str | None],
    ) -> str:
        upload_id = uuid.uuid4().hex
        with self._lock:
            self._resumable[upload_id] = (bucket, name, content_type, dict(metadata))
        return upload_id

    def finish_resumable(self, upload_id: str, data: bytes) -> dict[str, Any] | None:
        with self._lock:
            session = self._resumable.pop(upload_id, None)
        if session is None:
            return None
        bucket, name, content_type, metadata = session
        return self.put_object(bucket, name, data, content_type, metadata)


def _parse_multipart(
    content_type_header: str, body: bytes
) -> tuple[dict[str, Any], bytes, str]:
    header_bytes = (
        f"Content-Type: {content_type_header}\r\nMIME-Version: 1.0\r\n\r\n".encode(
            "latin-1"
        )
    )
    msg = email.parser.BytesParser(policy=email.policy.default).parsebytes(
        header_bytes + body
    )
    parts = msg.get_payload()
    if not isinstance(parts, list) or len(parts) < 2:
        raise ValueError("Invalid multipart upload payload")
    meta = json.loads(parts[0].get_payload(decode=True).decode("utf-8"))
    payload = parts[1].get_payload(decode=True) or b""
    payload_ct = parts[1].get_content_type() or "application/octet-stream"
    return meta, payload, payload_ct


def _make_handler(store: _GCSStore) -> type[BaseHTTPRequestHandler]:
    class _Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.0"

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return

        def _read_body(self) -> bytes:
            length = int(self.headers.get("Content-Length") or 0)
            return self.rfile.read(length) if length > 0 else b""

        def _send_json(
            self,
            status: int,
            payload: dict[str, Any],
            extra_headers: dict[str, str] | None = None,
        ) -> None:
            raw = json.dumps(payload).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            if extra_headers:
                for key, val in extra_headers.items():
                    self.send_header(key, val)
            self.end_headers()
            self.wfile.write(raw)

        def _send_bytes(
            self, status: int, data: bytes, content_type: str
        ) -> None:
            self.send_response(status)
            self.send_header("Content-Type", content_type or "application/octet-stream")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            if data:
                self.wfile.write(data)

        def _send_404(self, msg: str = "Not Found") -> None:
            self._send_json(404, {"error": {"code": 404, "message": msg}})

        def do_GET(self) -> None:  # noqa: N802
            parsed = urlsplit(self.path)
            parts = [p for p in parsed.path.split("/") if p]
            query = parse_qs(parsed.query, keep_blank_values=True)

            if len(parts) == 4 and parts[:3] == ["storage", "v1", "b"]:
                bucket = unquote(parts[3])
                if not store.has_bucket(bucket):
                    self._send_404(f"Bucket not found: {bucket}")
                    return
                self._send_json(
                    200, {"kind": "storage#bucket", "id": bucket, "name": bucket}
                )
                return

            if (
                len(parts) == 5
                and parts[:3] == ["storage", "v1", "b"]
                and parts[4] == "o"
            ):
                bucket = unquote(parts[3])
                prefix = query.get("prefix", [""])[0]
                delimiter = query.get("delimiter", [None])[0]
                max_res_raw = query.get("maxResults", [None])[0]
                max_res = int(max_res_raw) if max_res_raw is not None else None
                listed = store.list_objects(
                    bucket, prefix=prefix, delimiter=delimiter, max_results=max_res
                )
                if listed is None:
                    self._send_404(f"Bucket not found: {bucket}")
                    return
                items, prefixes = listed
                resp: dict[str, Any] = {"kind": "storage#objects", "items": items}
                if prefixes:
                    resp["prefixes"] = prefixes
                self._send_json(200, resp)
                return

            if (
                len(parts) == 6
                and parts[:3] == ["storage", "v1", "b"]
                and parts[4] == "o"
            ):
                bucket = unquote(parts[3])
                obj = unquote(parts[5])
                blob = store.get_object(bucket, obj)
                if blob is None:
                    self._send_404(f"Object not found: {bucket}/{obj}")
                    return
                alt = query.get("alt", ["json"])[0]
                if alt == "media":
                    self._send_bytes(200, blob.data, blob.content_type)
                else:
                    self._send_json(200, blob.to_resource(bucket, obj))
                return

            self._send_404()

        def do_POST(self) -> None:  # noqa: N802
            parsed = urlsplit(self.path)
            parts = [p for p in parsed.path.split("/") if p]
            query = parse_qs(parsed.query, keep_blank_values=True)
            body = self._read_body()

            if (
                len(parts) == 6
                and parts[:4] == ["upload", "storage", "v1", "b"]
                and parts[5] == "o"
            ):
                bucket = unquote(parts[4])
                if not store.has_bucket(bucket):
                    self._send_404(f"Bucket not found: {bucket}")
                    return
                upload_type = query.get("uploadType", ["media"])[0]
                if upload_type == "media":
                    name = query.get("name", [""])[0]
                    if not name:
                        self._send_json(
                            400,
                            {"error": {"code": 400, "message": "Missing object name"}},
                        )
                        return
                    ct = self.headers.get("Content-Type") or "application/octet-stream"
                    res = store.put_object(bucket, name, body, ct)
                    self._send_json(200, res or {})
                    return
                if upload_type == "multipart":
                    raw_ct = self.headers.get("Content-Type", "")
                    meta, data, payload_ct = _parse_multipart(raw_ct, body)
                    name = meta.get("name") or query.get("name", [""])[0]
                    ct = meta.get("contentType") or payload_ct
                    custom_meta = meta.get("metadata") or {}
                    res = store.put_object(bucket, name, data, ct, custom_meta)
                    self._send_json(200, res or {})
                    return
                if upload_type == "resumable":
                    meta = json.loads(body.decode("utf-8")) if body else {}
                    name = meta.get("name") or query.get("name", [""])[0]
                    ct = (
                        meta.get("contentType")
                        or self.headers.get("X-Upload-Content-Type")
                        or "application/octet-stream"
                    )
                    upload_id = store.start_resumable(
                        bucket, name, ct, meta.get("metadata") or {}
                    )
                    host = self.headers.get("Host")
                    location = (
                        f"http://{host}/upload/storage/v1/b/{quote(bucket, safe='')}"
                        f"/o?uploadType=resumable&upload_id={upload_id}"
                    )
                    self._send_json(200, {}, extra_headers={"Location": location})
                    return

            if (
                len(parts) == 7
                and parts[:3] == ["storage", "v1", "b"]
                and parts[4] == "o"
                and parts[6] == "compose"
            ):
                bucket = unquote(parts[3])
                obj = unquote(parts[5])
                payload = json.loads(body.decode("utf-8")) if body else {}
                sources = [src["name"] for src in payload.get("sourceObjects", [])]
                dest_ct = (payload.get("destination") or {}).get("contentType")
                res = store.compose_object(bucket, obj, sources, dest_ct)
                if res is None:
                    self._send_404(
                        f"Missing bucket or source object in compose for {bucket}/{obj}"
                    )
                    return
                self._send_json(200, res)
                return

            self._send_404()

        def do_PUT(self) -> None:  # noqa: N802
            parsed = urlsplit(self.path)
            parts = [p for p in parsed.path.split("/") if p]
            query = parse_qs(parsed.query, keep_blank_values=True)
            body = self._read_body()
            if (
                len(parts) == 6
                and parts[:4] == ["upload", "storage", "v1", "b"]
                and parts[5] == "o"
            ):
                upload_id = query.get("upload_id", [""])[0]
                res = store.finish_resumable(upload_id, body)
                if res is None:
                    self._send_404("Upload session not found")
                    return
                self._send_json(200, res)
                return
            self._send_404()

        def do_PATCH(self) -> None:  # noqa: N802
            parsed = urlsplit(self.path)
            parts = [p for p in parsed.path.split("/") if p]
            body = self._read_body()
            if (
                len(parts) == 6
                and parts[:3] == ["storage", "v1", "b"]
                and parts[4] == "o"
            ):
                bucket = unquote(parts[3])
                obj = unquote(parts[5])
                patch = json.loads(body.decode("utf-8")) if body else {}
                res = store.patch_object(bucket, obj, patch)
                if res is None:
                    self._send_404(f"Object not found: {bucket}/{obj}")
                    return
                self._send_json(200, res)
                return
            self._send_404()

        def do_DELETE(self) -> None:  # noqa: N802
            parsed = urlsplit(self.path)
            parts = [p for p in parsed.path.split("/") if p]
            if (
                len(parts) == 6
                and parts[:3] == ["storage", "v1", "b"]
                and parts[4] == "o"
            ):
                bucket = unquote(parts[3])
                obj = unquote(parts[5])
                if not store.delete_object(bucket, obj):
                    self._send_404(f"Object not found: {bucket}/{obj}")
                    return
                self.send_response(204)
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            self._send_404()

    return _Handler


class GCSEmulator:
    """Thread-backed HTTP emulator implementing GCS JSON v1 for tests."""

    def __init__(self) -> None:
        self.store = _GCSStore()
        self._server = ThreadingHTTPServer(("127.0.0.1", 0), _make_handler(self.store))
        self._server.daemon_threads = True
        self._thread = threading.Thread(
            target=self._server.serve_forever,
            name="xqute-gcs-emulator",
            daemon=True,
        )

    @property
    def url(self) -> str:
        host, port = self._server.server_address[:2]
        return f"http://{host}:{port}"

    def seed(self, bucket: str, objects: dict[str, bytes]) -> None:
        self.store.ensure_bucket(bucket)
        for name, data in objects.items():
            self.store.seed_object(bucket, name, data)

    def start(self) -> "GCSEmulator":
        self._thread.start()
        return self

    def stop(self) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=5)
