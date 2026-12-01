from __future__ import annotations

import os
import shutil
import sys
from pathlib import Path

import pytest
from dotenv import load_dotenv
from panpath import GSPath

from xqute.utils import logger

from ._gcs_emulator import GCSEmulator

load_dotenv()
logger.setLevel("DEBUG")

BUCKET_NAME = "handy-buffer-287000.appspot.com"
BUCKET = f"gs://{BUCKET_NAME}"


@pytest.fixture(scope="session", autouse=True)
def gcs_emulator():
    """Run all GCS tests offline against an in-process GCS emulator."""
    emulator = GCSEmulator().start()
    emulator.seed(
        BUCKET_NAME,
        {
            "readonly.txt": b"123",
            "readonly/": b"",
            "readonly/keep.txt": b"Don't delete.",
        },
    )

    prev_emulator = os.environ.get("STORAGE_EMULATOR_HOST")
    prev_gac = os.environ.get("GOOGLE_APPLICATION_CREDENTIALS")
    prev_path = os.environ.get("PATH", "")

    os.environ["STORAGE_EMULATOR_HOST"] = emulator.url
    os.environ.pop("GOOGLE_APPLICATION_CREDENTIALS", None)

    bin_dir = str(Path(sys.executable).parent)
    if shutil.which("cloudsh") is None and (Path(bin_dir) / "cloudsh").exists():
        os.environ["PATH"] = f"{bin_dir}{os.pathsep}{prev_path}"

    GSPath._default_async_client = None  # type: ignore[attr-defined]
    GSPath._default_client = None  # type: ignore[attr-defined]

    try:
        yield emulator
    finally:
        GSPath._default_async_client = None  # type: ignore[attr-defined]
        GSPath._default_client = None  # type: ignore[attr-defined]
        if prev_emulator is None:
            os.environ.pop("STORAGE_EMULATOR_HOST", None)
        else:
            os.environ["STORAGE_EMULATOR_HOST"] = prev_emulator
        if prev_gac is not None:
            os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = prev_gac
        os.environ["PATH"] = prev_path
        emulator.stop()
