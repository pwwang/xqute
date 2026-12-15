"""Utilities for xqute"""

from __future__ import annotations

import os
import logging
import re
from typing import TYPE_CHECKING, Union, Tuple, List, Sequence
from pathlib import Path

from rich.logging import RichHandler

from .defaults import LOGGER_NAME, LOGGER_LEVEL

if TYPE_CHECKING:  # pragma: no cover
    import asyncio
    from panpath import PanPath

CommandType = Union[str, Tuple[str], List[str]]
NAMED_MOUNT_RE = re.compile(r"^([A-Za-z][A-Za-z0-9_]*)(?::([^=/\\]*))?=(.*)$")

logger = logging.getLogger(LOGGER_NAME)
logger.addHandler(RichHandler(show_path=False, omit_repeated_times=False))

loglevel = os.getenv("XQUTE_LOG_LEVEL", LOGGER_LEVEL).upper()
logger.setLevel(loglevel)


def close_subprocess(proc: asyncio.subprocess.Process) -> None:
    """Close the transport of a finished or abandoned subprocess, if still open."""
    transport = getattr(proc, "_transport", None)
    if transport is not None and not transport.is_closing():
        transport.close()


async def sanitize_mounts(
    mounts: Union[str, Sequence[str], None],
    mount_root: str,
    named_mounts: str = "NAMED_MOUNTS",
    *,
    mount_modes: dict[Path, str] | None = None,
    # check_host_existence: bool = True,
) -> Tuple[List[Tuple[PanPath, Path]], dict[str, str]]:
    """Sanitize the mounts

    Args:
        mounts: The mounts
        mount_root: The root of the mounts
        mount_modes: Optional output mapping of mounted paths to explicit modes

    Returns:
        A tuple of the sanitized mounts and a dictionary of named mounts
    """
    panpath_cls = globals().get("PanPath")
    if panpath_cls is None:
        from panpath import PanPath as panpath_cls

    mounts = mounts or []
    if not isinstance(mounts, Sequence) or isinstance(mounts, str):
        mounts = [mounts]

    sanitized_mounts = []
    modes = []
    named_mounts_dict = {}
    for mount in mounts:
        mode = None
        named_match = NAMED_MOUNT_RE.match(mount)
        if named_match:
            name, mode, host_path_str = named_match.groups()
            if not host_path_str:
                raise ValueError(f"Invalid mount format: {mount}")
            if mode is not None and mode not in ("ro", "rw"):
                raise ValueError(f"Invalid mount mode in {mount}: {mode}")
            host_path = panpath_cls(host_path_str)
            # if check_host_existence and not await host_path.a_exists():
            #     raise FileNotFoundError(
            #         f"Host path does not exist for named mount '{name}': {host_path}"
            #     )
            if await host_path.a_is_file():
                sanitized_mounts.append(
                    (
                        host_path.parent,
                        Path(mount_root) / named_mounts / name / host_path.parent.name,
                    )
                )
                named_mounts_dict[name] = str(
                    Path(mount_root)
                    / named_mounts
                    / name
                    / host_path.parent.name
                    / host_path.name
                )
            else:
                sanitized_mounts.append(
                    (host_path, Path(mount_root) / named_mounts / name)
                )
                named_mounts_dict[name] = str(Path(mount_root) / named_mounts / name)
        else:
            host_prefix = ""
            path = mount
            if "://" in path:
                scheme, path = path.split("://", 1)
                host_prefix = scheme + "://"
            elif re.match(r"^[A-Za-z]:[/\\].*:/", path):
                host_prefix, path = path[:2], path[2:]
            parts = path.split(":")
            if len(parts) not in (2, 3) or not all(parts):
                raise ValueError(f"Invalid mount format: {mount}")
            if len(parts) == 3:
                mode = parts[2]
                if mode not in ("ro", "rw"):
                    raise ValueError(f"Invalid mount mode in {mount}: {mode}")
            host_path = panpath_cls(host_prefix + parts[0])
            mount_path = parts[1]
            # if check_host_existence and not await host_path.a_exists():
            #     raise FileNotFoundError(
            #         f"Host path does not exist for mount '{mount_path}': {host_path}"
            #     )

            sanitized_mounts.append((panpath_cls(host_path), Path(mount_path)))
        modes.append(mode)

    # Check if there are duplicate mount paths
    # 1. if host paths are the same, remove one
    mount_paths = [mount[1] for mount in sanitized_mounts]
    to_remove = set()
    for i, mount_path in enumerate(mount_paths):
        for j, other_mount_path in enumerate(mount_paths):
            if i >= j:
                continue

            if (
                mount_path == other_mount_path
                and sanitized_mounts[i][0] != sanitized_mounts[j][0]
            ):
                raise ValueError(
                    f"Duplicate mount path: {mount_path} with different host paths. "
                    f"Host paths: {sanitized_mounts[i][0]} and {sanitized_mounts[j][0]}"
                )

            if (
                mount_path == other_mount_path
                and sanitized_mounts[i][0] == sanitized_mounts[j][0]
            ):
                if (modes[i] or "rw") != (modes[j] or "rw"):
                    raise ValueError(f"Conflicting modes for mount path: {mount_path}")
                modes[i] = modes[i] or modes[j]
                # remove the duplicate mount path
                to_remove.add(j)

    modes = [mode for i, mode in enumerate(modes) if i not in to_remove]
    sanitized_mounts = [
        mount for i, mount in enumerate(sanitized_mounts) if i not in to_remove
    ]
    # 2. if one mount path is a subpath of another, and the relative part is the same,
    #    remove the longer one
    to_remove = set()
    for i, (host_path, mount_path) in enumerate(sanitized_mounts):
        parents = [
            j
            for j, (_, parent) in enumerate(sanitized_mounts)
            if i != j and mount_path.is_relative_to(parent)
        ]
        if not parents:
            continue
        j = max(parents, key=lambda index: len(sanitized_mounts[index][1].parts))
        parent_host, parent_path = sanitized_mounts[j]
        if (
            (modes[i] or "rw") == (modes[j] or "rw")
            and host_path.is_relative_to(parent_host)
            and host_path.relative_to(parent_host)
            == mount_path.relative_to(parent_path)
        ):
            to_remove.add(i)

    modes = [mode for i, mode in enumerate(modes) if i not in to_remove]
    sanitized_mounts = [
        mount for i, mount in enumerate(sanitized_mounts) if i not in to_remove
    ]
    if mount_modes is not None:
        mount_modes.update(
            (mount[1], mode)
            for mount, mode in zip(sanitized_mounts, modes)
            if mode is not None
        )
    # 3. if one mount path is a subpath of another, and the relative part is different,
    #    keep both. Nothing to do here, just a note for clarity.

    return sanitized_mounts, named_mounts_dict


def __getattr__(name: str):
    if name == "PanPath":
        from panpath import PanPath

        globals()["PanPath"] = PanPath
        return PanPath
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
