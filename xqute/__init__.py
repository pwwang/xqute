"""A job management system for python"""

from __future__ import annotations

from typing import TYPE_CHECKING

# Keep `plugin` eager so importing submodule `xqute.plugin` never shadows
# `xqute.plugin` (the Simplug instance) with the module object.
from .plugin import plugin

if TYPE_CHECKING:  # pragma: no cover
    from .defaults import JobStatus, JobErrorStrategy
    from .xqute import Xqute
    from .utils import logger
    from .job import Job
    from .scheduler import Scheduler

__version__ = "2.3.5"

__all__ = [
    "Xqute",
    "plugin",
    "logger",
    "Job",
    "Scheduler",
    "JobStatus",
    "JobErrorStrategy",
]

_LAZY_IMPORTS = {
    "JobStatus": (".defaults", "JobStatus"),
    "JobErrorStrategy": (".defaults", "JobErrorStrategy"),
    "Xqute": (".xqute", "Xqute"),
    "logger": (".utils", "logger"),
    "Job": (".job", "Job"),
    "Scheduler": (".scheduler", "Scheduler"),
}


def __getattr__(name: str):
    if name in _LAZY_IMPORTS:
        from importlib import import_module

        mod_name, attr_name = _LAZY_IMPORTS[name]
        val = getattr(import_module(mod_name, __name__), attr_name)
        globals()[name] = val
        return val
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def __dir__():  # pragma: no cover
    return sorted(set(globals()) | set(__all__))
