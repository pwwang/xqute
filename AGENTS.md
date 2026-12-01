# AGENTS.md

Guidance and conventions for AI coding agents working in the xqute repository.

## Project Overview

xqute is an async-first Python job management framework (`>=3.9`, POSIX-only: Linux and macOS) that schedules, submits, monitors, and manages batch jobs across six backends (`local`, `sge`, `slurm`, `ssh`, `gbatch`, `container`). It uses `uv` for dependency management and `hatchling` for builds.

## Commands

```bash
# Install dependencies (add --extra gcs --extra cloudsh for cloud extras, --group docs for docs)
uv sync

# Run all tests (pyproject.toml sets -vv -n auto --cov=xqute --cov-report xml:.coverage.xml --cov-report term-missing)
uv run pytest

# Run a single test file or test case
uv run pytest tests/test_xqute.py
uv run pytest tests/test_xqute.py::test_main

# Lint code (configured in tox.ini: max line length 88, ignores E203, W503, E731)
uv run flake8 xqute

# Build package
uv build
```

[.pre-commit-config.yaml](.pre-commit-config.yaml) also runs trailing-whitespace/YAML checks, `flake8`, `versionchecker`, and `pytest tests/` (via system `pre-commit`).

## Architecture

### Producer-consumer core ([xqute/xqute.py](xqute/xqute.py))

`Xqute` is the main entry point (`await xqute.feed(cmd)` queues jobs). Internally, `_run_completion_tasks()` runs three concurrent asyncio tasks:

1. **Producer** (`_producer`) — pops jobs from `buffer_queue` (`deque`), checks fork limits via `scheduler.count_running_jobs()`, and enqueues into `asyncio.Queue`.
2. **Consumers** (`_consumer`, N = `scheduler.subm_batch`, configured via `submission_batch`) — pull from `asyncio.Queue` and call `scheduler.submit_job_and_update_status()`.
3. **Polling** (`_polling_jobs`) — periodically calls `scheduler.check_all_done()` to read each job's `job.status` file and drive state transitions.

Two modes: `await xqute.run_until_complete()` blocks until all jobs finish; `await xqute.run_until_complete(keep_feeding=True)` returns immediately so callers can continue calling `feed()`, followed by `await xqute.stop_feeding()` to drain and wait for completion.

`Xqute` must be initialized inside a running event loop because `__init__` calls `asyncio.get_running_loop()` to register `SIGINT`/`SIGTERM` handlers.

### File-based status tracking ([xqute/defaults.py](xqute/defaults.py), [xqute/job.py](xqute/job.py))

Jobs report status via files rather than scheduler APIs, keeping tracking resilient to network failures and scheduler quirks:

- Every job runs inside a bash wrapper script (`JOBCMD_WRAPPER_TEMPLATE` in [xqute/defaults.py](xqute/defaults.py)) using `trap "cleanup" EXIT` to write `job.status`, `job.rc`, `job.stdout`, and `job.stderr` into a per-job `metadir` under `workdir` (and remove `job.jid`, which is written at submission).
- When `workdir.mounted` is a `CloudPath`, the wrapper switches to `cloudsh` mode (`META_ON_CLOUD=1`, requiring the `cloudsh` CLI).
- `Job.set_status()` writes `job.status` monotonically (`stat >= on_disk`) so late in-process writes cannot overwrite newer wrapper statuses.
- A `workdir` belongs to a single run: `Scheduler.submit_job_and_update_status()` calls `job.clean()` before submitting, which unlinks that job index's `job.status`/`job.rc`/`job.stdout`/`job.stderr`. Two concurrent runs sharing one `workdir` therefore delete each other's live metadata, leaving the first run's job stuck `RUNNING` with no `rc` until the `recheck_interval` preemption check fails it. Tests must use a per-test temporary workdir, never a fixed relative path.

### Status state machine ([xqute/defaults.py](xqute/defaults.py), [xqute/scheduler.py](xqute/scheduler.py))

```
INIT -> QUEUED -> SUBMITTED -> RUNNING -> FINISHED
                                    \-> FAILED
INIT -> QUEUED -> (CANCELLED)
SUBMITTED / RUNNING -> KILLING -> FINISHED
```

`RUNNING`, `FINISHED`, and `FAILED` are normally written by the wrapper script's `EXIT` trap (`Scheduler` also marks `FAILED` on submission errors or pre-run/preempted failures). `Scheduler.transition_job_status()` centralizes status transitions, lifecycle hooks, `rc`/stderr updates, and `HALT` signals, ensuring `RUNNING` (and `on_job_started`) is visited before `FINISHED`/`FAILED` unless `is_killed=True`. (`CANCELLED` in `JobStatus`'s docstring is conceptual; there is no `JobStatus.CANCELLED` attribute.)

### Scheduler abstraction ([xqute/scheduler.py](xqute/scheduler.py), [xqute/schedulers/](xqute/schedulers/))

`Scheduler` is an ABC requiring `name`, `submit_job()`, `kill_job()`, and `job_is_running()`. The base class provides `submit_job_and_update_status()`, `wrap_job_script()`, `transition_job_status()`, `retry_job()`, `kill_job_and_update_status()`, and `check_all_done()`. `get_scheduler()` in [xqute/schedulers/__init__.py](xqute/schedulers/__init__.py) resolves by name (`<name>_scheduler.<Name>Scheduler`) or class.

- `SshScheduler` and `ContainerScheduler` extend `LocalScheduler` (not `Scheduler`) because they execute via subprocesses (`ContainerScheduler` inherits `LocalScheduler.kill_job`, `job_is_running`, and `job_fails_before_running`).
- `SshScheduler` requires target servers to share the same filesystem and use keyfile/passwordless SSH authentication (multiplexed via ControlMaster sockets in [xqute/schedulers/ssh_scheduler/client.py](xqute/schedulers/ssh_scheduler/client.py)).

### Path duality: `SpecPath` / `MountedPath` ([xqute/path.py](xqute/path.py))

Built on `panpath`, tracked paths carry both representations (linked via `.mounted` and `.spec`):

- **SpecPath**: path as seen by the orchestrator (local machine)
- **MountedPath**: path as seen by the executor (remote host, container, or cloud VM)

Cloud paths (`gs://`, `az://`, `s3://`) map to a local cache under `XQUTE_CLOUD_FSPATH` (default `/tmp/xqute_cloud_cache_<user>`) and copy from cloud via `await path.get_fspath()`. Container and Cloud Batch mounts are normalized by `sanitize_mounts()` in [xqute/utils.py](xqute/utils.py) (Cloud Batch rejects `:ro` mounts).

### Plugin hooks ([xqute/plugin.py](xqute/plugin.py))

15 lifecycle hooks via `simplug` (`on_init`, `on_shutdown`, and `on_jobcmd_*` are synchronous; the remaining 10 job-lifecycle hooks are `async def`):

- Returning `False` cancels the operation in `on_shutdown`, `on_job_submitting`, and `on_job_killing`.
- `on_jobcmd_init`, `on_jobcmd_prep`, and `on_jobcmd_end` return bash snippets injected into the wrapper script.
- `simplug` enforces exact parameter-name matching against `@plugin.spec`; [tests/test_docs_plugin_snippets.py](tests/test_docs_plugin_snippets.py) checks every `@plugin.impl` / `@pm.impl` snippet in [README.md](README.md) and [docs/](docs/).

### Job error strategy ([xqute/defaults.py](xqute/defaults.py))

Configured via `JobErrorStrategy`:
- `IGNORE` (default): log and continue.
- `RETRY`: archive previous outputs under `job.retry/<trial_count>` and re-queue up to `num_retries` times.
- `HALT`: send `SIGTERM` to the Xqute process, stopping the run.

## Conventions & Configuration

- **Formatting & lint**: Max line length 88, double quotes, `flake8` configured in [tox.ini](tox.ini), Black settings in [pyproject.toml](pyproject.toml). CI tests Python `3.9`–`3.13` ([.github/workflows/build.yml](.github/workflows/build.yml)).
- **Typing & imports**: Put `from __future__ import annotations` in modules, specify return types on public functions, use `T | None` union syntax, and guard type-only imports with `TYPE_CHECKING` to avoid circular imports across `xqute`, `scheduler`, `job`, and `plugin`. `mypy` settings live in [pyproject.toml](pyproject.toml).
- **Async & class layout**: Use `panpath` async path methods (`a_read_text`, `a_write_text`, `a_exists`, `a_mkdir`, `a_open`) for job/scheduler filesystem I/O, `logger` from [xqute/utils.py](xqute/utils.py), and `__slots__` on `Job`, `Scheduler`, and scheduler subclasses.
- **Docstrings**: Include module docstrings and Google-style docstrings with `Args:` and `Returns:` sections on public classes and functions (`mkdocs.yml` generates API reference via `mkapi-fix`).
- **Testing**: Place tests in [tests/](tests/) as `test_*.py` / `test_*`; `asyncio_mode = "auto"` and coverage ([.coveragerc](.coveragerc)) are configured in [pyproject.toml](pyproject.toml). [tests/conftest.py](tests/conftest.py) starts an autouse session-scoped `GCSEmulator` so GCS tests run offline, and [tests/mocks/](tests/mocks/) provides mock scheduler binaries.
- **Version & docs**: Declare `__version__` only in [xqute/__init__.py](xqute/__init__.py) (read dynamically by `hatchling` via [pyproject.toml](pyproject.toml) and enforced by `versionchecker` in [.pre-commit-config.yaml](.pre-commit-config.yaml)). Docs deployment copies [README.md](README.md) to `docs/index.md` ([.github/workflows/docs.yml](.github/workflows/docs.yml)).
