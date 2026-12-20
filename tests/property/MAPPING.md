# xqute property-test mapping

- **Repo:** xqute
- **Branch:** property-tests
- **Base:** origin/master
- **Run command:** `/home/pwwang/github/xqute/.venv/bin/python -m pytest tests/property -p no:cacheprovider -o addopts="" -q`
- **Test count:** 36

> This document is generated from `mapping.json`. The pre-fix buggy behaviour described for each test is what the property test is designed to expose against `pre_fix_commit`; it does not claim the outcome of any verification run.

## Tests

### `tests/property/test_gbatch.py::test_gbatch_cli_not_found_vs_access_failure`

- **Invariant:** CLI absence detection recognizes the real not-found message while treating permission or transport errors as failures rather than absent jobs.
- **Primary fix:** `cc87c533cd84cb67f8f1a9a4ddf75702e97514b5` — fix(gbatch): recognise the real "was not found" message for absent jobs
- **Pre-fix commit:** `b34ad21ee0060d1a144e35833d04d8b7aab1c475`
- **Pre-fix buggy behaviour the test should expose:** Only a generic substring check was used, and a missing-match case could raise instead of yielding UNKNOWN when parsing job state.
- **Related commits:** `cc87c533cd84cb67f8f1a9a4ddf75702e97514b5` fix(gbatch): recognise the real "was not found" message for absent jobs; `16576890b7830ad17d3a10ae91f3cc8f649fbda9` fix: handle potential None match in job status retrieval
- **Demonstrated:** `pending`

### `tests/property/test_gbatch.py::test_gbatch_cli_command_argv_shapes`

- **Invariant:** GBatch GA command lines use the documented argument shapes, including cancelling by job name without extra positional arguments.
- **Primary fix:** `e6a9fd74521fb22531d8e1efbb08d44015e84828` — fix(gbatch): release blockers, GA cancel, matching signatures, and two status races (#6)
- **Pre-fix commit:** `6535163f8010cae3f7e773ddc262a4a810b79c6c`
- **Pre-fix buggy behaviour the test should expose:** The GA cancel invocation included an extra job-name argument, and the unified transport interface could construct mismatched command arguments.
- **Related commits:** `e6a9fd74521fb22531d8e1efbb08d44015e84828` fix(gbatch): release blockers, GA cancel, matching signatures, and two status races (#6); `6535163f8010cae3f7e773ddc262a4a810b79c6c` refactor(gbatch): unify the REST and CLI transports behind one interface (#5)
- **Demonstrated:** `pending`

### `tests/property/test_gbatch.py::test_gbatch_cleanup_reuses_client_across_runs`

- **Invariant:** GbatchScheduler.cleanup closes only the transport while retaining a reusable API client for subsequent runs.
- **Primary fix:** `e6a9fd74521fb22531d8e1efbb08d44015e84828` — fix(gbatch): release blockers, GA cancel, matching signatures, and two status races (#6)
- **Pre-fix commit:** `6535163f8010cae3f7e773ddc262a4a810b79c6c`
- **Pre-fix buggy behaviour the test should expose:** Cleanup discarded the API client, so a later cleanup or client access had to recreate it or could operate on a cleared client.
- **Related commits:** `e6a9fd74521fb22531d8e1efbb08d44015e84828` fix(gbatch): release blockers, GA cancel, matching signatures, and two status races (#6)
- **Demonstrated:** `pending`

### `tests/property/test_gbatch.py::test_gbatch_consecutive_status_failure_bound_and_reset`

- **Invariant:** Consecutive GBatch status failures are bounded at five before raising, and any successful query resets the failure counter.
- **Primary fix:** `b34ad21ee0060d1a144e35833d04d8b7aab1c475` — fix: poll bounded, container subprocess tracking, and _pause wakeup (#10)
- **Pre-fix commit:** `7e98df736cf0d703322e0381e6bb0b67fdeb33ac`
- **Pre-fix buggy behaviour the test should expose:** Status polling had no bounded consecutive-failure counter, allowing transient errors to loop indefinitely or abort on the first error.
- **Related commits:** `b34ad21ee0060d1a144e35833d04d8b7aab1c475` fix: poll bounded, container subprocess tracking, and _pause wakeup (#10)
- **Demonstrated:** `pending`

### `tests/property/test_gbatch.py::test_gbatch_prefetch_scope_and_cadence`

- **Invariant:** Status prefetching queries only active, unmoved jobs and respects the configured cadence without calling list_job_states.
- **Primary fix:** `6cd65107f16b9874b368d82ba47f4644131313fe` — fix(gbatch): bound and scope polling to active jobs (#11)
- **Pre-fix commit:** `1329a69fe8cda0bd46112e0b0efec6063c331712`
- **Pre-fix buggy behaviour the test should expose:** Polling could query inactive or moved jobs on every sweep, or issue per-job/list queries instead of one bounded active-job prefetch.
- **Related commits:** `6cd65107f16b9874b368d82ba47f4644131313fe` fix(gbatch): bound and scope polling to active jobs (#11); `e186ddbf0612cad5cbb9e72edd6433608d040f1c` perf(gbatch): one status query per sweep instead of one per job and add direct Cloud Batch v1 REST transport to GbatchScheduler(#2)
- **Demonstrated:** `pending`

### `tests/property/test_gbatch.py::test_gbatch_lazy_client_resolution_when_post_init_skipped`

- **Invariant:** Calling _client() resolves and caches the transport even when a subclass skips post_init.
- **Primary fix:** `2f338f9e07fb371d28ee4e4ae9903da0802a7ab5` — fix(gbatch): resolve the Batch transport lazily so post_init subclasses work
- **Pre-fix commit:** `5f2e8bc2828aa73b6e10ecf9117907a40b4a1655`
- **Pre-fix buggy behaviour the test should expose:** Transport resolution occurred only in post_init, so a subclass overriding post_init and later calling _client() failed to initialize the batch client.
- **Related commits:** `2f338f9e07fb371d28ee4e4ae9903da0802a7ab5` fix(gbatch): resolve the Batch transport lazily so post_init subclasses work
- **Demonstrated:** `pending`

### `tests/property/test_gbatch.py::test_gbatch_transport_resolution_fallback_and_verification`

- **Invariant:** Auto transport falls back to CLI only on ADC/auth errors and only after verifying gcloud is present and has a usable active account.
- **Primary fix:** `7e98df736cf0d703322e0381e6bb0b67fdeb33ac` — feat: fall back to the gcloud CLI when ADC is unavailable and verify the gcloud CLI before falling back to it (#9)
- **Pre-fix commit:** `2f338f9e07fb371d28ee4e4ae9903da0802a7ab5`
- **Pre-fix buggy behaviour the test should expose:** ADC failures were not handled by falling back to a verified gcloud CLI, or unrelated errors could trigger an unverified fallback.
- **Related commits:** `7e98df736cf0d703322e0381e6bb0b67fdeb33ac` feat: fall back to the gcloud CLI when ADC is unavailable and verify the gcloud CLI before falling back to it (#9); `9914d0c79f008003d86ce8d9acaa3d7bb8a83942` refactor: resolve gbatch REST vs CLI transport once in post_init (#3)
- **Demonstrated:** `pending`

### `tests/property/test_gbatch.py::test_gbatch_post_init_idempotent_and_mount_policy`

- **Invariant:** Repeated GbatchScheduler.post_init is idempotent, preserves user volumes and mount entries, and rejects read-only mounts.
- **Primary fix:** `3e14df95dfc8e5303fa8ba0396e793fa10e0f32e` — fix: review fixes, monotonic status speedup, mount modes, and offline GCS tests (#1)
- **Pre-fix commit:** `d37a1ba3faddbd6b4527a8f377cfa498255def0d`
- **Pre-fix buggy behaviour the test should expose:** Repeated post_init could duplicate or lose volumes, mutate original configuration, or accept a read-only mount that Cloud Batch cannot honor.
- **Related commits:** `3e14df95dfc8e5303fa8ba0396e793fa10e0f32e` fix: review fixes, monotonic status speedup, mount modes, and offline GCS tests (#1)
- **Demonstrated:** `pending`

### `tests/property/test_gbatch.py::test_gbatch_service_account_labels_are_bounded`

- **Invariant:** GBatch labels omit an email label, bound sacct to the 63-character local part, and preserve user labels.
- **Primary fix:** `8ff088bcd9a9b7f2ec785df741234f812d1db233` — fix(gbatch_scheduler): update email label handling
- **Pre-fix commit:** `f8882c8cd1bb2a5fb6f56fa6244d093b171c8a50`
- **Pre-fix buggy behaviour the test should expose:** The email/user label handling emitted an email label or could exceed the label length limit.
- **Related commits:** `8ff088bcd9a9b7f2ec785df741234f812d1db233` fix(gbatch_scheduler): update email label handling; `7f336dae071e6c20c7e09b5f66173cedaf6e0531` fix(gbatch_scheduler): fix email/user label length limits
- **Demonstrated:** `pending`

### `tests/property/test_gbatch.py::test_gbatch_container_commands_include_entrypoint_and_script`

- **Invariant:** GBatch container job configs always set an entrypoint, include the wrapped script path, return a SpecPath, and do not mutate shared config.
- **Primary fix:** `0461ec0f744d7a889f060f97bf106f7ce34788bb` — fix: ensure entrypoint is set for container in GbatchScheduler
- **Pre-fix commit:** `9e7d6a2ba1998af6cb0479bc96fd6eab62ab3257`
- **Pre-fix buggy behaviour the test should expose:** Container job configuration could lack an entrypoint, return a raw path instead of SpecPath, or mutate shared configuration data.
- **Related commits:** `0461ec0f744d7a889f060f97bf106f7ce34788bb` fix: ensure entrypoint is set for container in GbatchScheduler; `8cffd60bc199354ec77c0050c10cbc251844c419` fix: return SpecPath for configuration file in GbatchScheduler
- **Demonstrated:** `pending`

### `tests/property/test_job_properties.py::test_job_env_uses_mounted_paths_and_metadata`

- **Invariant:** Job environment variables and metadata paths use mounted workdir/metadir paths while preserving user environment entries and command normalization.
- **Primary fix:** `c2f116442957e7e42f23108bf5ce50d095704071` — fix: update environment variables to use mounted paths in Job class
- **Pre-fix commit:** `7f0e5bbff1114379b4ab8841511e603676d8d178`
- **Pre-fix buggy behaviour the test should expose:** Job environment variables used local rather than mounted paths, and metadata path setup could use inconsistent remote/mounted terminology.
- **Related commits:** `c2f116442957e7e42f23108bf5ce50d095704071` fix: update environment variables to use mounted paths in Job class; `c4dc8abe3803a1733b624a6c083eb1605d468bfe` fix: rename remote_metadir to mounted_metadir for consistency across job handling; `bd2b463c5558c9848d0541c0c79a9184c9146ab2` fix: replace cloudpathlib with yunpath for path handling consistency (0.8.0)
- **Demonstrated:** `pending`

### `tests/property/test_job_properties.py::test_job_metadata_with_cloud_workdir_preserves_mounted_paths`

- **Invariant:** A cloud workdir keeps cloud SpecPath metadata locations while exposing mounted paths in job environment variables.
- **Primary fix:** `c2f116442957e7e42f23108bf5ce50d095704071` — fix: update environment variables to use mounted paths in Job class
- **Pre-fix commit:** `7f0e5bbff1114379b4ab8841511e603676d8d178`
- **Pre-fix buggy behaviour the test should expose:** When metadir/workdir was a cloud path, environment variables or metadata paths could lose the mounted mapping or use the wrong path type.
- **Related commits:** `c2f116442957e7e42f23108bf5ce50d095704071` fix: update environment variables to use mounted paths in Job class; `06debf1f1b3a5059a60bd08da80d87e3a2e674be` fix: fix when metadir is given as cloud path; `bd2b463c5558c9848d0541c0c79a9184c9146ab2` fix: replace cloudpathlib with yunpath for path handling consistency (0.8.0)
- **Demonstrated:** `pending`

### `tests/property/test_job_properties.py::test_job_status_flush_monotonic_and_atomic`

- **Invariant:** Status flushing is monotonic against the file on disk, updates atomically without leftover temp files, and handles corrupt file contents.
- **Primary fix:** `3e14df95dfc8e5303fa8ba0396e793fa10e0f32e` — fix: review fixes, monotonic status speedup, mount modes, and offline GCS tests (#1)
- **Pre-fix commit:** `d37a1ba3faddbd6b4527a8f377cfa498255def0d`
- **Pre-fix buggy behaviour the test should expose:** A late writer could downgrade a newer on-disk status, or a non-atomic write/temporary file could corrupt or leak status state.
- **Related commits:** `3e14df95dfc8e5303fa8ba0396e793fa10e0f32e` fix: review fixes, monotonic status speedup, mount modes, and offline GCS tests (#1); `e6a9fd74521fb22531d8e1efbb08d44015e84828` fix(gbatch): release blockers, GA cancel, matching signatures, and two status races (#6)
- **Demonstrated:** `pending`

### `tests/property/test_job_properties.py::test_job_rc_missing_or_corrupt_returns_sentinel`

- **Invariant:** Reading a missing, unreadable, or non-integer rc file yields -9 while valid integer values round-trip.
- **Primary fix:** `5cd7b21da74517c86311c69f2c550352563e3bfa` — fix: handle exceptions when reading return code file
- **Pre-fix commit:** `aa9266f1505b6bbba623549f8ac7df9d2a1ee48d`
- **Pre-fix buggy behaviour the test should expose:** Exceptions from reading a missing or corrupt return-code file escaped instead of returning the -9 sentinel.
- **Related commits:** `5cd7b21da74517c86311c69f2c550352563e3bfa` fix: handle exceptions when reading return code file
- **Demonstrated:** `pending`

### `tests/property/test_job_properties.py::test_job_get_status_refresh_skips_io_for_inactive`

- **Invariant:** Refreshing status for inactive jobs returns the cached status without touching the filesystem.
- **Primary fix:** `e6638477f6f590766042ed5dd39e7e6cc7ba45f0` — fix: avoid duplicate job status transition in poller on slow filesystems
- **Pre-fix commit:** `8791b576356bda4cd32d83005fe86e0f8e28d83f`
- **Pre-fix buggy behaviour the test should expose:** get_status(refresh=True) could re-read the status file and cause duplicate transition work even for inactive jobs on slow filesystems.
- **Related commits:** `e6638477f6f590766042ed5dd39e7e6cc7ba45f0` fix: avoid duplicate job status transition in poller on slow filesystems
- **Demonstrated:** `pending`

### `tests/property/test_job_properties.py::test_job_clean_retry_moves_metadata_isolated`

- **Invariant:** Job.clean moves existing metadata into the next retry trial or deletes it without touching unrelated files or other jobs.
- **Primary fix:** `5dd8567cdfc29f96000557efa60a3e9513a87e3d` — fix: correct file path handling in cleanup process of Job class
- **Pre-fix commit:** `9dd3bf954b96e4e83515b0d4581eff832397c964`
- **Pre-fix buggy behaviour the test should expose:** Cleanup passed the wrong path representation when moving metadata files, so retry cleanup could fail to move job files or affect isolation.
- **Related commits:** `5dd8567cdfc29f96000557efa60a3e9513a87e3d` fix: correct file path handling in cleanup process of Job class
- **Demonstrated:** `pending`

### `tests/property/test_mounts_container_xqute.py::test_sanitize_mounts_modes_dedupe_and_validation`

- **Invariant:** sanitize_mounts parses mount modes, deduplicates identical mounts, rejects conflicting modes, and preserves unrelated host mounts.
- **Primary fix:** `3e14df95dfc8e5303fa8ba0396e793fa10e0f32e` — fix: review fixes, monotonic status speedup, mount modes, and offline GCS tests (#1)
- **Pre-fix commit:** `d37a1ba3faddbd6b4527a8f377cfa498255def0d`
- **Pre-fix buggy behaviour the test should expose:** Mount parsing could misread a Windows drive as a mode, duplicate mounts, or fail to reject invalid/conflicting mount specifications.
- **Related commits:** `3e14df95dfc8e5303fa8ba0396e793fa10e0f32e` fix: review fixes, monotonic status speedup, mount modes, and offline GCS tests (#1)
- **Demonstrated:** `pending`

### `tests/property/test_mounts_container_xqute.py::test_container_post_init_idempotent_and_volumes`

- **Invariant:** ContainerScheduler.post_init is idempotent and rebuilds unique mount volumes while preserving docker arguments.
- **Primary fix:** `3e14df95dfc8e5303fa8ba0396e793fa10e0f32e` — fix: review fixes, monotonic status speedup, mount modes, and offline GCS tests (#1)
- **Pre-fix commit:** `d37a1ba3faddbd6b4527a8f377cfa498255def0d`
- **Pre-fix buggy behaviour the test should expose:** Repeated post_init could accumulate duplicate mount volumes or alter prior configuration and docker volume arguments.
- **Related commits:** `3e14df95dfc8e5303fa8ba0396e793fa10e0f32e` fix: review fixes, monotonic status speedup, mount modes, and offline GCS tests (#1)
- **Demonstrated:** `pending`

### `tests/property/test_mounts_container_xqute.py::test_xqute_pause_preserves_pending_wakeup`

- **Invariant:** Xqute._pause consumes a pre-existing wakeup, returns immediately for non-positive durations, and wakes early when woken concurrently.
- **Primary fix:** `b34ad21ee0060d1a144e35833d04d8b7aab1c475` — fix: poll bounded, container subprocess tracking, and _pause wakeup (#10)
- **Pre-fix commit:** `7e98df736cf0d703322e0381e6bb0b67fdeb33ac`
- **Pre-fix buggy behaviour the test should expose:** _pause could miss a wakeup that arrived before waiting, block for the full duration, or mishandle non-positive sleeps and concurrent wakes.
- **Related commits:** `b34ad21ee0060d1a144e35833d04d8b7aab1c475` fix: poll bounded, container subprocess tracking, and _pause wakeup (#10); `8f16eabf7c25b1f6b9a6b3bf8ca1b28da9f21e3b` fix: enhance producer-consumer model with separate polling task and improved cancellation handling
- **Demonstrated:** `pending`

### `tests/property/test_path_and_api.py::test_specpath_never_mounted_is_self_mounted_hashable`

- **Invariant:** A never-mounted SpecPath reports itself as mounted and remains hashable and equal to equivalent paths and derived children.
- **Primary fix:** `bf44841fe1ebcd91dc10c9e5311b9fa84177ea26` — fix: handle never-mounted paths in SpecPath.mounted
- **Pre-fix commit:** `1a8c1154cc9a23107e96bb2ffee191d393303af3`
- **Pre-fix buggy behaviour the test should expose:** Accessing .mounted on a never-mounted SpecPath could return None or fail, breaking hashing/equality and derived path operations.
- **Related commits:** `bf44841fe1ebcd91dc10c9e5311b9fa84177ea26` fix: handle never-mounted paths in SpecPath.mounted; `bd2b463c5558c9848d0541c0c79a9184c9146ab2` fix: replace cloudpathlib with yunpath for path handling consistency (0.8.0)
- **Demonstrated:** `pending`

### `tests/property/test_path_and_api.py::test_cloud_fspath_default_includes_username`

- **Invariant:** The default cloud fspath cache root includes the current username or uid fallback.
- **Primary fix:** `58676068ddc7ce5cb95c7ff35d8d6dc31cd45fd7` — fix: import os and update DEFAULT_CLOUD_FSPATH to include username
- **Pre-fix commit:** `c14d0516407e74869366b7ddc091e0115ada1185`
- **Pre-fix buggy behaviour the test should expose:** DEFAULT_CLOUD_FSPATH used a shared path without a username/uid component (and failed to import os for that construction).
- **Related commits:** `58676068ddc7ce5cb95c7ff35d8d6dc31cd45fd7` fix: import os and update DEFAULT_CLOUD_FSPATH to include username
- **Demonstrated:** `pending`

### `tests/property/test_path_and_api.py::test_public_api_exports_status_and_strategy`

- **Invariant:** xqute exports JobStatus and JobErrorStrategy at package level and lists both in __all__.
- **Primary fix:** `defcfd9c8a71fa972ab352fb7d964ffd765655bd` — fix: update __all__ to include JobStatus and JobErrorStrategy
- **Pre-fix commit:** `318acc122cac6766d873b350742a99debfae976b`
- **Pre-fix buggy behaviour the test should expose:** JobStatus and JobErrorStrategy were missing from __all__, so wildcard/public API expectations did not include them.
- **Related commits:** `defcfd9c8a71fa972ab352fb7d964ffd765655bd` fix: update __all__ to include JobStatus and JobErrorStrategy
- **Demonstrated:** `pending`

### `tests/property/test_schedulers_runtime.py::test_local_job_fails_before_running_predicate`

- **Invariant:** LocalScheduler fails a job before RUNNING exactly when the recorded jid is invalid/dead or its status file is missing or older than RUNNING.
- **Primary fix:** `13bd371f1c81509250e11fb44595b3c5bfcf0991` — fix: fail local jobs whose wrapper dies before writing RUNNING
- **Pre-fix commit:** `e6638477f6f590766042ed5dd39e7e6cc7ba45f0`
- **Pre-fix buggy behaviour the test should expose:** A local job whose wrapper died before writing RUNNING could remain pending instead of being detected and failed.
- **Related commits:** `13bd371f1c81509250e11fb44595b3c5bfcf0991` fix: fail local jobs whose wrapper dies before writing RUNNING
- **Demonstrated:** `pending`

### `tests/property/test_schedulers_runtime.py::test_local_submit_failure_reports_and_cleans_up`

- **Invariant:** An immediate local submit failure raises with index/rc/stderr details, clears process tracking, and leaves no bogus stdout.
- **Primary fix:** `47d89860db5d7938c3e8ee2e9ab256b7e02317a9` — fix: handle immediate job submission failures in local scheduler
- **Pre-fix commit:** `d21f3183424ec04704650310072a23ae409a5b26`
- **Pre-fix buggy behaviour the test should expose:** An immediately failing local submission could be treated as started, leave process state behind, or report an unhelpful error.
- **Related commits:** `47d89860db5d7938c3e8ee2e9ab256b7e02317a9` fix: handle immediate job submission failures in local scheduler; `810ad565829a0bd8ef05c8c552e9cac8c7000646` fix: improve error handling and messaging in LocalScheduler; `ddaf3ecc8173accd29d320b227e925f38773a0ae` fix: improve error messaging for job submission failures in LocalScheduler; `0b15ca0e65a88f36516aca3f8370dedf0f08e422` fix: improve job submission handling in LocalScheduler; `7f50cf16359977f150c3d2e015d7708fb3df473f` fix: fix job submission in LocalScheduler and ContainerScheduler; `3f607d3a43c8f78aa3e877f7c3e16cf7105fb95c` fix: fix proc being recycled too soon to start the real job for local_scheduler; `5214d58b09938d5fad066d9c97ca9346f4fd4702` fix: fix real command not run for local scheduler for python < 3.12; `1ed02da1d2b9c15a1776114c85334cacf6c559d7` fix: update job submission logic to handle mounted script paths and job status checks
- **Demonstrated:** `pending`

### `tests/property/test_schedulers_runtime.py::test_local_cleanup_keeps_running_child_and_closes_exited`

- **Invariant:** LocalScheduler cleanup closes only exited child transports, forgets all processes, and leaves still-running children open.
- **Primary fix:** `7403d151cf8bb08e68c5e73f850104e9aaa1ec81` — fix: close subprocess transports before loop teardown (#4)
- **Pre-fix commit:** `9914d0c79f008003d86ce8d9acaa3d7bb8a83942`
- **Pre-fix buggy behaviour the test should expose:** Cleanup could close a still-running child process or fail to close exited subprocess transports before loop teardown.
- **Related commits:** `7403d151cf8bb08e68c5e73f850104e9aaa1ec81` fix: close subprocess transports before loop teardown (#4)
- **Demonstrated:** `pending`

### `tests/property/test_schedulers_runtime.py::test_container_submit_tracks_process_and_closes_on_exit`

- **Invariant:** ContainerScheduler tracks submitted subprocesses and closes their transports when they exit, cleaning up watchers.
- **Primary fix:** `b34ad21ee0060d1a144e35833d04d8b7aab1c475` — fix: poll bounded, container subprocess tracking, and _pause wakeup (#10)
- **Pre-fix commit:** `7e98df736cf0d703322e0381e6bb0b67fdeb33ac`
- **Pre-fix buggy behaviour the test should expose:** Container subprocesses were not tracked/closed on exit, leaving transport resources or watcher tasks behind.
- **Related commits:** `b34ad21ee0060d1a144e35833d04d8b7aab1c475` fix: poll bounded, container subprocess tracking, and _pause wakeup (#10)
- **Demonstrated:** `pending`

### `tests/property/test_schedulers_runtime.py::test_ssh_job_is_running_handles_invalid_or_foreign_jid`

- **Invariant:** SshScheduler.job_is_running returns False for missing, malformed, or foreign jids without raising and strips valid pids before delegating.
- **Primary fix:** `9dd3bf954b96e4e83515b0d4581eff832397c964` — fix: fix error when jid file was generated by a different scheduler from previous run for SshScheduler
- **Pre-fix commit:** `088557868e005dbd34a70cbcdbd0dcb26254fa6d`
- **Pre-fix buggy behaviour the test should expose:** A jid produced by a different scheduler or a malformed/missing jid raised during status checks instead of being treated as not running.
- **Related commits:** `9dd3bf954b96e4e83515b0d4581eff832397c964` fix: fix error when jid file was generated by a different scheduler from previous run for SshScheduler; `474c8e4dda8000ca0d8be44cea37f4d7d67d48c2` fix: update job submission format and improve error handling in SSH scheduler; `10b76bddc2b6f6e607a985640a5a0e01ec37dfb2` 🐛 Fix ssh scheduler; `5207839e19300dbcfd1fb1ce850557cb624087d9` ✅ Fix tests for ssh scheduler
- **Demonstrated:** `pending`

### `tests/property/test_schedulers_runtime.py::test_ssh_client_connect_uses_control_master_auto`

- **Invariant:** SSH client connects with ControlMaster auto/ControlPath/ControlPersist and reuses the existing control socket without respawning.
- **Primary fix:** `442e501cdeb6e528b0e56e42fb8f2a60d2850603` — fix: update SSH control master option to 'auto' for improved connection handling
- **Pre-fix commit:** `5dd8567cdfc29f96000557efa60a3e9513a87e3d`
- **Pre-fix buggy behaviour the test should expose:** The SSH control-master option used a value that did not manage connections as intended, or reconnect handling failed to reuse the control socket.
- **Related commits:** `442e501cdeb6e528b0e56e42fb8f2a60d2850603` fix: update SSH control master option to 'auto' for improved connection handling; `87b95a2a4fc0c538d707f54ccef8868d5629c60f` fix: replace stdout and stderr reading with communicate for better handling
- **Demonstrated:** `pending`

### `tests/property/test_wrapper_and_scheduler.py::test_job_wrapper_template_order_and_rc_propagation`

- **Invariant:** The job wrapper template orders trap/cleanup before prescript and command, propagates rc, avoids set -e/sync, updates stdout atomically, and quotes paths/envs.
- **Primary fix:** `1603d8dd525f597751a46f63c086cbae7b8e20be` — fix: reorder prescript placement in job command wrapper to make sure failure is captured from prescript
- **Pre-fix commit:** `c38277ee8090e60453a426bca4d3921be1973f83`
- **Pre-fix buggy behaviour the test should expose:** Prescript failures were not captured because prescript ran outside the trap/cleanup ordering, and wrapper formatting/rc/sync/atomic-output handling had regressions.
- **Related commits:** `1603d8dd525f597751a46f63c086cbae7b8e20be` fix: reorder prescript placement in job command wrapper to make sure failure is captured from prescript; `ab32acaa4e4f8c57cf3d1428ffaac828a525ff56` Fix wrapped script not exit with correct rc; `7144f319944d4a947789120eac23d1cb00f917a8` fix: remove unnecessary sync command, which causes hanging sometimes,  from job cleanup in job script wrapper template; `36efc763c0b69e8cd1715e56908526da2c3244f6` fix: create stdout and stderr files when job starts; `ac307fc425547b28fbbe1f173ee2f8d7e1a15bde` fix: use -f flag in mv command to prevent errors when moving files; `16b1ad331c4ef30c9f4f9e4567ad611052258a13` fix: add space holder file management in case job has stuffed whole disk; `6600eba960a2bb5d36484092f8bc8ea9e74a5747` fix: remove -e in script wrapper template; `c0df24728e36c7943680fe985527b8ebd8b04723` chore: fix a typo in the job cmd wrapper template
- **Demonstrated:** `pending`

### `tests/property/test_wrapper_and_scheduler.py::test_jobcmd_plugin_hooks_receive_job`

- **Invariant:** on_jobcmd_init/prep/end plugin hooks receive the live Job object and their outputs are incorporated in the command flow.
- **Primary fix:** `a30e87f4ed53ab299e09a3ed3e8371523279c04d` — fix: fix job not passed to jobcmd plugin hooks
- **Pre-fix commit:** `ec88cb255c73def576c32e782fed5db16920a802`
- **Pre-fix buggy behaviour the test should expose:** Jobcmd plugin hooks were called without the Job object, so plugins could not inspect or modify job context correctly.
- **Related commits:** `a30e87f4ed53ab299e09a3ed3e8371523279c04d` fix: fix job not passed to jobcmd plugin hooks
- **Demonstrated:** `pending`

### `tests/property/test_wrapper_and_scheduler.py::test_retry_job_requeues_with_hook_and_cleans_metadata`

- **Invariant:** retry_job increments trial count, moves metadata to the retry trial directory, transitions to QUEUED, fires the queued hook, and resubmits.
- **Primary fix:** `46b39a0d3ceb7da11a7131d2152b97c937d7d70f` — fix: update job status transition to QUEUED and trigger job queued hook
- **Pre-fix commit:** `06e89bf22089981b10c3bc778e2cba79e3dcb991`
- **Pre-fix buggy behaviour the test should expose:** A retry transitioned through a retrying state without setting QUEUED or triggering the on_job_queued hook before resubmission.
- **Related commits:** `46b39a0d3ceb7da11a7131d2152b97c937d7d70f` fix: update job status transition to QUEUED and trigger job queued hook
- **Demonstrated:** `pending`

### `tests/property/test_wrapper_and_scheduler.py::test_submit_failure_marks_failed_logs_and_writes_traceback`

- **Invariant:** Submission failure marks the job FAILED with rc -2, persists a traceback to stderr, and logs one error naming the scheduler failure and stderr path.
- **Primary fix:** `f2cc7b85bf407ee7c6cdfa1c49828331eb142379` — fix(scheduler): log job submission failures instead of failing silently (#8)
- **Pre-fix commit:** `81d36dd7238b22065c99febcf0f0c25c6ede2a34`
- **Pre-fix buggy behaviour the test should expose:** Submission failures could fail silently without marking the job FAILED/logging, or wrote the failure traceback without awaiting the async write.
- **Related commits:** `f2cc7b85bf407ee7c6cdfa1c49828331eb142379` fix(scheduler): log job submission failures instead of failing silently (#8); `1a2e85c144ecad6d84ac08a7d9f1d1bf067016ad` fix: use await for asynchronous file write in job failure handling
- **Demonstrated:** `pending`

### `tests/property/test_wrapper_and_scheduler.py::test_kill_running_jobs_continues_after_one_failure`

- **Invariant:** kill_running_jobs continues killing remaining active jobs after an individual job raises, leaving inactive jobs untouched and logging a warning.
- **Primary fix:** `e6a9fd74521fb22531d8e1efbb08d44015e84828` — fix(gbatch): release blockers, GA cancel, matching signatures, and two status races (#6)
- **Pre-fix commit:** `6535163f8010cae3f7e773ddc262a4a810b79c6c`
- **Pre-fix buggy behaviour the test should expose:** One job raising during kill_running_jobs could abort the loop and leave the remaining active jobs un-killed.
- **Related commits:** `e6a9fd74521fb22531d8e1efbb08d44015e84828` fix(gbatch): release blockers, GA cancel, matching signatures, and two status races (#6)
- **Demonstrated:** `pending`

### `tests/property/test_wrapper_and_scheduler.py::test_check_job_done_forced_failure_reports_terminal`

- **Invariant:** A forced job failure reports done with FAILED status and rc -3 from initial SUBMITTED/RUNNING states.
- **Primary fix:** `373dcaf7ca004128ff605a0df26bcb7dbe530269` — fix: report terminal status after forced failure; isolate timeout test workdirs
- **Pre-fix commit:** `d9529cf409568ebfed1aa2f8f70f4252752a6388`
- **Pre-fix buggy behaviour the test should expose:** After forcing a failed job terminal, the scheduler returned done without updating the local terminal status, and jid cleanup on cloud paths could fail.
- **Related commits:** `373dcaf7ca004128ff605a0df26bcb7dbe530269` fix: report terminal status after forced failure; isolate timeout test workdirs; `aa1d7e27395a0704625bf661783ad295cfc3a43e` fix: update job status to FINISHED upon completion; `65de9f8164138d65fd8daf4abf7702ff9be3c4a2` fix: handle exceptions for jid file unlinking on cloud paths; `4f01971dc1da536e2e6d40dd7181030ca66a9a78` fix: make sure remove_jid_after_done works in all cases for cloud jib files
- **Demonstrated:** `pending`

### `tests/property/test_wrapper_and_scheduler.py::test_check_job_done_running_false_negative_guarded_by_rc`

- **Invariant:** A RUNNING job reporting not-running is only failed when its rc file is still absent after the liveness check, preventing a race-induced false negative.
- **Primary fix:** `ae6952c0655761e5a4a00bffb9b92b6c188d206d` — fix: improve job polling logic to prevent false negatives in job status
- **Pre-fix commit:** `12cc2744912bf582a148ceeb81cf1675616dc2d6`
- **Pre-fix buggy behaviour the test should expose:** The rc-file guard was evaluated before the slower liveness check, so an rc file written during that check was missed and a running job was falsely failed.
- **Related commits:** `ae6952c0655761e5a4a00bffb9b92b6c188d206d` fix: improve job polling logic to prevent false negatives in job status
- **Demonstrated:** `pending`

### `tests/property/test_wrapper_and_scheduler.py::test_slurm_cwd_option_conditional`

- **Invariant:** Slurm wrapper scripts use /bin/bash, include a hash-based job name, and emit a chdir directive only when cwd is defined without mutating config.
- **Primary fix:** `8927f661b8f072726b7cfef34f77fd51d34fdb3b` — fix: conditionally set job chdir option if cwd is defined
- **Pre-fix commit:** `16576890b7830ad17d3a10ae91f3cc8f649fbda9`
- **Pre-fix buggy behaviour the test should expose:** The Slurm submit script always emitted a chdir option even when cwd was undefined, producing an invalid directive.
- **Related commits:** `8927f661b8f072726b7cfef34f77fd51d34fdb3b` fix: conditionally set job chdir option if cwd is defined
- **Demonstrated:** `pending`

## Commits

| SHA | Date | Module | Subject | Test / Reason |
| --- | --- | --- | --- | --- |
| `6cd65107f16b9874b368d82ba47f4644131313fe` | 2026-12-06 | `xqute/scheduler.py` | fix(gbatch): bound and scope polling to active jobs (#11) | `tests/property/test_gbatch.py::test_gbatch_prefetch_scope_and_cadence` |
| `cc87c533cd84cb67f8f1a9a4ddf75702e97514b5` | 2026-12-06 | `xqute/schedulers/gbatch_cli.py` | fix(gbatch): recognise the real "was not found" message for absent jobs | `tests/property/test_gbatch.py::test_gbatch_cli_not_found_vs_access_failure` |
| `b34ad21ee0060d1a144e35833d04d8b7aab1c475` | 2026-12-05 | `xqute/schedulers/container_scheduler.py` | fix: poll bounded, container subprocess tracking, and _pause wakeup (#10) | `tests/property/test_gbatch.py::test_gbatch_consecutive_status_failure_bound_and_reset` |
| `7e98df736cf0d703322e0381e6bb0b67fdeb33ac` | 2026-12-05 | `xqute/__init__.py` | feat: fall back to the gcloud CLI when ADC is unavailable and verify the gcloud CLI before falling back to it (#9) | `tests/property/test_gbatch.py::test_gbatch_transport_resolution_fallback_and_verification` |
| `2f338f9e07fb371d28ee4e4ae9903da0802a7ab5` | 2026-12-04 | `xqute/schedulers/gbatch_scheduler.py` | fix(gbatch): resolve the Batch transport lazily so post_init subclasses work | `tests/property/test_gbatch.py::test_gbatch_lazy_client_resolution_when_post_init_skipped` |
| `f2cc7b85bf407ee7c6cdfa1c49828331eb142379` | 2026-12-04 | `xqute/scheduler.py` | fix(scheduler): log job submission failures instead of failing silently (#8) | `tests/property/test_wrapper_and_scheduler.py::test_submit_failure_marks_failed_logs_and_writes_traceback` |
| `81d36dd7238b22065c99febcf0f0c25c6ede2a34` | 2026-12-02 | `xqute/__init__.py` | 2.3.0 (#7) | Not mapped: Release version bump only (2.3.0); no runtime behaviour change. |
| `e6a9fd74521fb22531d8e1efbb08d44015e84828` | 2026-12-02 | `xqute/schedulers/gbatch_scheduler.py` | fix(gbatch): release blockers, GA cancel, matching signatures, and two status races (#6) | `tests/property/test_gbatch.py::test_gbatch_cleanup_reuses_client_across_runs` |
| `6535163f8010cae3f7e773ddc262a4a810b79c6c` | 2026-12-02 | `xqute/schedulers/batch_api.py` | refactor(gbatch): unify the REST and CLI transports behind one interface (#5) | `tests/property/test_gbatch.py::test_gbatch_cli_command_argv_shapes` |
| `7403d151cf8bb08e68c5e73f850104e9aaa1ec81` | 2026-12-02 | `xqute/schedulers/container_scheduler.py` | fix: close subprocess transports before loop teardown (#4) | `tests/property/test_schedulers_runtime.py::test_local_cleanup_keeps_running_child_and_closes_exited` |
| `9914d0c79f008003d86ce8d9acaa3d7bb8a83942` | 2026-12-02 | `xqute/schedulers/gbatch_scheduler.py` | refactor: resolve gbatch REST vs CLI transport once in post_init (#3) | `tests/property/test_gbatch.py::test_gbatch_transport_resolution_fallback_and_verification` |
| `e186ddbf0612cad5cbb9e72edd6433608d040f1c` | 2026-12-02 | `xqute/schedulers/gbatch_scheduler.py` | perf(gbatch): one status query per sweep instead of one per job and add direct Cloud Batch v1 REST transport to GbatchScheduler(#2) | `tests/property/test_gbatch.py::test_gbatch_prefetch_scope_and_cadence` |
| `373dcaf7ca004128ff605a0df26bcb7dbe530269` | 2026-12-01 | `xqute/scheduler.py` | fix: report terminal status after forced failure; isolate timeout test workdirs | `tests/property/test_wrapper_and_scheduler.py::test_check_job_done_forced_failure_reports_terminal` |
| `3e14df95dfc8e5303fa8ba0396e793fa10e0f32e` | 2026-12-01 | `setup.py` | fix: review fixes, monotonic status speedup, mount modes, and offline GCS tests (#1) | `tests/property/test_mounts_container_xqute.py::test_sanitize_mounts_modes_dedupe_and_validation` |
| `058c504b783fe13587df21a94b9bc85d3706fb65` | 2026-10-09 | `-` | fix(tests): add mock_bin_path to ContainerScheduler tests for improved isolation | Not mapped: Tests-only change (adds mock_bin_path fixture for ContainerScheduler test isolation); no library runtime change. |
| `bf44841fe1ebcd91dc10c9e5311b9fa84177ea26` | 2026-10-09 | `xqute/path.py` | fix: handle never-mounted paths in SpecPath.mounted | `tests/property/test_path_and_api.py::test_specpath_never_mounted_is_self_mounted_hashable` |
| `ac307fc425547b28fbbe1f173ee2f8d7e1a15bde` | 2026-08-05 | `xqute/defaults.py` | fix: use -f flag in mv command to prevent errors when moving files | `tests/property/test_wrapper_and_scheduler.py::test_job_wrapper_template_order_and_rc_propagation` |
| `2932b27fdd2fce717cb3c0fc4bcedc7cb994aff4` | 2026-08-05 | `-` | fix: add ctrl_dir to SshScheduler server configuration in tests | Not mapped: Tests-only change (adds ctrl_dir to SSH server test configuration); no library runtime change. |
| `f216003e62aade1206faabb9e7998871fc4073be` | 2026-08-05 | `xqute/path.py` | style: fix pyright/pylance errors | Not mapped: Static typing/style cleanup for pyright/pylance only; no runtime behaviour change. |
| `13bd371f1c81509250e11fb44595b3c5bfcf0991` | 2026-08-04 | `xqute/schedulers/local_scheduler.py` | fix: fail local jobs whose wrapper dies before writing RUNNING | `tests/property/test_schedulers_runtime.py::test_local_job_fails_before_running_predicate` |
| `e6638477f6f590766042ed5dd39e7e6cc7ba45f0` | 2026-08-04 | `xqute/job.py` | fix: avoid duplicate job status transition in poller on slow filesystems | `tests/property/test_job_properties.py::test_job_get_status_refresh_skips_io_for_inactive` |
| `c2f116442957e7e42f23108bf5ce50d095704071` | 2026-08-04 | `xqute/job.py` | fix: update environment variables to use mounted paths in Job class | `tests/property/test_job_properties.py::test_job_env_uses_mounted_paths_and_metadata` |
| `0461ec0f744d7a889f060f97bf106f7ce34788bb` | 2026-07-23 | `xqute/schedulers/gbatch_scheduler.py` | fix: ensure entrypoint is set for container in GbatchScheduler | `tests/property/test_gbatch.py::test_gbatch_container_commands_include_entrypoint_and_script` |
| `16b1ad331c4ef30c9f4f9e4567ad611052258a13` | 2026-07-13 | `xqute/defaults.py` | fix: add space holder file management in case job has stuffed whole disk | `tests/property/test_wrapper_and_scheduler.py::test_job_wrapper_template_order_and_rc_propagation` |
| `87b95a2a4fc0c538d707f54ccef8868d5629c60f` | 2026-04-30 | `xqute/defaults.py` | fix: replace stdout and stderr reading with communicate for better handling | `tests/property/test_schedulers_runtime.py::test_ssh_client_connect_uses_control_master_auto` |
| `a14bb0b5694986ffd2cd5779093ca0d5e99e459a` | 2026-04-30 | `xqute/schedulers/ssh_scheduler/scheduler.py` | fix: replace print statement with logger for job status check | Not mapped: Logging-only change replacing a print with logger for the SSH job status check; no functional invariant change. |
| `8927f661b8f072726b7cfef34f77fd51d34fdb3b` | 2026-04-30 | `xqute/schedulers/slurm_scheduler.py` | fix: conditionally set job chdir option if cwd is defined | `tests/property/test_wrapper_and_scheduler.py::test_slurm_cwd_option_conditional` |
| `16576890b7830ad17d3a10ae91f3cc8f649fbda9` | 2026-04-30 | `xqute/schedulers/gbatch_scheduler.py` | fix: handle potential None match in job status retrieval | `tests/property/test_gbatch.py::test_gbatch_cli_not_found_vs_access_failure` |
| `defcfd9c8a71fa972ab352fb7d964ffd765655bd` | 2026-04-16 | `xqute/__init__.py` | fix: update __all__ to include JobStatus and JobErrorStrategy | `tests/property/test_path_and_api.py::test_public_api_exports_status_and_strategy` |
| `5cd7b21da74517c86311c69f2c550352563e3bfa` | 2026-03-27 | `xqute/job.py` | fix: handle exceptions when reading return code file | `tests/property/test_job_properties.py::test_job_rc_missing_or_corrupt_returns_sentinel` |
| `ae6952c0655761e5a4a00bffb9b92b6c188d206d` | 2026-03-17 | `xqute/scheduler.py` | fix: improve job polling logic to prevent false negatives in job status | `tests/property/test_wrapper_and_scheduler.py::test_check_job_done_running_false_negative_guarded_by_rc` |
| `1a2e85c144ecad6d84ac08a7d9f1d1bf067016ad` | 2026-03-02 | `xqute/scheduler.py` | fix: use await for asynchronous file write in job failure handling | `tests/property/test_wrapper_and_scheduler.py::test_submit_failure_marks_failed_logs_and_writes_traceback` |
| `58676068ddc7ce5cb95c7ff35d8d6dc31cd45fd7` | 2026-01-16 | `xqute/defaults.py` | fix: import os and update DEFAULT_CLOUD_FSPATH to include username | `tests/property/test_path_and_api.py::test_cloud_fspath_default_includes_username` |
| `8cffd60bc199354ec77c0050c10cbc251844c419` | 2026-01-03 | `xqute/schedulers/gbatch_scheduler.py` | fix: return SpecPath for configuration file in GbatchScheduler | `tests/property/test_gbatch.py::test_gbatch_container_commands_include_entrypoint_and_script` |
| `46b39a0d3ceb7da11a7131d2152b97c937d7d70f` | 2025-12-29 | `xqute/scheduler.py` | fix: update job status transition to QUEUED and trigger job queued hook | `tests/property/test_wrapper_and_scheduler.py::test_retry_job_requeues_with_hook_and_cleans_metadata` |
| `06debf1f1b3a5059a60bd08da80d87e3a2e674be` | 2025-12-28 | `xqute/defaults.py` | fix: fix when metadir is given as cloud path | `tests/property/test_job_properties.py::test_job_metadata_with_cloud_workdir_preserves_mounted_paths` |
| `ffe6e082f8288d9bb7a8676def7e89d7887dff56` | 2025-12-15 | `xqute/scheduler.py` | fix: update shutdown cancellation method in CancelShutdownPlugin | Not mapped: Cancellation-path debug-log removal and explanatory comment only; no functional runtime change. |
| `8f16eabf7c25b1f6b9a6b3bf8ca1b28da9f21e3b` | 2025-12-15 | `xqute/scheduler.py` | fix: enhance producer-consumer model with separate polling task and improved cancellation handling | `tests/property/test_mounts_container_xqute.py::test_xqute_pause_preserves_pending_wakeup` |
| `e797974afd6a4b02df6d9003c265292bb0587bae` | 2025-12-13 | `xqute/xqute.py` | fix: move completion log message to the end of run_until_complete method | Not mapped: Logging-only ordering change moving the completion log message to the end of run_until_complete. |
| `aa1d7e27395a0704625bf661783ad295cfc3a43e` | 2025-12-13 | `xqute/scheduler.py` | fix: update job status to FINISHED upon completion | `tests/property/test_wrapper_and_scheduler.py::test_check_job_done_forced_failure_reports_terminal` |
| `e8e559a39579ec9915a9a75226d7c42b81832d35` | 2025-12-13 | `xqute/xqute.py` | fix: increase sleep duration when hitting max forks to reduce polling overhead | Not mapped: Performance tuning only: increases the sleep interval when at max forks; no correctness invariant change. |
| `1603d8dd525f597751a46f63c086cbae7b8e20be` | 2025-09-25 | `xqute/defaults.py` | fix: reorder prescript placement in job command wrapper to make sure failure is captured from prescript | `tests/property/test_wrapper_and_scheduler.py::test_job_wrapper_template_order_and_rc_propagation` |
| `0b15ca0e65a88f36516aca3f8370dedf0f08e422` | 2025-08-28 | `xqute/schedulers/local_scheduler.py` | fix: improve job submission handling in LocalScheduler | `tests/property/test_schedulers_runtime.py::test_local_submit_failure_reports_and_cleans_up` |
| `7f50cf16359977f150c3d2e015d7708fb3df473f` | 2025-08-27 | `xqute/schedulers/container_scheduler.py` | fix: fix job submission in LocalScheduler and ContainerScheduler | `tests/property/test_schedulers_runtime.py::test_local_submit_failure_reports_and_cleans_up` |
| `8ff088bcd9a9b7f2ec785df741234f812d1db233` | 2025-08-08 | `xqute/schedulers/gbatch_scheduler.py` | fix(gbatch_scheduler): update email label handling | `tests/property/test_gbatch.py::test_gbatch_service_account_labels_are_bounded` |
| `7f336dae071e6c20c7e09b5f66173cedaf6e0531` | 2025-08-08 | `xqute/schedulers/gbatch_scheduler.py` | fix(gbatch_scheduler): fix email/user label length limits | `tests/property/test_gbatch.py::test_gbatch_service_account_labels_are_bounded` |
| `7144f319944d4a947789120eac23d1cb00f917a8` | 2025-07-23 | `xqute/defaults.py` | fix: remove unnecessary sync command, which causes hanging sometimes,  from job cleanup in job script wrapper template | `tests/property/test_wrapper_and_scheduler.py::test_job_wrapper_template_order_and_rc_propagation` |
| `9cca1d978ffd123d9b994166130fa3af13aa97ae` | 2025-02-26 | `xqute/schedulers/local_scheduler.py` | style: fix type annotations (checked by mypy) | Not mapped: Static type-annotation cleanup checked by mypy only; no runtime behaviour change. |
| `1ed02da1d2b9c15a1776114c85334cacf6c559d7` | 2025-02-26 | `xqute/schedulers/gbatch_scheduler.py` | fix: update job submission logic to handle mounted script paths and job status checks | `tests/property/test_schedulers_runtime.py::test_local_submit_failure_reports_and_cleans_up` |
| `65de9f8164138d65fd8daf4abf7702ff9be3c4a2` | 2025-02-25 | `xqute/scheduler.py` | fix: handle exceptions for jid file unlinking on cloud paths | `tests/property/test_wrapper_and_scheduler.py::test_check_job_done_forced_failure_reports_terminal` |
| `31cb8aca713a50d5a33896da514fe8dde387f838` | 2025-02-25 | `xqute/utils.py` | fix: update _Path class to use platform-specific path types for python3.12- | Not mapped: Python-version-specific path typing alias change (_Path); superseded by the later path refactor and no current behavioural invariant. |
| `4f01971dc1da536e2e6d40dd7181030ca66a9a78` | 2025-02-25 | `xqute/scheduler.py` | fix: make sure remove_jid_after_done works in all cases for cloud jib files | `tests/property/test_wrapper_and_scheduler.py::test_check_job_done_forced_failure_reports_terminal` |
| `bd2b463c5558c9848d0541c0c79a9184c9146ab2` | 2025-02-24 | `xqute/job.py` | fix: replace cloudpathlib with yunpath for path handling consistency (0.8.0) | `tests/property/test_path_and_api.py::test_specpath_never_mounted_is_self_mounted_hashable` |
| `c4dc8abe3803a1733b624a6c083eb1605d468bfe` | 2025-02-22 | `xqute/defaults.py` | fix: rename remote_metadir to mounted_metadir for consistency across job handling | `tests/property/test_job_properties.py::test_job_env_uses_mounted_paths_and_metadata` |
| `77c6e339eee94733a6159787cd8f9f8ad4bdd86d` | 2025-02-22 | `xqute/schedulers/gbatch_scheduler.py` | fix: update job instantiation to use job_class in GbatchScheduler | `tests/property/test_gbatch.py::test_gbatch_container_commands_include_entrypoint_and_script` |
| `2d1e7ac95eb5ba040ad967f99adab8bbcc226839` | 2025-02-22 | `xqute/schedulers/gbatch_scheduler.py` | fix: update job ID assignment in GbatchScheduler and improve job name handling | `tests/property/test_gbatch.py::test_gbatch_container_commands_include_entrypoint_and_script` |
| `279b6b013b975273558910b1471ad01b53edcd78` | 2025-02-21 | `-` | fix: disable build dependency for deploy job in GitHub Actions | Not mapped: Build/CI configuration change for the deploy GitHub Actions job only; no runtime code touched. |
| `8bd9aedba56cca91574da9df5a4f4dd2f09bd797` | 2025-02-21 | `-` | fix: prevent builds from running on tag references | Not mapped: CI configuration change preventing builds on tag references only; no runtime code touched. |
| `6600eba960a2bb5d36484092f8bc8ea9e74a5747` | 2025-02-21 | `xqute/defaults.py` | fix: remove -e in script wrapper template | `tests/property/test_wrapper_and_scheduler.py::test_job_wrapper_template_order_and_rc_propagation` |
| `a30e87f4ed53ab299e09a3ed3e8371523279c04d` | 2025-02-20 | `xqute/defaults.py` | fix: fix job not passed to jobcmd plugin hooks | `tests/property/test_wrapper_and_scheduler.py::test_jobcmd_plugin_hooks_receive_job` |
| `ec88cb255c73def576c32e782fed5db16920a802` | 2025-02-20 | `xqute/job.py` | style: fix type annotations and add py.typed | Not mapped: Static type-annotation cleanup and py.typed marker only; no runtime behaviour change. |
| `df7281021188886202ed50831bf196f200b20384` | 2025-01-30 | `xqute/__main__.py` | test: fix tests for refactoring | Not mapped: Test-suite fix accompanying an internal refactor across modules; no single distinct bug-fix runtime invariant is isolated by this commit. |
| `a1139085dba3f270dd00e10804e4822710c06701` | 2025-01-29 | `xqute/scheduler.py` | fix: correct pragma comment for code coverage exclusion in job killing logic | Not mapped: Coverage pragma comment correction in job-killing logic only; no runtime behaviour change. |
| `285aebf001c422685940b155e628c71161aa5f93` | 2025-01-29 | `-` | fix: update build workflow to install optional google-cloud-storage dependency and remove Google credentials setup | Not mapped: Build workflow configuration change (install optional dependency, remove credential setup) only; no runtime code touched. |
| `442e501cdeb6e528b0e56e42fb8f2a60d2850603` | 2025-01-22 | `xqute/schedulers/ssh_scheduler/client.py` | fix: update SSH control master option to 'auto' for improved connection handling | `tests/property/test_schedulers_runtime.py::test_ssh_client_connect_uses_control_master_auto` |
| `5dd8567cdfc29f96000557efa60a3e9513a87e3d` | 2025-01-21 | `xqute/job.py` | fix: correct file path handling in cleanup process of Job class | `tests/property/test_job_properties.py::test_job_clean_retry_moves_metadata_isolated` |
| `9dd3bf954b96e4e83515b0d4581eff832397c964` | 2025-01-21 | `xqute/schedulers/ssh_scheduler/scheduler.py` | fix: fix error when jid file was generated by a different scheduler from previous run for SshScheduler | `tests/property/test_schedulers_runtime.py::test_ssh_job_is_running_handles_invalid_or_foreign_jid` |
| `474c8e4dda8000ca0d8be44cea37f4d7d67d48c2` | 2025-01-21 | `xqute/scheduler.py` | fix: update job submission format and improve error handling in SSH scheduler | `tests/property/test_schedulers_runtime.py::test_ssh_job_is_running_handles_invalid_or_foreign_jid` |
| `ddaf3ecc8173accd29d320b227e925f38773a0ae` | 2025-01-21 | `xqute/schedulers/local_scheduler.py` | fix: improve error messaging for job submission failures in LocalScheduler | `tests/property/test_schedulers_runtime.py::test_local_submit_failure_reports_and_cleans_up` |
| `810ad565829a0bd8ef05c8c552e9cac8c7000646` | 2025-01-21 | `xqute/schedulers/local_scheduler.py` | fix: improve error handling and messaging in LocalScheduler | `tests/property/test_schedulers_runtime.py::test_local_submit_failure_reports_and_cleans_up` |
| `47d89860db5d7938c3e8ee2e9ab256b7e02317a9` | 2025-01-17 | `xqute/schedulers/local_scheduler.py` | fix: handle immediate job submission failures in local scheduler | `tests/property/test_schedulers_runtime.py::test_local_submit_failure_reports_and_cleans_up` |
| `1af4f3792f0c219420b1dd58c7269cc0f5904b04` | 2024-08-16 | `xqute/job.py` | fix: set a default when no cmd is given for a job | Not mapped: Superseded: current Job requires cmd; the old default-cmd behaviour no longer exists in the current code. |
| `3f607d3a43c8f78aa3e877f7c3e16cf7105fb95c` | 2024-08-03 | `xqute/defaults.py` | fix: fix proc being recycled too soon to start the real job for local_scheduler | `tests/property/test_schedulers_runtime.py::test_local_submit_failure_reports_and_cleans_up` |
| `c0df24728e36c7943680fe985527b8ebd8b04723` | 2024-07-31 | `xqute/defaults.py` | chore: fix a typo in the job cmd wrapper template | `tests/property/test_wrapper_and_scheduler.py::test_job_wrapper_template_order_and_rc_propagation` |
| `36efc763c0b69e8cd1715e56908526da2c3244f6` | 2024-07-31 | `xqute/defaults.py` | fix: create stdout and stderr files when job starts | `tests/property/test_wrapper_and_scheduler.py::test_job_wrapper_template_order_and_rc_propagation` |
| `5214d58b09938d5fad066d9c97ca9346f4fd4702` | 2024-07-31 | `xqute/defaults.py` | fix: fix real command not run for local scheduler for python < 3.12 | `tests/property/test_schedulers_runtime.py::test_local_submit_failure_reports_and_cleans_up` |
| `fa005ea92016c89011248f6f1661c91116e907bc` | 2024-07-30 | `xqute/schedulers/local_scheduler.py` | style: fix styles | Not mapped: Static style/formatting cleanup only; no runtime behaviour change. |
| `ab32acaa4e4f8c57cf3d1428ffaac828a525ff56` | 2023-06-16 | `xqute/defaults.py` | Fix wrapped script not exit with correct rc | `tests/property/test_wrapper_and_scheduler.py::test_job_wrapper_template_order_and_rc_propagation` |
| `5207839e19300dbcfd1fb1ce850557cb624087d9` | 2023-04-12 | `xqute/schedulers/ssh_scheduler/__init__.py` | ✅ Fix tests for ssh scheduler | `tests/property/test_schedulers_runtime.py::test_ssh_job_is_running_handles_invalid_or_foreign_jid` |
| `10b76bddc2b6f6e607a985640a5a0e01ec37dfb2` | 2023-04-12 | `xqute/scheduler.py` | 🐛 Fix ssh scheduler | `tests/property/test_schedulers_runtime.py::test_ssh_job_is_running_handles_invalid_or_foreign_jid` |
| `89a09a84c93efda53f976966386ac4b5f949cf2a` | 2023-04-12 | `xqute/defaults.py` | 🚨 Fix linting issues | Not mapped: Linting/static analysis cleanup only; no runtime behaviour change. |
| `8dfc390853e3b4da69860ab27a3575af7aa11e35` | 2023-04-11 | `-` | 💚 Fix CI config | Not mapped: CI configuration fix only; no runtime code touched. |
| `2980e4c9f97d631b8038ac67f7cf84ba9e608e44` | 2023-02-16 | `-` | 📌 Fix aiopath dep for different python versions | Not mapped: Dependency pinning for aiopath across Python versions/CI only; no runtime behaviour change. |
| `7b82f1431775ab17a217fcdbafc61e9f4767176f` | 2023-02-16 | `-` | 💚 Fix action version in CI | Not mapped: GitHub Actions version update in CI only; no runtime code touched. |

## Pre-fix verification (parent run)

Each test's `pre_fix_commit` was checked out in a temporary git worktree, `tests/property/` was copied there, and the test was run with the repository venv (`PYTHONPATH=<worktree>`). "failed" = an assertion failed on pre-fix code; "errored" = collection/import error because a symbol or API used by the test did not exist yet at the pre-fix commit. Raw results: `tests/property/verification.json`.

| test nodeid | pre-fix commit | result at pre-fix | observed |
|---|---|---|---|
| `tests/property/test_gbatch.py::test_gbatch_cli_not_found_vs_access_failure` | `b34ad21ee0060d1a144e35833d04d8b7aab1c475` | failed (assertion) at pre-fix | 1 failed in 4.13s |
| `tests/property/test_gbatch.py::test_gbatch_cli_command_argv_shapes` | `6535163f8010cae3f7e773ddc262a4a810b79c6c` | failed (assertion) at pre-fix | E   Failing test case: test_gbatch_cli_command_argv_shapes( |
| `tests/property/test_gbatch.py::test_gbatch_cleanup_reuses_client_across_runs` | `6535163f8010cae3f7e773ddc262a4a810b79c6c` | failed (assertion) at pre-fix | E   Failing test case: test_gbatch_cleanup_reuses_client_across_runs( |
| `tests/property/test_gbatch.py::test_gbatch_consecutive_status_failure_bound_and_reset` | `7e98df736cf0d703322e0381e6bb0b67fdeb33ac` | failed (assertion) at pre-fix | 1 failed in 3.62s |
| `tests/property/test_gbatch.py::test_gbatch_prefetch_scope_and_cadence` | `1329a69fe8cda0bd46112e0b0efec6063c331712` | failed (assertion) at pre-fix | E       moved=[False],  # or any other generated value |
| `tests/property/test_gbatch.py::test_gbatch_lazy_client_resolution_when_post_init_skipped` | `5f2e8bc2828aa73b6e10ecf9117907a40b4a1655` | failed (assertion) at pre-fix | E   Failing test case: test_gbatch_lazy_client_resolution_when_post_init_skipped( |
| `tests/property/test_gbatch.py::test_gbatch_transport_resolution_fallback_and_verification` | `2f338f9e07fb371d28ee4e4ae9903da0802a7ab5` | failed (assertion) at pre-fix | E   AttributeError: <class 'xqute.schedulers.gbatch_cli.GBatchCliClient'> has no attribute 'check_auth' |
| `tests/property/test_gbatch.py::test_gbatch_post_init_idempotent_and_mount_policy` | `d37a1ba3faddbd6b4527a8f377cfa498255def0d` | errored at pre-fix |  |
| `tests/property/test_gbatch.py::test_gbatch_service_account_labels_are_bounded` | `f8882c8cd1bb2a5fb6f56fa6244d093b171c8a50` | errored at pre-fix |  |
| `tests/property/test_gbatch.py::test_gbatch_container_commands_include_entrypoint_and_script` | `9e7d6a2ba1998af6cb0479bc96fd6eab62ab3257` | errored at pre-fix |  |
| `tests/property/test_job_properties.py::test_job_env_uses_mounted_paths_and_metadata` | `7f0e5bbff1114379b4ab8841511e603676d8d178` | errored at pre-fix |  |
| `tests/property/test_job_properties.py::test_job_metadata_with_cloud_workdir_preserves_mounted_paths` | `7f0e5bbff1114379b4ab8841511e603676d8d178` | errored at pre-fix |  |
| `tests/property/test_job_properties.py::test_job_status_flush_monotonic_and_atomic` | `d37a1ba3faddbd6b4527a8f377cfa498255def0d` | errored at pre-fix |  |
| `tests/property/test_job_properties.py::test_job_rc_missing_or_corrupt_returns_sentinel` | `aa9266f1505b6bbba623549f8ac7df9d2a1ee48d` | errored at pre-fix |  |
| `tests/property/test_job_properties.py::test_job_get_status_refresh_skips_io_for_inactive` | `8791b576356bda4cd32d83005fe86e0f8e28d83f` | errored at pre-fix |  |
| `tests/property/test_job_properties.py::test_job_clean_retry_moves_metadata_isolated` | `9dd3bf954b96e4e83515b0d4581eff832397c964` | errored at pre-fix | from .defaults import JobStatus, JobErrorStrategy |
| `tests/property/test_mounts_container_xqute.py::test_sanitize_mounts_modes_dedupe_and_validation` | `d37a1ba3faddbd6b4527a8f377cfa498255def0d` | errored at pre-fix |  |
| `tests/property/test_mounts_container_xqute.py::test_container_post_init_idempotent_and_volumes` | `d37a1ba3faddbd6b4527a8f377cfa498255def0d` | errored at pre-fix |  |
| `tests/property/test_mounts_container_xqute.py::test_xqute_pause_preserves_pending_wakeup` | `7e98df736cf0d703322e0381e6bb0b67fdeb33ac` | failed (assertion) at pre-fix | 1 failed in 49.17s |
| `tests/property/test_path_and_api.py::test_specpath_never_mounted_is_self_mounted_hashable` | `1a8c1154cc9a23107e96bb2ffee191d393303af3` | errored at pre-fix |  |
| `tests/property/test_path_and_api.py::test_cloud_fspath_default_includes_username` | `c14d0516407e74869366b7ddc091e0115ada1185` | errored at pre-fix |  |
| `tests/property/test_path_and_api.py::test_public_api_exports_status_and_strategy` | `318acc122cac6766d873b350742a99debfae976b` | errored at pre-fix |  |
| `tests/property/test_schedulers_runtime.py::test_local_job_fails_before_running_predicate` | `e6638477f6f590766042ed5dd39e7e6cc7ba45f0` | errored at pre-fix |  |
| `tests/property/test_schedulers_runtime.py::test_local_submit_failure_reports_and_cleans_up` | `d21f3183424ec04704650310072a23ae409a5b26` | errored at pre-fix | from .defaults import JobStatus, JobErrorStrategy |
| `tests/property/test_schedulers_runtime.py::test_local_cleanup_keeps_running_child_and_closes_exited` | `9914d0c79f008003d86ce8d9acaa3d7bb8a83942` | failed (assertion) at pre-fix | E   AttributeError: <module 'xqute.schedulers.local_scheduler' from '/home/pwwang/github/.opt-run/property/prefix/xqute-9914d0c79f/xqute/schedulers/local_schedu |
| `tests/property/test_schedulers_runtime.py::test_container_submit_tracks_process_and_closes_on_exit` | `7e98df736cf0d703322e0381e6bb0b67fdeb33ac` | failed (assertion) at pre-fix | 1 failed in 0.58s |
| `tests/property/test_schedulers_runtime.py::test_ssh_job_is_running_handles_invalid_or_foreign_jid` | `088557868e005dbd34a70cbcdbd0dcb26254fa6d` | errored at pre-fix | from .defaults import JobStatus, JobErrorStrategy |
| `tests/property/test_schedulers_runtime.py::test_ssh_client_connect_uses_control_master_auto` | `5dd8567cdfc29f96000557efa60a3e9513a87e3d` | errored at pre-fix | from .defaults import JobStatus, JobErrorStrategy |
| `tests/property/test_wrapper_and_scheduler.py::test_job_wrapper_template_order_and_rc_propagation` | `c38277ee8090e60453a426bca4d3921be1973f83` | errored at pre-fix |  |
| `tests/property/test_wrapper_and_scheduler.py::test_jobcmd_plugin_hooks_receive_job` | `ec88cb255c73def576c32e782fed5db16920a802` | errored at pre-fix |  |
| `tests/property/test_wrapper_and_scheduler.py::test_retry_job_requeues_with_hook_and_cleans_metadata` | `06e89bf22089981b10c3bc778e2cba79e3dcb991` | errored at pre-fix |  |
| `tests/property/test_wrapper_and_scheduler.py::test_submit_failure_marks_failed_logs_and_writes_traceback` | `81d36dd7238b22065c99febcf0f0c25c6ede2a34` | failed (assertion) at pre-fix | 1 failed in 4.11s |
| `tests/property/test_wrapper_and_scheduler.py::test_kill_running_jobs_continues_after_one_failure` | `6535163f8010cae3f7e773ddc262a4a810b79c6c` | failed (assertion) at pre-fix | 1 failed in 2.62s |
| `tests/property/test_wrapper_and_scheduler.py::test_check_job_done_forced_failure_reports_terminal` | `d9529cf409568ebfed1aa2f8f70f4252752a6388` | failed (assertion) at pre-fix | 1 failed in 3.14s |
| `tests/property/test_wrapper_and_scheduler.py::test_check_job_done_running_false_negative_guarded_by_rc` | `12cc2744912bf582a148ceeb81cf1675616dc2d6` | errored at pre-fix |  |
| `tests/property/test_wrapper_and_scheduler.py::test_slurm_cwd_option_conditional` | `16576890b7830ad17d3a10ae91f3cc8f649fbda9` | errored at pre-fix |  |

Summary: 36 mapped tests; errored: 23, failed (assertion): 13.
