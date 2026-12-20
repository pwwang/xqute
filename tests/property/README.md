# xqute property tests

These property-based tests capture general invariants distilled from xqute's
historical bug fixes (paths, job metadata/status, wrappers, schedulers, and
the GBatch transport), using Hypothesis instead of single reproducers.

Run offline from the worktree root:

```bash
/home/pwwang/github/xqute/.venv/bin/python -m pytest tests/property -p no:cacheprovider -o addopts="" -q
```

Tests use Hypothesis `max_examples=50` (fewer where noted), `deadline=None`,
and `database=None`. They avoid sleeps, network access, and writes outside
`tmp_path`. `mapping.json` maps tests to commits; `MAPPING.md` is generated from it.
