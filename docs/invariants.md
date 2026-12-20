# Implicit invariants — `xqute`

Scope: `xqute` path types and scheduler/job machinery. `SpecPath`/`MountedPath` are used as dict keys for job bookkeeping in pipen; hash/equality is flagged for caching.

Status legend: **proven** = step-by-step argument from cited lines (plus tests where noted); **argued-only** = argued from cited lines and/or a bounded hypothesis search, not a proof; **counterexample found** = minimized failing case saved as an `xfail` test in `tests/test_invariants.py`; **unverified** = not established.

| ID | Invariant | Location | Status | Opt-relevant | Evidence |
|----|-----------|----------|--------|--------------|----------|
| INV-1 | `SpecPath`/`MountedPath` hash/eq contract holds against plain `Path` (equal objects have equal hashes) | `xqute/path.py:168-194, 511-537` | counterexample found | YES — pipen uses SpecPath/MountedPath as keys; dict/set lookups with equivalent Paths fail | Argument: `MountedPath.__eq__` compares only `str(self) == str(other)` when `other` is a plain Path (186), but `__hash__` hashes `(str(self), str(self.spec))` (194); `SpecPath` mirrors this at 529/537. Thus `SpecPath('/tmp/x.txt', mounted='/mnt/x.txt') == Path('/tmp/x.txt')` is True while hashes differ, and equality is non-transitive (two SpecPaths with same path, different mounts are unequal but each equals the Path). Minimized `xfail` tests: `test_specpath_hash_matches_equal_path`, `test_mountedpath_hash_matches_equal_path`. |
| INV-2 | Pickling a `MountedPath`/`SpecPath` round-trips both the visible path and the paired spec/mounted string | `xqute/path.py:196-208 (MountedPath); 428-469 (SpecPath, no __reduce__)` | counterexample found | YES — pickled/cached path objects lose the mounted pairing, so keys/rendering differ after a cache round-trip | Argument: `MountedPath.__reduce__`/`__setstate__` (196-208) restore `_spec` (passing `test_mountedpath_pickle_roundtrip`, 100 hypothesis examples). `SpecPath` defines no `__reduce__`/`__setstate__`; its `_mounted` is an instance attribute set in `__new__` (431, 468), so the inherited Path pickling reconstructs from the path string only and `_mounted` reverts to the class default `None` (431) → `mounted` becomes the spec path itself (482-498). Minimized `xfail` test `test_specpath_pickle_preserves_mounted`: `SpecPath('/a', mounted='/b')` round-trips to mounted `'/a'`. |
| INV-3 | `mount`-paired path transformations (`with_name`, `with_suffix`, `with_stem`, `joinpath`, `parent`) apply to both spec and mounted components | `xqute/path.py:210-230, 539-625` | proven | No | Argument: each method computes the local result and the mounted result with the identical argument and returns `SpecPath(new_path, mounted=new_mounted)` / `MountedPath(new_path, spec=new_spec)` (e.g. 220-223, 549-552, 596-599, 621-624). Semi-formal; no counterexample found. |
| INV-4 | `SpecCloudPath.__fspath__` maps a cloud path deterministically into a local cache directory (honoring `XQUTE_CLOUD_FSPATH`) | `xqute/path.py:668-680` | argued-only | YES — the local cache path is used as a filesystem key; two cloud paths must not map to the same file path | Argument: parts = [cloud_fspath, parts[0] without ':', *parts[1:]] (675-679) and `os.path.join`. Cloud schemes are included as a path segment after removing ':', so distinct bucket/path strings map to distinct segments assuming `/`-separated segments and no traversal; `XQUTE_CLOUD_FSPATH` env changes the root at call time (674) so it must not be cached across env changes. No exhaustive proof over path strings was attempted (argued-only). |
| INV-5 | Unmounted `SpecPath.mounted` returns a path equal to itself, and `is_mounted()` is False | `xqute/path.py:146-154, 482-498` | proven | No | Argument: `_mounted_str` returns `str(self)` when `_mounted is None` (489); `MountedPath.__init__` sets `_spec` to the path object when spec is omitted (122) so `is_mounted` compares equal strings (154). Deterministic test `test_unmounted_specpath`. |

## Details
### INV-1
- Invariant: `SpecPath`/`MountedPath` hash/eq contract holds against plain `Path` (equal objects have equal hashes)
- Location: `xqute/path.py:168-194, 511-537`
- Status: **counterexample found**
- Optimization relevance: YES — pipen uses SpecPath/MountedPath as keys; dict/set lookups with equivalent Paths fail
- Evidence: Argument: `MountedPath.__eq__` compares only `str(self) == str(other)` when `other` is a plain Path (186), but `__hash__` hashes `(str(self), str(self.spec))` (194); `SpecPath` mirrors this at 529/537. Thus `SpecPath('/tmp/x.txt', mounted='/mnt/x.txt') == Path('/tmp/x.txt')` is True while hashes differ, and equality is non-transitive (two SpecPaths with same path, different mounts are unequal but each equals the Path). Minimized `xfail` tests: `test_specpath_hash_matches_equal_path`, `test_mountedpath_hash_matches_equal_path`.

### INV-2
- Invariant: Pickling a `MountedPath`/`SpecPath` round-trips both the visible path and the paired spec/mounted string
- Location: `xqute/path.py:196-208 (MountedPath); 428-469 (SpecPath, no __reduce__)`
- Status: **counterexample found**
- Optimization relevance: YES — pickled/cached path objects lose the mounted pairing, so keys/rendering differ after a cache round-trip
- Evidence: Argument: `MountedPath.__reduce__`/`__setstate__` (196-208) restore `_spec` (passing `test_mountedpath_pickle_roundtrip`, 100 hypothesis examples). `SpecPath` defines no `__reduce__`/`__setstate__`; its `_mounted` is an instance attribute set in `__new__` (431, 468), so the inherited Path pickling reconstructs from the path string only and `_mounted` reverts to the class default `None` (431) → `mounted` becomes the spec path itself (482-498). Minimized `xfail` test `test_specpath_pickle_preserves_mounted`: `SpecPath('/a', mounted='/b')` round-trips to mounted `'/a'`.

### INV-3
- Invariant: `mount`-paired path transformations (`with_name`, `with_suffix`, `with_stem`, `joinpath`, `parent`) apply to both spec and mounted components
- Location: `xqute/path.py:210-230, 539-625`
- Status: **proven**
- Optimization relevance: No
- Evidence: Argument: each method computes the local result and the mounted result with the identical argument and returns `SpecPath(new_path, mounted=new_mounted)` / `MountedPath(new_path, spec=new_spec)` (e.g. 220-223, 549-552, 596-599, 621-624). Semi-formal; no counterexample found.

### INV-4
- Invariant: `SpecCloudPath.__fspath__` maps a cloud path deterministically into a local cache directory (honoring `XQUTE_CLOUD_FSPATH`)
- Location: `xqute/path.py:668-680`
- Status: **argued-only**
- Optimization relevance: YES — the local cache path is used as a filesystem key; two cloud paths must not map to the same file path
- Evidence: Argument: parts = [cloud_fspath, parts[0] without ':', *parts[1:]] (675-679) and `os.path.join`. Cloud schemes are included as a path segment after removing ':', so distinct bucket/path strings map to distinct segments assuming `/`-separated segments and no traversal; `XQUTE_CLOUD_FSPATH` env changes the root at call time (674) so it must not be cached across env changes. No exhaustive proof over path strings was attempted (argued-only).

### INV-5
- Invariant: Unmounted `SpecPath.mounted` returns a path equal to itself, and `is_mounted()` is False
- Location: `xqute/path.py:146-154, 482-498`
- Status: **proven**
- Optimization relevance: No
- Evidence: Argument: `_mounted_str` returns `str(self)` when `_mounted is None` (489); `MountedPath.__init__` sets `_spec` to the path object when spec is omitted (122) so `is_mounted` compares equal strings (154). Deterministic test `test_unmounted_specpath`.
