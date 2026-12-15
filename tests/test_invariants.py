import pickle
import numpy as np
import pytest
from hypothesis import given, settings, strategies as st
from pathlib import Path

from xqute.path import SpecPath, MountedPath


@given(st.lists(st.text(alphabet="abc", min_size=1, max_size=5), min_size=1, max_size=3),
       st.lists(st.text(alphabet="abc", min_size=1, max_size=5), min_size=1, max_size=3))
@settings(max_examples=100, deadline=None)
def test_mountedpath_pickle_roundtrip(spec_parts, mounted_parts):
    spec = "/" + "/".join(spec_parts)
    mounted = "/" + "/".join(mounted_parts)
    mp = MountedPath(mounted, spec=spec)
    rmp = pickle.loads(pickle.dumps(mp))
    assert str(rmp) == mounted
    assert str(rmp.spec) == spec


@pytest.mark.xfail(strict=True, reason=(
    "SpecPath has no __reduce__/__setstate__ (xqute/path.py:428-469); "
    "pickling reconstructs it from the path string only, losing _mounted, "
    "so SpecPath('/a', mounted='/b') comes back with mounted == '/a'."
))
def test_specpath_pickle_preserves_mounted():
    sp = SpecPath("/a", mounted="/b")
    restored = pickle.loads(pickle.dumps(sp))
    assert str(restored) == "/a"
    assert str(restored.mounted) == "/b"


def test_unmounted_specpath():
    p = SpecPath("/tmp/x")
    assert str(p.mounted) == "/tmp/x"
    assert not p.mounted.is_mounted()


@pytest.mark.xfail(strict=True, reason=(
    "SpecPath.__eq__ compares equal to a plain Path when the path strings "
    "match, but __hash__ hashes (str(self), str(self.mounted)), so equal "
    "objects hash differently and dict/set lookups miss."
))
def test_specpath_hash_matches_equal_path():
    p = SpecPath("/tmp/x.txt", mounted="/mnt/x.txt")
    q = Path("/tmp/x.txt")
    assert p == q
    assert hash(p) == hash(q)


@pytest.mark.xfail(strict=True, reason=(
    "MountedPath.__eq__ compares equal to a plain Path by path string only, "
    "but __hash__ hashes (path, spec); hash/eq contract and transitivity fail."
))
def test_mountedpath_hash_matches_equal_path():
    p = MountedPath("/tmp/x.txt", spec="/mnt/x.txt")
    q = Path("/tmp/x.txt")
    assert p == q
    assert hash(p) == hash(q)
