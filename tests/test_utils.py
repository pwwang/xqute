import pytest

from pathlib import Path
from xqute.utils import sanitize_mounts


async def test_sanitize_mounts_named_file():
    sans_mounts, named_mounts_dict = await sanitize_mounts(
        [f"thisfile={__file__}"],
        "/mnt/disks",
    )
    assert len(sans_mounts) == 1
    assert sans_mounts[0][0] == Path(__file__).parent
    assert (
        sans_mounts[0][1]
        == Path("/mnt/disks/NAMED_MOUNTS") / "thisfile" / Path(__file__).parent.name
    )
    assert len(named_mounts_dict) == 1
    assert (
        str(named_mounts_dict["thisfile"])
        == "/mnt/disks/NAMED_MOUNTS/thisfile/tests/test_utils.py"
    )


async def test_sanitize_mounts_named_dir():
    modes = {}
    sans_mounts, named_mounts_dict = await sanitize_mounts(
        [f"thisdir={Path(__file__).parent}"],
        "/mnt/disks",
        mount_modes=modes,
    )
    assert modes == {}
    assert len(sans_mounts) == 1
    assert sans_mounts[0][0] == Path(__file__).parent
    assert (
        sans_mounts[0][1]
        == Path("/mnt/disks/NAMED_MOUNTS") / "thisdir"
    )
    assert len(named_mounts_dict) == 1
    assert (
        str(named_mounts_dict["thisdir"])
        == "/mnt/disks/NAMED_MOUNTS/thisdir"
    )


@pytest.mark.parametrize(
    "spec, mode, host",
    [
        ("DIR:ro=/data", "ro", "/data"),
        ("DIR:rw=/data", "rw", "/data"),
        ("DIR:ro=gs://bucket/dir", "ro", "gs://bucket/dir"),
        ("DIR:ro=gs://bucket/a:b=c", "ro", "gs://bucket/a:b=c"),
    ],
)
async def test_sanitize_mounts_named_dir_modes(spec, mode, host):
    modes = {}
    sans_mounts, named_mounts_dict = await sanitize_mounts(
        [spec],
        "/mnt/disks",
        mount_modes=modes,
    )
    mounted = Path("/mnt/disks/NAMED_MOUNTS/DIR")
    assert [(str(h), m) for h, m in sans_mounts] == [(host, mounted)]
    assert named_mounts_dict == {"DIR": str(mounted)}
    assert modes == {mounted: mode}


async def test_sanitize_mounts_named_file_mode():
    modes = {}
    sans_mounts, named_mounts_dict = await sanitize_mounts(
        [f"thisfile:ro={__file__}"],
        "/mnt/disks",
        mount_modes=modes,
    )
    mounted = Path("/mnt/disks/NAMED_MOUNTS") / "thisfile" / Path(__file__).parent.name
    assert sans_mounts == [(Path(__file__).parent, mounted)]
    assert named_mounts_dict == {"thisfile": f"{mounted}/{Path(__file__).name}"}
    assert modes == {mounted: "ro"}


@pytest.mark.parametrize(
    "mount",
    [
        "DIR:rx=/data",
        "DIR:=/data",
        "DIR:ro:rw=/data",
        "DIR=",
        "DIR:ro=",
    ],
)
async def test_sanitize_mounts_rejects_invalid_named_modes_and_empty_host(mount):
    with pytest.raises(ValueError) as exc:
        await sanitize_mounts([mount], "/mnt/disks")
    assert mount in str(exc.value)


@pytest.mark.parametrize(
    "mount, host, mounted, mode",
    [
        ("gs://bucket/a=b:/mnt/data", "gs://bucket/a=b", "/mnt/data", None),
        ("C:/a=b:/mnt/data:ro", "C:/a=b", "/mnt/data", "ro"),
    ],
)
async def test_sanitize_mounts_positional_equals_not_parsed_as_named(
    mount, host, mounted, mode
):
    modes = {}
    mounts, named_mounts = await sanitize_mounts(mount, "/mnt/disks", mount_modes=modes)
    assert [(str(h), str(m)) for h, m in mounts] == [(host, mounted)]
    assert named_mounts == {}
    assert modes == ({Path(mounted): mode} if mode else {})


async def test_sanitize_mounts_named_mode_conflict_and_dedup():
    with pytest.raises(ValueError, match="(?i)conflicting.*mode"):
        await sanitize_mounts(["DIR:ro=/data", "DIR:rw=/data"], "/mnt/disks")
    with pytest.raises(ValueError, match="(?i)conflicting.*mode"):
        await sanitize_mounts(["DIR=/data", "DIR:ro=/data"], "/mnt/disks")

    modes = {}
    mounts, _ = await sanitize_mounts(
        ["DIR=/data", "DIR:rw=/data", "OTHER:ro=/data"],
        "/mnt/disks",
        mount_modes=modes,
    )
    assert [m for _, m in mounts] == [
        Path("/mnt/disks/NAMED_MOUNTS/DIR"),
        Path("/mnt/disks/NAMED_MOUNTS/OTHER"),
    ]
    assert modes == {
        Path("/mnt/disks/NAMED_MOUNTS/DIR"): "rw",
        Path("/mnt/disks/NAMED_MOUNTS/OTHER"): "ro",
    }


async def test_sanitize_mounts_single_mount():
    sans_mounts, named_mounts_dict = await sanitize_mounts(
        f"{Path(__file__).parent}:{Path(__file__).parent}",
        "/mnt/disks",
    )
    assert len(sans_mounts) == 1
    assert sans_mounts[0][0] == Path(__file__).parent
    assert sans_mounts[0][1] == Path(__file__).parent
    assert len(named_mounts_dict) == 0


@pytest.mark.parametrize(
    "mount, host, mounted",
    [
        ("/data:/mnt/data:ro", "/data", "/mnt/data"),
        ("/data:/mnt/data:rw", "/data", "/mnt/data"),
        ("/data:/mnt/data", "/data", "/mnt/data"),
        ("gs://bucket/data:/mnt/data:ro", "gs://bucket/data", "/mnt/data"),
        ("C:/data:/mnt/data:ro", "C:/data", "/mnt/data"),
        ("a:/mnt/data:ro", "a", "/mnt/data"),
        ("a:/mnt/data:rw", "a", "/mnt/data"),
        ("a:/mnt/data", "a", "/mnt/data"),
    ],
)
async def test_sanitize_mounts_accepts_volume_modes(mount, host, mounted):
    mounts, named_mounts = await sanitize_mounts(mount, "/mnt/disks")
    assert [(str(h), str(m)) for h, m in mounts] == [(host, mounted)]
    assert named_mounts == {}


async def test_sanitize_mounts_reports_modes_separately():
    modes = {}
    mounts, _ = await sanitize_mounts(
        ["/a:/mnt/a:ro", "/b:/mnt/b:rw", "/c:/mnt/c", "d:/mnt/d:ro"],
        "/root",
        mount_modes=modes,
    )
    assert all(isinstance(mount, tuple) and len(mount) == 2 for mount in mounts)
    assert modes == {
        Path("/mnt/a"): "ro",
        Path("/mnt/b"): "rw",
        Path("/mnt/d"): "ro",
    }


@pytest.mark.parametrize(
    "mount",
    ["/data:/mnt/data:bad", "/data:/mnt/data:ro:rw", "a:/mnt/data:bad"],
)
async def test_sanitize_mounts_rejects_invalid_modes(mount):
    with pytest.raises(ValueError) as exc:
        await sanitize_mounts(mount, "/mnt/disks")
    assert mount in str(exc.value)


@pytest.mark.parametrize(
    "mounts, expected",
    [
        (
            ["/data:/mnt/data", "/data/sub:/mnt/data/sub:ro"],
            ["/mnt/data", "/mnt/data/sub"],
        ),
        (
            ["/data:/mnt/data:ro", "/data/sub:/mnt/data/sub:rw"],
            ["/mnt/data", "/mnt/data/sub"],
        ),
        (
            [
                "/data:/mnt/data",
                "/data/sub:/mnt/data/sub:ro",
                "/data/sub/leaf:/mnt/data/sub/leaf:rw",
            ],
            ["/mnt/data", "/mnt/data/sub", "/mnt/data/sub/leaf"],
        ),
        (
            [
                "/data:/mnt/data",
                "/other:/mnt/data/sub",
                "/data/sub/leaf:/mnt/data/sub/leaf",
            ],
            ["/mnt/data", "/mnt/data/sub", "/mnt/data/sub/leaf"],
        ),
        (["/data:/mnt/data:ro", "/data/sub:/mnt/data/sub:ro"], ["/mnt/data"]),
    ],
)
async def test_sanitize_mounts_preserves_nested_mode_overrides(mounts, expected):
    sanitized, _ = await sanitize_mounts(mounts, "/root")
    assert [str(mounted) for _, mounted in sanitized] == expected


async def test_sanitize_mounts_rejects_conflicting_modes():
    with pytest.raises(ValueError, match="(?i)conflicting.*mode"):
        await sanitize_mounts(["/data:/mnt/data:rw", "/data:/mnt/data:ro"], "/root")


async def test_sanitize_mounts_cloud_mount():
    mounts, named_mounts = await sanitize_mounts(
        "gs://bucket/data:/mnt/data", "/mnt/disks"
    )
    assert [(str(host), str(mounted)) for host, mounted in mounts] == [
        ("gs://bucket/data", "/mnt/data")
    ]
    assert named_mounts == {}


async def test_sanitize_mounts_invalid_mount():
    with pytest.raises(ValueError):
        await sanitize_mounts(
            "invalid_mount_format",
            "/mnt/disks",
        )


async def test_sanitize_mounts_duplicate_mounts():
    sans_mounts, named_mounts_dict = await sanitize_mounts(
        [
            f"{Path(__file__).parent}:{Path(__file__).parent}",
            f"{Path(__file__).parent}:{Path(__file__).parent}",
        ],
        "/mnt/disks",
    )
    assert len(sans_mounts) == 1
    assert sans_mounts[0][0] == Path(__file__).parent
    assert sans_mounts[0][1] == Path(__file__).parent
    assert len(named_mounts_dict) == 0


async def test_sanitize_mounts_duplicate_mounts_conflicting():
    with pytest.raises(ValueError):
        await sanitize_mounts(
            [
                f"{Path(__file__).parent}:{Path(__file__).parent}",
                f"{Path(__file__).parent}/mocks:{Path(__file__).parent}",
            ],
            "/mnt/disks",
        )


async def test_sanitize_mounts_nested_unrelated_hosts():
    mounts, named_mounts = await sanitize_mounts(
        ["/data:/mnt/data", "/other:/mnt/data/sub"], "/root"
    )
    assert [(str(host), str(mounted)) for host, mounted in mounts] == [
        ("/data", "/mnt/data"),
        ("/other", "/mnt/data/sub"),
    ]
    assert named_mounts == {}


@pytest.mark.parametrize("host", ["C:/data", r"C:\data"])
async def test_sanitize_mounts_windows_drive_is_not_a_mode(host):
    """A drive letter must not be mistaken for a `:mode` suffix."""
    mounts, named_mounts = await sanitize_mounts([f"{host}:/mnt/data"], "/root")
    assert [(str(h), str(m)) for h, m in mounts] == [(host, "/mnt/data")]
    assert named_mounts == {}


async def test_sanitize_mounts_relative_mounts():
    # longer one is silently removed because it is a subpath of the shorter one
    sans_mounts, named_mounts_dict = await sanitize_mounts(
        [
            f"{Path(__file__).parent}:/mnt/disks/tests",
            f"{Path(__file__).parent}/mocks:/mnt/disks/tests/mocks",
        ],
        "/mnt/disks",
    )
    assert len(sans_mounts) == 1
    assert sans_mounts[0][0] == Path(__file__).parent
    assert str(sans_mounts[0][1]) == "/mnt/disks/tests"
    assert len(named_mounts_dict) == 0


# async def test_sanitize_mounts_named_source_not_exist():
#     with pytest.raises(FileNotFoundError):
#         await sanitize_mounts(
#             ["nonexistent=/mnt/disks/nonexistent"],
#             "/mnt/disks",
#         )


# async def test_sanitize_mounts_source_not_exist():
#     with pytest.raises(FileNotFoundError):
#         await sanitize_mounts(
#             ["/nonexistent:/mnt/disks/nonexistent"],
#             "/mnt/disks",
#         )
