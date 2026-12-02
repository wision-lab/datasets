"""End-to-end: a mock `upload` must round-trip through the README download recipe.

`upload(path, output_dir=...)` builds the same archives it would ship to S3, into a
directory mirroring the object-key layout (no network, nothing uploaded). This suite
runs that for a few tree shapes, then applies the README recipe verbatim:

    aws s3 sync s3://bucket/<prefix> downloads/   # keys land at downloads/<key>
    for zip in $(find downloads -name '*.zip'); do 7z x "$zip" -o"$(dirname "$zip")"; done

so a key `k` with member `m` must extract to `downloads/<dirname k>/<m>`. The resulting
tree must equal the uploaded source, and `diff-s3` (the `_collect_*` + `_differs` pair)
must report every file identical. Regression guard for the archive key/arcname base.
"""

import posixpath
import zipfile
from pathlib import Path
from typing import TYPE_CHECKING, cast

if TYPE_CHECKING:
    from types_boto3_s3 import Client as S3Client

import pytest
from test_diff_s3 import FakeS3

from dataset_manager.commands import upload as upload_module
from dataset_manager.commands.diff_s3 import (
    Prefix,
    _collect_local_files,
    _collect_virtual_files,
    _differs,
)
from dataset_manager.commands.upload import upload


def source_tree(root: Path, files: dict[str, int]) -> None:
    """Write `files` (`relative path -> byte count`) under `root`."""
    for relative, size in files.items():
        target = root / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(b"x" * size)


def mock_upload(tmp_path: Path, files: dict[str, int], **kwargs) -> tuple[Path, Path]:
    """Run `upload` into an `output_dir`, returning (source dir, archive dir)."""
    source = tmp_path / "src"
    source_tree(source, files)
    archives = tmp_path / "archives"
    upload(
        source,
        chunk_size=kwargs.pop("chunk_size", 100),
        strategy=kwargs.pop("strategy", "optimal"),
        merge_ratio=kwargs.pop("merge_ratio", 0.2),
        output_dir=archives,
        trees_dir=tmp_path / "trees",
        overwrite=True,
        **kwargs,
    )
    return source, archives


def archive_files(archives: Path) -> dict[str, bytes]:
    """`relative key -> zip bytes` for every archive `upload` wrote."""
    return {path.relative_to(archives).as_posix(): path.read_bytes() for path in sorted(archives.rglob("*.zip"))}


def readme_extract(archives: Path, into: Path) -> None:
    """The README loop: extract each zip into the directory that holds it."""
    for key in archive_files(archives):
        with zipfile.ZipFile(archives / key) as archive:
            archive.extractall(archives / posixpath.dirname(key))


@pytest.fixture(autouse=True)
def _no_prompt(monkeypatch: pytest.MonkeyPatch) -> None:
    """`upload` asks to confirm the partition; tests do not have a terminal."""
    monkeypatch.setattr(upload_module, "_confirm_zip_partition", lambda subtrees: None)


# A nested dir big enough to be archived on its own, and a root too big to stay whole
# but whose children each fit, which is the case that archives the walked root itself.
TREES = {
    "root-archived": {"a/one.bin": 60, "b/two.bin": 60},
    "nested-archived": {"big/one.bin": 250, "small/two.bin": 10},
    "mixed": {"big/one.bin": 250, "a/one.bin": 60, "b/two.bin": 60, "meta.json": 5},
    # `cam` holds an oversized file plus support within `merge_ratio * chunk_size`, so
    # the merge keeps the folder as the archive root (`cam.zip`).
    "merged-folder": {"cam/big.bin": 150, "cam/video.mov": 11, "cam/args.json": 1},
}


@pytest.mark.parametrize("shape", sorted(TREES))
def test_mock_upload_round_trips_through_the_readme_recipe(tmp_path: Path, shape: str) -> None:
    """Keys + members extract back to the source, and the diff sees no difference."""
    source, archives = mock_upload(tmp_path, TREES[shape], chunk_size=100)

    # The README recipe's result, then compared to the source through diff-s3's own
    # collectors - the exact pair `dm diff-s3 <source> s3://bucket/<prefix>` runs.
    readme_extract(archives, archives)
    extracted = _collect_local_files(path=archives, workers=2).files
    s3 = _collect_virtual_files(
        s3_client=cast(
            "S3Client",
            FakeS3("public-datasets", {f"prefix/{k}": v for k, v in archive_files(archives).items()}),
        ),
        location=Prefix(bucket="public-datasets", prefix="prefix"),
        workers=2,
    ).files
    original = _collect_local_files(path=source, workers=2).files

    assert sorted(extracted) == sorted(s3) == sorted(original), "the readme tree must equal the uploaded source"
    assert not [path for path in original if _differs(original[path], s3[path])], "every file must compare identical"


@pytest.mark.parametrize("shape", sorted(TREES))
def test_archive_members_are_relative_to_the_key_directory(tmp_path: Path, shape: str) -> None:
    """`dirname(key) + member` is the file's path under the uploaded directory.

    This is the invariant the README `7z x <zip> -o<dirname zip>` relies on, asserted
    directly on the archives so a failure names the offending key and member.
    """
    source, archives = mock_upload(tmp_path, TREES[shape], chunk_size=100)
    expected = {path.relative_to(source).as_posix() for path in source.rglob("*") if path.is_file()}

    extracted: set[str] = set()
    for key in archive_files(archives):
        with zipfile.ZipFile(archives / key) as archive:
            for member in archive.namelist():
                extracted.add(posixpath.normpath(posixpath.join(posixpath.dirname(key), member)))

    assert extracted == expected
