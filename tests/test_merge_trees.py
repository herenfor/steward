"""Exercise the immutable merge contract through the release bridge, not a mock."""
from pathlib import Path

import pytest

from steward import bridge, snapshots


@pytest.fixture(params=['inline', 'pool'])
def db(tmp_path, monkeypatch, request):
    binary = Path(__file__).resolve().parents[1] / "target/release/steward-kernel-bridge"
    monkeypatch.setenv("STEWARD_KERNEL_BIN", str(binary))
    monkeypatch.setattr(bridge, "_BINARY_PATH", None)
    pool = tmp_path / "blobs.db" if request.param == 'pool' else None
    with bridge.KernelBridge(tmp_path / "state.db", blob_pool=pool) as kernel:
        yield kernel


def capture(db, root, files, base=None):
    root.mkdir()
    for name, data in files.items():
        path = root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
    return snapshots.capture(db, root, base_tree_id=base)


def test_merge_trees_returns_materializable_partial_merge(db, tmp_path):
    base = capture(db, tmp_path / "base", {"f": b"a\r\nb\r\ntail"})
    left = capture(db, tmp_path / "left", {"f": b"new\r\na\r\nb\r\n\xff", "z": b"z"}, base)
    right = capture(db, tmp_path / "right", {"f": b"a\r\nb\r\nRIGHT", "d/x": b"x"}, base)
    sides = [(42, left), (5, base), (7, right)]
    result = snapshots.merge_trees(db, base, sides)
    assert result == snapshots.merge_trees(db, base, sides[::-1])
    assert result["merged_files"] == ["d/x", "f", "z"]
    assert result["approximate_files"] == []
    assert result["conflicts"] == [{
        "kind": "text_conflict", "path": "f", "base_range": [2, 3], "merged_range": [3, 4],
        "base_excerpt": "tail", "base_byte_len": 4, "base_truncated": False,
        "proposals": [
            {"slice": 7, "excerpt": "RIGHT", "byte_len": 5, "truncated": False},
            {"slice": 42, "excerpt": "\ufffd", "byte_len": 1, "truncated": False},
        ],
        "approximate_alignment": False,
    }]
    output = tmp_path / "merged"
    snapshots.materialize(db, result["tree_id"], output)
    assert (output / "f").read_bytes() == b"new\r\na\r\nb\r\ntail"
    assert snapshots.capture(db, output) == result["tree_id"]


def test_merge_trees_topology_is_component_aware(db, tmp_path):
    base = capture(db, tmp_path / "base", {})
    left = capture(db, tmp_path / "left", {"foo": b"file", "foo-x": b"unrelated"})
    right = capture(db, tmp_path / "right", {"foo/bar": b"child"})
    result = snapshots.merge_trees(db, base, [(0, left), (1, right)])
    assert result["merged_files"] == ["foo-x"]
    assert snapshots.list_files(db, result["tree_id"]) == ["foo-x"]
    assert result["conflicts"] == [{
        "path": "foo", "kind": "path_topology",
        "proposals": [{"slice": 0, "paths": ["foo"]}, {"slice": 1, "paths": ["foo/bar"]}],
    }]


def test_merge_trees_validates_ids_even_without_any_changes(db, tmp_path):
    base = capture(db, tmp_path / "empty", {})
    with pytest.raises(ValueError, match="duplicate slice"):
        snapshots.merge_trees(db, base, [(3, base), (3, base)])
    with pytest.raises(KeyError, match="unknown artifact tree"):
        snapshots.merge_trees(db, base, [(3, base), (1, "missing")])
    with pytest.raises(KeyError, match="unknown artifact tree"):
        snapshots.merge_trees(db, "missing", [])
    assert snapshots.merge_trees(db, base, []) == {
        "tree_id": base, "merged_files": [], "conflicts": [], "approximate_files": [],
    }
