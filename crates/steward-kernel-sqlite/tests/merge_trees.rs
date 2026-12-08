use std::fs;

use steward_kernel::{new_id, sha256_hex};
use steward_kernel_sqlite::{ConflictKind, MAX_BLOB_BYTES, SqliteStore, read_text, tree_stats};

const M: u32 = 0o644;

// Only the immutable tree (and capture's stat rows) survives this call.
fn tree(store: &mut SqliteStore, files: &[(&str, &[u8], u32)]) -> String {
    let root = std::env::temp_dir().join(new_id("merge-test-"));
    fs::create_dir(&root).unwrap();
    for &(path, bytes, _mode) in files {
        let path = root.join(path);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, bytes).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(path, fs::Permissions::from_mode(_mode)).unwrap();
        }
    }
    let id = store.capture(&root, None, &[]).unwrap();
    fs::remove_dir_all(root).unwrap();
    id
}

fn cache(store: &SqliteStore) -> Vec<Vec<rusqlite::types::Value>> {
    let mut rows = store
        .connection()
        .prepare("SELECT * FROM workspace_stat_cache ORDER BY workspace,path")
        .unwrap();
    let n = rows.column_count();
    rows.query_map([], |r| (0..n).map(|i| r.get(i)).collect())
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

#[test]
fn disjoint_merge_is_canonical_and_does_not_touch_cache() {
    let mut s = SqliteStore::in_memory().unwrap();
    let base = tree(&mut s, &[("file", b"a\ngap\nb", M)]);
    let left = tree(&mut s, &[("file", b"A\ngap\nb", M), ("z", b"z", M)]);
    let right = tree(&mut s, &[("file", b"a\ngap\nB", M), ("a/x", b"x", M)]);
    let mut sides = [(90, left), (1, right), (4, base.clone())];
    let before = cache(&s);
    let result = s.merge_trees(&base, &sides).unwrap();
    sides.reverse();
    assert_eq!(result, s.merge_trees(&base, &sides).unwrap());
    assert_eq!(cache(&s), before);
    assert!(result.conflicts.is_empty());
    assert!(result.approximate_files.is_empty());
    assert_eq!(result.merged_files, ["a/x", "file", "z"]);
    assert_eq!(
        read_text(s.connection(), &result.tree_id, "file").unwrap(),
        "A\ngap\nB"
    );
    let mut reference = SqliteStore::in_memory().unwrap();
    let expected = tree(
        &mut reference,
        &[("z", b"z", M), ("file", b"A\ngap\nB", M), ("a/x", b"x", M)],
    );
    assert_eq!(result.tree_id, expected);
    let json: String = reference
        .connection()
        .query_row(
            "SELECT entries FROM artifact_trees WHERE tree_id=?1",
            [&expected],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(result.tree_id, sha256_hex(json.as_bytes()));
}

#[cfg(unix)]
#[test]
fn entries_and_their_mode_content_product_reduce_relative_to_base() {
    let mut s = SqliteStore::in_memory().unwrap();
    let base = tree(
        &mut s,
        &[
            ("del", b"gone", M),
            ("dm", b"base", M),
            ("bin", b"base", M),
            ("product", b"old", M),
            ("text", b"1\n2\n3", M),
        ],
    );
    let left = tree(
        &mut s,
        &[
            ("aa", b"same", M),
            ("add", b"new", M),
            ("bin", b"nul\0", M),
            ("product", b"old", 0o755),
            ("text", b"one\n2\n3", 0o600),
        ],
    );
    let right = tree(
        &mut s,
        &[
            ("aa", b"same", 0o755),
            ("add", b"new", M),
            ("dm", b"base", 0o600),
            ("bin", b"other", 0o755),
            ("product", b"modified", M),
            ("text", b"1\n2\nthree", 0o700),
        ],
    );
    let result = s
        .merge_trees(&base, &[(8, right), (3, left), (11, base.clone())])
        .unwrap();
    assert_eq!(
        result.merged_files,
        ["add", "bin", "del", "product", "text"]
    );
    let expected = tree(
        &mut s,
        &[
            ("add", b"new", M),
            ("bin", b"base", 0o755),
            ("dm", b"base", M),
            ("product", b"modified", 0o755),
            ("text", b"one\n2\nthree", M),
        ],
    );
    assert_eq!(result.tree_id, expected);
    let conflicts = result.conflicts;
    assert_eq!(
        conflicts
            .iter()
            .map(|c| c.path.as_str())
            .collect::<Vec<_>>(),
        ["aa", "bin", "dm", "text"]
    );
    assert!(
        matches!(&conflicts[0].kind, ConflictKind::AddAdd(sides) if sides[0].0 == 3 && sides[1].1.mode == 0o755)
    );
    assert!(matches!(&conflicts[1].kind, ConflictKind::BinaryConflict(sides) if sides.len() == 2));
    assert_eq!(
        conflicts[2].kind,
        ConflictKind::DeleteModify {
            deleters: vec![3],
            modifiers: vec![8]
        }
    );
    assert_eq!(
        conflicts[3].kind,
        ConflictKind::ModeConflict(vec![(3, 0o600), (8, 0o700)])
    );
}

#[cfg(unix)]
#[test]
fn unambiguous_content_never_loads_a_blob() {
    let mut s = SqliteStore::in_memory().unwrap();
    let base = tree(&mut s, &[("p", b"old", M)]);
    let mode = tree(&mut s, &[("p", b"old", 0o600)]);
    let edit = tree(&mut s, &[("p", b"new", M)]);
    s.connection()
        .execute("DELETE FROM artifact_blobs", [])
        .unwrap();
    let result = s
        .merge_trees(&base, &[(0, edit.clone()), (1, mode), (4, edit)])
        .unwrap();
    let e = steward_kernel_sqlite::entries(s.connection(), &result.tree_id)
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!((e.sha256, e.mode), (sha256_hex(b"new"), 0o600));
    assert!(result.conflicts.is_empty());
}

#[test]
fn external_and_oversized_synthesis_keep_base_content() {
    let mut s = SqliteStore::in_memory().unwrap();
    let big = vec![b'x'; MAX_BLOB_BYTES as usize + 1];
    let half = &big[..MAX_BLOB_BYTES as usize / 2];
    let left_bytes = [half, b"\nkeep\nb\n"].concat();
    let right_bytes = [b"a\nkeep\n".as_slice(), half, b"\n"].concat();
    let base = tree(
        &mut s,
        &[
            ("base_ext", &big, M),
            ("side_ext", b"small", M),
            ("text", b"a\nkeep\nb\n", M),
        ],
    );
    let left = tree(
        &mut s,
        &[
            ("base_ext", b"one", M),
            ("side_ext", &big, M),
            ("text", &left_bytes, M),
        ],
    );
    let right = tree(
        &mut s,
        &[
            ("base_ext", b"two", M),
            ("side_ext", b"two", M),
            ("text", &right_bytes, M),
        ],
    );
    let stats = tree_stats(s.connection()).unwrap();
    let result = s.merge_trees(&base, &[(1, left), (2, right)]).unwrap();
    assert_eq!(result.tree_id, base);
    assert!(result.merged_files.is_empty());
    assert_eq!(tree_stats(s.connection()).unwrap(), stats);
    assert_eq!(result.conflicts.len(), 3);
    for c in &result.conflicts[..2] {
        assert!(matches!(c.kind, ConflictKind::BinaryConflict(_)));
    }
    assert!(
        matches!(result.conflicts[2].kind, ConflictKind::BlobTooLarge { size, .. } if size as u64 == MAX_BLOB_BYTES + 7)
    );
}

#[test]
fn fallback_diagnostics_bound_lossy_excerpts_and_keep_all_writers() {
    let mut s = SqliteStore::in_memory().unwrap();
    let base = tree(&mut s, &[("f", &b"\xff\n".repeat(1100), M)]);
    let left = tree(&mut s, &[("f", &b"left\n".repeat(1100), M)]);
    let right = tree(&mut s, &[("f", &b"right\n".repeat(1100), M)]);
    let mut sides = [(8, left.clone()), (1, right), (2, left)];
    let result = s.merge_trees(&base, &sides).unwrap();
    sides.reverse();
    assert_eq!(result, s.merge_trees(&base, &sides).unwrap());
    assert_eq!(result.tree_id, base);
    assert_eq!(result.approximate_files, ["f"]);
    assert_eq!(result.conflicts.len(), 1);
    let ConflictKind::TextConflict {
        base_range,
        merged_range,
        base_excerpt,
        proposals,
        approximate_alignment,
    } = &result.conflicts[0].kind
    else {
        panic!("expected text conflict")
    };
    assert!(approximate_alignment);
    assert_eq!(*base_range, [0, 1100]);
    assert_eq!(merged_range, base_range);
    assert_eq!(base_excerpt.byte_len, 2200);
    assert!(base_excerpt.truncated && base_excerpt.text.len() <= 4096);
    assert_eq!(
        proposals
            .iter()
            .map(|(i, p)| (*i, p.byte_len))
            .collect::<Vec<_>>(),
        [(1, 6600), (2, 5500), (8, 5500)]
    );
    assert!(
        proposals
            .iter()
            .all(|(_, p)| p.truncated && p.text.len() == 4096)
    );
}

#[test]
fn outermost_topology_rollback_restores_whole_base_subtree() {
    let mut s = SqliteStore::in_memory().unwrap();
    let base = tree(
        &mut s,
        &[("foo/old", b"old", M), ("foo/deleted", b"restore", M)],
    );
    let file = tree(&mut s, &[("foo", b"file", M), ("foo-x", b"nearby", M)]);
    let nested = tree(
        &mut s,
        &[("foo/bar", b"nested", M), ("foo/old", b"modify", M)],
    );
    let deeper = tree(&mut s, &[("foo/bar/deeper", b"deeper", M)]);
    let sides = [(1, file), (2, nested), (3, deeper)];
    let result = s.merge_trees(&base, &sides).unwrap();
    assert_eq!(result.merged_files, ["foo-x"]);
    let expected = tree(
        &mut s,
        &[
            ("foo/old", b"old", M),
            ("foo/deleted", b"restore", M),
            ("foo-x", b"nearby", M),
        ],
    );
    assert_eq!(result.tree_id, expected);
    assert_eq!(result.conflicts.len(), 1);
    assert_eq!(result.conflicts[0].path, "foo");
    let ConflictKind::PathTopology(sides) = &result.conflicts[0].kind else {
        panic!("expected topology conflict")
    };
    assert_eq!(sides[0].1, ["foo", "foo/deleted", "foo/old"]);
    assert_eq!(sides[1].1, ["foo/bar", "foo/deleted", "foo/old"]);
    assert_eq!(sides[2].1, ["foo/bar/deeper", "foo/deleted", "foo/old"]);
}

#[test]
fn single_writer_can_change_file_to_directory_and_back() {
    let mut s = SqliteStore::in_memory().unwrap();
    let file = tree(&mut s, &[("foo", b"file", M)]);
    let dir = tree(&mut s, &[("foo/bar", b"leaf", M)]);
    for (base, target) in [(&file, &dir), (&dir, &file)] {
        let result = s
            .merge_trees(base, &[(0, base.clone()), (1, target.clone())])
            .unwrap();
        assert_eq!(&result.tree_id, target);
        assert_eq!(result.merged_files, ["foo", "foo/bar"]);
        assert!(result.conflicts.is_empty());
    }
}
