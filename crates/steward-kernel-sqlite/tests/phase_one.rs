use std::{
    fs,
    path::PathBuf,
    sync::{Arc, Barrier},
    thread,
};
use steward_kernel::{
    Event, EventKind, EventStore, ForkOptions, MemoryStore, WorkspaceRef, new_id,
};
use steward_kernel_sqlite::{
    MAX_BLOB_BYTES, SqliteStore, WorkspaceInput, changed_files, entries, file_diff, materialize,
    read_text, tree_stats,
};

struct Temp(PathBuf);
impl Temp {
    fn new() -> Self {
        let p = std::env::temp_dir().join(new_id("steward-test-"));
        fs::create_dir(&p).unwrap();
        Self(p)
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
fn task(s: &str) -> Event {
    Event::new(EventKind::UserMessage, s, 1)
}
fn check_history<S: EventStore>(mut s: S)
where
    S::Error: std::fmt::Debug,
{
    let tree = Some(WorkspaceRef::new("one"));
    let b = s.create_root(tree.clone(), Some("author".into())).unwrap();
    let n = s
        .append(&b, vec![task("task"), task("extra")], None, None)
        .unwrap();
    assert_eq!(s.projection(&b).unwrap(), vec![task("task"), task("extra")]);
    assert_eq!(s.young_events(&b).unwrap().len(), 2);
    assert_eq!(s.branch(&b).unwrap().workspace, tree);
    s.record_fold(&b, &n, None, "first".into()).unwrap();
    let next = s.append(&b, vec![task("obsolete")], None, None).unwrap();
    s.record_fold(&b, &next, None, "second".into()).unwrap();
    let end = s
        .append(&b, vec![task("tail")], None, Some(n.clone()))
        .unwrap();
    assert_eq!(s.node(&end).unwrap().supersedes, Some(n.clone()));
    assert_eq!(
        s.projection(&b)
            .unwrap()
            .iter()
            .map(|e| e.payload.as_str())
            .collect::<Vec<_>>(),
        ["task", "first", "second", "tail"]
    );
    assert_eq!(
        s.young_events(&b).unwrap(),
        vec![(end.clone(), task("tail"))]
    );
    assert_eq!(s.raw_chain(&b).unwrap().len(), 4);
    let child = s.fork(&n, ForkOptions::default()).unwrap();
    assert_eq!(s.branch_at(&n).unwrap().id, child);
    assert_eq!(
        s.branch(&child).unwrap().system_prompt.as_deref(),
        Some("author")
    );
    assert_eq!(s.folds(&child).unwrap().len(), 1);
    assert!(s.record_fold(&child, &end, None, "wrong".into()).is_err());
    assert!(s.record_fold(&child, &n, None, String::new()).is_err());
    let blind = s
        .fork(
            &end,
            ForkOptions {
                carry_history: false,
                system_prompt: None,
            },
        )
        .unwrap();
    assert_eq!(s.root_workspace(&blind).unwrap(), tree);
    assert_eq!(s.branch(&blind).unwrap().system_prompt, None);
    assert_eq!(s.raw_chain(&blind).unwrap().len(), 1);
    assert!(s.projection(&blind).unwrap().is_empty());
    assert!(s.folds(&blind).unwrap().is_empty());
}
#[test]
fn causal_contract_on_both_backends() {
    check_history(MemoryStore::default());
    check_history(SqliteStore::in_memory().unwrap());
}

#[test]
fn bonsai_json_delta_checkpoint_and_restore() {
    let tmp = Temp::new();
    let src = tmp.0.join("src");
    fs::create_dir(&src).unwrap();
    for i in 0..45 {
        fs::write(src.join(format!("file{i}")), "abc\n").unwrap();
    }
    let mut store = SqliteStore::open(src.join("state.db")).unwrap();
    let base = store.capture(&src, None, &[]).unwrap();
    assert_eq!(entries(store.connection(), &base).unwrap().len(), 45);
    assert_eq!(store.capture(&src, Some(&base), &[]).unwrap(), base);
    fs::remove_file(src.join("file0")).unwrap();
    fs::write(src.join("file2"), "abc\nmore\n").unwrap();
    let large = "文".repeat(1800);
    fs::create_dir(src.join("nested")).unwrap();
    fs::write(src.join("nested/大"), &large).unwrap();
    let mut id = store.capture(&src, Some(&base), &[]).unwrap();
    let db = store.connection();
    assert_eq!(
        changed_files(db, Some(&base), Some(&id)).unwrap(),
        ["file0", "file2", "nested/大"]
    );
    assert_eq!(read_text(db, &id, "nested/大").unwrap(), large);
    let stats = tree_stats(db).unwrap();
    assert_eq!((stats.keyframes, stats.deltas), (1, 1));
    assert!(stats.delta_bytes < stats.keyframe_bytes);
    assert_eq!(
        db.query_row(
            "SELECT count(*) FROM artifact_blobs WHERE compressed=1",
            [],
            |r| r.get::<_, usize>(0)
        )
        .unwrap(),
        1
    );
    assert!(
        file_diff(db, Some(&base), Some(&id), "file2")
            .unwrap()
            .contains("+more\n")
    );
    let sparse = tmp.0.join("sparse");
    assert_eq!(
        materialize(db, &id, &sparse, &["nested".into()]).unwrap(),
        ["nested/大"]
    );
    assert!(!sparse.join("file1").exists());
    let all = tmp.0.join("all");
    assert_eq!(materialize(db, &id, &all, &[]).unwrap().len(), 45);
    assert!(!all.join("file0").exists());
    assert_eq!(
        fs::read_to_string(all.join("file2")).unwrap(),
        "abc\nmore\n"
    );
    for i in 2..=32 {
        fs::write(src.join("file2"), i.to_string()).unwrap();
        id = store.capture(&src, Some(&id), &[]).unwrap();
        assert_eq!(
            read_text(store.connection(), &id, "file2").unwrap(),
            i.to_string()
        );
    }
    let stats = tree_stats(store.connection()).unwrap();
    assert_eq!((stats.keyframes, stats.deltas), (2, 31));
}

#[test]
fn grep_filters_unique_blobs_and_preserves_requested_paths() {
    let tmp = Temp::new();
    let text = "left and right\n".repeat(400);
    for path in ["a", "b"] {
        fs::write(tmp.0.join(path), &text).unwrap();
    }
    fs::write(tmp.0.join("short"), "left right").unwrap();
    for i in 0..16 {
        fs::write(tmp.0.join(format!("miss{i}")), format!("left {i}")).unwrap();
    }
    let external = vec![b'x'; MAX_BLOB_BYTES as usize + 1];
    fs::write(tmp.0.join("external"), external).unwrap();
    let mut store = SqliteStore::in_memory().unwrap();
    let tree = store.capture(&tmp.0, None, &[]).unwrap();
    let literals = ["left".into(), "right".into()];
    let sha = steward_kernel::sha256_hex(text.as_bytes());
    let short = steward_kernel::sha256_hex(b"left right");
    let all = store
        .grep_candidates(&tree, &[], &literals, Some(u64::MAX))
        .unwrap();
    let a = ("a".into(), sha.clone());
    let b = ("b".into(), sha.clone());
    let small = ("short".into(), short.clone());
    assert_eq!(all.files, [a.clone(), b.clone(), small.clone()]);
    assert_eq!(
        all.blobs,
        [(sha, text), (short, "left right".into())].into()
    );

    let paths = ["./b", "missing", "a", "b"].map(String::from);
    let selected = store.grep_candidates(&tree, &paths, &[], None).unwrap();
    assert_eq!(selected.files, [b.clone(), a, b]);
    let limited = store
        .grep_candidates(&tree, &[], &literals, Some(10))
        .unwrap();
    assert_eq!(limited.files, [small]);
}

#[test]
fn ignore_negations_protection_and_tracked_files() {
    let tmp = Temp::new();
    let dir = &tmp.0;
    for path in [
        "src-tauri/gen/android",
        "src-tauri/gen/ios",
        "protected",
        "target",
    ] {
        fs::create_dir_all(dir.join(path)).unwrap();
    }
    for file in [
        "tracked",
        "src-tauri/gen/android/a",
        "src-tauri/gen/ios/b",
        "protected/secret",
        "target/bin",
    ] {
        fs::write(dir.join(file), "x").unwrap();
    }
    fs::write(dir.join(".gitignore"), "src-tauri/gen/*\n").unwrap();
    fs::write(dir.join(".stewardignore"), "!src-tauri/gen/android/**\n").unwrap();
    let mut s = SqliteStore::in_memory().unwrap();
    let excluded = ["protected".into()];
    let base = s.capture(dir, None, &excluded).unwrap();
    fs::write(dir.join(".gitignore"), "tracked\nsrc-tauri/gen/*\n").unwrap();
    let id = s.capture(dir, Some(&base), &excluded).unwrap();
    assert_eq!(
        steward_kernel_sqlite::list_files(s.connection(), &id).unwrap(),
        [
            ".gitignore",
            ".stewardignore",
            "src-tauri/gen/android/a",
            "tracked"
        ]
    );
}

#[test]
fn fork_rolls_back_materialization_and_sql_failure() {
    let tmp = Temp::new();
    let src = tmp.0.join("w");
    fs::create_dir(&src).unwrap();
    fs::write(src.join("a"), "ok").unwrap();
    let mut s = SqliteStore::in_memory().unwrap();
    let b = s
        .create_root_input(WorkspaceInput::Path(src.clone()), None)
        .unwrap();
    let head = s.branch(&b).unwrap().head;
    let dst = tmp.0.join("fork");
    s.connection().execute_batch("CREATE TRIGGER fail_fork BEFORE INSERT ON branches BEGIN SELECT RAISE(ABORT,'forced error'); END").unwrap();
    assert!(
        s.fork_with_workspace(&head, Some(&dst), None, false)
            .is_err()
    );
    assert!(!dst.exists());
    s.connection()
        .execute_batch("DROP TRIGGER fail_fork")
        .unwrap();
    let fork = s
        .fork_with_workspace(&head, Some(&dst), None, false)
        .unwrap();
    assert_eq!(fs::read(dst.join("a")).unwrap(), b"ok");
    assert_eq!(
        s.branch(&fork).unwrap().workspace_root,
        Some(dst.to_str().unwrap().into())
    );
    fs::write(src.join("z"), vec![0; (MAX_BLOB_BYTES + 1) as usize]).unwrap();
    let tree = s.capture(&src, None, &[]).unwrap();
    let node = s
        .append(&b, vec![task("big")], Some(WorkspaceRef::new(&tree)), None)
        .unwrap();
    assert!(
        file_diff(s.connection(), None, Some(&tree), "z")
            .unwrap()
            .contains("External")
    );
    let target = tmp.0.join("fail");
    assert!(
        s.fork_with_workspace(&node, Some(&target), None, true)
            .is_err()
    );
    assert!(!target.exists());
}

#[cfg(unix)]
#[test]
fn symlinks_modes_and_binary_diffs() {
    use std::os::unix::fs::{PermissionsExt, symlink};
    let tmp = Temp::new();
    let src = tmp.0.join("w");
    fs::create_dir_all(src.join("sub")).unwrap();
    fs::write(src.join("sub/a"), b"a\0b").unwrap();
    symlink(&src, tmp.0.join("link")).unwrap();
    symlink("sub/a", src.join("alias")).unwrap();
    let mut s = SqliteStore::in_memory().unwrap();
    assert!(s.capture(&tmp.0.join("link/sub"), None, &[]).is_err());
    let base = s.capture(&src, None, &[]).unwrap();
    assert_eq!(entries(s.connection(), &base).unwrap().len(), 1);
    assert!(
        file_diff(s.connection(), None, Some(&base), "sub/a")
            .unwrap()
            .starts_with("Binary")
    );
    fs::set_permissions(src.join("sub/a"), fs::Permissions::from_mode(0o711)).unwrap();
    let id = s.capture(&src, Some(&base), &[]).unwrap();
    assert!(
        file_diff(s.connection(), Some(&base), Some(&id), "sub/a")
            .unwrap()
            .contains("+0711")
    );
    let dst = tmp.0.join("out");
    fs::create_dir(&dst).unwrap();
    symlink(&src, dst.join("sub")).unwrap();
    assert!(materialize(s.connection(), &id, &dst, &[]).is_err());
    assert!(materialize(s.connection(), &id, &tmp.0.join("link/new"), &[]).is_err());
    assert!(!src.join("new").exists());
}

#[test]
fn concurrent_writers_keep_all_acknowledged_events() {
    let temp = Temp::new();
    let db = temp.0.join("state");
    let mut store = SqliteStore::open(&db).unwrap();
    let branch = store.create_root(None, None).unwrap();
    let barrier = Arc::new(Barrier::new(2));
    thread::scope(|scope| {
        for _ in 0..2 {
            let mut writer = SqliteStore::open(&db).unwrap();
            let b = &branch;
            let gate = barrier.clone();
            scope.spawn(move || {
                gate.wait();
                for _ in 0..20 {
                    writer.append(b, vec![task("a")], None, None).unwrap();
                }
            });
        }
    });
    assert_eq!(store.raw_chain(&branch).unwrap().len(), 41);
}

#[cfg(unix)]
#[test]
fn racy_cache_and_missing_blob_are_rehashed() {
    let temp = Temp::new();
    fs::write(temp.0.join("a"), "same size").unwrap();
    fs::write(temp.0.join("b"), "different").unwrap();
    let mut store = SqliteStore::in_memory().unwrap();
    let base = store.capture(&temp.0, None, &[]).unwrap();
    // Even a valid blob reference cannot be reused at the one-second boundary.
    store.connection().execute_batch("UPDATE workspace_stat_cache SET sha256=(SELECT sha256 FROM workspace_stat_cache WHERE path='b'),captured_ns=mtime_ns+1000000000 WHERE path='a'").unwrap();
    assert_eq!(store.capture(&temp.0, Some(&base), &[]).unwrap(), base);
    store.connection().execute_batch("DELETE FROM artifact_blobs WHERE sha256=(SELECT sha256 FROM workspace_stat_cache WHERE path='a'); UPDATE workspace_stat_cache SET captured_ns=mtime_ns+1000000001 WHERE path='a'").unwrap();
    assert_eq!(store.capture(&temp.0, Some(&base), &[]).unwrap(), base);
    assert_eq!(
        read_text(store.connection(), &base, "a").unwrap(),
        "same size"
    );
}

#[test]
fn corrupt_parent_cycle_is_bounded_and_node_lookup_stays_local() {
    let mut store = SqliteStore::in_memory().unwrap();
    let branch = store.create_root(None, None).unwrap();
    let root = store.branch(&branch).unwrap().head;
    store
        .connection()
        .execute("UPDATE nodes SET parent=id WHERE id=?1", [&root])
        .unwrap();
    assert_eq!(store.node(&root).unwrap().id, root);
    assert!(store.raw_chain(&branch).is_err());
}
