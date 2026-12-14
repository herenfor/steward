use serde_json::{Value, json};
use steward_kernel::{Event, EventKind, EventStore, WorkspaceRef};
use steward_kernel_sqlite::{SqliteStore, WorkspaceInput};
use std::{
    fs,
    io::{BufRead, BufReader, Write},
    process::{ChildStdin, ChildStdout, Command, Stdio},
};
struct Client {
    input: ChildStdin,
    output: BufReader<ChildStdout>,
}
impl Client {
    fn line(&mut self, bytes: &[u8]) -> Value {
        self.input.write_all(bytes).unwrap();
        self.input.write_all(b"\n").unwrap();
        self.input.flush().unwrap();
        let mut line = String::new();
        assert!(self.output.read_line(&mut line).unwrap() > 0);
        serde_json::from_str(&line).unwrap()
    }
    fn call(&mut self, req: Value) -> Value {
        let res = self.line(&serde_json::to_vec(&req).unwrap());
        assert_eq!(res["ok"], true, "{req} => {res}");
        res["result"].clone()
    }
}

fn requests(command: &mut Command, requests: &[Value]) -> Vec<Value> {
    let mut child = command.stdin(Stdio::piped()).stdout(Stdio::piped()).spawn().unwrap();
    let mut client = Client {
        input: child.stdin.take().unwrap(),
        output: BufReader::new(child.stdout.take().unwrap()),
    };
    let results = requests.iter().map(|q| client.line(q.to_string().as_bytes())).collect();
    drop(client);
    assert!(child.wait().unwrap().success());
    results
}

#[test]
fn doctor_and_stat_cache_overrides_are_process_local() {
    let bridge = env!("CARGO_BIN_EXE_steward-kernel-bridge");
    let doctor = requests(Command::new(bridge).arg(":memory:").env("STEWARD_SQLITE_JOURNAL", "WAL"),
        &[json!({"op":"ping"}), json!({"op":"create_root"})]);
    assert!(doctor.iter().all(|r| r["ok"] == true));

    let dir = std::env::temp_dir().join(steward_kernel::new_id("cache-"));
    fs::create_dir(&dir).unwrap();
    fs::write(dir.join("a"), "original").unwrap();
    fs::write(dir.join("b"), "poisoned").unwrap();
    let path = dir.join("session.db");
    let mut store = SqliteStore::open(&path).unwrap();
    let base = store.capture(&dir, None, &[]).unwrap();
    store.connection().execute_batch("UPDATE workspace_stat_cache SET
        sha256=(SELECT sha256 FROM workspace_stat_cache WHERE path='b'),
        captured_ns=mtime_ns+1000000001 WHERE path='a'").unwrap();
    drop(store);
    let capture = |mode| requests(Command::new(bridge).arg(&path).env("STEWARD_STAT_CACHE", mode),
        &[json!({"op":"capture","workspace_dir":dir})]).remove(0);
    let invalid = capture("bad");
    assert!(invalid["error"].as_str().unwrap().contains("invalid STEWARD_STAT_CACHE"));
    let cached = capture("oN");
    assert_eq!(cached["ok"], true);
    assert_ne!(cached["result"]["tree_id"], base);
    assert_eq!(capture("OFF")["result"]["tree_id"], base);
    assert_eq!(capture("auto")["result"]["tree_id"], base);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn read_only_protocol_and_atomic_boundary_append() {
    let bridge = env!("CARGO_BIN_EXE_steward-kernel-bridge");
    let dir = std::env::temp_dir().join(steward_kernel::new_id("read-only-"));
    let ws = dir.join("work");
    let path = dir.join("session.db");
    let pool = dir.join("pool.db");
    let out = dir.join("forbidden");
    fs::create_dir_all(&ws).unwrap();
    fs::write(ws.join("note"), "before").unwrap();
    let mut store = SqliteStore::open_with_pool(&path, Some(&pool)).unwrap();
    let b = store.create_root_input(WorkspaceInput::Path(ws.clone()), None).unwrap();
    let claim = store.record_claim(&b, "original", &["note".into()]).unwrap();
    let numeric = store.record_claim(&b, "legacy", &["note".into()]).unwrap();
    store.connection().execute("UPDATE claims SET id='42' WHERE id=?", [numeric]).unwrap();
    fs::write(ws.join("note"), "after").unwrap();
    let tree = store.capture(&ws, None, &[]).unwrap();
    let n = store.append(&b, vec![Event::new(EventKind::UserMessage, "changed", 1)],
        Some(WorkspaceRef::new(&tree)), None).unwrap();
    let msg = store.enqueue_inbox(&b, "pending", false).unwrap();
    drop(store);
    let before = (fs::read(&path).unwrap(), fs::read(&pool).unwrap());
    let mut reads = vec![
        json!({"op":"pending_inbox","branch":b}),
        json!({"op":"stale_claims","branch":b,"mark_reported":false}),
        json!({"op":"read_text","tree_id":tree,"path":"note"}),
        json!({"op":"node","node":n}), json!({"op":"branch_at","node":n}),
        json!({"op":"workspace_files","workspace_dir":ws}),
        json!({"op":"ignore_patterns","workspace_dir":ws}),
        json!({"op":"is_ignored","relative":"note","patterns":[],"is_dir":false}),
        json!({"op":"changed_files","head_tree":tree}),
        json!({"op":"file_diff","head_tree":tree,"path":"note"}),
        json!({"op":"tree_diff","head_tree":tree}),
    ];
    for op in ["ping", "branches", "tree_stats", "database_files"] {
        reads.push(json!({"op":op}));
    }
    for op in ["branch", "raw_chain", "root_workspace", "projection", "young_events", "verification_lock", "folds", "receipts"] {
        reads.push(json!({"op":op,"branch":b}));
    }
    for op in ["list_files", "entries", "grep_candidates"] {
        reads.push(json!({"op":op,"tree_id":tree}));
    }
    let append = json!({"op":"append","branch":b,"events":[{"kind":"boundary","payload":"pending","created_ms":2}],
        "receipts":[{"command":"test","exit_code":0,"output":"ok"}],"consume_inbox_ids":[msg],"report_claim_ids":[claim,42]});
    let writes = [
        json!({"op":"create_root"}), append.clone(),
        json!({"op":"fork","node":n,"carry_history":true,"workspace_dir":out}),
        json!({"op":"fork_in_place","node":n,"carry_history":true,"workspace_root":ws}),
        json!({"op":"require_verification","branch":b}), json!({"op":"clear_verification","branch":b}),
        json!({"op":"set_state","branch":b,"state":"RUNNING"}),
        json!({"op":"record_fold","branch":b,"checkpoint_node":n,"receipt":"ok"}),
        json!({"op":"record_claim","branch":b,"text":"text","paths":["note"]}),
        json!({"op":"stale_claims","branch":b}),
        json!({"op":"record_receipt","branch":b,"node":n,"command":"test","exit_code":0,"output":"ok"}),
        json!({"op":"enqueue_inbox","branch":b,"content":"queue","supersedes":false}),
        json!({"op":"consume_inbox","branch":b}), json!({"op":"capture","workspace_dir":ws}),
        json!({"op":"merge_trees","base_tree":tree,"slices":[]}), json!({"op":"race_base","tree_id":tree}),
        json!({"op":"materialize","tree_id":tree,"target":out}),
    ];
    let count = reads.len();
    reads.extend(writes);
    let response = requests(Command::new(bridge).arg(&path).arg("--blob-pool").arg(&pool)
        .arg("--read-only").env("STEWARD_SQLITE_JOURNAL", "invalid"), &reads);
    for (i, r) in response.iter().enumerate() {
        if i < count {
            assert_eq!(r["ok"], true, "{} => {r}", reads[i]);
        } else {
            assert!(r["error"].as_str().unwrap().contains("store is opened read-only"), "{} => {r}", reads[i]);
        }
    }
    assert_eq!(response[0]["result"]["messages"][0]["consumed"], false);
    assert_eq!(response[1]["result"]["claims"][0]["reported"], false);
    assert_eq!(response[2]["result"]["text"], "after");
    assert!(!out.exists());
    assert_eq!(before, (fs::read(&path).unwrap(), fs::read(&pool).unwrap()));

    let results = requests(Command::new(bridge).arg(&path).arg("--blob-pool").arg(&pool), &[
        append, json!({"op":"receipts","branch":b}), reads[0].clone(), reads[1].clone(),
    ]);
    let receipt = &results[1]["result"]["receipts"][0];
    assert_eq!(results[0]["ok"], true);
    assert_eq!(results[0]["result"]["receipt_ids"], json!([receipt["id"]]));
    assert_eq!(results[0]["result"]["node"], receipt["node_id"]);
    assert_eq!(results[2]["result"]["messages"], json!([]));
    assert_eq!(results[3]["result"]["claims"], json!([]));
    fs::remove_dir_all(dir).unwrap();
}
#[test]
fn pooled_session_requires_pool_argument() {
    let temp = std::env::temp_dir().join(steward_kernel::new_id("steward-pool-"));
    fs::create_dir(&temp).unwrap();
    let session = temp.join("session.db");
    let bridge = env!("CARGO_BIN_EXE_steward-kernel-bridge");
    let created = Command::new(bridge).arg(&session).arg("--blob-pool").arg(temp.join("blobs.db")).output().unwrap();
    assert!(created.status.success());
    let missing = Command::new(bridge).arg(&session).output().unwrap();
    assert!(!missing.status.success());
    assert!(String::from_utf8_lossy(&missing.stderr).contains("requires --blob-pool"));
    let maintenance = |op: &str| {
        let result = Command::new(bridge).arg(op).arg(&session).output().unwrap();
        assert!(result.status.success(), "{result:?}");
        serde_json::from_slice::<Value>(&result.stdout).unwrap()
    };
    assert_eq!(maintenance("--inspect-session"),
        json!({"blob_storage":"pool.v1","inline_bytes":null,"legacy_logs":[]}));
    assert_eq!(maintenance("--prune-stat-cache"), json!({"removed_rows":0}));
    let out = temp.join("standalone.db");
    let export = Command::new(bridge).arg("--export-inline").arg(&session)
        .arg("--blob-pool").arg(temp.join("blobs.db")).arg("--out").arg(&out)
        .args(["--workspace-exclusions", "[\"private\"]", "--active-branch", "branch"])
        .output().unwrap();
    assert!(export.status.success(), "{export:?}");
    let standalone = SqliteStore::open_read_only(&out, None).unwrap();
    let meta = |key| standalone.connection().query_row(
        "SELECT value FROM store_meta WHERE key=?", [key], |r| r.get::<_, String>(0),
    ).unwrap();
    assert_eq!(meta("exported_active_branch"), "branch");
    assert_eq!(meta("workspace_exclusions"), "[\"private\"]");
    let response = requests(Command::new(bridge).arg(&out).arg("--read-only"), &[json!({"op":"create_root"})]);
    assert!(response[0]["error"].as_str().unwrap().contains("read-only"));
    fs::remove_dir_all(temp).unwrap();
}

#[test]
fn whole_protocol_over_pipes() {
    let temp = std::env::temp_dir().join(steward_kernel::new_id("steward-jsonl-"));
    let dir = temp.join("work");
    fs::create_dir_all(&dir).unwrap();
    fs::write(dir.join("note"), "before\n").unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_steward-kernel-bridge"))
        .arg(dir.join("state.db"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut c = Client {
        input: child.stdin.take().unwrap(),
        output: BufReader::new(child.stdout.take().unwrap()),
    };
    for bad in [&b"{"[..], b"\xff", br#"{"op":"no_such_operation"}"#] {
        assert_eq!(c.line(bad)["ok"], false);
    }
    assert_eq!(c.call(json!({"op":"ping"}))["version"], 1);
    let db = dir.join("state.db").canonicalize().unwrap();
    let expected: Vec<_> = ["", "-journal", "-shm", "-wal"]
        .iter()
        .map(|suffix| format!("{}{suffix}", db.display()))
        .collect();
    assert_eq!(
        c.call(json!({"op":"database_files"}))["files"],
        json!(expected)
    );
    fs::write(dir.join(".gitignore"), "*.py[cod]\n").unwrap();
    fs::write(dir.join("cache.pyc"), "bytes").unwrap();
    fs::write(dir.join("private"), "secret").unwrap();
    #[cfg(unix)]
    std::os::unix::fs::symlink(&db, dir.join("alias")).unwrap();
    assert_eq!(
        c.call(json!({"op":"workspace_files","workspace_dir":dir,"protected":["private"]}))["files"],
        json!([".gitignore", "note"])
    );
    assert_eq!(c.call(json!({"op":"tree_stats"}))["trees"], 0);
    fs::remove_file(dir.join(".gitignore")).unwrap();
    fs::remove_file(dir.join("private")).unwrap();
    fs::remove_file(dir.join("cache.pyc")).unwrap();
    let b =
        c.call(json!({"op":"create_root","workspace_dir":dir,"system_prompt":"author"}))["branch"]
            .clone();
    let root = c.call(json!({"op":"branch","branch":b}))["head"].clone();
    let base = c.call(json!({"op":"root_workspace","branch":b}))["workspace"].clone();
    let claim=c.call(json!({"op":"record_claim","branch":b,"text":"file exists","paths":["./note"]}))["claim_id"].clone();
    for paths in [json!(["../bad"]), json!([]), json!(["missing"])] {
        assert_eq!(
            c.line(
                json!({"op":"record_claim","branch":b,"text":"x","paths":paths})
                    .to_string()
                    .as_bytes()
            )["ok"],
            false
        );
    }
    assert_eq!(
        c.call(json!({"op":"stale_claims","branch":b}))["claims"],
        json!([])
    );
    fs::write(dir.join("note"), "after\n").unwrap();
    let tree =
        c.call(json!({"op":"capture","workspace_dir":dir,"base_tree_id":base}))["tree_id"].clone();
    assert_ne!(tree, base);
    let n=c.call(json!({"op":"append","branch":b,"workspace":tree,"supersedes":root,"events":[{"kind":"user_message","payload":"task","created_ms":1}]}))["node"].clone();
    assert_eq!(c.call(json!({"op":"branch","branch":b}))["workspace"], tree);
    assert_eq!(
        c.call(json!({"op":"node","node":n})),
        c.call(json!({"op":"raw_chain","branch":b}))["nodes"][1]
    );
    let claims = c.call(json!({"op":"stale_claims","branch":b}));
    assert_eq!(claims["claims"][0]["id"], claim);
    assert_eq!(claims["claims"][0]["anchors"][0]["path"], "note");
    assert_eq!(
        c.call(json!({"op":"stale_claims","branch":b}))["claims"],
        json!([])
    );
    assert_eq!(c.call(json!({"op":"branch_at","node":root}))["id"], b);
    assert_eq!(
        c.call(json!({"op":"raw_chain","branch":b}))["nodes"][1]["supersedes"],
        root
    );
    let fold=c.call(json!({"op":"record_fold","branch":b,"checkpoint_node":n,"receipt":"summary"}))["fold_id"].clone();
    assert_eq!(
        c.call(json!({"op":"folds","branch":b}))["folds"][0]["id"],
        fold
    );
    assert_eq!(
        c.call(json!({"op":"projection","branch":b}))["events"][1]["kind"],
        "fold_receipt"
    );
    assert_eq!(
        c.call(json!({"op":"young_events","branch":b}))["events"],
        json!([])
    );
    let fork = c.call(json!({"op":"fork","node":n,"carry_history":false}))["branch"].clone();
    assert_eq!(
        c.call(json!({"op":"root_workspace","branch":fork}))["workspace"],
        tree
    );
    assert_eq!(
        c.call(json!({"op":"set_state","branch":b,"state":"RUNNING"}))["state"],
        "RUNNING"
    );
    for code in [0, 1] {
        c.call(json!({"op":"record_receipt","branch":b,"node":n,"command":format!("{}end","甲".repeat(4000)),"exit_code":code,"output":format!("prefix{}","乙".repeat(8192))}));
    }
    for query in [
        json!({"op":"receipts","branch":b}),
        json!({"op":"receipts","branch":b,"limit":null}),
    ] {
        let all = c.call(query);
        let rows = all["receipts"].as_array().unwrap();
        assert_eq!(rows.len(), 2);
        assert!(rows[0]["id"].as_i64() < rows[1]["id"].as_i64());
    }
    assert_eq!(
        c.call(json!({"op":"receipts","branch":b,"limit":0}))["receipts"],
        json!([])
    );
    let receipts = c.call(json!({"op":"receipts","branch":b,"limit":1}));
    let receipt = &receipts["receipts"][0];
    assert_eq!(receipt["command"], "甲".repeat(4000));
    assert_eq!(receipt["output"], "乙".repeat(8192));
    assert_eq!(receipt["workspace"], tree);
    assert_eq!(receipt["exit_code"], 1);
    for (msg, supersedes) in [("old", false), ("replace", true), ("last", false)] {
        c.call(json!({"op":"enqueue_inbox","branch":b,"content":msg,"supersedes":supersedes}));
    }
    let blank = json!({"op":"enqueue_inbox","branch":b,"content":"  \n\t","supersedes":true});
    assert_eq!(c.line(blank.to_string().as_bytes())["ok"], false);
    let messages = c.call(json!({"op":"consume_inbox","branch":b}))["messages"]
        .as_array()
        .unwrap()
        .clone();
    assert_eq!(
        messages
            .iter()
            .map(|v| v["content"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["replace", "last"]
    );
    assert_eq!(
        c.call(json!({"op":"consume_inbox","branch":b}))["messages"],
        json!([])
    );
    assert_eq!(
        c.call(json!({"op":"list_files","tree_id":tree}))["files"],
        json!(["note"])
    );
    assert_eq!(
        c.call(json!({"op":"entries","tree_id":tree}))["entries"][0]["size"],
        6
    );
    assert_eq!(
        c.call(json!({"op":"read_text","tree_id":tree,"path":"note"}))["text"],
        "after\n"
    );
    let sha = steward_kernel::sha256_hex(b"after\n");
    assert_eq!(
        c.call(json!({"op":"grep_candidates","tree_id":tree})),
        json!({"blobs":{&sha:"after\n"},"files":[["note",sha]]})
    );
    assert_eq!(
        c.call(json!({"op":"changed_files","base_tree":base,"head_tree":tree}))["files"],
        json!(["note"])
    );
    let diff =
        c.call(json!({"op":"file_diff","base_tree":base,"head_tree":tree,"path":"note"}))["diff"]
            .clone();
    assert!(diff.as_str().unwrap().contains("-before\n+after\n"));
    assert_eq!(
        c.call(json!({"op":"tree_diff","base_tree":base,"head_tree":tree}))["diff"],
        diff
    );
    assert_eq!(
        c.call(json!({"op":"materialize","tree_id":tree,"target":temp.join("out")}))["paths"],
        json!(["note"])
    );
    assert_eq!(
        fs::read_to_string(temp.join("out/note")).unwrap(),
        "after\n"
    );
    assert_eq!(c.call(json!({"op":"tree_stats"}))["deltas"], 1);
    drop(c);
    assert!(child.wait().unwrap().success());
    fs::remove_dir_all(temp).unwrap();
}
