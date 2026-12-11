use serde_json::{Value, json};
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
