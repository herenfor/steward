use std::io::{self, BufRead, Write};
use std::path::Path;

use steward_kernel_bridge::Bridge;
use steward_kernel_sqlite::maintenance::{migrate_session, sweep_pool, export_inline};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    if args.first().is_some_and(|arg| arg == "-V" || arg == "--version") {
        println!("steward-kernel-bridge {}", env!("CARGO_PKG_VERSION"));
        return Ok(());
    }
    let mut bridge = match args.as_slice() {
        [op, session, flag, pool] if op == "--migrate-session" && flag == "--blob-pool" => {
            let s = migrate_session(Path::new(session), Path::new(pool))?;
            println!("{}", serde_json::json!({"skipped":s.skipped,"migrated":!s.skipped,"blobs_copied":s.blobs_copied,"bytes_before":s.bytes_before,"bytes_after":s.bytes_after}));
            return Ok(());
        }
        [op, pool, flag, dir, rest @ ..] if op == "--sweep-pool" && flag == "--sessions-dir" && (rest.is_empty() || matches!(rest, [arg] if arg == "--dry-run")) => {
            let s = sweep_pool(Path::new(pool), Path::new(dir), !rest.is_empty())?;
            println!("{}", serde_json::json!({"kept_blobs":s.kept_blobs,"removed_blobs":s.removed_blobs,"bytes_before":s.bytes_before,"bytes_after":s.bytes_after}));
            return Ok(());
        }
        [op, session, flag, pool, dest, out] if op == "--export-inline" && flag == "--blob-pool" && dest == "--out" => {
            let count = export_inline(Path::new(session), Path::new(pool), Path::new(out))?;
            println!("{}", serde_json::json!({"blobs_copied":count}));
            return Ok(());
        }
        [path] => Bridge::open(path)?,
        [path, flag, pool] if flag == "--blob-pool" => Bridge::open_with_pool(path, Some(Path::new(pool)))?,
        _ => return Err("usage: steward-kernel-bridge <sqlite-path> [--blob-pool <path>] | --migrate-session <session> --blob-pool <pool> | --sweep-pool <pool> --sessions-dir <dir> [--dry-run] | --export-inline <session> --blob-pool <pool> --out <out>".into()),
    };
    let mut stdout = io::BufWriter::new(io::stdout().lock());
    for line in io::stdin().lock().split(b'\n') {
        let bytes = line?;
        match std::str::from_utf8(&bytes) {
            Ok(text) => serde_json::to_writer(&mut stdout, &bridge.handle_json(text))?,
            Err(_) => {
                stdout.write_all(br#"{"ok":false,"error":"invalid request: expected UTF-8"}"#)?
            }
        }
        stdout.write_all(b"\n")?;
        stdout.flush()?;
    }
    Ok(())
}
