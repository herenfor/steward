mod sandbox;

use std::io::{self, BufRead, Write};
use std::path::Path;

use steward_kernel_bridge::Bridge;
use steward_kernel_sqlite::maintenance::{
    export_inline_with_meta, inspect_session, migrate_session, prune_stat_cache, sweep_pool,
};

const USAGE: &str = "usage: steward-kernel-bridge <sqlite-path> [--blob-pool <path>] [--read-only]
  --sandbox-probe
  --sandbox-exec --physical-root <scratch> --logical-cwd <cwd> [--private-tmp] [--mask <dir>] [--isolate-net] -- <program> [args...]
  --inspect-session <session>
  --prune-stat-cache <session>
  --migrate-session <session> --blob-pool <pool>
  --sweep-pool <pool> --sessions-dir <dir> [--dry-run]
  --export-inline <session> --blob-pool <pool> --out <out> [--active-branch <id>] [--workspace-exclusions <json>]";

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    if args.first().is_some_and(|arg| arg == "-V" || arg == "--version") {
        println!("steward-kernel-bridge {}", env!("CARGO_PKG_VERSION"));
        return Ok(());
    }
    let mut bridge = match args.as_slice() {
        [op] if op == "--sandbox-probe" => {
            println!("{}", sandbox::probe());
            return Ok(());
        }
        [op] if op == "--sandbox-check" => {
            sandbox::check()?;
            return Ok(());
        }
        [op, rest @ ..] if op == "--sandbox-exec" => return sandbox::exec(rest),
        [op, session] if op == "--inspect-session" => {
            let s = inspect_session(Path::new(session))?;
            println!("{}", serde_json::json!({"blob_storage":s.blob_storage,"inline_bytes":s.inline_bytes,"legacy_logs":s.legacy_logs}));
            return Ok(());
        }
        [op, session] if op == "--prune-stat-cache" => {
            let removed = prune_stat_cache(Path::new(session))?;
            println!("{}", serde_json::json!({"removed_rows":removed}));
            return Ok(());
        }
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
        [op, session, flag, pool, dest, out, rest @ ..] if op == "--export-inline" && flag == "--blob-pool" && dest == "--out" => {
            let (mut branch, mut exclusions) = (None, None);
            for pair in rest.chunks(2) {
                let [key, value] = pair else { return Err(USAGE.into()) };
                let value = value.to_str().ok_or("expected a UTF-8 export option")?;
                match key.to_str() {
                    Some("--active-branch") if branch.is_none() => branch = Some(value),
                    Some("--workspace-exclusions") if exclusions.is_none() => exclusions = Some(value),
                    _ => return Err(USAGE.into()),
                }
            }
            let count = export_inline_with_meta(Path::new(session), Path::new(pool), Path::new(out), branch, exclusions)?;
            println!("{}", serde_json::json!({"blobs_copied":count}));
            return Ok(());
        }
        [path] if !path.as_encoded_bytes().starts_with(b"--") => Bridge::open(path)?,
        [path, flag] if flag == "--read-only" => Bridge::open_read_only(path, None)?,
        [path, flag, pool] if flag == "--blob-pool" => Bridge::open_with_pool(path, Some(Path::new(pool)))?,
        [path, flag, pool, ro] | [path, ro, flag, pool] if flag == "--blob-pool" && ro == "--read-only" => {
            Bridge::open_read_only(path, Some(Path::new(pool)))?
        }
        _ => return Err(USAGE.into()),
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
