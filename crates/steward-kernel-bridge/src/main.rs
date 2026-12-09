use std::io::{self, BufRead, Write};

use steward_kernel_bridge::Bridge;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let path = std::env::args_os()
        .nth(1)
        .ok_or("usage: steward-kernel-bridge <sqlite-path>")?;
    if path == "-V" || path == "--version" {
        println!("steward-kernel-bridge {}", env!("CARGO_PKG_VERSION"));
        return Ok(());
    }
    let mut bridge = Bridge::open(path)?;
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
