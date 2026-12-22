//! Standalone, single-threaded launcher. No SQLite handles or JSONL pipe are inherited.
#[cfg(target_os = "linux")]
mod linux;

use std::env;
use std::ffi::OsString;
use std::fs::{File, OpenOptions};
use std::path::{Path, PathBuf};
use std::process::Command;

const BACKEND: &str = "linux-userns-bind";

#[cfg(target_os = "linux")]
pub use linux::check;

#[cfg(not(target_os = "linux"))]
pub fn check() -> std::io::Result<()> {
    Err(std::io::Error::other("Linux namespaces are unavailable"))
}

fn capability() -> Result<(), String> {
    if env::var("STEWARD_SANDBOX").as_deref() == Ok("off") {
        return Err("sandbox disabled".into());
    }
    if !cfg!(target_os = "linux") {
        return Err("Linux user and mount namespaces are unavailable".into());
    }
    // Test actual mounts in a disposable process, not a sysctl or UID heuristic.
    let output = env::current_exe()
        .and_then(|exe| Command::new(exe).arg("--sandbox-check").output())
        .map_err(|e| e.to_string())?;
    if output.status.success() {
        Ok(())
    } else {
        Err(format!(
            "{}: {}",
            output.status,
            String::from_utf8_lossy(&output.stderr).trim()
        ))
    }
}

pub fn probe() -> serde_json::Value {
    match capability() {
        Ok(()) => serde_json::json!({"supported":true, "backend":BACKEND, "reason":null}),
        Err(reason) => serde_json::json!({"supported":false, "backend":"none", "reason":reason}),
    }
}

pub fn exec(args: &[OsString]) -> Result<(), Box<dyn std::error::Error>> {
    let mut args = args.iter();
    let (mut physical, mut logical) = (None, None);
    let mut masks = Vec::new();
    let mut bash_files = None;
    let mut isolate_net = false;
    let mut probed = false;
    loop {
        let arg = args.next().ok_or(super::USAGE)?;
        match arg.to_str() {
            Some("--physical-root") => physical = args.next(),
            Some("--logical-cwd") => logical = args.next(),
            Some("--mask") => masks.push(PathBuf::from(args.next().ok_or(super::USAGE)?)),
            Some("--private-tmp") => (), // Always private on this backend.
            Some("--isolate-net") => isolate_net = true,
            Some("--probed") => probed = true,
            Some("--bash-files") => {
                let script = File::open(args.next().ok_or(super::USAGE)?)?;
                let output = OpenOptions::new()
                    .write(true)
                    .open(args.next().ok_or(super::USAGE)?)?;
                bash_files = Some((script, output));
            }
            Some("--") => break,
            _ => return Err(super::USAGE.into()),
        }
    }
    let mut command = Command::new(args.next().ok_or(super::USAGE)?);
    command.args(args);
    if let Some((script, output)) = bash_files {
        // File descriptors, not spill paths, cross the mount boundary.
        command
            .stdin(script)
            .stderr(output.try_clone()?)
            .stdout(output);
    }
    let physical = Path::new(physical.ok_or(super::USAGE)?).canonicalize()?;
    let logical = Path::new(logical.ok_or(super::USAGE)?).canonicalize()?;
    if !physical.is_dir() || !logical.is_dir() {
        return Err("expected workspace directories".into());
    }
    let policy = env::var("STEWARD_SANDBOX").unwrap_or_default();
    let supported = if physical == logical || policy == "off" {
        Err("sandbox disabled or workspace is not scratch".into())
    } else if probed && cfg!(target_os = "linux") {
        Ok(())
    } else {
        capability()
    };
    let (cwd, backend) = match supported {
        Ok(()) => {
            #[cfg(target_os = "linux")]
            linux::enter(&physical, &logical, masks, isolate_net)?;
            command
                .env("TMPDIR", "/tmp")
                .env("TEMP", "/tmp")
                .env("TMP", "/tmp");
            (&logical, BACKEND)
        }
        Err(reason) if policy == "require" || isolate_net => return Err(reason.into()),
        Err(_) => (&physical, "none"),
    };
    command
        .current_dir(cwd)
        .env("PWD", cwd)
        .env("STEWARD_WORKSPACE", cwd)
        .env("STEWARD_SANDBOX_BACKEND", backend);
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        // No supervisor process: the runtime's PGID and token survive execvp.
        Err(command.exec().into())
    }
    #[cfg(not(unix))]
    std::process::exit(command.status()?.code().unwrap_or(1))
}
