use std::env;
use std::ffi::{CString, c_char, c_int, c_ulong, c_void};
use std::fs::{self, File};
use std::io;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::ptr;

const CLONE_NEWNS: c_int = 0x00020000;
const CLONE_NEWUSER: c_int = 0x10000000;
const CLONE_NEWNET: c_int = 0x40000000;
const MS_RDONLY: c_ulong = 1;
const MS_NOSUID: c_ulong = 2;
const MS_NODEV: c_ulong = 4;
const MS_BIND: c_ulong = 4096;
const MS_REC: c_ulong = 16384;
const MS_PRIVATE: c_ulong = 1 << 18;
const PR_SET_NO_NEW_PRIVS: c_int = 38;

unsafe extern "C" {
    fn getuid() -> u32;
    fn getgid() -> u32;
    fn unshare(flags: c_int) -> c_int;
    fn mount(src: *const c_char, dst: *const c_char, kind: *const c_char,
             flags: c_ulong, data: *const c_void) -> c_int;
    fn prctl(op: c_int, ...) -> c_int;
    fn socket(domain: c_int, kind: c_int, protocol: c_int) -> c_int;
    fn ioctl(fd: c_int, request: c_ulong, ...) -> c_int;
}

fn checked(rc: c_int) -> io::Result<c_int> {
    if rc < 0 { Err(io::Error::last_os_error()) } else { Ok(rc) }
}

fn loopback() -> io::Result<()> {
    // AF_INET, SOCK_DGRAM. Only reachable after creating a new network namespace.
    let fd = checked(unsafe { socket(2, 2, 0) })?;
    let socket = unsafe { OwnedFd::from_raw_fd(fd) };
    // Linux ifreq: IFNAMSIZ bytes followed by a union containing short ifr_flags.
    #[repr(C)]
    struct IfReq { name: [u8; 16], flags: i16, padding: [u8; 22] }
    let mut req = IfReq { name: [0; 16], flags: 0, padding: [0; 22] };
    req.name[..2].copy_from_slice(b"lo");
    checked(unsafe { ioctl(socket.as_raw_fd(), 0x8913, &mut req) })?; // SIOCGIFFLAGS
    req.flags |= 1; // IFF_UP
    checked(unsafe { ioctl(socket.as_raw_fd(), 0x8914, &req) })?;
    Ok(())
}

fn private_mounts(physical: &Path, isolate_net: bool) -> io::Result<File> {
    let (uid, gid) = unsafe { (getuid(), getgid()) };
    let flags = CLONE_NEWUSER | CLONE_NEWNS | if isolate_net { CLONE_NEWNET } else { 0 };
    checked(unsafe { unshare(flags) })?;
    fs::write("/proc/self/uid_map", format!("{uid} {uid} 1\n"))?;
    fs::write("/proc/self/setgroups", "deny\n")?;
    fs::write("/proc/self/gid_map", format!("{gid} {gid} 1\n"))?;
    checked(unsafe { mount(ptr::null(), c"/".as_ptr(), ptr::null(), MS_REC | MS_PRIVATE, ptr::null()) })?;
    if isolate_net {
        loopback()?;
    }
    // Pin the *new* namespace's vfsmount before covering its path. A directory
    // opened before unshare belongs to the old namespace and cannot be bound.
    let source = File::open(physical)?;
    tmpfs(Path::new("/tmp"), false)?;
    Ok(source)
}

fn tmpfs(path: &Path, readonly: bool) -> io::Result<()> {
    let dst = CString::new(path.as_os_str().as_bytes())?;
    let flags = MS_NODEV | MS_NOSUID | if readonly { MS_RDONLY } else { 0 };
    let options = if readonly { c"size=4k,mode=0555" } else { c"size=256m,mode=1777" };
    // Both strings are live, NUL-terminated buffers for the duration of mount(2).
    checked(unsafe { mount(c"tmpfs".as_ptr(), dst.as_ptr(), c"tmpfs".as_ptr(), flags, options.as_ptr().cast()) })?;
    Ok(())
}

fn bind(source: &File, logical: &Path) -> io::Result<()> {
    // The open directory still designates scratch after hiding /tmp and the store.
    let src = CString::new(format!("/proc/self/fd/{}", source.as_raw_fd()))?;
    let dst = CString::new(logical.as_os_str().as_bytes())?;
    checked(unsafe { mount(src.as_ptr(), dst.as_ptr(), ptr::null(), MS_BIND | MS_REC, ptr::null()) })?;
    checked(unsafe { prctl(PR_SET_NO_NEW_PRIVS, 1 as c_ulong, 0 as c_ulong, 0 as c_ulong, 0 as c_ulong) })?;
    Ok(())
}

pub fn check() -> io::Result<()> {
    let source = private_mounts(Path::new("/usr"), false)?;
    let dst = Path::new("/tmp/probe");
    fs::create_dir(dst)?;
    tmpfs(dst, true)?;
    bind(&source, dst)
}

pub fn enter(physical: &Path, logical: &Path, mut masks: Vec<PathBuf>, isolate_net: bool) -> io::Result<()> {
    if logical.starts_with(physical) || physical.starts_with(logical) || logical == Path::new("/tmp") {
        return Err(io::Error::other("expected disjoint physical and logical roots"));
    }
    if let Some(home) = env::var_os("HOME").map(PathBuf::from) {
        masks.extend([".ssh", ".aws", ".gnupg", ".config/steward", ".local/state/steward"]
            .map(|name| home.join(name)));
    }
    for name in ["STEWARD_HOME", "STEWARD_STORE_DIR", "XDG_STATE_HOME", "XDG_CONFIG_HOME"] {
        if let Some(value) = env::var_os(name).filter(|s| !s.is_empty()) {
            let mut path = PathBuf::from(value);
            if name.starts_with("XDG_") {
                path.push("steward");
            }
            masks.push(path);
        }
    }
    let mut dirs = Vec::new();
    for path in masks {
        if path.try_exists()? {
            let path = path.canonicalize()?;
            if !logical.starts_with(&path) && !path.starts_with(logical) && !path.starts_with("/tmp") {
                dirs.push(path);
            }
        }
    }
    dirs.sort();
    dirs.dedup();
    let source = private_mounts(physical, isolate_net)?;
    if logical.starts_with("/tmp") {
        fs::create_dir_all(logical)?;
    }
    for dir in dirs {
        if dir.try_exists()? {
            tmpfs(&dir, true)?;
        }
    }
    bind(&source, logical)
}
