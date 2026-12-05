use std::path::Path;

pub fn normalise_path(path: &str) -> Result<String, String> {
    if path.trim().is_empty() || path.contains('\0') {
        return Err("path must be a non-empty string".to_owned());
    }
    let mut text = path.trim().replace('\\', "/");
    while let Some(rest) = text.strip_prefix("./") {
        text = rest.to_owned();
    }
    let b = text.as_bytes();
    let drive = b.len() >= 2
        && b[0].is_ascii_alphabetic()
        && b[1] == b':'
        && (b.len() == 2 || b[2] == b'/');
    if text.starts_with('/') || drive {
        return Err(format!("invalid absolute path: {path}"));
    }
    let parts: Vec<&str> = text
        .split('/')
        .filter(|p| !p.is_empty() && *p != ".")
        .collect();
    if parts.is_empty() || parts.contains(&"..") {
        return Err(format!("invalid relative path: {path}"));
    }
    Ok(parts.join("/"))
}

pub fn is_safe_relative(path: &Path) -> bool {
    path.to_str()
        .is_some_and(|text| normalise_path(text).is_ok())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn colons_are_not_necessarily_drive_prefixes() {
        for path in ["C:", "c:/path", r"Z:\absolute"] {
            assert!(normalise_path(path).is_err());
        }
        for path in ["a:b", "snap:1.txt", "1:/file"] {
            assert_eq!(normalise_path(path).as_deref(), Ok(path));
        }
    }
}
