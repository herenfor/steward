use std::path::Path;

pub fn normalise_path(path: &str) -> Result<String, String> {
    if path.trim().is_empty() || path.contains('\0') {
        return Err("path must be a non-empty string".to_owned());
    }
    let mut text = path.trim().replace('\\', "/");
    while let Some(rest) = text.strip_prefix("./") {
        text = rest.to_owned();
    }
    if text.starts_with('/') || text.as_bytes().get(1) == Some(&b':') {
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
