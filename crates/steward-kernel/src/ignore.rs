use std::path::Path;

#[derive(Clone, Debug)]
pub struct IgnoreRule {
    pattern: String,
    tokens: Vec<Token>,
    pub negated: bool,
    pub dir_only: bool,
    pub anchored: bool,
}

pub fn parse_rules(lines: impl IntoIterator<Item = impl AsRef<str>>) -> Vec<IgnoreRule> {
    lines
        .into_iter()
        .filter_map(|line| parse_rule(line.as_ref()))
        .collect()
}

pub fn parse_rule(raw: &str) -> Option<IgnoreRule> {
    let mut text = raw.trim().to_owned();
    if text.is_empty() || text.starts_with('#') {
        return None;
    }
    let negated = text.starts_with('!');
    if negated || text.starts_with("\\#") || text.starts_with("\\!") {
        text.remove(0);
    }
    text = text.replace('\\', "/");
    while text.starts_with("./") {
        text.drain(..2);
    }
    let dir_only = text.ends_with('/');
    text = text.trim_end_matches('/').to_owned();
    let anchored = text.starts_with('/') || text.contains('/');
    text = text.trim_start_matches('/').to_owned();
    if text.is_empty() {
        return None;
    }
    Some(IgnoreRule {
        tokens: tokens(&text),
        pattern: text,
        negated,
        dir_only,
        anchored,
    })
}

pub fn is_ignored(relative: &str, rules: &[IgnoreRule], is_dir: bool) -> bool {
    if hard_excluded(relative) {
        return true;
    }
    let mut candidates = relative
        .match_indices('/')
        .map(|(i, _)| (&relative[..i], true))
        .chain(std::iter::once((relative, is_dir)));
    for rule in rules.iter().rev() {
        if candidates.clone().any(|(candidate, directory)| {
            let name = if rule.anchored {
                candidate
            } else {
                candidate.rsplit('/').next().unwrap_or(candidate)
            };
            (!rule.dir_only || directory) && glob_match(&rule.tokens, name)
        }) {
            return !rule.negated;
        }
    }
    candidates.any(|(candidate, directory)| {
        directory
            && (is_generated_dir(candidate)
                || matches!(
                    candidate.rsplit('/').next(),
                    Some(
                        ".android-toolchain" | ".pnpm-store" | ".cargo" | ".npm-cache" | ".rustup"
                    )
                ))
    })
}

fn is_generated_dir(path: &str) -> bool {
    path == "target"
        || matches!(
            path.rsplit('/').next(),
            Some("node_modules" | ".venv" | "__pycache__" | ".vite-temp")
        )
}

/// A base-tree entry can override toolchain and cache defaults. Generated
/// directories still require an explicit negation. Hard exclusions always win.
pub fn can_keep_tracked(relative: &str) -> bool {
    !hard_excluded(relative)
        && !relative
            .match_indices('/')
            .any(|(i, _)| is_generated_dir(&relative[..i]))
}

pub fn hard_excluded(relative: &str) -> bool {
    relative.starts_with(".steward-race-apply-")
        || relative
            .split('/')
            .any(|part| part == ".git" || part.starts_with(".steward-tmp"))
}

pub fn may_reinclude(relative: &str, rules: &[IgnoreRule]) -> bool {
    if hard_excluded(relative) {
        return false;
    }
    let subtree = format!("{relative}/");
    rules.iter().filter(|r| r.negated).any(|rule| {
        let literal = rule.pattern.split(['*', '?', '[']).next().unwrap_or("");
        !rule.anchored || literal.starts_with(&subtree) || subtree.starts_with(literal)
    })
}

/// Express local rules in root coordinates so they also work as a standalone pattern list.
pub fn directory_patterns(directory: &Path, scope: &str) -> Vec<String> {
    let scope = scope
        .replace('[', "[[]")
        .replace('*', "[*]")
        .replace('?', "[?]");
    let mut patterns = Vec::new();
    for name in [".gitignore", ".stewardignore"] {
        let path = directory.join(name);
        if !path.symlink_metadata().is_ok_and(|m| m.is_file()) {
            continue;
        }
        if let Ok(content) = std::fs::read_to_string(path) {
            for line in content.lines() {
                let Some(rule) = parse_rule(line) else {
                    continue;
                };
                patterns.push(if scope.is_empty() {
                    line.trim().to_owned()
                } else {
                    let sign = if rule.negated { "!" } else { "" };
                    let depth = if rule.anchored { "" } else { "**/" };
                    let end = if rule.dir_only { "/" } else { "" };
                    format!("{sign}/{scope}/{depth}{}{end}", rule.pattern)
                });
            }
        }
    }
    patterns
}

pub fn read_ignore_rules(root: &Path) -> Vec<IgnoreRule> {
    parse_rules(directory_patterns(root, ""))
}

#[derive(Clone, Debug)]
enum Token {
    Literal(char),
    One,
    Star { cross_slash: bool },
    Directories,
    Class { members: Vec<char>, negated: bool },
}

fn tokens(pattern: &str) -> Vec<Token> {
    let pattern: Vec<_> = pattern.chars().collect();
    let mut result = Vec::new();
    let mut i = 0;
    while i < pattern.len() {
        let ch = pattern[i];
        let start = i;
        i += 1;
        result.push(match ch {
            '*' => {
                while pattern.get(i) == Some(&'*') {
                    i += 1;
                }
                let cross_slash = i - start >= 2;
                if cross_slash
                    && (start == 0 || pattern[start - 1] == '/')
                    && pattern.get(i) == Some(&'/')
                {
                    i += 1;
                    Token::Directories
                } else {
                    Token::Star { cross_slash }
                }
            }
            '?' => Token::One,
            '[' => {
                let negated = matches!(pattern.get(i), Some('!' | '^'));
                let first = i + usize::from(negated);
                // A closing bracket in the first member position is literal.
                let search = first + usize::from(pattern.get(first) == Some(&']'));
                if let Some(offset) = pattern[search..].iter().position(|&c| c == ']') {
                    let end = search + offset;
                    i = end + 1;
                    Token::Class {
                        members: pattern[first..end].to_vec(),
                        negated,
                    }
                } else {
                    Token::Literal('[')
                }
            }
            _ => Token::Literal(ch),
        });
    }
    result
}

fn class_contains(mut members: &[char], ch: char) -> bool {
    while let Some((&first, tail)) = members.split_first() {
        if let ['-', last, rest @ ..] = tail {
            if (first..=*last).contains(&ch) {
                return true;
            }
            members = rest;
        } else {
            if first == ch {
                return true;
            }
            members = tail;
        }
    }
    false
}

fn glob_match(tokens: &[Token], text: &str) -> bool {
    let text: Vec<_> = text.chars().collect();
    let mut next = vec![false; text.len() + 1];
    next[text.len()] = true;
    for token in tokens.iter().rev() {
        let mut row = vec![false; next.len()];
        match token {
            Token::Star { cross_slash } => {
                row[text.len()] = next[text.len()];
                for j in (0..text.len()).rev() {
                    row[j] = next[j] || ((*cross_slash || text[j] != '/') && row[j + 1]);
                }
            }
            Token::Directories => {
                let mut after_slash = false;
                for j in (0..=text.len()).rev() {
                    if text.get(j) == Some(&'/') {
                        after_slash |= next[j + 1];
                    }
                    row[j] = next[j] || after_slash;
                }
            }
            _ => {
                for (j, &ch) in text.iter().enumerate() {
                    row[j] = next[j + 1]
                        && match token {
                            Token::Literal(c) => *c == ch,
                            Token::One => ch != '/',
                            Token::Class { members, negated } => {
                                ch != '/' && class_contains(members, ch) != *negated
                            }
                            _ => unreachable!(),
                        };
                }
            }
        }
        next = row;
    }
    next[0]
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn classes_ranges_and_negation() {
        for (pattern, yes, no) in [
            ("*.py[cod]", "a.pyc", "a.pyx"),
            ("[!a-z].tmp", "7.tmp", "k.tmp"),
            ("[^0-9]", "猫", "3"),
            ("[a-z]", "q", "Q"),
            ("[]-]", "]", "a"),
            ("x[abc", "x[abc", "xa"),
        ] {
            let compiled = tokens(pattern);
            assert!(glob_match(&compiled, yes), "{pattern}");
            assert!(!glob_match(&compiled, no), "{pattern}");
        }
        assert!(!glob_match(&tokens("a[!x]b"), "a/b"));
        assert!(!glob_match(&tokens("a[/]b"), "a/b"));
        let rules = parse_rules(["generated/", "!generated/v[12]/keep"].map(str::to_owned));
        assert!(may_reinclude("generated/v1", &rules));
        assert!(!is_ignored("generated/v1/keep", &rules, false));
        assert!(is_ignored(".venv/bin/python", &[], false));
    }
    #[test]
    fn directory_defaults_and_hard_excludes() {
        for path in [
            "target",
            "src/target/x86.rs",
            "node_modules",
            ".venv",
            ".android-toolchain",
            ".pnpm-store",
            ".cargo",
            ".npm-cache",
            ".rustup",
            "src/.steward-race-apply-a",
        ] {
            assert!(!is_ignored(path, &[], false), "{path}");
        }
        for path in [
            "target/bin",
            "src/node_modules/dep",
            "sub/.venv/bin/python",
            "sub/.pnpm-store/pkg/file",
            "sub/.android-toolchain/sdk/file",
            "sub/.cargo/registry/file",
            "sub/.npm-cache/pkg/file",
            "sub/.rustup/toolchains/file",
        ] {
            assert!(is_ignored(path, &[], false), "{path}");
            assert!(!is_ignored(path, &parse_rules(["!**"]), false));
        }
        let all = parse_rules(["!**"]);
        for path in ["a/.git", "a/.steward-tmp1/file", ".steward-race-apply-a"] {
            assert!(is_ignored(path, &all, false));
            assert!(!may_reinclude(path, &all));
        }
    }
    #[test]
    fn directories_negation_and_literal_markers() {
        let rules = parse_rules(
            [
                "#comment",
                "src/gen/*",
                "!src/gen/android/**",
                "scratch/",
                r"\!literal",
                r"\#literal",
                "/one",
                "a/**/z?",
            ]
            .map(str::to_owned),
        );
        for name in [
            "src/gen/ios/a",
            "tmp/scratch/a",
            "!literal",
            "#literal",
            "one",
            "a/z1",
            "a/b/c/z2",
        ] {
            assert!(is_ignored(name, &rules, false), "{name}");
        }
        for name in ["src/gen/android/a", "scratch", "sub/one", "a/b/zz1"] {
            assert!(!is_ignored(name, &rules, false), "{name}");
        }
    }
}
