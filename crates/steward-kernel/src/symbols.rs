//! Lexical evidence for snapshot review. Not a parser or a merge oracle.

use std::path::Path;

/// Bump when tokenization, declaration rules or normalization change.
pub const SCANNER_VERSION: u32 = 2;

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum Language {
    Python,
    Rust,
    TypeScript,
    JavaScript,
    Go,
    C,
    Cpp,
    Markdown,
    Unknown,
}

impl Language {
    pub fn from_path(path: &str) -> Self {
        let ext = Path::new(path).extension().and_then(|s| s.to_str()).unwrap_or("");
        match ext.to_ascii_lowercase().as_str() {
            "py" => Self::Python,
            "rs" => Self::Rust,
            "ts" | "tsx" => Self::TypeScript,
            "js" | "jsx" => Self::JavaScript,
            "go" => Self::Go,
            "c" | "h" => Self::C,
            "cpp" | "hpp" => Self::Cpp,
            "md" => Self::Markdown,
            _ => Self::Unknown,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ScanConfidence {
    Complete,
    Partial,
    Unsupported,
}

#[derive(Debug, Eq, PartialEq)]
pub struct SymbolFact {
    pub kind: &'static str,
    pub name: String,
    pub signature: String,
    pub start_line: usize,
    pub end_line: usize,
    pub parent: Option<String>,
}

/// Occurrences in source order, not a hash table: linear even on hostile input.
#[derive(Debug, Eq, PartialEq)]
pub struct Identifier {
    pub name: Box<str>,
    pub line: usize,
    pub declaration: bool,
}

#[derive(Debug, Eq, PartialEq)]
pub struct SymbolScan {
    pub confidence: ScanConfidence,
    pub symbols: Vec<SymbolFact>,
    pub identifiers: Vec<Identifier>,
}

// Bound both pending punctuation (not output) and the cost of copying a
// parent's name into arbitrarily many children. Never use a truncated name.
const MAX_HEADER_TOKENS: usize = 1024;
const MAX_NAME_BYTES: usize = 512;

pub fn scan(bytes: &[u8], language: Language) -> SymbolScan {
    let mut result = SymbolScan {
        confidence: ScanConfidence::Unsupported,
        symbols: Vec::new(),
        identifiers: Vec::new(),
    };
    if language == Language::Unknown || bytes.contains(&0) {
        return result;
    }
    let Ok(text) = std::str::from_utf8(bytes) else {
        return result;
    };
    result.confidence = ScanConfidence::Complete;
    if language == Language::Markdown {
        result.markdown(text);
    } else {
        result.code(text, language);
    }
    result
}

pub fn extract_identifiers(bytes: &[u8], language: Language) -> Vec<Identifier> {
    scan(bytes, language).identifiers
}

#[derive(Clone, Copy)]
struct Token<'a> {
    text: &'a str,
    line: usize,
    id: Option<usize>,
}

struct Lexer<'a> {
    rest: &'a str,
    language: Language,
    line: usize,
    indent: usize,
    partial: bool,
}

// Return the byte length and whether a closing delimiter was found. A match
// attempt at a Rust raw-string quote consumes its whole run of hashes, even
// on failure. In particular this never retries a variable-length delimiter
// at every position in a run.
fn literal(text: &str, lang: Language) -> Option<(usize, bool)> {
    let b = text.as_bytes();
    let mut start = 0;
    if lang == Language::Rust {
        if matches!(b.first(), Some(b'b' | b'c')) {
            start = 1;
        }
        if b.get(start) == Some(&b'r') {
            start += 1;
            let hashes = b[start..].iter().take_while(|&&c| c == b'#').count();
            let mut i = start + hashes;
            if b.get(i) != Some(&b'"') {
                return None;
            }
            i += 1;
            while i < b.len() {
                i += 1;
                if b[i - 1] == b'"' {
                    let end = i + hashes;
                    while i < end && b.get(i) == Some(&b'#') {
                        i += 1;
                    }
                    if i == end {
                        return Some((i, true));
                    }
                }
            }
            return Some((b.len(), false));
        }
        // A lifetime or label is not an unterminated character literal.
        if b[0] == b'\'' && let Some(c) = text[1..].chars().next()
            && (c.is_alphabetic() || c == '_') && b.get(1 + c.len_utf8()) != Some(&b'\'')
        {
            return None;
        }
    } else if lang == Language::Python {
        while start < 2 && b.get(start).is_some_and(|c| b"brufBRUF".contains(c)) {
            start += 1;
        }
    } else if lang == Language::Cpp && b.starts_with(b"R\"") {
        // C++ d-char sequences have at most 16 characters.
        if let Some(n) = b[2..].iter().take(17).position(|&c| c == b'(') {
            let tag = &b[2..2 + n];
            for i in 3 + n..b.len() {
                if b[i] == b')' && b[i + 1..].starts_with(tag) && b.get(i + 1 + n) == Some(&b'"') {
                    return Some((i + n + 2, true));
                }
            }
            return Some((b.len(), false));
        }
    }
    let quote = *b.get(start)?;
    let backtick = quote == b'`' && matches!(lang, Language::Go | Language::JavaScript | Language::TypeScript);
    if !backtick && !matches!(quote, b'\'' | b'"') {
        return None;
    }
    let triple = lang == Language::Python && b[start..].starts_with(&[quote; 3]);
    let width = if triple { 3 } else { 1 };
    let mut i = start + width;
    while i < b.len() {
        if b[i] == quote && (!triple || b[i..].starts_with(&[quote; 3])) {
            return Some((i + width, true));
        }
        if b[i] == b'\n' && !(triple || backtick || lang == Language::Rust) {
            return Some((i, false));
        }
        if b[i] == b'\\' && !(backtick && lang == Language::Go) {
            i += if b[i..].starts_with(b"\\\r\n") { 3 } else { 2 };
        } else {
            i += 1;
        }
    }
    Some((b.len(), false))
}

impl<'a> Lexer<'a> {
    fn take(&mut self, n: usize) -> &'a str {
        let (token, rest) = self.rest.split_at(n);
        self.rest = rest;
        self.line += token.bytes().filter(|&b| b == b'\n').count();
        token
    }

    fn next(&mut self, ids: &mut Vec<Identifier>) -> Option<Token<'a>> {
        let py = self.language == Language::Python;
        loop {
            let text = self.rest;
            let b = text.as_bytes();
            let c = *b.first()?;
            if c.is_ascii_whitespace() {
                self.indent = match c {
                    b'\n' => 0,
                    b'\t' => self.indent.saturating_add(8) & !7,
                    _ => self.indent.saturating_add(1),
                };
                self.take(1);
                continue;
            }
            if (py && c == b'#') || (!py && text.starts_with("//")) {
                self.take(text.find('\n').unwrap_or(text.len()));
                continue;
            }
            if !py && text.starts_with("/*") {
                let (mut i, mut depth) = (2, 1usize);
                while i < b.len() && depth != 0 {
                    if b[i..].starts_with(b"*/") {
                        depth -= 1;
                        i += 2;
                    } else if self.language == Language::Rust && b[i..].starts_with(b"/*") {
                        depth += 1;
                        i += 2;
                    } else {
                        i += 1;
                    }
                }
                self.partial |= depth != 0;
                self.take(i);
                continue;
            }
            let line = self.line;
            let mut id = None;
            let n = if let Some((size, closed)) = literal(text, self.language) {
                self.partial |= !closed;
                size
            } else {
                let js = matches!(self.language, Language::JavaScript | Language::TypeScript);
                let first = text.chars().next()?;
                if first.is_alphabetic() || first == '_' || (js && first == '$') {
                    let len = text.find(|c: char| !(c.is_alphanumeric() || c == '_' || (js && c == '$')))
                        .unwrap_or(text.len());
                    id = Some(ids.len());
                    ids.push(Identifier { name: text[..len].into(), line, declaration: false });
                    len
                } else if c.is_ascii_digit() {
                    b.iter().take_while(|c| c.is_ascii_alphanumeric() || **c == b'_').count()
                } else if text.starts_with("->") || text.starts_with("=>") || text.starts_with("::") {
                    2
                } else {
                    first.len_utf8()
                }
            };
            return Some(Token { text: self.take(n), line, id });
        }
    }
}

// Ignore comments and normalize inter-token whitespace, not literal contents.
fn signature(tokens: &[Token<'_>]) -> String {
    let mut out = String::new();
    let mut prev = "";
    for t in tokens {
        let word = |s: &str| s.starts_with(|c: char| c.is_alphanumeric() || "_$\"'`".contains(c));
        if matches!(prev, "," | ":" | "->" | "=>") || matches!(t.text, "->" | "=>")
            || (word(t.text) && (word(prev) || matches!(prev, ")" | "]" | ">")))
            || (t.text == "(" && matches!(prev, "func" | "function"))
        {
            out.push(' ');
        }
        out.push_str(t.text);
        prev = t.text;
    }
    out
}

struct Declaration<'a> {
    kind: &'static str,
    name: Token<'a>,
    receiver: Option<&'a str>,
    signature_end: usize,
}

// Only the outer arrow of the initializer starts the function body. Arrows
// in a binding's type, callback parameters or defaults belong to the header.
fn initializer_arrow(h: &[Token<'_>]) -> Option<usize> {
    let mut depth = 0usize;
    let mut assigned = false;
    for (i, token) in h.iter().enumerate() {
        match token.text {
            "(" | "[" | "{" => depth += 1,
            ")" | "]" | "}" => depth = depth.saturating_sub(1),
            "=" if depth == 0 => assigned = true,
            "=>" if depth == 0 && assigned => return Some(i),
            _ => (),
        }
    }
    None
}

fn declaration<'a>(lang: Language, h: &[Token<'a>], container: bool) -> Option<Declaration<'a>> {
    let first = h.first()?.text;
    let at = |i: usize| h.get(i).map(|t| t.text);
    let pos = |s: &str| h.iter().position(|t| t.text == s);
    let named = |kind, index: usize| {
        let name = *h.get(index)?;
        name.id?;
        Some(Declaration { kind, name, receiver: None, signature_end: h.len() })
    };
    let function = if container { "method" } else { "function" };
    match lang {
        Language::Python => match first {
            "class" => named("class", 1),
            "async" if at(1) == Some("def") => named(function, 2),
            "def" => named(function, 1),
            _ => None,
        },
        Language::Rust => {
            let i = h.iter().position(|t| matches!(t.text, "fn" | "enum" | "trait" | "struct" | "impl"))?;
            match h[i].text {
                "fn" => named(function, i + 1),
                "enum" => named("enum", i + 1),
                "trait" => named("trait", i + 1),
                "struct" => named("struct", i + 1),
                // An impl is a scope, not a second declaration of the type.
                "impl" if i == 0 || first == "unsafe" => {
                    let mut depth = 0usize;
                    let mut target = None;
                    for (j, t) in h.iter().enumerate().skip(i + 1) {
                        match t.text {
                            "<" => depth += 1,
                            ">" => depth = depth.saturating_sub(1),
                            "where" if depth == 0 => break,
                            "for" if depth == 0 => target = None,
                            _ if depth == 0 && t.id.is_some() => target = Some(j),
                            _ => (),
                        }
                    }
                    named("impl", target?)
                }
                _ => None,
            }
        }
        Language::Go => match first {
            "type" if pos("struct").is_some() => named("struct", 1),
            "type" if pos("interface").is_some() => named("interface", 1),
            "func" if at(1) == Some("(") => {
                let end = pos(")")?;
                let mut decl = named("method", end + 1)?;
                decl.receiver = h[2..end].iter().take_while(|t| t.text != "[")
                    .filter(|t| t.id.is_some()).map(|t| t.text).last();
                Some(decl)
            }
            "func" => named("function", 1),
            _ if container && at(1) == Some("(") => named("method", 0),
            _ => None,
        },
        Language::TypeScript | Language::JavaScript => {
            let i = (0..h.len()).find(|&i| at(i + 1) == Some("(") || !matches!(h[i].text,
                "export" | "default" | "declare" | "abstract" | "async" | "static" | "public"
                | "private" | "protected" | "override" | "get" | "set"))?;
            match h[i].text {
                "class" => named("class", i + 1),
                "enum" => named("enum", i + 1),
                "interface" => named("interface", i + 1),
                "function" => named("function", i + 1 + usize::from(at(i + 1) == Some("*"))),
                "const" | "let" | "var" => {
                    let mut decl = named(function, i + 1)?;
                    if let Some(arrow) = initializer_arrow(h) {
                        decl.signature_end = arrow + 1;
                    } else if pos("function").is_none() {
                        return None;
                    }
                    Some(decl)
                }
                _ if container && matches!(at(i + 1), Some("(" | "<" | "?")) && pos("(").is_some() => named("method", i),
                _ => None,
            }
        }
        Language::C | Language::Cpp => {
            let i = usize::from(matches!(first, "typedef" | "template"));
            match at(i)? {
                "struct" if pos("(").is_none() => named("struct", i + 1),
                "class" => named("class", i + 1),
                "enum" => named("enum", i + 1 + usize::from(at(i + 1) == Some("class"))),
                "return" | "if" | "else" | "while" | "for" | "switch" | "throw" | "delete" | "new" => None,
                _ => {
                    let name = pos("(")?.checked_sub(1)?;
                    if (name == 0 && !container) || h[..name].iter().any(|t| matches!(t.text, "=" | "." | "->")) {
                        return None;
                    }
                    let mut decl = named(function, name)?;
                    if name >= 2 && at(name - 1) == Some("::") {
                        decl.kind = "method";
                        decl.receiver = at(name - 2);
                    }
                    Some(decl)
                }
            }
        }
        _ => None,
    }
}

struct Scope<'a> {
    level: usize,
    name: &'a str,
    kind: &'static str,
    fact: Option<usize>,
}

impl SymbolScan {
    fn close(&mut self, scopes: &mut Vec<Scope<'_>>, level: usize, line: usize) {
        while scopes.last().is_some_and(|s| s.level >= level) {
            if let Some(i) = scopes.pop().and_then(|s| s.fact) {
                self.symbols[i].end_line = line;
            }
        }
    }

    fn header<'a>(&mut self, lang: Language, h: &[Token<'a>], scopes: &mut Vec<Scope<'a>>,
                  level: usize, line: usize, body: bool) {
        let parent = scopes.last();
        let container = parent.is_some_and(|s| (lang == Language::Python || s.level + 1 == level)
            && matches!(s.kind, "class" | "struct" | "impl" | "trait" | "interface"));
        let Some(decl) = declaration(lang, h, container) else {
            if lang == Language::Python && python_header(h) {
                self.confidence = ScanConfidence::Partial;
            }
            return;
        };
        let name = decl.name.text;
        let kind = decl.kind;
        let owner = decl.receiver.or_else(|| parent.map(|s| s.name));
        if name.len() > MAX_NAME_BYTES || owner.is_some_and(|s| s.len() > MAX_NAME_BYTES) {
            self.confidence = ScanConfidence::Partial;
            return;
        }
        let mut fact = None;
        if kind != "impl" {
            if let Some(id) = decl.name.id {
                self.identifiers[id].declaration = true;
            }
            fact = Some(self.symbols.len());
            self.symbols.push(SymbolFact {
                kind,
                name: name.into(),
                signature: signature(&h[..decl.signature_end]),
                start_line: h[0].line,
                end_line: line,
                parent: owner.map(str::to_owned),
            });
        }
        if body {
            scopes.push(Scope { level, name, kind, fact });
        }
    }

    fn code(&mut self, text: &str, lang: Language) {
        let mut lexer = Lexer { rest: text, language: lang, line: 1, indent: 0, partial: false };
        let py = lang == Language::Python;
        let mut scopes = Vec::new();
        let mut groups = Vec::new();
        let mut indents = vec![0];
        let mut level = 0usize; // indentation of logical line, or brace depth
        let mut h: Vec<Token<'_>> = Vec::new();
        let mut last = 0;
        let mut colon = false;
        while let Some(t) = lexer.next(&mut self.identifiers) {
            let newline = t.line > last && groups.is_empty();
            if newline && py {
                if h.last().is_some_and(|p| p.text == "\\") {
                    h.pop();
                } else {
                    level = lexer.indent;
                    if colon != (level > *indents.last().unwrap_or(&0)) || python_header(&h) {
                        self.confidence = ScanConfidence::Partial;
                    }
                    if level > *indents.last().unwrap_or(&0) {
                        indents.push(level);
                    }
                    while indents.last().is_some_and(|&n| n > level) {
                        indents.pop();
                    }
                    if indents.last() != Some(&level) {
                        self.confidence = ScanConfidence::Partial;
                    }
                    self.close(&mut scopes, level, last);
                    h.clear();
                }
            } else if newline && !h.is_empty() {
                if matches!(lang, Language::C | Language::Cpp) && h[0].text == "#" {
                    h.clear();
                } else if matches!(lang, Language::Go | Language::JavaScript | Language::TypeScript)
                    && !matches!(t.text, "{" | ":" | "=>")
                    && h.last().is_some_and(|p| p.id.is_some() || matches!(p.text, ")" | "]")
                        || p.text.ends_with(['\'', '"', '`']) || p.text.starts_with(|c: char| c.is_ascii_digit()))
                {
                    self.header(lang, &h, &mut scopes, level, last, false);
                    h.clear();
                }
            }
            last = lexer.line;
            colon = py && t.text == ":" && groups.is_empty();
            // Braces inside parameter lists (e.g. object defaults) are groups,
            // not bodies. A group is pushed/popped once; no ancestor walks.
            match t.text {
                "(" => groups.push(")"),
                "[" => groups.push("]"),
                "{" if py || !groups.is_empty() => groups.push("}"),
                ")" | "]" | "}" if py || t.text != "}" || !groups.is_empty() => {
                    if groups.pop() != Some(t.text) {
                        self.confidence = ScanConfidence::Partial;
                    }
                    if lang == Language::Rust && groups.is_empty() && t.text == "]"
                        && h.first().is_some_and(|p| p.text == "#")
                    {
                        h.clear();
                        continue;
                    }
                }
                ":" if colon => {
                    self.header(lang, &h, &mut scopes, level, t.line, true);
                    h.clear();
                    continue;
                }
                "{" | ";" | "}" if !py && groups.is_empty() => {
                    self.header(lang, &h, &mut scopes, level, t.line, t.text == "{");
                    h.clear();
                    match t.text {
                        "{" => level += 1,
                        "}" if level == 0 => self.confidence = ScanConfidence::Partial,
                        "}" => {
                            level -= 1;
                            self.close(&mut scopes, level, t.line);
                        }
                        _ => (),
                    }
                    continue;
                }
                _ => (),
            }
            if h.len() < MAX_HEADER_TOKENS {
                h.push(t);
            } else {
                self.confidence = ScanConfidence::Partial;
            }
        }
        let eof = lexer.line - usize::from(text.ends_with('\n'));
        if lexer.partial || !groups.is_empty() || (!py && level != 0) || colon || (py && python_header(&h)) {
            self.confidence = ScanConfidence::Partial;
        }
        if matches!(lang, Language::JavaScript | Language::TypeScript) {
            self.header(lang, &h, &mut scopes, level, eof, false);
        }
        self.close(&mut scopes, 0, last.min(eof));
    }

    fn markdown(&mut self, text: &str) {
        let mut scopes = Vec::new();
        let mut fence = None;
        let mut line = 0;
        for raw in text.lines() {
            line += 1;
            let s = raw.trim_start_matches(' ');
            if raw.len() - s.len() > 3 {
                continue;
            }
            let Some(marker) = s.bytes().next() else { continue };
            let n = s.bytes().take_while(|&c| c == marker).count();
            if let Some((ch, width)) = fence {
                if marker == ch && n >= width && s[n..].trim().is_empty() {
                    fence = None;
                }
            } else if matches!(marker, b'`' | b'~') && n >= 3 {
                fence = Some((marker, n));
            } else if marker == b'#' && n <= 6 && s[n..].starts_with([' ', '\t']) {
                self.close(&mut scopes, n, line - 1);
                let name = s[n..].trim();
                if name.len() > MAX_NAME_BYTES {
                    self.confidence = ScanConfidence::Partial;
                    continue;
                }
                let fact = Some(self.symbols.len());
                self.symbols.push(SymbolFact {
                    kind: "heading",
                    name: name.into(),
                    signature: s.trim_end().into(),
                    start_line: line,
                    end_line: line,
                    parent: scopes.last().map(|s| s.name.to_owned()),
                });
                scopes.push(Scope { level: n, name, kind: "heading", fact });
            }
        }
        self.close(&mut scopes, 0, line);
        if fence.is_some() {
            self.confidence = ScanConfidence::Partial;
        }
    }
}

fn python_header(h: &[Token<'_>]) -> bool {
    h.first().is_some_and(|t| matches!(t.text, "def" | "class"))
        || (h.first().is_some_and(|t| t.text == "async") && h.get(1).is_some_and(|t| t.text == "def"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn complete(text: &str, lang: Language) -> SymbolScan {
        let result = scan(text.as_bytes(), lang);
        assert_eq!(result.confidence, ScanConfidence::Complete, "{text}");
        assert!(result.identifiers.iter().all(|id| !id.name.starts_with("fake")));
        result
    }

    fn names(result: &SymbolScan) -> Vec<&str> {
        result.symbols.iter().map(|s| s.name.as_str()).collect()
    }

    #[test]
    fn python_logical_lines_literals_and_dedent() {
        let text = r#"class Engine:
    r"""class fakeClass:
    def fake(): pass
    """
    async def run(
        self, x: int, # fake
        *, scale=1
    ) -> int:
        label = 'it\'s fake'
        return compute(x) + len('''fake2''')

def café(a): pass
"#;
        let scan = complete(text, Language::Python);
        assert_eq!(names(&scan), ["Engine", "run", "café"]);
        let method = &scan.symbols[1];
        assert_eq!(method.kind, "method");
        assert_eq!(method.signature, "async def run(self, x: int, *, scale=1) -> int");
        assert_eq!(method.parent.as_deref(), Some("Engine"));
        assert_eq!((method.start_line, method.end_line), (5, 10));
        assert_eq!(scan.symbols[0].end_line, 10);
        assert_eq!(scan.symbols[2].parent, None);
        let compute = scan.identifiers.iter().find(|id| &*id.name == "compute").unwrap();
        assert_eq!(compute.line, 10);
        assert!(!compute.declaration);
    }

    #[test]
    fn rust_nested_comments_raw_strings_and_impl_scopes() {
        let text = r###"/* /* fn fake() */ fn fake2() { */
#[derive(Debug)]
pub struct S;
pub trait T { fn go(&self); }
impl T for S {
    fn go(&self) {
        let _s = r#"fn fake3() {"#;
        let b = br##""#
        fn fake4() }"##;
        let _c = '}'; // fake5
    }
}
pub fn borrow<'a>(x: &'a str) -> &'a str { x }
"###;
        let scan = complete(text, Language::Rust);
        assert_eq!(names(&scan), ["S", "T", "go", "go", "borrow"]);
        assert_eq!(scan.symbols[0].start_line, 3);
        assert_eq!(scan.symbols[2].parent.as_deref(), Some("T"));
        assert_eq!(scan.symbols[3].parent.as_deref(), Some("S"));
        assert_eq!(scan.symbols[3].kind, "method");
        assert_eq!(scan.symbols[3].end_line, 11);
        assert_eq!(scan.symbols[4].parent, None);
    }

    #[test]
    fn typescript_and_go_declarations() {
        let ts = complete(r#"import lib from 'fake'
export interface API { get(x: string): string; }
export class C implements API {
    get(x: string) { return `fake }`; }
}
export function parse(x = {k: 1}) { return x; }
const add = (n: number) => n + 1;
"#, Language::TypeScript);
        assert_eq!(names(&ts), ["API", "get", "C", "get", "parse", "add"]);
        assert_eq!(ts.symbols[3].parent.as_deref(), Some("C"));
        assert_eq!(ts.symbols[5].signature, "const add=(n: number) =>");
        let go = complete(r#"package p
import "strings"
type Server struct { Name string }
type Runner interface {
    Run(n int) error
}
func (s *Server) Run(n int) error { _ = `func fake(){`; return nil }
func main() {}
"#, Language::Go);
        assert_eq!(names(&go), ["Server", "Runner", "Run", "Run", "main"]);
        assert_eq!(go.symbols[2].parent.as_deref(), Some("Runner"));
        assert_eq!(go.symbols[3].parent.as_deref(), Some("Server"));
        assert_eq!(go.symbols[4].kind, "function");
    }

    #[test]
    fn arrow_signatures_include_nested_types_and_defaults_but_not_bodies() {
        let ts = complete(
            "const f: F = (cb: () => number, n: number) => cb() + n;\n\
             const g: () => number = (cb = () => 1) => [cb()].map(x => x);",
            Language::TypeScript,
        );
        assert_eq!(names(&ts), ["f", "g"]);
        assert_eq!(ts.symbols[0].signature, "const f: F=(cb: () => number, n: number) =>");
        assert_eq!(ts.symbols[1].signature, "const g: () => number=(cb=() => 1) =>");
    }

    #[test]
    fn c_cpp_and_javascript() {
        let c = complete("#include <stdio.h>\nstruct Node {}; int run(int n) { return helper(n); }", Language::C);
        assert_eq!(names(&c), ["Node", "run"]);
        let cpp = complete(r#"enum class State { Ok, Error };
class C { void run() { auto s = R"tag("fake })tag"; } };"#, Language::Cpp);
        assert_eq!(names(&cpp), ["State", "C", "run"]);
        assert_eq!(cpp.symbols[2].parent.as_deref(), Some("C"));
        let js = complete("export function greet() { /* fake() */ return 'fake'; }", Language::JavaScript);
        assert_eq!(names(&js), ["greet"]);
        for ext in ["py", "rs", "ts", "tsx", "js", "jsx", "go", "c", "h", "cpp", "hpp", "md"] {
            assert_ne!(Language::from_path(&format!("a/b.{ext}")), Language::Unknown);
        }
    }

    #[test]
    fn markdown_fences_and_parents() {
        let md = complete("# Title\r\n## A\n~~~\n# fake\n~~~\n## B\n# End", Language::Markdown);
        assert_eq!(names(&md), ["Title", "A", "B", "End"]);
        assert_eq!(md.symbols[1].end_line, 5);
        assert_eq!(md.symbols[2].parent.as_deref(), Some("Title"));
        assert_eq!(md.symbols[0].end_line, 6);
        assert!(md.identifiers.is_empty());
    }

    #[test]
    fn malformed_delimiters_and_binary_are_not_complete() {
        for (lang, text) in [
            (Language::Rust, "fn f() { /*"), (Language::Rust, "r##\"abc\"#"),
            (Language::Python, "def f():\n    '''abc"), (Language::Python, "def f(:"),
            (Language::Python, "class A:\npass"), (Language::Python, "def ():\n    pass"),
            (Language::Go, "func f() {"), (Language::JavaScript, "let x = `"),
            (Language::TypeScript, "([)]"), (Language::Markdown, "````\n```"),
        ] {
            assert_eq!(scan(text.as_bytes(), lang).confidence, ScanConfidence::Partial, "{text}");
        }
        for bytes in [b"foo\0bar".as_slice(), b"\xff", b"\xc3"] {
            let s = scan(bytes, Language::Python);
            assert_eq!(s.confidence, ScanConfidence::Unsupported);
            assert!(s.symbols.is_empty() && s.identifiers.is_empty());
        }
        assert_eq!(scan(b"fn f() {}", Language::Unknown).confidence, ScanConfidence::Unsupported);
    }

    #[test]
    fn spans_on_every_byte_prefix_including_split_scalars_and_deep_input() {
        for (lang, text) in [
            (Language::Python, "class A:\n    def café(x):\n        return r'''\\😃\n\n'''\n"),
            (Language::Rust, "fn x() { let y = r##\"😀\n\"#\"##; /*ß*/ }\n"),
            (Language::Markdown, "# 名\n## hé\n````\n🌱\n"),
            (Language::Cpp, "void f() { R\"d(¿)d\"; }"),
        ] {
            for n in 0..=text.len() {
                let bytes = &text.as_bytes()[..n];
                let lines = bytes.split_inclusive(|b| *b == b'\n').count();
                for s in scan(bytes, lang).symbols {
                    assert!(s.start_line >= 1 && s.start_line <= s.end_line && s.end_line <= lines);
                }
            }
        }
        let deep = "fn f(){".to_owned() + &"(".repeat(80_000);
        assert_eq!(scan(deep.as_bytes(), Language::Rust).confidence, ScanConfidence::Partial);
    }
}
