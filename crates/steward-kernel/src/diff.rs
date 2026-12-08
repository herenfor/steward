use std::collections::{BTreeMap, HashMap};
use std::fmt::Write;

const CONTEXT: usize = 3;
// The Myers trace uses at most about 4 MiB on a 64-bit host.
const MAX_DISTANCE: usize = 1024;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Edit {
    Equal,
    Delete,
    Insert,
}

// A trace row holds the furthest old-file coordinate reached on diagonals
// -distance, -distance+2, ..., +distance. Ties favor deleting before inserting.
fn insertion(previous: &[usize], column: usize) -> bool {
    column == 0 || (column < previous.len() && previous[column - 1] < previous[column])
}

fn myers(old: &[&[u8]], new: &[&[u8]]) -> Option<Vec<Edit>> {
    // The caller has stripped the common prefix, so diagonal zero starts at zero.
    let mut trace = vec![vec![0]];
    for distance in 1..=MAX_DISTANCE.min(old.len() + new.len()) {
        let previous = &trace[distance - 1];
        let mut row = Vec::with_capacity(distance + 1);
        for column in 0..=distance {
            let mut x = if insertion(previous, column) {
                previous[column]
            } else {
                previous[column - 1] + 1
            };
            let mut y = x + distance - 2 * column;
            while x < old.len() && y < new.len() && old[x] == new[y] {
                x += 1;
                y += 1;
            }
            if x == old.len() && y == new.len() {
                return Some(backtrack(&trace, x, y));
            }
            row.push(x);
        }
        trace.push(row);
    }
    None
}

fn backtrack(trace: &[Vec<usize>], mut x: usize, mut y: usize) -> Vec<Edit> {
    let mut edits = Vec::new();
    for distance in (1..=trace.len()).rev() {
        let column = (x + distance - y) / 2;
        let previous = &trace[distance - 1];
        let insert = insertion(previous, column);
        let start = if insert {
            previous[column]
        } else {
            previous[column - 1] + 1
        };
        while x > start {
            edits.push(Edit::Equal);
            x -= 1;
            y -= 1;
        }
        if insert {
            edits.push(Edit::Insert);
            y -= 1;
        } else {
            edits.push(Edit::Delete);
            x -= 1;
        }
    }
    edits.reverse();
    edits
}

// For very divergent files, keep ordered common lines without an unbounded trace.
// The result remains applicable, although the edit script need not be shortest.
fn bounded_fallback(old: &[&[u8]], new: &[&[u8]]) -> Vec<Edit> {
    let mut positions: HashMap<&[u8], Vec<usize>> = HashMap::new();
    for (i, line) in new.iter().enumerate() {
        positions.entry(line).or_default().push(i);
    }
    let mut cursor = 0;
    let mut edits = Vec::new();
    for line in old {
        if let Some(&index) = positions
            .get(line)
            .and_then(|indices| indices.get(indices.partition_point(|&i| i < cursor)))
        {
            edits.extend(std::iter::repeat_n(Edit::Insert, index - cursor));
            edits.push(Edit::Equal);
            cursor = index + 1;
        } else {
            edits.push(Edit::Delete);
        }
    }
    edits.extend(std::iter::repeat_n(Edit::Insert, new.len() - cursor));
    edits
}

fn edit_script(old: &[&[u8]], new: &[&[u8]]) -> (Vec<Edit>, bool) {
    let prefix = old.iter().zip(new).take_while(|(a, b)| a == b).count();
    let suffix = old[prefix..]
        .iter()
        .rev()
        .zip(new[prefix..].iter().rev())
        .take_while(|(a, b)| a == b)
        .count();
    let old = &old[prefix..old.len() - suffix];
    let new = &new[prefix..new.len() - suffix];
    let mut edits = vec![Edit::Equal; prefix];
    let mut approximate = false;
    if new.is_empty() {
        edits.extend(std::iter::repeat_n(Edit::Delete, old.len()));
    } else if old.is_empty() {
        edits.extend(std::iter::repeat_n(Edit::Insert, new.len()));
    } else {
        edits.extend(myers(old, new).unwrap_or_else(|| {
            approximate = true;
            bounded_fallback(old, new)
        }));
    }
    edits.extend(std::iter::repeat_n(Edit::Equal, suffix));
    (edits, approximate)
}

#[derive(Debug, PartialEq, Eq)]
pub struct ByteSpan {
    pub start: usize,
    pub end: usize,
    pub replacement: Vec<u8>,
}

/// Maximal edit runs in base line coordinates, and whether alignment hit the trace limit.
pub fn diff_spans(old: &[&[u8]], new: &[&[u8]]) -> (Vec<ByteSpan>, bool) {
    let (edits, approximate) = edit_script(old, new);
    let (mut x, mut y) = (0, 0);
    let mut spans = Vec::new();
    for run in edits.chunk_by(|a, b| (*a == Edit::Equal) == (*b == Edit::Equal)) {
        if run[0] == Edit::Equal {
            x += run.len();
            y += run.len();
        } else {
            let deletes = run.iter().filter(|&&e| e == Edit::Delete).count();
            let inserts = run.len() - deletes;
            spans.push(ByteSpan {
                start: x,
                end: x + deletes,
                replacement: new[y..y + inserts].concat(),
            });
            x += deletes;
            y += inserts;
        }
    }
    (spans, approximate)
}

#[derive(Debug, PartialEq, Eq)]
pub struct TextConflict {
    pub base_start: usize,
    pub base_end: usize,
    pub merged_start: usize,
    pub merged_end: usize,
    pub base_bytes: Vec<u8>,
    pub proposals: Vec<(usize, Vec<u8>)>,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct TextMerge {
    pub bytes: Vec<u8>,
    pub conflicts: Vec<TextConflict>,
    pub approximate: bool,
}

fn append_lines(output: &mut Vec<u8>, lines: &[&[u8]]) {
    for line in lines {
        output.extend_from_slice(line);
    }
}

/// Merge byte lines from distinct slices in slice-index order. Only writers vote.
pub fn merge_text_kway(base: &[u8], proposals: &[(usize, &[u8])]) -> TextMerge {
    let old: Vec<_> = base.split_inclusive(|&b| b == b'\n').collect();
    let mut result = TextMerge::default();
    let mut spans = Vec::new();
    for &(writer, bytes) in proposals {
        let new: Vec<_> = bytes.split_inclusive(|&b| b == b'\n').collect();
        let (edits, approximate) = diff_spans(&old, &new);
        result.approximate |= approximate;
        spans.extend(edits.into_iter().map(|s| (writer, s)));
    }
    spans.sort_unstable_by_key(|(w, s)| (s.start, s.end, *w));

    let mut remaining = spans.as_slice();
    let mut cursor = 0;
    let mut delta = 0isize;
    while let Some((_, first)) = remaining.first() {
        let start = first.start;
        let mut end = first.end;
        let mut n = 1;
        while n < remaining.len() && remaining[n].1.start <= end {
            end = end.max(remaining[n].1.end);
            n += 1;
        }
        let (component, tail) = remaining.split_at(n);
        remaining = tail;
        let mut writers = BTreeMap::new();
        for (w, span) in component {
            let (pos, out) = writers.entry(*w).or_insert_with(|| (start, Vec::new()));
            append_lines(out, &old[*pos..span.start]);
            out.extend_from_slice(&span.replacement);
            *pos = span.end;
        }
        let outputs: Vec<_> = writers
            .into_iter()
            .map(|(w, (pos, mut out))| {
                append_lines(&mut out, &old[pos..end]);
                (w, out)
            })
            .collect();

        append_lines(&mut result.bytes, &old[cursor..start]);
        let emitted = &outputs[0].1;
        if outputs.iter().all(|(_, out)| out == emitted) {
            result.bytes.extend_from_slice(emitted);
            let lines = emitted.split_inclusive(|&b| b == b'\n').count();
            delta += lines as isize - (end - start) as isize;
        } else {
            let base_bytes = old[start..end].concat();
            result.bytes.extend_from_slice(&base_bytes);
            result.conflicts.push(TextConflict {
                base_start: start,
                base_end: end,
                merged_start: start.checked_add_signed(delta).unwrap(),
                merged_end: end.checked_add_signed(delta).unwrap(),
                base_bytes,
                proposals: outputs,
            });
        }
        cursor = end;
    }
    append_lines(&mut result.bytes, &old[cursor..]);
    result
}

pub fn unified_diff(path: &str, before: Option<&[u8]>, after: Option<&[u8]>) -> String {
    if before == after {
        return String::new();
    }
    let from = before.map_or_else(|| "/dev/null".into(), |_| format!("base/{path}"));
    let to = after.map_or_else(|| "/dev/null".into(), |_| format!("head/{path}"));
    let before = before.unwrap_or_default();
    let after = after.unwrap_or_default();
    if before.contains(&0) || after.contains(&0) {
        return format!("Binary files {from} and {to} differ\n");
    }
    let mut output = format!("--- {from}\n+++ {to}\n");
    if before.is_empty() && after.is_empty() {
        output.push_str("@@ -0,0 +0,0 @@\n");
        return output;
    }
    let old: Vec<_> = before.split_inclusive(|&b| b == b'\n').collect();
    let new: Vec<_> = after.split_inclusive(|&b| b == b'\n').collect();
    let (edits, _) = edit_script(&old, &new);
    let mut changes = edits
        .iter()
        .enumerate()
        .filter_map(|(i, &edit)| (edit != Edit::Equal).then_some(i))
        .peekable();
    let (mut cursor, mut x, mut y) = (0, 0, 0);
    while let Some(first) = changes.next() {
        let start = first.saturating_sub(CONTEXT);
        let mut end = first + 1;
        while let Some(next) = changes.next_if(|&i| i - end <= 2 * CONTEXT) {
            end = next + 1;
        }
        end = (end + CONTEXT).min(edits.len());
        x += start - cursor;
        y += start - cursor;
        let hunk = &edits[start..end];
        let removed = hunk.iter().filter(|&&e| e != Edit::Insert).count();
        let added = hunk.iter().filter(|&&e| e != Edit::Delete).count();
        writeln!(
            output,
            "@@ -{},{} +{},{} @@",
            x + usize::from(removed > 0),
            removed,
            y + usize::from(added > 0),
            added
        )
        .unwrap();
        for &edit in hunk {
            let (marker, line) = match edit {
                Edit::Equal => (' ', old[x]),
                Edit::Delete => ('-', old[x]),
                Edit::Insert => ('+', new[y]),
            };
            output.push(marker);
            output.push_str(&String::from_utf8_lossy(line));
            if !line.ends_with(b"\n") {
                output.push_str("\n\\ No newline at end of file\n");
            }
            x += usize::from(edit != Edit::Insert);
            y += usize::from(edit != Edit::Delete);
        }
        cursor = end;
    }
    output
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn distant_changes_form_two_hunks() {
        let old: String = (1..=100).map(|i| format!("line {i:03}\n")).collect();
        let new = old
            .replace("line 003", "third")
            .replace("line 095", "later");
        let patch = unified_diff("x", Some(old.as_bytes()), Some(new.as_bytes()));
        assert_eq!(
            patch
                .lines()
                .filter(|s| s.starts_with("@@"))
                .collect::<Vec<_>>(),
            ["@@ -1,6 +1,6 @@", "@@ -92,7 +92,7 @@"]
        );
        for i in 20..=80 {
            assert!(!patch.contains(&format!("line {i:03}")));
        }
        assert!(patch.contains("-line 003\n+third\n"));
        assert!(patch.contains("-line 095\n+later\n"));
    }

    #[test]
    fn six_context_lines_merge_seven_split_after_an_insertion() {
        for gap in [6, 7] {
            let middle: String = (0..gap).map(|i| format!("same {i}\n")).collect();
            let old = format!("{middle}old");
            let new = format!("new first\n{middle}new last");
            let patch = unified_diff("x", Some(old.as_bytes()), Some(new.as_bytes()));
            assert_eq!(
                patch.lines().filter(|l| l.starts_with("@@")).count(),
                if gap == 6 { 1 } else { 2 }
            );
            if gap == 7 {
                assert!(patch.contains("@@ -5,4 +6,4 @@"));
            }
            assert!(patch.ends_with("+new last\n\\ No newline at end of file\n"));
        }
    }

    #[test]
    fn absent_empty_and_binary_sides() {
        assert_eq!(unified_diff("x", None, None), "");
        assert_eq!(unified_diff("x", Some(b""), Some(b"")), "");
        assert_eq!(
            unified_diff("x", None, Some(b"")),
            "--- /dev/null\n+++ head/x\n@@ -0,0 +0,0 @@\n"
        );
        assert_eq!(
            unified_diff("x", Some(b""), None),
            "--- base/x\n+++ /dev/null\n@@ -0,0 +0,0 @@\n"
        );
        assert_eq!(
            unified_diff("x", None, Some(b"A\n")),
            "--- /dev/null\n+++ head/x\n@@ -0,0 +1,1 @@\n+A\n"
        );
        assert_eq!(
            unified_diff("x", Some(b"\0"), None),
            "Binary files base/x and /dev/null differ\n"
        );
    }

    #[test]
    fn divergent_inputs_keep_shared_middle_on_trace_limit() {
        let common = "shared\n".repeat(80);
        let old = format!("{}{common}old tail\n", "a\n".repeat(MAX_DISTANCE));
        let new = format!("{}{common}new tail\n", "b\n".repeat(MAX_DISTANCE));
        let patch = unified_diff("x", Some(old.as_bytes()), Some(new.as_bytes()));
        assert_eq!(patch.lines().filter(|l| l.starts_with("@@")).count(), 2);
        assert!(!patch.contains("-shared"));
        assert!(!patch.contains("+shared"));
        let sides = [(1, new.as_bytes()), (5, b"third\n".as_slice())];
        let merged = merge_text_kway(old.as_bytes(), &sides);
        assert!(merged.approximate);
        assert_eq!(merged.bytes, old.as_bytes());
        assert_eq!(merge_text_kway(old.as_bytes(), &sides), merged);
    }

    #[test]
    fn disjoint_edits_preserve_byte_lines() {
        let base = b"a\r\nkeep\r\nb";
        let left = b"\xff\r\nkeep\r\nb";
        let right = b"a\r\nkeep\r\nend";
        let merged = merge_text_kway(base, &[(1, base), (2, left), (3, right)]);
        assert_eq!(merged.bytes, b"\xff\r\nkeep\r\nend");
        assert!(merged.conflicts.is_empty());
        assert!(!merged.approximate);
    }

    #[test]
    fn same_gap_at_boundaries_and_interior() {
        for (base, gap) in [("a\nb\n", 0), ("a\nb\n", 1), ("a\nb\n", 2), ("", 0)] {
            let insert = |line| format!("{}{line}\n{}", &base[..2 * gap], &base[2 * gap..]);
            let (x, y) = (insert('x'), insert('y'));
            let same = merge_text_kway(base.as_bytes(), &[(1, x.as_bytes()), (2, x.as_bytes())]);
            assert_eq!(same.bytes, x.as_bytes());
            assert!(same.conflicts.is_empty());

            let diff = merge_text_kway(base.as_bytes(), &[(1, x.as_bytes()), (2, y.as_bytes())]);
            assert_eq!(diff.bytes, base.as_bytes());
            assert_eq!(
                diff.conflicts,
                [TextConflict {
                    base_start: gap,
                    base_end: gap,
                    merged_start: gap,
                    merged_end: gap,
                    base_bytes: vec![],
                    proposals: vec![(1, b"x\n".to_vec()), (2, b"y\n".to_vec())],
                }]
            );
        }
    }

    #[test]
    fn adjacent_replacements_and_both_deletion_endpoints_touch() {
        for (left, right, end) in [
            ("A\nb\n", "a\nB\n", 2),
            ("b\n", "z\na\nb\n", 1),
            ("b\n", "a\nz\nb\n", 1),
        ] {
            let merged = merge_text_kway(b"a\nb\n", &[(0, left.as_bytes()), (1, right.as_bytes())]);
            assert_eq!(merged.bytes, b"a\nb\n");
            let [c] = merged.conflicts.as_slice() else {
                panic!("expected one conflict")
            };
            assert_eq!((c.base_start, c.base_end), (0, end));
        }
    }

    #[test]
    fn transitive_component_reconstructs_complete_sides() {
        let base = b"a\nb\nc\nd\ne\n";
        let sides: [(usize, &[u8]); 3] = [
            (3, b"A\nb\nc\nD\ne\n"),
            (4, b"a\nBC\nd\ne\n"),
            (8, b"a\nb\nc\nd\nE\n"),
        ];
        let merged = merge_text_kway(base, &sides);
        assert_eq!(merged.bytes, base);
        assert_eq!(
            merged.conflicts,
            [TextConflict {
                base_start: 0,
                base_end: 5,
                merged_start: 0,
                merged_end: 5,
                base_bytes: base.to_vec(),
                proposals: sides.map(|(i, b)| (i, b.to_vec())).to_vec(),
            }]
        );
    }

    #[test]
    fn earlier_clean_changes_shift_merged_range() {
        for (prefix, start) in [("x\ny\na\n", 4), ("", 1)] {
            let side = format!("{prefix}keep\nLEFT");
            let merged = merge_text_kway(
                b"a\nkeep\nb",
                &[(0, side.as_bytes()), (1, b"a\nkeep\nRIGHT")],
            );
            assert_eq!(merged.bytes, format!("{prefix}keep\nb").as_bytes());
            let c = &merged.conflicts[0];
            assert_eq!((c.base_start, c.base_end), (2, 3));
            assert_eq!((c.merged_start, c.merged_end), (start, start + 1));
        }
    }
}
