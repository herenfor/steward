use std::collections::HashMap;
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

fn edit_script(old: &[&[u8]], new: &[&[u8]]) -> Vec<Edit> {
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
    if new.is_empty() {
        edits.extend(std::iter::repeat_n(Edit::Delete, old.len()));
    } else if old.is_empty() {
        edits.extend(std::iter::repeat_n(Edit::Insert, new.len()));
    } else {
        edits.extend(myers(old, new).unwrap_or_else(|| bounded_fallback(old, new)));
    }
    edits.extend(std::iter::repeat_n(Edit::Equal, suffix));
    edits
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
    let edits = edit_script(&old, &new);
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
    }
}
