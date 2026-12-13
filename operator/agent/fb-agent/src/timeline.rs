//! Timelines: a mark per promotion, so a replica that applied a lost primary's segments is told
//! apart from one that follows the new primary even where their segment numbers agree.
//!
//! A promoted replica's journal continues after the last segment it had (the branch); the old
//! primary may have journaled segments with the next numbers too, and a replica that fetched them
//! before the failover holds changes the new primary never had. Its position alone does not show
//! that once the new primary has journaled as far: it skips the new primary's segments with those
//! numbers as applied already and goes on from there on diverged data (CloudNativePG #11251,
//! #12028, PostgreSQL's timelines).
//!
//! `<REPLICATION_DIR>/timeline` (each declarative database's in its own tree) holds the history:
//! one `<id> <branch>` line per timeline, oldest first. Timeline n holds segments branch(n)+1 up
//! to branch(n+1); the last one is open. The first line of a root has the branch 0. A primary
//! without a history starts one (a root) the first time it is asked (TIMELINE); a promotion
//! appends a line to the history the replica had, with its own id, and the segment its journal
//! branched after. A replica promoted before it had a history starts one whose first branch is not
//! 0: what came before it is unknown.
//!
//! The puller asks the primary for its history before it fetches anything. The segment it holds
//! last (fetched or applied) is on one timeline in its own history and on one in the primary's:
//! the same one, it follows the primary and takes the primary's history as its own; another, it
//! holds changes the primary does not have, and it stops (`diverged`, DIVERGED) until the operator
//! re-seeds it. Where either side cannot tell (no history, a segment before a history's first
//! branch, a primary without TIMELINE), it goes on as before and takes the primary's history.

use crate::status::{control_file, control_path, slurp, Files};
use std::fs;
use std::io;
use std::path::Path;

/// The history's file, in REPLICATION_DIR or a declarative database's tree
pub const HISTORY: &str = "timeline";
/// What the puller found: `<segment> <ours> <theirs>`, while it refuses to apply the journal
pub const DIVERGED: &str = "diverged";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Entry {
    pub id: String,
    /// The last segment of the timeline before it: this one holds the segments after it
    pub branch: u64,
}

/// A timeline id: a pod name and a time, as the promotions write them; nothing with white space.
pub fn timeline_id(id: &str) -> bool {
    !id.is_empty() && id.len() <= 128 && id.bytes().all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
}

/// The history in a file's or a reply's lines; the lines that are not `<id> <branch>` are left
/// out, and so is a line whose branch is below the one before it.
pub fn parse(text: &str) -> Vec<Entry> {
    let mut entries: Vec<Entry> = Vec::new();
    for line in text.lines() {
        let mut words = line.split_whitespace();
        let (Some(id), Some(branch), None) = (words.next(), words.next(), words.next()) else {
            continue;
        };
        let Ok(branch) = branch.parse::<u64>() else { continue };
        if !timeline_id(id) || entries.last().is_some_and(|last| last.branch > branch) {
            continue;
        }
        entries.push(Entry {
            id: id.to_string(),
            branch,
        });
    }
    entries
}

pub fn format(entries: &[Entry]) -> String {
    entries.iter().map(|e| format!("{} {}\n", e.id, e.branch)).collect()
}

pub fn read(base: &Path) -> Vec<Entry> {
    parse(&fs::read_to_string(base.join(HISTORY)).unwrap_or_default())
}

fn write_atomic(path: &Path, content: &str) -> io::Result<()> {
    let mut temporary = path.as_os_str().to_owned();
    temporary.push(".tmp");
    fs::write(&temporary, content)?;
    fs::rename(&temporary, path)
}

pub fn write(base: &Path, entries: &[Entry]) -> io::Result<()> {
    write_atomic(&base.join(HISTORY), &format(entries))
}

/// The timeline segment `segment` is on in `history`; None where the history does not tell (none,
/// or a segment before its first branch).
pub fn on(history: &[Entry], segment: u64) -> Option<&str> {
    history.iter().rev().find(|e| e.branch < segment).map(|e| e.id.as_str())
}

#[derive(Debug, PartialEq, Eq)]
pub enum Verdict {
    /// The segment is on the same timeline on both sides
    Follows,
    /// One side cannot tell
    Unknown,
    /// The replica's segment is on `ours`, the primary's on `theirs`
    Diverged { ours: String, theirs: String },
}

/// Whether a replica that holds segments up to `position` of `ours` follows a primary of `theirs`.
pub fn verdict(ours: &[Entry], position: u64, theirs: &[Entry]) -> Verdict {
    if position == 0 {
        return Verdict::Follows;
    }
    match (on(ours, position), on(theirs, position)) {
        (Some(a), Some(b)) if a == b => Verdict::Follows,
        (Some(a), Some(b)) => Verdict::Diverged {
            ours: a.into(),
            theirs: b.into(),
        },
        _ => Verdict::Unknown,
    }
}

/// Appends the promotion of this instance to its history (none: a history of its own whose
/// first branch is not the root's, unless it branches at 0). Once per id. The timelines that
/// start after the branch are not its ancestors (it had not reached them): they are left out.
pub fn promoted(base: &Path, id: &str, branch: u64) -> io::Result<()> {
    let mut history = read(base);
    if history.iter().any(|e| e.id == id) {
        return Ok(());
    }
    history.retain(|e| e.branch < branch);
    history.push(Entry { id: id.into(), branch });
    write(base, &history)
}

/// The id of a promotion: the pod's name and the time.
pub fn new_id(pod: &str, now: u64) -> String {
    let pod: String = pod.chars().filter(|c| c.is_ascii_alphanumeric() || "._-".contains(*c)).collect();
    format!("{}-{now}", if pod.is_empty() { "instance" } else { &pod })
}

/// The segment number in a segment file name (`<db>.journal-<n>`).
pub fn segment_number(name: &str) -> Option<u64> {
    name.rsplit_once(".journal-")?.1.parse().ok()
}

impl Files {
    /// TIMELINE: the history, `<id> <branch>` lines, then ".". The primary starts one (a root)
    /// when it has none; not while it has a replica control file (a replica the ConfigMap names
    /// before its promotion wrote the history it carries on).
    pub fn timeline(&self, now: u64) -> String {
        let path = self.base.join(HISTORY);
        if !path.exists() && self.is_primary() && control_path(&self.source).is_none() && self.base.is_dir() {
            let root = format!("{} 0\n", new_id(&self.pod, now));
            let temporary = self.base.join(format!(".{HISTORY}.{}", std::process::id()));
            // a link fails where another request started the history meanwhile: one root
            if fs::write(&temporary, &root).is_ok() && fs::hard_link(&temporary, &path).is_ok() {
                println!("timeline history started: {}", root.trim_end());
            }
            let _ = fs::remove_file(&temporary);
        }
        format(&read(&self.base)) + ".\n"
    }

    /// DIVERGED: "OK none", or "OK <segment> <ours> <theirs>" while the puller refuses the journal.
    pub fn diverged(&self) -> String {
        let text = slurp(&self.base.join(DIVERGED));
        let words: Vec<&str> = text.split_whitespace().collect();
        match words[..] {
            [segment, ours, theirs] if segment.parse::<u64>().is_ok() && timeline_id(ours) && timeline_id(theirs) => {
                format!("OK {segment} {ours} {theirs}\n")
            }
            _ => "OK none\n".into(),
        }
    }
}

/// The last segment a replica holds: the one it fetched last (`state`, a segment name) or the
/// one its control file applied, whichever is later.
pub fn held(state: &str, source: &Path) -> u64 {
    let fetched = segment_number(state).unwrap_or(0);
    let applied = control_path(source)
        .and_then(|path| control_file(&path))
        .map(|(s, _)| s)
        .unwrap_or(0);
    fetched.max(applied)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    fn h(text: &str) -> Vec<Entry> {
        parse(text)
    }

    fn scratch(name: &str) -> PathBuf {
        let root = std::env::temp_dir().join(format!("fb-agent-timeline-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        for dir in ["repl", "source"] {
            fs::create_dir_all(root.join(dir)).unwrap();
        }
        root
    }

    fn files(root: &Path) -> Files {
        Files {
            database: root.join("mydb.fdb"),
            archive: root.join("archive"),
            source: root.join("source"),
            base: root.join("repl"),
            primary_file: root.join("primary"),
            pod: "db-0".into(),
        }
    }

    #[test]
    fn parses_histories() {
        assert_eq!(
            h("db-0-1 0\n\nnot a line\ndb-1-2 40\nbad id! 41\ndb-2-3 30\ndb-2-4 57 x\ndb-2-5 57\n"),
            vec![
                Entry {
                    id: "db-0-1".into(),
                    branch: 0
                },
                Entry {
                    id: "db-1-2".into(),
                    branch: 40
                },
                Entry {
                    id: "db-2-5".into(),
                    branch: 57
                },
            ]
        );
        assert_eq!(format(&h("a 0\nb 7\n")), "a 0\nb 7\n");
        assert!(h("").is_empty());
    }

    #[test]
    fn tells_the_timeline_of_a_segment() {
        let history = h("t1 0\nt2 40\nt3 57\n");
        assert_eq!(on(&history, 1), Some("t1"));
        assert_eq!(on(&history, 40), Some("t1"));
        assert_eq!(on(&history, 41), Some("t2"));
        assert_eq!(on(&history, 57), Some("t2"));
        assert_eq!(on(&history, 58), Some("t3"));
        assert_eq!(on(&history, 1000), Some("t3"));
        // a history that starts at a promotion: nothing before its branch
        let late = h("t2 40\n");
        assert_eq!(on(&late, 40), None);
        assert_eq!(on(&late, 41), Some("t2"));
        assert_eq!(on(&[], 5), None);
    }

    #[test]
    fn tells_a_diverged_replica() {
        let old = h("t1 0\n");
        let new = h("t1 0\nt2 40\n");
        // applied up to the branch: it follows the new primary
        assert_eq!(verdict(&old, 40, &new), Verdict::Follows);
        assert_eq!(verdict(&old, 12, &new), Verdict::Follows);
        // the lost primary's segment 41 (and on): the new primary's 41 is another
        assert_eq!(
            verdict(&old, 41, &new),
            Verdict::Diverged {
                ours: "t1".into(),
                theirs: "t2".into()
            }
        );
        assert_eq!(
            verdict(&old, 75, &new),
            Verdict::Diverged {
                ours: "t1".into(),
                theirs: "t2".into()
            }
        );
        // following the new primary already
        assert_eq!(verdict(&new, 75, &new), Verdict::Follows);
        // a primary that went back (its history ends earlier): the segments before the branch
        // are the same, the later ones are not
        assert_eq!(verdict(&new, 30, &old), Verdict::Follows);
        assert_eq!(
            verdict(&new, 41, &old),
            Verdict::Diverged {
                ours: "t2".into(),
                theirs: "t1".into()
            }
        );
        // another lineage altogether
        assert_eq!(
            verdict(&h("x 0\n"), 3, &old),
            Verdict::Diverged {
                ours: "x".into(),
                theirs: "t1".into()
            }
        );
        // two promotions after the same lost primary (sibling timelines)
        assert_eq!(
            verdict(&h("t1 0\nt3 45\n"), 46, &new),
            Verdict::Diverged {
                ours: "t3".into(),
                theirs: "t2".into()
            }
        );
        assert_eq!(verdict(&h("t1 0\nt3 45\n"), 39, &new), Verdict::Follows);
        // nothing held, no history, or a segment a history does not cover: not told
        assert_eq!(verdict(&old, 0, &new), Verdict::Follows);
        assert_eq!(verdict(&[], 41, &new), Verdict::Unknown);
        assert_eq!(verdict(&old, 41, &[]), Verdict::Unknown);
        assert_eq!(verdict(&old, 30, &h("t2 40\n")), Verdict::Unknown);
        assert_eq!(verdict(&h("t2 40\n"), 41, &h("t2 40\nt4 60\n")), Verdict::Follows);
    }

    #[test]
    fn records_promotions() {
        let root = scratch("promoted");
        let base = root.join("repl");
        // a replica without a history: its own, from its branch
        promoted(&base, "db-1-100", 40).unwrap();
        assert_eq!(fs::read_to_string(base.join(HISTORY)).unwrap(), "db-1-100 40\n");
        // once per id
        promoted(&base, "db-1-100", 40).unwrap();
        promoted(&base, "db-2-200", 57).unwrap();
        assert_eq!(fs::read_to_string(base.join(HISTORY)).unwrap(), "db-1-100 40\ndb-2-200 57\n");
        // a replica that had not reached the last timeline: it branches off the one before
        promoted(&base, "db-0-300", 50).unwrap();
        assert_eq!(fs::read_to_string(base.join(HISTORY)).unwrap(), "db-1-100 40\ndb-0-300 50\n");
        fs::write(base.join(HISTORY), "t1 0\nt2 40\n").unwrap();
        promoted(&base, "db-0-400", 40).unwrap();
        assert_eq!(fs::read_to_string(base.join(HISTORY)).unwrap(), "t1 0\ndb-0-400 40\n");
        assert_eq!(new_id("db-1", 1700000000), "db-1-1700000000");
        assert_eq!(new_id("", 5), "instance-5");
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn answers_timeline_and_diverged() {
        let root = scratch("requests");
        let f = files(&root);
        // a replica (another primary named) has none and starts none
        fs::write(&f.primary_file, "db-1.db-headless\n").unwrap();
        assert_eq!(f.timeline(1700000000), ".\n");
        assert!(!f.base.join(HISTORY).exists());
        // the primary starts a root, once
        fs::write(&f.primary_file, "db-0.db-headless\n").unwrap();
        assert_eq!(f.timeline(1700000000), "db-0-1700000000 0\n.\n");
        assert_eq!(f.timeline(1700000099), "db-0-1700000000 0\n.\n");
        // not while it still has a replica control file (named before its promotion)
        fs::remove_file(f.base.join(HISTORY)).unwrap();
        fs::write(f.source.join("{6A0B3C1D-0000-4000-8000-000000000001}"), b"FBREPLCTL").unwrap();
        assert_eq!(f.timeline(1700000000), ".\n");

        assert_eq!(f.diverged(), "OK none\n");
        fs::write(f.base.join(DIVERGED), "41 db-0-1 db-1-2\n").unwrap();
        assert_eq!(f.diverged(), "OK 41 db-0-1 db-1-2\n");
        fs::write(f.base.join(DIVERGED), "garbage\n").unwrap();
        assert_eq!(f.diverged(), "OK none\n");
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn tells_the_segment_held() {
        let root = scratch("held");
        let source = root.join("source");
        assert_eq!(held("", &source), 0);
        assert_eq!(held("mydb.fdb.journal-000000042", &source), 42);
        let mut control = b"FBREPLCTL\0".to_vec();
        control.extend(1u16.to_le_bytes());
        control.extend(0u32.to_le_bytes());
        control.extend(57u64.to_le_bytes());
        control.extend([0u8; 16]);
        fs::write(source.join("{6A0B3C1D-0000-4000-8000-000000000001}"), control).unwrap();
        assert_eq!(held("mydb.fdb.journal-000000042", &source), 57);
        assert_eq!(held("mydb.fdb.journal-000000060", &source), 60);
        fs::remove_dir_all(root).unwrap();
    }
}
