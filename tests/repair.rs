//! Regression tests, and a random comparison of `FileTransport` with a plain model.
use lau_shell_transport::*;
use std::io::{Cursor, Write};
use std::path::{Path, PathBuf};

fn env(from: &str) -> Envelope {
    Envelope::new(from, "me", MessageType::Task, "{}")
}
fn line(from: &str) -> Vec<u8> {
    let mut v = env(from).to_json().unwrap().into_bytes();
    v.push(b'\n');
    v
}
fn open(dir: &Path) -> (FileTransport, PathBuf, PathBuf) {
    let (i, o) = (dir.join("in"), dir.join("out"));
    (FileTransport::new(i.clone(), o.clone()).unwrap(), i, o)
}
fn append(p: &Path, b: &[u8]) {
    let mut f = std::fs::OpenOptions::new().append(true).open(p).unwrap();
    f.write_all(b).unwrap();
}
/// Everything delivered until the inbox is drained: senders, and "!" for a reported refusal.
fn drain(t: &dyn Transport) -> Vec<String> {
    let mut out = Vec::new();
    for _ in 0..10_000 {
        match t.receive() {
            Ok(Some(e)) => out.push(e.from_shell),
            Ok(None) => return out,
            Err(_) => out.push("!".into()),
        }
    }
    panic!("receive never reported an empty inbox");
}

#[test]
fn many_bad_lines_do_not_overflow_the_stack() {
    let d = tempfile::tempdir().unwrap();
    let (t, i, _) = open(d.path());
    append(&i, &b"x\n".repeat(200_000));
    append(&i, &line("good"));
    let mut refused = 0;
    loop {
        match t.receive() {
            Ok(Some(e)) => break assert_eq!(e.from_shell, "good"),
            Ok(None) => panic!("message lost"),
            Err(_) => refused += 1,
        }
    }
    assert_eq!(refused, 200_000);
}

#[test]
fn a_line_still_being_written_is_left_for_later() {
    let d = tempfile::tempdir().unwrap();
    let (t, i, _) = open(d.path());
    let l = line("slow");
    append(&i, &l[..20]);
    assert_eq!(drain(&t), Vec::<String>::new());
    t.flush_inbox().unwrap();
    append(&i, &l[20..]);
    assert_eq!(drain(&t), ["slow"]);
}

#[test]
fn a_non_utf8_line_does_not_block_the_inbox() {
    let d = tempfile::tempdir().unwrap();
    let (t, i, _) = open(d.path());
    append(&i, b"\xff\xfe\n");
    append(&i, &line("after"));
    assert_eq!(drain(&t), ["!", "after"]);
}

#[test]
fn an_over_long_line_is_refused_once() {
    let d = tempfile::tempdir().unwrap();
    let (t, i, _) = open(d.path());
    append(&i, &vec![b'a'; 17 << 20]);
    assert_eq!(drain(&t), ["!"]);
    append(&i, b"aaa\n");
    append(&i, &line("after"));
    assert_eq!(drain(&t), ["after"]);
}

#[test]
fn a_shortened_inbox_is_reported_and_read_again() {
    let d = tempfile::tempdir().unwrap();
    let (t, i, _) = open(d.path());
    append(&i, &line("a-long-sender-name"));
    assert_eq!(drain(&t), ["a-long-sender-name"]);
    std::fs::write(&i, line("b")).unwrap();
    assert_eq!(drain(&t), ["!", "b"]);
}

#[test]
fn send_is_not_glued_to_an_unfinished_line() {
    let d = tempfile::tempdir().unwrap();
    let (t, _, o) = open(d.path());
    append(&o, b"{\"half");
    t.send(&env("whole")).unwrap();
    let r = FileTransport::new(o, d.path().join("x")).unwrap();
    assert_eq!(drain(&r), ["!", "whole"]);
}

#[test]
fn random_inboxes_match_a_plain_model() {
    let mut seed = 0x2545_f491_4f6c_dd1du64;
    let mut rnd = move |n: u64| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed % n
    };
    for case in 0..100 {
        let mut all = Vec::new();
        for k in 0..rnd(8) {
            match rnd(5) {
                0 => all.extend_from_slice(b"junk\n"),
                1 => all.extend_from_slice(b"\x80\n"),
                2 => all.extend_from_slice(b"  \r\n"),
                _ => all.extend(line(&format!("m{k}"))),
            }
        }
        if rnd(2) == 0 {
            all.extend_from_slice(&line("tail")[..30]);
        }
        // Model: only newline-terminated lines count; blank ones are ignored.
        let end = all.iter().rposition(|&b| b == b'\n').map_or(0, |p| p + 1);
        let want: Vec<String> = all[..end]
            .split_inclusive(|&b| b == b'\n')
            .filter_map(|l| match std::str::from_utf8(l) {
                Ok(s) if s.trim().is_empty() => None,
                Ok(s) => Some(Envelope::from_json(s.trim()).map_or("!".into(), |e| e.from_shell)),
                Err(_) => Some("!".into()),
            })
            .collect();
        let d = tempfile::tempdir().unwrap();
        let (t, i, _) = open(d.path());
        let (mut at, mut got) = (0, Vec::new());
        while at < all.len() {
            let next = (at + 1 + rnd(200) as usize).min(all.len());
            append(&i, &all[at..next]);
            at = next;
            got.extend(drain(&t));
        }
        assert_eq!(got, want, "case {case}");
    }
}

fn stdio(input: Vec<u8>) -> StdioTransport {
    StdioTransport::with_io(Box::new(Cursor::new(input)), Box::new(std::io::sink()))
}
fn frame(payload: &[u8]) -> Vec<u8> {
    let mut v = (payload.len() as u32).to_le_bytes().to_vec();
    v.extend_from_slice(payload);
    v
}

#[test]
fn an_over_long_frame_is_refused_and_skipped() {
    let mut input = frame(&vec![b'a'; 17 << 20]);
    input.extend(frame(env("after").to_json().unwrap().as_bytes()));
    assert_eq!(drain(&stdio(input)), ["!", "after"]);
}

#[test]
fn a_cut_frame_header_is_an_error() {
    assert!(stdio(vec![5, 0]).receive().is_err());
}

#[test]
fn an_over_long_message_is_not_sent() {
    let mut e = env("big");
    e.payload = "a".repeat(17 << 20);
    assert!(stdio(Vec::new()).send(&e).is_err());
    let d = tempfile::tempdir().unwrap();
    assert!(open(d.path()).0.send(&e).is_err());
}

#[test]
fn a_huge_ttl_does_not_panic() {
    assert!(!env("a").with_ttl(u64::MAX).is_expired());
}

#[test]
fn memory_poll_waits_for_a_message() {
    let t = std::sync::Arc::new(MemoryTransport::new("m"));
    let w = t.clone();
    let h = std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_millis(100));
        w.inject(env("late"));
    });
    assert_eq!(t.poll(5_000).unwrap().unwrap().from_shell, "late");
    h.join().unwrap();
}

#[test]
fn one_failing_shell_does_not_stop_a_broadcast_or_receiving() {
    for _ in 0..20 {
        let d = tempfile::tempdir().unwrap();
        let mut bad = MemoryTransport::new("bad");
        bad.close().unwrap();
        let (good, i, o) = open(d.path());
        append(&i, &line("in"));
        let mut r = TransportRouter::new();
        r.register("bad".into(), Box::new(bad));
        r.register("good".into(), Box::new(good));
        // A shell whose outbox has become a folder cannot be written.
        let (broken, _, bo) = {
            let sub = d.path().join("s");
            std::fs::create_dir_all(&sub).unwrap();
            open(&sub)
        };
        std::fs::remove_file(&bo).unwrap();
        std::fs::create_dir(&bo).unwrap();
        r.register("broken".into(), Box::new(broken));
        assert!(r
            .route(&Envelope::new("x", "*", MessageType::Task, "{}"))
            .is_err());
        assert!(!std::fs::read(&o).unwrap().is_empty());
        assert_eq!(r.receive_any(0).unwrap().unwrap().1.from_shell, "in");
    }
}
