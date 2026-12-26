use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, Read, Seek, SeekFrom, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;

use crate::envelope::Envelope;
use crate::error::TransportError;
use crate::transport::{Transport, MAX_MESSAGE_BYTES};

/// File-based transport using JSONL files with flock for concurrency safety.
///
/// The read position is kept in memory only: a new `FileTransport` on an existing
/// inbox starts at the beginning and delivers the old messages again. To resume,
/// save [`cursor_pos`](Self::cursor_pos) and pass it to [`set_cursor`](Self::set_cursor).
pub struct FileTransport {
    inbox_path: PathBuf,
    outbox_path: PathBuf,
    cursor: Mutex<Cursor>,
    connected: AtomicBool,
}

#[derive(Default)]
struct Cursor {
    pos: u64,
    /// Inside a line that was already refused for its length.
    skipping: bool,
}

fn io_err(e: std::io::Error) -> TransportError {
    TransportError::Io(e.to_string())
}

/// Lock with flock(2) on Unix. The lock is released when the file is closed.
fn lock(_file: &File, _exclusive: bool) -> Result<(), TransportError> {
    #[cfg(unix)]
    {
        use std::os::unix::io::AsRawFd;
        let op = if _exclusive {
            libc::LOCK_EX
        } else {
            libc::LOCK_SH
        };
        if unsafe { libc::flock(_file.as_raw_fd(), op) } == -1 {
            return Err(TransportError::FileLockFailed(
                std::io::Error::last_os_error().to_string(),
            ));
        }
    }
    Ok(())
}

impl FileTransport {
    /// Create a new file transport. Auto-creates directories and files.
    /// Both paths must name regular files.
    pub fn new(inbox_path: PathBuf, outbox_path: PathBuf) -> Result<Self, TransportError> {
        for path in [&inbox_path, &outbox_path] {
            if let Some(parent) = path.parent() {
                std::fs::create_dir_all(parent).map_err(io_err)?;
            }
            // Ensure files exist
            let file = OpenOptions::new()
                .create(true)
                .append(true)
                .open(path)
                .map_err(io_err)?;
            if !file.metadata().map_err(io_err)?.is_file() {
                return Err(TransportError::Io(format!(
                    "{} is not a regular file",
                    path.display()
                )));
            }
        }

        Ok(Self {
            inbox_path,
            outbox_path,
            cursor: Mutex::default(),
            connected: AtomicBool::new(true),
        })
    }

    /// Mark all complete messages now in the inbox as consumed. A line still
    /// being written (no newline yet) is kept.
    pub fn flush_inbox(&self) -> Result<(), TransportError> {
        if !self.connected.load(Ordering::SeqCst) {
            return Err(TransportError::Disconnected);
        }
        let mut cursor = self.cursor.lock().unwrap();
        let mut file = File::open(&self.inbox_path).map_err(io_err)?;
        lock(&file, false)?;
        let mut end = file.metadata().map_err(io_err)?.len();
        let mut buf = [0u8; 4096];
        while end > 0 {
            let start = end.saturating_sub(buf.len() as u64);
            let chunk = &mut buf[..(end - start) as usize];
            file.seek(SeekFrom::Start(start)).map_err(io_err)?;
            file.read_exact(chunk).map_err(io_err)?;
            if let Some(i) = chunk.iter().rposition(|&b| b == b'\n') {
                end = start + i as u64 + 1;
                break;
            }
            end = start;
        }
        *cursor = Cursor {
            pos: end,
            skipping: false,
        };
        Ok(())
    }

    /// Get the current cursor position (bytes read from inbox).
    pub fn cursor_pos(&self) -> u64 {
        self.cursor.lock().unwrap().pos
    }

    /// Set the read position, for example one saved from [`cursor_pos`](Self::cursor_pos)
    /// before a restart. It should be the start of a line.
    pub fn set_cursor(&self, pos: u64) {
        *self.cursor.lock().unwrap() = Cursor {
            pos,
            skipping: false,
        };
    }

    /// The next non-blank complete line. A refused line is consumed and returned as an error.
    fn read_new_line(&self) -> Result<Option<String>, TransportError> {
        let mut cursor = self.cursor.lock().unwrap();
        let file = File::open(&self.inbox_path).map_err(io_err)?;
        lock(&file, false)?;
        let len = file.metadata().map_err(io_err)?.len();
        if len < cursor.pos {
            let old = cursor.pos;
            *cursor = Cursor::default();
            return Err(TransportError::Io(format!(
                "inbox shrank from at least {old} to {len} bytes; reading again from the start"
            )));
        }
        let mut reader = BufReader::new(file);
        reader.seek(SeekFrom::Start(cursor.pos)).map_err(io_err)?;
        // Stop at the length seen above, so a busy writer cannot keep this loop going.
        let mut reader = reader.take(len - cursor.pos);

        let mut buf = Vec::new();
        loop {
            buf.clear();
            // One byte more than the limit, for the newline.
            let n = (&mut reader)
                .take(MAX_MESSAGE_BYTES as u64 + 1)
                .read_until(b'\n', &mut buf)
                .map_err(io_err)?;
            if n == 0 {
                return Ok(None);
            }
            let start = cursor.pos;
            let complete = buf.last() == Some(&b'\n');
            if cursor.skipping {
                cursor.pos += n as u64;
                cursor.skipping = !complete;
                continue;
            }
            if !complete {
                if n <= MAX_MESSAGE_BYTES {
                    return Ok(None); // Not finished yet: leave it.
                }
                cursor.pos += n as u64;
                cursor.skipping = true;
                return Err(TransportError::Serialization(format!(
                    "inbox line at byte {start} is longer than {MAX_MESSAGE_BYTES} bytes; skipped"
                )));
            }
            cursor.pos += n as u64;
            match std::str::from_utf8(&buf) {
                Ok(s) if s.trim().is_empty() => {}
                Ok(s) => return Ok(Some(s.trim().to_string())),
                Err(_) => {
                    return Err(TransportError::Serialization(format!(
                        "inbox line at byte {start} is not UTF-8; skipped"
                    )))
                }
            }
        }
    }
}

impl Transport for FileTransport {
    fn send(&self, envelope: &Envelope) -> Result<(), TransportError> {
        if !self.connected.load(Ordering::SeqCst) {
            return Err(TransportError::Disconnected);
        }
        let mut line = envelope.to_json()?.into_bytes();
        if line.len() > MAX_MESSAGE_BYTES {
            return Err(TransportError::Serialization(format!(
                "message is longer than {MAX_MESSAGE_BYTES} bytes"
            )));
        }
        line.push(b'\n');
        let mut file = OpenOptions::new()
            .create(true)
            .read(true)
            .append(true)
            .open(&self.outbox_path)
            .map_err(io_err)?;
        lock(&file, true)?;

        // A writer that died mid-line must not swallow this message.
        if file.metadata().map_err(io_err)?.len() > 0 {
            let mut last = [0u8; 1];
            file.seek(SeekFrom::End(-1)).map_err(io_err)?;
            file.read_exact(&mut last).map_err(io_err)?;
            if last != *b"\n" {
                line.insert(0, b'\n');
            }
        }
        file.write_all(&line).map_err(io_err)
    }

    fn receive(&self) -> Result<Option<Envelope>, TransportError> {
        if !self.connected.load(Ordering::SeqCst) {
            return Err(TransportError::Disconnected);
        }
        match self.read_new_line()? {
            Some(line) => Envelope::from_json(&line).map(Some),
            None => Ok(None),
        }
    }

    fn poll(&self, timeout_ms: u64) -> Result<Option<Envelope>, TransportError> {
        if !self.connected.load(Ordering::SeqCst) {
            return Err(TransportError::Disconnected);
        }
        // Try immediately
        if let Some(e) = self.receive()? {
            return Ok(Some(e));
        }
        if timeout_ms == 0 {
            return Ok(None);
        }
        // Simple polling loop with 50ms intervals
        let start = std::time::Instant::now();
        let interval = std::time::Duration::from_millis(50);
        while start.elapsed().as_millis() < timeout_ms as u128 {
            std::thread::sleep(interval);
            if let Some(e) = self.receive()? {
                return Ok(Some(e));
            }
        }
        Ok(None)
    }

    fn close(&mut self) -> Result<(), TransportError> {
        self.connected.store(false, Ordering::SeqCst);
        Ok(())
    }

    fn is_connected(&self) -> bool {
        self.connected.load(Ordering::SeqCst)
    }

    fn endpoint(&self) -> &str {
        self.inbox_path.to_str().unwrap_or("invalid-path")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::message_type::MessageType;
    use tempfile::TempDir;

    fn test_env(from: &str, to: &str) -> Envelope {
        Envelope::new(from, to, MessageType::Task, r#"{"ok":true}"#)
    }

    fn setup() -> (TempDir, PathBuf, PathBuf) {
        let dir = TempDir::new().unwrap();
        let inbox = dir.path().join("inbox.jsonl");
        let outbox = dir.path().join("outbox.jsonl");
        (dir, inbox, outbox)
    }

    #[test]
    fn create_auto_makes_dirs() {
        let dir = TempDir::new().unwrap();
        let inbox = dir.path().join("sub/dir/inbox.jsonl");
        let outbox = dir.path().join("sub/dir/outbox.jsonl");
        let _t = FileTransport::new(inbox.clone(), outbox.clone()).unwrap();
        assert!(inbox.exists());
        assert!(outbox.exists());
    }

    #[test]
    fn send_appends_to_outbox() {
        let (_dir, inbox, outbox) = setup();
        let t = FileTransport::new(inbox, outbox.clone()).unwrap();
        t.send(&test_env("a", "b")).unwrap();
        t.send(&test_env("c", "d")).unwrap();
        let contents = std::fs::read_to_string(&outbox).unwrap();
        let lines: Vec<&str> = contents.lines().filter(|l| !l.is_empty()).collect();
        assert_eq!(lines.len(), 2);
    }

    #[test]
    fn receive_reads_from_inbox() {
        let (_dir, inbox, outbox) = setup();
        // Write a message directly to the inbox file
        let e = test_env("x", "y");
        let json = e.to_json().unwrap();
        std::fs::write(&inbox, format!("{json}\n")).unwrap();

        let t = FileTransport::new(inbox, outbox).unwrap();
        let received = t.receive().unwrap().unwrap();
        assert_eq!(received.from_shell, "x");
    }

    #[test]
    fn receive_returns_none_when_empty() {
        let (_dir, inbox, outbox) = setup();
        let t = FileTransport::new(inbox, outbox).unwrap();
        assert!(t.receive().unwrap().is_none());
    }

    #[test]
    fn cursor_advances() {
        let (_dir, inbox, outbox) = setup();
        let e = test_env("a", "b");
        let json = e.to_json().unwrap();
        std::fs::write(&inbox, format!("{json}\n")).unwrap();

        let t = FileTransport::new(inbox, outbox).unwrap();
        assert_eq!(t.cursor_pos(), 0);
        t.receive().unwrap().unwrap();
        assert!(t.cursor_pos() > 0);
        // Second receive returns None (cursor past the line)
        assert!(t.receive().unwrap().is_none());
    }

    #[test]
    fn flush_inbox_advances_cursor() {
        let (_dir, inbox, outbox) = setup();
        let e = test_env("a", "b");
        std::fs::write(&inbox, format!("{}\n", e.to_json().unwrap())).unwrap();

        let t = FileTransport::new(inbox, outbox).unwrap();
        assert_eq!(t.cursor_pos(), 0);
        t.flush_inbox().unwrap();
        assert!(t.cursor_pos() > 0);
        assert!(t.receive().unwrap().is_none());
    }

    #[test]
    fn close_disconnects() {
        let (_dir, inbox, outbox) = setup();
        let mut t = FileTransport::new(inbox, outbox).unwrap();
        assert!(t.is_connected());
        t.close().unwrap();
        assert!(!t.is_connected());
    }

    #[test]
    fn send_after_close_fails() {
        let (_dir, inbox, outbox) = setup();
        let mut t = FileTransport::new(inbox, outbox).unwrap();
        t.close().unwrap();
        assert!(matches!(
            t.send(&test_env("a", "b")),
            Err(TransportError::Disconnected)
        ));
    }

    #[test]
    fn receive_after_close_fails() {
        let (_dir, inbox, outbox) = setup();
        let mut t = FileTransport::new(inbox, outbox).unwrap();
        t.close().unwrap();
        assert!(matches!(t.receive(), Err(TransportError::Disconnected)));
    }

    #[test]
    fn endpoint_is_inbox_path() {
        let (_dir, inbox, outbox) = setup();
        let t = FileTransport::new(inbox.clone(), outbox).unwrap();
        assert!(t.endpoint().contains("inbox.jsonl"));
    }

    #[test]
    fn multiple_messages_sequential() {
        let (_dir, inbox, outbox) = setup();
        let e1 = test_env("a", "b");
        let e2 = test_env("c", "d");
        let e3 = test_env("e", "f");
        let mut contents = String::new();
        contents.push_str(&format!("{}\n", e1.to_json().unwrap()));
        contents.push_str(&format!("{}\n", e2.to_json().unwrap()));
        contents.push_str(&format!("{}\n", e3.to_json().unwrap()));
        std::fs::write(&inbox, contents).unwrap();

        let t = FileTransport::new(inbox, outbox).unwrap();
        let r1 = t.receive().unwrap().unwrap();
        assert_eq!(r1.from_shell, "a");
        let r2 = t.receive().unwrap().unwrap();
        assert_eq!(r2.from_shell, "c");
        let r3 = t.receive().unwrap().unwrap();
        assert_eq!(r3.from_shell, "e");
        assert!(t.receive().unwrap().is_none());
    }

    #[test]
    fn malformed_lines_skipped() {
        let (_dir, inbox, outbox) = setup();
        let e = test_env("a", "b");
        let mut contents = String::new();
        contents.push_str("not json\n");
        contents.push_str(&format!("{}\n", e.to_json().unwrap()));
        std::fs::write(&inbox, contents).unwrap();

        let t = FileTransport::new(inbox, outbox).unwrap();
        // The malformed line is reported, then the valid one arrives.
        assert!(t.receive().is_err());
        let r = t.receive().unwrap().unwrap();
        assert_eq!(r.from_shell, "a");
        assert!(t.receive().unwrap().is_none());
    }

    #[test]
    fn poll_returns_immediately_if_available() {
        let (_dir, inbox, outbox) = setup();
        let e = test_env("a", "b");
        std::fs::write(&inbox, format!("{}\n", e.to_json().unwrap())).unwrap();
        let t = FileTransport::new(inbox, outbox).unwrap();
        let r = t.poll(0).unwrap().unwrap();
        assert_eq!(r.from_shell, "a");
    }

    #[test]
    fn concurrent_writes() {
        let (_dir, inbox, outbox) = setup();
        let t = std::sync::Arc::new(FileTransport::new(inbox, outbox.clone()).unwrap());

        let handles: Vec<_> = (0..4)
            .map(|i| {
                let t = std::sync::Arc::clone(&t);
                std::thread::spawn(move || {
                    let e = Envelope::new(format!("shell-{i}"), "target", MessageType::Task, "{}");
                    t.send(&e).unwrap();
                })
            })
            .collect();

        for h in handles {
            h.join().unwrap();
        }

        let contents = std::fs::read_to_string(&outbox).unwrap();
        let count = contents.lines().filter(|l| !l.trim().is_empty()).count();
        assert_eq!(count, 4);
    }
}
