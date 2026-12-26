//! The live transcript as a file, for a program that follows the call.
//!
//! That program creates `$XDG_RUNTIME_DIR/parley/`. While the folder exists, a
//! recording writes its transcript events to `live.ndjson` in it, one JSON
//! object per line, and deletes the file when it ends.

use crate::events::{EventSink, SharedEventSink};
use serde_json::{json, Value};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

fn folder() -> Option<PathBuf> {
    Some(dirs::runtime_dir()?.join("parley"))
}

/// Whether a program wants to follow the call.
pub fn is_followed() -> bool {
    folder().is_some_and(|folder| folder.is_dir())
}

/// Delete a file left behind by a crash.
pub fn remove_leftover() {
    if let Some(folder) = folder() {
        let _ = fs::remove_file(folder.join("live.ndjson"));
    }
}

/// Passes events on to `sink` and writes the transcript ones to the file.
struct LiveFeed {
    sink: SharedEventSink,
    file: PathBuf,
    /// Final lines so far, for a program that starts following later.
    history: Mutex<String>,
}

/// The recording has ended when the returned sink is dropped.
pub fn start(sink: SharedEventSink, meeting_id: &str) -> SharedEventSink {
    remove_leftover();
    match folder() {
        Some(folder) => LiveFeed::start(sink, meeting_id, &folder),
        None => sink,
    }
}

fn line(event: &str, payload: &Value) -> String {
    let at = chrono::Utc::now().timestamp_millis();
    format!(
        "{}\n",
        json!({ "at": at, "event": event, "payload": payload })
    )
}

impl LiveFeed {
    fn start(sink: SharedEventSink, meeting_id: &str, folder: &Path) -> SharedEventSink {
        let feed = Self {
            sink,
            file: folder.join("live.ndjson"),
            history: Mutex::new(line(
                "recording-started",
                &json!({ "meeting_id": meeting_id }),
            )),
        };
        feed.write("", false);
        Arc::new(feed)
    }

    /// Append to the file, starting it first if needed. Without the folder
    /// nobody follows and nothing is written.
    fn write(&self, lines: &str, remember: bool) {
        let mut history = self.history.lock().unwrap();
        if remember {
            history.push_str(lines);
        }
        let Ok(mut file) = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.file)
        else {
            return;
        };
        let written = if file.metadata().is_ok_and(|m| m.len() > 0) {
            file.write_all(lines.as_bytes())
        } else {
            file.write_all(history.as_bytes()).and_then(|_| {
                if remember {
                    Ok(())
                } else {
                    file.write_all(lines.as_bytes())
                }
            })
        };
        if let Err(e) = written {
            log::warn!("Cannot write the live transcript: {e}");
        }
    }
}

impl EventSink for LiveFeed {
    fn emit_value(&self, event: &str, payload: Value) -> Result<(), String> {
        if matches!(event, "transcript-partial" | "transcript-update") {
            let line = line(event, &payload);
            self.write(&line, event == "transcript-update");
        }
        self.sink.emit_value(event, payload)
    }
}

impl Drop for LiveFeed {
    fn drop(&mut self) {
        if self.file.exists() {
            self.write(&line("recording-stopped", &json!({})), false);
            let _ = fs::remove_file(&self.file);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::events::{EventSinkExt, RecordingSink};

    fn events(file: &Path) -> Vec<(String, Value)> {
        fs::read_to_string(file)
            .unwrap()
            .lines()
            .map(|line| {
                let mut line: Value = serde_json::from_str(line).unwrap();
                assert!(line["at"].is_i64());
                (
                    line["event"].as_str().unwrap().to_owned(),
                    line["payload"].take(),
                )
            })
            .collect()
    }

    #[test]
    fn writes_the_transcript_and_passes_every_event_on() {
        let folder = tempfile::tempdir().unwrap();
        let file = folder.path().join("live.ndjson");
        let shown = Arc::new(RecordingSink::new());
        let feed = LiveFeed::start(shown.clone(), "m1", folder.path());
        feed.emit_event("transcript-partial", &json!({ "text": "So" }))
            .unwrap();
        feed.emit_event("speech-detected", &json!({})).unwrap();
        feed.emit_event("transcript-update", &json!({ "text": "So far." }))
            .unwrap();

        assert_eq!(shown.events().len(), 3);
        assert_eq!(
            events(&file),
            [
                (
                    "recording-started".to_owned(),
                    json!({ "meeting_id": "m1" })
                ),
                ("transcript-partial".to_owned(), json!({ "text": "So" })),
                ("transcript-update".to_owned(), json!({ "text": "So far." })),
            ]
        );
        drop(feed);
        assert!(!file.exists());
    }

    #[test]
    fn a_late_follower_gets_the_finished_lines() {
        let place = tempfile::tempdir().unwrap();
        let folder = place.path().join("parley");
        let feed = LiveFeed::start(Arc::new(RecordingSink::new()), "m1", &folder);
        feed.emit_event("transcript-partial", &json!({ "text": "Fir" }))
            .unwrap();
        feed.emit_event("transcript-update", &json!({ "text": "First." }))
            .unwrap();
        assert!(!folder.exists(), "only the follower creates the folder");

        fs::create_dir(&folder).unwrap();
        feed.emit_event("transcript-partial", &json!({ "text": "Second" }))
            .unwrap();
        let names: Vec<_> = events(&folder.join("live.ndjson"))
            .into_iter()
            .map(|e| e.0)
            .collect();
        assert_eq!(
            names,
            [
                "recording-started",
                "transcript-update",
                "transcript-partial"
            ]
        );

        let file = folder.join("live.ndjson");
        let before = fs::read_to_string(&file).unwrap();
        fs::remove_file(&file).unwrap();
        feed.emit_event("transcript-update", &json!({ "text": "Second." }))
            .unwrap();
        let after = fs::read_to_string(&file).unwrap();
        assert_eq!(before.lines().next(), after.lines().next());
        assert_eq!(events(&file).len(), 3);
        fs::remove_dir_all(&folder).unwrap();
        feed.emit_event("transcript-update", &json!({ "text": "Second." }))
            .unwrap();
        drop(feed);
        assert!(!folder.exists());
    }
}
