//! Lifetime of call audio kept only for the post-meeting transcription pass.
//!
//! With "Keep call audio" off, a recording's metadata.json is marked
//! `temporary_audio`. Its audio is deleted once the final transcript is
//! saved. If that pass fails, the audio stays available for a manual retry
//! until [`MAX_AGE`]. Imports and audio the user chose to keep are never
//! marked, so nothing here touches them.

use super::common::MeetingMetadata;
use chrono::{DateTime, Utc};
use log::{info, warn};
use std::path::Path;
use std::time::Duration;

pub const MAX_AGE: chrono::Duration = chrono::Duration::days(7);
const SWEEP_INTERVAL: Duration = Duration::from_secs(60 * 60);

/// What a recording leaves behind: the finished file, or the raw checkpoints
/// of a call that was interrupted.
const AUDIO_FILE: &str = "audio.mp4";
const CHECKPOINTS_DIR: &str = ".checkpoints";

fn read_metadata(folder: &Path) -> Option<MeetingMetadata> {
    let text = std::fs::read_to_string(folder.join("metadata.json")).ok()?;
    serde_json::from_str(&text).ok()
}

pub fn is_temporary(folder: &Path) -> bool {
    read_metadata(folder).is_some_and(|m| m.temporary_audio == Some(true))
}

/// The language the call was recorded in, when known.
pub fn recorded_language(folder: &Path) -> Option<String> {
    read_metadata(folder)?.language
}

/// Delete `folder`'s audio if it was only kept for the final transcript.
pub fn discard_temporary_audio(folder: &Path) {
    if is_temporary(folder) {
        remove_audio(folder);
    }
}

fn remove_audio(folder: &Path) {
    let (file, checkpoints) = (folder.join(AUDIO_FILE), folder.join(CHECKPOINTS_DIR));
    let mut results = Vec::new();
    if file.exists() {
        results.push(std::fs::remove_file(&file));
    }
    if checkpoints.exists() {
        results.push(std::fs::remove_dir_all(&checkpoints));
    }
    for result in results {
        match result {
            Ok(()) => info!("Deleted temporary call audio in {}", folder.display()),
            Err(e) => warn!("Could not delete call audio in {}: {e}", folder.display()),
        }
    }
}

/// Delete temporary audio older than [`MAX_AGE`] under `recordings`.
fn sweep(recordings: &Path, now: DateTime<Utc>) {
    let Ok(entries) = std::fs::read_dir(recordings) else {
        return;
    };
    for folder in entries.flatten().map(|e| e.path()) {
        let Some(metadata) = read_metadata(&folder) else {
            continue;
        };
        if metadata.temporary_audio != Some(true) {
            continue;
        }
        let created = metadata
            .created_at
            .and_then(|t| DateTime::parse_from_rfc3339(&t).ok())
            .map(|t| t.with_timezone(&Utc))
            .or_else(|| Some(folder.metadata().ok()?.modified().ok()?.into()));
        if created.is_some_and(|t| now - t >= MAX_AGE) {
            remove_audio(&folder);
        }
    }
}

/// Enforce [`MAX_AGE`] at startup and hourly, since Parley stays in the tray
/// for days at a time.
pub async fn run_sweeper() {
    let recordings = super::recording_preferences::get_default_recordings_folder();
    let mut interval = tokio::time::interval(SWEEP_INTERVAL);
    loop {
        interval.tick().await;
        let recordings = recordings.clone();
        let _ = tokio::task::spawn_blocking(move || sweep(&recordings, Utc::now())).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn recording(root: &Path, name: &str, temporary: Option<bool>, age_days: i64) -> std::path::PathBuf {
        let folder = root.join(name);
        std::fs::create_dir_all(folder.join(CHECKPOINTS_DIR)).unwrap();
        std::fs::write(folder.join(AUDIO_FILE), b"audio").unwrap();
        std::fs::write(folder.join("transcripts.json"), b"{}").unwrap();
        let metadata = MeetingMetadata {
            created_at: Some((Utc::now() - chrono::Duration::days(age_days)).to_rfc3339()),
            temporary_audio: temporary,
            language: Some("it".into()),
            ..Default::default()
        };
        std::fs::write(folder.join("metadata.json"), serde_json::to_string(&metadata).unwrap()).unwrap();
        folder
    }

    fn has_audio(folder: &Path) -> bool {
        folder.join(AUDIO_FILE).exists() || folder.join(CHECKPOINTS_DIR).exists()
    }

    #[test]
    fn sweep_deletes_only_expired_temporary_audio() {
        let root = tempfile::tempdir().unwrap();
        let expired = recording(root.path(), "expired", Some(true), 7);
        let recent = recording(root.path(), "recent", Some(true), 6);
        let kept = recording(root.path(), "kept", None, 90);
        let foreign = root.path().join("foreign");
        std::fs::create_dir_all(&foreign).unwrap();
        std::fs::write(foreign.join(AUDIO_FILE), b"mine").unwrap();

        sweep(root.path(), Utc::now());

        assert!(!has_audio(&expired));
        assert!(expired.join("transcripts.json").exists(), "transcripts stay");
        assert!(has_audio(&recent) && has_audio(&kept) && has_audio(&foreign));
        sweep(&root.path().join("missing"), Utc::now());
    }

    #[test]
    fn discard_respects_the_marker() {
        let root = tempfile::tempdir().unwrap();
        let temporary = recording(root.path(), "temporary", Some(true), 0);
        let kept = recording(root.path(), "kept", None, 0);
        discard_temporary_audio(&temporary);
        discard_temporary_audio(&kept);
        assert!(!has_audio(&temporary) && has_audio(&kept));
        assert_eq!(recorded_language(&temporary).as_deref(), Some("it"));
    }
}
