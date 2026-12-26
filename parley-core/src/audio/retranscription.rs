// Retranscription module - allows re-processing stored audio with different settings

use super::audio_retention;
use super::common::{create_transcript_segments, write_transcripts_json};
use super::constants::AUDIO_EXTENSIONS;
use crate::audio::decoder::{decode_audio_file_with_progress, ProgressCallback};
use super::recording_state::DeviceType;
use super::speech_pieces::join_neighbours;
use super::transcription::worker::is_faint;
use crate::audio::vad::{get_speech_chunks_with_progress, SpeechSegment};
use crate::config::DEFAULT_WHISPER_MODEL;
use crate::database::repositories::setting::SettingsRepository;
use crate::database::repositories::transcript::TranscriptsRepository;
use crate::events::{EventSink, EventSinkExt, SharedEventSink};
use crate::whisper_engine::WhisperEngine;
use anyhow::{anyhow, Result};
use log::{debug, error, info, warn};
use serde::{Deserialize, Serialize};
use sqlx::SqlitePool;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

/// Global flag to track if retranscription is in progress
pub static RETRANSCRIPTION_IN_PROGRESS: AtomicBool = AtomicBool::new(false);

/// Global flag to signal cancellation
static RETRANSCRIPTION_CANCELLED: AtomicBool = AtomicBool::new(false);

/// RAII guard for RETRANSCRIPTION_IN_PROGRESS flag
/// Ensures flag is cleared even if retranscription panics or returns early
struct RetranscriptionGuard;

impl RetranscriptionGuard {
    /// Create guard and set flag atomically
    fn acquire() -> Result<Self, String> {
        if RETRANSCRIPTION_IN_PROGRESS
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            return Err("Retranscription already in progress".to_string());
        }
        Ok(RetranscriptionGuard)
    }
}

impl Drop for RetranscriptionGuard {
    fn drop(&mut self) {
        RETRANSCRIPTION_IN_PROGRESS.store(false, Ordering::SeqCst);
    }
}

/// VAD redemption time in milliseconds — the silence gap that terminates a
/// speech segment. 800ms is short enough to cut at natural meeting pauses
/// (most fall in 500ms-1500ms) but long enough not to fragment mid-sentence
/// breaths. Live pipeline uses 400ms; batch uses 800ms because we need
/// segments short enough for the diarizer to embed cleanly (one speaker per
/// segment) but long enough that Whisper has lexical context.
///
/// History: was 2000ms before 2026-05-05; that turned out to be longer than
/// any silence in real meeting audio, so the VAD collapsed full meetings
/// into one segment and the 25s post-VAD splitter was doing all the work.
const VAD_REDEMPTION_TIME_MS: u32 = 800;

/// Progress update emitted during retranscription
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RetranscriptionProgress {
    pub meeting_id: String,
    pub stage: String, // "decoding", "transcribing", "saving"
    pub progress_percentage: u32,
    pub message: String,
}

/// Result of retranscription
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RetranscriptionResult {
    pub meeting_id: String,
    pub segments_count: usize,
    pub duration_seconds: f64,
    pub language: Option<String>,
}

/// Error during retranscription
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RetranscriptionError {
    pub meeting_id: String,
    pub error: String,
}

/// Check if retranscription is currently in progress
pub fn is_retranscription_in_progress() -> bool {
    RETRANSCRIPTION_IN_PROGRESS.load(Ordering::SeqCst)
}

/// Cancel ongoing retranscription
pub fn cancel_retranscription() {
    RETRANSCRIPTION_CANCELLED.store(true, Ordering::SeqCst);
}

/// Start retranscription of a meeting's audio. Takes an already-resolved
/// event sink and DB pool (the GPUI meeting view passes `AppServices`' sink
/// and pool), so this module never depends on the UI shell.
pub async fn start_retranscription_with(
    sink: SharedEventSink,
    pool: Option<SqlitePool>,
    meeting_id: String,
    meeting_folder_path: String,
    language: Option<String>,
    model: Option<String>,
    provider: Option<String>,
) -> Result<RetranscriptionResult> {
    // Acquire guard - ensures flag is cleared even on panic/early return
    let _guard = RetranscriptionGuard::acquire().map_err(|e| anyhow!(e))?;

    // Reset cancellation flag
    RETRANSCRIPTION_CANCELLED.store(false, Ordering::SeqCst);

    let result = run_retranscription(
        &sink,
        pool,
        meeting_id.clone(),
        meeting_folder_path,
        language,
        model,
        provider,
    )
    .await;

    // Unload the engine after the batch job (success, failure, or cancellation)
    super::common::unload_engine_after_batch().await;

    // Guard will automatically clear flag on drop
    // No need for manual: RETRANSCRIPTION_IN_PROGRESS.store(false, Ordering::SeqCst);

    match &result {
        Ok(res) => {
            let _ = sink.emit_event(
                "retranscription-complete",
                &serde_json::json!({
                    "meeting_id": res.meeting_id,
                    "segments_count": res.segments_count,
                    "duration_seconds": res.duration_seconds,
                    "language": res.language
                }),
            );
        }
        Err(e) => {
            let _ = sink.emit_event(
                "retranscription-error",
                &RetranscriptionError {
                    meeting_id: meeting_id.clone(),
                    error: e.to_string(),
                },
            );
        }
    }

    result
}

/// Find audio file in meeting folder
/// Tries common names first, then scans for any file with an audio extension
pub(crate) fn find_audio_file(folder: &Path) -> Result<PathBuf> {
    let candidates = [
        "audio.mp4",
        "audio.m4a",
        "audio.wav",
        "audio.mp3",
        "audio.flac",
        "audio.ogg",
        "recording.mp4",
        "audio.mkv",
        "audio.webm",
        "audio.wma",
    ];

    for name in candidates {
        let path = folder.join(name);
        if path.is_file() {
            return Ok(path);
        }
    }

    // Fallback: scan folder for any file with an audio extension
    if let Ok(entries) = std::fs::read_dir(folder) {
        for entry in entries.flatten() {
            let path = entry.path();
            if !path.is_file() {
                continue;
            }
            if let Some(ext) = path.extension() {
                let ext = ext.to_string_lossy().to_lowercase();
                if AUDIO_EXTENSIONS.contains(&ext.as_str()) {
                    return Ok(path);
                }
            }
        }
    }

    Err(anyhow!("No audio file found in: {}", folder.display()))
}

/// Internal function to run retranscription
async fn run_retranscription(
    sink: &SharedEventSink,
    pool: Option<SqlitePool>,
    meeting_id: String,
    meeting_folder_path: String,
    language: Option<String>,
    model: Option<String>,
    provider: Option<String>,
) -> Result<RetranscriptionResult> {
    let folder_path = PathBuf::from(&meeting_folder_path);
    let audio_path = find_audio_file(&folder_path)?;

    let temporary_audio = audio_retention::is_temporary(&folder_path);
    let language = language.or_else(|| audio_retention::recorded_language(&folder_path));

    // `provider` is accepted for backward-compat but only Whisper is supported now.
    let _ = provider;
    info!(
        "Starting retranscription for meeting {} with language {:?}, model {:?}",
        meeting_id, language, model
    );

    // Emit progress: decoding
    emit_progress(sink, &meeting_id, "decoding", 5, "Decoding audio file...");

    // Check for cancellation
    if RETRANSCRIPTION_CANCELLED.load(Ordering::SeqCst) {
        return Err(anyhow!("Retranscription cancelled"));
    }

    // Decode the audio file (CPU-intensive, run in blocking task). The
    // progress callback here only exists to honor cancellation mid-decode
    // (same convention as the VAD callback below) — retranscription doesn't
    // surface per-percentage decode progress today.
    let path_for_decode = audio_path.clone();
    let decoded = tokio::task::spawn_blocking(move || {
        let cancel_check: ProgressCallback =
            Box::new(|_progress, _msg| !RETRANSCRIPTION_CANCELLED.load(Ordering::SeqCst));
        decode_audio_file_with_progress(&path_for_decode, Some(cancel_check))
    })
    .await
    .map_err(|e| anyhow!("Decode task panicked: {}", e))??;
    let duration_seconds = decoded.duration_seconds;

    info!(
        "Decoded audio: {:.2}s, {}Hz, {} channels",
        duration_seconds, decoded.sample_rate, decoded.channels
    );

    emit_progress(
        sink,
        &meeting_id,
        "decoding",
        15,
        "Converting audio format...",
    );

    // Check for cancellation
    if RETRANSCRIPTION_CANCELLED.load(Ordering::SeqCst) {
        return Err(anyhow!("Retranscription cancelled"));
    }

    // Convert to 16kHz (CPU-intensive, run in blocking task). Same
    // cancellation-only callback convention as the decode step above.
    // A Parley recording keeps the mic and system audio on separate
    // channels. Each is transcribed on its own, so people talking over each
    // other stay legible; any other file is mixed down.
    let split_channels = super::common::has_split_capture_channels(&folder_path);
    let tracks = tokio::task::spawn_blocking(move || {
        let cancel_check = || -> ProgressCallback {
            Box::new(|_progress, _msg| !RETRANSCRIPTION_CANCELLED.load(Ordering::SeqCst))
        };
        if split_channels {
            if let Some((mic, system)) =
                decoded.split_channels_to_whisper_format(Some(cancel_check()))?
            {
                return Ok(vec![
                    (DeviceType::System, system),
                    (DeviceType::Microphone, mic),
                ]);
            }
        }
        let mono = decoded.to_whisper_format_with_progress(Some(cancel_check()))?;
        anyhow::Ok(vec![(DeviceType::Microphone, mono)])
    })
    .await
    .map_err(|e| anyhow!("Resample task panicked: {}", e))??;
    let split_channels = tracks.len() > 1;
    info!(
        "Speaker channels: {}",
        if split_channels {
            "split mic/system"
        } else {
            "mixdown only"
        }
    );

    emit_progress(sink, &meeting_id, "vad", 20, "Detecting speech segments...");

    // Check for cancellation
    if RETRANSCRIPTION_CANCELLED.load(Ordering::SeqCst) {
        return Err(anyhow!("Retranscription cancelled"));
    }

    // Use VAD to find natural speech boundaries (same approach as live transcription)
    // IMPORTANT: Run VAD in a blocking task to avoid blocking the async runtime
    // For large files (35+ minutes), VAD processing can take several minutes
    let sink_for_vad = sink.clone();
    let meeting_id_for_vad = meeting_id.clone();

    let tracks = tokio::task::spawn_blocking(move || {
        tracks
            .into_iter()
            .map(|(source, track)| {
                let segments = get_speech_chunks_with_progress(
                    &track,
                    VAD_REDEMPTION_TIME_MS,
                    |vad_progress, segments_found| {
                        // Map VAD progress (0-100) to overall progress (20-25)
                        let overall_progress = 20 + (vad_progress as f32 * 0.05) as u32;
                        emit_progress(
                            &sink_for_vad,
                            &meeting_id_for_vad,
                            "vad",
                            overall_progress,
                            &format!(
                                "Detecting speech segments... {}% ({} found)",
                                vad_progress, segments_found
                            ),
                        );

                        // Return false to cancel if cancellation requested
                        !RETRANSCRIPTION_CANCELLED.load(Ordering::SeqCst)
                    },
                )?;
                Ok((track, tag_source(segments, source)))
            })
            .collect::<Result<Vec<_>>>()
            .map(drop_mic_copies)
    })
    .await
    .map_err(|e| anyhow!("VAD task panicked: {}", e))?
    .map_err(|e| anyhow!("VAD processing failed: {}", e))?;

    let total_segments: usize = tracks.iter().map(|(_, segments)| segments.len()).sum();
    info!(
        "VAD detected {} speech segments (redemption_time={}ms)",
        total_segments, VAD_REDEMPTION_TIME_MS
    );

    if total_segments == 0 {
        warn!("No speech detected in audio");
        return Err(anyhow!("No speech detected in audio file"));
    }

    emit_progress(
        sink,
        &meeting_id,
        "transcribing",
        25,
        "Loading transcription engine...",
    );

    // Initialize Whisper once (not per-segment)
    let whisper_engine = Some(get_or_init_whisper(pool.as_ref(), model.as_deref()).await?);

    // Build a fresh diarizer for this batch (None if speaker model isn't
    // downloaded).
    let diarizer = match crate::speaker_diarization::service::build_diarizer(pool.as_ref()).await {
        Ok(d) => d,
        Err(e) => {
            warn!(
                "Speaker diarizer build failed: {} (continuing without speaker labels)",
                e
            );
            None
        }
    };
    if let (Some(d), Some(pool)) = (diarizer.as_ref(), pool.as_ref()) {
        crate::speaker_diarization::service::apply_meeting_attendees(pool, d, &meeting_id).await;
    }
    if diarizer.is_some() {
        info!("Speaker diarization enabled for retranscription");
    } else {
        info!("Speaker diarization unavailable — transcripts will have no speaker labels");
    }

    // Embeds the segments either side of a pause, so keep it off the runtime.
    let diarizer_for_joining = diarizer.clone();
    let speech_segments = tokio::task::spawn_blocking(move || {
        join_tracks(&tracks, |a, b| {
            diarizer_for_joining
                .as_ref()
                .is_some_and(|d| d.different_voices(a, b))
        })
    })
    .await
    .map_err(|e| anyhow!("Segment joining panicked: {}", e))?;
    super::common::log_vad_diagnostics(&speech_segments);

    // Split-at-silence -> per-segment transcribe -> diarize is shared with
    // audio import (see `common::run_batch_transcription`); only the
    // progress-event shape/percentage range differs here.
    let engine = whisper_engine
        .clone()
        .expect("whisper_engine is always Some at this point");
    // Custom vocabulary (issue #83): prompt whisper with the glossary, and
    // the linked calendar event's attendees when enabled.
    let glossary = crate::glossary::prepare(pool.as_ref(), Some(&meeting_id)).await;
    // The linked calendar event's head count caps speaker refinement.
    let max_speakers = match pool.as_ref() {
        Some(pool) => {
            crate::speaker_diarization::service::expected_speaker_count(pool, &meeting_id).await
        }
        None => None,
    };

    let sink_for_progress = sink.clone();
    let meeting_id_for_progress = meeting_id.clone();
    let batch_result = super::common::run_batch_transcription(
        &speech_segments,
        language.clone(),
        engine,
        diarizer.clone(),
        // Retranscription re-processes an already-VAD'd session; it doesn't
        // run its own offline diarization pass (that's import-specific —
        // see `import.rs`), so there's no hint to feed the diarizer here.
        None,
        split_channels,
        max_speakers,
        &glossary,
        &RETRANSCRIPTION_CANCELLED,
        move |i, total, segment_duration_sec| {
            // Calculate progress (25% to 80% range for transcription)
            let progress = 25 + ((i as f32 / total as f32) * 55.0) as u32;
            emit_progress(
                &sink_for_progress,
                &meeting_id_for_progress,
                "transcribing",
                progress,
                &format!(
                    "Transcribing segment {} of {} ({:.1}s)...",
                    i + 1,
                    total,
                    segment_duration_sec
                ),
            );
        },
    )
    .await;

    let all_transcripts = match batch_result {
        Ok(transcripts) => transcripts,
        Err(e) => {
            return Err(if RETRANSCRIPTION_CANCELLED.load(Ordering::SeqCst) {
                anyhow!("Retranscription cancelled")
            } else {
                e
            });
        }
    };

    emit_progress(sink, &meeting_id, "saving", 80, "Saving transcripts...");

    // Create transcript segments with proper timestamps from VAD
    let segments = create_transcript_segments(&all_transcripts);

    // Never replace a meeting's transcript with nothing. If the batch pass
    // produced no text (VAD found no speech, or Whisper returned only
    // silence/hallucination-filtered output), the existing transcript — often
    // the live one, for auto-refine — is strictly better than an empty one.
    if segments.is_empty() {
        return Err(anyhow!(
            "Retranscription produced no transcript text; the existing transcript was kept"
        ));
    }

    // Save to database
    let pool = pool.ok_or_else(|| anyhow!("App state not available"))?;

    // This run deletes the audio, so a recording that lost part of the call
    // must not replace a fuller live transcript.
    if temporary_audio {
        let saved = TranscriptsRepository::word_count(&pool, &meeting_id).await?;
        let new: usize = segments.iter().map(|s| s.text.split_whitespace().count()).sum();
        if new * 2 < saved {
            return Err(anyhow!(
                "The new transcript has {new} words and the saved one {saved}; the saved one was kept"
            ));
        }
    }

    // Full delete+insert replace, in one transaction, to prevent data loss.
    TranscriptsRepository::replace_transcripts_for_meeting(&pool, &meeting_id, &segments)
        .await
        .map_err(|e| anyhow!("Failed to replace transcripts: {}", e))?;

    info!(
        "Updated {} transcripts for meeting {} in transaction",
        segments.len(),
        meeting_id
    );

    // Write updated transcripts.json and metadata.json to the meeting folder
    emit_progress(
        sink,
        &meeting_id,
        "saving",
        90,
        "Writing transcript files...",
    );

    if let Err(e) = write_transcripts_json(&folder_path, &segments) {
        warn!("Failed to write transcripts.json: {}", e);
    }

    // Find audio filename for metadata
    let audio_filename = audio_path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("audio.mp4")
        .to_string();

    // Sparse update: only touch the fields retranscription actually knows
    // changed. `common::write_metadata`'s merge behavior leaves everything
    // else (meeting_name, devices, sample_rate, ...) exactly as a prior
    // recording or import wrote it. If no metadata.json exists yet (meeting
    // folder somehow missing one), `fallback` reconstructs a full document.
    let now = chrono::Utc::now().to_rfc3339();
    let updates = super::common::MeetingMetadata {
        status: Some("completed".to_string()),
        transcript_file: Some("transcripts.json".to_string()),
        retranscribed_at: Some(now.clone()),
        origin: Some("retranscription".to_string()),
        ..Default::default()
    };
    let fallback_meeting_id = meeting_id.clone();
    let fallback_audio_filename = audio_filename.clone();
    let fallback_now = now.clone();
    if let Err(e) = super::common::write_metadata(&folder_path, &updates, move || {
        super::common::MeetingMetadata {
            version: Some("1.0".to_string()),
            meeting_id: Some(fallback_meeting_id),
            created_at: Some(fallback_now.clone()),
            completed_at: Some(fallback_now.clone()),
            retranscribed_at: Some(fallback_now),
            duration_seconds: Some(duration_seconds),
            audio_file: Some(fallback_audio_filename),
            transcript_file: Some("transcripts.json".to_string()),
            status: Some("completed".to_string()),
            origin: Some("retranscription".to_string()),
            ..Default::default()
        }
    }) {
        warn!("Failed to update metadata.json: {}", e);
    }

    audio_retention::discard_temporary_audio(&folder_path);

    emit_progress(
        sink,
        &meeting_id,
        "complete",
        100,
        "Retranscription complete",
    );

    // Install the batch diarizer as the process-wide current diarizer so
    // `promote_speaker_to_profile` can reach its embeddings when the user
    // names a "Speaker N" chip on the just-finished meeting. Without this,
    // the diarizer (and its history) would be dropped at function return,
    // forcing every promote to fall back to rename-only.
    //
    // Never while a live recording is running: that session owns the slot
    // (this matters for background auto-refine of the *previous* meeting
    // finishing after the *next* recording has started — swapping the slot
    // would cluster the rest of the live meeting in this batch's history).
    if crate::audio::recording_service::is_recording().await {
        warn!(
            "Recording in progress — not installing retranscription diarizer for meeting {} \
             (promote will degrade to relabel-only)",
            meeting_id
        );
    } else if let Some(d) = diarizer {
        crate::speaker_diarization::set_current_diarizer(Some(d));
        info!(
            "Installed retranscription diarizer as current_diarizer for meeting {}",
            meeting_id
        );
    }

    Ok(RetranscriptionResult {
        meeting_id,
        segments_count: segments.len(),
        duration_seconds,
        language,
    })
}

/// Tag `segments` with the channel they came from.
fn tag_source(segments: Vec<SpeechSegment>, source: DeviceType) -> Vec<SpeechSegment> {
    segments
        .into_iter()
        .map(|s| SpeechSegment { source, ..s })
        .collect()
}

type Track = (Vec<f32>, Vec<SpeechSegment>);

/// Leave out faint system audio heard while the mic talks (the live pipeline
/// drops the same). The system track comes first.
fn drop_mic_copies(mut tracks: Vec<Track>) -> Vec<Track> {
    if let [(_, system), (_, mic)] = &mut tracks[..] {
        system.retain(|s| {
            let (start, end) = (s.start_timestamp_ms, s.end_timestamp_ms);
            let talked: f64 = mic
                .iter()
                .map(|m| (m.end_timestamp_ms.min(end) - m.start_timestamp_ms.max(start)).max(0.0))
                .sum();
            !is_faint(&s.samples) || talked * 2.0 <= end - start
        });
    }
    tracks
}

/// Join each track's segments into pieces and merge the tracks in time order.
fn join_tracks(
    tracks: &[Track],
    different_voices: impl Fn(&[f32], &[f32]) -> bool,
) -> Vec<SpeechSegment> {
    let mut pieces = Vec::new();
    for (i, (track, segments)) in tracks.iter().enumerate() {
        let other_side = tracks
            .get(tracks.len() - 1 - i)
            .filter(|_| tracks.len() > 1)
            .map_or(&[][..], |(_, other)| other);
        pieces.extend(join_neighbours(
            segments.clone(),
            track,
            other_side,
            &different_voices,
        ));
    }
    // Stable, so on a tie the system copy precedes its echo on the mic.
    pieces.sort_by(|a, b| a.start_timestamp_ms.total_cmp(&b.start_timestamp_ms));
    pieces
}

/// Emit a `retranscription-progress` event through `sink`.
fn emit_progress(
    sink: &dyn EventSink,
    meeting_id: &str,
    stage: &str,
    progress: u32,
    message: &str,
) {
    let _ = sink.emit_event(
        "retranscription-progress",
        &RetranscriptionProgress {
            meeting_id: meeting_id.to_string(),
            stage: stage.to_string(),
            progress_percentage: progress,
            message: message.to_string(),
        },
    );
}

/// Get or initialize the Whisper engine, auto-loading the model if needed
/// If `requested_model` is provided, ensures that specific model is loaded
async fn get_or_init_whisper(
    pool: Option<&SqlitePool>,
    requested_model: Option<&str>,
) -> Result<Arc<WhisperEngine>> {
    use crate::whisper_engine::models::WHISPER_ENGINE;

    let engine = {
        let guard = WHISPER_ENGINE.lock().unwrap_or_else(|e| e.into_inner());
        guard.as_ref().cloned()
    };

    match engine {
        Some(e) => {
            // Determine which model to use
            let target_model = match requested_model {
                Some(model) => model.to_string(),
                None => get_configured_whisper_model(pool).await?,
            };

            // Check if the correct model is already loaded
            let current_model = e.get_current_model().await;
            let needs_load = match &current_model {
                Some(loaded) => loaded != &target_model,
                None => true,
            };

            if needs_load {
                // Retranscription (manual, and auto-refine which runs through
                // this same path) is background/user-initiated batch work,
                // not latency sensitive — so if a live recording currently
                // holds the engine lease, wait for it to finish rather than
                // swap the model out from under it (which would silently
                // drop live transcript chunks; see `whisper_engine::lease`).
                if crate::whisper_engine::LIVE_ENGINE_LEASE.is_live_leased() {
                    warn!(
                        "Live recording holds the Whisper engine lease; waiting before loading '{}' for retranscription",
                        target_model
                    );
                    if !crate::whisper_engine::LIVE_ENGINE_LEASE
                        .wait_until_free(std::time::Duration::from_secs(30 * 60))
                        .await
                    {
                        return Err(anyhow!(
                            "Timed out waiting for live recording to release the Whisper engine"
                        ));
                    }
                }

                info!(
                    "Loading Whisper model '{}' (current: {:?})",
                    target_model, current_model
                );

                // Discover available models first (populates the internal cache)
                info!("Discovering available Whisper models...");
                if let Err(discover_err) = e.discover_models().await {
                    warn!(
                        "Error during model discovery (continuing anyway): {}",
                        discover_err
                    );
                }

                match e.load_model(&target_model).await {
                    Ok(_) => {
                        info!("Whisper model '{}' loaded successfully", target_model);
                        Ok(e)
                    }
                    Err(load_err) => {
                        error!(
                            "Failed to load Whisper model '{}': {}",
                            target_model, load_err
                        );
                        Err(anyhow!(
                            "Failed to load Whisper model '{}': {}",
                            target_model,
                            load_err
                        ))
                    }
                }
            } else {
                info!("Whisper model '{}' already loaded", target_model);
                Ok(e)
            }
        }
        None => Err(anyhow!("Whisper engine not initialized")),
    }
}

/// Get the configured Whisper model name from the database
async fn get_configured_whisper_model(pool: Option<&SqlitePool>) -> Result<String> {
    debug!("Getting configured Whisper model from database...");

    let pool = pool.ok_or_else(|| {
        error!("App state not available");
        anyhow!("App state not available")
    })?;

    debug!("Querying transcript_settings table...");

    // Query the transcript settings from the database - get both provider and model
    let result = SettingsRepository::get_transcript_config(pool)
        .await
        .map_err(|e| {
            error!("Failed to query transcript config: {}", e);
            anyhow!("Failed to query transcript config: {}", e)
        })?;

    match result {
        Some(config) => {
            info!(
                "Found transcript config: provider={}, model={}",
                config.provider, config.model
            );

            // Check if provider is Whisper-based
            if config.provider == "localWhisper" || config.provider == "whisper" {
                Ok(config.model)
            } else {
                error!(
                    "Retranscription requires Whisper provider, but configured provider is: {}",
                    config.provider
                );
                Err(anyhow!("Retranscription requires Whisper. Current provider '{}' does not support retranscription with language selection.", config.provider))
            }
        }
        None => {
            // Default to configured Whisper model if no config exists
            warn!(
                "No transcript config found, using default model '{}'",
                DEFAULT_WHISPER_MODEL
            );
            Ok(DEFAULT_WHISPER_MODEL.to_string())
        }
    }
}

// ============================================================================
// POST-MEETING AUTO-REFINE
//
// The live pass has to cut speech at every short pause to keep up. Once the
// call is over, the recording goes through this same pipeline in longer
// pieces and the result replaces the live transcript. Triggered by
// `recording_service::post_meeting_refine`.
// ============================================================================

/// One refine at a time: a short call can end while the last is still running.
static AUTO_REFINE_TURN: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Kick off a best-effort background auto-refine of a just-finished meeting.
/// Never blocks the caller: spawns its own tokio task and returns
/// immediately. Every skip/failure reason is logged; nothing is surfaced to
/// the user as an error since the live transcript is already saved and
/// stays authoritative unless/until this succeeds.
pub fn spawn_auto_refine(
    sink: SharedEventSink,
    pool: Option<SqlitePool>,
    meeting_id: String,
    meeting_folder_path: String,
) {
    tokio::spawn(async move {
        if let Err(e) = run_auto_refine(
            sink.clone(),
            pool.clone(),
            meeting_id.clone(),
            meeting_folder_path,
        )
        .await
        {
            info!(
                "Auto-refine not performed for meeting {}: {}",
                meeting_id, e
            );
        }
        // Summarise last, whether refine ran, was skipped or failed, so the
        // summary sees the refined transcript when there is one.
        crate::summary::auto_summary::maybe_auto_summarize(
            sink.clone(),
            pool.clone(),
            meeting_id.clone(),
        )
        .await;
        // Then chapters (issue #87), behind the same auto-summary switch.
        crate::chapters::maybe_auto_chapter(sink, pool, meeting_id).await;
    });
}

/// Run a just-finished meeting through the pipeline manual retranscription
/// uses. `Err` covers both "nothing to do" (turned off, no audio) and real
/// failures — callers only care that it's not `Ok`.
async fn run_auto_refine(
    sink: SharedEventSink,
    pool: Option<SqlitePool>,
    meeting_id: String,
    meeting_folder_path: String,
) -> Result<()> {
    // Preference check.
    let prefs = super::recording_preferences::load_recording_preferences(pool.clone()).await?;
    if super::live_voice::configured() {
        return Err(anyhow!("keeping the live voice transcript"));
    }
    if !prefs.auto_refine {
        return Err(anyhow!("auto-refine disabled in recording preferences"));
    }
    find_audio_file(Path::new(&meeting_folder_path))?;

    let _turn = AUTO_REFINE_TURN.lock().await;
    while is_retranscription_in_progress() {
        tokio::time::sleep(std::time::Duration::from_secs(5)).await;
    }

    info!("✨ Auto-refine starting for meeting {}", meeting_id);
    let _ = sink.emit_event(
        "meeting-refining",
        &serde_json::json!({ "meeting_id": meeting_id }),
    );

    let result = start_retranscription_with(
        sink.clone(),
        pool,
        meeting_id.clone(),
        meeting_folder_path.clone(),
        None, // the language the call was recorded in
        Some(crate::whisper_engine::speech_model().to_string()),
        None,
    )
    .await;

    match &result {
        Ok(res) => {
            let now = chrono::Utc::now().to_rfc3339();
            let updates = super::common::MeetingMetadata {
                auto_refined_at: Some(now),
                ..Default::default()
            };
            if let Err(e) = super::common::write_metadata(
                &PathBuf::from(&meeting_folder_path),
                &updates,
                super::common::MeetingMetadata::default,
            ) {
                warn!(
                    "Failed to record auto_refined_at in metadata.json for meeting {}: {}",
                    meeting_id, e
                );
            }
            info!(
                "✨ Auto-refine complete for meeting {} ({} segments)",
                meeting_id, res.segments_count
            );
            let _ = sink.emit_event(
                "meeting-refined",
                &serde_json::json!({
                    "meeting_id": meeting_id,
                    "segments_count": res.segments_count,
                }),
            );
        }
        Err(e) => {
            // Live transcript is untouched — run_retranscription only
            // mutates the DB/transcripts.json after a fully successful
            // batch, so a failure here leaves the meeting exactly as good
            // as it was, never worse.
            warn!(
                "Auto-refine failed for meeting {} (live transcript preserved): {}",
                meeting_id, e
            );
            let _ = sink.emit_event(
                "meeting-refine-failed",
                &serde_json::json!({ "meeting_id": meeting_id, "error": e.to_string() }),
            );
        }
    }

    result.map(|_| ())
}

/// Response when retranscription is started
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RetranscriptionStarted {
    pub meeting_id: String,
    pub message: String,
}

#[cfg(test)]
mod tests {
    use super::super::common::BatchTranscript;
    use super::*;

    fn bt(text: &str, start_ms: f64, end_ms: f64) -> BatchTranscript {
        BatchTranscript {
            text: text.to_string(),
            start_ms,
            end_ms,
            speaker: None,
            voice_profile_id: None,
            sequence_id: 0,
            source: Default::default(),
        }
    }

    #[test]
    fn test_create_transcript_segments_empty() {
        let transcripts: Vec<BatchTranscript> = vec![];
        let segments = create_transcript_segments(&transcripts);
        assert!(segments.is_empty());
    }

    #[test]
    fn test_create_transcript_segments_single() {
        let transcripts = vec![bt("Hello world", 0.0, 1500.0)]; // 0-1.5 seconds
        let segments = create_transcript_segments(&transcripts);

        assert_eq!(segments.len(), 1);
        assert_eq!(segments[0].text, "Hello world");
        assert_eq!(segments[0].audio_start_time, Some(0.0));
        assert_eq!(segments[0].audio_end_time, Some(1.5));
        assert_eq!(segments[0].duration, Some(1.5));
    }

    #[test]
    fn test_create_transcript_segments_multiple() {
        let transcripts = vec![
            bt("First segment", 0.0, 2000.0),
            bt("Second segment", 3000.0, 5000.0),
            bt("Third segment", 6500.0, 8000.0),
        ];
        let segments = create_transcript_segments(&transcripts);

        assert_eq!(segments.len(), 3);

        assert_eq!(segments[0].text, "First segment");
        assert_eq!(segments[0].audio_start_time, Some(0.0));
        assert_eq!(segments[0].audio_end_time, Some(2.0));
        assert_eq!(segments[0].duration, Some(2.0));

        assert_eq!(segments[1].text, "Second segment");
        assert_eq!(segments[1].audio_start_time, Some(3.0));
        assert_eq!(segments[1].audio_end_time, Some(5.0));
        assert_eq!(segments[1].duration, Some(2.0));

        assert_eq!(segments[2].text, "Third segment");
        assert_eq!(segments[2].audio_start_time, Some(6.5));
        assert_eq!(segments[2].audio_end_time, Some(8.0));
        assert_eq!(segments[2].duration, Some(1.5));
    }

    #[test]
    fn test_create_transcript_segments_trims_whitespace() {
        let transcripts = vec![bt("  Hello with spaces  ", 0.0, 1000.0)];
        let segments = create_transcript_segments(&transcripts);

        assert_eq!(segments.len(), 1);
        assert_eq!(segments[0].text, "Hello with spaces");
    }

    #[test]
    fn test_create_transcript_segments_generates_unique_ids() {
        let transcripts = vec![
            bt("Segment one", 0.0, 1000.0),
            bt("Segment two", 1000.0, 2000.0),
        ];
        let segments = create_transcript_segments(&transcripts);

        assert_eq!(segments.len(), 2);
        assert_ne!(segments[0].id, segments[1].id);
        assert!(segments[0].id.starts_with("transcript-"));
        assert!(segments[1].id.starts_with("transcript-"));
    }

    #[test]
    fn test_create_transcript_segments_carries_speaker_attribution() {
        let transcripts = vec![
            BatchTranscript {
                text: "Hello".into(),
                start_ms: 0.0,
                end_ms: 1000.0,
                speaker: Some("Speaker 1".into()),
                voice_profile_id: None,
                sequence_id: 0,
                source: Default::default(),
            },
            BatchTranscript {
                text: "Hi".into(),
                start_ms: 1000.0,
                end_ms: 2000.0,
                speaker: Some("Alice".into()),
                voice_profile_id: Some("profile-abc".into()),
                sequence_id: 1,
                source: crate::speaker_diarization::SegmentSource::Microphone,
            },
        ];
        let segments = create_transcript_segments(&transcripts);
        assert_eq!(segments[0].speaker.as_deref(), Some("Speaker 1"));
        assert!(segments[0].voice_profile_id.is_none());
        assert_eq!(segments[1].speaker.as_deref(), Some("Alice"));
        assert_eq!(segments[1].voice_profile_id.as_deref(), Some("profile-abc"));
        // The channel a segment came from is stored when known (#102).
        assert!(segments[0].source.is_none());
        assert_eq!(segments[1].source.as_deref(), Some("mic"));
    }

    #[test]
    fn test_cancellation_flag() {
        // Reset flag to known state
        RETRANSCRIPTION_CANCELLED.store(false, Ordering::SeqCst);
        RETRANSCRIPTION_IN_PROGRESS.store(false, Ordering::SeqCst);

        assert!(!is_retranscription_in_progress());

        // Test cancellation
        cancel_retranscription();
        assert!(RETRANSCRIPTION_CANCELLED.load(Ordering::SeqCst));

        // Reset for other tests
        RETRANSCRIPTION_CANCELLED.store(false, Ordering::SeqCst);
    }

    #[test]
    fn test_join_tracks_keeps_conversation_order() {
        let speech = |source, ranges: &[(f64, f64)]| {
            let segments = ranges.iter().map(|&(start, end)| SpeechSegment {
                samples: vec![0.1; ((end - start) * 16_000.0) as usize],
                start_timestamp_ms: start * 1000.0,
                end_timestamp_ms: end * 1000.0,
                confidence: 0.9,
                source: DeviceType::Microphone,
            });
            (vec![0.1; 20 * 16_000], tag_source(segments.collect(), source))
        };
        let tracks = [
            speech(DeviceType::System, &[(0.0, 3.0), (6.0, 7.0), (8.0, 9.0)]),
            speech(DeviceType::Microphone, &[(3.5, 5.5), (6.0, 7.0)]),
        ];
        let order: Vec<_> = join_tracks(&tracks, |_, _| false)
            .iter()
            .map(|p| (p.source, p.start_timestamp_ms, p.end_timestamp_ms))
            .collect();
        assert_eq!(
            order,
            [
                (DeviceType::System, 0.0, 3000.0),
                (DeviceType::Microphone, 3500.0, 7000.0),
                (DeviceType::System, 6000.0, 9000.0),
            ]
        );

        let mut system = speech(DeviceType::System, &[(0.0, 2.0), (3.0, 5.0), (6.0, 8.0)]);
        system.1[0].samples.fill(0.001);
        system.1[1].samples.fill(0.001);
        let mic = speech(DeviceType::Microphone, &[(3.5, 8.0)]);
        let kept = drop_mic_copies(vec![system, mic]).remove(0).1;
        let starts: Vec<_> = kept.iter().map(|s| s.start_timestamp_ms).collect();
        assert_eq!(starts, [0.0, 6000.0], "only the faint one the mic talks over goes");
    }

    #[test]
    fn test_vad_redemption_time_constant() {
        // Batch processing uses 800ms — long enough to bridge mid-sentence
        // breaths but short enough to cut at natural meeting pauses.
        assert_eq!(VAD_REDEMPTION_TIME_MS, 800);
    }

    #[test]
    fn test_find_audio_file_common_candidates() {
        let dir = tempfile::tempdir().unwrap();

        // No audio file → error
        assert!(find_audio_file(dir.path()).is_err());

        // Create audio.mp4 — should be found first
        std::fs::write(dir.path().join("audio.mp4"), b"fake").unwrap();
        let found = find_audio_file(dir.path()).unwrap();
        assert_eq!(found.file_name().unwrap(), "audio.mp4");
    }

    #[test]
    fn test_find_audio_file_supports_every_import_extension() {
        for extension in AUDIO_EXTENSIONS {
            let folder = tempfile::tempdir().unwrap();
            let media = folder.path().join(format!("audio.{extension}"));
            std::fs::write(&media, b"media").unwrap();
            assert_eq!(find_audio_file(folder.path()).unwrap(), media);
        }
    }

    #[test]
    fn test_find_audio_file_skips_directories_with_media_names() {
        let folder = tempfile::tempdir().unwrap();
        std::fs::create_dir(folder.path().join("audio.mp4")).unwrap();
        assert!(find_audio_file(folder.path()).is_err());
        let video = folder.path().join("audio.mkv");
        std::fs::write(&video, b"media").unwrap();
        assert_eq!(find_audio_file(folder.path()).unwrap(), video);

        std::fs::remove_file(video).unwrap();
        std::fs::create_dir(folder.path().join("not_a_file.wav")).unwrap();
        let fallback = folder.path().join("imported.FLAC");
        std::fs::write(&fallback, b"media").unwrap();
        assert_eq!(find_audio_file(folder.path()).unwrap(), fallback);
    }

    #[test]
    fn test_find_audio_file_non_mp4_extensions() {
        let dir = tempfile::tempdir().unwrap();

        // Create audio.wav (imported as .wav, not .mp4)
        std::fs::write(dir.path().join("audio.wav"), b"fake").unwrap();
        let found = find_audio_file(dir.path()).unwrap();
        assert_eq!(found.file_name().unwrap(), "audio.wav");
    }

    #[test]
    fn test_find_audio_file_fallback_scan() {
        let dir = tempfile::tempdir().unwrap();

        // Create a file with an audio extension but non-standard name
        std::fs::write(dir.path().join("my_recording.flac"), b"fake").unwrap();
        // Also add a non-audio file that should be ignored
        std::fs::write(dir.path().join("notes.txt"), b"text").unwrap();

        let found = find_audio_file(dir.path()).unwrap();
        assert_eq!(found.file_name().unwrap(), "my_recording.flac");
    }

    #[test]
    fn test_find_audio_file_priority_order() {
        let dir = tempfile::tempdir().unwrap();

        // Create both audio.m4a and audio.mp4 — mp4 should win (listed first in candidates)
        std::fs::write(dir.path().join("audio.m4a"), b"fake").unwrap();
        std::fs::write(dir.path().join("audio.mp4"), b"fake").unwrap();
        let found = find_audio_file(dir.path()).unwrap();
        assert_eq!(found.file_name().unwrap(), "audio.mp4");
    }

    #[test]
    fn test_find_audio_file_empty_folder() {
        let dir = tempfile::tempdir().unwrap();
        let result = find_audio_file(dir.path());
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("No audio file found"));
    }

    #[test]
    fn test_find_audio_file_nonexistent_folder() {
        let result = find_audio_file(Path::new("/nonexistent/path/12345"));
        assert!(result.is_err());
    }

    #[test]
    fn test_audio_extensions_constant() {
        // Verify all expected formats are covered
        assert!(AUDIO_EXTENSIONS.contains(&"mp4"));
        assert!(AUDIO_EXTENSIONS.contains(&"m4a"));
        assert!(AUDIO_EXTENSIONS.contains(&"wav"));
        assert!(AUDIO_EXTENSIONS.contains(&"mp3"));
        assert!(AUDIO_EXTENSIONS.contains(&"flac"));
        assert!(AUDIO_EXTENSIONS.contains(&"ogg"));
        assert!(AUDIO_EXTENSIONS.contains(&"aac"));
        // FFmpeg-backed formats
        assert!(AUDIO_EXTENSIONS.contains(&"mkv"));
        assert!(AUDIO_EXTENSIONS.contains(&"webm"));
        assert!(AUDIO_EXTENSIONS.contains(&"wma"));
        // Non-audio formats
        assert!(!AUDIO_EXTENSIONS.contains(&"txt"));
        assert!(!AUDIO_EXTENSIONS.contains(&"pdf"));
    }
}
