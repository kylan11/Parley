// audio/transcription/worker.rs
//
// The transcription task: consumes finished turns, splits them where the
// speaker changes, transcribes, diarizes, and emits transcript updates.
//
// Processing is deliberately SERIAL — one turn at a time, in arrival
// order. Ordered emission is what keeps the live transcript chronological,
// and the cross-source echo dedup (echo_dedup.rs) depends on segments being
// checked one at a time against previously-accepted ones.

use super::echo_dedup::{EchoDecision, EchoDedup};
use super::engine::TranscriptionEngine;
use super::partial_worker::Previews;
use crate::audio::recording_state::{DeviceType, SpeechTurn};
use crate::events::{EventSinkExt, SharedEventSink};
use crate::glossary::correction::Corrector;
use log::{error, info, warn};
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

/// Mean-square energy below which system audio heard while the mic talks is a
/// copy of the mic, not a participant. Threshold picked empirically: observed
/// mic speech ~0.005, mic-bleed system ~0.0001; 0.0005 sits comfortably between.
const FAINT: f32 = 0.0005;

pub(crate) fn is_faint(samples: &[f32]) -> bool {
    samples.iter().map(|x| x * x).sum::<f32>() < FAINT * samples.len() as f32
}

/// Of the speech handed to the engine.
const SAMPLE_RATE: f64 = 16_000.0;

/// Granular error types for transcription operations.
#[derive(Debug, Clone)]
pub enum TranscriptionError {
    ModelNotLoaded,
    EngineFailed(String),
}

impl std::fmt::Display for TranscriptionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ModelNotLoaded => write!(f, "No transcription model is loaded"),
            Self::EngineFailed(msg) => write!(f, "Transcription engine failed: {}", msg),
        }
    }
}

impl std::error::Error for TranscriptionError {}

// Sequence counter for transcript updates
static SEQUENCE_COUNTER: AtomicU64 = AtomicU64::new(0);

// Speech detection flag - reset per recording session
static SPEECH_DETECTED_EMITTED: AtomicBool = AtomicBool::new(false);

/// Reset the speech detected flag for a new recording session
pub fn reset_speech_detected_flag() {
    SPEECH_DETECTED_EMITTED.store(false, Ordering::SeqCst);
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct TranscriptUpdate {
    pub text: String,
    pub timestamp: String, // Wall-clock time for reference (e.g., "14:30:05")
    /// Audio stream tag: "mic" or "system". Distinct from `speaker` (the
    /// human-readable label) — `source` is the raw stream identity.
    pub source: String,
    /// The turn this belongs to, as in the `transcript-partial` events of the
    /// same source. A turn with several speakers gives several updates.
    #[serde(default)]
    pub utterance_id: u64,
    pub sequence_id: u64,
    pub chunk_start_time: f64, // Legacy field, kept for compatibility
    pub is_partial: bool,
    pub confidence: Option<f32>,
    // Recording-relative timestamps for playback sync
    pub audio_start_time: f64, // Seconds from recording start (e.g., 125.3)
    pub audio_end_time: f64,   // Seconds from recording start (e.g., 128.6)
    pub duration: f64,         // Segment duration in seconds (e.g., 3.3)
    /// Speaker label shown in the UI: a stored profile name or clustered
    /// "Speaker N" when a diarizer is loaded, else the source placeholder
    /// ("Me" for mic, "Speaker" for system).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub speaker: Option<String>,
    /// Foreign key to a stored voice profile when the embedding matched one.
    /// `None` for in-session-only clusters or unmatched audio.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub voice_profile_id: Option<String>,
}

/// Resolve a default (source, speaker) pair from the audio stream's device type.
/// Used only when no diarizer is loaded — both mic and system streams pass
/// through the diarizer otherwise so multi-voice mic captures (open-mic +
/// speakers setups) get clustered correctly instead of all being labelled
/// as the local user.
pub fn default_speaker_for_source(source: DeviceType) -> (&'static str, &'static str) {
    match source {
        DeviceType::Microphone => ("mic", "Me"),
        DeviceType::System => ("system", "Speaker"),
    }
}

/// What one speaker said within a turn.
struct Part {
    speech: SpeechTurn,
    /// Known when splitting the turn already computed it for these samples.
    embedding: Option<Vec<f32>>,
    /// Known when a preview already transcribed exactly these samples.
    text: Option<String>,
}

/// Split a turn where the speaker changes, so people who follow each other
/// closely get separate lines and labels.
///
/// Both streams are split: the system stream carries the remote participants
/// trading turns, and the mic stream carries every voice in the room in a
/// speakers-not-headphones setup — the same reason both streams are
/// diarized at all. Short turns, and the no-diarizer case, pass through
/// unchanged. The embedding runs off the async runtime (CPU-bound ONNX),
/// matching how the main diarization step is scheduled.
async fn split_by_speaker(speech: SpeechTurn, text: Option<String>) -> Vec<Part> {
    let mut speakers = Vec::new();
    if let Some(diarizer) = crate::speaker_diarization::current_diarizer() {
        let (samples, pauses) = (speech.samples.clone(), speech.pauses.clone());
        speakers = tokio::task::spawn_blocking(move || diarizer.speaker_turns(&samples, &pauses))
            .await
            .unwrap_or_default();
    }
    let mut captions = Vec::new();
    if let Some(caption) = &speech.caption {
        let cuts: Vec<_> = speakers.iter().skip(1)
            .map(|s| speech.start + s.start as f64 / SAMPLE_RATE).collect();
        if let Some(parts) = caption.parts(&cuts) {
            captions = parts;
        } else {
            speakers.clear();
            captions = caption.parts(&[]).unwrap_or_default();
        }
    }
    if speakers.len() <= 1 {
        let text = captions.pop().or(text);
        let embedding = speakers.pop().and_then(|s| s.embedding);
        return vec![Part { speech, embedding, text }];
    }
    speakers
        .into_iter()
        .enumerate()
        .map(|(i, speaker)| Part {
            speech: SpeechTurn {
                samples: speech.samples[speaker.start..speaker.end].to_vec(),
                start: speech.start + speaker.start as f64 / SAMPLE_RATE,
                pauses: Vec::new(),
                caption: None,
                ..speech
            },
            embedding: speaker.embedding,
            text: captions.get(i).cloned(),
        })
        .collect()
}

/// The glossary's corrections for live text.
pub(super) async fn live_corrector(pool: Option<&sqlx::SqlitePool>) -> Option<Corrector> {
    Corrector::live(&crate::glossary::load(pool?).await)
}

/// Serial transcription task: drains the pipeline's channel until it closes,
/// processing every turn in order. The channel-closed return of `recv()`
/// doubles as the completion signal — by then every queued turn has been
/// pulled and processed, so nothing is ever lost.
pub fn start_transcription_task(
    sink: SharedEventSink,
    pool: Option<sqlx::SqlitePool>,
    mut receiver: tokio::sync::mpsc::UnboundedReceiver<SpeechTurn>,
    language: String,
    previews: Arc<Previews>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        info!("🚀 Starting transcription task (serial, ordered emission)");

        // Hold the live-transcription lease for the entire lifetime of this
        // task, so no batch job (import / retranscription / auto-refine) can
        // swap or unload the shared Whisper engine's model out from under
        // this live recording. Released automatically when this async block
        // exits (loop break below, or an early return on init failure), i.e.
        // once the receive loop has fully drained. See
        // `whisper_engine::lease` for the full rationale.
        let _live_engine_lease = crate::whisper_engine::LIVE_ENGINE_LEASE.acquire_live();

        let corrector = live_corrector(pool.as_ref()).await;

        let engine = match super::engine::get_or_init_transcription_engine(pool.as_ref()).await {
            Ok(engine) => engine,
            Err(e) => {
                error!("Failed to initialize transcription engine: {}", e);
                let _ = sink.emit_event("transcription-error", &serde_json::json!({
                    "error": e,
                    "userMessage": "Recording failed: Unable to initialize speech recognition. Please check your model settings.",
                    "actionable": true
                }));
                return;
            }
        };

        // Cross-source echo dedup state (mic bleed of system audio, or vice
        // versa, in speaker-not-headphones setups). See echo_dedup.rs for
        // the full rationale and policy. Lives per recording session.
        let mut echo_dedup = EchoDedup::new();

        let mut processed: u64 = 0;

        while let Some(turn) = receiver.recv().await {
            // The turn left the transcription queue — see transcription::queue
            // for the accounting this feeds (issue #26: queue-depth visibility).
            super::queue::dequeued();
            let preview = previews.finish(&turn);
            let (source, utterance_id, start) = (turn.source, turn.utterance_id, turn.start);
            let mut kept = false;
            for part in split_by_speaker(turn, preview).await {
                kept |= process_part(&engine, part, &sink, &mut echo_dedup, corrector.as_ref(), &language).await;
            }
            if !kept {
                super::partial_worker::emit(&sink, source, utterance_id, start, "");
            }
            processed += 1;
        }

        info!(
            "✅ Transcription task completed - all {} turns processed, ready for model unload",
            processed
        );
    })
}

/// Transcribe, filter, diarize, and emit what one speaker said. Returns
/// whether it was kept.
async fn process_part(
    engine: &TranscriptionEngine,
    part: Part,
    sink: &dyn crate::events::EventSink,
    echo_dedup: &mut EchoDedup,
    corrector: Option<&Corrector>,
    language: &str,
) -> bool {
    let Part { speech, embedding, text } = part;
    let chunk_source = speech.source;
    let chunk_duration = speech.samples.len() as f64 / SAMPLE_RATE;

    let transcript = match text {
        Some(text) => text,
        None => match transcribe(engine, &speech, sink, language).await {
            Ok(text) => text,
            Err(TranscriptionError::ModelNotLoaded) => {
                warn!("Model unloaded during transcription");
                return false;
            }
            Err(e) => {
                warn!("Transcription failed: {}", e);
                let _ = sink.emit_event("transcription-warning", &e.to_string());
                return false;
            }
        },
    };
    let transcript = match corrector {
        Some(c) => c.correct(&transcript),
        None => transcript,
    };
    if transcript.trim().is_empty() {
        return false;
    }

    // Whisper's classic hallucinations on marginal audio: stock phrases and
    // bracketed sound markers.
    if is_likely_hallucination(&transcript, 1.0) {
        info!("Dropping likely hallucination: '{}'", transcript);
        return false;
    }

    // Recording-relative timestamps, shared by the echo-dedup check and the
    // emitted TranscriptUpdate.
    let audio_start_time = speech.start;
    let audio_end_time = speech.start + chunk_duration;

    // Cross-source echo suppression. Drops are logged inside the check.
    if echo_dedup.check(chunk_source, &transcript, audio_start_time, audio_end_time)
        == EchoDecision::DropAsMicEcho
    {
        return false;
    }

    info!("✅ Transcribed: {}", transcript);

    // Emit speech-detected once per session for frontend UX.
    if !SPEECH_DETECTED_EMITTED.swap(true, Ordering::SeqCst) {
        match sink.emit_event(
            "speech-detected",
            &serde_json::json!({ "message": "Speech activity detected" }),
        ) {
            Ok(_) => info!("🎤 First speech detected - emitted speech-detected event"),
            Err(e) => error!("🎤 Failed to emit speech-detected event: {}", e),
        }
    }

    let sequence_id = SEQUENCE_COUNTER.fetch_add(1, Ordering::SeqCst);

    // Diarize both mic and system sources, with the embedding of the turn split
    // when there is one: in any setup where the user is on speakers (instead
    // of headphones), the mic captures everyone in the room, and an asymmetric
    // "mic = Me always" placeholder would mis-attribute them all to the local
    // user. The result is a stored profile name (embedding matched a saved
    // voice profile above threshold) or "Speaker N" from in-session clustering.
    // When no diarizer is loaded, fall back to the source placeholder ("Me"
    // for mic, "Speaker" for system).
    //
    // The local user reads as "Me" here too, without a branch: if they've
    // enrolled their voice in settings, their profile is named "Me" and
    // matches like any other stored speaker. See
    // `speaker_diarization::enrollment`.
    let (source_tag, default_speaker) = default_speaker_for_source(chunk_source);
    let diarization_result = match crate::speaker_diarization::current_diarizer() {
        Some(diarizer) => {
            // Speaker embedding is CPU-bound ONNX inference; run it off the
            // async runtime so it can't stall other tasks.
            let source = match chunk_source {
                DeviceType::Microphone => crate::speaker_diarization::SegmentSource::Microphone,
                DeviceType::System => crate::speaker_diarization::SegmentSource::System,
            };
            let duration_secs = chunk_duration as f32;
            tokio::task::spawn_blocking(move || {
                diarizer.process_from_source(
                    sequence_id,
                    &speech.samples,
                    embedding,
                    source,
                    duration_secs,
                )
            })
            .await
            .ok()
            .and_then(|res| match res {
                Ok(result) => Some(result),
                Err(e) => {
                    log::debug!("Diarization fallback for line {}: {}", sequence_id, e);
                    None
                }
            })
        }
        None => None,
    };
    let diarized = diarization_result.is_some();
    let (speaker_label, voice_profile_id) = match diarization_result {
        Some(r) => (r.label, r.voice_profile_id),
        None => (default_speaker.to_string(), None),
    };
    // Per-segment attribution trace. Debug-level so it's silent by default;
    // enable with RUST_LOG=app_lib::audio::transcription::worker=debug to
    // see whether live labels come from the diarizer (matched profile /
    // "Speaker N") or the source fallback ("Me" / "Speaker").
    log::debug!(
        "Attribution: source={:?} speaker='{}' profile={:?} diarized={}",
        chunk_source,
        speaker_label,
        voice_profile_id,
        diarized
    );

    let update = TranscriptUpdate {
        text: transcript,
        timestamp: format_current_timestamp(), // Wall-clock for reference
        source: source_tag.to_string(),
        utterance_id: speech.utterance_id,
        sequence_id,
        chunk_start_time: audio_start_time, // Legacy compatibility
        is_partial: false,
        confidence: None,
        audio_start_time,
        audio_end_time,
        duration: chunk_duration,
        speaker: Some(speaker_label),
        voice_profile_id,
    };

    // Record for future cross-source echo checks. Only accepted (emitted)
    // segments are recorded — a suppressed echo should never itself become
    // a match target.
    echo_dedup.record(chunk_source, &update.text, audio_start_time, audio_end_time);

    // Persistence first (in-process, synchronous), then the UI.
    crate::audio::transcript_bus::publish(&update);
    if let Err(e) = sink.emit_event("transcript-update", &update) {
        error!("Failed to emit transcript update: {}", e);
    }
    true
}

/// Stock phrases whisper reliably hallucinates on marginal/near-silent
/// audio (trained-in subtitle credits and filler), plus bracketed sound
/// markers like "[Music]" / "(applause)". Only applied below a confidence
/// bar so genuine short utterances with a confident decode survive.
pub fn is_likely_hallucination(text: &str, confidence: f32) -> bool {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return false; // empty is handled separately
    }

    // Bracket-only output is a sound-event marker, never meeting speech.
    let bracket_only = (trimmed.starts_with('[') && trimmed.ends_with(']'))
        || (trimmed.starts_with('(') && trimmed.ends_with(')'))
        || (trimmed.starts_with('♪') && trimmed.ends_with('♪'));
    if bracket_only {
        return true;
    }

    // Confident decodes are trusted even if the text matches a stock phrase.
    if confidence >= 0.5 {
        return false;
    }

    const STOCK_PHRASES: &[&str] = &[
        "you",
        "bye",
        "thank you",
        "thanks for watching",
        "thank you for watching",
        "thank you very much",
        "please subscribe",
        "subtitles by the amara.org community",
        "www.mooji.org",
    ];
    let normalized: String = trimmed
        .to_lowercase()
        .chars()
        .map(|c| {
            if c.is_alphanumeric() || c == '.' {
                c
            } else {
                ' '
            }
        })
        .collect::<String>()
        .split_whitespace()
        .map(|w| w.trim_matches('.'))
        .filter(|w| !w.is_empty())
        .collect::<Vec<_>>()
        .join(" ");
    STOCK_PHRASES.contains(&normalized.as_str())
}

async fn transcribe(
    engine: &TranscriptionEngine,
    speech: &SpeechTurn,
    sink: &dyn crate::events::EventSink,
    language: &str,
) -> std::result::Result<String, TranscriptionError> {
    if !engine.is_model_loaded().await {
        return Err(TranscriptionError::ModelNotLoaded);
    }
    let TranscriptionEngine::Whisper(whisper_engine) = engine;
    whisper_engine
        .transcribe(&speech.samples, Some(language.to_owned()), false)
        .await
        .map_err(|e| {
            error!("Turn {} could not be transcribed: {}", speech.utterance_id, e);
            let error = TranscriptionError::EngineFailed(e.to_string());
            let _ = sink.emit_event(
                "transcription-error",
                &serde_json::json!({
                    "error": error.to_string(),
                    "userMessage": format!("Transcription failed: {}", error),
                    "actionable": false
                }),
            );
            error
        })
}

/// Format the current wall-clock time in the user's local timezone
/// (`HH:MM:SS`). Shown next to each transcript line, so it must match the
/// clock the user is looking at, not UTC.
fn format_current_timestamp() -> String {
    chrono::Local::now().format("%H:%M:%S").to_string()
}

#[cfg(test)]
mod tests {
    use super::is_likely_hallucination;

    #[test]
    fn stock_phrases_dropped_at_low_confidence() {
        assert!(is_likely_hallucination("you", 0.2));
        assert!(is_likely_hallucination(" Thank you. ", 0.35));
        assert!(is_likely_hallucination("Thanks for watching!", 0.4));
    }

    #[test]
    fn confident_short_utterances_survive() {
        assert!(!is_likely_hallucination("you", 0.8));
        assert!(!is_likely_hallucination("Thank you.", 0.72));
    }

    #[test]
    fn real_speech_survives_at_any_confidence() {
        assert!(!is_likely_hallucination("I'm getting sick", 0.27));
        assert!(!is_likely_hallucination(
            "Sounds good, let's do that.",
            0.31
        ));
    }

    #[test]
    fn sound_markers_always_dropped() {
        assert!(is_likely_hallucination("[Music]", 0.9));
        assert!(is_likely_hallucination("(applause)", 0.95));
        assert!(is_likely_hallucination("♪ la la la ♪", 0.9));
    }

    #[test]
    fn empty_is_not_flagged() {
        assert!(!is_likely_hallucination("   ", 0.1));
    }
}
