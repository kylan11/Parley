// audio/transcription/partial_worker.rs
//
// Text for turns that are still open. Each time a turn grows it is transcribed
// again from its beginning, so earlier words can still change. The finished
// turn usually holds the same audio, and the final worker reuses that text.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use log::{info, warn};
use serde::Serialize;
use tokio::sync::mpsc;
use tokio::task::{JoinHandle, JoinSet};

use crate::audio::live_feed;
use crate::audio::recording_state::{DeviceType, SpeechTurn};
use crate::events::{EventSink, EventSinkExt, SharedEventSink};

/// Shorter speech has too little context. The final text covers it.
const MIN_SAMPLES: usize = 16_000;

/// The recording page is showing previews.
static PAGE_OPEN: AtomicBool = AtomicBool::new(false);
static MIC_TALKING: AtomicBool = AtomicBool::new(false);
static SYSTEM_TALKING: AtomicBool = AtomicBool::new(false);

/// Tell whether the recording page is on screen. Without a reader no previews
/// are requested.
pub fn set_page_open(open: bool) {
    PAGE_OPEN.store(open, Ordering::Relaxed);
}

fn talking(source: DeviceType) -> &'static AtomicBool {
    match source {
        DeviceType::Microphone => &MIC_TALKING,
        DeviceType::System => &SYSTEM_TALKING,
    }
}

pub(crate) fn set_talking(source: DeviceType, now: bool) {
    talking(source).store(now, Ordering::Relaxed);
}

/// A program following the call only reads previews of the other side.
fn wanted(source: DeviceType) -> bool {
    PAGE_OPEN.load(Ordering::Relaxed)
        || (source == DeviceType::System && live_feed::is_followed())
}

/// The previews shown so far, shared with the final worker.
#[derive(Default)]
pub struct Previews(Mutex<Shown>);

#[derive(Default)]
struct Shown {
    /// Transcribed samples and text of each open turn.
    texts: HashMap<(DeviceType, u64), (usize, String)>,
    finished: HashMap<DeviceType, u64>,
}

impl Previews {
    /// Close a turn: no more previews of it are shown. Returns its text if all
    /// of the turn was already transcribed.
    pub fn finish(&self, turn: &SpeechTurn) -> Option<String> {
        let mut shown = self.0.lock().unwrap();
        shown.finished.insert(turn.source, turn.utterance_id);
        shown
            .texts
            .remove(&(turn.source, turn.utterance_id))
            .filter(|(samples, _)| *samples == turn.samples.len())
            .map(|(_, text)| text)
    }

    /// Show a preview unless a newer text for its turn is already there.
    fn show(&self, turn: &SpeechTurn, text: String, emit: impl FnOnce()) {
        let mut shown = self.0.lock().unwrap();
        let key = (turn.source, turn.utterance_id);
        let late = shown.finished.get(&turn.source).is_some_and(|id| *id >= turn.utterance_id)
            || shown.texts.get(&key).is_some_and(|(samples, _)| *samples >= turn.samples.len());
        if !late {
            emit();
            shown.texts.insert(key, (turn.samples.len(), text));
        }
    }
}

#[derive(Debug, Serialize, Clone)]
struct PartialUpdate {
    /// "mic" | "system"
    source: &'static str,
    /// The turn so far. Empty when it turned out to hold no speech.
    text: String,
    utterance_id: u64,
    audio_start_time: f64,
    /// This side is talking again, so more text follows.
    speaking: bool,
}

pub(super) fn emit(sink: &dyn EventSink, source: DeviceType, utterance_id: u64, start: f64, text: &str) {
    let update = PartialUpdate {
        source: super::worker::default_speaker_for_source(source).0,
        text: text.to_owned(),
        utterance_id,
        audio_start_time: start,
        speaking: talking(source).load(Ordering::Relaxed),
    };
    let _ = sink.emit_event("transcript-partial", &update);
}

/// Handle to the currently-running partial-decode task, so the command
/// layer (which owns recording stop/start sequencing) can await or abort it
/// instead of leaving it detached. A detached task can otherwise emit a
/// late `transcript-partial` after `recording-stopped` has already fired,
/// re-populating an overlay the frontend believes is done with.
static PARTIAL_TASK: Mutex<Option<JoinHandle<()>>> = Mutex::new(None);

/// Take (and clear) the stored handle for the currently-running (or most
/// recently started) partial-decode task. Returns `None` if no task has
/// been started, or it was already taken.
pub fn take_partial_task_handle() -> Option<JoinHandle<()>> {
    PARTIAL_TASK
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .take()
}

/// Spawn the preview task. It ends when the pipeline drops its sender and
/// leaves what is still open to the final worker.
pub fn start_partial_decode_task(
    sink: SharedEventSink,
    pool: Option<sqlx::SqlitePool>,
    mut receiver: mpsc::UnboundedReceiver<SpeechTurn>,
    language: String,
    previews: Arc<Previews>,
) {
    let handle = tokio::spawn(async move {
        let corrector = super::worker::live_corrector(pool.as_ref()).await;
        let engine = match super::engine::get_or_init_whisper(pool.as_ref()).await {
            Ok(engine) => engine,
            Err(e) => return warn!("No previews: {e}"),
        };
        let mut requests = JoinSet::new();
        loop {
            tokio::select! {
                turn = receiver.recv() => {
                    let Some(turn) = turn else { break };
                    if turn.samples.len() < MIN_SAMPLES || !wanted(turn.source) {
                        continue;
                    }
                    let (engine, language) = (engine.clone(), language.clone());
                    requests.spawn(async move {
                        let text = engine.transcribe(&turn.samples, Some(language), true).await;
                        (turn, text)
                    });
                }
                Some(Ok((turn, text))) = requests.join_next() => {
                    let text = text.unwrap_or_default();
                    if text.is_empty() || super::worker::is_likely_hallucination(&text, 1.0) {
                        continue;
                    }
                    let shown = corrector.as_ref().map_or(text.clone(), |c| c.correct(&text));
                    previews.show(&turn, text, || {
                        emit(&sink, turn.source, turn.utterance_id, turn.start, &shown);
                    });
                }
            }
        }
        info!("🎬 Preview task finished");
    });

    // Stash the handle so the command layer can retrieve it later (e.g. at
    // recording stop) via `take_partial_task_handle` to await or abort it,
    // instead of the task staying fully detached. Any previous handle left
    // here is stale (that task has either finished or was already taken) —
    // dropping a finished JoinHandle is a no-op, and dropping a still-running
    // one just detaches it rather than aborting it.
    *PARTIAL_TASK.lock().unwrap_or_else(|e| e.into_inner()) = Some(handle);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn turn(utterance_id: u64, samples: usize) -> SpeechTurn {
        SpeechTurn {
            samples: vec![0.0; samples],
            start: 0.0,
            source: DeviceType::System,
            utterance_id,
            pauses: Vec::new(),
            caption: None,
        }
    }

    fn shown(previews: &Previews, turn: &SpeechTurn, text: &str) -> bool {
        let mut shown = false;
        previews.show(turn, text.to_owned(), || shown = true);
        shown
    }

    #[test]
    fn an_older_answer_never_replaces_a_newer_one() {
        let previews = Previews::default();
        assert!(shown(&previews, &turn(1, 200), "one two"));
        assert!(!shown(&previews, &turn(1, 100), "one"));
        assert!(shown(&previews, &turn(1, 300), "one two three"));
    }

    #[test]
    fn the_final_text_reuses_a_preview_of_the_same_audio() {
        let previews = Previews::default();
        shown(&previews, &turn(1, 300), "all of it");
        shown(&previews, &turn(2, 100), "next turn");
        assert_eq!(previews.finish(&turn(1, 300)).as_deref(), Some("all of it"));
        assert_eq!(previews.finish(&turn(2, 250)), None, "the turn went on");
    }

    #[test]
    fn a_finished_turn_shows_no_late_preview() {
        let previews = Previews::default();
        previews.finish(&turn(1, 300));
        assert!(!shown(&previews, &turn(1, 300), "late"));
        assert!(shown(&previews, &turn(2, 100), "next"));
    }
}
