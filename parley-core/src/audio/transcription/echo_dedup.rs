// audio/transcription/echo_dedup.rs
//
// Cross-source echo suppression.
//
// The pipeline runs VAD + transcription independently on the mic stream and
// the system-audio stream (see worker.rs — chunks carry `chunk.device_type`).
// When the local user is on speakers rather than headphones, a remote call
// participant's voice comes out the speakers (captured as `System`) *and*
// bleeds acoustically into the room, back into the mic (captured as
// `Microphone`). Both streams run VAD + Whisper independently, so the same
// sentence gets transcribed twice — once tagged `mic`, once tagged `system`
// — and without this module both copies would be emitted and saved.
//
// Segments are processed one at a time, and a mic turn waits for the system
// turn it overlaps (see `turns`). So a small rolling buffer of
// recently-accepted segments is enough to check each mic segment against.

use crate::audio::recording_state::DeviceType;
use log::info;
use std::collections::VecDeque;

/// Similarity threshold above which two normalized transcripts are treated
/// as "the same utterance" for echo-detection purposes. Picked to tolerate
/// the small transcription differences between the two copies (mic-side
/// room noise vs. clean system audio commonly cost a word or punctuation
/// here and there) while staying well clear of merely-similar sentences.
const SIMILARITY_THRESHOLD: f64 = 0.85;

/// How far apart (in seconds) two segments' audio intervals may be while
/// still counting as "overlapping" for echo purposes. The mic copy of a
/// system-audio utterance is not perfectly time-aligned with the original —
/// room acoustics and independent VAD segmentation on each stream can shift
/// the mic copy's boundaries by up to roughly this much relative to the
/// system copy.
const OVERLAP_TOLERANCE_SECS: f64 = 1.5;

/// Minimum word count a mic segment's normalized text must have to be eligible
/// for echo dedup at all. Short backchannel acknowledgements ("yeah",
/// "okay", "right") normalize identically across speakers and commonly land
/// within [`OVERLAP_TOLERANCE_SECS`] of each other purely because both
/// parties are reacting to the same moment in conversation — not because
/// one is an acoustic echo of the other.
const MIN_MATCH_WORD_COUNT: usize = 3;

/// Minimum audio duration (seconds) a segment must span to be eligible for
/// echo dedup. Companion floor to [`MIN_MATCH_WORD_COUNT`] — a very short
/// utterance is a backchannel even if it happens to tokenize to 3+ words.
const MIN_MATCH_DURATION_SECS: f64 = 1.0;

/// For texts that clear the length floor above but are still short (3-5
/// words), require a tighter similarity than [`SIMILARITY_THRESHOLD`]: at
/// this length a couple of shared common words is enough to hit 0.85 by
/// coincidence, so genuine echoes (near-identical) are distinguished from
/// merely-similar-length short phrases by demanding near-exact agreement.
const SHORT_TEXT_WORD_COUNT_MAX: usize = 5;
const SHORT_TEXT_SIMILARITY_THRESHOLD: f64 = 0.95;

/// Hard cap on the number of recently-accepted segments retained for
/// cross-source comparison. This is a safety bound; the time-based prune in
/// [`EchoDedup::prune`] is the primary bound and normally keeps the buffer
/// well under this during real conversation pacing.
const MAX_BUFFER_LEN: usize = 12;

/// Segments whose end time is more than this many seconds behind the
/// newest incoming segment's start time are pruned from the buffer — an
/// echo pair is only ever a few seconds apart (see [`OVERLAP_TOLERANCE_SECS`]),
/// so nothing older than this is ever going to match again.
const MAX_BUFFER_AGE_SECS: f64 = 30.0;

/// A previously-accepted (emitted) segment, kept around only long enough to
/// check newer segments against it.
#[derive(Debug, Clone)]
struct AcceptedSegment {
    source: DeviceType,
    text_normalized: String,
    audio_start_time: f64,
    audio_end_time: f64,
}

/// Outcome of running a candidate segment through [`EchoDedup::check`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EchoDecision {
    /// Emit normally.
    Accept,
    /// Suppress: this is a mic-bleed echo of a system-audio segment that's
    /// already buffered.
    DropAsMicEcho,
}

/// Rolling cross-source dedup state. One instance lives for the lifetime of
/// a single transcription worker loop, i.e. per recording session (see
/// worker.rs, alongside the per-session `context_tail`).
pub struct EchoDedup {
    buffer: VecDeque<AcceptedSegment>,
}

impl Default for EchoDedup {
    fn default() -> Self {
        Self::new()
    }
}

impl EchoDedup {
    pub fn new() -> Self {
        Self {
            buffer: VecDeque::with_capacity(MAX_BUFFER_LEN),
        }
    }

    /// Decide whether a candidate segment (`source`, `text`, spanning
    /// `audio_start_time..audio_end_time`) is an echo of what the other side
    /// was heard saying at that moment.
    ///
    /// System audio is the cleaner capture of a remote participant's voice
    /// (no room acoustics or mic self-noise), so only the mic copy is ever
    /// dropped. The mic often catches just a stretch of a sentence, and the two
    /// streams pause at different moments, so its text is looked for inside
    /// everything the system stream said around that time.
    pub fn check(
        &mut self,
        source: DeviceType,
        text: &str,
        audio_start_time: f64,
        audio_end_time: f64,
    ) -> EchoDecision {
        self.prune(audio_start_time);
        if source == DeviceType::System {
            return EchoDecision::Accept;
        }

        let said = self
            .buffer
            .iter()
            .filter(|seg| {
                seg.source == DeviceType::System
                    && intervals_overlap(
                        audio_start_time,
                        audio_end_time,
                        seg.audio_start_time,
                        seg.audio_end_time,
                        OVERLAP_TOLERANCE_SECS,
                    )
            })
            .map(|seg| seg.text_normalized.as_str())
            .collect::<Vec<_>>()
            .join(" ");
        let duration = audio_end_time - audio_start_time;
        if !is_echo(&normalize_for_comparison(text), duration, &said) {
            return EchoDecision::Accept;
        }
        info!(
            "🔇 Echo dedup: dropping mic segment '{}' ({:.1}-{:.1}s), the system audio said it",
            text, audio_start_time, audio_end_time
        );
        EchoDecision::DropAsMicEcho
    }

    /// Record an accepted (emitted) segment so later cross-source checks
    /// can match against it. Only call this for segments that actually get
    /// emitted — echoes dropped by [`EchoDedup::check`] are intentionally
    /// not recorded, since nothing downstream should ever match against a
    /// suppressed duplicate.
    pub fn record(
        &mut self,
        source: DeviceType,
        text: &str,
        audio_start_time: f64,
        audio_end_time: f64,
    ) {
        let text_normalized = normalize_for_comparison(text);
        if text_normalized.is_empty() {
            return;
        }
        self.buffer.push_back(AcceptedSegment {
            source,
            text_normalized,
            audio_start_time,
            audio_end_time,
        });
        while self.buffer.len() > MAX_BUFFER_LEN {
            self.buffer.pop_front();
        }
    }

    /// Drop buffered segments too old to ever match a new one arriving at
    /// `newest_start_time`.
    fn prune(&mut self, newest_start_time: f64) {
        while let Some(front) = self.buffer.front() {
            if newest_start_time - front.audio_end_time > MAX_BUFFER_AGE_SECS {
                self.buffer.pop_front();
            } else {
                break;
            }
        }
    }
}

/// Normalize transcript text for comparison: lowercase, strip punctuation
/// (keeping alphanumerics and whitespace), and collapse runs of whitespace.
/// Pure and independently testable.
fn normalize_for_comparison(text: &str) -> String {
    text.to_lowercase()
        .chars()
        .map(|c| if c.is_alphanumeric() { c } else { ' ' })
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

/// Edits needed to turn `part` into the stretch of `whole` it fits best,
/// operating on chars so multi-byte UTF-8 text is handled correctly. O(n*m)
/// two-row DP — fine for the transcript segments this module compares.
fn distance_within(part: &str, whole: &str) -> usize {
    let part: Vec<char> = part.chars().collect();
    let whole: Vec<char> = whole.chars().collect();

    // The stretch can start and end anywhere in `whole` at no cost.
    let mut prev_row = vec![0usize; whole.len() + 1];
    let mut curr_row = vec![0usize; whole.len() + 1];

    for (i, &cp) in part.iter().enumerate() {
        curr_row[0] = i + 1;
        for (j, &cw) in whole.iter().enumerate() {
            let cost = if cp == cw { 0 } else { 1 };
            curr_row[j + 1] = (prev_row[j + 1] + 1) // deletion
                .min(curr_row[j] + 1) // insertion
                .min(prev_row[j] + cost); // substitution
        }
        std::mem::swap(&mut prev_row, &mut curr_row);
    }

    prev_row.into_iter().min().unwrap_or(0)
}

/// How much of `part` is found in one stretch of `whole`, in `[0.0, 1.0]`.
/// Expects inputs already normalized via [`normalize_for_comparison`].
fn similarity_within(part: &str, whole: &str) -> f64 {
    let len = part.chars().count().max(1);
    1.0 - (distance_within(part, whole) as f64 / len as f64)
}

/// Whether two audio intervals overlap once each is allowed `tolerance`
/// seconds of slack — i.e. a gap of up to `tolerance` between them still
/// counts as "overlapping". Pure and independently testable.
fn intervals_overlap(a_start: f64, a_end: f64, b_start: f64, b_end: f64, tolerance: f64) -> bool {
    a_start <= b_end + tolerance && b_start <= a_end + tolerance
}

/// Whether a mic segment of `duration` seconds only repeats what the system
/// stream `said` around that time. Both texts are already normalized.
fn is_echo(mic: &str, duration: f64, said: &str) -> bool {
    // Length floor: short backchannel acknowledgements ("yeah", "okay",
    // "right") are never treated as echoes, no matter how similar or
    // well-timed — see MIN_MATCH_WORD_COUNT / MIN_MATCH_DURATION_SECS docs.
    let words = word_count(mic);
    if words < MIN_MATCH_WORD_COUNT || duration < MIN_MATCH_DURATION_SECS {
        return false;
    }
    let threshold = if words <= SHORT_TEXT_WORD_COUNT_MAX {
        SHORT_TEXT_SIMILARITY_THRESHOLD
    } else {
        SIMILARITY_THRESHOLD
    };
    similarity_within(mic, said) >= threshold
}

/// Word count of already-normalized text (whitespace-separated tokens).
fn word_count(text: &str) -> usize {
    text.split_whitespace().count()
}

#[cfg(test)]
mod tests {
    use super::*;

    // --- normalize_for_comparison -----------------------------------

    #[test]
    fn normalize_lowercases_and_strips_punctuation() {
        assert_eq!(
            normalize_for_comparison("Hello, World! How are you?"),
            "hello world how are you"
        );
    }

    #[test]
    fn normalize_collapses_whitespace() {
        assert_eq!(normalize_for_comparison("  Hi   there  "), "hi there");
    }

    #[test]
    fn normalize_empty_stays_empty() {
        assert_eq!(normalize_for_comparison("   ...  !! "), "");
    }

    // --- similarity_within -------------------------------------------

    #[test]
    fn similarity_identical_is_one() {
        assert_eq!(similarity_within("hello world", "hello world"), 1.0);
    }

    #[test]
    fn similarity_of_a_stretch_is_one() {
        assert_eq!(similarity_within("ship this friday", "so we should ship this friday if we can"), 1.0);
    }

    #[test]
    fn similarity_near_identical_clears_threshold() {
        // Single trailing-word difference on an otherwise-identical sentence
        // mirrors the kind of drift between a mic and system transcription
        // of the same remote utterance.
        let ratio = similarity_within(
            "we should definitely ship this friday",
            "we should definitely ship this thursday",
        );
        assert!(
            ratio >= SIMILARITY_THRESHOLD,
            "expected near-identical sentences to clear the threshold, got {}",
            ratio
        );
    }

    #[test]
    fn similarity_unrelated_text_is_low() {
        let ratio = similarity_within(
            "can you pass the salt",
            "i think we should launch on friday",
        );
        assert!(
            ratio < SIMILARITY_THRESHOLD,
            "expected unrelated sentences to stay below threshold, got {}",
            ratio
        );
        assert_eq!(similarity_within("anything", ""), 0.0);
    }

    // --- intervals_overlap ---------------------------------------------

    #[test]
    fn intervals_overlap_when_actually_overlapping() {
        assert!(intervals_overlap(10.0, 13.0, 12.0, 15.0, 1.5));
    }

    #[test]
    fn intervals_overlap_within_tolerance_gap() {
        // 13.0 -> 14.0 is a 1.0s gap, inside the 1.5s tolerance.
        assert!(intervals_overlap(10.0, 13.0, 14.0, 16.0, 1.5));
    }

    #[test]
    fn intervals_do_not_overlap_beyond_tolerance() {
        // 13.0 -> 20.0 is a 7.0s gap, well outside tolerance.
        assert!(!intervals_overlap(10.0, 13.0, 20.0, 23.0, 1.5));
    }

    // --- EchoDedup end-to-end -------------------------------------------

    #[test]
    fn mic_echo_of_buffered_system_segment_is_dropped() {
        let mut dedup = EchoDedup::new();
        assert_eq!(
            dedup.check(DeviceType::System, "we should ship this friday", 10.0, 13.0),
            EchoDecision::Accept
        );
        dedup.record(DeviceType::System, "we should ship this friday", 10.0, 13.0);

        // Mic bleed of the same remote utterance, slightly shifted.
        assert_eq!(
            dedup.check(
                DeviceType::Microphone,
                "we should ship this friday",
                10.3,
                13.4
            ),
            EchoDecision::DropAsMicEcho
        );
    }

    #[test]
    fn system_echo_of_buffered_mic_segment_still_accepted() {
        let mut dedup = EchoDedup::new();
        assert_eq!(
            dedup.check(
                DeviceType::Microphone,
                "we should ship this friday",
                10.0,
                13.0
            ),
            EchoDecision::Accept
        );
        dedup.record(
            DeviceType::Microphone,
            "we should ship this friday",
            10.0,
            13.0,
        );

        // The system copy is the cleaner one and always stays.
        assert_eq!(
            dedup.check(DeviceType::System, "we should ship this friday", 10.3, 13.4),
            EchoDecision::Accept
        );
    }

    #[test]
    fn a_stretch_or_a_run_of_system_segments_is_still_an_echo() {
        let mut dedup = EchoDedup::new();
        dedup.record(DeviceType::System, "The rollout failed because the probe timed out.", 10.0, 14.0);
        dedup.record(DeviceType::System, "So we should ship it on Friday instead.", 16.5, 19.0);
        let mut mic = |text, start, end| dedup.check(DeviceType::Microphone, text, start, end);

        assert_eq!(mic("failed because the probe timed out", 11.0, 14.1), EchoDecision::DropAsMicEcho);
        assert_eq!(
            mic("because the probe timed out so we should ship it", 12.0, 18.0),
            EchoDecision::DropAsMicEcho
        );
        assert_eq!(
            mic("Because the probe timed out? I would rather look at the logs first.", 14.5, 18.5),
            EchoDecision::Accept,
            "quoting the other side is not an echo"
        );
    }

    #[test]
    fn same_source_repetition_is_never_suppressed() {
        let mut dedup = EchoDedup::new();
        assert_eq!(
            dedup.check(DeviceType::Microphone, "yeah yeah", 10.0, 11.0),
            EchoDecision::Accept
        );
        dedup.record(DeviceType::Microphone, "yeah yeah", 10.0, 11.0);

        // Same speaker genuinely repeating themselves on the SAME source.
        assert_eq!(
            dedup.check(DeviceType::Microphone, "yeah yeah", 11.2, 12.2),
            EchoDecision::Accept
        );
    }

    #[test]
    fn single_source_recording_is_a_no_op() {
        // Mic-only recording (or system-only): the opposite source never
        // appears in the buffer, so nothing is ever suppressed even though
        // segments repeat and overlap in time.
        let mut dedup = EchoDedup::new();
        for (i, text) in ["let's begin", "let's begin", "okay moving on"]
            .iter()
            .enumerate()
        {
            let start = i as f64 * 3.0;
            let end = start + 2.5;
            assert_eq!(
                dedup.check(DeviceType::Microphone, text, start, end),
                EchoDecision::Accept
            );
            dedup.record(DeviceType::Microphone, text, start, end);
        }
    }

    #[test]
    fn old_buffered_segments_are_pruned_and_no_longer_match() {
        let mut dedup = EchoDedup::new();
        dedup.check(DeviceType::System, "we should ship this friday", 0.0, 3.0);
        dedup.record(DeviceType::System, "we should ship this friday", 0.0, 3.0);

        // Same text, same-ish source-crossing shape, but 40s later — well
        // past MAX_BUFFER_AGE_SECS (30s) and OVERLAP_TOLERANCE_SECS (1.5s).
        // This is coincidental repetition, not the original echo.
        assert_eq!(
            dedup.check(
                DeviceType::Microphone,
                "we should ship this friday",
                40.0,
                43.0
            ),
            EchoDecision::Accept
        );
    }

    #[test]
    fn short_backchannel_pair_is_kept_on_both_sides() {
        // Both parties say a one-word acknowledgement within the overlap
        // tolerance — this must never be treated as an echo, regardless of
        // how similar (here, identical) the normalized text is.
        let mut dedup = EchoDedup::new();
        assert_eq!(
            dedup.check(DeviceType::System, "yeah", 10.0, 10.3),
            EchoDecision::Accept
        );
        dedup.record(DeviceType::System, "yeah", 10.0, 10.3);

        assert_eq!(
            dedup.check(DeviceType::Microphone, "yeah", 10.1, 10.4),
            EchoDecision::Accept
        );
    }

    #[test]
    fn genuine_long_echo_is_still_dropped() {
        // A real 8-word echo comfortably clears both the length floor and
        // the (relaxed, since >5 words) SIMILARITY_THRESHOLD.
        let mut dedup = EchoDedup::new();
        let text = "we should definitely try to ship this friday";
        assert_eq!(
            dedup.check(DeviceType::System, text, 10.0, 13.0),
            EchoDecision::Accept
        );
        dedup.record(DeviceType::System, text, 10.0, 13.0);

        assert_eq!(
            dedup.check(DeviceType::Microphone, text, 10.3, 13.4),
            EchoDecision::DropAsMicEcho
        );
    }

    #[test]
    fn buffer_len_is_capped() {
        let mut dedup = EchoDedup::new();
        for i in 0..(MAX_BUFFER_LEN + 5) {
            let start = i as f64 * 0.1; // tight timing so age-pruning doesn't kick in
            let end = start + 0.05;
            dedup.record(DeviceType::System, &format!("segment {}", i), start, end);
        }
        assert!(dedup.buffer.len() <= MAX_BUFFER_LEN);
    }
}
