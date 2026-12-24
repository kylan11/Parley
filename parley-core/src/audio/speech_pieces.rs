//! Joins speech segments into longer pieces for the post-meeting pass.
//!
//! Short pieces cost the most accuracy. On Italian read speech, Qwen3-ASR
//! got 48% of words wrong in 1 s pieces, 21% in 2 s, 4% in 5 s and under 2%
//! in whole sentences.

use super::vad::SpeechSegment;

/// A longer pause usually ends the thought.
const MAX_GAP_MS: f64 = 2_000.0;
const MAX_PIECE_MS: f64 = 25_000.0;
/// Beyond this a piece has enough context, so only a fragment is still added.
const ENOUGH_MS: f64 = 10_000.0;
const FRAGMENT_MS: f64 = 3_000.0;

/// Join neighbouring `segments` of one channel. `track` is that channel's
/// 16 kHz audio and `other_side` the speech on the opposite channel: a reply
/// in the pause keeps the two sides apart, so the conversation stays in order.
pub(super) fn join_neighbours(
    segments: Vec<SpeechSegment>,
    track: &[f32],
    other_side: &[SpeechSegment],
    different_voices: impl Fn(&[f32], &[f32]) -> bool,
) -> Vec<SpeechSegment> {
    let mut pieces: Vec<SpeechSegment> = Vec::new();
    // Compare each segment with the one before it, not with the whole piece.
    let mut previous: Option<SpeechSegment> = None;
    for segment in segments {
        let joins = match (pieces.last(), &previous) {
            (Some(piece), Some(previous)) => {
                let (pause_start, pause_end) = (piece.end_timestamp_ms, segment.start_timestamp_ms);
                pause_end - pause_start <= MAX_GAP_MS
                    && segment.end_timestamp_ms - piece.start_timestamp_ms <= MAX_PIECE_MS
                    && (length(piece) < ENOUGH_MS || length(&segment) < FRAGMENT_MS)
                    && !other_side
                        .iter()
                        .any(|o| o.start_timestamp_ms < pause_end && o.end_timestamp_ms > pause_start)
                    && !different_voices(&previous.samples, &segment.samples)
            }
            _ => false,
        };
        previous = Some(segment.clone());
        match pieces.last_mut() {
            Some(piece) if joins => {
                piece.end_timestamp_ms = segment.end_timestamp_ms;
                let at = |ms: f64| ((ms * 16.0) as usize).min(track.len());
                piece.samples =
                    track[at(piece.start_timestamp_ms)..at(piece.end_timestamp_ms)].to_vec();
            }
            _ => pieces.push(segment),
        }
    }
    pieces
}

fn length(segment: &SpeechSegment) -> f64 {
    segment.end_timestamp_ms - segment.start_timestamp_ms
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::audio::recording_state::DeviceType;

    fn speech(ranges: &[(f64, f64)]) -> Vec<SpeechSegment> {
        ranges
            .iter()
            .map(|&(start, end)| SpeechSegment {
                samples: vec![0.1; ((end - start) * 16_000.0) as usize],
                start_timestamp_ms: start * 1000.0,
                end_timestamp_ms: end * 1000.0,
                confidence: 0.9,
                source: DeviceType::Microphone,
            })
            .collect()
    }

    fn joined(ranges: &[(f64, f64)], other: &[(f64, f64)], different: bool) -> Vec<(f64, f64)> {
        let track = vec![0.1; 120 * 16_000];
        join_neighbours(speech(ranges), &track, &speech(other), |_, _| different)
            .iter()
            .map(|p| {
                let (start, end) = (p.start_timestamp_ms / 1000.0, p.end_timestamp_ms / 1000.0);
                assert_eq!(p.samples.len(), ((end - start) * 16_000.0) as usize);
                (start, end)
            })
            .collect()
    }

    #[test]
    fn joins_fragments_across_short_pauses() {
        assert_eq!(joined(&[(0.0, 1.0), (2.0, 3.0), (4.0, 9.0)], &[], false), [(0.0, 9.0)]);
        assert_eq!(joined(&[(0.0, 1.0), (3.5, 5.0)], &[], false), [(0.0, 1.0), (3.5, 5.0)]);
        assert!(joined(&[], &[], false).is_empty());
    }

    #[test]
    fn stops_at_a_reply_or_another_voice() {
        let two = [(0.0, 3.0), (4.5, 8.0)];
        assert_eq!(joined(&two, &[(3.2, 4.0)], false), two);
        assert_eq!(joined(&two, &[(1.0, 2.0)], false), [(0.0, 8.0)], "talking over is not a reply");
        assert_eq!(joined(&two, &[], true), two);
    }

    #[test]
    fn keeps_pieces_within_the_model_window() {
        // Long enough already: takes a fragment, not another sentence.
        assert_eq!(joined(&[(0.0, 11.0), (12.0, 16.0)], &[], false).len(), 2);
        assert_eq!(joined(&[(0.0, 11.0), (12.0, 13.0)], &[], false), [(0.0, 13.0)]);
        assert_eq!(joined(&[(0.0, 24.0), (25.0, 26.5)], &[], false).len(), 2);
    }
}
