//! Groups speech into turns: one side talking until a real pause or a reply.
//!
//! The detector cuts at every short pause so the text keeps up with the call.
//! Recognition needs whole sentences, so each cut transcribes the turn again
//! from its beginning.

use super::recording_state::DeviceType;
use std::collections::VecDeque;

/// A longer pause usually ends the thought.
const MAX_PAUSE_MS: f64 = 2_000.0;
pub(super) const MAX_TURN_MS: f64 = 25_000.0;
/// The other side replied when it talks this long during a pause. A short "yes"
/// is no reply, and an echo starts before the pause.
const REPLY_MS: f64 = 800.0;
/// How long somebody has been talking when the detector notices.
const NOTICED_AFTER_MS: f64 = 300.0;

#[derive(Debug, Clone, PartialEq)]
pub(super) struct Turn {
    pub source: DeviceType,
    pub id: u64,
    pub start_ms: f64,
    pub end_ms: f64,
    /// Where speech goes on after a pause.
    pub resumes_ms: Vec<f64>,
}

#[derive(Default)]
struct Side {
    open: Option<Turn>,
    turns: u64,
    pieces: VecDeque<(f64, f64)>,
    talking_since: Option<f64>,
}

impl Side {
    /// How long this side talked between two moments.
    fn talked_ms(&self, from: f64, to: f64) -> f64 {
        self.pieces
            .iter()
            .copied()
            .chain(self.talking_since.map(|since| (since, to)))
            .map(|(start, end)| (end.min(to) - start.max(from)).max(0.0))
            .sum()
    }
}

#[derive(Default)]
pub(super) struct Turns {
    mic: Side,
    system: Side,
    closed: Vec<Turn>,
    pub streaming: bool,
}

impl Turns {
    fn side(&mut self, source: DeviceType) -> &mut Side {
        match source {
            DeviceType::Microphone => &mut self.mic,
            DeviceType::System => &mut self.system,
        }
    }

    /// Add a piece of speech. Returns the turn it belongs to.
    pub fn add(&mut self, source: DeviceType, start_ms: f64, end_ms: f64) -> Turn {
        // Streaming captions do not need a cut at the local recognizer's clip limit.
        let limit = if self.streaming { 55_000.0 } else { MAX_TURN_MS };
        let joins = !self.ended(source, start_ms)
            && self
                .side(source)
                .open
                .as_ref()
                .is_some_and(|t| end_ms - t.start_ms <= limit);
        if !joins {
            let previous = self.side(source).open.take();
            self.closed.extend(previous);
        }
        let side = self.side(source);
        side.pieces.push_back((start_ms, end_ms));
        side.pieces
            .retain(|&(_, end)| end_ms - end < 2.0 * limit);
        side.talking_since = side.talking_since.map(|_| end_ms);
        match &mut side.open {
            Some(turn) => {
                // Long speech is also cut without a pause.
                if start_ms > turn.end_ms {
                    turn.resumes_ms.push(start_ms);
                }
                turn.end_ms = end_ms;
                turn.clone()
            }
            open => {
                side.turns += 1;
                open.insert(Turn {
                    source,
                    id: side.turns,
                    start_ms,
                    end_ms,
                    resumes_ms: Vec::new(),
                })
                .clone()
            }
        }
    }

    /// Whether the mic was talking most of the time between two moments.
    pub fn mic_talked(&self, from_ms: f64, to_ms: f64) -> bool {
        self.mic.talked_ms(from_ms, to_ms) * 2.0 > to_ms - from_ms
    }

    /// Report whether `source` is talking at `now_ms`.
    pub fn listen(&mut self, source: DeviceType, talking: bool, now_ms: f64) {
        let side = self.side(source);
        side.talking_since =
            talking.then(|| side.talking_since.unwrap_or(now_ms - NOTICED_AFTER_MS));
    }

    /// The turns that ended by `now_ms`.
    pub fn take_ended(&mut self, now_ms: f64) -> Vec<Turn> {
        for source in [DeviceType::System, DeviceType::Microphone] {
            if self.side(source).talking_since.is_none() && self.ended(source, now_ms) {
                let turn = self.side(source).open.take();
                self.closed.extend(turn);
            }
        }
        // A mic turn can be the echo of a system turn. It waits for that one, so
        // the two can be compared.
        let open = self
            .system
            .open
            .as_ref()
            .map_or(f64::INFINITY, |t| t.start_ms);
        let (mut ended, waiting): (Vec<_>, Vec<_>) = self
            .closed
            .drain(..)
            .partition(|t| t.source == DeviceType::System || t.end_ms <= open);
        self.closed = waiting;
        ended.sort_by_key(|t| t.source == DeviceType::Microphone);
        ended
    }

    /// Close everything. The recording is over.
    pub fn take_all(&mut self) -> Vec<Turn> {
        self.listen(DeviceType::Microphone, false, 0.0);
        self.listen(DeviceType::System, false, 0.0);
        self.take_ended(f64::INFINITY)
    }

    fn ended(&self, source: DeviceType, now_ms: f64) -> bool {
        let (side, other) = match source {
            DeviceType::Microphone => (&self.mic, &self.system),
            DeviceType::System => (&self.system, &self.mic),
        };
        side.open.as_ref().is_some_and(|turn| {
            now_ms - turn.end_ms > MAX_PAUSE_MS || other.talked_ms(turn.end_ms, now_ms) >= REPLY_MS
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use DeviceType::{Microphone, System};

    /// Seconds, to keep the cases readable.
    fn add(turns: &mut Turns, source: DeviceType, start: f64, end: f64) -> (u64, f64, f64) {
        seconds(turns.add(source, start * 1000.0, end * 1000.0))
    }

    fn seconds(turn: Turn) -> (u64, f64, f64) {
        (turn.id, turn.start_ms / 1000.0, turn.end_ms / 1000.0)
    }

    fn ended(turns: &mut Turns, now: f64) -> Vec<(DeviceType, u64)> {
        turns
            .take_ended(now * 1000.0)
            .into_iter()
            .map(|t| (t.source, t.id))
            .collect()
    }

    #[test]
    fn a_turn_grows_across_short_pauses() {
        let mut turns = Turns::default();
        assert_eq!(add(&mut turns, System, 1.0, 2.0), (1, 1.0, 2.0));
        assert_eq!(add(&mut turns, System, 3.5, 5.0), (1, 1.0, 5.0));
        assert!(ended(&mut turns, 6.9).is_empty());
        assert_eq!(ended(&mut turns, 7.1), [(System, 1)]);
        assert!(ended(&mut turns, 9.0).is_empty(), "only once");
        assert_eq!(add(&mut turns, System, 9.0, 10.0), (2, 9.0, 10.0));
    }

    #[test]
    fn a_turn_remembers_its_pauses() {
        let mut turns = Turns::default();
        add(&mut turns, System, 1.0, 2.0);
        add(&mut turns, System, 2.5, 4.0);
        assert_eq!(turns.add(System, 4_000.0, 6_000.0).resumes_ms, [2_500.0]);
    }

    #[test]
    fn knows_when_the_mic_was_talking() {
        let mut turns = Turns::default();
        add(&mut turns, Microphone, 1.0, 3.0);
        assert!(turns.mic_talked(1_500.0, 3_500.0));
        assert!(!turns.mic_talked(2_500.0, 4_500.0));
        turns.listen(Microphone, true, 5_300.0);
        assert!(turns.mic_talked(5_000.0, 6_000.0));
    }

    #[test]
    fn a_reply_ends_the_turn() {
        let mut turns = Turns::default();
        add(&mut turns, System, 0.0, 3.0);
        turns.listen(Microphone, true, 3_600.0);
        assert!(ended(&mut turns, 4.0).is_empty());
        assert_eq!(
            ended(&mut turns, 4.2),
            [(System, 1)],
            "without waiting for the reply to end"
        );

        let mut turns = Turns::default();
        add(&mut turns, System, 0.0, 3.0);
        add(&mut turns, Microphone, 3.2, 4.3);
        assert_eq!(add(&mut turns, System, 4.5, 6.0), (2, 4.5, 6.0));
    }

    #[test]
    fn a_short_yes_or_an_echo_is_no_reply() {
        let mut turns = Turns::default();
        add(&mut turns, System, 0.0, 3.0);
        add(&mut turns, Microphone, 3.4, 3.8);
        assert_eq!(add(&mut turns, System, 4.5, 6.0), (1, 0.0, 6.0));
        add(&mut turns, Microphone, 4.4, 6.2);
        assert_eq!(add(&mut turns, System, 6.6, 8.0), (1, 0.0, 8.0));
    }

    #[test]
    fn someone_still_talking_keeps_the_turn() {
        let mut turns = Turns::default();
        add(&mut turns, System, 0.0, 3.0);
        turns.listen(System, true, 4_500.0);
        assert!(ended(&mut turns, 6.0).is_empty());
        assert_eq!(add(&mut turns, System, 4.2, 8.0), (1, 0.0, 8.0));
    }

    #[test]
    fn streaming_keeps_a_long_question_together() {
        let mut turns = Turns { streaming: true, ..Default::default() };
        for i in 0..12 {
            assert_eq!(add(&mut turns, System, i as f64 * 4.0, (i + 1) as f64 * 4.0).0, 1);
        }
        assert_eq!(ended(&mut turns, 50.1), [(System, 1)]);
    }

    #[test]
    fn long_speech_is_cut_into_turns() {
        let mut turns = Turns::default();
        for i in 0..6 {
            add(&mut turns, System, i as f64 * 4.0, (i + 1) as f64 * 4.0);
        }
        assert_eq!(add(&mut turns, System, 24.0, 28.0), (2, 24.0, 28.0));
        turns.listen(System, true, 28_000.0);
        assert_eq!(ended(&mut turns, 28.0), [(System, 1)]);
    }

    #[test]
    fn a_mic_turn_waits_for_the_system_turn_it_may_echo() {
        let mut turns = Turns::default();
        add(&mut turns, Microphone, 0.1, 1.0);
        add(&mut turns, System, 0.0, 1.2);
        turns.listen(System, true, 2_500.0);
        assert!(ended(&mut turns, 3.5).is_empty());
        add(&mut turns, System, 2.2, 4.0);
        turns.listen(System, false, 4_300.0);
        assert_eq!(ended(&mut turns, 6.1), [(System, 1), (Microphone, 1)]);

        // One that ended before the system side started has nothing to wait for.
        add(&mut turns, Microphone, 10.0, 11.0);
        add(&mut turns, System, 12.0, 13.0);
        assert_eq!(ended(&mut turns, 13.3), [(Microphone, 2)]);
    }

    #[test]
    fn the_end_of_the_recording_closes_everything() {
        let mut turns = Turns::default();
        add(&mut turns, Microphone, 0.0, 1.0);
        add(&mut turns, System, 0.5, 1.5);
        turns.listen(System, true, 1_600.0);
        let sources: Vec<_> = turns.take_all().into_iter().map(|t| t.source).collect();
        assert_eq!(sources, [System, Microphone]);
        assert!(turns.take_all().is_empty());
    }
}
