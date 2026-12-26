//! A recorder-owned streaming recognizer. The child receives PCM, never devices.

use super::recording_state::{DeviceType, SpeechTurn};
use super::transcription::worker::default_speaker_for_source;
use crate::events::{EventSinkExt, SharedEventSink};
use base64::{engine::general_purpose::STANDARD, Engine};
use serde::Deserialize;
use std::collections::VecDeque;
use std::process::Stdio;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::Command;
use tokio::sync::mpsc;

pub fn configured() -> bool {
    executable().is_some()
}

fn executable() -> Option<std::path::PathBuf> {
    std::env::var_os("PARLEY_LIVE_VOICE")
        .filter(|value| !value.is_empty())
        .map(std::path::PathBuf::from)
}

#[derive(Deserialize)]
struct Message {
    source: String,
    event: String,
    #[serde(default)]
    text: String,
}

#[derive(Debug, Clone)]
pub struct Caption {
    text: String,
    marks: Vec<(f64, usize)>,
}

// Tokens can arrive with the punctuation of the preceding sentence.
fn display(text: &str) -> String {
    let mut out = String::new();
    let mut space = false;
    for c in text
        .trim()
        .trim_start_matches(['?', '!', ','])
        .trim_start()
        .chars()
    {
        if c.is_whitespace() {
            space = true;
            continue;
        }
        let punctuation = matches!(c, ',' | '?' | '!' | ';' | ':') || (c == '.' && space);
        if space && !punctuation && !out.is_empty() {
            out.push(' ');
        }
        out.push(c);
        space = (space && punctuation) || matches!(c, '?' | '!');
    }
    out
}

impl Caption {
    // Split only at observed word boundaries near a change of speaker.
    pub fn parts(&self, cuts: &[f64]) -> Option<Vec<String>> {
        let mut start = 0;
        let mut parts = Vec::new();
        for &at in cuts {
            let &(_, end) = self
                .marks
                .iter()
                .filter(|(t, pos)| *pos > start && (*t - at).abs() <= 2.0)
                .min_by(|(a, _), (b, _)| (a - at).abs().total_cmp(&(b - at).abs()))?;
            let text = display(self.text.get(start..end)?);
            if text.is_empty() {
                return None;
            }
            parts.push(text);
            start = end;
        }
        let tail = display(self.text.get(start..)?);
        if tail.is_empty() {
            return None;
        }
        parts.push(tail);
        Some(parts)
    }
}

#[derive(Default)]
struct Channel {
    marks: Vec<(f64, usize)>,
    text: String,
    completed: u64,
    now: f64,
    last_sound: f64,
    start: Option<f64>,
    last_word: f64,
    speaking: bool,
    dirty: bool,
    // Codex can send one final event covering multiple already saved turns.
    split: bool,
    segment: usize,
}

impl Channel {
    fn audio(&mut self, pcm: &[f32], now: f64) {
        self.now = now;
        let power = pcm.iter().map(|x| x * x).sum::<f32>();
        if power > pcm.len() as f32 * (260.0_f32 / 32768.0).powi(2) {
            self.last_sound = now;
            self.start.get_or_insert(now - pcm.len() as f64 / 16000.0);
        }
    }

    fn caption(&mut self, message: Message) {
        match message.event.as_str() {
            "delta" => {
                if !self.text.is_empty() && message.text.starts_with(char::is_whitespace) {
                    self.marks.push((self.now, self.text.len()));
                }
                self.text.push_str(&message.text);
            }
            "done" => {
                if !self.split && !message.text.trim().is_empty() {
                    if &self.text[self.segment..] != message.text.trim_end() {
                        self.marks.retain(|(_, pos)| *pos <= self.segment);
                    }
                    self.text.truncate(self.segment);
                    self.text.push_str(message.text.trim_end());
                }
                self.split = false;
                if !self.text.is_empty() {
                    self.text.push(' ');
                }
                self.segment = self.text.len();
            }
            _ => return,
        }
        self.last_word = self.now;
        self.dirty = true;
    }

    fn preview(&mut self, source: DeviceType, sink: &SharedEventSink) {
        let speaking = self.now - self.last_sound < 0.8;
        let text = if self.dirty || self.speaking != speaking {
            display(&self.text)
        } else {
            return;
        };
        if !text.is_empty() {
            let _ = sink.emit_event(
                "transcript-partial",
                &serde_json::json!({
                    "source": default_speaker_for_source(source).0,
                    "utterance_id": self.completed + 1,
                    "audio_start_time": self.start.unwrap_or(self.now).max(0.0),
                    "text": text,
                    "streaming": true,
                    "speaking": speaking,
                }),
            );
        }
        self.dirty = false;
        self.speaking = speaking;
    }

    fn finish(&mut self, turn: &mut SpeechTurn) {
        self.completed = turn.utterance_id;
        self.split |= self.segment < self.text.len();
        self.segment = 0;
        self.start = None;
        let text = std::mem::take(&mut self.text);
        let marks = std::mem::take(&mut self.marks);
        if text.chars().any(char::is_alphanumeric) {
            turn.caption = Some(Caption { text, marks });
        }
    }
}

enum Connection {
    Streaming(mpsc::Sender<String>),
    Disconnected,
    Stopping,
}

pub(super) struct Voice {
    sink: SharedEventSink,
    connection: Connection,
    local_fallback: bool,
    events: mpsc::UnboundedReceiver<Message>,
    mic: Channel,
    system: Channel,
    waiting: VecDeque<SpeechTurn>,
}

fn warn(sink: &SharedEventSink, local_fallback: bool) {
    let message = if local_fallback {
        "Live voice is unavailable. Switching to local transcription with T3 Code."
    } else {
        "Live voice is unavailable. Recording continues without new captions. Local fallback is off."
    };
    log::warn!("{message}");
    let _ = sink.emit_event(
        "transcription-error",
        &serde_json::json!({
            "error":"Live voice disconnected",
            "userMessage":message,
            "actionable":false
        }),
    );
}

impl Voice {
    pub fn start(sink: SharedEventSink, language: &str, local_fallback: bool) -> Option<Self> {
        let path = executable()?;
        let (tx, events) = mpsc::unbounded_channel();
        // Only a missing configuration selects standalone local transcription.
        let connection = match Self::connect(&path, language, tx) {
            Some(frames) => Connection::Streaming(frames),
            None => {
                warn(&sink, local_fallback);
                Connection::Disconnected
            }
        };
        Some(Self {
            sink,
            connection,
            local_fallback,
            events,
            mic: Channel::default(),
            system: Channel::default(),
            waiting: VecDeque::new(),
        })
    }

    fn connect(
        path: &std::path::Path,
        language: &str,
        tx: mpsc::UnboundedSender<Message>,
    ) -> Option<mpsc::Sender<String>> {
        if !path.is_absolute() {
            return None;
        }
        let mut child = Command::new(path)
            .arg(language)
            .env_remove("LD_LIBRARY_PATH")
            .env_remove("LD_PRELOAD")
            .env_remove("APPIMAGE")
            .env_remove("APPDIR")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .ok()?;
        let mut input = child.stdin.take()?;
        let mut lines = BufReader::new(child.stdout.take()?).lines();
        let (frames, mut rx) = mpsc::channel::<String>(160);
        tokio::spawn(async move {
            let mut stopping = false;
            loop {
                tokio::select! {
                    frame = rx.recv(), if !stopping => {
                        let frame = frame.unwrap_or_else(|| {
                            stopping = true;
                            "{\"stop\":true}\n".to_string()
                        });
                        if input.write_all(frame.as_bytes()).await.is_err() { break; }
                    }
                    line = lines.next_line() => {
                        let Ok(Some(line)) = line else { break };
                        let Some(data) = line.strip_prefix("PARLEY ") else { continue };
                        let Ok(message) = serde_json::from_str::<Message>(data) else { break };
                        if message.event == "error" || tx.send(message).is_err() { break; }
                    }
                    _ = tx.closed() => break,
                }
            }
            drop(input);
            drop(tx);
            let _ = tokio::time::timeout(Duration::from_secs(2), child.wait()).await;
        });
        Some(frames)
    }

    pub fn connected(&self) -> bool {
        matches!(self.connection, Connection::Streaming(_))
    }

    pub fn use_local(&self) -> bool {
        self.local_fallback && matches!(self.connection, Connection::Disconnected)
    }

    fn channel(&mut self, source: DeviceType) -> &mut Channel {
        match source {
            DeviceType::Microphone => &mut self.mic,
            DeviceType::System => &mut self.system,
        }
    }

    pub fn audio(&mut self, source: DeviceType, pcm: &[f32], now: f64) {
        if pcm.is_empty() || !self.connected() {
            return;
        }
        self.channel(source).audio(pcm, now);
        let audio = STANDARD.encode(crate::whisper_engine::pcm16(pcm));
        let source = default_speaker_for_source(source).0;
        let line = format!("{{\"source\":\"{source}\",\"audio\":\"{audio}\"}}\n");
        if let Connection::Streaming(frames) = &self.connection {
            if frames.try_send(line).is_err() {
                self.disconnect();
            }
        }
    }

    fn disconnect(&mut self) {
        if self.connected() {
            self.connection = Connection::Disconnected;
            self.events.close();
            while let Ok(message) = self.events.try_recv() {
                self.receive(message);
            }
            warn(&self.sink, self.local_fallback);
        }
    }

    fn receive(&mut self, message: Message) {
        match message.source.as_str() {
            "system" => self.system.caption(message),
            "mic" => self.mic.caption(message),
            _ => (),
        }
    }

    pub fn queue(&mut self, turn: SpeechTurn) {
        self.waiting.push_back(turn);
    }

    pub fn poll(&mut self, sender: &mpsc::UnboundedSender<SpeechTurn>) {
        while self.connected() {
            let Ok(message) = self.events.try_recv() else {
                break;
            };
            self.receive(message);
        }
        if self.events.is_closed() {
            self.disconnect();
        }
        self.system.preview(DeviceType::System, &self.sink);
        self.mic.preview(DeviceType::Microphone, &self.sink);
        self.flush(sender);
    }

    fn flush(&mut self, sender: &mpsc::UnboundedSender<SpeechTurn>) {
        while let Some(mut turn) = self.waiting.pop_front() {
            let connected = self.connected();
            let channel = self.channel(turn.source);
            let elapsed = channel.now - turn.start - turn.samples.len() as f64 / 16000.0;
            // Captions can trail the last spoken word, especially during connection setup.
            if connected
                && elapsed < 4.0
                && (channel.text.is_empty()
                    || (elapsed > 0.0 && elapsed < 1.1)
                    || (elapsed >= 1.1 && channel.now - channel.last_word < 0.24))
            {
                self.waiting.push_front(turn);
                break;
            }
            channel.finish(&mut turn);
            // An uncaptioned turn goes to T3, so never forward silence from a live session.
            if turn.caption.is_some() || self.use_local() {
                let _ = sender.send(turn);
            }
        }
    }

    pub async fn stop(&mut self, sender: &mpsc::UnboundedSender<SpeechTurn>) {
        if self.connected() {
            self.connection = Connection::Stopping;
            let _ = tokio::time::timeout(Duration::from_secs(3), async {
                while let Some(message) = self.events.recv().await {
                    self.receive(message);
                }
            })
            .await;
        }
        self.flush(sender);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::events::RecordingSink;
    use std::sync::Arc;

    fn event(event: &str, text: &str) -> Message {
        Message {
            source: "system".into(),
            event: event.into(),
            text: text.into(),
        }
    }

    fn turn(id: u64) -> SpeechTurn {
        SpeechTurn {
            samples: vec![0.1; 16_000],
            start: 0.0,
            source: DeviceType::System,
            utterance_id: id,
            pauses: vec![],
            caption: None,
        }
    }

    #[test]
    fn captions_stream_before_silence_and_become_the_persisted_turn_without_done() {
        let log = Arc::new(RecordingSink::new());
        let sink: SharedEventSink = log.clone();
        let mut channel = Channel::default();
        channel.audio(&[0.1; 800], 0.6);
        channel.caption(event("delta", "Come"));
        channel.preview(DeviceType::System, &sink);
        channel.caption(event("delta", " funziona ?"));
        channel.preview(DeviceType::System, &sink);
        channel.audio(&[0.0; 800], 1.5);
        channel.preview(DeviceType::System, &sink);
        let mut saved = turn(1);
        channel.finish(&mut saved);
        let events = log.payloads("transcript-partial");
        assert_eq!(events.len(), 3);
        assert_eq!(events[0]["text"], "Come");
        assert_eq!(events[0]["speaking"], true);
        assert_eq!(events[2]["speaking"], false);
        assert_eq!(
            events[2]["text"],
            saved.caption.unwrap().parts(&[]).unwrap()[0]
        );
    }

    #[test]
    fn delayed_done_cannot_repeat_an_earlier_turn() {
        let mut channel = Channel::default();
        channel.caption(event("delta", "Una domanda"));
        channel.finish(&mut turn(1));
        channel.caption(event("delta", "?Altra domanda"));
        channel.caption(event("done", "Una domanda? Altra domanda?"));
        let mut next = turn(2);
        channel.finish(&mut next);
        assert_eq!(next.caption.unwrap().parts(&[]).unwrap(), ["Altra domanda"]);
    }

    #[test]
    fn speaker_changes_reuse_words_only_where_voice_supplied_boundaries() {
        let mut channel = Channel::default();
        channel.caption(event("delta", "È pronto"));
        channel.now = 4.3;
        channel.caption(event("delta", " Sì"));
        let mut saved = turn(1);
        channel.finish(&mut saved);
        let caption = saved.caption.unwrap();
        assert_eq!(caption.parts(&[4.0]).unwrap(), ["È pronto", "Sì"]);
        assert!(caption.parts(&[8.0]).is_none());
        assert_eq!(
            display("Valore 3.14 , https://host:123 .Fine"),
            "Valore 3.14, https://host:123. Fine"
        );
    }

    fn streaming(
        log: &Arc<RecordingSink>,
        local_fallback: bool,
    ) -> (Voice, mpsc::UnboundedSender<Message>) {
        let (frames, _) = mpsc::channel(4);
        let (tx, events) = mpsc::unbounded_channel();
        let voice = Voice {
            sink: log.clone(),
            connection: Connection::Streaming(frames),
            local_fallback,
            events,
            mic: Channel::default(),
            system: Channel::default(),
            waiting: VecDeque::new(),
        };
        (voice, tx)
    }

    #[tokio::test]
    async fn an_empty_channel_never_requests_local_speech_on_timeout_or_stop() {
        for enabled in [false, true] {
            let log = Arc::new(RecordingSink::new());
            let (mut voice, tx) = streaming(&log, enabled);
            let (sender, mut receiver) = mpsc::unbounded_channel();
            let mut quiet = turn(1);
            quiet.source = DeviceType::Microphone;
            voice.queue(quiet);
            voice.mic.now = 5.1;
            voice.poll(&sender);
            assert!(voice.waiting.is_empty());
            assert!(!voice.use_local());
            voice.queue(turn(1));
            drop(tx);
            voice.stop(&sender).await;
            assert!(receiver.try_recv().is_err());
            assert!(log.payloads("transcription-error").is_empty());
        }
    }

    #[test]
    fn disconnect_preserves_pending_words_and_only_opt_in_allows_local_speech() {
        for enabled in [false, true] {
            let log = Arc::new(RecordingSink::new());
            let (mut voice, tx) = streaming(&log, enabled);
            let (sender, mut receiver) = mpsc::unbounded_channel();
            tx.send(event("delta", "Domanda")).unwrap();
            voice.queue(turn(1));
            drop(tx);
            voice.poll(&sender);
            let saved = receiver.try_recv().unwrap();
            assert_eq!(saved.caption.unwrap().parts(&[]).unwrap(), ["Domanda"]);
            assert_eq!(voice.use_local(), enabled);
            voice.queue(turn(2));
            voice.poll(&sender);
            assert_eq!(receiver.try_recv().is_ok(), enabled);
            assert!(receiver.try_recv().is_err());
            let errors = log.payloads("transcription-error");
            assert_eq!(errors.len(), 1);
            assert_eq!(
                errors[0]["userMessage"]
                    .as_str()
                    .unwrap()
                    .contains("T3 Code"),
                enabled
            );
        }
    }

    #[tokio::test]
    async fn failed_audio_write_drains_queued_captions_before_stop() {
        let log = Arc::new(RecordingSink::new());
        let (mut voice, tx) = streaming(&log, false);
        let (sender, mut receiver) = mpsc::unbounded_channel();
        tx.send(event("delta", "partial")).unwrap();
        voice.audio(DeviceType::System, &[0.1; 800], 0.6);
        assert!(!voice.connected());
        voice.queue(turn(1));
        voice.queue(turn(2));
        voice.stop(&sender).await;
        let saved = receiver.try_recv().unwrap();
        assert_eq!(saved.caption.unwrap().parts(&[]).unwrap(), ["partial"]);
        assert!(receiver.try_recv().is_err());
    }
}
