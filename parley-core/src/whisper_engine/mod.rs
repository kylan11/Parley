pub mod lease;
pub mod models;
mod speech;
mod t3;
pub mod whisper_engine;
// pub mod stderr_suppressor;

pub use lease::{EngineLease, EngineLeaseGuard, LIVE_ENGINE_LEASE};
pub use models::*;
pub use speech::{speech_description, speech_model, SpeechEngine as WhisperEngine};
pub use whisper_engine::{ModelInfo, ModelStatus};
// pub use stderr_suppressor::*;

/// 16-bit little-endian samples.
pub(crate) fn pcm16(samples: &[f32]) -> Vec<u8> {
    samples
        .iter()
        .flat_map(|x| ((x.clamp(-1.0, 1.0) * 32767.0) as i16).to_le_bytes())
        .collect()
}
