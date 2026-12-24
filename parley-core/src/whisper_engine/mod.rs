pub mod lease;
pub mod models;
pub mod whisper_engine;
// pub mod stderr_suppressor;

pub use lease::{EngineLease, EngineLeaseGuard, LIVE_ENGINE_LEASE};
pub use models::*;
mod t3;
pub use t3::{T3Speech as WhisperEngine, PROVIDER as T3_MODEL};
pub use whisper_engine::{ModelInfo, ModelStatus};
// pub use stderr_suppressor::*;
