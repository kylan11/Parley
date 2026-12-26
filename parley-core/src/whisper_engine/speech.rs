//! Live voice streams from the recorder. T3 Code handles local and batch audio.
use super::{t3, ModelInfo, ModelStatus};
use crate::audio::live_voice::configured;
use anyhow::{bail, Result};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};

pub fn speech_model() -> &'static str {
    if configured() {
        "Codex Voice"
    } else {
        "T3 Code"
    }
}

pub fn speech_description() -> &'static str {
    if configured() {
        "Codex Voice streams microphone and system audio to OpenAI during recording. Local fallback is optional in Recording settings. T3 Code handles imports and manual retranscription."
    } else {
        "T3 Code transcribes audio locally. Keep it running during calls."
    }
}

pub struct SpeechEngine {
    ready: AtomicBool,
}

pub fn catalog() -> Vec<ModelInfo> {
    vec![ModelInfo {
        name: speech_model().into(),
        path: PathBuf::new(),
        size_mb: 0,
        accuracy: String::new(),
        speed: String::new(),
        status: ModelStatus::Available,
        description: speech_description().into(),
    }]
}

impl SpeechEngine {
    pub fn new_with_models_dir(_: Option<PathBuf>) -> Result<Self> {
        Ok(Self {
            ready: AtomicBool::new(false),
        })
    }

    pub async fn discover_models(&self) -> Result<Vec<ModelInfo>> {
        Ok(catalog())
    }

    pub async fn load_model(&self, _: &str) -> Result<()> {
        if !configured() {
            t3::check().await?;
        }
        self.ready.store(true, Ordering::Release);
        Ok(())
    }

    pub async fn is_model_loaded(&self) -> bool {
        self.ready.load(Ordering::Acquire)
    }

    pub async fn get_current_model(&self) -> Option<String> {
        self.is_model_loaded().await.then(|| speech_model().into())
    }

    /// Nothing is held in memory. Clearing `ready` here would make a call that
    /// starts as another one finishes skip speech.
    pub async fn unload_model(&self) -> bool {
        true
    }

    /// Transcribe 16 kHz mono speech. A `preview` is skipped, with empty text,
    /// when T3 Code has to cover and is busy.
    pub async fn transcribe(
        &self,
        samples: &[f32],
        language: Option<String>,
        preview: bool,
    ) -> Result<String> {
        // A final VAD frame under 100 ms can produce invented words on fallback.
        if samples.len() < 1_600 {
            return Ok(String::new());
        }
        let language = language.as_deref().filter(|l| *l != "auto");
        t3::transcribe(samples, language, preview).await
    }

    pub async fn get_models_directory(&self) -> PathBuf {
        super::models::get_models_directory().unwrap_or_default()
    }

    pub async fn download_model(&self, _: &str, _: Option<Box<dyn Fn(u8) + Send>>) -> Result<()> {
        bail!("There is no voice model to download")
    }

    pub async fn cancel_download(&self, _: &str) -> Result<()> {
        bail!("There is no voice model to download")
    }

    pub async fn delete_model(&self, _: &str) -> Result<String> {
        bail!("There is no voice model to delete")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn ignores_short_frames_even_during_local_fallback() {
        let engine = SpeechEngine::new_with_models_dir(None).unwrap();
        for preview in [true, false] {
            let result = engine.transcribe(&[0.0; 512], None, preview).await;
            assert_eq!(result.unwrap(), "");
        }
    }
}
