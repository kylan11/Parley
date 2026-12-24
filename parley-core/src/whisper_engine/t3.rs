use super::{ModelInfo, ModelStatus};
use anyhow::{bail, Result};
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::io::AsyncWriteExt;
use tokio::process::Command;

pub const PROVIDER: &str = "T3 Code";

pub struct T3Speech {
    ready: AtomicBool,
}

pub fn catalog() -> Vec<ModelInfo> {
    vec![ModelInfo {
        name: PROVIDER.into(),
        path: "/usr/bin/t3-transcribe".into(),
        size_mb: 0,
        accuracy: String::new(),
        speed: String::new(),
        status: ModelStatus::Available,
        description: "Uses the local voice model selected in T3 Code.".into(),
    }]
}

async fn speech(args: &[&str], samples: &[f32]) -> Result<String> {
    let mut child = Command::new("/usr/bin/t3-transcribe")
        .args(args)
        .env_remove("LD_LIBRARY_PATH")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    let pcm: Vec<u8> = samples
        .iter()
        .flat_map(|x| ((x.clamp(-1.0, 1.0) * 32767.0) as i16).to_le_bytes())
        .collect();
    child.stdin.take().unwrap().write_all(&pcm).await?;
    let output = child.wait_with_output().await?;
    if !output.status.success() {
        bail!(
            "T3 Code: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        );
    }
    Ok(String::from_utf8(output.stdout)?.trim().to_owned())
}

impl T3Speech {
    pub fn new_with_models_dir(_: Option<PathBuf>) -> Result<Self> {
        Ok(Self {
            ready: AtomicBool::new(false),
        })
    }

    pub async fn discover_models(&self) -> Result<Vec<ModelInfo>> {
        Ok(catalog())
    }

    pub async fn load_model(&self, _: &str) -> Result<()> {
        let model = speech(&["--check"], &[]).await?;
        log::info!("T3 Code speech ready ({model})");
        self.ready.store(true, Ordering::Release);
        Ok(())
    }

    pub async fn is_model_loaded(&self) -> bool {
        self.ready.load(Ordering::Acquire)
    }

    pub async fn get_current_model(&self) -> Option<String> {
        self.is_model_loaded().await.then(|| PROVIDER.into())
    }

    /// T3 Code owns the model. Clearing `ready` here would make a call that
    /// starts as another one finishes skip speech.
    pub async fn unload_model(&self) -> bool {
        true
    }

    pub async fn transcribe(
        &self,
        samples: &[f32],
        language: Option<String>,
        preview: bool,
    ) -> Result<String> {
        let mut args = vec!["--pcm", "-l", language.as_deref().unwrap_or("auto")];
        if preview {
            args.push("--preview");
        }
        speech(&args, samples).await
    }

    pub async fn get_models_directory(&self) -> PathBuf {
        super::models::get_models_directory().unwrap_or_default()
    }

    pub async fn download_model(&self, _: &str, _: Option<Box<dyn Fn(u8) + Send>>) -> Result<()> {
        bail!("Manage voice models in T3 Code")
    }

    pub async fn cancel_download(&self, _: &str) -> Result<()> {
        bail!("Manage voice models in T3 Code")
    }

    pub async fn delete_model(&self, _: &str) -> Result<String> {
        bail!("Manage voice models in T3 Code")
    }
}
