//! The local voice model selected in T3 Code.

use anyhow::{bail, Result};
use std::process::Stdio;
use tokio::io::AsyncWriteExt;
use tokio::process::Command;

async fn run(args: &[&str], samples: &[f32]) -> Result<String> {
    let mut child = Command::new("/usr/bin/t3-transcribe")
        .args(args)
        .env_remove("LD_LIBRARY_PATH")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    child
        .stdin
        .take()
        .unwrap()
        .write_all(&super::pcm16(samples))
        .await?;
    let output = child.wait_with_output().await?;
    if !output.status.success() {
        bail!(
            "T3 Code: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        );
    }
    Ok(String::from_utf8(output.stdout)?.trim().to_owned())
}

/// The name of the model when T3 Code is ready to transcribe.
pub async fn check() -> Result<String> {
    run(&["--check"], &[]).await
}

/// A `preview` gives up when T3 Code is busy instead of waiting for its turn.
pub async fn transcribe(samples: &[f32], language: Option<&str>, preview: bool) -> Result<String> {
    let mut args = vec!["--pcm", "-l", language.unwrap_or("auto")];
    if preview {
        args.push("--preview");
    }
    run(&args, samples).await
}
