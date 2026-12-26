use crate::events::{EventSinkExt, SharedEventSink};
use crate::whisper_engine::{ModelInfo, WhisperEngine};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

// Global whisper engine
pub static WHISPER_ENGINE: Mutex<Option<Arc<WhisperEngine>>> = Mutex::new(None);

// Global models directory path (set during app initialization)
static MODELS_DIR: Mutex<Option<PathBuf>> = Mutex::new(None);

/// Initialize the models directory path using app_data_dir
/// This should be called during app setup before whisper_init
pub fn set_models_directory() {
    let app_data_dir = crate::paths::app_data_dir().expect("Failed to get app data dir");

    let models_dir = app_data_dir.join("models");

    // Create directory if it doesn't exist
    if !models_dir.exists() {
        if let Err(e) = std::fs::create_dir_all(&models_dir) {
            log::error!("Failed to create models directory: {}", e);
            return;
        }
    }

    log::info!("Models directory set to: {}", models_dir.display());

    let mut guard = MODELS_DIR.lock().unwrap();
    *guard = Some(models_dir);
}

/// Get the configured models directory
pub fn get_models_directory() -> Option<PathBuf> {
    MODELS_DIR.lock().unwrap().clone()
}

pub async fn whisper_init() -> Result<(), String> {
    let mut guard = WHISPER_ENGINE.lock().unwrap();
    if guard.is_some() {
        return Ok(());
    }

    let models_dir = get_models_directory();
    let engine = WhisperEngine::new_with_models_dir(models_dir)
        .map_err(|e| format!("Failed to initialize whisper engine: {}", e))?;
    *guard = Some(Arc::new(engine));
    Ok(())
}

pub async fn whisper_get_available_models() -> Result<Vec<ModelInfo>, String> {
    let engine = {
        let guard = WHISPER_ENGINE.lock().unwrap();
        guard.as_ref().cloned()
    };

    if let Some(engine) = engine {
        engine
            .discover_models()
            .await
            .map_err(|e| format!("Failed to discover models: {}", e))
    } else {
        // Fallback: scan models directory directly without initialized engine
        log::info!("Whisper engine not initialized, scanning models directory directly");
        discover_models_standalone()
    }
}

pub fn discover_models_standalone() -> Result<Vec<ModelInfo>, String> {
    Ok(super::speech::catalog())
}

pub async fn whisper_has_available_models() -> Result<bool, String> {
    let engine = {
        let guard = WHISPER_ENGINE.lock().unwrap();
        guard.as_ref().cloned()
    };

    if let Some(engine) = engine {
        let models = engine
            .discover_models()
            .await
            .map_err(|e| format!("Failed to discover models: {}", e))?;

        // Check if at least one model is available
        let available_models: Vec<_> = models
            .iter()
            .filter(|model| matches!(model.status, crate::whisper_engine::ModelStatus::Available))
            .collect();

        Ok(!available_models.is_empty())
    } else {
        Ok(false)
    }
}

pub async fn whisper_validate_model_ready_with_config(
    _pool: Option<&sqlx::SqlitePool>,
) -> Result<String, String> {
    let engine = WHISPER_ENGINE.lock().unwrap().clone().ok_or("Speech engine not initialized")?;
    engine.load_model(super::speech_model()).await.map_err(|e| e.to_string())?;
    Ok(super::speech_model().into())
}

pub async fn whisper_get_models_directory() -> Result<String, String> {
    let engine = {
        let guard = WHISPER_ENGINE.lock().unwrap();
        guard.as_ref().cloned()
    };

    if let Some(engine) = engine {
        let path = engine.get_models_directory().await;
        Ok(path.to_string_lossy().to_string())
    } else {
        Err("Whisper engine not initialized".to_string())
    }
}

/// Download `model_name`, reporting progress through `sink` via
/// `model-download-progress` / `model-download-complete` /
/// `model-download-error`.
pub async fn download_model_with_progress(
    sink: SharedEventSink,
    model_name: String,
) -> Result<(), String> {
    let engine = {
        let guard = WHISPER_ENGINE.lock().unwrap();
        guard.as_ref().cloned()
    };

    let Some(engine) = engine else {
        return Err("Whisper engine not initialized".to_string());
    };

    // Create progress callback that emits events
    let progress_sink = sink.clone();
    let model_name_clone = model_name.clone();

    let progress_callback = Box::new(move |progress: u8| {
        log::info!("Download progress for {}: {}%", model_name_clone, progress);

        // Emit download progress event
        if let Err(e) = progress_sink.emit_event(
            "model-download-progress",
            &serde_json::json!({
                "modelName": model_name_clone,
                "progress": progress
            }),
        ) {
            log::error!("Failed to emit download progress event: {}", e);
        }
    });

    let result = engine
        .download_model(&model_name, Some(progress_callback))
        .await;

    match result {
        Ok(()) => {
            // Emit completion event
            if let Err(e) = sink.emit_event(
                "model-download-complete",
                &serde_json::json!({
                    "modelName": model_name
                }),
            ) {
                log::error!("Failed to emit download complete event: {}", e);
            }
            Ok(())
        }
        Err(e) => {
            // Emit error event
            if let Err(emit_e) = sink.emit_event(
                "model-download-error",
                &serde_json::json!({
                    "modelName": model_name,
                    "error": e.to_string()
                }),
            ) {
                log::error!("Failed to emit download error event: {}", emit_e);
            }
            Err(format!("Failed to download model: {}", e))
        }
    }
}

pub async fn whisper_cancel_download(model_name: String) -> Result<(), String> {
    let engine = {
        let guard = WHISPER_ENGINE.lock().unwrap();
        guard.as_ref().cloned()
    };

    if let Some(engine) = engine {
        engine
            .cancel_download(&model_name)
            .await
            .map_err(|e| format!("Failed to cancel download: {}", e))
    } else {
        Err("Whisper engine not initialized".to_string())
    }
}

pub async fn whisper_delete_corrupted_model(model_name: String) -> Result<String, String> {
    let engine = {
        let guard = WHISPER_ENGINE.lock().unwrap();
        guard.as_ref().cloned()
    };

    if let Some(engine) = engine {
        engine
            .delete_model(&model_name)
            .await
            .map_err(|e| format!("Failed to delete model: {}", e))
    } else {
        Err("Whisper engine not initialized".to_string())
    }
}

/// Open the models folder in the system file explorer
pub fn open_models_folder_path() -> Result<String, String> {
    let models_dir =
        get_models_directory().ok_or_else(|| "Models directory not initialized".to_string())?;

    // Ensure directory exists before trying to open it
    if !models_dir.exists() {
        std::fs::create_dir_all(&models_dir)
            .map_err(|e| format!("Failed to create directory: {}", e))?;
    }

    let folder_path = models_dir.to_string_lossy().to_string();

    std::process::Command::new("xdg-open")
        .arg(&folder_path)
        .spawn()
        .map_err(|e| format!("Failed to open folder: {}", e))?;

    log::info!("Opened models folder: {}", folder_path);
    Ok(folder_path)
}
