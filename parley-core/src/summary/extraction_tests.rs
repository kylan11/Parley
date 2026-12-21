use crate::database::repositories::{
    action_item::{ActionItemsRepository as Items, ExtractionPass, NewActionItem},
    meeting::MeetingsRepository,
    summary::SummaryProcessesRepository as Summaries,
};
use crate::events::NullSink;
use crate::summary::transcript_action_items::extract_for_pass;
use serde_json::{json, Value};
use sqlx::{sqlite::SqlitePoolOptions, SqlitePool};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio::time::{timeout, Duration};

async fn meeting() -> (SqlitePool, ExtractionPass) {
    let db = SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await
        .unwrap();
    sqlx::migrate!("./migrations").run(&db).await.unwrap();
    MeetingsRepository::create_recording_meeting(&db, "m", "Standup", None)
        .await
        .unwrap();
    Summaries::create_or_reset_process(&db, "m").await.unwrap();
    let pass = ExtractionPass::new();
    let result = json!({"markdown": "Summary", "action_extraction": pass.pending()});
    Summaries::update_process_completed(&db, "m", result, 1, 0.1)
        .await
        .unwrap();
    (db, pass)
}

async fn status(db: &SqlitePool) -> Value {
    let row = Summaries::get_summary_data(db, "m").await.unwrap().unwrap();
    let result: Value = serde_json::from_str(&row.result.unwrap()).unwrap();
    result["action_extraction"].clone()
}

fn task(text: &str) -> NewActionItem {
    NewActionItem {
        text: text.into(),
        ..Default::default()
    }
}

#[tokio::test]
async fn stale_success_and_failure_cannot_touch_a_newer_pass() {
    let (db, stale) = meeting().await;
    sqlx::query(
        "UPDATE summary_processes SET result = json_set(result, '$.actions_pending', 'obsolete')",
    )
    .execute(&db)
    .await
    .unwrap();
    let latest = ExtractionPass::begin_retry(&db, "m").await.unwrap();
    let row = Summaries::get_summary_data(&db, "m")
        .await
        .unwrap()
        .unwrap();
    assert!(!row.result.unwrap().contains("actions_pending"));
    assert!(stale.fail(&db, "m").await.is_err());
    assert_eq!(status(&db).await, latest.pending());
    Items::replace_summary_items(&db, "m", &latest, &[task("Keep this")], true)
        .await
        .unwrap();
    assert!(Items::replace_summary_items(&db, "m", &stale, &[], true)
        .await
        .is_err());
    assert!(latest.fail(&db, "m").await.is_err());
    assert_eq!(
        Items::list_by_meeting(&db, "m").await.unwrap()[0].text,
        "Keep this"
    );
    let mut expected = latest.pending();
    expected["status"] = json!("completed");
    assert_eq!(status(&db).await, expected);
}

#[tokio::test]
async fn insert_failure_rolls_back_completion_and_preserves_prior_items() {
    let (db, old) = meeting().await;
    Items::replace_summary_items(&db, "m", &old, &[task("Original")], true)
        .await
        .unwrap();
    let new = ExtractionPass::begin_retry(&db, "m").await.unwrap();
    sqlx::query(
        "CREATE TRIGGER broken BEFORE INSERT ON action_items WHEN NEW.text = 'Broken'
                 BEGIN SELECT RAISE(ABORT, 'fixture failure'); END",
    )
    .execute(&db)
    .await
    .unwrap();
    let items = [task("First"), task("Broken")];
    assert!(Items::replace_summary_items(&db, "m", &new, &items, true)
        .await
        .is_err());
    assert_eq!(status(&db).await, new.pending());
    new.fail(&db, "m").await.unwrap();
    assert_eq!(status(&db).await["status"], "failed");
    let rows = Items::list_by_meeting(&db, "m").await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].text, "Original");
}

#[tokio::test]
async fn edit_keeps_current_pass_and_no_transcript_does_not_confirm_it() {
    let (db, pass) = meeting().await;
    let edit = json!({"markdown": "Edited", "action_extraction": {"status":"completed"}});
    Summaries::update_meeting_summary(&db, "m", &edit)
        .await
        .unwrap();
    assert_eq!(status(&db).await, pass.pending());
    assert!(
        extract_for_pass(&NullSink, &db, "m", "custom-openai", "fake", pass, None)
            .await
            .is_err()
    );
    assert_eq!(status(&db).await["status"], "failed");
}

// Exercise the real transport, windowing and parser without any model or credentials.
async fn windows(responses: &[&str]) -> (SqlitePool, Result<usize, String>) {
    let (db, pass) = meeting().await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}/v1", listener.local_addr().unwrap());
    sqlx::query(
        "INSERT INTO settings (id,provider,model,whisperModel,customOpenAIConfig)
                 VALUES ('1','custom-openai','fake','fake',?)",
    )
    .bind(json!({"endpoint":endpoint,"model":"fake"}).to_string())
    .execute(&db)
    .await
    .unwrap();
    for index in 0..responses.len() {
        sqlx::query("INSERT INTO transcripts (id,meeting_id,transcript,timestamp,sequence_id,audio_start_time)
                     VALUES (?, 'm', ?, '2026-01-01', ?, ?)")
            .bind(index.to_string()).bind(format!("I will ship the package. {}", "filler ".repeat(1200)))
            .bind(index as i64).bind(index as f64).execute(&db).await.unwrap();
    }
    let serve = async {
        for reply in responses {
            let (socket, _) = listener.accept().await.unwrap();
            let mut reader = BufReader::new(socket);
            let mut length = 0;
            loop {
                let mut line = String::new();
                assert!(reader.read_line(&mut line).await.unwrap() > 0);
                if line == "\r\n" {
                    break;
                }
                if let Some(size) = line.to_lowercase().strip_prefix("content-length:") {
                    length = size.trim().parse::<usize>().unwrap();
                }
            }
            let mut body = vec![0; length];
            reader.read_exact(&mut body).await.unwrap();
            let request: Value = serde_json::from_slice(&body).unwrap();
            assert!(request["messages"][0]["content"]
                .as_str()
                .unwrap()
                .starts_with("You extract concrete action items from a raw meeting transcript."));
            let data = json!({"choices":[{"message":{"content":reply}}]}).to_string();
            let response = format!("HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{data}", data.len());
            reader
                .get_mut()
                .write_all(response.as_bytes())
                .await
                .unwrap();
        }
    };
    let run = extract_for_pass(&NullSink, &db, "m", "custom-openai", "fake", pass, None);
    let (_, result) = timeout(Duration::from_secs(10), async { tokio::join!(serve, run) })
        .await
        .unwrap();
    (db, result)
}

#[tokio::test]
async fn a_valid_empty_result_completes_the_pass() {
    let (db, result) = windows(&["[]"]).await;
    assert_eq!(result.unwrap(), 0);
    assert_eq!(status(&db).await["status"], "completed");
}

#[tokio::test]
async fn a_bad_second_window_never_publishes_partial_items() {
    let valid = r#"[{"text":"Ship the package","quote":"I will ship the package."}]"#;
    let (db, result) = windows(&[valid]).await;
    assert_eq!(result.unwrap(), 1);
    assert_eq!(status(&db).await["status"], "completed");
    for invalid in ["malformed", r#"[{"assignee":"Someone"}]"#] {
        let (db, result) = windows(&[valid, invalid]).await;
        assert!(result.is_err());
        assert_eq!(status(&db).await["status"], "failed");
        assert!(Items::list_by_meeting(&db, "m").await.unwrap().is_empty());
    }
}
