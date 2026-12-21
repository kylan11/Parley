//! Read only explicitly subscribed calendars from the local Caldir store.
use std::time::Duration;

use anyhow::{ensure, Context, Result};
use chrono::{DateTime, Local, Utc};
use serde::Deserialize;
use sqlx::SqlitePool;
use tokio::{process::Command, time::timeout};

use super::fetcher::OccurrenceForUpsert;
use super::models::{Attendee, CalendarSourceRow, ParsedEvent};
use super::{parser, refresh_source, repository::CalendarRepository};

pub(super) fn validate(slug: &str) -> Result<()> {
    ensure!(
        slug.starts_with(|c: char| c.is_ascii_alphanumeric())
            && slug
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_' | b'.')),
        "Expected caldir:// followed by one calendar slug"
    );
    Ok(())
}

pub(super) async fn fetch(
    slug: &str,
    from: DateTime<Utc>,
    to: DateTime<Utc>,
) -> Result<Vec<OccurrenceForUpsert>> {
    validate(slug)?;
    let home = dirs::home_dir().context("No home directory")?;
    ensure!(
        home.join("caldir")
            .join(slug)
            .join(".caldir/config.toml")
            .is_file(),
        "Local calendar unavailable"
    );

    // Caldir expands recurring events and exceptions, without contacting providers.
    let mut cmd = Command::new(home.join(".local/bin/caldir"));
    cmd.kill_on_drop(true)
        .args(["events", "--json", "--calendar", slug])
        .arg("--from")
        .arg(from.with_timezone(&Local).date_naive().to_string())
        .arg("--to")
        .arg(to.with_timezone(&Local).date_naive().to_string());
    let output = timeout(Duration::from_secs(10), cmd.output())
        .await
        .context("Caldir timed out")?
        .context("Could not run Caldir")?;
    ensure!(
        output.status.success(),
        "Caldir could not read local events"
    );
    parse(slug, &output.stdout).context("Invalid local calendar data")
}

#[derive(Deserialize)]
struct Event {
    calendar: String,
    uid: String,
    recurrence_id: Option<String>,
    start: String,
    end: String,
    title: Option<String>,
    description: Option<String>,
    location: Option<String>,
    url: Option<String>,
    organizer: Option<Attendee>,
    attendees: Vec<Attendee>,
    all_day: bool,
    status: String,
    availability: String,
    rsvp: Option<String>,
    visibility: Option<String>,
}

// A moved occurrence keeps its original start as its identity.
fn recurrence(value: &str) -> Result<DateTime<Utc>> {
    let (zone, raw) = match value.strip_prefix("TZID=").and_then(|v| v.split_once(':')) {
        Some((zone, raw)) => (Some(zone), raw),
        None => (None, value),
    };
    parser::apply_tz(parser::parse_naive_or_utc(raw)?, raw, zone)
}

fn parse(slug: &str, data: &[u8]) -> Result<Vec<OccurrenceForUpsert>> {
    let mut meetings = Vec::new();
    for event in serde_json::from_slice::<Vec<Event>>(data)? {
        ensure!(event.calendar == slug, "Unexpected calendar");
        if event.all_day
            || event.status != "confirmed"
            || event.availability == "free"
            || event.rsvp.as_deref() == Some("declined")
            || matches!(
                event.visibility.as_deref(),
                Some("private" | "confidential")
            )
            || event.attendees.is_empty()
        {
            continue;
        }
        let start_at = event.start.parse()?;
        let end_at = event.end.parse()?;
        let recurrence_id = event.recurrence_id.as_deref().map(recurrence).transpose()?;
        let organizer = event.organizer.unwrap_or_default();
        let mut attendees = event.attendees;
        for attendee in &mut attendees {
            attendee.is_organizer = organizer.email.is_some() && attendee.email == organizer.email;
            if let Some(status) = &mut attendee.status {
                *status = status.to_ascii_uppercase().replace('_', "-");
            }
        }
        let master = ParsedEvent {
            ics_uid: event.uid,
            recurrence_id,
            summary: event.title,
            description: event.description,
            location: event.location.or(event.url),
            organizer_name: organizer.name,
            organizer_email: organizer.email,
            start_at,
            end_at,
            is_all_day: false,
            attendees,
            rrule_block: None,
            raw_ics: String::new(),
        };
        meetings.push(OccurrenceForUpsert {
            master,
            start_at,
            end_at,
            recurrence_id,
        });
    }
    Ok(meetings)
}

pub async fn refresh_due(pool: &SqlitePool) -> Option<Vec<CalendarSourceRow>> {
    let sources = CalendarRepository::list_sources(pool).await.ok()?;
    let now = Utc::now();
    let mut changed = false;
    for source in sources {
        if !source.url.starts_with("caldir://") {
            continue;
        }
        if let Some(last) = source
            .last_fetched_at
            .and_then(|s| DateTime::parse_from_rfc3339(&s).ok())
        {
            if now.signed_duration_since(last) < chrono::Duration::minutes(3) {
                continue;
            }
        }
        if refresh_source(pool, &source.id).await.is_err() {
            log::warn!("Failed to refresh a local calendar, see Settings > Calendar");
        }
        changed = true;
    }
    if changed {
        CalendarRepository::list_sources(pool).await.ok()
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn one_local_calendar_only() {
        assert!(validate("work-calendar_1").is_ok());
        for slug in ["", "..", "../work", "--help", "work,home", "work/*"] {
            assert!(validate(slug).is_err());
        }
    }

    #[test]
    fn keeps_original_slot_when_rescheduled() {
        let data = json!([{
            "calendar": "work", "uid": "sync", "title": "Weekly",
            "recurrence_id": "TZID=Europe/Rome:20261214T100000",
            "start": "2026-12-14T11:00:00+01:00", "end": "2026-12-14T11:30:00+01:00",
            "all_day": false, "status": "confirmed", "availability": "busy",
            "attendees": [{"email": "guest@example.org", "status": "accepted"}]
        }]);
        let bytes = serde_json::to_vec(&data).unwrap();
        assert!(parse("home", &bytes).is_err());
        let meetings = parse("work", &bytes).unwrap();
        assert_eq!(meetings.len(), 1);
        assert_eq!(
            meetings[0].recurrence_id,
            Some(recurrence("20261214T090000Z").unwrap())
        );
        assert_eq!(
            meetings[0].start_at,
            recurrence("20261214T100000Z").unwrap()
        );

        for (key, value) in [
            ("visibility", json!("private")),
            ("visibility", json!("confidential")),
            ("rsvp", json!("declined")),
            ("all_day", json!(true)),
            ("availability", json!("free")),
            ("status", json!("cancelled")),
            ("attendees", json!([])),
        ] {
            let mut excluded = data.clone();
            excluded[0][key] = value;
            assert!(parse("work", &serde_json::to_vec(&excluded).unwrap())
                .unwrap()
                .is_empty());
        }
    }
}
