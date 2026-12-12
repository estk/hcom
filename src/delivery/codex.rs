//! Codex turns that end without a Stop hook.
//!
//! Codex skips Stop when a turn dies, for example on a usage limit. The row then
//! stays `active` and the delivery gate holds every later message. A quiet
//! screen does not prove that Codex is idle, but its rollout log records the end
//! of every turn.

use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::time::Duration;

use serde_json::Value;

use crate::db::HcomDb;
use crate::instance_lifecycle::{StatusUpdate, set_status};
use crate::log::log_info;
use crate::shared::{ST_ACTIVE, ST_LISTENING};

/// How much of the rollout's end to search for the last turn event.
const TAIL_BYTES: u64 = 256 * 1024;

/// How long the rollout must be quiet, so a turn that is just starting has
/// logged its `task_started`.
const SETTLE: Duration = Duration::from_secs(2);

/// Return an `active` Codex to `listening` once its rollout shows that the turn
/// ended. Returns whether it did.
pub(super) fn recover_ended_turn(db: &HcomDb, name: &str) -> bool {
    let Ok(Some(row)) = db.get_instance_full(name) else {
        return false;
    };
    if row.status != ST_ACTIVE {
        return false;
    }
    let Some(event) = last_turn_event(&row.transcript_path) else {
        return false;
    };
    let ended_at = event["timestamp"]
        .as_str()
        .and_then(|ts| chrono::DateTime::parse_from_rfc3339(ts).ok())
        .map_or(0, |ts| ts.timestamp());
    let turn = &event["payload"];
    // A status set after the turn ended belongs to a newer prompt.
    if turn["type"] == "task_started" || ended_at < row.status_time {
        return false;
    }

    let context = end_context(turn);
    let detail = turn["error"]["message"].as_str().unwrap_or("");
    set_status(
        db,
        name,
        ST_LISTENING,
        &context,
        StatusUpdate {
            detail,
            ..Default::default()
        },
    );
    log_info(
        "native",
        "delivery.codex_turn_ended",
        &format!("Codex turn for {name} ended without a Stop hook: '{context}'"),
    );
    true
}

/// Status context for a `task_complete` or `turn_aborted` event.
fn end_context(turn: &Value) -> String {
    if turn["type"] == "turn_aborted" {
        return "interrupted".into();
    }
    if turn["error"].is_null() {
        return String::new();
    }
    // Codex logs a plain error kind as a string and one with data as an object.
    let info = &turn["error"]["codex_error_info"];
    let kind = info
        .as_str()
        .or_else(|| info.as_object()?.keys().next().map(String::as_str));
    format!("failure:{}", kind.unwrap_or("error"))
}

/// The last turn start or end in a settled rollout.
fn last_turn_event(rollout: &str) -> Option<Value> {
    let mut file = File::open(rollout).ok()?;
    let meta = file.metadata().ok()?;
    if meta.modified().ok()?.elapsed().ok()? < SETTLE {
        return None;
    }
    file.seek(SeekFrom::Start(meta.len().saturating_sub(TAIL_BYTES)))
        .ok()?;
    let mut tail = Vec::new();
    file.read_to_end(&mut tail).ok()?;
    let tail = String::from_utf8_lossy(&tail);
    if !tail.ends_with('\n') {
        return None;
    }
    tail.lines()
        .rev()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .find(|event| {
            event["type"] == "event_msg"
                && matches!(
                    event["payload"]["type"].as_str(),
                    Some("task_started" | "task_complete" | "turn_aborted")
                )
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    const STARTED: &str = r#"{"timestamp":"2026-12-12T09:14:31.945Z","type":"event_msg","payload":{"type":"task_started","turn_id":"t1"}}"#;
    const TOKENS: &str = r#"{"timestamp":"2026-12-12T09:14:34.315Z","type":"event_msg","payload":{"type":"token_count"}}"#;
    const LIMITED: &str = r#"{"timestamp":"2026-12-12T09:14:34.323Z","type":"event_msg","payload":{"type":"task_complete","turn_id":"t1","last_agent_message":null,"error":{"message":"You've hit your usage limit.","codex_error_info":"usage_limit_exceeded"}}}"#;
    const DISCONNECTED: &str = r#"{"timestamp":"2026-12-12T09:14:34.323Z","type":"event_msg","payload":{"type":"task_complete","error":{"message":"gone","codex_error_info":{"response_stream_disconnected":{"http_status_code":null}}}}}"#;
    const ABORTED: &str = r#"{"timestamp":"2026-12-12T09:14:34.323Z","type":"event_msg","payload":{"type":"turn_aborted","reason":"interrupted"}}"#;
    /// 09:14:33Z, when the message was delivered into the turn.
    const DELIVERED_AT: i64 = 1_797_066_873;

    /// An active Codex whose rollout holds `log`, last written `quiet` ago.
    fn active_codex(log: &str, quiet: Duration, status_time: i64) -> (tempfile::TempDir, HcomDb) {
        crate::config::Config::init();
        let dir = tempfile::tempdir().unwrap();
        let rollout = dir.path().join("rollout.jsonl");
        let mut file = File::create(&rollout).unwrap();
        file.write_all(log.as_bytes()).unwrap();
        file.set_modified(std::time::SystemTime::now() - quiet)
            .unwrap();
        let db = HcomDb::open_raw(&dir.path().join("test.db")).unwrap();
        db.init_db().unwrap();
        db.conn()
            .execute(
                "INSERT INTO instances (name, tool, status, status_context, status_time, created_at, transcript_path)
                 VALUES ('luna', 'codex', 'active', 'deliver:nova', ?1, 0, ?2)",
                rusqlite::params![status_time, rollout.to_string_lossy()],
            )
            .unwrap();
        (dir, db)
    }

    fn recovered_context(log: &str, quiet: Duration, status_time: i64) -> Option<String> {
        let (_dir, db) = active_codex(log, quiet, status_time);
        let recovered = recover_ended_turn(&db, "luna");
        assert_eq!(recovered, db.is_idle("luna"));
        let row = db.get_instance_full("luna").unwrap().unwrap();
        recovered.then_some(row.status_context)
    }

    fn lines(lines: &[&str]) -> String {
        lines.iter().map(|line| format!("{line}\n")).collect()
    }

    const QUIET: Duration = Duration::from_secs(5);

    #[test]
    fn a_turn_that_ended_without_a_stop_hook_returns_to_listening() {
        for (end, context) in [
            (LIMITED, "failure:usage_limit_exceeded"),
            (DISCONNECTED, "failure:response_stream_disconnected"),
            (ABORTED, "interrupted"),
        ] {
            let log = lines(&[STARTED, TOKENS, end, TOKENS]);
            assert_eq!(
                recovered_context(&log, QUIET, DELIVERED_AT).as_deref(),
                Some(context)
            );
        }
    }

    #[test]
    fn a_turn_that_may_still_be_running_stays_active() {
        let running = lines(&[STARTED, TOKENS]);
        let next_turn = lines(&[STARTED, LIMITED, STARTED]);
        let half_written = lines(&[STARTED, LIMITED]) + &STARTED[..40];
        for log in [&running, &next_turn, &half_written, &String::new()] {
            assert_eq!(recovered_context(log, QUIET, DELIVERED_AT), None, "{log}");
        }
        let ended = lines(&[STARTED, LIMITED]);
        // Codex wrote to the log a moment ago.
        assert_eq!(
            recovered_context(&ended, Duration::ZERO, DELIVERED_AT),
            None
        );
        // A later prompt made the agent active again after that turn ended.
        assert_eq!(recovered_context(&ended, QUIET, DELIVERED_AT + 60), None);
    }

    #[test]
    fn an_ended_turn_is_found_at_the_end_of_a_long_log() {
        let filler = format!("{TOKENS}\n").repeat(2 * TAIL_BYTES as usize / TOKENS.len());
        let log = lines(&[STARTED]) + &filler + &lines(&[LIMITED]);
        assert!(recovered_context(&log, QUIET, DELIVERED_AT).is_some());
    }
}
