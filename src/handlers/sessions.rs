//! Trino server session inspection and query cancellation/termination
//! (`list_server_sessions`, `cancel_server_session`, and
//! `terminate_server_session`).
//!
//! Trino queries are stateless HTTP executions tracked in
//! `system.runtime.queries` and terminated via `system.runtime.kill_query`.

use std::collections::HashSet;

use serde_json::{json, Value};

use crate::client::Client;
use crate::error::PluginError;
use crate::models::{inner_params, ConnectionParams, ServerSession};
use crate::rpc::{error_response, ok_response};

/// Active (non-finished, non-failed) Trino queries from `system.runtime.queries`.
pub(crate) const LIST_SESSIONS_SQL: &str = r#"
SELECT
    query_id,
    COALESCE("user", ''),
    source,
    state,
    CAST(
        GREATEST(
            0,
            date_diff('millisecond', COALESCE(started, created), current_timestamp)
        ) AS BIGINT
    ) AS duration_ms,
    query
FROM system.runtime.queries
WHERE state NOT IN ('FINISHED', 'FAILED')
ORDER BY duration_ms DESC NULLS LAST, query_id ASC
"#;

/// Strictly validate a Trino `query_id`: 1–128 ASCII alphanumeric, `_`, or `-`
/// characters (e.g. `20261219_154500_00001_abcde`).
pub(crate) fn parse_trino_query_id(session_id: &str) -> Result<String, PluginError> {
    let trimmed = session_id.trim();
    if trimmed.is_empty()
        || trimmed.len() > 128
        || !trimmed
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    {
        return Err(PluginError::invalid_params(format!(
            "Invalid Trino query ID: '{session_id}'"
        )));
    }
    Ok(trimmed.to_string())
}

/// Build `CALL system.runtime.kill_query(...)` for a strictly validated Trino
/// `query_id`.
pub(crate) fn build_kill_query_sql(validated_query_id: &str, message: &str) -> String {
    let escaped_msg = message.replace('\'', "''");
    format!(
        "CALL system.runtime.kill_query(query_id => '{validated_query_id}', message => '{escaped_msg}')"
    )
}

fn is_terminal_state(state: Option<&str>) -> bool {
    state.is_some_and(|s| {
        let upper = s.trim().to_ascii_uppercase();
        matches!(upper.as_str(), "FINISHED" | "FAILED")
    })
}

pub(crate) fn command_for_state(state: Option<&str>) -> Option<String> {
    if is_terminal_state(state) {
        None
    } else {
        Some("Query".to_string())
    }
}

fn cell_opt_string(value: Option<&Value>) -> Option<String> {
    let raw = match value? {
        Value::Null => return None,
        Value::String(s) => s.as_str(),
        _ => return None,
    };
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_string())
    }
}

fn cell_opt_u64(value: Option<&Value>) -> Option<u64> {
    match value? {
        Value::Number(n) => n
            .as_u64()
            .or_else(|| n.as_i64().and_then(|v| u64::try_from(v).ok())),
        Value::String(s) => s.trim().parse::<u64>().ok(),
        _ => None,
    }
}

/// Filter out the observer query (`observer_query_id`) and mark sibling
/// in-flight queries owned by this plugin process (`current_query_ids`) as
/// `is_current: true`.
pub(crate) fn finalize_sessions(
    sessions: Vec<ServerSession>,
    observer_query_id: Option<&str>,
    current_query_ids: &[String],
) -> Vec<ServerSession> {
    let observer = observer_query_id.map(str::trim);
    let current: HashSet<_> = current_query_ids.iter().map(|id| id.trim()).collect();
    sessions
        .into_iter()
        .filter(|s| observer.is_none_or(|obs| s.id != obs))
        .map(|mut s| {
            s.is_current = current.contains(s.id.as_str());
            s
        })
        .collect()
}

fn require_target_session_id(request_params: &Value) -> Result<String, PluginError> {
    let raw = request_params
        .get("session_id")
        .or_else(|| request_params.get("sessionId"))
        .and_then(Value::as_str)
        .ok_or_else(|| PluginError::invalid_params("missing required parameter 'session_id'"))?;
    parse_trino_query_id(raw)
}

fn connect_for_sessions(request_params: &Value) -> Result<Client, PluginError> {
    // Do not call `handlers::connect_client` here: for cancel/terminate RPCs,
    // `request_params["session_id"]` is the target Trino query ID, not a host
    // session property bucket.
    Client::connect(ConnectionParams::from_value(inner_params(request_params))?)
}

pub fn list_server_sessions(id: Value, request_params: &Value) -> Value {
    let mut client = match connect_for_sessions(request_params) {
        Ok(client) => client,
        Err(error) => return error_response(id, error.code, &error.message),
    };

    // Keep IDs for siblings that finish during discovery, and include those
    // that start while the coordinator is processing the listing.
    let mut current_query_ids = client.active_query_ids();
    let result = match client.run_query(LIST_SESSIONS_SQL) {
        Ok(result) => result,
        Err(error) => return error_response(id, error.code, &error.message),
    };

    current_query_ids.extend(client.active_query_ids());
    let observer_id = result.query_id.clone();
    let raw_sessions: Vec<ServerSession> = result
        .rows
        .iter()
        .filter_map(|row| {
            let cells = row.as_array()?;
            let session_id = cell_opt_string(cells.first())?;
            let user = cell_opt_string(cells.get(1)).unwrap_or_default();
            let host = cell_opt_string(cells.get(2));
            let state = cell_opt_string(cells.get(3));
            let duration_ms = cell_opt_u64(cells.get(4));
            let raw_query = cell_opt_string(cells.get(5));
            let query = if is_terminal_state(state.as_deref()) {
                None
            } else {
                raw_query
            };
            let command = command_for_state(state.as_deref());

            Some(ServerSession {
                id: session_id,
                user,
                host,
                database: None,
                command,
                duration_ms,
                state,
                query,
                is_current: false,
            })
        })
        .collect();

    let sessions = finalize_sessions(raw_sessions, observer_id.as_deref(), &current_query_ids);
    let json_rows: Vec<Value> = sessions.iter().map(ServerSession::to_json).collect();
    ok_response(id, Value::Array(json_rows))
}

fn kill_session_query(id: Value, request_params: &Value, reason: &str) -> Value {
    let query_id = match require_target_session_id(request_params) {
        Ok(query_id) => query_id,
        Err(error) => return error_response(id, error.code, &error.message),
    };
    let mut client = match connect_for_sessions(request_params) {
        Ok(client) => client,
        Err(error) => return error_response(id, error.code, &error.message),
    };
    let sql = build_kill_query_sql(&query_id, reason);
    match client.run_query(&sql) {
        Ok(_) => ok_response(id, json!(null)),
        Err(error) => error_response(id, error.code, &error.message),
    }
}

pub fn cancel_server_session(id: Value, request_params: &Value) -> Value {
    kill_session_query(id, request_params, "Cancelled from Tabularis")
}

pub fn terminate_server_session(id: Value, request_params: &Value) -> Value {
    kill_session_query(id, request_params, "Terminated from Tabularis")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rpc::handle_line;

    fn sample_session(id: &str) -> ServerSession {
        ServerSession {
            id: id.to_string(),
            user: "alice".to_string(),
            host: Some("Tabularis".to_string()),
            database: None,
            command: Some("Query".to_string()),
            duration_ms: Some(420),
            state: Some("RUNNING".to_string()),
            query: Some("SELECT 1".to_string()),
            is_current: false,
        }
    }

    #[test]
    fn parses_valid_trino_query_ids() {
        assert_eq!(
            parse_trino_query_id("20261219_154500_00001_abcde").unwrap(),
            "20261219_154500_00001_abcde"
        );
        assert_eq!(
            parse_trino_query_id("  20261219-001_xyz  ").unwrap(),
            "20261219-001_xyz"
        );
    }

    #[test]
    fn rejects_invalid_or_injected_trino_query_ids() {
        for bad in [
            "",
            "   ",
            "20261219_00001'; DROP TABLE x;--",
            "query id with spaces",
            &"a".repeat(129),
        ] {
            assert!(
                parse_trino_query_id(bad).is_err(),
                "expected error for {bad:?}"
            );
        }
    }

    #[test]
    fn builds_kill_query_sql() {
        assert_eq!(
            build_kill_query_sql("20261219_154500_00001_abcde", "Cancelled from Tabularis"),
            "CALL system.runtime.kill_query(query_id => '20261219_154500_00001_abcde', message => 'Cancelled from Tabularis')"
        );
    }

    #[test]
    fn command_for_state_marks_active_and_clears_terminal() {
        assert_eq!(
            command_for_state(Some("RUNNING")),
            Some("Query".to_string())
        );
        assert_eq!(command_for_state(Some("QUEUED")), Some("Query".to_string()));
        assert_eq!(command_for_state(Some("FINISHED")), None);
        assert_eq!(command_for_state(Some("FAILED")), None);
    }

    #[test]
    fn finalize_sessions_excludes_observer_and_marks_current_queries() {
        let sessions = vec![
            sample_session("20261219_00001_observer"),
            sample_session("20261219_00002_sibling"),
            sample_session("20261219_00003_external"),
        ];
        let current = vec![
            "20261219_00001_observer".to_string(),
            "20261219_00002_sibling".to_string(),
        ];
        let out = finalize_sessions(sessions, Some("20261219_00001_observer"), &current);
        assert_eq!(out.len(), 2);
        assert_eq!(out[0].id, "20261219_00002_sibling");
        assert!(out[0].is_current);
        assert_eq!(out[1].id, "20261219_00003_external");
        assert!(!out[1].is_current);
    }

    #[test]
    fn manifest_declares_server_sessions_capability() {
        let manifest: Value =
            serde_json::from_str(include_str!("../../.tabularium")).expect("valid .tabularium");
        assert_eq!(manifest["capabilities"]["server_sessions"], json!(true));
    }

    #[test]
    fn cancel_and_terminate_reject_invalid_query_ids_before_connecting() {
        for (id, method) in [
            (70, "cancel_server_session"),
            (71, "terminate_server_session"),
        ] {
            let req = json!({
                "jsonrpc": "2.0",
                "id": id,
                "method": method,
                "params": {
                    "params": { "host": "127.0.0.1", "port": 8080 },
                    "session_id": "bad'id;--"
                }
            });
            let resp = handle_line(&req.to_string()).expect("session validation error response");
            assert_eq!(resp["id"], id);
            assert_eq!(resp["error"]["code"], -32602, "{resp}");
        }
    }
}
