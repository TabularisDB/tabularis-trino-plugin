//! End-to-end mock-coordinator tests for Trino server session RPCs
//! (`list_server_sessions`, `cancel_server_session`, `terminate_server_session`).

#![allow(dead_code)]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Barrier, Mutex};
use std::thread;

use serde_json::{json, Value};

#[path = "../src/auth.rs"]
mod auth;
#[path = "../src/client.rs"]
mod client;
#[path = "../src/error.rs"]
mod error;
#[path = "../src/handlers/mod.rs"]
mod handlers;
#[path = "../src/models.rs"]
mod models;
#[path = "../src/rpc.rs"]
mod rpc;

fn read_http_request(stream: &mut TcpStream) -> (String, String, String) {
    let mut reader = BufReader::new(stream.try_clone().unwrap());
    let mut request_line = String::new();
    reader.read_line(&mut request_line).unwrap();
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or("").to_string();
    let path = parts.next().unwrap_or("").to_string();

    let mut content_length = 0usize;
    loop {
        let mut line = String::new();
        reader.read_line(&mut line).unwrap();
        if line == "\r\n" || line == "\n" || line.is_empty() {
            break;
        }
        if let Some((name, val)) = line.split_once(':') {
            if name.eq_ignore_ascii_case("content-length") {
                content_length = val.trim().parse().unwrap_or(0);
            }
        }
    }

    let mut body = vec![0u8; content_length];
    if content_length > 0 {
        reader.read_exact(&mut body).unwrap();
    }
    (method, path, String::from_utf8_lossy(&body).to_string())
}

fn write_json_response(stream: &mut TcpStream, body: &Value) {
    let payload = body.to_string();
    let response = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        payload.len(),
        payload
    );
    stream.write_all(response.as_bytes()).unwrap();
    stream.flush().unwrap();
}

#[test]
fn list_cancel_and_terminate_server_sessions_round_trip_against_mock_coordinator() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let recorded_sql: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let recorded_sql_server = recorded_sql.clone();

    let in_flight_ready = Arc::new(Barrier::new(2));
    let in_flight_release = Arc::new(Barrier::new(2));
    let ready_server = in_flight_ready.clone();
    let release_server = in_flight_release.clone();

    let server = thread::spawn(move || {
        // Expect 5 HTTP requests:
        // 1) POST /v1/statement (slow sibling query -> returns nextUri)
        // 2) GET /v1/statement/sibling/2 (waits on barrier while list_server_sessions runs)
        // 3) POST /v1/statement (list_server_sessions)
        // 4) POST /v1/statement (cancel_server_session -> CALL system.runtime.kill_query)
        // 5) POST /v1/statement (terminate_server_session -> CALL system.runtime.kill_query)
        let mut handles = Vec::new();
        for _ in 0..5 {
            let (mut stream, _) = listener.accept().unwrap();
            let recorded = recorded_sql_server.clone();
            let ready = ready_server.clone();
            let release = release_server.clone();
            let base = format!("http://{addr}");
            handles.push(thread::spawn(move || {
                let (method, path, body) = read_http_request(&mut stream);
                if method == "POST" && path == "/v1/statement" {
                    recorded.lock().unwrap().push(body.clone());
                    if body.contains("SELECT 'slow'") {
                        write_json_response(
                            &mut stream,
                            &json!({
                                "id": "20261219_154500_00001_sibling",
                                "nextUri": format!("{base}/v1/statement/sibling/2"),
                                "stats": { "state": "RUNNING" }
                            }),
                        );
                    } else if body.contains("system.runtime.queries") {
                        write_json_response(
                            &mut stream,
                            &json!({
                                "id": "20261219_154500_00002_observer",
                                "columns": [
                                    {"name": "query_id", "type": "varchar"},
                                    {"name": "user", "type": "varchar"},
                                    {"name": "source", "type": "varchar"},
                                    {"name": "state", "type": "varchar"},
                                    {"name": "duration_ms", "type": "bigint"},
                                    {"name": "query", "type": "varchar"}
                                ],
                                "data": [
                                    ["20261219_154500_00002_observer", "alice", "Tabularis", "RUNNING", 5, "SELECT ... FROM system.runtime.queries"],
                                    ["20261219_154500_00001_sibling", "alice", "Tabularis", "RUNNING", 1250, "SELECT 'slow'"],
                                    ["20261219_154500_00003_external", "bob", "trino-cli", "QUEUED", "4500", "SELECT count(*) FROM orders"]
                                ],
                                "stats": { "state": "FINISHED" }
                            }),
                        );
                    } else if body.contains("system.runtime.kill_query") {
                        write_json_response(
                            &mut stream,
                            &json!({
                                "id": "20261219_154500_00004_kill",
                                "stats": { "state": "FINISHED" }
                            }),
                        );
                    } else {
                        panic!("unexpected SQL: {body}");
                    }
                } else if method == "GET" && path == "/v1/statement/sibling/2" {
                    ready.wait();
                    release.wait();
                    write_json_response(
                        &mut stream,
                        &json!({
                            "id": "20261219_154500_00001_sibling",
                            "columns": [{"name": "_col0", "type": "varchar"}],
                            "data": [["slow"]],
                            "stats": { "state": "FINISHED" }
                        }),
                    );
                } else {
                    panic!("unexpected HTTP request: {method} {path}");
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
    });

    let conn_params = json!({
        "driver": "trino",
        "host": "127.0.0.1",
        "port": addr.port(),
        "username": "alice",
        "ssl_mode": "disable"
    });

    // Launch a sibling query in flight so its query_id is registered as active.
    let sibling_params = conn_params.clone();
    let sibling = thread::spawn(move || {
        let req = json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "execute_query",
            "params": {
                "params": sibling_params,
                "query": "SELECT 'slow'"
            }
        });
        let resp = rpc::handle_line(&req.to_string());
        assert!(resp.get("result").is_some(), "sibling failed: {resp}");
    });

    in_flight_ready.wait();

    // List sessions while sibling is in flight.
    let list_req = json!({
        "jsonrpc": "2.0",
        "id": 2,
        "method": "list_server_sessions",
        "params": { "params": conn_params }
    });
    let list_resp = rpc::handle_line(&list_req.to_string());
    let rows = list_resp["result"]
        .as_array()
        .expect("list_server_sessions result array");
    assert_eq!(rows.len(), 2, "observer query must be excluded: {rows:?}");

    assert_eq!(rows[0]["id"], "20261219_154500_00001_sibling");
    assert_eq!(rows[0]["user"], "alice");
    assert_eq!(rows[0]["host"], "Tabularis");
    assert_eq!(rows[0]["command"], "Query");
    assert_eq!(rows[0]["state"], "RUNNING");
    assert_eq!(rows[0]["duration_ms"], 1250);
    assert_eq!(rows[0]["query"], "SELECT 'slow'");
    assert_eq!(rows[0]["is_current"], true);

    assert_eq!(rows[1]["id"], "20261219_154500_00003_external");
    assert_eq!(rows[1]["user"], "bob");
    assert_eq!(rows[1]["host"], "trino-cli");
    assert_eq!(rows[1]["command"], "Query");
    assert_eq!(rows[1]["state"], "QUEUED");
    assert_eq!(rows[1]["duration_ms"], 4500);
    assert_eq!(rows[1]["query"], "SELECT count(*) FROM orders");
    assert_eq!(rows[1]["is_current"], false);

    in_flight_release.wait();
    sibling.join().unwrap();

    // Cancel and terminate both dispatch CALL system.runtime.kill_query.
    let cancel_req = json!({
        "jsonrpc": "2.0",
        "id": 3,
        "method": "cancel_server_session",
        "params": {
            "params": conn_params,
            "session_id": "20261219_154500_00003_external"
        }
    });
    let cancel_resp = rpc::handle_line(&cancel_req.to_string());
    assert_eq!(cancel_resp["result"], Value::Null, "{cancel_resp}");

    let term_req = json!({
        "jsonrpc": "2.0",
        "id": 4,
        "method": "terminate_server_session",
        "params": {
            "params": conn_params,
            "session_id": "20261219_154500_00003_external"
        }
    });
    let term_resp = rpc::handle_line(&term_req.to_string());
    assert_eq!(term_resp["result"], Value::Null, "{term_resp}");

    server.join().unwrap();

    let sqls = recorded_sql.lock().unwrap();
    assert!(sqls.iter().any(|s| s.contains(
        "query_id => '20261219_154500_00003_external', message => 'Cancelled from Tabularis'"
    )));
    assert!(sqls.iter().any(|s| s.contains(
        "query_id => '20261219_154500_00003_external', message => 'Terminated from Tabularis'"
    )));
}
