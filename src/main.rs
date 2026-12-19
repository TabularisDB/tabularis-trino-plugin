//! Entry point: read JSON-RPC lines from stdin, dispatch, write responses.
//
// Scaffolded utilities (`ConnectionParams`, `quote_identifier`, `paginate`,
// etc.) are unused until you wire them into your handlers. Remove the
// crate-level `allow(dead_code)` once you start using them — the compiler
// will then correctly flag code you forgot to reach.
#![allow(dead_code)]

use std::collections::HashMap;
use std::io::{self, BufRead, Write};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

mod auth;
mod client;
mod error;
mod handlers;
mod models;
mod rpc;
mod utils;

const METADATA_QUEUE_CAPACITY: usize = 32;
const SHUTDOWN_GRACE: Duration = Duration::from_secs(2);

fn main() {
    let stdin = io::stdin();
    let stdout = Arc::new(Mutex::new(io::stdout()));
    // Keep coordinator I/O off the stdin reader so an outstanding metadata
    // call cannot delay cancellation of a query already on a worker.
    let (metadata_tx, metadata_rx) = mpsc::sync_channel::<String>(METADATA_QUEUE_CAPACITY);
    let metadata_stdout = Arc::clone(&stdout);
    let shutting_down = Arc::new(AtomicBool::new(false));
    let metadata_shutdown = Arc::clone(&shutting_down);
    let metadata_worker = thread::spawn(move || {
        for request in metadata_rx {
            if metadata_shutdown.load(Ordering::Acquire) {
                break;
            }
            if !write_response(&metadata_stdout, rpc::handle_line(&request)) {
                break;
            }
        }
    });
    let (completed_tx, completed_rx) = mpsc::channel::<String>();
    let mut queries: HashMap<String, (client::QueryCancellation, JoinHandle<()>)> = HashMap::new();

    let mut cancellation_workers = Vec::<JoinHandle<()>>::new();
    for line in stdin.lock().lines() {
        let Ok(line) = line else { break };
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }

        cancellation_workers.retain(|worker| !worker.is_finished());
        for finished in completed_rx.try_iter() {
            if let Some((_, task)) = queries.remove(&finished) {
                let _ = task.join();
            }
        }

        let request: serde_json::Value = match serde_json::from_str(trimmed) {
            Ok(request) => request,
            Err(_) => {
                if !write_response(&stdout, rpc::handle_line(trimmed)) {
                    break;
                }
                continue;
            }
        };
        let method = request.get("method").and_then(serde_json::Value::as_str);
        if method == Some("cancel") {
            if let Some(id) = request.get("params").and_then(|params| params.get("id")) {
                if let Some((cancellation, _)) = queries
                    .get(&id.to_string())
                    .filter(|(cancellation, _)| cancellation.mark_cancelled())
                {
                    let cancellation = cancellation.clone();
                    let id = id.clone();
                    cancellation_workers.push(thread::spawn(move || {
                        if let Err(error) = cancellation.delete_current_query() {
                            eprintln!("failed to cancel Trino query {id}: {error}");
                        }
                    }));
                }
            }
            continue;
        }

        if method == Some("execute_query") {
            let id = request
                .get("id")
                .cloned()
                .unwrap_or(serde_json::Value::Null);
            let key = id.to_string();
            let cancellation = client::QueryCancellation::default();
            let worker_cancellation = cancellation.clone();
            let worker_stdout = Arc::clone(&stdout);
            let worker_completed = completed_tx.clone();
            let request_line = trimmed.to_string();
            let task = thread::spawn(move || {
                let response =
                    rpc::handle_line_with_cancellation(&request_line, Some(worker_cancellation));
                let _ = write_response(&worker_stdout, response);
                let _ = worker_completed.send(key);
            });
            queries.insert(id.to_string(), (cancellation, task));
            continue;
        }

        if method.is_some_and(rpc::uses_coordinator_for_metadata) {
            if metadata_tx.try_send(trimmed.to_string()).is_err() {
                // A notification has no `id` member and must never be answered,
                // so the busy error is only for requests — `id: null` included,
                // since that is a request that named no id.
                match request.get("id") {
                    Some(id) => {
                        let response = rpc::error_response(
                            id.clone(),
                            -32603,
                            "Trino metadata worker is busy or unavailable",
                        );
                        if !write_response(&stdout, Some(response)) {
                            break;
                        }
                    }
                    None => eprintln!(
                        "dropped a metadata notification while the Trino metadata worker was busy"
                    ),
                }
            }
            continue;
        }

        if !write_response(&stdout, rpc::handle_line(trimmed)) {
            break;
        }
    }

    let deadline = Instant::now() + SHUTDOWN_GRACE;
    shutting_down.store(true, Ordering::Release);
    drop(metadata_tx);
    let mut workers = cancellation_workers;
    workers.push(metadata_worker);
    for (id, (cancellation, task)) in queries {
        if !task.is_finished() && cancellation.mark_cancelled() {
            workers.push(thread::spawn(move || {
                if let Err(error) = cancellation.delete_current_query() {
                    eprintln!("failed to cancel Trino query {id}: {error}");
                }
            }));
        }
        workers.push(task);
    }
    // Join completed workers only; stalled coordinator requests and a blocked
    // stdout must not extend process lifetime beyond the shared grace period.
    while workers.iter().any(|worker| !worker.is_finished()) {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            break;
        }
        thread::sleep(remaining.min(Duration::from_millis(10)));
    }
    for worker in workers.into_iter().filter(|worker| worker.is_finished()) {
        let _ = worker.join();
    }
}

fn write_response(stdout: &Arc<Mutex<io::Stdout>>, response: Option<serde_json::Value>) -> bool {
    // Notifications are executed but never answered (JSON-RPC 2.0 §4.1).
    let Some(response) = response else {
        return true;
    };
    let mut body = match serde_json::to_string(&response) {
        Ok(body) => body,
        Err(error) => format!(
            "{{\"jsonrpc\":\"2.0\",\"error\":{{\"code\":-32603,\"message\":\"serialization failed: {error}\"}},\"id\":null}}",
        ),
    };
    body.push('\n');
    let Ok(mut out) = stdout.lock() else {
        return false;
    };
    out.write_all(body.as_bytes()).is_ok() && out.flush().is_ok()
}
