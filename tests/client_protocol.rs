#![allow(dead_code)]

#[path = "../src/auth.rs"]
mod auth;
#[path = "../src/client.rs"]
mod client;
#[path = "../src/error.rs"]
mod error;
#[path = "../src/handlers/metadata.rs"]
mod metadata_handler;
#[path = "../src/models.rs"]
mod models;
#[path = "../src/handlers/query.rs"]
mod query_handler;

mod handlers {
    use serde_json::Value;

    use crate::client::Client;
    use crate::error::PluginError;
    use crate::models::{inner_params, ConnectionParams};

    pub fn connect_client(request_params: &Value) -> Result<Client, PluginError> {
        let mut client =
            Client::connect(ConnectionParams::from_value(inner_params(request_params))?)?;
        if let Some(session_id) = request_params
            .get("session_id")
            .or_else(|| inner_params(request_params).get("session_id"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|session_id| !session_id.is_empty())
        {
            client.set_session_id(session_id)?;
        }
        Ok(client)
    }
}

mod rpc {
    use serde_json::{json, Value};

    pub fn ok_response(id: Value, result: Value) -> Value {
        json!({"jsonrpc": "2.0", "result": result, "id": id})
    }

    pub fn error_response(id: Value, code: i64, message: &str) -> Value {
        json!({"jsonrpc": "2.0", "error": {"code": code, "message": message}, "id": id})
    }

    #[allow(dead_code)]
    pub fn not_implemented(id: Value, method: &str) -> Value {
        error_response(id, -32601, &format!("{method} is not implemented"))
    }
}

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::thread::{self, JoinHandle};

use client::{Client, QueryCancellation, RowWindow};
use models::ConnectionParams;
use serde_json::{json, Value};

struct MockResponse {
    method: &'static str,
    path: &'static str,
    status: u16,
    reason: &'static str,
    body: String,
    headers: Vec<(String, String)>,
}

impl MockResponse {
    fn json(method: &'static str, path: &'static str, value: serde_json::Value) -> Self {
        Self {
            method,
            path,
            status: 200,
            reason: "OK",
            body: value.to_string(),
            headers: Vec::new(),
        }
    }

    fn raw(
        method: &'static str,
        path: &'static str,
        status: u16,
        reason: &'static str,
        body: &str,
    ) -> Self {
        Self {
            method,
            path,
            status,
            reason,
            body: body.to_string(),
            headers: Vec::new(),
        }
    }

    fn with_header(mut self, name: &str, value: &str) -> Self {
        self.headers.push((name.to_string(), value.to_string()));
        self
    }
}

struct MockServer {
    address: String,
    task: JoinHandle<Vec<String>>,
}

impl MockServer {
    fn start(responses: Vec<MockResponse>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock server");
        let address = listener
            .local_addr()
            .expect("mock server address")
            .to_string();
        let task = thread::spawn(move || {
            let mut requests = Vec::new();
            for expected in responses {
                let (mut stream, _) = listener.accept().expect("accept request");
                let request = read_request(&mut stream);
                let (method, path) = request
                    .lines()
                    .next()
                    .and_then(|line| {
                        let mut parts = line.split_whitespace();
                        Some((parts.next()?, parts.next()?))
                    })
                    .expect("request line");
                assert_eq!(method, expected.method);
                assert_eq!(path, expected.path);
                requests.push(request);
                write_response(&mut stream, &expected);
            }
            requests
        });
        Self { address, task }
    }

    fn client(&self) -> Client {
        Client::connect(ConnectionParams {
            driver: Some("trino".into()),
            host: Some(format!("http://{}", self.address)),
            port: None,
            database: Some("memory".into()),
            username: Some("tester".into()),
            password: None,
            ssl_mode: None,
            ssl_ca: None,
            ssl_cert: None,
            ssl_key: None,
        })
        .expect("construct Trino client")
    }

    fn finish(self) -> Vec<String> {
        self.task.join().expect("mock server thread")
    }
}

fn read_request(stream: &mut TcpStream) -> String {
    let mut reader = BufReader::new(stream);
    let mut request = String::new();
    let mut content_length = 0usize;

    loop {
        let mut line = String::new();
        reader.read_line(&mut line).expect("read request headers");
        if line == "\r\n" || line.is_empty() {
            break;
        }
        if let Some((name, value)) = line.split_once(':') {
            if name.eq_ignore_ascii_case("content-length") {
                content_length = value.trim().parse().expect("valid content length");
            }
        }
        request.push_str(&line);
    }

    let mut body = vec![0; content_length];
    reader.read_exact(&mut body).expect("read request body");
    request.push_str(&String::from_utf8_lossy(&body));

    request
}

fn write_response(stream: &mut TcpStream, response: &MockResponse) {
    try_write_response(stream, response).expect("write mock response");
}

fn try_write_response(stream: &mut TcpStream, response: &MockResponse) -> std::io::Result<()> {
    let body = response.body.as_bytes();
    write!(
        stream,
        "HTTP/1.1 {} {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n",
        response.status,
        response.reason,
        body.len()
    )?;
    for (name, value) in &response.headers {
        write!(stream, "{name}: {value}\r\n")?;
    }
    write!(stream, "\r\n")?;
    stream.write_all(body)
}

#[test]
fn collects_ordered_pages_even_when_the_first_page_is_empty() {
    let server = MockServer::start(vec![
        MockResponse::json(
            "POST",
            "/v1/statement",
            json!({
                "columns": [{"name": "n", "type": "integer"}],
                "nextUri": "/v1/statement/q/1"
            }),
        ),
        MockResponse::json(
            "GET",
            "/v1/statement/q/1",
            json!({"data": [[1], [2]], "nextUri": "/v1/statement/q/2"}),
        ),
        MockResponse::json("GET", "/v1/statement/q/2", json!({"data": [[3]]})),
    ]);
    let mut client = server.client();
    let result = client.run_query("SELECT n").expect("query succeeds");

    assert_eq!(result.columns, ["n"]);
    assert_eq!(result.rows, [json!([1]), json!([2]), json!([3])]);
    server.finish();
}

#[test]
fn query_values_preserve_decimal_and_large_integer_precision_in_nested_types() {
    let body = r#"{
        "columns": [
            {"name":"dec_col","type":"decimal(38,9)"},
            {"name":"big_col","type":"bigint"},
            {"name":"arr_col","type":"array(decimal(20,9))"},
            {"name":"map_col","type":"map(varchar,decimal(20,9))"},
            {"name":"row_col","type":"row(id bigint, name varchar)"},
            {"name":"null_col","type":"varchar"}
        ],
        "data": [[
            12345678901234567890.123456789,
            9223372036854775807,
            [1.123456789, 2.987654321],
            {"a":1.123456789,"b":2.987654321},
            [9223372036854775807,"x"],
            null
        ]]
    }"#;
    let server = MockServer::start(vec![MockResponse::raw(
        "POST",
        "/v1/statement",
        200,
        "OK",
        body,
    )]);
    let mut client = server.client();
    let result = client
        .run_query("SELECT typed_values")
        .expect("query succeeds");

    assert_eq!(
        result.rows,
        [json!([
            "12345678901234567890.123456789",
            "9223372036854775807",
            ["1.123456789", "2.987654321"],
            {"a": "1.123456789", "b": "2.987654321"},
            ["9223372036854775807", "x"],
            null
        ])]
    );
    server.finish();
}

#[test]
fn query_values_preserve_decimals_in_row_fields_with_spacing_and_quoted_names() {
    let body = r#"{
        "columns": [
            {"name":"anonymous_spaced","type":"row(decimal(20, 9))"},
            {"name":"anonymous_compact","type":"row(decimal(20,9))"},
            {"name":"named","type":"row(amount decimal(20, 9))"},
            {"name":"quoted","type":"row(\"amount\" decimal(20, 9))"},
            {"name":"escaped","type":"row(\"a\"\"b\" decimal(20, 9))"},
            {"name":"array","type":"array(row(decimal(20, 9)))"},
            {"name":"map","type":"map(varchar,row(decimal(20, 9)))"},
            {"name":"mixed","type":"row(decimal(20, 9), varchar)"},
            {"name":"case_sensitive","type":"ROW(\"A\"\"B\" DECIMAL(20, 9))"},
            {"name":"nested_paren_name","type":"row(row(\")\" decimal(20, 9)))"}
        ],
        "data": [[
            [1234567890.123456789],
            [1234567890.123456789],
            [1234567890.123456789],
            {"amount":1234567890.123456789},
            {"a\"b":1234567890.123456789},
            [[1234567890.123456789]],
            {"sample":[1234567890.123456789]},
            [-1234567890.123456789, null],
            {"A\"B":1234567890.123456789},
            [[1234567890.123456789]]
        ]]
    }"#;
    let server = MockServer::start(vec![MockResponse::raw(
        "POST",
        "/v1/statement",
        200,
        "OK",
        body,
    )]);
    let mut client = server.client();
    let result = client
        .run_query("SELECT typed_row_values")
        .expect("query succeeds");

    assert_eq!(
        result.rows,
        [json!([
            ["1234567890.123456789"],
            ["1234567890.123456789"],
            ["1234567890.123456789"],
            {"amount": "1234567890.123456789"},
            {"a\"b": "1234567890.123456789"},
            [["1234567890.123456789"]],
            {"sample": ["1234567890.123456789"]},
            ["-1234567890.123456789", null],
            {"A\"B": "1234567890.123456789"},
            [["1234567890.123456789"]]
        ])]
    );
    server.finish();
}

#[test]
fn retries_transient_result_fetch_statuses() {
    let server = MockServer::start(vec![
        MockResponse::json("POST", "/v1/statement", json!({"nextUri": "/page"})),
        MockResponse::raw("GET", "/page", 503, "Service Unavailable", ""),
        MockResponse::json("GET", "/page", json!({"data": [[true]]})),
    ]);
    let result = server
        .client()
        .run_query("SELECT true")
        .expect("retry succeeds");

    assert_eq!(result.rows, [json!([true])]);
    assert_eq!(server.finish().len(), 3);
}

#[test]
fn a_gateway_failure_after_accepting_a_write_reports_an_unknown_outcome() {
    let sql = "INSERT INTO audit_retry VALUES (17)";
    for (status, reason) in [
        (502, "Bad Gateway"),
        (503, "Service Unavailable"),
        (504, "Gateway Timeout"),
    ] {
        // The gateway has consumed the write but substituted its own reply.
        let server = MockServer::start(vec![MockResponse::raw(
            "POST",
            "/v1/statement",
            status,
            reason,
            "",
        )]);
        let error = server.client().run_query(sql).unwrap_err();
        assert_eq!(error.code, -32603);
        assert!(error.message.contains("outcome is unknown"), "{error}");
        assert!(error.message.contains(&format!("HTTP {status}")), "{error}");
        let requests = server.finish();
        assert_eq!(requests.len(), 1);
        assert!(requests[0].ends_with(sql));
    }
}

#[test]
fn a_rate_limit_rejection_before_submission_can_be_retried() {
    let server = MockServer::start(vec![
        rate_limited("0"),
        MockResponse::json(
            "POST",
            "/v1/statement",
            json!({"updateType": "INSERT", "updateCount": 1}),
        ),
    ]);
    let sql = "INSERT INTO audit_retry VALUES (17)";
    assert_eq!(
        server.client().run_query(sql).unwrap().update_count,
        Some(1)
    );
    let requests = server.finish();
    assert_eq!(requests.len(), 2);
    assert!(requests.iter().all(|request| request.ends_with(sql)));
}

fn rate_limited(retry_after: &str) -> MockResponse {
    MockResponse::raw(
        "POST",
        "/v1/statement",
        429,
        "Too Many Requests",
        "rate limited",
    )
    .with_header("Retry-After", retry_after)
}

#[test]
fn rate_limit_retries_do_not_shorten_numeric_delay() {
    let server = MockServer::start(vec![
        rate_limited("3"),
        MockResponse::json("POST", "/v1/statement", json!({"data": [[1]]})),
    ]);
    let mut client = server.client();
    let started = std::time::Instant::now();
    assert_eq!(client.run_query("SELECT 1").unwrap().rows, [json!([1])]);
    assert!(started.elapsed() >= std::time::Duration::from_secs(3));
    assert_eq!(server.finish().len(), 2);
}

#[test]
fn rate_limit_retries_wait_until_the_http_date() {
    use std::time::{Duration, SystemTime};

    let until = httpdate::fmt_http_date(SystemTime::now() + Duration::from_secs(3));
    let deadline = httpdate::parse_http_date(&until).unwrap();
    let server = MockServer::start(vec![
        rate_limited(&until),
        MockResponse::json("POST", "/v1/statement", json!({"data": [[1]]})),
    ]);
    let mut client = server.client();
    assert_eq!(client.run_query("SELECT 1").unwrap().rows, [json!([1])]);
    assert!(SystemTime::now() >= deadline);
    assert_eq!(server.finish().len(), 2);
}

#[test]
fn rate_limit_retries_that_exceed_the_budget_report_the_delay() {
    let server = MockServer::start(vec![rate_limited("31")]);
    let error = server.client().run_query("SELECT 1").unwrap_err();
    assert!(error.message.contains("HTTP 429"), "{error}");
    assert!(error.message.contains("automatic retry budget"), "{error}");
    assert!(error.message.contains("Retry-After: 31"), "{error}");
    assert_eq!(server.finish().len(), 1);
}

#[test]
fn reports_trino_query_errors() {
    let server = MockServer::start(vec![MockResponse::json(
        "POST",
        "/v1/statement",
        json!({"error": {"errorName": "USER_ERROR", "message": "Access denied"}}),
    )]);
    let mut client = server.client();
    let error = client.run_query("SELECT secret").expect_err("query fails");

    assert!(error.to_string().contains("USER_ERROR"));
    assert!(error.to_string().contains("Access denied"));
    server.finish();
}

#[test]
fn maps_trino_user_canceled_error_to_cancellation_response() {
    let server = MockServer::start(vec![
        MockResponse::json(
            "POST",
            "/v1/statement",
            json!({"nextUri": "/v1/statement/q/1"}),
        ),
        MockResponse::json(
            "GET",
            "/v1/statement/q/1",
            json!({
                "error": {
                    "errorName": "USER_CANCELED",
                    "message": "Query was canceled"
                }
            }),
        ),
    ]);
    let mut client = server.client();
    let error = client
        .run_query("SELECT 1")
        .expect_err("cancelled query should return a cancellation error");

    assert_eq!(error.code, -32800);
    assert_eq!(error.message, "query cancelled");
    server.finish();
}

#[test]
fn refuses_cross_origin_next_uri() {
    let server = MockServer::start(vec![MockResponse::json(
        "POST",
        "/v1/statement",
        json!({"nextUri": "http://example.invalid/v1/statement/q/1"}),
    )]);
    let mut client = server.client();
    let error = client
        .run_query("SELECT 1")
        .expect_err("origin is rejected");

    assert!(error.to_string().contains("different origin"));
    server.finish();
}

#[test]
fn cancels_query_if_fetching_a_result_page_fails() {
    let server = MockServer::start(vec![
        MockResponse::json(
            "POST",
            "/v1/statement",
            json!({"nextUri": "/v1/statement/q/1"}),
        ),
        MockResponse::raw("GET", "/v1/statement/q/1", 500, "Server Error", "failed"),
        MockResponse::raw("DELETE", "/v1/statement/q/1", 204, "No Content", ""),
    ]);
    let mut client = server.client();
    assert!(client.run_query("SELECT 1").is_err());

    let requests = server.finish();
    assert!(requests[2].starts_with("DELETE /v1/statement/q/1 "));
}

#[test]
fn an_uncancelled_result_fetch_timeout_remains_a_fetch_error() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let mut client = Client::connect_with_request_timeout(
        ConnectionParams::from_value(&json!({"host": format!("http://{address}")})).unwrap(),
        std::time::Duration::from_secs(1),
    )
    .unwrap();
    let server = thread::spawn(move || {
        let (mut submit, _) = listener.accept().unwrap();
        assert!(read_request(&mut submit).starts_with("POST /v1/statement "));
        write_response(
            &mut submit,
            &MockResponse::json("POST", "/v1/statement", json!({"nextUri": "/page"})),
        );
        let (mut page, _) = listener.accept().unwrap();
        assert!(read_request(&mut page).starts_with("GET /page "));
        let (mut cleanup, _) = listener.accept().unwrap();
        assert!(read_request(&mut cleanup).starts_with("DELETE /page "));
        write_response(
            &mut cleanup,
            &MockResponse::raw("DELETE", "/page", 204, "No Content", ""),
        );
        drop(page);
    });

    let error = client.run_query("SELECT 1").unwrap_err();
    assert_eq!(error.code, -32603);
    assert!(
        error
            .message
            .contains("failed while fetching Trino query results"),
        "{error}"
    );
    server.join().unwrap();
}

#[test]
fn an_uncancelled_result_page_404_remains_an_http_error() {
    let server = MockServer::start(vec![
        MockResponse::json(
            "POST",
            "/v1/statement",
            json!({"nextUri": "/v1/statement/q/1"}),
        ),
        MockResponse::raw(
            "GET",
            "/v1/statement/q/1",
            404,
            "Not Found",
            "page not found",
        ),
        MockResponse::raw(
            "DELETE",
            "/v1/statement/q/1",
            404,
            "Not Found",
            "query not found",
        ),
    ]);
    let error = server.client().run_query("SELECT 1").unwrap_err();
    assert_eq!(error.code, -32603);
    assert!(error.message.contains("HTTP 404 Not Found"), "{error}");
    server.finish();
}

#[test]
fn rejects_password_authentication_over_plain_http() {
    let result = Client::connect(ConnectionParams {
        driver: Some("trino".into()),
        host: Some("http://127.0.0.1:8080".into()),
        port: None,
        database: None,
        username: Some("tester".into()),
        password: Some("secret".into()),
        ssl_mode: None,
        ssl_ca: None,
        ssl_cert: None,
        ssl_key: None,
    });
    let error = match result {
        Ok(_) => panic!("password authentication over HTTP should be rejected"),
        Err(error) => error,
    };
    assert!(error.message.contains("requires HTTPS"));
    assert!(
        error.message.contains("clear the Password field"),
        "error should tell unauthenticated users how to connect: {}",
        error.message
    );
}

#[test]
fn accepts_tabularis_ssl_tab_mode_values() {
    for mode in ["prefer", "require", "verify_ca", "verify_identity"] {
        let result = Client::connect(ConnectionParams {
            driver: Some("trino".into()),
            host: Some("localhost".into()),
            port: Some(5432),
            database: None,
            username: Some("tester".into()),
            password: None,
            ssl_mode: Some(mode.into()),
            ssl_ca: None,
            ssl_cert: None,
            ssl_key: None,
        });
        assert!(result.is_ok(), "SSL mode {mode} should be accepted");
    }
}

#[test]
fn reports_invalid_custom_ca_certificate_file() {
    let ca_path = std::env::temp_dir().join(format!("trino-invalid-ca-{}.pem", std::process::id()));
    std::fs::write(
        &ca_path,
        "-----BEGIN CERTIFICATE-----\nnot valid\n-----END CERTIFICATE-----",
    )
    .expect("write invalid CA fixture");
    let result = Client::connect(ConnectionParams {
        driver: Some("trino".into()),
        host: Some("https://127.0.0.1:8080".into()),
        port: None,
        database: None,
        username: Some("tester".into()),
        password: None,
        ssl_mode: Some("require".into()),
        ssl_ca: Some(ca_path.to_string_lossy().into_owned()),
        ssl_cert: None,
        ssl_key: None,
    });
    let error = match result {
        Ok(_) => panic!("invalid CA certificate should fail validation"),
        Err(error) => error,
    };
    std::fs::remove_file(ca_path).expect("remove invalid CA fixture");
    assert!(
        error.message.contains("could not create HTTP client"),
        "unexpected error: {}",
        error.message
    );
}

#[test]
fn requires_client_certificate_and_key_together() {
    let result = Client::connect(ConnectionParams {
        driver: Some("trino".into()),
        host: Some("https://127.0.0.1:8080".into()),
        port: None,
        database: None,
        username: Some("tester".into()),
        password: None,
        ssl_mode: Some("require".into()),
        ssl_ca: None,
        ssl_cert: Some("certificate PEM".into()),
        ssl_key: None,
    });
    let error = match result {
        Ok(_) => panic!("client certificate without key should fail validation"),
        Err(error) => error,
    };
    assert!(error.message.contains("requires its private key"));
}

#[test]
fn invalid_ports_are_rejected_before_connecting() {
    // Observe all destinations without binding their ports. Set the proxy only
    // in the child process so other integration tests cannot pick it up.
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let proxy = thread::spawn(move || {
        let mut requests = Vec::new();
        for stream in listener.incoming() {
            let mut stream = stream.unwrap();
            let request = read_request(&mut stream);
            if request.is_empty() {
                break; // Shutdown connection from the test, after the plugin exits.
            }
            requests.push(request);
            write_response(
                &mut stream,
                &MockResponse::json("POST", "/v1/statement", json!({"data": [[1]]})),
            );
        }
        requests
    });

    let mut plugin = Command::new(env!("CARGO_BIN_EXE_trino-plugin"))
        .env_remove("HTTP_PROXY")
        .env_remove("NO_PROXY")
        .env_remove("no_proxy")
        .env("http_proxy", format!("http://{address}"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .expect("start plugin process");
    let mut stdin = plugin.stdin.take().unwrap();
    let stdout = plugin.stdout.take().unwrap();
    let (response_tx, response_rx) = mpsc::channel();
    let reader = thread::spawn(move || {
        for line in BufReader::new(stdout).lines() {
            let response = serde_json::from_str::<Value>(&line.unwrap()).unwrap();
            if response_tx.send(response).is_err() {
                break;
            }
        }
    });
    let mut test_connection = |host, port| {
        let request = json!({
            "jsonrpc": "2.0", "id": 9, "method": "test_connection",
            "params": {"params": {"host": host, "port": port}}
        });
        writeln!(stdin, "{request}").unwrap();
        response_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("plugin should answer test_connection")
    };

    for host in [
        "trino.invalid",
        "http://trino.invalid",
        "http://trino.invalid:5432",
    ] {
        for port in [
            json!(-1),
            json!(65536),
            json!("5432"),
            json!(1.5),
            json!(true),
            json!([]),
        ] {
            let response = test_connection(host, port);
            assert_eq!(response["error"]["code"], -32602, "{host}: {response}");
            assert!(response["error"]["message"]
                .as_str()
                .unwrap()
                .contains("port"));
        }
        // Null should use the default or embedded port and reach the proxy.
        let response = test_connection(host, Value::Null);
        assert_eq!(
            response["result"],
            json!({"success": true}),
            "{host}: {response}"
        );
    }

    drop(stdin);
    assert!(plugin.wait().unwrap().success());
    reader.join().unwrap();
    drop(TcpStream::connect(address).unwrap());
    let requests = proxy.join().unwrap();
    let request_lines: Vec<_> = requests
        .iter()
        .map(|request| request.lines().next().unwrap())
        .collect();
    assert_eq!(
        request_lines,
        [
            "POST http://trino.invalid:8080/v1/statement HTTP/1.1",
            "POST http://trino.invalid/v1/statement HTTP/1.1",
            "POST http://trino.invalid:5432/v1/statement HTTP/1.1",
        ],
        "only the three null-port controls should reach the proxy"
    );
    assert!(requests.iter().all(|request| request.ends_with("SELECT 1")));
}

#[test]
fn connection_port_parsing_preserves_defaults_and_boundaries() {
    for (input, expected) in [
        (json!({}), None),
        (json!({"port": null}), None),
        (json!({"port": 0}), Some(0)),
        (json!({"port": 65535}), Some(65535)),
    ] {
        assert_eq!(ConnectionParams::from_value(&input).unwrap().port, expected);
    }
}

#[test]
fn test_connection_runs_a_query_and_returns_success() {
    let server = MockServer::start(vec![MockResponse::json(
        "POST",
        "/v1/statement",
        json!({"columns": [{"name": "_col0"}], "data": [[1]]}),
    )]);
    let params = json!({
        "params": {
            "driver": "trino",
            "host": format!("http://{}", server.address),
            "database": "memory",
            "username": "tester"
        }
    });

    let response = query_handler::test_connection(json!(9), &params);

    assert_eq!(response["result"]["success"], true);
    assert_eq!(server.finish().len(), 1);
}

#[test]
fn test_connection_uses_port_field_with_a_host_url_and_options() {
    let server = MockServer::start(vec![MockResponse::json(
        "POST",
        "/v1/statement",
        json!({"data": [[1]]}),
    )]);
    let (_, port) = server.address.rsplit_once(':').unwrap();
    let params = json!({
        "params": {
            "host": "http://127.0.0.1?SSL=false",
            "port": port.parse::<u16>().unwrap(),
            "username": "tester"
        }
    });

    let response = query_handler::test_connection(json!(9), &params);

    assert_eq!(response["result"], json!({"success": true}), "{response}");
    server.finish();
}

#[test]
fn test_connection_returns_an_actionable_coordinator_error() {
    let server = MockServer::start(vec![MockResponse::raw(
        "POST",
        "/v1/statement",
        401,
        "Unauthorized",
        "invalid credentials",
    )]);
    let params = json!({
        "params": {
            "driver": "trino",
            "host": format!("http://{}", server.address),
            "username": "tester"
        }
    });

    let response = query_handler::test_connection(json!(10), &params);

    assert_eq!(response["error"]["code"], -32603);
    assert!(response["error"]["message"]
        .as_str()
        .expect("error message")
        .contains("HTTP 401"));
    assert!(response["error"]["message"]
        .as_str()
        .expect("error message")
        .contains("invalid credentials"));
    server.finish();
}

#[test]
fn get_databases_returns_visible_trino_catalogs() {
    let server = MockServer::start(vec![MockResponse::json(
        "POST",
        "/v1/statement",
        json!({
            "columns": [{"name": "Catalog", "type": "varchar"}],
            "data": [["memory"], ["tpch"]]
        }),
    )]);
    let params = json!({
        "params": {
            "driver": "trino",
            "host": format!("http://{}", server.address),
            "username": "tester"
        }
    });

    let response = metadata_handler::get_databases(json!(11), &params);

    assert_eq!(response["result"], json!(["memory", "tpch"]));
    server.finish();
}

#[test]
fn get_schemas_uses_the_selected_catalog_and_returns_its_schemas() {
    let server = MockServer::start(vec![MockResponse::json(
        "POST",
        "/v1/statement",
        json!({
            "columns": [{"name": "Schema", "type": "varchar"}],
            "data": [["demo"], ["information_schema"]]
        }),
    )]);
    let params = json!({
        "params": {
            "driver": "trino",
            "host": format!("http://{}", server.address),
            "database": "memory",
            "username": "tester"
        }
    });

    let response = metadata_handler::get_schemas(json!(12), &params);

    assert_eq!(response["result"], json!(["demo", "information_schema"]));
    let requests = server.finish();
    assert!(requests[0]
        .to_ascii_lowercase()
        .contains("x-trino-catalog: memory"));
}

#[test]
fn get_tables_requests_only_base_tables_in_the_selected_schema() {
    let server = MockServer::start(vec![MockResponse::json(
        "POST",
        "/v1/statement",
        json!({
            "columns": [{"name": "table_name", "type": "varchar"}],
            "data": [["many_rows"], ["types_test"]]
        }),
    )]);
    let params = json!({
        "params": {
            "driver": "trino",
            "host": format!("http://{}", server.address),
            "database": "memory",
            "username": "tester"
        },
        "schema": "demo"
    });

    let response = metadata_handler::get_tables(json!(13), &params);

    assert_eq!(response["result"][0]["name"], "many_rows");
    assert_eq!(response["result"][0]["schema"], "demo");
    assert!(response["result"][0]["comment"].is_null());
    let requests = server.finish();
    let request = &requests[0];
    assert!(request
        .to_ascii_lowercase()
        .contains("x-trino-schema: demo"));
    assert!(request
        .to_ascii_lowercase()
        .contains("x-trino-catalog: memory"));
    assert!(request.ends_with("SELECT table_name FROM information_schema.tables WHERE table_schema = 'demo' AND table_type = 'BASE TABLE' ORDER BY table_name"));
}

#[test]
fn get_columns_returns_type_nullability_and_default_without_interpolating_identifiers() {
    let server = MockServer::start(vec![MockResponse::json(
        "POST",
        "/v1/statement",
        json!({
            "columns": [
                {"name": "column_name", "type": "varchar"},
                {"name": "data_type", "type": "varchar"},
                {"name": "is_nullable", "type": "varchar"},
                {"name": "column_default", "type": "varchar"}
            ],
            "data": [
                ["amount", "decimal(38, 9)", "NO", null],
                ["notes", "varchar", "YES", "'n/a'"]
            ]
        }),
    )]);
    let params = json!({
        "params": {
            "driver": "trino",
            "host": format!("http://{}", server.address),
            "database": "memory",
            "username": "tester"
        },
        "schema": "demo",
        "table": "O'Brien"
    });

    let response = metadata_handler::get_columns(json!(14), &params);

    assert_eq!(response["result"][0]["name"], "amount");
    assert_eq!(response["result"][0]["data_type"], "decimal(38, 9)");
    assert_eq!(response["result"][0]["is_nullable"], false);
    assert_eq!(response["result"][0]["default_value"], Value::Null);
    assert_eq!(response["result"][1]["is_nullable"], true);
    assert_eq!(response["result"][1]["default_value"], "'n/a'");

    let requests = server.finish();
    assert!(requests[0].contains("table_name = 'O''Brien'"));
}

fn batch_columns_response(rows: serde_json::Value) -> MockResponse {
    MockResponse::json(
        "POST",
        "/v1/statement",
        json!({
            "columns": [
                {"name": "table_name", "type": "varchar"},
                {"name": "column_name", "type": "varchar"},
                {"name": "data_type", "type": "varchar"},
                {"name": "is_nullable", "type": "varchar"},
                {"name": "column_default", "type": "varchar"}
            ],
            "data": rows
        }),
    )
}

fn batch_metadata_params(host: &str, schema: &str) -> Value {
    json!({
        "params": {
            "driver": "trino",
            "host": host,
            "database": "memory",
            "username": "tester"
        },
        "schema": schema
    })
}

#[test]
fn schema_snapshot_returns_tables_and_columns_from_selected_catalog_and_schema() {
    let server = MockServer::start(vec![batch_columns_response(json!([
        ["types_test", "amount", "decimal(38, 9)", "NO", null],
        ["types_test", "notes", "varchar", "YES", null]
    ]))]);
    let params = batch_metadata_params(&format!("http://{}", server.address), "demo");

    let response = metadata_handler::get_schema_snapshot(json!(16), &params);

    assert_eq!(response["result"][0]["name"], "types_test");
    assert_eq!(response["result"][0]["columns"][0]["name"], "amount");
    assert_eq!(response["result"][0]["columns"][1]["is_nullable"], true);
    assert_eq!(response["result"][0]["foreign_keys"], json!([]));
    let requests = server.finish();
    let request = requests[0].to_ascii_lowercase();
    assert!(request.contains("x-trino-catalog: memory"));
    assert!(request.contains("x-trino-schema: demo"));
    assert!(request.contains("where table_schema = 'demo'"));
}

// The trace-driven coordinator applies only the snapshot's base-table predicate.
// Without it, information_schema.columns supplies both table and view columns.
fn snapshot_columns_coordinator(table_rows: Vec<Value>, view_rows: Vec<Value>) -> MockServer {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind snapshot coordinator");
    let address = listener
        .local_addr()
        .expect("coordinator address")
        .to_string();
    let task = thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("accept snapshot query");
        let request = read_request(&mut stream);
        assert!(request.starts_with("POST /v1/statement HTTP/1.1"));
        assert!(request.contains("FROM information_schema.columns"));
        let mut rows = table_rows;
        if !request.contains(
            "table_name IN (SELECT table_name FROM information_schema.tables WHERE table_schema = 'demo' AND table_type = 'BASE TABLE')",
        ) {
            rows.extend(view_rows);
        }
        write_response(&mut stream, &batch_columns_response(Value::Array(rows)));
        vec![request]
    });
    MockServer { address, task }
}

#[test]
fn schema_snapshot_excludes_ordinary_views_from_a_mixed_schema() {
    let server = snapshot_columns_coordinator(
        vec![json!(["types_test", "amount", "bigint", "NO", null])],
        vec![json!(["v_types", "amount", "bigint", "NO", null])],
    );
    let params = batch_metadata_params(&format!("http://{}", server.address), "demo");
    let response = metadata_handler::get_schema_snapshot(json!(26), &params);

    let tables = response["result"].as_array().expect("snapshot tables");
    assert_eq!(tables.len(), 1);
    assert_eq!(tables[0]["name"], "types_test");
    assert_eq!(tables[0]["columns"][0]["name"], "amount");
    let requests = server.finish();
    let request = requests[0].to_ascii_lowercase();
    assert!(request.contains("x-trino-catalog: memory"));
    assert!(request.contains("x-trino-schema: demo"));
}

#[test]
fn schema_snapshot_returns_no_tables_for_a_view_only_schema() {
    let server = snapshot_columns_coordinator(
        Vec::new(),
        vec![json!(["v_types", "amount", "bigint", "NO", null])],
    );
    let params = batch_metadata_params(&format!("http://{}", server.address), "demo");
    let response = metadata_handler::get_schema_snapshot(json!(27), &params);

    assert_eq!(response["result"], json!([]));
    server.finish();
}

#[test]
fn all_columns_batch_matches_individual_column_metadata_and_quotes_schema() {
    let server = MockServer::start(vec![batch_columns_response(json!([
        ["types_test", "amount", "decimal(38, 9)", "NO", null],
        ["types_test", "notes", "varchar", "YES", null]
    ]))]);
    let mut params = batch_metadata_params(&format!("http://{}", server.address), "O'Brien");
    params["tables"] = json!(["types_test"]);

    let response = metadata_handler::get_all_columns_batch(json!(17), &params);

    assert_eq!(response["result"]["types_test"][0]["name"], "amount");
    assert_eq!(
        response["result"]["types_test"][0]["data_type"],
        "decimal(38, 9)"
    );
    assert_eq!(response["result"]["types_test"][0]["is_nullable"], false);
    assert_eq!(response["result"]["types_test"][1]["is_nullable"], true);
    let requests = server.finish();
    assert!(requests[0].contains("table_schema = 'O''Brien'"));
    assert!(requests[0].contains("table_name IN ('types_test')"));
}

#[test]
fn all_columns_batch_matches_get_columns_exactly() {
    let batch_server = MockServer::start(vec![batch_columns_response(json!([
        ["O'Brien", "amount", "decimal(38, 9)", "NO", null],
        ["O'Brien", "notes", "varchar", "YES", "'n/a'"]
    ]))]);
    let mut batch_params =
        batch_metadata_params(&format!("http://{}", batch_server.address), "demo");
    batch_params["tables"] = json!(["O'Brien"]);
    let batch_response = metadata_handler::get_all_columns_batch(json!(21), &batch_params);
    let batch_columns = batch_response["result"]["O'Brien"].clone();
    let batch_requests = batch_server.finish();
    assert!(batch_requests[0].contains("table_name IN ('O''Brien')"));

    let columns_server = MockServer::start(vec![MockResponse::json(
        "POST",
        "/v1/statement",
        json!({
            "columns": [
                {"name": "column_name", "type": "varchar"},
                {"name": "data_type", "type": "varchar"},
                {"name": "is_nullable", "type": "varchar"},
                {"name": "column_default", "type": "varchar"}
            ],
            "data": [
                ["amount", "decimal(38, 9)", "NO", null],
                ["notes", "varchar", "YES", "'n/a'"]
            ]
        }),
    )]);
    let mut columns_params =
        batch_metadata_params(&format!("http://{}", columns_server.address), "demo");
    columns_params["table"] = json!("O'Brien");
    let columns_response = metadata_handler::get_columns(json!(22), &columns_params);
    let individual_columns = columns_response["result"].clone();
    let columns_requests = columns_server.finish();
    assert!(columns_requests[0].contains("table_name = 'O''Brien'"));

    assert_eq!(batch_columns, individual_columns);
}

#[test]
fn batch_metadata_propagates_coordinator_connection_errors() {
    let params = batch_metadata_params("http://127.0.0.1:1", "demo");

    let snapshot = metadata_handler::get_schema_snapshot(json!(23), &params);
    assert!(snapshot.get("error").is_some());
    assert!(snapshot.get("result").is_none());

    let mut batch_params = params;
    batch_params["tables"] = json!(["types_test"]);
    let batch = metadata_handler::get_all_columns_batch(json!(24), &batch_params);
    assert!(batch.get("error").is_some());
    assert!(batch.get("result").is_none());
}

#[test]
fn batch_metadata_propagates_trino_permission_errors() {
    let server = MockServer::start(vec![MockResponse::json(
        "POST",
        "/v1/statement",
        json!({"error": {"errorName": "USER_ERROR", "message": "Access denied"}}),
    )]);
    let params = batch_metadata_params(&format!("http://{}", server.address), "private");

    let response = metadata_handler::get_schema_snapshot(json!(20), &params);

    assert!(response["error"]["message"]
        .as_str()
        .unwrap()
        .contains("Access denied"));
    assert!(response.get("result").is_none());
    server.finish();

    let server = MockServer::start(vec![MockResponse::json(
        "POST",
        "/v1/statement",
        json!({"error": {"errorName": "USER_ERROR", "message": "Access denied"}}),
    )]);
    let mut params = batch_metadata_params(&format!("http://{}", server.address), "private");
    params["tables"] = json!(["secret_table"]);

    let response = metadata_handler::get_all_columns_batch(json!(25), &params);

    assert!(response["error"]["message"]
        .as_str()
        .unwrap()
        .contains("Access denied"));
    assert!(response.get("result").is_none());
    server.finish();
}

#[test]
fn metadata_batch_methods_return_empty_collections_for_a_genuinely_empty_schema() {
    let server = MockServer::start(vec![batch_columns_response(json!([]))]);
    let params = batch_metadata_params(&format!("http://{}", server.address), "empty");

    let response = metadata_handler::get_schema_snapshot(json!(18), &params);

    assert_eq!(response["result"], json!([]));
    server.finish();

    let server = MockServer::start(vec![batch_columns_response(json!([]))]);
    let params = batch_metadata_params(&format!("http://{}", server.address), "empty");
    let response = metadata_handler::get_all_columns_batch(json!(19), &params);

    assert_eq!(response["result"], json!({}));
    server.finish();
}

#[test]
fn get_views_returns_view_names_in_the_selected_schema() {
    let server = MockServer::start(vec![MockResponse::json(
        "POST",
        "/v1/statement",
        json!({
            "columns": [{"name": "table_name", "type": "varchar"}],
            "data": [["v_types"]]
        }),
    )]);
    let params = json!({
        "params": {
            "driver": "trino",
            "host": format!("http://{}", server.address),
            "database": "memory",
            "username": "tester"
        },
        "schema": "demo"
    });

    let response = metadata_handler::get_views(json!(15), &params);

    assert_eq!(
        response["result"],
        json!([{"name": "v_types", "schema": "demo"}])
    );
    server.finish();
}

#[test]
fn get_view_definition_returns_the_definition_string() {
    for key in ["view_name", "view"] {
        let server = MockServer::start(vec![MockResponse::json(
            "POST",
            "/v1/statement",
            json!({
                "columns": [{"name": "view_definition", "type": "varchar"}],
                "data": [["SELECT dec_col FROM types_test"]]
            }),
        )]);
        let params = json!({
            "params": {
                "driver": "trino",
                "host": format!("http://{}", server.address),
                "database": "memory",
                "username": "tester"
            },
            "schema": "demo",
            (key): "v_types"
        });

        let response = metadata_handler::get_view_definition(json!(16), &params);

        assert_eq!(
            response["result"], "SELECT dec_col FROM types_test",
            "{key}"
        );
        assert!(
            server.finish()[0].contains("table_name = 'v_types'"),
            "{key}"
        );
    }
}

#[test]
fn get_view_columns_uses_the_view_name_for_column_discovery() {
    for key in ["view_name", "view"] {
        let server = MockServer::start(vec![MockResponse::json(
            "POST",
            "/v1/statement",
            json!({
                "columns": [
                    {"name": "column_name", "type": "varchar"},
                    {"name": "data_type", "type": "varchar"},
                    {"name": "is_nullable", "type": "varchar"},
                    {"name": "column_default", "type": "varchar"}
                ],
                "data": [["dec_col", "decimal(38, 9)", "YES", null]]
            }),
        )]);
        let params = json!({
            "params": {
                "driver": "trino",
                "host": format!("http://{}", server.address),
                "database": "memory",
                "username": "tester"
            },
            "schema": "demo",
            (key): "v_types"
        });

        let response = metadata_handler::get_view_columns(json!(17), &params);

        assert_eq!(response["result"][0]["name"], "dec_col", "{key}");
        assert_eq!(response["result"][0]["is_nullable"], true, "{key}");
        assert!(
            server.finish()[0].contains("table_name = 'v_types'"),
            "{key}"
        );
    }
}

#[test]
fn view_metadata_rejects_missing_and_blank_view_names() {
    for params in [
        json!({"schema": "demo"}),
        json!({"schema": "demo", "view_name": " "}),
        json!({"schema": "demo", "view": " "}),
    ] {
        for discover in [
            metadata_handler::get_view_definition,
            metadata_handler::get_view_columns,
        ] {
            let response = discover(json!(18), &params);
            assert_eq!(response["error"]["code"], -32602, "{params}");
            assert!(response["error"]["message"]
                .as_str()
                .unwrap()
                .starts_with("view name is required"));
        }
    }
}

#[test]
fn execute_query_collects_all_trino_pages_then_applies_requested_page() {
    let server = MockServer::start(vec![
        MockResponse::json(
            "POST",
            "/v1/statement",
            json!({
                "columns": [{"name": "n", "type": "bigint"}],
                "data": [[1], [2], [3]],
                "nextUri": "/v1/statement/q/1"
            }),
        ),
        MockResponse::json("GET", "/v1/statement/q/1", json!({"data": [[4], [5]]})),
    ]);
    let params = json!({
        "params": {
            "driver": "trino",
            "host": format!("http://{}", server.address),
            "database": "memory",
            "username": "tester"
        },
        "schema": "demo",
        "query": "SELECT n FROM many_rows ORDER BY n",
        "limit": 2,
        "page": 2
    });

    let response = query_handler::execute_query(json!(18), &params);

    assert_eq!(response["result"]["columns"], json!(["n"]));
    assert_eq!(response["result"]["rows"], json!([[3], [4]]));
    assert_eq!(response["result"]["affected_rows"], 0);
    assert_eq!(response["result"]["truncated"], false);
    assert_eq!(response["result"]["pagination"]["page"], 2);
    assert_eq!(response["result"]["pagination"]["page_size"], 2);
    assert_eq!(response["result"]["pagination"]["total_rows"], 5);
    assert_eq!(response["result"]["pagination"]["has_more"], true);
    let requests = server.finish();
    assert!(requests[0].ends_with("SELECT n FROM many_rows ORDER BY n"));
}

fn session_query_params(host: &str, session_id: &str, query: &str) -> Value {
    json!({
        "params": {
            "driver": "trino",
            "host": host,
            "database": "memory",
            "username": "tester"
        },
        "session_id": session_id,
        "query": query
    })
}

#[test]
fn session_properties_persist_clear_and_remain_isolated_by_session_id() {
    let server = MockServer::start(vec![
        MockResponse::json("POST", "/v1/statement", json!({"data": []}))
            .with_header("X-Trino-Set-Session", "query_max_run_time=10m")
            .with_header("X-Trino-Set-Session", "join_distribution_type=BROADCAST"),
        MockResponse::json("POST", "/v1/statement", json!({"data": []})),
        MockResponse::json("POST", "/v1/statement", json!({"data": []}))
            .with_header("X-Trino-Clear-Session", "query_max_run_time"),
        MockResponse::json("POST", "/v1/statement", json!({"data": []})),
    ]);
    let host = format!("http://{}", server.address);

    for (session_id, query) in [
        ("editor-a", "SET SESSION query_max_run_time = '10m'"),
        ("editor-b", "SHOW SESSION"),
        ("editor-a", "SHOW SESSION"),
        ("editor-a", "SELECT 1"),
    ] {
        let params = session_query_params(&host, session_id, query);
        let response = query_handler::execute_query(json!(session_id), &params);
        assert!(response.get("result").is_some());
    }

    let requests = server.finish();
    assert!(!requests[0]
        .to_ascii_lowercase()
        .contains("x-trino-session:"));
    assert!(!requests[1]
        .to_ascii_lowercase()
        .contains("x-trino-session:"));
    let third = requests[2].to_ascii_lowercase();
    assert!(
        third.contains("x-trino-session: join_distribution_type=broadcast,query_max_run_time=10m")
    );
    let fourth = requests[3].to_ascii_lowercase();
    assert!(fourth.contains("x-trino-session: join_distribution_type=broadcast"));
    assert!(!fourth.contains("query_max_run_time=10m"));
}

#[test]
fn session_properties_are_isolated_between_connections() {
    let first = MockServer::start(vec![MockResponse::json(
        "POST",
        "/v1/statement",
        json!({"data": []}),
    )
    .with_header("X-Trino-Set-Session", "query_max_run_time=10m")]);
    let second = MockServer::start(vec![MockResponse::json(
        "POST",
        "/v1/statement",
        json!({"data": []}),
    )]);

    let first_params = session_query_params(
        &format!("http://{}", first.address),
        "shared-editor-id",
        "SET SESSION query_max_run_time = '10m'",
    );
    query_handler::execute_query(json!(30), &first_params);
    let second_params = session_query_params(
        &format!("http://{}", second.address),
        "shared-editor-id",
        "SHOW SESSION",
    );
    query_handler::execute_query(json!(31), &second_params);

    first.finish();
    let second_requests = second.finish();
    assert!(!second_requests[0]
        .to_ascii_lowercase()
        .contains("x-trino-session:"));
}

#[test]
fn session_properties_are_isolated_between_coordinator_paths() {
    let server = MockServer::start(vec![
        MockResponse::json("POST", "/east/v1/statement", json!({"data": []}))
            .with_header("X-Trino-Set-Session", "query_max_run_time=10m"),
        MockResponse::json("POST", "/west/v1/statement", json!({"data": []}))
            .with_header("X-Trino-Clear-Session", "query_max_run_time"),
        MockResponse::json("POST", "/east/v1/statement", json!({"data": []})),
        MockResponse::json("POST", "/east/v1/statement", json!({"data": []})),
    ]);
    let host = format!("http://{}", server.address);
    for (index, (path, session, query)) in [
        ("/east/", "path-a", "SET SESSION query_max_run_time = '10m'"),
        ("/west/", "path-a", "RESET SESSION query_max_run_time"),
        ("/east/./", "path-a", "SHOW SESSION"),
        ("/east/", "path-b", "SHOW SESSION"),
    ]
    .into_iter()
    .enumerate()
    {
        let params = session_query_params(&format!("{host}{path}"), session, query);
        query_handler::execute_query(json!(index), &params);
    }
    let requests = server.finish();
    assert!(!requests[1]
        .to_ascii_lowercase()
        .contains("x-trino-session:"));
    assert!(requests[2]
        .to_ascii_lowercase()
        .contains("x-trino-session: query_max_run_time=10m"));
    assert!(!requests[3]
        .to_ascii_lowercase()
        .contains("x-trino-session:"));
}

#[test]
fn failed_trino_responses_do_not_change_retained_session_properties() {
    let server = MockServer::start(vec![
        MockResponse::json(
            "POST",
            "/v1/statement",
            json!({"error": {"errorName": "USER_ERROR", "message": "query failed"}}),
        )
        .with_header("X-Trino-Set-Session", "query_max_run_time=10m"),
        MockResponse::json("POST", "/v1/statement", json!({"data": []})),
    ]);
    let host = format!("http://{}", server.address);
    for query in ["SELECT invalid", "SHOW SESSION"] {
        let params = session_query_params(&host, "failed-set-session", query);
        query_handler::execute_query(json!(32), &params);
    }
    let requests = server.finish();
    assert!(!requests[1]
        .to_ascii_lowercase()
        .contains("x-trino-session:"));
}

#[test]
fn execute_query_returns_trino_query_diagnostics_across_pages() {
    let server = MockServer::start(vec![
        MockResponse::json(
            "POST",
            "/v1/statement",
            json!({
                "id": "20261023_123456_00001_abcd",
                "stats": {"state": "QUEUED", "queued": true, "queuedTime": "3ms"},
                "nextUri": "/v1/statement/q/1"
            }),
        ),
        MockResponse::json(
            "GET",
            "/v1/statement/q/1",
            json!({
                "id": "20261023_123456_00001_abcd",
                "stats": {"state": "RUNNING", "elapsedTime": "25ms", "completedSplits": 0},
                "nextUri": "/v1/statement/q/2"
            }),
        ),
        MockResponse::json(
            "GET",
            "/v1/statement/q/2",
            json!({
                "id": "20261023_123456_00001_abcd",
                "columns": [{"name": "answer", "type": "bigint"}],
                "data": [[42]],
                "stats": {
                    "state": "FINISHED",
                    "elapsedTime": "31ms",
                    "queuedTime": "3ms",
                    "completedSplits": 1,
                    "totalSplits": 1
                }
            }),
        ),
    ]);
    let params = json!({
        "params": {
            "driver": "trino",
            "host": format!("http://{}", server.address),
            "database": "memory",
            "username": "tester"
        },
        "query": "SELECT 42"
    });

    let response = query_handler::execute_query(json!(181), &params);
    let info = &response["result"]["query_info"];

    assert_eq!(info["query_id"], "20261023_123456_00001_abcd");
    assert_eq!(info["state"], "FINISHED");
    assert_eq!(
        info["observed_states"],
        json!(["QUEUED", "RUNNING", "FINISHED"])
    );
    assert!(info["elapsed_time_ms"].as_u64().is_some());
    assert_eq!(info["trino_stats"]["queuedTime"], "3ms");
    assert_eq!(info["trino_stats"]["completedSplits"], 1);
    server.finish();
}

#[test]
fn query_errors_include_query_id_error_code_and_sql_location() {
    let server = MockServer::start(vec![MockResponse::json(
        "POST",
        "/v1/statement",
        json!({
            "id": "20261023_123456_00002_abcd",
            "error": {
                "errorName": "SYNTAX_ERROR",
                "message": "mismatched input 'FROM'",
                "errorCode": 1,
                "errorType": "USER_ERROR",
                "errorLocation": {"lineNumber": 1, "columnNumber": 8},
                "failureInfo": {"message": "parser rejected the statement"}
            }
        }),
    )]);
    let mut client = server.client();
    let error = client.run_query("SELECT FROM").expect_err("query fails");

    assert!(error.message.contains("20261023_123456_00002_abcd"));
    assert!(error.message.contains("SYNTAX_ERROR"));
    assert!(error.message.contains("code 1"));
    assert!(error.message.contains("USER_ERROR"));
    assert!(error.message.contains("line 1, column 8"));
    assert!(error.message.contains("parser rejected the statement"));
    server.finish();
}

#[test]
fn execute_query_honors_an_explicit_offset() {
    let server = MockServer::start(vec![MockResponse::json(
        "POST",
        "/v1/statement",
        json!({
            "columns": [{"name": "n", "type": "bigint"}],
            "data": [[1], [2], [3], [4], [5]]
        }),
    )]);
    let params = json!({
        "params": {
            "driver": "trino",
            "host": format!("http://{}", server.address),
            "database": "memory",
            "username": "tester"
        },
        "query": "SELECT n FROM many_rows ORDER BY n",
        "limit": 2,
        "offset": 3
    });

    let response = query_handler::execute_query(json!(19), &params);

    assert_eq!(response["result"]["rows"], json!([[4], [5]]));
    assert_eq!(response["result"]["pagination"]["page"], 2);
    assert_eq!(response["result"]["pagination"]["total_rows"], 5);
    assert_eq!(response["result"]["pagination"]["has_more"], false);
    server.finish();
}

#[test]
fn explicit_offset_must_fit_a_one_based_page_before_submission() {
    let row = || {
        MockResponse::json(
            "POST",
            "/v1/statement",
            json!({"columns": [{"name": "n", "type": "bigint"}], "data": [[1]]}),
        )
    };
    let server = MockServer::start(vec![row(), row()]);
    let mut params = paged_query_params(&server.address, "SELECT 99", 1, 1);
    params["offset"] = json!(u64::MAX);
    let rejected = query_handler::execute_query(json!(1), &params);
    assert_eq!(rejected["id"], 1);
    assert_eq!(rejected["error"]["code"], -32602);

    params["query"] = json!("SELECT 1");
    for (offset, limit, page) in [(u64::MAX - 1, 1, u64::MAX), (u64::MAX, 2, u64::MAX / 2 + 1)] {
        params["offset"] = json!(offset);
        params["limit"] = json!(limit);
        let response = query_handler::execute_query(json!(2), &params);
        assert_eq!(response["result"]["pagination"]["page"], page);
        assert_eq!(response["result"]["rows"], json!([]));
    }
    for request in server.finish() {
        assert!(request.ends_with("SELECT 1"));
    }
}

#[test]
fn query_cancellation_reaches_trino_and_returns_cancelled_error() {
    assert_cancellation_reaches_trino(None, successful_result_page());
}

#[test]
fn paginated_query_cancellation_reaches_trino() {
    assert_cancellation_reaches_trino(
        Some(RowWindow {
            offset: 0,
            limit: Some(100),
        }),
        successful_result_page(),
    );
}

#[test]
fn a_result_page_404_after_delete_is_reported_as_cancellation() {
    assert_cancellation_reaches_trino(
        None,
        MockResponse::raw("GET", "/v1/statement/q/1", 404, "Not Found", ""),
    );
}

#[test]
fn failed_cancellation_does_not_mask_a_result_fetch_error() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let (get_started_tx, get_started_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let timeout = std::time::Duration::from_secs(5);
    let server = thread::spawn(move || {
        let (mut submit, _) = listener.accept().unwrap();
        assert!(read_request(&mut submit).starts_with("POST /v1/statement "));
        write_response(
            &mut submit,
            &MockResponse::json("POST", "/v1/statement", json!({"nextUri": "/page"})),
        );
        let (mut page, _) = listener.accept().unwrap();
        assert!(read_request(&mut page).starts_with("GET /page "));
        get_started_tx.send(()).unwrap();

        let (mut cancel, _) = listener.accept().unwrap();
        assert!(read_request(&mut cancel).starts_with("DELETE /page "));
        write_response(
            &mut cancel,
            &MockResponse::raw("DELETE", "/page", 403, "Forbidden", ""),
        );
        release_rx.recv_timeout(timeout).unwrap();
        write_response(
            &mut page,
            &MockResponse::raw("GET", "/page", 500, "Server Error", "fetch failed"),
        );

        let (mut cleanup, _) = listener.accept().unwrap();
        assert!(read_request(&mut cleanup).starts_with("DELETE /page "));
        write_response(
            &mut cleanup,
            &MockResponse::raw("DELETE", "/page", 204, "No Content", ""),
        );
    });

    let cancellation = QueryCancellation::default();
    let mut client = Client::connect(
        ConnectionParams::from_value(&json!({"host": format!("http://{address}")})).unwrap(),
    )
    .unwrap();
    client.set_cancellation(cancellation.clone());
    let worker = thread::spawn(move || client.run_query("SELECT 1"));
    get_started_rx.recv_timeout(timeout).unwrap();
    assert!(cancellation
        .cancel()
        .unwrap_err()
        .message
        .contains("HTTP 403"));
    release_tx.send(()).unwrap();
    let error = worker.join().unwrap().unwrap_err();
    assert_eq!(error.code, -32603);
    assert!(error.message.contains("fetch failed"), "{error}");
    server.join().unwrap();
}

fn successful_result_page() -> MockResponse {
    MockResponse::json("GET", "/v1/statement/q/1", json!({"data": [[1]]}))
}

fn assert_cancellation_reaches_trino(window: Option<RowWindow>, page_response: MockResponse) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind cancellation server");
    let address = listener.local_addr().expect("server address").to_string();
    let (get_started_tx, get_started_rx) = mpsc::channel();
    let server = thread::spawn(move || {
        let (mut submit, _) = listener.accept().expect("accept statement");
        assert!(read_request(&mut submit).starts_with("POST /v1/statement "));
        let submit_response = MockResponse::json(
            "POST",
            "/v1/statement",
            json!({
                "columns": [{"name": "n", "type": "bigint"}],
                "nextUri": "/v1/statement/q/1"
            }),
        );
        write_response(&mut submit, &submit_response);

        let (mut page, _) = listener.accept().expect("accept result page");
        assert!(read_request(&mut page).starts_with("GET /v1/statement/q/1 "));
        get_started_tx.send(()).expect("notify query test");

        let (mut cancel, _) = listener.accept().expect("accept cancellation");
        assert!(read_request(&mut cancel).starts_with("DELETE /v1/statement/q/1 "));
        write_response(
            &mut cancel,
            &MockResponse::raw("DELETE", "/v1/statement/q/1", 204, "No Content", ""),
        );
        // The client may have already dropped the GET upon DELETE acknowledgement.
        if let Err(error) = try_write_response(&mut page, &page_response) {
            assert!(
                matches!(
                    error.kind(),
                    std::io::ErrorKind::BrokenPipe | std::io::ErrorKind::ConnectionReset
                ),
                "{error}"
            );
        }
    });

    let cancellation = QueryCancellation::default();
    let worker_cancellation = cancellation.clone();
    let query = thread::spawn(move || {
        let mut client = Client::connect(ConnectionParams {
            driver: Some("trino".into()),
            host: Some(format!("http://{address}")),
            port: None,
            database: Some("memory".into()),
            username: Some("tester".into()),
            password: None,
            ssl_mode: None,
            ssl_ca: None,
            ssl_cert: None,
            ssl_key: None,
        })
        .expect("construct Trino client");
        client.set_cancellation(worker_cancellation);
        client.run_query_windowed("SELECT n", None, window)
    });

    get_started_rx
        .recv_timeout(std::time::Duration::from_secs(5))
        .expect("query should start fetching a page");
    cancellation.cancel().expect("Trino accepts cancellation");
    server.join().expect("cancellation server completes");
    let error = query
        .join()
        .expect("query worker completes")
        .expect_err("cancelled query should not return results");
    assert_eq!(
        error.code, -32800,
        "unexpected cancellation response: {error}"
    );
    assert_eq!(error.message, "query cancelled");
}

#[test]
fn cancellation_during_statement_submission_cancels_after_trino_returns_next_uri() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind cancellation server");
    let address = listener.local_addr().expect("server address").to_string();
    let (submit_started_tx, submit_started_rx) = mpsc::channel();
    let (cancel_requested_tx, cancel_requested_rx) = mpsc::channel::<()>();
    let server = thread::spawn(move || {
        let (mut submit, _) = listener.accept().expect("accept statement");
        assert!(read_request(&mut submit).starts_with("POST /v1/statement "));
        submit_started_tx.send(()).expect("notify query test");
        // Hold the POST response until cancellation was requested, so the
        // query is still in submission when it is cancelled. Answering
        // immediately let the worker race ahead and fetch the next page.
        cancel_requested_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("cancellation should be requested during submission");
        write_response(
            &mut submit,
            &MockResponse::json(
                "POST",
                "/v1/statement",
                json!({"nextUri": "/v1/statement/q/1"}),
            ),
        );

        let (mut cancel, _) = listener.accept().expect("accept cancellation");
        assert!(read_request(&mut cancel).starts_with("DELETE /v1/statement/q/1 "));
        write_response(
            &mut cancel,
            &MockResponse::raw("DELETE", "/v1/statement/q/1", 204, "No Content", ""),
        );
    });

    let cancellation = QueryCancellation::default();
    let worker_cancellation = cancellation.clone();
    let query = thread::spawn(move || {
        let mut client = Client::connect(ConnectionParams {
            driver: Some("trino".into()),
            host: Some(format!("http://{address}")),
            port: None,
            database: Some("memory".into()),
            username: Some("tester".into()),
            password: None,
            ssl_mode: None,
            ssl_ca: None,
            ssl_cert: None,
            ssl_key: None,
        })
        .expect("construct Trino client");
        client.set_cancellation(worker_cancellation);
        client.run_query("SELECT count(*) FROM slow_table")
    });

    submit_started_rx
        .recv_timeout(std::time::Duration::from_secs(5))
        .expect("statement should be submitted");
    cancellation.cancel().expect("mark query as cancelled");
    cancel_requested_tx
        .send(())
        .expect("release the statement response");
    server.join().expect("cancellation server completes");
    let error = query
        .join()
        .expect("query worker completes")
        .expect_err("cancelled query should not return results");
    assert_eq!(
        error.code, -32800,
        "unexpected cancellation response: {error}"
    );
    assert_eq!(error.message, "query cancelled");
}

#[test]
fn cancelled_statement_is_not_retried_after_a_rate_limit_rejection() {
    let error = cancel_during_failed_submission(rate_limited("0"));
    assert_eq!(error.code, -32800);
}

#[test]
fn cancellation_during_an_ambiguous_write_still_reports_uncertainty() {
    let error = cancel_during_failed_submission(MockResponse::raw(
        "POST",
        "/v1/statement",
        504,
        "Gateway Timeout",
        "",
    ));
    assert_eq!(error.code, -32603);
    assert!(error.message.contains("outcome is unknown"), "{error}");
}

fn cancel_during_failed_submission(response: MockResponse) -> error::PluginError {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let timeout = std::time::Duration::from_secs(5);
    let (post_tx, post_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let (finished_tx, finished_rx) = mpsc::channel();
    let server = thread::spawn(move || {
        let (mut post, _) = listener.accept().unwrap();
        assert!(read_request(&mut post).starts_with("POST /v1/statement "));
        post_tx.send(()).unwrap();
        release_rx.recv_timeout(timeout).unwrap();
        write_response(&mut post, &response);
        // If the client retries, let it finish so the test can report the
        // unexpected POST instead of hanging on a request with no response.
        listener.set_nonblocking(true).unwrap();
        let deadline = std::time::Instant::now() + timeout;
        loop {
            match listener.accept() {
                Ok((mut stream, _)) => {
                    let request = read_request(&mut stream);
                    write_response(
                        &mut stream,
                        &MockResponse::json("POST", "/v1/statement", json!({"data": [[1]]})),
                    );
                    panic!("unexpected request after cancellation: {request}");
                }
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    assert!(std::time::Instant::now() < deadline, "query did not finish");
                    if finished_rx
                        .recv_timeout(std::time::Duration::from_millis(10))
                        .is_ok()
                    {
                        break;
                    }
                }
                Err(error) => panic!("mock listener: {error}"),
            }
        }
    });

    let cancellation = QueryCancellation::default();
    let mut client = Client::connect(
        ConnectionParams::from_value(&json!({"host": format!("http://{address}")})).unwrap(),
    )
    .unwrap();
    client.set_cancellation(cancellation.clone());
    let worker = thread::spawn(move || client.run_query("INSERT INTO audit_retry VALUES (17)"));
    post_rx.recv_timeout(timeout).unwrap();
    cancellation.cancel().unwrap();
    release_tx.send(()).unwrap();
    let result = worker.join().unwrap();
    let _ = finished_tx.send(());
    server.join().unwrap();
    result.expect_err("submission should not succeed")
}

#[test]
fn stdio_stays_responsive_while_cancel_delete_is_pending() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind cancellation server");
    let address = listener.local_addr().expect("server address").to_string();
    let (get_started_tx, get_started_rx) = mpsc::channel();
    let (delete_started_tx, delete_started_rx) = mpsc::channel();
    let (release_delete_tx, release_delete_rx) = mpsc::channel();
    let (release_page_tx, release_page_rx) = mpsc::channel();
    let server = thread::spawn(move || {
        let (mut submit, _) = listener.accept().expect("accept statement");
        assert!(read_request(&mut submit).starts_with("POST /v1/statement "));
        write_response(
            &mut submit,
            &MockResponse::json(
                "POST",
                "/v1/statement",
                json!({"nextUri": "/v1/statement/q/1"}),
            ),
        );

        let (mut page, _) = listener.accept().expect("accept result page");
        assert!(read_request(&mut page).starts_with("GET /v1/statement/q/1 "));
        get_started_tx.send(()).expect("notify plugin test");

        let (mut cancel, _) = listener.accept().expect("accept cancellation");
        assert!(read_request(&mut cancel).starts_with("DELETE /v1/statement/q/1 "));
        delete_started_tx.send(()).expect("notify plugin test");
        release_delete_rx
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("DELETE stays pending until the plugin answers ping");
        write_response(
            &mut cancel,
            &MockResponse::raw("DELETE", "/v1/statement/q/1", 204, "No Content", ""),
        );
        // Keep the GET open until the plugin has returned cancellation.
        release_page_rx
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("query replies without waiting for the pending GET");
        drop(page);
    });

    let mut plugin = Command::new(env!("CARGO_BIN_EXE_trino-plugin"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("start plugin process");
    let request = json!({
        "jsonrpc": "2.0",
        "id": 42,
        "method": "execute_query",
        "params": {
            "params": {
                "driver": "trino",
                "host": format!("http://{address}"),
                "database": "memory",
                "username": "tester"
            },
            "query": "SELECT count(*) FROM slow_table"
        }
    });
    let cancel = json!({
        "jsonrpc": "2.0",
        "method": "cancel",
        "params": {"id": 42}
    });
    let mut stdin = plugin.stdin.take().expect("plugin stdin");
    writeln!(stdin, "{request}").expect("send query request");
    get_started_rx
        .recv_timeout(std::time::Duration::from_secs(5))
        .expect("plugin should request a result page");
    writeln!(stdin, "{cancel}").expect("send cancellation notification");
    delete_started_rx
        .recv_timeout(std::time::Duration::from_secs(5))
        .expect("plugin should send the DELETE");
    let ping = json!({"jsonrpc": "2.0", "id": 43, "method": "ping"});
    writeln!(stdin, "{ping}").expect("ping the plugin while DELETE is pending");

    let stdout = plugin.stdout.take().expect("plugin stdout");
    let (response_tx, response_rx) = mpsc::channel();
    let reader = thread::spawn(move || {
        for line in BufReader::new(stdout).lines() {
            response_tx
                .send(line.expect("read plugin response"))
                .expect("deliver plugin response");
        }
    });
    let ping_response = response_rx
        .recv_timeout(std::time::Duration::from_secs(5))
        .expect("plugin should answer ping while DELETE is pending");
    assert_eq!(
        serde_json::from_str::<Value>(&ping_response).expect("valid ping response"),
        json!({"jsonrpc": "2.0", "id": 43, "result": null})
    );
    release_delete_tx
        .send(())
        .expect("release the pending DELETE");

    let response = response_rx
        .recv_timeout(std::time::Duration::from_secs(5))
        .expect("plugin should reply to the original request");
    let response: Value = serde_json::from_str(&response).expect("valid JSON-RPC response");
    assert_eq!(response["id"], json!(42));
    assert_eq!(response["error"]["code"], json!(-32800));
    release_page_tx.send(()).expect("release the pending GET");

    drop(stdin);
    assert!(plugin.wait().expect("plugin exits").success());
    reader.join().expect("stdout reader completes");
    server.join().expect("mock Trino server completes");
}

#[test]
fn metadata_does_not_delay_stdio_ping_or_query_cancellation() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock coordinator");
    let address = listener.local_addr().unwrap().to_string();
    let (page_tx, page_rx) = mpsc::channel();
    let (metadata_tx, metadata_rx) = mpsc::channel();
    let (deleted_tx, deleted_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let timeout = std::time::Duration::from_secs(10);
    let server = thread::spawn(move || {
        let (mut submit, _) = listener.accept().unwrap();
        assert!(read_request(&mut submit).starts_with("POST /v1/statement "));
        write_response(
            &mut submit,
            &MockResponse::json("POST", "/v1/statement", json!({"nextUri": "/page"})),
        );
        let (mut page, _) = listener.accept().unwrap();
        assert!(read_request(&mut page).starts_with("GET /page "));
        // Headers have arrived, but the response body never completes.
        page.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n{")
            .unwrap();
        page_tx.send(()).unwrap();

        let (mut metadata, _) = listener.accept().unwrap();
        assert!(read_request(&mut metadata).ends_with("SHOW CATALOGS"));
        metadata_tx.send(()).unwrap();
        let (mut cancel, _) = listener.accept().unwrap();
        assert!(read_request(&mut cancel).starts_with("DELETE /page "));
        deleted_tx.send(()).unwrap();
        write_response(
            &mut cancel,
            &MockResponse::raw("DELETE", "/page", 204, "No Content", ""),
        );
        release_rx
            .recv_timeout(timeout)
            .expect("test releases catalog lookup");
        drop(page);
        write_response(
            &mut metadata,
            &MockResponse::json("POST", "/v1/statement", json!({"data": [["memory"]]})),
        );
    });

    let mut plugin = Command::new(env!("CARGO_BIN_EXE_trino-plugin"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("start plugin process");
    let mut stdin = plugin.stdin.take().unwrap();
    let stdout = plugin.stdout.take().unwrap();
    let (response_tx, response_rx) = mpsc::channel();
    let reader = thread::spawn(move || {
        for line in BufReader::new(stdout).lines() {
            let response = serde_json::from_str::<Value>(&line.unwrap()).unwrap();
            if response_tx.send(response).is_err() {
                break;
            }
        }
    });
    let connection = json!({"host": format!("http://{address}"), "database": "memory"});
    writeln!(
        stdin,
        "{}",
        json!({"jsonrpc": "2.0", "id": 1, "method": "execute_query",
        "params": {"params": connection, "query": "SELECT 1"}})
    )
    .unwrap();
    page_rx
        .recv_timeout(timeout)
        .expect("result GET is pending");
    writeln!(
        stdin,
        "{}",
        json!({"jsonrpc": "2.0", "id": 2, "method": "get_databases",
        "params": {"params": connection}})
    )
    .unwrap();
    metadata_rx
        .recv_timeout(timeout)
        .expect("catalog request is pending");
    writeln!(
        stdin,
        "{}",
        json!({"jsonrpc": "2.0", "method": "cancel", "params": {"id": 1}})
    )
    .unwrap();
    writeln!(
        stdin,
        "{}",
        json!({"jsonrpc": "2.0", "id": 3, "method": "ping"})
    )
    .unwrap();
    deleted_rx
        .recv_timeout(timeout)
        .expect("DELETE arrives before metadata completes");
    let mut responses = [
        response_rx.recv_timeout(timeout).unwrap(),
        response_rx.recv_timeout(timeout).unwrap(),
    ];
    responses.sort_by_key(|response| response["id"].as_u64());
    assert_eq!(responses[0]["id"], 1);
    assert_eq!(responses[0]["error"]["code"], -32800);
    assert_eq!(
        responses[1],
        json!({"jsonrpc": "2.0", "id": 3, "result": null})
    );
    release_tx.send(()).unwrap();
    assert_eq!(
        response_rx.recv_timeout(timeout).unwrap(),
        json!({"jsonrpc": "2.0", "id": 2, "result": ["memory"]})
    );

    drop(stdin);
    assert!(plugin.wait().unwrap().success());
    reader.join().unwrap();
    server.join().unwrap();
}

fn paged_query_params(address: &str, query: &str, limit: u64, page: u64) -> Value {
    json!({
        "params": {
            "driver": "trino",
            "host": format!("http://{address}"),
            "database": "memory",
            "username": "tester"
        },
        "query": query,
        "limit": limit,
        "page": page
    })
}

#[test]
fn paginated_query_stops_after_the_page_and_releases_the_trino_query() {
    let server = MockServer::start(vec![
        MockResponse::json(
            "POST",
            "/v1/statement",
            json!({
                "id": "q",
                "columns": [{"name": "n", "type": "bigint"}],
                "data": [[1], [2]],
                "nextUri": "/v1/statement/q/1"
            }),
        ),
        MockResponse::json(
            "GET",
            "/v1/statement/q/1",
            json!({"data": [[3], [4]], "nextUri": "/v1/statement/q/2"}),
        ),
        // /v1/statement/q/2 is never fetched: the query is released instead.
        MockResponse::raw("DELETE", "/v1/statement/q/2", 204, "No Content", ""),
    ]);

    let response = query_handler::execute_query(
        json!(40),
        &paged_query_params(&server.address, "SELECT n FROM big ORDER BY n", 2, 1),
    );

    let result = &response["result"];
    assert_eq!(result["rows"], json!([[1], [2]]), "{response}");
    assert_eq!(result["pagination"]["has_more"], true);
    assert_eq!(result["pagination"]["total_rows"], Value::Null);
    assert_eq!(result["query_info"]["fetch_stopped_early"], true);
    let requests = server.finish();
    assert_eq!(requests.len(), 3);
    assert!(requests[2].starts_with("DELETE /v1/statement/q/2 "));
}

#[test]
fn early_paging_returns_collected_rows_when_the_first_delete_stalls() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock server");
    let address = listener.local_addr().expect("server address").to_string();
    let (delete_started_tx, delete_started_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let server = thread::spawn(move || {
        let (mut statement, _) = listener.accept().expect("accept statement");
        assert!(read_request(&mut statement).starts_with("POST /v1/statement "));
        write_response(
            &mut statement,
            &MockResponse::json(
                "POST",
                "/v1/statement",
                json!({
                    "id": "q", "columns": [{"name": "n", "type": "bigint"}],
                    "data": [[1], [2]], "nextUri": "/v1/statement/q/1"
                }),
            ),
        );

        let (mut cleanup, _) = listener.accept().expect("accept cleanup");
        assert!(read_request(&mut cleanup).starts_with("DELETE /v1/statement/q/1 "));
        delete_started_tx.send(()).expect("notify test");
        // Deliberately never respond to DELETE. Release the fixture even on baseline failure.
        release_rx
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("test releases the stalled cleanup");
    });

    let (done_tx, done_rx) = mpsc::channel();
    let worker = thread::spawn(move || {
        let result = query_handler::execute_query(
            json!(40),
            &paged_query_params(&address, "SELECT n FROM big ORDER BY n", 1, 1),
        );
        let _ = done_tx.send(result);
    });
    delete_started_rx
        .recv_timeout(std::time::Duration::from_secs(3))
        .expect("started automatic cleanup");
    let response = done_rx.recv_timeout(std::time::Duration::from_secs(5));
    release_tx.send(()).expect("release the fixture");
    server.join().expect("mock server thread");
    worker.join().expect("query worker");
    let response = response.expect("a ready page must return while the cleanup is still stalled");
    let result = &response["result"];
    assert_eq!(result["rows"], json!([[1]]), "{response}");
    assert_eq!(result["pagination"]["has_more"], true);
    assert_eq!(result["pagination"]["total_rows"], Value::Null);
    assert_eq!(result["query_info"]["fetch_stopped_early"], true);
}

#[test]
fn early_paging_retries_a_transient_delete_without_fetching_more_rows() {
    for (status, reason) in [(204, "No Content"), (404, "Not Found")] {
        let requests = run_early_page_with_cleanup(vec![
            MockResponse::raw(
                "DELETE",
                "/v1/statement/q/1",
                503,
                "Service Unavailable",
                "",
            ),
            MockResponse::raw("DELETE", "/v1/statement/q/1", status, reason, ""),
        ]);
        assert_eq!(requests.len(), 3);
    }
}

#[test]
fn early_paging_limits_retries_when_delete_keeps_failing() {
    let requests = run_early_page_with_cleanup(
        (0..3)
            .map(|_| {
                MockResponse::raw(
                    "DELETE",
                    "/v1/statement/q/1",
                    503,
                    "Service Unavailable",
                    "",
                )
            })
            .collect(),
    );
    assert_eq!(requests.len(), 4);
}

#[test]
fn early_paging_does_not_retry_delete_before_a_long_retry_after() {
    let requests = run_early_page_with_cleanup(vec![MockResponse::raw(
        "DELETE",
        "/v1/statement/q/1",
        503,
        "Service Unavailable",
        "",
    )
    .with_header("Retry-After", "30")]);
    assert_eq!(requests.len(), 2);
}

fn run_early_page_with_cleanup(mut cleanup: Vec<MockResponse>) -> Vec<String> {
    cleanup.insert(
        0,
        MockResponse::json(
            "POST",
            "/v1/statement",
            json!({"id": "q", "columns": [{"name": "n", "type": "bigint"}],
               "data": [[1], [2]], "nextUri": "/v1/statement/q/1"}),
        ),
    );
    let server = MockServer::start(cleanup);
    let response = query_handler::execute_query(
        json!(40),
        &paged_query_params(&server.address, "SELECT n FROM big ORDER BY n", 1, 1),
    );
    let result = &response["result"];
    assert_eq!(result["rows"], json!([[1]]), "{response}");
    assert_eq!(result["pagination"]["has_more"], true);
    assert_eq!(result["query_info"]["fetch_stopped_early"], true);
    // A missing request must fail the test rather than hang on the mock accept.
    let (done_tx, done_rx) = mpsc::channel();
    thread::spawn(move || {
        let _ = done_tx.send(server.finish());
    });
    done_rx
        .recv_timeout(std::time::Duration::from_secs(3))
        .expect("expected cleanup requests")
}

#[test]
fn windowed_collection_retains_only_rows_inside_the_window() {
    let server = MockServer::start(vec![
        MockResponse::json(
            "POST",
            "/v1/statement",
            json!({
                "columns": [{"name": "n", "type": "bigint"}],
                "data": [[1], [2]],
                "nextUri": "/v1/statement/q/1"
            }),
        ),
        MockResponse::json(
            "GET",
            "/v1/statement/q/1",
            json!({"data": [[3], [4]], "nextUri": "/v1/statement/q/2"}),
        ),
        MockResponse::json(
            "GET",
            "/v1/statement/q/2",
            json!({"data": [[5], [6]], "nextUri": "/v1/statement/q/3"}),
        ),
        MockResponse::raw("DELETE", "/v1/statement/q/3", 204, "No Content", ""),
    ]);
    let mut client = server.client();

    // Page 2 of size 2: rows 3 and 4. Row 5 proves more rows exist.
    let result = client
        .run_query_windowed(
            "SELECT n FROM big ORDER BY n",
            None,
            Some(RowWindow {
                offset: 2,
                limit: Some(2),
            }),
        )
        .expect("windowed query");

    assert_eq!(result.rows, vec![json!([3]), json!([4])]);
    assert_eq!(result.rows_seen, 6);
    assert!(result.stopped_early);
    server.finish();
}

#[test]
fn paginated_query_reports_exact_total_when_trino_finishes_first() {
    let server = MockServer::start(vec![
        MockResponse::json(
            "POST",
            "/v1/statement",
            json!({
                "columns": [{"name": "n", "type": "bigint"}],
                "data": [[1], [2]],
                "nextUri": "/v1/statement/q/1"
            }),
        ),
        MockResponse::json("GET", "/v1/statement/q/1", json!({"data": [[3]]})),
    ]);

    // Page 3 of size 2 is past the end of a 3-row result.
    let response = query_handler::execute_query(
        json!(41),
        &paged_query_params(&server.address, "SELECT n FROM small ORDER BY n", 2, 3),
    );

    let result = &response["result"];
    assert_eq!(result["rows"], json!([]), "{response}");
    assert_eq!(result["pagination"]["total_rows"], 3);
    assert_eq!(result["pagination"]["has_more"], false);
    assert_eq!(result["query_info"]["fetch_stopped_early"], false);
    server.finish();
}

#[test]
fn paginated_write_statement_runs_to_completion() {
    let server = MockServer::start(vec![
        MockResponse::json(
            "POST",
            "/v1/statement",
            json!({
                "updateType": "INSERT",
                "columns": [{"name": "rows", "type": "bigint"}],
                "data": [[1], [2], [3]],
                "nextUri": "/v1/statement/q/1"
            }),
        ),
        MockResponse::json(
            "GET",
            "/v1/statement/q/1",
            json!({"updateType": "INSERT", "updateCount": 3}),
        ),
    ]);

    let response = query_handler::execute_query(
        json!(42),
        &paged_query_params(&server.address, "INSERT INTO t SELECT * FROM s", 1, 1),
    );

    let result = &response["result"];
    assert_eq!(result["affected_rows"], 3, "{response}");
    assert_eq!(result["rows"], json!([[1]]));
    assert_eq!(result["query_info"]["fetch_stopped_early"], false);
    let requests = server.finish();
    assert!(
        requests
            .iter()
            .all(|request| !request.starts_with("DELETE ")),
        "write statements must not be released early"
    );
}

#[test]
fn unpaginated_query_still_collects_every_row() {
    let server = MockServer::start(vec![
        MockResponse::json(
            "POST",
            "/v1/statement",
            json!({
                "columns": [{"name": "n", "type": "bigint"}],
                "data": [[1], [2]],
                "nextUri": "/v1/statement/q/1"
            }),
        ),
        MockResponse::json("GET", "/v1/statement/q/1", json!({"data": [[3]]})),
    ]);
    let params = json!({
        "params": {
            "driver": "trino",
            "host": format!("http://{}", server.address),
            "database": "memory",
            "username": "tester"
        },
        "query": "SELECT n FROM small"
    });

    let response = query_handler::execute_query(json!(43), &params);

    assert_eq!(response["result"]["rows"], json!([[1], [2], [3]]));
    assert_eq!(response["result"]["pagination"], Value::Null);
    server.finish();
}

#[test]
fn null_error_on_submission_and_pages_succeeds_and_applies_session() {
    let server = MockServer::start(vec![
        MockResponse::json(
            "POST",
            "/v1/statement",
            json!({
                "id": "q",
                "stats": {"state": "RUNNING"},
                "nextUri": "/v1/statement/q/1",
                "error": Value::Null
            }),
        )
        .with_header("X-Trino-Set-Session", "query_max_run_time=10s"),
        MockResponse::json(
            "GET",
            "/v1/statement/q/1",
            json!({
                "id": "q",
                "stats": {"state": "FINISHED"},
                "columns": [{"name": "n", "type": "integer"}],
                "data": [[1]],
                "warnings": [],
                "error": Value::Null
            }),
        ),
        MockResponse::json(
            "POST",
            "/v1/statement",
            json!({
                "id": "q2",
                "stats": {"state": "FINISHED"},
                "columns": [{"name": "n", "type": "integer"}],
                "data": [[2]],
                "warnings": [],
                "error": Value::Null
            }),
        ),
    ]);
    let host = format!("http://{}", server.address);
    let session_id = "null-error-session-persistence";
    let first = query_handler::execute_query(
        json!(44),
        &session_query_params(&host, session_id, "SELECT 1"),
    );
    assert_eq!(first["result"]["rows"], json!([[1]]), "{first}");

    let second = query_handler::execute_query(
        json!(45),
        &session_query_params(&host, session_id, "SELECT 2"),
    );
    assert_eq!(second["result"]["rows"], json!([[2]]), "{second}");

    let requests = server.finish();
    assert!(
        requests[2]
            .to_ascii_lowercase()
            .contains("x-trino-session: query_max_run_time=10s"),
        "expected persisted session header on second POST, got: {}",
        requests[2]
    );
}
