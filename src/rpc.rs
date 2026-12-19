//! JSON-RPC dispatch and response helpers.

use serde_json::{json, Value};

use crate::client::QueryCancellation;
use crate::handlers;

/// Non-query methods that perform blocking coordinator I/O.
pub fn uses_coordinator_for_metadata(method: &str) -> bool {
    matches!(
        method,
        "test_connection"
            | "get_databases"
            | "get_schemas"
            | "get_tables"
            | "get_columns"
            | "get_views"
            | "get_view_definition"
            | "get_view_columns"
            | "get_schema_snapshot"
            | "get_all_columns_batch"
    )
}

/// Parse one JSON-RPC line and return the response value (serialised
/// downstream by `main.rs`), or `None` when the line is a notification.
/// Never panics — parse errors and method failures are surfaced as JSON-RPC
/// error responses.
pub fn handle_line(line: &str) -> Option<Value> {
    handle_line_with_cancellation(line, None)
}

pub fn handle_line_with_cancellation(
    line: &str,
    cancellation: Option<QueryCancellation>,
) -> Option<Value> {
    let request: Value = match serde_json::from_str(line) {
        Ok(v) => v,
        Err(err) => {
            return Some(error_response(
                Value::Null,
                -32700,
                &format!("parse error: {err}"),
            ))
        }
    };

    // JSON-RPC 2.0 §4.1: a request object without an `id` member is a
    // notification — dispatch it, but never answer. An explicit `"id": null`
    // is still a request and keeps its reply.
    let notification = request.get("method").is_some() && request.get("id").is_none();

    let id = request.get("id").cloned().unwrap_or(Value::Null);
    let method = request
        .get("method")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let params = request.get("params").cloned().unwrap_or(Value::Null);

    let response = match method.as_str() {
        "initialize" => ok_response(id, Value::Null),
        "ping" => ok_response(id, Value::Null),
        "test_connection" => handlers::query::test_connection(id, &params),

        // Metadata discovery is backed by Trino's catalog and information_schema queries.
        "get_databases" => handlers::metadata::get_databases(id, &params),
        "get_schemas" => handlers::metadata::get_schemas(id, &params),
        "get_tables" => handlers::metadata::get_tables(id, &params),
        "get_columns" => handlers::metadata::get_columns(id, &params),
        "get_foreign_keys" => handlers::metadata::get_foreign_keys(id, &params),
        "get_indexes" => handlers::metadata::get_indexes(id, &params),
        "get_views" => handlers::metadata::get_views(id, &params),
        "get_view_definition" => handlers::metadata::get_view_definition(id, &params),
        "get_view_columns" => handlers::metadata::get_view_columns(id, &params),
        "get_routines" => handlers::metadata::get_routines(id, &params),
        "get_routine_parameters" => handlers::metadata::get_routine_parameters(id, &params),
        "get_routine_definition" => handlers::metadata::get_routine_definition(id, &params),
        "get_schema_snapshot" => handlers::metadata::get_schema_snapshot(id, &params),
        "get_all_columns_batch" => handlers::metadata::get_all_columns_batch(id, &params),
        "get_all_foreign_keys_batch" => handlers::metadata::get_all_foreign_keys_batch(id, &params),

        // View discovery is supported; view mutation is not implemented yet.
        "create_view" | "alter_view" | "drop_view" => error_response(
            id,
            -32601,
            "Method not found: view mutation is not supported",
        ),

        // Query execution uses Trino's paginated client protocol.
        "execute_query" => match cancellation {
            Some(cancellation) => {
                handlers::query::execute_query_with_cancellation(id, &params, cancellation)
            }
            None => handlers::query::execute_query(id, &params),
        },
        "explain_query" => handlers::query::explain_query(id, &params),

        // CRUD.
        "insert_record" => handlers::crud::insert_record(id, &params),
        "update_record" => handlers::crud::update_record(id, &params),
        "delete_record" => handlers::crud::delete_record(id, &params),

        // DDL.
        "get_create_table_sql" => handlers::ddl::get_create_table_sql(id, &params),
        "get_add_column_sql" => handlers::ddl::get_add_column_sql(id, &params),
        "get_alter_column_sql" => handlers::ddl::get_alter_column_sql(id, &params),
        "get_create_index_sql" => handlers::ddl::get_create_index_sql(id, &params),
        "get_create_foreign_key_sql" => handlers::ddl::get_create_foreign_key_sql(id, &params),
        "drop_index" => handlers::ddl::drop_index(id, &params),
        "drop_foreign_key" => handlers::ddl::drop_foreign_key(id, &params),

        other => not_implemented(id, other),
    };

    (!notification).then_some(response)
}

pub fn ok_response(id: Value, result: Value) -> Value {
    json!({
        "jsonrpc": "2.0",
        "result": result,
        "id": id,
    })
}

pub fn error_response(id: Value, code: i64, message: &str) -> Value {
    json!({
        "jsonrpc": "2.0",
        "error": { "code": code, "message": message },
        "id": id,
    })
}

pub fn not_implemented(id: Value, method: &str) -> Value {
    error_response(
        id,
        -32601,
        &format!("method '{method}' is not implemented by this plugin yet"),
    )
}
