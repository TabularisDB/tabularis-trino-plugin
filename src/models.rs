//! Shared request/response shapes.
//!
//! These mirror the `ConnectionParams` struct the host sends. Keep fields
//! optional — different database types leave different fields blank.

use serde_json::Value;

use crate::error::PluginError;

#[derive(Debug, Clone)]
pub struct ConnectionParams {
    pub driver: Option<String>,
    pub host: Option<String>,
    pub port: Option<u16>,
    pub database: Option<String>,
    pub username: Option<String>,
    pub password: Option<String>,
    pub ssl_mode: Option<String>,
    pub ssl_ca: Option<String>,
    pub ssl_cert: Option<String>,
    pub ssl_key: Option<String>,
}

impl ConnectionParams {
    pub fn from_value(value: &Value) -> Result<Self, PluginError> {
        let obj = value.as_object();
        let get_str = |k: &str| {
            obj.and_then(|o| o.get(k))
                .and_then(Value::as_str)
                .map(str::to_string)
        };
        let port = match obj.and_then(|o| o.get("port")) {
            None | Some(Value::Null) => None,
            Some(value) => Some(
                value
                    .as_u64()
                    .and_then(|p| u16::try_from(p).ok())
                    .ok_or_else(|| {
                        PluginError::invalid_params("port must be an integer from 0 to 65535")
                    })?,
            ),
        };

        Ok(Self {
            driver: get_str("driver"),
            host: get_str("host"),
            port,
            database: get_str("database"),
            username: get_str("username"),
            password: get_str("password"),
            ssl_mode: get_str("ssl_mode"),
            ssl_ca: get_str("ssl_ca"),
            ssl_cert: get_str("ssl_cert"),
            ssl_key: get_str("ssl_key"),
        })
    }
}

/// Extract the nested `params` object for RPCs that take connection settings.
/// Tabularis sends these settings in `params.params`.
pub fn inner_params(value: &Value) -> &Value {
    value.get("params").unwrap_or(&Value::Null)
}

/// Active Trino query mapped to the Tabularis host `ServerSession` contract.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerSession {
    pub id: String,
    pub user: String,
    pub host: Option<String>,
    pub database: Option<String>,
    pub command: Option<String>,
    pub duration_ms: Option<u64>,
    pub state: Option<String>,
    pub query: Option<String>,
    pub is_current: bool,
}

impl ServerSession {
    pub fn to_json(&self) -> Value {
        serde_json::json!({
            "id": self.id,
            "user": self.user,
            "host": self.host,
            "database": self.database,
            "command": self.command,
            "duration_ms": self.duration_ms,
            "state": self.state,
            "query": self.query,
            "is_current": self.is_current,
        })
    }
}
