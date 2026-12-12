//! Trino's HTTP client protocol.
//!
//! A statement is submitted to `/v1/statement`; result pages are then fetched
//! from the `nextUri` returned by Trino. The client keeps the last `nextUri`
//! so callers can cancel an in-flight query with `cancel_query`.

use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::time::{Duration, Instant, SystemTime};

use reqwest::blocking::{Client as HttpClient, RequestBuilder, Response};
use reqwest::header::RETRY_AFTER;
use reqwest::StatusCode;
use serde_json::Value;

use crate::auth::{self, AuthenticationKind, Credentials, SslVerification};
use crate::error::PluginError;
use crate::models::ConnectionParams;

const DEFAULT_PORT: u16 = 8080;
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
const RATE_LIMIT_RETRY_BUDGET: Duration = Duration::from_secs(30);
const DEFAULT_RETRY_DELAY: Duration = Duration::from_millis(100);
const MAX_TRANSIENT_RETRIES: usize = 5;

/// Session properties are process-local. Tabularis keeps one plugin process
/// alive for a connection session, so the host releasing that process also
/// releases its retained Trino state.
static TRINO_SESSION_PROPERTIES: OnceLock<Mutex<HashMap<SessionKey, BTreeMap<String, String>>>> =
    OnceLock::new();

fn session_properties() -> &'static Mutex<HashMap<SessionKey, BTreeMap<String, String>>> {
    TRINO_SESSION_PROPERTIES.get_or_init(|| Mutex::new(HashMap::new()))
}

#[derive(Debug, Clone, Hash, PartialEq, Eq)]
struct SessionKey {
    endpoint: String,
    user: String,
    session_id: String,
}

pub struct Client {
    http: HttpClient,
    endpoint: reqwest::Url,
    params: ConnectionParams,
    /// Value for `X-Trino-User`. With token or external authentication Trino
    /// derives the user from the token, so the header is omitted unless the
    /// user explicitly entered one.
    user: Option<String>,
    credentials: Credentials,
    external_auth: bool,
    external_auth_timeout: Duration,
    token_cache_key: String,
    session_key: Option<SessionKey>,
    cancellation: QueryCancellation,
}

/// Cancellation state shared between the stdio dispatcher and one executing
/// query. Tabularis can request cancellation while the query thread is blocked
/// waiting for the next Trino page.
#[derive(Clone, Default)]
pub struct QueryCancellation {
    signal: Arc<CancellationSignal>,
    current_query: Arc<Mutex<Option<reqwest::Url>>>,
    cancel_http: Arc<Mutex<Option<CancellationHttpContext>>>,
}

#[derive(Default)]
struct CancellationSignal {
    cancelled: Mutex<bool>,
    changed: Condvar,
}

#[derive(Clone)]
struct CancellationHttpContext {
    http: HttpClient,
    credentials: Credentials,
}

impl QueryCancellation {
    pub fn cancel(&self) -> Result<(), PluginError> {
        self.mark_cancelled();
        self.delete_current_query()
    }

    /// Mark the query immediately, returning true for the first cancel notification.
    pub(crate) fn mark_cancelled(&self) -> bool {
        let mut cancelled = self
            .signal
            .cancelled
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let first = !*cancelled;
        *cancelled = true;
        self.signal.changed.notify_all();
        first
    }

    /// Release the tracked Trino query without marking it as cancelled by
    /// the user, e.g. once a paginated request has all the rows it needs.
    fn abandon(&self) -> Result<(), PluginError> {
        self.delete_current_query()
    }

    pub(crate) fn delete_current_query(&self) -> Result<(), PluginError> {
        // Keep this lock through DELETE so the query worker cannot race us
        // into sending a second cancellation request for the same nextUri.
        let mut current_query = self
            .current_query
            .lock()
            .map_err(|_| PluginError::internal("query cancellation state is unavailable"))?;
        let Some(next_uri) = current_query.as_ref().cloned() else {
            // The initial POST may still be in flight. The query thread checks
            // this flag as soon as Trino returns a nextUri.
            return Ok(());
        };
        let context = self
            .cancel_http
            .lock()
            .map_err(|_| PluginError::internal("query cancellation state is unavailable"))?
            .clone()
            .ok_or_else(|| PluginError::internal("query cancellation client is unavailable"))?;

        let response = context
            .credentials
            .apply(context.http.delete(next_uri))
            .send()
            .map_err(|error| {
                PluginError::internal(format!("could not cancel Trino query: {error}"))
            })?;
        if response.status().is_success() || response.status() == StatusCode::NOT_FOUND {
            *current_query = None;
            Ok(())
        } else {
            Err(PluginError::internal(format!(
                "Trino rejected query cancellation with HTTP {}",
                response.status()
            )))
        }
    }

    pub fn is_cancelled(&self) -> bool {
        *self
            .signal
            .cancelled
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }

    /// Wait for a retry delay, returning immediately if the user cancels.
    fn wait_for_retry(&self, delay: Duration) -> Result<(), SendError> {
        let cancelled = self
            .signal
            .cancelled
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let (cancelled, _) = self
            .signal
            .changed
            .wait_timeout_while(cancelled, delay, |cancelled| !*cancelled)
            .unwrap_or_else(|e| e.into_inner());
        if *cancelled {
            return Err(SendError::Cancelled);
        }
        Ok(())
    }

    fn attach_client(&self, http: HttpClient, credentials: Credentials) {
        if let Ok(mut context) = self.cancel_http.lock() {
            *context = Some(CancellationHttpContext { http, credentials });
        }
    }

    fn set_next_uri(&self, next_uri: Option<reqwest::Url>) {
        if let Ok(mut current_query) = self.current_query.lock() {
            *current_query = next_uri;
        }
    }
}

/// Rows a paginated request needs, as zero-based positions in the result.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RowWindow {
    pub offset: u64,
    /// `None` keeps every row from `offset` on.
    pub limit: Option<u64>,
}

impl RowWindow {
    fn contains(&self, index: u64) -> bool {
        index >= self.offset
            && self
                .limit
                .is_none_or(|limit| index < self.offset.saturating_add(limit))
    }

    /// True once a row past the window has been seen, so `has_more` is known.
    fn is_satisfied_by(&self, rows_seen: u64) -> bool {
        self.limit
            .is_some_and(|limit| rows_seen > self.offset.saturating_add(limit))
    }
}

#[derive(Debug, Default)]
pub struct QueryResult {
    /// Column names in the order reported by Trino.
    pub columns: Vec<String>,
    /// Trino type names aligned with `columns` for lossless value handling.
    pub column_types: Vec<Option<String>>,
    /// Rows in Trino's response order. With a `RowWindow`, only the rows
    /// inside the window are kept.
    pub rows: Vec<Value>,
    /// Number of rows Trino returned before collection ended, including rows
    /// discarded because they were outside the window.
    pub rows_seen: u64,
    /// True when collection stopped before Trino finished because the window
    /// was satisfied; `rows_seen` is then not the result's total row count.
    pub stopped_early: bool,
    /// Trino's update type (e.g. `INSERT`) for write statements.
    pub update_type: Option<String>,
    /// Trino's update count, when the statement reports one.
    pub update_count: Option<u64>,
    /// Trino's query identifier and most recently observed execution state.
    pub query_id: Option<String>,
    pub query_state: Option<String>,
    /// Distinct states observed while following Trino result pages.
    pub observed_states: Vec<String>,
    /// Small, UI-safe subset of Trino's query statistics.
    pub stats: Value,
    /// Wall-clock time spent submitting the query and collecting its pages.
    pub elapsed_time_ms: u64,
}

impl Client {
    /// Validate connection settings and prepare an HTTP client.
    ///
    /// This does not contact the coordinator; call `run_query` (for example
    /// with `SELECT 1`) to check that the endpoint and credentials work.
    pub fn connect(params: ConnectionParams) -> Result<Self, PluginError> {
        let host = params
            .host
            .as_deref()
            .map(str::trim)
            .filter(|host| !host.is_empty())
            .ok_or_else(|| PluginError::invalid_params("Trino coordinator host is required"))?;
        let (host, options) = auth::split_host_options(host)?;
        let host = host.trim();
        if host.is_empty() {
            return Err(PluginError::invalid_params(
                "Trino coordinator host is required",
            ));
        }

        let ssl_mode = params
            .ssl_mode
            .as_deref()
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase();
        let ssl_mode_secure = match ssl_mode.as_str() {
            "" | "disable" | "disabled" => false,
            // Tabularis serializes the SSL-tab choices with underscores, while
            // connection strings and other clients commonly use hyphens.
            "prefer" | "preferred" | "require" | "required" | "verify-ca"
            | "verify_ca" | "verify-full" | "verify_full" | "verify-identity"
            | "verify_identity" => true,
            other => {
                return Err(PluginError::invalid_params(format!(
                "unsupported ssl_mode '{other}'; use disable, prefer, require, verify_ca, or verify_identity"
            )))
            }
        };
        // SSLVerification only makes sense over TLS, so it implies SSL=true.
        let secure = options
            .ssl
            .unwrap_or(ssl_mode_secure || options.ssl_verification.is_some());

        let endpoint = coordinator_url(host, params.port, secure)?;

        if !matches!(endpoint.scheme(), "http" | "https") {
            return Err(PluginError::invalid_params(
                "Trino coordinator URL must use http or https",
            ));
        }
        if endpoint.host_str().is_none() {
            return Err(PluginError::invalid_params(
                "Trino coordinator URL must include a host",
            ));
        }
        if options.ssl_verification.is_some() && endpoint.scheme() != "https" {
            return Err(PluginError::invalid_params(
                "SSLVerification requires HTTPS; remove SSL=false or use an https:// URL",
            ));
        }

        let endpoint = endpoint
            .join("v1/statement")
            .map_err(|err| PluginError::invalid_params(format!("invalid Trino endpoint: {err}")))?;
        let explicit_user = params
            .username
            .as_deref()
            .map(str::trim)
            .filter(|name| !name.is_empty())
            .map(str::to_string);
        let password = params
            .password
            .clone()
            .filter(|password| !password.is_empty());

        let authentication = if options.external_authentication {
            Some(AuthenticationKind::External)
        } else if options.access_token.is_some() {
            Some(AuthenticationKind::Token)
        } else {
            options.authentication
        };
        let token_cache_key = format!(
            "{}|{}",
            endpoint.origin().ascii_serialization(),
            explicit_user.as_deref().unwrap_or("")
        );
        let (user, credentials, external_auth) = match authentication {
            Some(AuthenticationKind::Token) | Some(AuthenticationKind::External) => {
                let external = authentication == Some(AuthenticationKind::External);
                let label = if external {
                    "Trino external authentication"
                } else {
                    "Trino token authentication"
                };
                if endpoint.scheme() != "https" && !is_loopback(&endpoint) {
                    return Err(PluginError::invalid_params(format!(
                        "{label} requires HTTPS"
                    )));
                }
                let token = match (options.access_token.clone(), password) {
                    (Some(_), Some(_)) => {
                        return Err(PluginError::invalid_params(
                            "provide the Trino access token either as accessToken or in the password field, not both",
                        ))
                    }
                    (Some(token), None) => Some(token),
                    (None, Some(password)) if !external => Some(password),
                    (None, Some(_)) => {
                        return Err(PluginError::invalid_params(
                            "Trino external authentication does not use a password; clear the password field",
                        ))
                    }
                    (None, None) if !external => {
                        return Err(PluginError::invalid_params(
                            "Trino token authentication requires a token in the password field or the accessToken option",
                        ))
                    }
                    (None, None) => auth::cached_token(&token_cache_key),
                };
                (explicit_user, Credentials::bearer(token), external)
            }
            Some(AuthenticationKind::Password) | None => {
                if authentication == Some(AuthenticationKind::Password) && password.is_none() {
                    return Err(PluginError::invalid_params(
                        "Trino password authentication requires a password",
                    ));
                }
                let credentials = match password {
                    Some(password) => {
                        if endpoint.scheme() != "https" {
                            // Trino itself rejects passwords over plain HTTP
                            // ("Password not allowed for insecure authentication").
                            return Err(PluginError::invalid_params(
                                "Trino password authentication requires HTTPS. If this Trino server \
                                 has no authentication (for example a local Docker cluster), clear \
                                 the Password field and keep only the username. Otherwise set an SSL \
                                 mode or use an https:// host",
                            ));
                        }
                        let Some(username) = explicit_user.clone() else {
                            return Err(PluginError::invalid_params(
                                "a Trino username is required when a password is provided",
                            ));
                        };
                        Credentials::basic(username, password)
                    }
                    None => Credentials::none(),
                };
                let user = explicit_user.unwrap_or_else(|| "tabularis".to_string());
                (Some(user), credentials, false)
            }
        };

        let mut http_builder = HttpClient::builder()
            .timeout(REQUEST_TIMEOUT)
            .cookie_store(true);
        match options.ssl_verification.unwrap_or_default() {
            SslVerification::Full => {}
            SslVerification::Ca => {
                http_builder = http_builder.danger_accept_invalid_hostnames(true);
            }
            SslVerification::None => {
                http_builder = http_builder.danger_accept_invalid_certs(true);
            }
        }
        if let Some(ca) = params
            .ssl_ca
            .as_deref()
            .map(str::trim)
            .filter(|ca| !ca.is_empty())
        {
            let ca_pem = load_pem(ca, "Trino CA certificate")?;
            if !ca_pem
                .windows(b"-----BEGIN CERTIFICATE-----".len())
                .any(|window| window == b"-----BEGIN CERTIFICATE-----")
            {
                return Err(PluginError::invalid_params(
                    "invalid Trino CA certificate PEM: no CERTIFICATE block was found",
                ));
            }
            let certificate = reqwest::Certificate::from_pem(&ca_pem).map_err(|error| {
                PluginError::invalid_params(format!("invalid Trino CA certificate PEM: {error}"))
            })?;
            http_builder = http_builder.add_root_certificate(certificate);
        }

        let client_certificate = params
            .ssl_cert
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty());
        let client_key = params
            .ssl_key
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty());
        match (client_certificate, client_key) {
            (Some(certificate), Some(key)) => {
                let mut identity_pem = load_pem(certificate, "Trino client certificate")?;
                identity_pem.push(b'\n');
                identity_pem.extend(load_pem(key, "Trino client private key")?);
                let identity = reqwest::Identity::from_pem(&identity_pem).map_err(|error| {
                    PluginError::invalid_params(format!(
                        "invalid Trino client certificate or key PEM: {error}"
                    ))
                })?;
                http_builder = http_builder.identity(identity);
            }
            (Some(_), None) => {
                return Err(PluginError::invalid_params(
                    "a Trino client certificate requires its private key",
                ));
            }
            (None, Some(_)) => {
                return Err(PluginError::invalid_params(
                    "a Trino client private key requires its certificate",
                ));
            }
            (None, None) => {}
        }

        let http = http_builder
            .build()
            .map_err(|err| PluginError::internal(format!("could not create HTTP client: {err}")))?;

        let cancellation = QueryCancellation::default();
        cancellation.attach_client(http.clone(), credentials.clone());

        Ok(Self {
            http,
            endpoint,
            params,
            user,
            credentials,
            external_auth,
            external_auth_timeout: options
                .external_authentication_timeout
                .unwrap_or(auth::DEFAULT_EXTERNAL_AUTH_TIMEOUT),
            token_cache_key,
            session_key: None,
            cancellation,
        })
    }

    /// Associate this client call with a host session so Trino's session
    /// properties survive the short-lived client created for each RPC.
    pub fn set_session_id(&mut self, session_id: &str) -> Result<(), PluginError> {
        let key = SessionKey {
            endpoint: self.endpoint.origin().ascii_serialization(),
            user: self.user.clone().unwrap_or_default(),
            session_id: session_id.to_string(),
        };
        let mut sessions = session_properties()
            .lock()
            .map_err(|_| PluginError::internal("Trino session state is unavailable"))?;
        sessions.entry(key.clone()).or_default();
        self.session_key = Some(key);
        Ok(())
    }

    fn session_header(&self) -> Result<Option<String>, PluginError> {
        let Some(key) = self.session_key.as_ref() else {
            return Ok(None);
        };
        let sessions = session_properties()
            .lock()
            .map_err(|_| PluginError::internal("Trino session state is unavailable"))?;
        let Some(properties) = sessions.get(key) else {
            return Ok(None);
        };
        if properties.is_empty() {
            return Ok(None);
        }
        Ok(Some(
            properties
                .iter()
                .map(|(name, value)| format!("{name}={value}"))
                .collect::<Vec<_>>()
                .join(","),
        ))
    }

    fn apply_session_updates(&self, cleared: &[String], set: &[String]) -> Result<(), PluginError> {
        let Some(key) = self.session_key.as_ref() else {
            return Ok(());
        };
        let parsed = set
            .iter()
            .map(|header| {
                let Some((name, value)) = header.split_once('=') else {
                    return Err(PluginError::internal(
                        "Trino returned an invalid X-Trino-Set-Session header",
                    ));
                };
                let name = name.trim();
                if name.is_empty() {
                    return Err(PluginError::internal(
                        "Trino returned an empty session property name",
                    ));
                }
                Ok((name.to_string(), value.trim().to_string()))
            })
            .collect::<Result<Vec<_>, _>>()?;

        let mut sessions = session_properties()
            .lock()
            .map_err(|_| PluginError::internal("Trino session state is unavailable"))?;
        let properties = sessions.entry(key.clone()).or_default();
        for name in cleared {
            properties.remove(name.trim());
        }
        for (name, value) in parsed {
            properties.insert(name, value);
        }
        Ok(())
    }

    pub fn set_cancellation(&mut self, cancellation: QueryCancellation) {
        cancellation.attach_client(self.http.clone(), self.credentials.clone());
        self.cancellation = cancellation;
    }

    /// Submit SQL and collect all result pages until Trino removes `nextUri`.
    pub fn run_query(&mut self, sql: &str) -> Result<QueryResult, PluginError> {
        self.run_query_with_schema(sql, None)
    }

    /// Submit SQL with an optional schema context overriding the connection's
    /// default schema. Catalog context comes from `ConnectionParams::database`.
    pub fn run_query_with_schema(
        &mut self,
        sql: &str,
        schema: Option<&str>,
    ) -> Result<QueryResult, PluginError> {
        self.run_query_windowed(sql, schema, None)
    }

    /// Like `run_query_with_schema`, but only keeps the rows inside `window`.
    ///
    /// Rows outside the window are discarded as Trino pages arrive. Once a
    /// row past the window has been seen, the remaining Trino query is
    /// released (`DELETE nextUri`) and `stopped_early` is set, so a small
    /// grid page does not download or buffer the whole result. Write
    /// statements (Trino reports an `updateType`) always run to completion.
    pub fn run_query_windowed(
        &mut self,
        sql: &str,
        schema: Option<&str>,
        window: Option<RowWindow>,
    ) -> Result<QueryResult, PluginError> {
        if sql.trim().is_empty() {
            return Err(PluginError::invalid_params("SQL query must not be empty"));
        }
        if self.cancellation.is_cancelled() {
            return Err(Self::cancelled_error());
        }
        let started_at = Instant::now();
        let session_header = self.session_header()?;

        let response = self
            .send_authenticated(|| {
                let mut request = self
                    .http
                    .post(self.endpoint.clone())
                    .header("X-Trino-Source", "Tabularis")
                    .header("X-Trino-Client-Info", "Tabularis Trino plugin")
                    .header("Content-Type", "text/plain; charset=utf-8")
                    .body(sql.to_string());
                if let Some(session) = session_header.as_deref() {
                    request = request.header("X-Trino-Session", session);
                }
                if let Some(catalog) = self
                    .params
                    .database
                    .as_deref()
                    .filter(|value| !value.is_empty())
                {
                    request = request.header("X-Trino-Catalog", catalog);
                }
                if let Some(schema) = schema.filter(|value| !value.is_empty()) {
                    request = request.header("X-Trino-Schema", schema);
                }
                if let Some(user) = &self.user {
                    request = request.header("X-Trino-User", user);
                }
                request
            })
            .map_err(|err| match err {
                SendError::Http(err) => {
                    PluginError::internal(format!("could not submit query to Trino: {err:?}"))
                }
                SendError::Plugin(err) => err,
                SendError::Cancelled => Self::cancelled_error(),
            })?;

        let mut page = self.read_response(response)?;
        let mut result = QueryResult::default();
        loop {
            let next_url = page
                .get("nextUri")
                .and_then(Value::as_str)
                .map(|next_uri| self.validate_next_uri(next_uri))
                .transpose()?;
            self.cancellation.set_next_uri(next_url.clone());
            if self.cancellation.is_cancelled() {
                self.cancel_query()?;
                return Err(Self::cancelled_error());
            }
            self.collect_page(&page, &mut result, window)?;
            if next_url.is_some()
                && result.update_type.is_none()
                && window.is_some_and(|window| window.is_satisfied_by(result.rows_seen))
            {
                if let Err(error) = self.cancellation.abandon() {
                    // The rows are already collected; Trino will expire the
                    // abandoned query on its own if the release fails.
                    eprintln!("could not release finished Trino query page: {error}");
                }
                result.stopped_early = true;
                preserve_exact_values(&mut result);
                result.elapsed_time_ms =
                    started_at.elapsed().as_millis().min(u64::MAX as u128) as u64;
                return Ok(result);
            }
            let Some(next_url) = next_url else {
                preserve_exact_values(&mut result);
                result.elapsed_time_ms =
                    started_at.elapsed().as_millis().min(u64::MAX as u128) as u64;
                return Ok(result);
            };

            let response = match self.send_authenticated(|| self.http.get(next_url.clone())) {
                Ok(response) => response,
                Err(err) => {
                    let _ = self.cancellation.abandon();
                    return Err(match err {
                        SendError::Http(err) => PluginError::internal(format!(
                            "failed while fetching Trino query results: {err}"
                        )),
                        SendError::Plugin(err) => err,
                        SendError::Cancelled => Self::cancelled_error(),
                    });
                }
            };
            let page_missing = response.status() == StatusCode::NOT_FOUND;
            page = match self.read_response(response) {
                Ok(page) => page,
                Err(err) => {
                    // Cleanup must not set the user-cancelled flag. It also waits
                    // for any in-flight DELETE, distinguishing a released query
                    // from a failed cancellation request.
                    let released = self.cancellation.abandon().is_ok();
                    if page_missing && released && self.cancellation.is_cancelled() {
                        return Err(Self::cancelled_error());
                    }
                    return Err(err);
                }
            };
        }
    }

    /// Cancel the currently tracked Trino query, if it has a `nextUri`.
    pub fn cancel_query(&mut self) -> Result<(), PluginError> {
        self.cancellation.cancel()
    }

    fn cancelled_error() -> PluginError {
        PluginError {
            code: -32800,
            message: "query cancelled".to_string(),
        }
    }

    /// Send a request with the connection's credentials. With external
    /// authentication, a 401 bearer challenge triggers the browser login and
    /// the request is retried once with the new token.
    fn send_authenticated<F>(&self, build: F) -> Result<Response, SendError>
    where
        F: Fn() -> RequestBuilder,
    {
        let response = self.send_with_retries(|| self.credentials.apply(build()).send())?;
        if !self.external_auth || response.status() != StatusCode::UNAUTHORIZED {
            return Ok(response);
        }
        let Some(challenge) = auth::parse_bearer_challenge(response.headers()) else {
            return Ok(response);
        };
        drop(response);
        if self.cancellation.is_cancelled() {
            return Err(SendError::Cancelled);
        }

        let rejected = self.credentials.bearer_token();
        let token = auth::obtain_token(
            &self.http,
            &self.token_cache_key,
            rejected.as_deref(),
            &challenge,
            self.external_auth_timeout,
        )
        .map_err(SendError::Plugin)?;
        self.credentials.set_bearer_token(Some(token));
        self.send_with_retries(|| self.credentials.apply(build()).send())
    }

    fn send_with_retries<F>(&self, mut send: F) -> Result<Response, SendError>
    where
        F: FnMut() -> Result<Response, reqwest::Error>,
    {
        let retry_started = Instant::now();
        for attempt in 0..=MAX_TRANSIENT_RETRIES {
            if self.cancellation.is_cancelled() {
                return Err(SendError::Cancelled);
            }
            let response = send().map_err(SendError::Http)?;
            let status = response.status();
            let transient = matches!(
                status,
                StatusCode::TOO_MANY_REQUESTS
                    | StatusCode::BAD_GATEWAY
                    | StatusCode::SERVICE_UNAVAILABLE
                    | StatusCode::GATEWAY_TIMEOUT
            );
            // A successful in-flight response may contain the nextUri needed
            // for cleanup. Only stop here when there is no query page to read.
            if !transient {
                return Ok(response);
            }
            if self.cancellation.is_cancelled() {
                return Err(SendError::Cancelled);
            }
            if attempt == MAX_TRANSIENT_RETRIES {
                return Ok(response);
            }

            let retry_after = response
                .headers()
                .get(RETRY_AFTER)
                .and_then(|header| header.to_str().ok());
            let delay = if status == StatusCode::TOO_MANY_REQUESTS {
                let delay = retry_after
                    .and_then(|value| retry_after_delay(value, SystemTime::now()))
                    .unwrap_or(DEFAULT_RETRY_DELAY);
                if delay > RATE_LIMIT_RETRY_BUDGET.saturating_sub(retry_started.elapsed()) {
                    return Err(SendError::Plugin(PluginError::internal(format!(
                        "Trino returned HTTP {status}: retry delay exceeds the automatic retry budget; try again later (Retry-After: {})",
                        retry_after.unwrap_or("not specified")
                    ))));
                }
                delay
            } else {
                retry_after
                    .and_then(|value| value.parse::<u64>().ok())
                    .map(Duration::from_secs)
                    .unwrap_or(DEFAULT_RETRY_DELAY)
                    .min(Duration::from_secs(2))
            };
            drop(response);
            self.cancellation.wait_for_retry(delay)?;
        }

        unreachable!("retry loop returns on its final attempt")
    }

    fn read_response(&self, response: Response) -> Result<Value, PluginError> {
        let status = response.status();
        if !status.is_success() {
            let hint = if status == StatusCode::UNAUTHORIZED {
                self.unauthorized_hint(response.headers())
            } else {
                ""
            };
            let message = response
                .text()
                .unwrap_or_else(|_| "response body unavailable".to_string());
            return Err(PluginError::internal(format!(
                "Trino returned HTTP {status}: {}{hint}",
                message.trim()
            )));
        }

        let (cleared_sessions, set_sessions) = if self.session_key.is_some() {
            let cleared = response
                .headers()
                .get_all("x-trino-clear-session")
                .iter()
                .map(|value| {
                    value.to_str().map(str::to_string).map_err(|error| {
                        PluginError::internal(format!(
                            "Trino returned an invalid X-Trino-Clear-Session header: {error}"
                        ))
                    })
                })
                .collect::<Result<Vec<_>, _>>()?;
            let set = response
                .headers()
                .get_all("x-trino-set-session")
                .iter()
                .map(|value| {
                    value.to_str().map(str::to_string).map_err(|error| {
                        PluginError::internal(format!(
                            "Trino returned an invalid X-Trino-Set-Session header: {error}"
                        ))
                    })
                })
                .collect::<Result<Vec<_>, _>>()?;
            (cleared, set)
        } else {
            (Vec::new(), Vec::new())
        };

        let page: Value = response
            .json()
            .map_err(|err| PluginError::internal(format!("Trino returned invalid JSON: {err}")))?;
        if page.get("error").is_none() {
            self.apply_session_updates(&cleared_sessions, &set_sessions)?;
        }
        if let Some(error) = page.get("error") {
            let name = error
                .get("errorName")
                .and_then(Value::as_str)
                .unwrap_or("query failed");
            let message = error
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("Trino returned an unspecified query error");
            if name == "USER_CANCELED" {
                return Err(Self::cancelled_error());
            }
            return Err(PluginError::internal(format_trino_error(
                &page, error, name, message,
            )));
        }
        Ok(page)
    }

    fn unauthorized_hint(&self, headers: &reqwest::header::HeaderMap) -> &'static str {
        if self.external_auth {
            return " (the external authentication token was rejected)";
        }
        if self.credentials.bearer_token().is_some() {
            return " (the access token was rejected; it may be expired or issued for another audience)";
        }
        if !self.credentials.has_basic() && auth::parse_bearer_challenge(headers).is_some() {
            return " (this Trino server uses OAuth2 browser login; add ?externalAuthentication=true to the Host field)";
        }
        ""
    }

    fn collect_page(
        &self,
        page: &Value,
        result: &mut QueryResult,
        window: Option<RowWindow>,
    ) -> Result<(), PluginError> {
        if result.query_id.is_none() {
            result.query_id = page.get("id").and_then(Value::as_str).map(str::to_string);
        }
        if let Some(stats) = page.get("stats").and_then(Value::as_object) {
            if let Some(state) = stats.get("state").and_then(Value::as_str) {
                result.query_state = Some(state.to_string());
                if result.observed_states.last().map(String::as_str) != Some(state) {
                    result.observed_states.push(state.to_string());
                }
            }
            let mut summary = serde_json::Map::new();
            for key in [
                "queued",
                "scheduled",
                "nodes",
                "totalSplits",
                "completedSplits",
                "runningSplits",
                "queuedSplits",
                "cpuTime",
                "wallTime",
                "queuedTime",
                "elapsedTime",
                "cpuTimeMillis",
                "wallTimeMillis",
                "queuedTimeMillis",
                "elapsedTimeMillis",
                "processedRows",
                "processedBytes",
            ] {
                if let Some(value) = stats.get(key) {
                    summary.insert(key.to_string(), value.clone());
                }
            }
            result.stats = Value::Object(summary);
        }
        if result.columns.is_empty() {
            if let Some(columns) = page.get("columns").and_then(Value::as_array) {
                for column in columns {
                    if let Some(name) = column.get("name").and_then(Value::as_str) {
                        result.columns.push(name.to_string());
                        result.column_types.push(
                            column
                                .get("type")
                                .and_then(Value::as_str)
                                .map(str::to_string),
                        );
                    }
                }
            }
        }

        if result.update_type.is_none() {
            result.update_type = page
                .get("updateType")
                .and_then(Value::as_str)
                .map(str::to_string);
        }

        if let Some(rows) = page.get("data").and_then(Value::as_array) {
            for row in rows {
                let index = result.rows_seen;
                result.rows_seen += 1;
                if window.is_none_or(|window| window.contains(index)) {
                    result.rows.push(row.clone());
                }
            }
        }

        if result.update_count.is_none() {
            result.update_count = page
                .get("updateCount")
                .and_then(|count| count.as_u64().or_else(|| count.as_str()?.parse().ok()));
        }
        Ok(())
    }

    fn validate_next_uri(&self, next_uri: &str) -> Result<reqwest::Url, PluginError> {
        let url = reqwest::Url::parse(next_uri)
            .or_else(|_| self.endpoint.join(next_uri))
            .map_err(|err| {
                PluginError::internal(format!("Trino returned an invalid nextUri: {err}"))
            })?;

        if url.origin() != self.endpoint.origin() {
            return Err(PluginError::internal(
                "Trino returned a nextUri on a different origin; refusing to forward connection credentials",
            ));
        }
        Ok(url)
    }
}

enum SendError {
    Http(reqwest::Error),
    Plugin(PluginError),
    Cancelled,
}

fn retry_after_delay(value: &str, now: SystemTime) -> Option<Duration> {
    let value = value.trim();
    if !value.is_empty() && value.bytes().all(|byte| byte.is_ascii_digit()) {
        // Treat an out-of-range delay as too long, not as a missing header.
        return Some(Duration::from_secs(value.parse().unwrap_or(u64::MAX)));
    }
    let time = httpdate::parse_http_date(value).ok()?;
    Some(time.duration_since(now).unwrap_or_default())
}

#[cfg(test)]
mod retry_tests {
    use super::*;
    use std::sync::mpsc;
    use std::thread;

    #[test]
    fn retry_after_parses_delay_seconds_and_http_dates() {
        let now = httpdate::parse_http_date("Wed, 21 Oct 2015 07:28:00 GMT").unwrap();
        assert_eq!(retry_after_delay(" 3 ", now), Some(Duration::from_secs(3)));
        assert_eq!(
            retry_after_delay("Wed, 21 Oct 2015 07:28:05 GMT", now),
            Some(Duration::from_secs(5))
        );
        assert_eq!(
            retry_after_delay("Wed, 21 Oct 2015 07:27:55 GMT", now),
            Some(Duration::ZERO)
        );
        assert_eq!(
            retry_after_delay("999999999999999999999999999", now),
            Some(Duration::from_secs(u64::MAX))
        );
        assert_eq!(retry_after_delay("unknown", now), None);
    }

    #[test]
    fn cancellation_wakes_retry_backoff() {
        let cancellation = QueryCancellation::default();
        let worker_cancellation = cancellation.clone();
        let (started_tx, started_rx) = mpsc::channel();
        let (finished_tx, finished_rx) = mpsc::channel();
        let worker = thread::spawn(move || {
            started_tx.send(()).unwrap();
            let result = worker_cancellation.wait_for_retry(Duration::from_secs(30));
            finished_tx
                .send(matches!(result, Err(SendError::Cancelled)))
                .unwrap();
        });
        let timeout = Duration::from_secs(5);
        started_rx.recv_timeout(timeout).unwrap();
        assert_eq!(
            finished_rx.recv_timeout(Duration::from_millis(20)),
            Err(mpsc::RecvTimeoutError::Timeout)
        );
        assert!(cancellation.mark_cancelled());
        assert!(finished_rx.recv_timeout(timeout).unwrap());
        worker.join().unwrap();
    }
}

fn coordinator_url(
    host: &str,
    port: Option<u16>,
    secure: bool,
) -> Result<reqwest::Url, PluginError> {
    if let Some((_, authority_and_path)) = host.split_once("://") {
        let mut url = reqwest::Url::parse(host).map_err(|err| {
            PluginError::invalid_params(format!("invalid Trino coordinator URL: {err}"))
        })?;
        if let Some(port) = port.filter(|_| matches!(url.scheme(), "http" | "https")) {
            // Url::port() drops explicit scheme-default ports (e.g. https://host:443).
            // Inspect the authority so a typed port still takes precedence.
            let authority = authority_and_path
                .trim_start_matches(['/', '\\'])
                .split(['/', '\\', '?', '#'])
                .next()
                .unwrap_or_default();
            let host_and_port = authority.rsplit('@').next().unwrap_or_default();
            let explicit_port = host_and_port.rsplit_once(':').is_some_and(|(_, value)| {
                !value.is_empty() && value.bytes().all(|b| b.is_ascii_digit())
            });
            if url.port().is_none() && !explicit_port {
                url.set_port(Some(port)).map_err(|()| {
                    PluginError::invalid_params("could not set the Trino coordinator port")
                })?;
            }
        }
        Ok(url)
    } else {
        let scheme = if secure { "https" } else { "http" };
        let port = port.unwrap_or(DEFAULT_PORT);
        reqwest::Url::parse(&format!("{scheme}://{host}:{port}/"))
            .map_err(|err| PluginError::invalid_params(format!("invalid Trino host: {err}")))
    }
}

#[cfg(test)]
#[path = "client_endpoint_tests.rs"]
mod endpoint_tests;

fn is_loopback(url: &reqwest::Url) -> bool {
    let Some(host) = url.host_str() else {
        return false;
    };
    host.eq_ignore_ascii_case("localhost")
        || host
            .trim_start_matches('[')
            .trim_end_matches(']')
            .parse::<std::net::IpAddr>()
            .is_ok_and(|address| address.is_loopback())
}

fn format_trino_error(page: &Value, error: &Value, name: &str, message: &str) -> String {
    let query_id = page
        .get("id")
        .and_then(Value::as_str)
        .map(|id| format!(" query {id}"))
        .unwrap_or_default();
    let code = error.get("errorCode").and_then(Value::as_i64);
    let error_type = error.get("errorType").and_then(Value::as_str);
    let location = error
        .get("errorLocation")
        .and_then(Value::as_object)
        .map(|location| {
            let line = location.get("lineNumber").and_then(Value::as_u64);
            let column = location.get("columnNumber").and_then(Value::as_u64);
            match (line, column) {
                (Some(line), Some(column)) => format!(" at line {line}, column {column}"),
                (Some(line), None) => format!(" at line {line}"),
                _ => String::new(),
            }
        })
        .unwrap_or_default();
    let failure_message = error
        .get("failureInfo")
        .and_then(|failure| failure.get("message"))
        .and_then(Value::as_str)
        .filter(|failure| !failure.is_empty() && *failure != message);

    let mut details = vec![name.to_string()];
    if let Some(code) = code {
        details.push(format!("code {code}"));
    }
    if let Some(error_type) = error_type {
        details.push(error_type.to_string());
    }
    let cause = failure_message
        .map(|failure| format!("; cause: {failure}"))
        .unwrap_or_default();
    format!(
        "Trino{query_id} failed ({}){location}: {message}{cause}",
        details.join(", ")
    )
}

fn load_pem(value: &str, description: &str) -> Result<Vec<u8>, PluginError> {
    if value.contains("-----BEGIN ") {
        return Ok(value.as_bytes().to_vec());
    }
    fs::read(value).map_err(|error| {
        PluginError::invalid_params(format!(
            "could not read {description} file '{value}': {error}"
        ))
    })
}

fn preserve_exact_values(result: &mut QueryResult) {
    for row in &mut result.rows {
        let Some(values) = row.as_array_mut() else {
            continue;
        };
        for (index, value) in values.iter_mut().enumerate() {
            if let Some(Some(column_type)) = result.column_types.get(index) {
                preserve_value(value, column_type);
            } else {
                preserve_unsafe_integers(value);
            }
        }
    }
}

fn preserve_value(value: &mut Value, type_name: &str) {
    let normalized = type_name.trim().to_ascii_lowercase();
    if normalized.starts_with("decimal(") {
        if let Value::Number(number) = value {
            *value = Value::String(number.to_string());
        }
        return;
    }

    if let Some(arguments) = type_arguments(&normalized, "array") {
        if let (Some(element_type), Some(values)) = (arguments.first(), value.as_array_mut()) {
            for element in values {
                preserve_value(element, element_type);
            }
            return;
        }
    }

    if let Some(arguments) = type_arguments(&normalized, "map") {
        if arguments.len() == 2 {
            match value {
                Value::Object(entries) => {
                    for item in entries.values_mut() {
                        preserve_value(item, arguments[1]);
                    }
                    return;
                }
                Value::Array(entries) => {
                    for entry in entries {
                        if let Some(pair) = entry.as_array_mut() {
                            if pair.len() == 2 {
                                preserve_value(&mut pair[0], arguments[0]);
                                preserve_value(&mut pair[1], arguments[1]);
                            }
                        }
                    }
                    return;
                }
                _ => {}
            }
        }
    }

    if let Some(fields) = type_arguments(&normalized, "row") {
        if let Some(values) = value.as_array_mut() {
            for (item, field) in values.iter_mut().zip(fields) {
                preserve_value(item, row_field_type(field));
            }
            return;
        }
        if let Value::Object(values) = value {
            for (name, field_type) in fields
                .iter()
                .map(|field| (row_field_name(field), row_field_type(field)))
            {
                if let Some(item) = name.and_then(|name| values.get_mut(name)) {
                    preserve_value(item, field_type);
                }
            }
            return;
        }
    }

    if normalized == "bigint" || normalized == "ubigint" {
        preserve_unsafe_integer(value);
    } else {
        preserve_unsafe_integers(value);
    }
}

fn type_arguments<'a>(type_name: &'a str, base: &str) -> Option<Vec<&'a str>> {
    let rest = type_name.strip_prefix(base)?.trim_start();
    let inner = rest.strip_prefix('(')?.strip_suffix(')')?;
    let mut arguments = Vec::new();
    let mut depth = 0usize;
    let mut in_quotes = false;
    let mut start = 0usize;
    for (position, character) in inner.char_indices() {
        match character {
            '"' => in_quotes = !in_quotes,
            '(' if !in_quotes => depth += 1,
            ')' if !in_quotes => depth = depth.saturating_sub(1),
            ',' if !in_quotes && depth == 0 => {
                arguments.push(inner[start..position].trim());
                start = position + 1;
            }
            _ => {}
        }
    }
    arguments.push(inner[start..].trim());
    Some(arguments)
}

fn row_field_name(field: &str) -> Option<&str> {
    let field = field.trim_start();
    if let Some(quoted) = field.strip_prefix('"') {
        let end = quoted.find('"')?;
        return Some(&quoted[..end]);
    }
    let end = field.find(char::is_whitespace)?;
    Some(&field[..end])
}

fn row_field_type(field: &str) -> &str {
    let field = field.trim_start();
    if let Some(quoted) = field.strip_prefix('"') {
        if let Some(end) = quoted.find('"') {
            return quoted[end + 1..].trim_start();
        }
    }
    if let Some(end) = field.find(char::is_whitespace) {
        return field[end..].trim_start();
    }
    field
}

fn preserve_unsafe_integers(value: &mut Value) {
    match value {
        Value::Array(values) => {
            for item in values {
                preserve_unsafe_integers(item);
            }
        }
        Value::Object(values) => {
            for item in values.values_mut() {
                preserve_unsafe_integers(item);
            }
        }
        _ => preserve_unsafe_integer(value),
    }
}

fn preserve_unsafe_integer(value: &mut Value) {
    const MAX_SAFE_INTEGER: i64 = 9_007_199_254_740_991;
    let Value::Number(number) = value else {
        return;
    };
    let unsafe_integer = number
        .as_i64()
        .is_some_and(|integer| !(-MAX_SAFE_INTEGER..=MAX_SAFE_INTEGER).contains(&integer))
        || number
            .as_u64()
            .is_some_and(|integer| integer > MAX_SAFE_INTEGER as u64);
    if unsafe_integer {
        *value = Value::String(number.to_string());
    }
}
