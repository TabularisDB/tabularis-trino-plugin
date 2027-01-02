//! Trino's HTTP client protocol.
//!
//! A statement is submitted to `/v1/statement`; result pages are then fetched
//! from the `nextUri` returned by Trino. The client keeps the last `nextUri`
//! so callers can cancel an in-flight query with `cancel_query`.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock, TryLockError};
use std::time::{Duration, Instant, SystemTime};

use reqwest::blocking::Client as BlockingHttpClient;
use reqwest::cookie::Jar;
use reqwest::header::RETRY_AFTER;
use reqwest::{Client as HttpClient, RequestBuilder, Response, StatusCode};
use serde_json::Value;

use crate::auth::{self, AuthenticationKind, Credentials, SslVerification};
use crate::error::PluginError;
use crate::models::ConnectionParams;

const DEFAULT_PORT: u16 = 8080;
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
const RATE_LIMIT_RETRY_BUDGET: Duration = Duration::from_secs(30);
const RESULT_PAGE_RETRY_BUDGET: Duration = Duration::from_secs(30);
const DEFAULT_RETRY_DELAY: Duration = Duration::from_millis(100);
const MAX_TRANSIENT_RETRIES: usize = 5;
const QUERY_RELEASE_RETRY_BUDGET: Duration = Duration::from_secs(2);
const MAX_QUERY_RELEASE_RETRIES: usize = 2;

type SessionProperties = Arc<Mutex<BTreeMap<String, String>>>;
type SessionRegistry = Mutex<HashMap<SessionKey, SessionProperties>>;

// Each client holds its session entry directly. Releasing a session detaches
// those entries from the registry, so a late response cannot restore one.
static TRINO_SESSION_PROPERTIES: OnceLock<SessionRegistry> = OnceLock::new();

fn session_properties() -> &'static SessionRegistry {
    TRINO_SESSION_PROPERTIES.get_or_init(|| Mutex::new(HashMap::new()))
}

pub fn release_session(session_id: &str) -> Result<(), PluginError> {
    session_properties()
        .lock()
        .map_err(|_| PluginError::internal("Trino session state is unavailable"))?
        .retain(|key, _| key.session_id != session_id);
    Ok(())
}

/// Process-wide registry of Trino `query_id`s currently executing through this
/// plugin process, keyed by coordinator statement endpoint, plus active
/// `list_server_sessions` observers that capture every ID registered during
/// discovery (even if the sibling finishes before listing completes).
#[derive(Default)]
struct ActiveQueryRegistry {
    active: HashMap<String, HashSet<String>>,
    next_observer_id: u64,
    observers: HashMap<String, HashMap<u64, HashSet<String>>>,
}

static ACTIVE_QUERIES: OnceLock<Mutex<ActiveQueryRegistry>> = OnceLock::new();

fn active_queries() -> &'static Mutex<ActiveQueryRegistry> {
    ACTIVE_QUERIES.get_or_init(|| Mutex::new(ActiveQueryRegistry::default()))
}

struct ActiveQueryGuard {
    endpoint: String,
    query_id: String,
}

impl ActiveQueryGuard {
    fn register(endpoint: &str, query_id: &str) -> Self {
        if let Ok(mut reg) = active_queries().lock() {
            reg.active
                .entry(endpoint.to_string())
                .or_default()
                .insert(query_id.to_string());
            if let Some(observers) = reg.observers.get_mut(endpoint) {
                for seen in observers.values_mut() {
                    seen.insert(query_id.to_string());
                }
            }
        }
        Self {
            endpoint: endpoint.to_string(),
            query_id: query_id.to_string(),
        }
    }
}

impl Drop for ActiveQueryGuard {
    fn drop(&mut self) {
        if let Ok(mut reg) = active_queries().lock() {
            if let Some(ids) = reg.active.get_mut(&self.endpoint) {
                ids.remove(&self.query_id);
                if ids.is_empty() {
                    reg.active.remove(&self.endpoint);
                }
            }
        }
    }
}

/// Scoped observer that collects every Trino `query_id` active on `endpoint` at
/// creation time or registered before `finish()` (or drop). Completed queries
/// are never retained after all overlapping discoveries finish.
pub struct SessionDiscoveryGuard {
    endpoint: String,
    observer_id: u64,
    finished: bool,
}

impl SessionDiscoveryGuard {
    fn start(endpoint: &str) -> Self {
        let observer_id = if let Ok(mut reg) = active_queries().lock() {
            let id = reg.next_observer_id;
            reg.next_observer_id = reg.next_observer_id.wrapping_add(1);
            let initial = reg.active.get(endpoint).cloned().unwrap_or_default();
            reg.observers
                .entry(endpoint.to_string())
                .or_default()
                .insert(id, initial);
            id
        } else {
            0
        };
        Self {
            endpoint: endpoint.to_string(),
            observer_id,
            finished: false,
        }
    }

    pub fn finish(mut self) -> Vec<String> {
        self.finished = true;
        take_discovery_observer(&self.endpoint, self.observer_id)
            .into_iter()
            .collect()
    }
}

impl Drop for SessionDiscoveryGuard {
    fn drop(&mut self) {
        if !self.finished {
            let _ = take_discovery_observer(&self.endpoint, self.observer_id);
        }
    }
}

fn take_discovery_observer(endpoint: &str, observer_id: u64) -> HashSet<String> {
    let Ok(mut reg) = active_queries().lock() else {
        return HashSet::new();
    };
    let Some(observers) = reg.observers.get_mut(endpoint) else {
        return HashSet::new();
    };
    let seen = observers.remove(&observer_id).unwrap_or_default();
    if observers.is_empty() {
        reg.observers.remove(endpoint);
    }
    seen
}

#[derive(Debug, Clone, Hash, PartialEq, Eq)]
struct SessionKey {
    endpoint: String,
    user: String,
    session_id: String,
}

pub struct Client {
    http: HttpClient,
    cancel_client: BlockingHttpClient,
    endpoint: reqwest::Url,
    params: ConnectionParams,
    /// Value for `X-Trino-User`. With token or external authentication Trino
    /// derives the user from the token, so the header is omitted unless the
    /// user explicitly entered one.
    user: Option<String>,
    credentials: Credentials,
    auth_http: Option<HttpClient>,
    external_auth_timeout: Duration,
    token_cache_key: String,
    session: Option<SessionProperties>,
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
    requested: AtomicBool,
    acknowledged: AtomicBool,
    request_changed: tokio::sync::Notify,
    acknowledgement_changed: tokio::sync::Notify,
}

#[derive(Clone)]
struct CancellationHttpContext {
    http: BlockingHttpClient,
    credentials: Credentials,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum QueryRelease {
    UserCancel,
    FetchError,
    PartialPage,
}

impl QueryCancellation {
    pub fn cancel(&self) -> Result<(), PluginError> {
        self.mark_cancelled();
        self.delete_current_query()
    }

    /// Mark the query immediately, returning true for the first cancel notification.
    pub(crate) fn mark_cancelled(&self) -> bool {
        let first = !self.signal.requested.swap(true, Ordering::Relaxed);
        self.signal.request_changed.notify_waiters();
        first
    }

    /// Release the tracked query after a fetch error, without acknowledging a user cancellation.
    fn abandon(&self) -> Result<(), PluginError> {
        self.release_current_query(QueryRelease::FetchError)
    }

    /// Release a query after collecting a partial results page, without delaying it for a user cancellation.
    fn release_page(&self) -> Result<(), PluginError> {
        self.release_current_query(QueryRelease::PartialPage)
    }

    pub(crate) fn delete_current_query(&self) -> Result<(), PluginError> {
        self.release_current_query(QueryRelease::UserCancel)
    }

    fn release_current_query(&self, reason: QueryRelease) -> Result<(), PluginError> {
        // Keep this lock through DELETE so the query worker cannot race us
        // into sending a second cancellation request for the same nextUri.
        let unavailable = || PluginError::internal("query cancellation state is unavailable");
        let mut current_query = if reason == QueryRelease::PartialPage {
            match self.current_query.try_lock() {
                Ok(current) => current,
                // An explicit cancellation already owns cleanup; don't wait for it.
                Err(TryLockError::WouldBlock) => return Ok(()),
                Err(TryLockError::Poisoned(_)) => return Err(unavailable()),
            }
        } else {
            self.current_query.lock().map_err(|_| unavailable())?
        };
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

        let started = Instant::now();
        let mut retries = 0;
        // Automatic cleanup must fit within its budget from the first DELETE.
        // Explicit user cancellation keeps its normal initial request timeout.
        let mut timeout = if reason == QueryRelease::UserCancel {
            REQUEST_TIMEOUT
        } else {
            QUERY_RELEASE_RETRY_BUDGET
        };
        loop {
            let response = context
                .credentials
                .apply_blocking(context.http.delete(next_uri.clone()).timeout(timeout))
                .send()
                .map_err(|error| {
                    PluginError::internal(format!("could not cancel Trino query: {error}"))
                })?;
            let status = response.status();
            if status.is_success() || status == StatusCode::NOT_FOUND {
                *current_query = None;
                if reason == QueryRelease::UserCancel {
                    self.signal.acknowledged.store(true, Ordering::Relaxed);
                    self.signal.acknowledgement_changed.notify_waiters();
                }
                return Ok(());
            }

            let failed = || {
                PluginError::internal(format!(
                    "Trino rejected query cancellation with HTTP {status}"
                ))
            };
            if retries == MAX_QUERY_RELEASE_RETRIES
                || !matches!(
                    status,
                    StatusCode::BAD_GATEWAY
                        | StatusCode::SERVICE_UNAVAILABLE
                        | StatusCode::GATEWAY_TIMEOUT
                )
            {
                return Err(failed());
            }
            let delay = response
                .headers()
                .get(RETRY_AFTER)
                .and_then(|value| value.to_str().ok())
                .and_then(|value| retry_after_delay(value, SystemTime::now()))
                .unwrap_or(DEFAULT_RETRY_DELAY);
            drop(response);
            // DELETE is idempotent. Retry only when both the delay and the
            // next request can fit in the cleanup budget; a failed cleanup
            // must not hold up an already collected grid page indefinitely.
            if delay >= QUERY_RELEASE_RETRY_BUDGET.saturating_sub(started.elapsed()) {
                return Err(failed());
            }
            std::thread::sleep(delay);
            timeout = QUERY_RELEASE_RETRY_BUDGET.saturating_sub(started.elapsed());
            if timeout.is_zero() {
                return Err(failed());
            }
            retries += 1;
        }
    }

    pub fn is_cancelled(&self) -> bool {
        self.signal.requested.load(Ordering::Relaxed)
    }

    fn is_acknowledged(&self) -> bool {
        self.signal.acknowledged.load(Ordering::Relaxed)
    }

    async fn cancelled(&self) {
        // Register before reading the flag so a notification can't be missed.
        let notified = self.signal.request_changed.notified();
        if !self.is_cancelled() {
            notified.await;
        }
    }

    async fn acknowledged(&self) {
        let notified = self.signal.acknowledgement_changed.notified();
        if !self.is_acknowledged() {
            notified.await;
        }
    }

    async fn wait_for_submission_retry(&self, delay: Duration) -> Result<(), SendError> {
        tokio::select! {
            biased;
            _ = self.cancelled() => Err(SendError::Cancelled),
            _ = tokio::time::sleep(delay) => Ok(()),
        }
    }

    async fn wait_for_result_page_retry(&self, delay: Duration) -> Result<(), SendError> {
        tokio::select! {
            biased;
            _ = self.acknowledged() => Err(SendError::Cancelled),
            _ = tokio::time::sleep(delay) => Ok(()),
        }
    }

    fn attach_client(&self, http: BlockingHttpClient, credentials: Credentials) {
        if let Ok(mut context) = self.cancel_http.lock() {
            *context = Some(CancellationHttpContext { http, credentials });
        }
    }

    fn set_next_uri(&self, next_uri: Option<reqwest::Url>) {
        if let Ok(mut current_query) = self.current_query.lock() {
            // A fetched page can race with a successful DELETE of the prior URI.
            if !self.is_acknowledged() {
                *current_query = next_uri;
            }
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
        Self::connect_with_request_timeout(params, REQUEST_TIMEOUT)
    }

    pub(crate) fn connect_with_request_timeout(
        params: ConnectionParams,
        request_timeout: Duration,
    ) -> Result<Self, PluginError> {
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

        let certificate = if let Some(ca) = params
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
            Some(reqwest::Certificate::from_pem(&ca_pem).map_err(|error| {
                PluginError::invalid_params(format!("invalid Trino CA certificate PEM: {error}"))
            })?)
        } else {
            None
        };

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
        let identity = match (client_certificate, client_key) {
            (Some(certificate), Some(key)) => {
                let mut identity_pem = load_pem(certificate, "Trino client certificate")?;
                identity_pem.push(b'\n');
                identity_pem.extend(load_pem(key, "Trino client private key")?);
                Some(reqwest::Identity::from_pem(&identity_pem).map_err(|error| {
                    PluginError::invalid_params(format!(
                        "invalid Trino client certificate or key PEM: {error}"
                    ))
                })?)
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
            (None, None) => None,
        };

        // All protocol requests and token polls share cookies and TLS settings.
        let cookies = Arc::new(Jar::default());
        let verification = options.ssl_verification.unwrap_or_default();
        let async_builder = || {
            let mut builder = HttpClient::builder()
                .timeout(request_timeout)
                .cookie_provider(cookies.clone())
                .danger_accept_invalid_hostnames(verification == SslVerification::Ca)
                .danger_accept_invalid_certs(verification == SslVerification::None);
            if let Some(certificate) = &certificate {
                builder = builder.add_root_certificate(certificate.clone());
            }
            if let Some(identity) = &identity {
                builder = builder.identity(identity.clone());
            }
            builder
        };
        let http = async_builder()
            // Statement replays must be decided here, not by reqwest or a redirect.
            .retry(reqwest::retry::never())
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|err| PluginError::internal(format!("could not create HTTP client: {err}")))?;
        let auth_http = external_auth
            .then(|| async_builder().build())
            .transpose()
            .map_err(|err| {
                PluginError::internal(format!("could not create OAuth2 HTTP client: {err}"))
            })?;

        let mut cancel_builder = BlockingHttpClient::builder()
            .timeout(REQUEST_TIMEOUT)
            .cookie_provider(cookies)
            .danger_accept_invalid_hostnames(verification == SslVerification::Ca)
            .danger_accept_invalid_certs(verification == SslVerification::None);
        if let Some(certificate) = certificate {
            cancel_builder = cancel_builder.add_root_certificate(certificate);
        }
        if let Some(identity) = identity {
            cancel_builder = cancel_builder.identity(identity);
        }
        let cancel_client = cancel_builder.build().map_err(|err| {
            PluginError::internal(format!("could not create cancellation HTTP client: {err}"))
        })?;
        let cancellation = QueryCancellation::default();
        cancellation.attach_client(cancel_client.clone(), credentials.clone());

        Ok(Self {
            http,
            cancel_client,
            endpoint,
            params,
            user,
            credentials,
            auth_http,
            external_auth_timeout: options
                .external_authentication_timeout
                .unwrap_or(auth::DEFAULT_EXTERNAL_AUTH_TIMEOUT),
            token_cache_key,
            session: None,
            cancellation,
        })
    }

    /// Associate this client call with a host session so Trino's session
    /// properties survive the short-lived client created for each RPC.
    pub fn set_session_id(&mut self, session_id: &str) -> Result<(), PluginError> {
        let key = SessionKey {
            endpoint: self.endpoint.as_str().to_owned(),
            user: self.user.clone().unwrap_or_default(),
            session_id: session_id.to_string(),
        };
        let mut sessions = session_properties()
            .lock()
            .map_err(|_| PluginError::internal("Trino session state is unavailable"))?;
        self.session = Some(Arc::clone(sessions.entry(key).or_default()));
        Ok(())
    }

    fn session_header(&self) -> Result<Option<String>, PluginError> {
        let Some(session) = &self.session else {
            return Ok(None);
        };
        let properties = session
            .lock()
            .map_err(|_| PluginError::internal("Trino session state is unavailable"))?;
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
        let Some(session) = &self.session else {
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

        let mut properties = session
            .lock()
            .map_err(|_| PluginError::internal("Trino session state is unavailable"))?;
        for name in cleared {
            properties.remove(name.trim());
        }
        for (name, value) in parsed {
            properties.insert(name, value);
        }
        Ok(())
    }

    pub fn set_cancellation(&mut self, cancellation: QueryCancellation) {
        cancellation.attach_client(self.cancel_client.clone(), self.credentials.clone());
        self.cancellation = cancellation;
    }

    /// Start tracking every Trino `query_id` owned by this plugin process on
    /// the same coordinator endpoint for the duration of a session discovery.
    pub fn begin_session_discovery(&self) -> SessionDiscoveryGuard {
        SessionDiscoveryGuard::start(self.endpoint.as_str())
    }

    /// Submit SQL and collect all result pages until Trino removes `nextUri`.
    pub fn run_query(&mut self, sql: &str) -> Result<QueryResult, PluginError> {
        self.run_query_with_schema(sql, None)
    }

    /// Submit SQL with the optional schema supplied by the request.
    /// The connection's `ConnectionParams::database` supplies the catalog.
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
        let schema_header = schema
            .filter(|schema| !schema.is_empty())
            .map(|schema| {
                // Trino 483 reads schema header bytes as ISO-8859-1, not
                // UTF-8 like the SQL body. Never send a lossy conversion.
                let bytes = schema
                    .chars()
                    .map(|ch| u8::try_from(u32::from(ch)))
                    .collect::<Result<Vec<_>, _>>()
                    .ok();
                bytes
                    .as_deref()
                    .and_then(|bytes| reqwest::header::HeaderValue::from_bytes(bytes).ok())
                    .ok_or_else(|| {
                        PluginError::invalid_params(
                            "selected schema cannot be sent in the Trino schema header; clear the schema selection and use fully qualified SQL",
                        )
                    })
            })
            .transpose()?;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|error| {
                PluginError::internal(format!("could not start Trino HTTP runtime: {error}"))
            })?;

        // Do not drop an in-flight submission on cancel: its first page may
        // contain the only nextUri we can use to cancel it on the coordinator.
        let mut page = runtime.block_on(async {
            let response = self
                .send_authenticated(RequestKind::Submission, || {
                    let mut request = self
                        .http
                        .post(self.endpoint.clone())
                        .header("X-Trino-Source", "Tabularis")
                        .header("X-Trino-Client-Info", "Tabularis Trino plugin")
                        .header("X-Trino-Client-Capabilities", "PARAMETRIC_DATETIME")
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
                    if let Some(schema) = &schema_header {
                        request = request.header("X-Trino-Schema", schema.clone());
                    }
                    if let Some(user) = &self.user {
                        request = request.header("X-Trino-User", user);
                    }
                    request
                })
                .await
                .map_err(|err| match err {
                    SendError::Http(err) if err.is_connect() || err.is_builder() => {
                        PluginError::internal(format!("could not submit query to Trino: {err:?}"))
                    }
                    SendError::Http(err) => Self::unknown_submission_outcome(err),
                    SendError::Plugin(err) => err,
                    SendError::Cancelled => Self::cancelled_error(),
                })?;
            self.read_response(response, RequestKind::Submission).await
        })?;
        let mut result = QueryResult::default();
        let mut _active_query_guard: Option<ActiveQueryGuard> = None;
        let mut first_page = true;
        loop {
            // A decoded Trino error confirms the query is already terminal.
            // Do not DELETE the previous page URL or wait for cleanup.
            if let Some(error) = Self::query_error(&page) {
                self.cancellation.set_next_uri(None);
                return Err(error);
            }
            let next_url = page
                .get("nextUri")
                .and_then(Value::as_str)
                .map(|next_uri| self.validate_next_uri(next_uri))
                .transpose()?;
            self.cancellation.set_next_uri(next_url.clone());
            if first_page && next_url.is_some() && self.cancellation.is_cancelled() {
                // A cancel sent while the POST was in flight may not have
                // had a URL to delete. Try now that Trino has supplied one.
                if let Err(error) = self.cancellation.delete_current_query() {
                    eprintln!("failed to cancel the newly submitted Trino query: {error}");
                }
            }
            first_page = false;
            // A request is only intent. If DELETE was rejected, or Trino
            // completed the submission without a nextUri, keep its result.
            if self.cancellation.is_acknowledged() {
                return Err(Self::cancelled_error());
            }
            self.collect_page(&page, &mut result, window)?;
            if _active_query_guard.is_none() {
                if let Some(query_id) = result.query_id.as_deref() {
                    _active_query_guard =
                        Some(ActiveQueryGuard::register(self.endpoint.as_str(), query_id));
                }
            }
            if next_url.is_some()
                && result.update_type.is_none()
                && window.is_some_and(|window| window.is_satisfied_by(result.rows_seen))
            {
                if let Err(error) = self.cancellation.release_page() {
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

            let mut page_missing = false;
            let fetched = runtime.block_on(async {
                tokio::select! {
                    biased;
                    _ = self.cancellation.acknowledged() => Err(Self::cancelled_error()),
                    page = async {
                        let response = self
                            .send_authenticated(RequestKind::ResultPage, || self.http.get(next_url.clone()))
                            .await
                            .map_err(|err| match err {
                                SendError::Http(err) => PluginError::internal(format!(
                                    "failed while fetching Trino query results: {err}"
                                )),
                                SendError::Plugin(err) => err,
                                SendError::Cancelled => Self::cancelled_error(),
                            })?;
                        page_missing = response.status() == StatusCode::NOT_FOUND;
                        self.read_response(response, RequestKind::ResultPage).await
                    } => page,
                }
            });
            page = match fetched {
                Ok(page) => page,
                Err(err) => {
                    // Reconcile with a DELETE that may be completing just as
                    // the GET fails. Ordinary cleanup must not acknowledge a cancel.
                    if !self.cancellation.is_acknowledged() {
                        if page_missing && self.cancellation.is_cancelled() {
                            let _ = self.cancellation.delete_current_query();
                        } else {
                            let _ = self.cancellation.abandon();
                        }
                    }
                    if self.cancellation.is_acknowledged() {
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

    #[cfg(test)]
    pub(crate) fn cancellation_handle(&self) -> QueryCancellation {
        self.cancellation.clone()
    }

    fn cancelled_error() -> PluginError {
        PluginError {
            code: -32800,
            message: "query cancelled".to_string(),
        }
    }

    fn unknown_submission_outcome(reason: impl std::fmt::Display) -> PluginError {
        PluginError::internal(format!(
            "Trino statement outcome is unknown ({reason}). The statement may have executed; \
             it was not automatically resubmitted. Verify the outcome before retrying."
        ))
    }

    fn result_page_retry_budget_error(retry_after: Option<&str>) -> SendError {
        SendError::Plugin(PluginError::internal(format!(
            "Trino returned HTTP 503: Retry-After exceeds the result-page retry budget; try again later (Retry-After: {})",
            retry_after.unwrap_or("not specified")
        )))
    }

    /// Send a request with the connection's credentials. With external
    /// authentication, a 401 bearer challenge triggers the browser login and
    /// the request is retried once with the new token.
    async fn send_authenticated<F>(
        &self,
        kind: RequestKind,
        build: F,
    ) -> Result<Response, SendError>
    where
        F: Fn() -> RequestBuilder,
    {
        let response = self.send_with_retries(kind, &build).await?;
        let Some(auth_http) = self
            .auth_http
            .as_ref()
            .filter(|_| response.status() == StatusCode::UNAUTHORIZED)
        else {
            return Ok(response);
        };
        let Some(challenge) = auth::parse_bearer_challenge(response.headers()) else {
            return Ok(response);
        };
        drop(response);
        let rejected = self.credentials.bearer_token();
        let obtain_token = auth::obtain_token(
            auth_http,
            &self.token_cache_key,
            rejected.as_deref(),
            &challenge,
            self.external_auth_timeout,
        );
        let waiting = match kind {
            RequestKind::Submission => tokio::select! {
                biased;
                _ = self.cancellation.cancelled() => return Err(SendError::Cancelled),
                token = obtain_token => token,
            },
            // The whole result fetch, including authentication, is already
            // interruptible on acknowledged cancellation.
            RequestKind::ResultPage => obtain_token.await,
        };
        self.credentials
            .set_bearer_token(Some(waiting.map_err(SendError::Plugin)?));
        self.send_with_retries(kind, &build).await
    }

    async fn send_with_retries(
        &self,
        kind: RequestKind,
        build: &impl Fn() -> RequestBuilder,
    ) -> Result<Response, SendError> {
        let retry_started = Instant::now();
        let mut result_page_retry_pending = false;
        let mut result_page_retry_after: Option<String> = None;
        for attempt in 0..=MAX_TRANSIENT_RETRIES {
            if result_page_retry_pending {
                if retry_started.elapsed() >= RESULT_PAGE_RETRY_BUDGET {
                    return Err(Self::result_page_retry_budget_error(
                        result_page_retry_after.as_deref(),
                    ));
                }
                result_page_retry_pending = false;
            }
            if kind == RequestKind::Submission && self.cancellation.is_cancelled() {
                return Err(SendError::Cancelled);
            }
            let response = self
                .credentials
                .apply(build())
                .send()
                .await
                .map_err(SendError::Http)?;
            let status = response.status();
            let gateway_failure = matches!(
                status,
                StatusCode::BAD_GATEWAY
                    | StatusCode::SERVICE_UNAVAILABLE
                    | StatusCode::GATEWAY_TIMEOUT
            );
            // A gateway failure does not establish that the POST was rejected.
            // Unlike GET, replaying it could execute the same SQL twice.
            if kind == RequestKind::Submission && gateway_failure {
                return Err(SendError::Plugin(Self::unknown_submission_outcome(
                    format_args!("HTTP {status}"),
                )));
            }
            // HTTP 429 explicitly rejects the request before submission.
            if status != StatusCode::TOO_MANY_REQUESTS && !gateway_failure {
                return Ok(response);
            }
            if kind == RequestKind::Submission && self.cancellation.is_cancelled() {
                return Err(SendError::Cancelled);
            }
            if attempt == MAX_TRANSIENT_RETRIES {
                return Ok(response);
            }

            let is_result_page_503 =
                kind == RequestKind::ResultPage && status == StatusCode::SERVICE_UNAVAILABLE;
            let retry_after = response
                .headers()
                .get(RETRY_AFTER)
                .and_then(|header| header.to_str().ok())
                .map(str::to_owned);
            let delay = if status == StatusCode::TOO_MANY_REQUESTS {
                let delay = retry_after
                    .as_deref()
                    .and_then(|value| retry_after_delay(value, SystemTime::now()))
                    .unwrap_or(DEFAULT_RETRY_DELAY);
                if delay > RATE_LIMIT_RETRY_BUDGET.saturating_sub(retry_started.elapsed()) {
                    return Err(SendError::Plugin(PluginError::internal(format!(
                        "Trino returned HTTP {status}: retry delay exceeds the automatic retry budget; try again later (Retry-After: {})",
                        retry_after.as_deref().unwrap_or("not specified")
                    ))));
                }
                delay
            } else if is_result_page_503 {
                let delay = retry_after
                    .as_deref()
                    .and_then(|value| retry_after_delay(value, SystemTime::now()))
                    .unwrap_or(DEFAULT_RETRY_DELAY);
                let elapsed = retry_started.elapsed();
                let remaining = RESULT_PAGE_RETRY_BUDGET.saturating_sub(elapsed);
                if elapsed >= RESULT_PAGE_RETRY_BUDGET || delay > remaining {
                    return Err(Self::result_page_retry_budget_error(retry_after.as_deref()));
                }
                delay
            } else {
                retry_after
                    .as_deref()
                    .and_then(|value| value.parse::<u64>().ok())
                    .map(Duration::from_secs)
                    .unwrap_or(DEFAULT_RETRY_DELAY)
                    .min(Duration::from_secs(2))
            };
            drop(response);
            match kind {
                RequestKind::Submission => {
                    self.cancellation.wait_for_submission_retry(delay).await?
                }
                RequestKind::ResultPage => {
                    self.cancellation.wait_for_result_page_retry(delay).await?
                }
            }
            if is_result_page_503 {
                // The timer may wake after the deadline if the runtime is busy.
                // Recheck before the next iteration can issue another GET.
                result_page_retry_pending = true;
                result_page_retry_after = retry_after;
            }
        }

        unreachable!("retry loop returns on its final attempt")
    }

    async fn read_response(
        &self,
        response: Response,
        kind: RequestKind,
    ) -> Result<Value, PluginError> {
        let status = response.status();
        if !status.is_success() {
            let hint = if status == StatusCode::UNAUTHORIZED {
                self.unauthorized_hint(response.headers())
            } else {
                ""
            };
            let message = response
                .text()
                .await
                .unwrap_or_else(|_| "response body unavailable".to_string());
            return Err(PluginError::internal(format!(
                "Trino returned HTTP {status}: {}{hint}",
                message.trim()
            )));
        }

        let (cleared_sessions, set_sessions) = if self.session.is_some() {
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

        let page: Value = response.json().await.map_err(|err| match kind {
            RequestKind::Submission => Self::unknown_submission_outcome(format_args!(
                "could not read Trino's first query page: {err}"
            )),
            RequestKind::ResultPage if err.is_timeout() || err.is_body() => {
                PluginError::internal(format!("failed while fetching Trino query results: {err}"))
            }
            RequestKind::ResultPage => {
                PluginError::internal(format!("Trino returned invalid JSON: {err}"))
            }
        })?;
        if !is_trino_query_page(&page) {
            return Err(match kind {
                RequestKind::Submission => {
                    Self::unknown_submission_outcome("invalid Trino query results page")
                }
                RequestKind::ResultPage => PluginError::internal(
                    "failed while fetching Trino query results: invalid Trino query results page",
                ),
            });
        }
        if page.get("error").is_none_or(Value::is_null) {
            self.apply_session_updates(&cleared_sessions, &set_sessions)?;
        }
        Ok(page)
    }

    fn query_error(page: &Value) -> Option<PluginError> {
        let error = page.get("error").filter(|value| !value.is_null())?;
        let name = error
            .get("errorName")
            .and_then(Value::as_str)
            .unwrap_or("query failed");
        let message = error
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("Trino returned an unspecified query error");
        Some(if name == "USER_CANCELED" {
            Self::cancelled_error()
        } else {
            PluginError::internal(format_trino_error(page, error, name, message))
        })
    }

    fn unauthorized_hint(&self, headers: &reqwest::header::HeaderMap) -> &'static str {
        if self.auth_http.is_some() {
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

/// Query result fields can be absent or null (for example, an empty poll
/// before columns are known). Require a recognizable protocol field and
/// reject malformed values instead of treating them as end of results.
fn is_trino_query_page(page: &Value) -> bool {
    let Some(object) = page.as_object() else {
        return false;
    };
    let nonempty_string = |value: &Value| value.as_str().is_some_and(|s| !s.is_empty());
    let mut recognized = false;
    for (field, value) in object.iter().filter(|(_, value)| !value.is_null()) {
        let valid = match field.as_str() {
            "id" => {
                if !nonempty_string(value) {
                    return false;
                }
                continue;
            }
            "nextUri" | "updateType" => nonempty_string(value),
            "updateCount" => {
                value.as_u64().is_some() || value.as_str().is_some_and(|s| s.parse::<u64>().is_ok())
            }
            "stats" => {
                if !value.is_object() {
                    return false;
                }
                recognized |= page.get("id").is_some_and(nonempty_string)
                    || value.get("state").is_some_and(nonempty_string);
                continue;
            }
            "error" => {
                value.is_object()
                    && (value.get("message").is_some_and(Value::is_string)
                        || value.get("errorName").is_some_and(nonempty_string))
            }
            "columns" => value.as_array().is_some_and(|cols| {
                cols.iter()
                    .all(|column| column.get("name").is_some_and(Value::is_string))
            }),
            "data" => value
                .as_array()
                .is_some_and(|rows| rows.iter().all(Value::is_array)),
            _ => continue,
        };
        if !valid {
            return false;
        }
        recognized = true;
    }
    recognized
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum RequestKind {
    Submission,
    ResultPage,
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
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .build()
                .unwrap();
            let result = runtime
                .block_on(worker_cancellation.wait_for_submission_retry(Duration::from_secs(30)));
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

#[cfg(test)]
mod page_release_tests {
    use super::*;
    use std::io::{BufRead, BufReader, Write};
    use std::net::TcpListener;
    use std::sync::mpsc;
    use std::thread;

    #[test]
    fn ready_page_release_does_not_wait_for_explicit_cancel() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let next_uri = format!("http://{}/page", listener.local_addr().unwrap())
            .parse()
            .unwrap();
        let cancellation = QueryCancellation::default();
        cancellation.attach_client(
            BlockingHttpClient::builder().no_proxy().build().unwrap(),
            Credentials::none(),
        );
        cancellation.set_next_uri(Some(next_uri));

        let (started_tx, started_rx) = mpsc::channel();
        let (reply_tx, reply_rx) = mpsc::channel();
        let timeout = Duration::from_secs(5);
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            stream.set_read_timeout(Some(timeout)).unwrap();
            let mut request = BufReader::new(&mut stream);
            let mut line = String::new();
            request.read_line(&mut line).unwrap();
            assert_eq!(line, "DELETE /page HTTP/1.1\r\n");
            loop {
                line.clear();
                assert_ne!(request.read_line(&mut line).unwrap(), 0);
                if line == "\r\n" {
                    break;
                }
            }
            started_tx.send(()).unwrap();
            reply_rx.recv_timeout(timeout * 2).unwrap();
            // A failed cancellation leaves the URI tracked: a waiting page
            // release could otherwise send a second DELETE after the lock drops.
            stream
                .write_all(b"HTTP/1.1 500 Internal Server Error\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                .unwrap();
            listener
        });

        let explicit = cancellation.clone();
        let cancel_worker = thread::spawn(move || explicit.cancel());
        started_rx.recv_timeout(timeout).unwrap();

        let (released_tx, released_rx) = mpsc::channel();
        let page_worker = thread::spawn(move || {
            let _ = released_tx.send(cancellation.release_page());
        });
        let released = released_rx.recv_timeout(timeout);
        reply_tx.send(()).unwrap();
        assert!(cancel_worker.join().unwrap().is_err());
        page_worker.join().unwrap();
        let listener = server.join().unwrap();
        listener.set_nonblocking(true).unwrap();
        assert_eq!(
            listener.accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
        released
            .expect("page cleanup must return before explicit cancellation receives a response")
            .expect("skipping cleanup must succeed");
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
        // Endpoints are resolved with `Url::join`, which replaces the last path
        // segment unless it ends with a slash. Keep a configured path prefix
        // such as `/trino` as a directory so `v1/statement` is appended to it.
        if !url.path().ends_with('/') {
            let path = format!("{}/", url.path());
            url.set_path(&path);
        }
        Ok(url)
    } else {
        let scheme = if secure { "https" } else { "http" };
        let port = port.unwrap_or(DEFAULT_PORT);
        // An IPv6 literal needs brackets to be followed by a port in a URL.
        let host = if host.parse::<std::net::Ipv6Addr>().is_ok() {
            format!("[{host}]")
        } else {
            host.to_string()
        };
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
    let type_name = type_name.trim();
    let normalized = type_name.to_ascii_lowercase();
    if normalized.starts_with("decimal(") {
        if let Value::Number(number) = value {
            *value = Value::String(number.to_string());
        }
        return;
    }

    if let Some(arguments) = type_arguments(type_name, "array") {
        if let (Some(element_type), Some(values)) = (arguments.first(), value.as_array_mut()) {
            for element in values {
                preserve_value(element, element_type);
            }
            return;
        }
    }

    if let Some(arguments) = type_arguments(type_name, "map") {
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

    if let Some(fields) = type_arguments(type_name, "row") {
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
                if let Some(item) = name.and_then(|name| values.get_mut(&name)) {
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
    let prefix = type_name.get(..base.len())?;
    if !prefix.eq_ignore_ascii_case(base) {
        return None;
    }
    let rest = type_name[base.len()..].trim_start();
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

fn row_field_name(field: &str) -> Option<String> {
    let field = field.trim_start();
    if field.starts_with('"') {
        return quoted_row_field(field).map(|(name, _)| name);
    }
    let end = top_level_whitespace(field)?;
    Some(field[..end].to_string())
}

fn row_field_type(field: &str) -> &str {
    let field = field.trim_start();
    if field.starts_with('"') {
        return quoted_row_field(field).map_or(field, |(_, field_type)| field_type);
    }
    if let Some(end) = top_level_whitespace(field) {
        return field[end..].trim_start();
    }
    field
}

fn top_level_whitespace(value: &str) -> Option<usize> {
    let mut depth = 0usize;
    let mut in_quotes = false;
    let mut characters = value.char_indices().peekable();
    while let Some((position, character)) = characters.next() {
        match character {
            '"' if in_quotes && characters.peek().is_some_and(|(_, next)| *next == '"') => {
                characters.next();
            }
            '"' => in_quotes = !in_quotes,
            '(' if !in_quotes => depth += 1,
            ')' if !in_quotes => depth = depth.saturating_sub(1),
            character if !in_quotes && character.is_whitespace() && depth == 0 => {
                return Some(position);
            }
            _ => {}
        }
    }
    None
}

fn quoted_row_field(field: &str) -> Option<(String, &str)> {
    let bytes = field.as_bytes();
    let mut name = String::new();
    let mut start = 1;
    let mut position = 1;
    while position < bytes.len() {
        if bytes[position] == b'"' {
            name.push_str(&field[start..position]);
            if bytes.get(position + 1) == Some(&b'"') {
                name.push('"');
                position += 2;
                start = position;
                continue;
            }
            return Some((name, field[position + 1..].trim_start()));
        }
        position += 1;
    }
    None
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
