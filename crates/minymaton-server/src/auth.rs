//! Enrolled bearer-token authentication for the MCP Streamable HTTP boundary.
//!
//! Plaintext tokens are hashed at startup with SHA-256 and never retained in
//! memory. Every HTTP request on `/mcp` and `/mcp/agent/{agent}` must carry an
//! `Authorization: Bearer <token>` header matching an enrolled digest in
//! constant time.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::fs;
use std::hint::black_box;
use std::path::{Path, PathBuf};
use std::sync::{Arc, PoisonError, RwLock};

use axum::Json;
use axum::extract::{Form, Query, State};
use axum::http::HeaderMap;
use axum::http::StatusCode;
use axum::http::header::{ACCEPT, AUTHORIZATION, CACHE_CONTROL, LOCATION, PRAGMA, USER_AGENT};
use axum::response::{IntoResponse, Response};
use base64::Engine;
use minymaton_core::api::DEFAULT_STREAM;
use minymaton_core::{Access, ErrorCode, ToolError};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio_util::sync::CancellationToken;
use url::Url;

use crate::http::AuthController;
use crate::oauth_store::{CodeRedemption, Grant, GrantStore, RefreshRotation};

const ACCESS_TOKEN_SECONDS: u64 = 300;
const REFRESH_TOKEN_SECONDS: u64 = 30 * 24 * 60 * 60;
const PENDING_SECONDS: u64 = 300;
const CODE_SECONDS: u64 = 300;
const GITHUB_USER_AGENT: &str = "minymaton-server";
const MIN_TOKEN_BYTES: usize = 32;
const NAME_LIMIT: usize = 128;

struct Entry {
    caller: String,
    channel: Option<String>,
    digest: [u8; 32],
}

pub(crate) struct BearerAuthenticator {
    entries: Vec<Entry>,
    bound_channels: Vec<String>,
    enrollment_digest: [u8; 32],
}

impl BearerAuthenticator {
    /// Loads enrolled bearer tokens from `path`.
    ///
    /// Each non-empty, non-comment (`#`) line is `CALLER\tTOKEN`,
    /// `CALLER\tTOKEN\tCHANNEL`, or a bare `TOKEN`. Every token must be at
    /// least 32 bytes with no control characters, caller and channel names must
    /// be 1 to 128 bytes without control characters, `CHANNEL` cannot be
    /// `"agents"`, and caller names and token digests must be unique.
    pub(crate) fn load(
        path: &Path,
        max_enrolled_tokens: usize,
        max_bound_channels: usize,
    ) -> Result<Self, String> {
        let raw = fs::read_to_string(path).map_err(|error| {
            format!("cannot read bearer token file {}: {error}", path.display())
        })?;
        let mut entries = Vec::new();
        let mut seen_callers = HashSet::new();
        let mut seen_digests = HashSet::new();
        let mut channels = BTreeSet::new();
        for (index, line) in raw.lines().enumerate() {
            let line_no = index + 1;
            let trimmed = line.trim_end_matches(['\r', '\n']);
            if trimmed.trim().is_empty() || trimmed.trim_start().starts_with('#') {
                continue;
            }
            let parts: Vec<&str> = trimmed.split('\t').collect();
            let (caller, token, channel) = match parts.as_slice() {
                [token] => (format!("token-{line_no}"), token.trim(), None),
                [caller, token] => (caller.trim().to_owned(), token.trim(), None),
                [caller, token, channel] => (
                    caller.trim().to_owned(),
                    token.trim(),
                    Some(channel.trim().to_owned()),
                ),
                _ => {
                    return Err(format!(
                        "bearer token file {}:{line_no}: expected CALLER\\tTOKEN or CALLER\\tTOKEN\\tCHANNEL",
                        path.display()
                    ));
                }
            };
            let valid_ident = |s: &str| {
                !s.is_empty()
                    && s.len() <= NAME_LIMIT
                    && s.bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
            };
            if !valid_ident(&caller) {
                return Err(format!(
                    "bearer token file {}:{line_no}: caller label must be 1 to {NAME_LIMIT} bytes of [A-Za-z0-9._-]",
                    path.display()
                ));
            }
            if let Some(channel) = &channel {
                if !valid_ident(channel) {
                    return Err(format!(
                        "bearer token file {}:{line_no}: channel for {caller:?} must be 1 to {NAME_LIMIT} bytes of [A-Za-z0-9._-]",
                        path.display()
                    ));
                }
                if channel == DEFAULT_STREAM {
                    return Err(format!(
                        "bearer token file {}:{line_no}: channel for {caller:?} cannot be the shared {DEFAULT_STREAM:?} stream",
                        path.display()
                    ));
                }
                channels.insert(channel.clone());
            }
            if token.len() < MIN_TOKEN_BYTES {
                return Err(format!(
                    "bearer token file {}:{line_no}: token for {caller:?} must be at least {MIN_TOKEN_BYTES} bytes",
                    path.display()
                ));
            }
            if token
                .chars()
                .any(|ch| ch.is_control() || ch.is_whitespace())
            {
                return Err(format!(
                    "bearer token file {}:{line_no}: token for {caller:?} must not contain whitespace or control characters",
                    path.display()
                ));
            }
            if !seen_callers.insert(caller.clone()) {
                return Err(format!(
                    "bearer token file {}:{line_no}: duplicate caller {caller:?}",
                    path.display()
                ));
            }
            let digest: [u8; 32] = Sha256::digest(token.as_bytes()).into();
            if !seen_digests.insert(digest) {
                return Err(format!(
                    "bearer token file {}:{line_no}: duplicate token digest",
                    path.display()
                ));
            }
            entries.push(Entry {
                caller,
                channel,
                digest,
            });
        }
        if entries.is_empty() {
            return Err(format!(
                "bearer token file {} contains no enrolled tokens",
                path.display()
            ));
        }
        if entries.len() > max_enrolled_tokens {
            return Err(format!(
                "bearer token file {} has {} tokens, exceeding the maximum of {max_enrolled_tokens}",
                path.display(),
                entries.len()
            ));
        }
        if channels.len() > max_bound_channels {
            return Err(format!(
                "bearer token file {} has {} bound channels, exceeding the maximum of {max_bound_channels}",
                path.display(),
                channels.len()
            ));
        }
        let mut sorted: Vec<(&str, &str, &[u8; 32])> = entries
            .iter()
            .map(|entry| {
                (
                    entry.caller.as_str(),
                    entry.channel.as_deref().unwrap_or(""),
                    &entry.digest,
                )
            })
            .collect();
        sorted.sort_unstable();
        let mut hasher = Sha256::new();
        for (caller, channel, digest) in sorted {
            hasher.update(caller.as_bytes());
            hasher.update(b"\0");
            hasher.update(channel.as_bytes());
            hasher.update(b"\0");
            hasher.update(digest);
            hasher.update(b"\n");
        }
        let enrollment_digest: [u8; 32] = hasher.finalize().into();
        Ok(Self {
            entries,
            bound_channels: channels.into_iter().collect(),
            enrollment_digest,
        })
    }

    pub(crate) fn bound_channels(&self) -> &[String] {
        &self.bound_channels
    }

    pub(crate) fn enrollment_digest(&self) -> [u8; 32] {
        self.enrollment_digest
    }

    pub(crate) fn has_token_digest(&self, digest: &[u8; 32]) -> bool {
        self.entries.iter().any(|entry| &entry.digest == digest)
    }

    pub(crate) fn has_caller(&self, caller: &str) -> bool {
        self.entries.iter().any(|entry| entry.caller == caller)
    }

    pub(crate) fn access_for_caller(&self, caller: &str) -> Option<Access> {
        self.entries
            .iter()
            .find(|entry| entry.caller == caller)
            .map(|entry| Access {
                caller: Some(entry.caller.clone()),
                channel: entry.channel.clone(),
                token_digest: Some(entry.digest),
                enrollment_digest: Some(self.enrollment_digest),
            })
    }

    pub(crate) fn token_digests(&self) -> impl Iterator<Item = [u8; 32]> + '_ {
        self.entries.iter().map(|entry| entry.digest)
    }

    /// Verifies that `base`'s token digest is still present with the same
    /// caller and channel in this authenticator, and returns `base` stamped
    /// with this authenticator's `enrollment_digest` (`Sol RR-01`, `Opus RR2-01`).
    pub(crate) fn refresh_access(&self, base: &Access) -> Result<Access, ToolError> {
        let Some(digest) = base.token_digest else {
            return Err(ToolError::new(
                ErrorCode::AuthorityFenced,
                "bearer token or enrollment is no longer active",
            ));
        };
        let Some(entry) = self.entries.iter().find(|entry| entry.digest == digest) else {
            return Err(ToolError::new(
                ErrorCode::AuthorityFenced,
                "bearer token or enrollment is no longer active",
            ));
        };
        if base.caller.as_deref() != Some(entry.caller.as_str()) || base.channel != entry.channel {
            return Err(ToolError::new(
                ErrorCode::AuthorityFenced,
                "bearer token or enrollment is no longer active",
            ));
        }
        Ok(base.clone().with_enrollment_digest(self.enrollment_digest))
    }

    /// Rejects a live `SIGHUP` transition that changes an existing token digest's
    /// `caller` or `channel` in place without rotating/removing that token (`O-R4-2`).
    #[cfg(unix)]
    pub(crate) fn check_reload_transition(&self, next: &Self) -> Result<(), String> {
        for prev in &self.entries {
            if let Some(retained) = next
                .entries
                .iter()
                .find(|entry| entry.digest == prev.digest)
                && (retained.caller != prev.caller || retained.channel != prev.channel)
            {
                return Err(format!(
                    "cannot change caller or bound channel for active token of {:?} in place; rotate the token when changing its channel binding",
                    prev.caller
                ));
            }
        }
        Ok(())
    }

    /// Authenticates `Authorization: Bearer <token>` in constant time across
    /// all enrolled token digests, returning the matched caller's [`Access`].
    pub(crate) fn authenticate(&self, headers: &HeaderMap) -> Option<Access> {
        let token = extract_bearer_token(headers)?;
        self.authenticate_token(token)
    }

    pub(crate) fn authenticate_token(&self, token: &str) -> Option<Access> {
        let candidate: [u8; 32] = Sha256::digest(token.as_bytes()).into();
        let mut matched: Option<&Entry> = None;
        for entry in &self.entries {
            if constant_time_eq_32(&candidate, &entry.digest) && matched.is_none() {
                matched = Some(entry);
            }
        }
        matched.map(|entry| Access {
            caller: Some(entry.caller.clone()),
            channel: entry.channel.clone(),
            token_digest: Some(entry.digest),
            enrollment_digest: Some(self.enrollment_digest),
        })
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct OAuthFile {
    pub(crate) resource: String,
    pub(crate) issuer: String,
    pub(crate) grant_db: Option<PathBuf>,
    pub(crate) github: GitHubFile,
    #[serde(default)]
    pub(crate) subject: Vec<SubjectFile>,
    #[serde(default)]
    pub(crate) client: Vec<ClientFile>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct GitHubFile {
    pub(crate) client_id: String,
    pub(crate) client_secret_file: PathBuf,
    pub(crate) authorize_url: String,
    pub(crate) token_url: String,
    pub(crate) user_url: String,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SubjectFile {
    pub(crate) github_id: u64,
    pub(crate) caller: String,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ClientFile {
    pub(crate) client_id: String,
    pub(crate) redirect_uris: Vec<String>,
    pub(crate) client_secret_file: Option<PathBuf>,
}

#[derive(Clone)]
pub(crate) struct OAuthConfig {
    resource: String,
    issuer: String,
    callback_uri: String,
    github: GitHubConfig,
    bindings: HashMap<String, String>,
    pre_registered: HashMap<String, RegisteredClient>,
}

#[derive(Clone)]
struct GitHubConfig {
    client_id: String,
    client_secret: String,
    authorize_url: Url,
    token_url: Url,
    user_url: Url,
}

#[derive(Clone, Deserialize, Serialize)]
struct RegisteredClient {
    client_id: String,
    redirect_uris: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    secret_digest: Option<[u8; 32]>,
}

pub(crate) struct OAuthService {
    file: PathBuf,
    runtime: RwLock<OAuthRuntime>,
    store: Arc<dyn GrantStore>,
    http: Client,
}

struct OAuthRuntime {
    config: Arc<OAuthConfig>,
    cancellation: CancellationToken,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct PendingAuthorization {
    client_id: String,
    redirect_uri: String,
    resource: String,
    code_challenge: String,
    state: String,
    expires_at: u64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct TokenPayload {
    client_id: String,
    resource: String,
    subject: String,
    caller: String,
    expires_at: u64,
}

#[derive(Deserialize)]
struct GitHubToken {
    access_token: String,
}

impl OAuthService {
    pub(crate) fn load(
        file: &Path,
        bearer: Option<&BearerAuthenticator>,
        store: Arc<dyn GrantStore>,
    ) -> Result<Arc<Self>, String> {
        let config = Arc::new(Self::read_config(file, bearer)?);
        let http = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|error| format!("cannot prepare OAuth HTTP client: {error}"))?;
        Ok(Arc::new(Self {
            file: file.to_owned(),
            runtime: RwLock::new(OAuthRuntime {
                config,
                cancellation: CancellationToken::new(),
            }),
            store,
            http,
        }))
    }

    pub(crate) fn grant_db_path(file: &Path) -> Result<Option<PathBuf>, String> {
        let raw = fs::read_to_string(file)
            .map_err(|error| format!("cannot read OAuth config {}: {error}", file.display()))?;
        let parsed: OAuthFile = toml_edit::de::from_str(&raw)
            .map_err(|error| format!("invalid OAuth config {}: {error}", file.display()))?;
        Ok(parsed.grant_db.map(|path| resolve_path(file, path)))
    }

    fn read_config(
        file: &Path,
        bearer: Option<&BearerAuthenticator>,
    ) -> Result<OAuthConfig, String> {
        let raw = fs::read_to_string(file)
            .map_err(|error| format!("cannot read OAuth config {}: {error}", file.display()))?;
        let parsed: OAuthFile = toml_edit::de::from_str(&raw)
            .map_err(|error| format!("invalid OAuth config {}: {error}", file.display()))?;
        let Some(bearer) = bearer else {
            return Err("--oauth-config requires --bearer-token-file".to_owned());
        };
        let issuer_url = parse_url("issuer", &parsed.issuer)?;
        if issuer_url.path() != "/"
            || issuer_url.query().is_some()
            || issuer_url.fragment().is_some()
        {
            return Err(
                "OAuth issuer must be an origin without a path, query or fragment".to_owned(),
            );
        }
        let issuer = parsed.issuer.trim_end_matches('/').to_owned();
        if issuer.is_empty() || issuer_url.origin().ascii_serialization() != issuer {
            return Err("OAuth issuer must equal its serialized origin".to_owned());
        }
        let resource_url = parse_url("resource", &parsed.resource)?;
        if resource_url.fragment().is_some() {
            return Err("OAuth resource must not contain a fragment".to_owned());
        }
        let github = GitHubConfig {
            client_id: nonempty("github.client_id", parsed.github.client_id)?,
            client_secret: read_secret_file(
                file,
                resolve_path(file, parsed.github.client_secret_file),
                "github.client_secret_file",
            )?,
            authorize_url: parse_url("github.authorize_url", &parsed.github.authorize_url)?,
            token_url: parse_url("github.token_url", &parsed.github.token_url)?,
            user_url: parse_url("github.user_url", &parsed.github.user_url)?,
        };
        let mut bindings = HashMap::new();
        for binding in parsed.subject {
            if binding.caller.is_empty() {
                return Err("OAuth subject caller must not be empty".to_owned());
            }
            if !bearer.has_caller(&binding.caller) {
                return Err(format!(
                    "OAuth subject caller {:?} is not an enrolled bearer caller",
                    binding.caller
                ));
            }
            let subject = binding.github_id.to_string();
            if bindings.insert(subject, binding.caller).is_some() {
                return Err(format!(
                    "OAuth GitHub id {} is bound more than once",
                    binding.github_id
                ));
            }
        }
        let mut pre_registered = HashMap::new();
        for client in parsed.client {
            let redirect_uris = validate_redirect_uris(client.redirect_uris)?;
            let secret_digest = client
                .client_secret_file
                .map(|path| {
                    read_secret_file(file, resolve_path(file, path), "client.client_secret_file")
                        .map(|secret| Sha256::digest(secret.as_bytes()).into())
                })
                .transpose()?;
            let client = RegisteredClient {
                client_id: nonempty("client.client_id", client.client_id)?,
                redirect_uris,
                secret_digest,
            };
            if pre_registered
                .insert(client.client_id.clone(), client)
                .is_some()
            {
                return Err("OAuth pre-registered client IDs must be unique".to_owned());
            }
        }
        Ok(OAuthConfig {
            callback_uri: format!("{issuer}/oauth/callback"),
            resource: parsed.resource,
            issuer,
            github,
            bindings,
            pre_registered,
        })
    }

    pub(crate) fn prepare_reload(
        &self,
        bearer: &BearerAuthenticator,
    ) -> Result<Arc<OAuthConfig>, String> {
        Self::read_config(&self.file, Some(bearer)).map(Arc::new)
    }

    pub(crate) fn install_reload(&self, config: Arc<OAuthConfig>) {
        let mut runtime = self.runtime.write().unwrap_or_else(PoisonError::into_inner);
        runtime.cancellation.cancel();
        runtime.config = config;
        runtime.cancellation = CancellationToken::new();
    }

    fn snapshot(&self) -> Arc<OAuthConfig> {
        Arc::clone(
            &self
                .runtime
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .config,
        )
    }

    fn auth_snapshot(&self) -> (Arc<OAuthConfig>, CancellationToken) {
        let runtime = self.runtime.read().unwrap_or_else(PoisonError::into_inner);
        (Arc::clone(&runtime.config), runtime.cancellation.clone())
    }

    pub(crate) fn resource_metadata_url(&self) -> String {
        format!(
            "{}/.well-known/oauth-protected-resource/minymaton/mcp",
            self.snapshot().issuer
        )
    }

    pub(crate) fn authenticate(
        &self,
        token: &str,
        bearer: &BearerAuthenticator,
    ) -> Result<Option<(Access, CancellationToken)>, String> {
        let value = self
            .store
            .get_live("access", &digest_key(token), now_seconds())
            .map_err(storage_error)?;
        let Some(value) = value else {
            return Ok(None);
        };
        let payload: TokenPayload = serde_json::from_str(&value)
            .map_err(|error| format!("stored OAuth access token is malformed: {error}"))?;
        let (config, cancellation) = self.auth_snapshot();
        if payload.resource != config.resource
            || config.bindings.get(&payload.subject).map(String::as_str)
                != Some(payload.caller.as_str())
        {
            return Ok(None);
        }
        Ok(bearer
            .access_for_caller(&payload.caller)
            .map(|access| (access, cancellation)))
    }

    fn client(&self, client_id: &str) -> Result<RegisteredClient, String> {
        let config = self.snapshot();
        if let Some(client) = config.pre_registered.get(client_id) {
            return Ok(client.clone());
        }
        self.store
            .get("client", &digest_key(client_id))
            .map_err(storage_error)?
            .ok_or_else(|| "unknown OAuth client".to_owned())
            .and_then(|value| {
                serde_json::from_str(&value)
                    .map_err(|error| format!("stored OAuth client is malformed: {error}"))
            })
    }
}

#[derive(Deserialize)]
pub(crate) struct RegistrationRequest {
    redirect_uris: Vec<String>,
    #[serde(default)]
    client_name: Option<String>,
    #[serde(default)]
    token_endpoint_auth_method: Option<String>,
}

#[derive(Deserialize)]
struct CallbackQuery {
    code: Option<String>,
    state: String,
    error: Option<String>,
}

pub(crate) fn oauth_router(controller: Arc<AuthController>) -> axum::Router {
    use axum::routing::{get, post};
    axum::Router::new()
        .route(
            "/.well-known/oauth-protected-resource",
            get(protected_resource_metadata),
        )
        .route(
            "/.well-known/oauth-protected-resource/minymaton/mcp",
            get(protected_resource_metadata),
        )
        .route(
            "/.well-known/oauth-authorization-server",
            get(authorization_server_metadata),
        )
        .route("/oauth/register", post(register))
        .route("/oauth/authorize", get(authorize))
        .route("/oauth/callback", get(callback))
        .route("/oauth/token", post(token))
        .with_state(controller)
}

async fn protected_resource_metadata(State(controller): State<Arc<AuthController>>) -> Response {
    let Some(oauth) = controller.oauth() else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let config = oauth.snapshot();
    (
        [(CACHE_CONTROL, "public, max-age=300, must-revalidate")],
        Json(json!({
            "resource": config.resource,
            "authorization_servers": [config.issuer],
            "bearer_methods_supported": ["header"]
        })),
    )
        .into_response()
}

async fn authorization_server_metadata(State(controller): State<Arc<AuthController>>) -> Response {
    let Some(oauth) = controller.oauth() else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let config = oauth.snapshot();
    (
        [(CACHE_CONTROL, "public, max-age=300, must-revalidate")],
        Json(json!({
            "issuer": config.issuer,
            "authorization_endpoint": format!("{}/oauth/authorize", config.issuer),
            "token_endpoint": format!("{}/oauth/token", config.issuer),
            "registration_endpoint": format!("{}/oauth/register", config.issuer),
            "response_types_supported": ["code"],
            "grant_types_supported": ["authorization_code", "refresh_token"],
            "token_endpoint_auth_methods_supported": ["none", "client_secret_post", "client_secret_basic"],
            "code_challenge_methods_supported": ["S256"]
        })),
    )
        .into_response()
}

async fn register(
    State(controller): State<Arc<AuthController>>,
    Json(request): Json<RegistrationRequest>,
) -> Response {
    let Some(oauth) = controller.oauth() else {
        return StatusCode::NOT_FOUND.into_response();
    };
    if request
        .token_endpoint_auth_method
        .as_deref()
        .is_some_and(|method| method != "none")
    {
        return oauth_error(
            StatusCode::BAD_REQUEST,
            "invalid_client_metadata",
            "only public dynamic clients are supported",
        );
    }
    let redirect_uris = match validate_redirect_uris(request.redirect_uris) {
        Ok(uris) => uris,
        Err(error) => {
            return oauth_error(StatusCode::BAD_REQUEST, "invalid_client_metadata", error);
        }
    };
    let client_id = match random_token("mcp_", 24) {
        Ok(client_id) => client_id,
        Err(error) => return oauth_error(StatusCode::INTERNAL_SERVER_ERROR, "server_error", error),
    };
    let client = RegisteredClient {
        client_id: client_id.clone(),
        redirect_uris: redirect_uris.clone(),
        secret_digest: None,
    };
    let encoded = match serde_json::to_string(&client) {
        Ok(encoded) => encoded,
        Err(error) => {
            return oauth_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "server_error",
                format!("cannot encode OAuth client: {error}"),
            );
        }
    };
    if let Err(error) =
        tokio::task::block_in_place(|| oauth.store.put("client", &digest_key(&client_id), &encoded))
    {
        return oauth_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "server_error",
            storage_error(error),
        );
    }
    (
        StatusCode::CREATED,
        [(CACHE_CONTROL, "no-store"), (PRAGMA, "no-cache")],
        Json(json!({
            "client_id": client.client_id,
            "client_name": request.client_name,
            "redirect_uris": redirect_uris,
            "grant_types": ["authorization_code", "refresh_token"],
            "response_types": ["code"],
            "token_endpoint_auth_method": "none"
        })),
    )
        .into_response()
}

async fn authorize(
    State(controller): State<Arc<AuthController>>,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    let Some(oauth) = controller.oauth() else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let config = oauth.snapshot();
    let client_id = match required(&query, "client_id") {
        Ok(value) => value,
        Err(error) => return oauth_error(StatusCode::BAD_REQUEST, "invalid_request", error),
    };
    let redirect_uri = match required(&query, "redirect_uri") {
        Ok(value) => value,
        Err(error) => return oauth_error(StatusCode::BAD_REQUEST, "invalid_request", error),
    };
    let resource = match required(&query, "resource") {
        Ok(value) => value,
        Err(error) => return oauth_error(StatusCode::BAD_REQUEST, "invalid_target", error),
    };
    let response_type = match required(&query, "response_type") {
        Ok(value) => value,
        Err(error) => return oauth_error(StatusCode::BAD_REQUEST, "invalid_request", error),
    };
    let challenge = match required(&query, "code_challenge") {
        Ok(value) => value,
        Err(error) => return oauth_error(StatusCode::BAD_REQUEST, "invalid_request", error),
    };
    let method = match required(&query, "code_challenge_method") {
        Ok(value) => value,
        Err(error) => return oauth_error(StatusCode::BAD_REQUEST, "invalid_request", error),
    };
    let state = match required(&query, "state") {
        Ok(value) => value,
        Err(error) => return oauth_error(StatusCode::BAD_REQUEST, "invalid_request", error),
    };
    if response_type != "code" {
        return oauth_error(
            StatusCode::BAD_REQUEST,
            "unsupported_response_type",
            "only authorization_code is supported",
        );
    }
    if resource != config.resource {
        return oauth_error(
            StatusCode::BAD_REQUEST,
            "invalid_target",
            "resource does not match this MCP server",
        );
    }
    if method != "S256" || !valid_s256_challenge(challenge) {
        return oauth_error(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "code_challenge_method S256 is required",
        );
    }
    let client = match oauth.client(client_id) {
        Ok(client) => client,
        Err(error) => return oauth_error(StatusCode::BAD_REQUEST, "unauthorized_client", error),
    };
    if !client.redirect_uris.iter().any(|uri| uri == redirect_uri) {
        return oauth_error(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "redirect_uri is not registered",
        );
    }
    let upstream_state = match random_token("mcp_state_", 24) {
        Ok(state) => state,
        Err(error) => return oauth_error(StatusCode::INTERNAL_SERVER_ERROR, "server_error", error),
    };
    let pending = PendingAuthorization {
        client_id: client_id.to_owned(),
        redirect_uri: redirect_uri.to_owned(),
        resource: resource.to_owned(),
        code_challenge: challenge.to_owned(),
        state: state.to_owned(),
        expires_at: now_seconds().saturating_add(PENDING_SECONDS),
    };
    let encoded = match serde_json::to_string(&pending) {
        Ok(encoded) => encoded,
        Err(error) => {
            return oauth_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "server_error",
                format!("cannot encode OAuth request: {error}"),
            );
        }
    };
    if let Err(error) = tokio::task::block_in_place(|| {
        oauth
            .store
            .put("pending", &digest_key(&upstream_state), &encoded)
    }) {
        return oauth_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "server_error",
            storage_error(error),
        );
    }
    let mut upstream = config.github.authorize_url.clone();
    upstream.query_pairs_mut().extend_pairs([
        ("client_id", config.github.client_id.as_str()),
        ("redirect_uri", config.callback_uri.as_str()),
        ("response_type", "code"),
        ("scope", "read:user"),
        ("state", upstream_state.as_str()),
    ]);
    redirect_to(upstream.as_str())
}

async fn callback(
    State(controller): State<Arc<AuthController>>,
    Query(query): Query<CallbackQuery>,
) -> Response {
    let Some(oauth) = controller.oauth() else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let pending = match tokio::task::block_in_place(|| {
        oauth
            .store
            .take_live("pending", &digest_key(&query.state), now_seconds())
    }) {
        Ok(Some(value)) => match serde_json::from_str::<PendingAuthorization>(&value) {
            Ok(pending) => pending,
            Err(error) => {
                return oauth_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "server_error",
                    format!("stored OAuth request is malformed: {error}"),
                );
            }
        },
        Ok(None) => {
            return oauth_error(
                StatusCode::BAD_REQUEST,
                "invalid_request",
                "OAuth state is unknown or already used",
            );
        }
        Err(error) => {
            return oauth_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "server_error",
                storage_error(error),
            );
        }
    };
    if query.error.is_some() {
        return redirect_error(&pending.redirect_uri, "access_denied", &pending.state);
    }
    let provider_code = match query.code {
        Some(code) if !code.is_empty() => code,
        _ => {
            return oauth_error(
                StatusCode::BAD_REQUEST,
                "invalid_request",
                "GitHub did not return a code",
            );
        }
    };
    let config = oauth.snapshot();
    let exchange = oauth
        .http
        .post(config.github.token_url.clone())
        .header(ACCEPT, "application/json")
        .header(USER_AGENT, GITHUB_USER_AGENT)
        .form(&[
            ("client_id", config.github.client_id.as_str()),
            ("client_secret", config.github.client_secret.as_str()),
            ("code", provider_code.as_str()),
            ("redirect_uri", config.callback_uri.as_str()),
        ])
        .send()
        .await;
    let upstream = match exchange {
        Ok(response) if response.status().is_success() => {
            match response.json::<GitHubToken>().await {
                Ok(token) if !token.access_token.is_empty() => token,
                Ok(_) => {
                    return oauth_error(
                        StatusCode::BAD_GATEWAY,
                        "server_error",
                        "GitHub returned an empty access token",
                    );
                }
                Err(error) => {
                    return oauth_error(
                        StatusCode::BAD_GATEWAY,
                        "server_error",
                        format!("cannot decode GitHub token response: {error}"),
                    );
                }
            }
        }
        Ok(response) => {
            return oauth_error(
                StatusCode::BAD_GATEWAY,
                "server_error",
                format!("GitHub token endpoint returned {}", response.status()),
            );
        }
        Err(error) => {
            return oauth_error(
                StatusCode::BAD_GATEWAY,
                "server_error",
                format!("GitHub token exchange failed: {error}"),
            );
        }
    };
    let user = match oauth
        .http
        .get(config.github.user_url.clone())
        .header(ACCEPT, "application/vnd.github+json")
        .header(USER_AGENT, GITHUB_USER_AGENT)
        .bearer_auth(upstream.access_token)
        .send()
        .await
    {
        Ok(response) if response.status().is_success() => response,
        Ok(response) => {
            return oauth_error(
                StatusCode::BAD_GATEWAY,
                "server_error",
                format!("GitHub user endpoint returned {}", response.status()),
            );
        }
        Err(error) => {
            return oauth_error(
                StatusCode::BAD_GATEWAY,
                "server_error",
                format!("GitHub user lookup failed: {error}"),
            );
        }
    };
    let user: Value = match user.json().await {
        Ok(user) => user,
        Err(error) => {
            return oauth_error(
                StatusCode::BAD_GATEWAY,
                "server_error",
                format!("cannot decode GitHub user response: {error}"),
            );
        }
    };
    let Some(subject) = user
        .get("id")
        .and_then(Value::as_u64)
        .map(|id| id.to_string())
    else {
        return oauth_error(
            StatusCode::FORBIDDEN,
            "access_denied",
            "GitHub did not return a numeric user id",
        );
    };
    let code = match random_token("mcp_code_", 32) {
        Ok(code) => code,
        Err(error) => return oauth_error(StatusCode::INTERNAL_SERVER_ERROR, "server_error", error),
    };
    let grant = Grant {
        client_id: pending.client_id,
        resource: pending.resource,
        redirect_uri: Some(pending.redirect_uri.clone()),
        code_challenge: Some(pending.code_challenge),
        subject: Some(subject),
        caller: None,
        expires_at: now_seconds().saturating_add(CODE_SECONDS),
    };
    let encoded = match serde_json::to_string(&grant) {
        Ok(encoded) => encoded,
        Err(error) => {
            return oauth_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "server_error",
                format!("cannot encode OAuth grant: {error}"),
            );
        }
    };
    if let Err(error) =
        tokio::task::block_in_place(|| oauth.store.put("code", &digest_key(&code), &encoded))
    {
        return oauth_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "server_error",
            storage_error(error),
        );
    }
    let mut redirect = match Url::parse(&pending.redirect_uri) {
        Ok(redirect) => redirect,
        Err(_) => {
            return oauth_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "server_error",
                "registered redirect_uri became invalid",
            );
        }
    };
    redirect
        .query_pairs_mut()
        .append_pair("code", &code)
        .append_pair("state", &pending.state);
    redirect_to(redirect.as_str())
}

async fn token(
    State(controller): State<Arc<AuthController>>,
    headers: HeaderMap,
    Form(form): Form<HashMap<String, String>>,
) -> Response {
    let Some(oauth) = controller.oauth() else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let client_id = match required(&form, "client_id") {
        Ok(client_id) => client_id,
        Err(error) => return oauth_error(StatusCode::BAD_REQUEST, "invalid_request", error),
    };
    let client = match oauth.client(client_id) {
        Ok(client) => client,
        Err(error) => return oauth_error(StatusCode::UNAUTHORIZED, "invalid_client", error),
    };
    if let Err(error) = authenticate_client(&headers, &form, &client) {
        return oauth_error(StatusCode::UNAUTHORIZED, "invalid_client", error);
    }
    let resource = match required(&form, "resource") {
        Ok(resource) => resource,
        Err(error) => return oauth_error(StatusCode::BAD_REQUEST, "invalid_request", error),
    };
    if resource != oauth.snapshot().resource {
        return oauth_error(
            StatusCode::BAD_REQUEST,
            "invalid_target",
            "resource does not match this MCP server",
        );
    }
    match required(&form, "grant_type").map(str::to_owned) {
        Ok(grant_type) if grant_type == "authorization_code" => {
            exchange_code(controller, oauth, &form, &client, resource).await
        }
        Ok(grant_type) if grant_type == "refresh_token" => {
            exchange_refresh(controller, oauth, &form, &client, resource).await
        }
        Ok(_) => oauth_error(
            StatusCode::BAD_REQUEST,
            "unsupported_grant_type",
            "only authorization_code and refresh_token are supported",
        ),
        Err(error) => oauth_error(StatusCode::BAD_REQUEST, "invalid_request", error),
    }
}

async fn exchange_code(
    controller: Arc<AuthController>,
    oauth: Arc<OAuthService>,
    form: &HashMap<String, String>,
    client: &RegisteredClient,
    resource: &str,
) -> Response {
    let code = match required(form, "code") {
        Ok(code) => code,
        Err(error) => return oauth_error(StatusCode::BAD_REQUEST, "invalid_request", error),
    };
    let verifier = match required(form, "code_verifier") {
        Ok(verifier) => verifier,
        Err(error) => return oauth_error(StatusCode::BAD_REQUEST, "invalid_request", error),
    };
    let redirect_uri = match required(form, "redirect_uri") {
        Ok(uri) => uri,
        Err(error) => return oauth_error(StatusCode::BAD_REQUEST, "invalid_request", error),
    };
    if !valid_verifier(verifier) {
        return oauth_error(
            StatusCode::BAD_REQUEST,
            "invalid_grant",
            "code_verifier does not match the authorization request",
        );
    }
    let challenge = pkce_challenge(verifier);
    let grant = match tokio::task::block_in_place(|| {
        oauth.store.redeem_code(
            &digest_key(code),
            CodeRedemption {
                client_id: &client.client_id,
                redirect_uri,
                resource,
                challenge: &challenge,
                now: now_seconds(),
            },
        )
    }) {
        Ok(Some(grant)) => grant,
        Ok(None) => {
            return oauth_error(
                StatusCode::BAD_REQUEST,
                "invalid_grant",
                "authorization code is invalid, expired or already used",
            );
        }
        Err(error) => {
            return oauth_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "server_error",
                storage_error(error),
            );
        }
    };
    let Some(subject) = grant.subject else {
        return oauth_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "server_error",
            "authorization code has no subject",
        );
    };
    let (Some(caller), Some(bearer)) = (
        oauth.snapshot().bindings.get(&subject).cloned(),
        controller.current_auth(),
    ) else {
        return oauth_error(
            StatusCode::FORBIDDEN,
            "access_denied",
            "GitHub subject is not mapped to an enrolled caller",
        );
    };
    if !bearer.has_caller(&caller) {
        return oauth_error(
            StatusCode::FORBIDDEN,
            "access_denied",
            "mapped caller is no longer enrolled",
        );
    }
    issue_tokens(&oauth, client, resource, &subject, &caller)
}

async fn exchange_refresh(
    controller: Arc<AuthController>,
    oauth: Arc<OAuthService>,
    form: &HashMap<String, String>,
    client: &RegisteredClient,
    resource: &str,
) -> Response {
    let refresh = match required(form, "refresh_token") {
        Ok(refresh) => refresh,
        Err(error) => return oauth_error(StatusCode::BAD_REQUEST, "invalid_request", error),
    };
    let old_key = digest_key(refresh);
    let old = match tokio::task::block_in_place(|| oauth.store.get("refresh", &old_key)) {
        Ok(Some(value)) => match serde_json::from_str::<Grant>(&value) {
            Ok(grant) => grant,
            Err(error) => {
                return oauth_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "server_error",
                    format!("stored OAuth refresh token is malformed: {error}"),
                );
            }
        },
        Ok(None) => {
            return oauth_error(
                StatusCode::BAD_REQUEST,
                "invalid_grant",
                "refresh token is unknown or already used",
            );
        }
        Err(error) => {
            return oauth_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "server_error",
                storage_error(error),
            );
        }
    };
    let Some(subject) = old.subject.as_deref() else {
        return oauth_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "server_error",
            "refresh token has no subject",
        );
    };
    let Some(caller) = oauth.snapshot().bindings.get(subject).cloned() else {
        return oauth_error(
            StatusCode::BAD_REQUEST,
            "invalid_grant",
            "GitHub subject is no longer mapped to an enrolled caller",
        );
    };
    if controller
        .current_auth()
        .is_none_or(|bearer| !bearer.has_caller(&caller))
    {
        return oauth_error(
            StatusCode::BAD_REQUEST,
            "invalid_grant",
            "mapped caller is no longer enrolled",
        );
    }
    let new_refresh = match random_token("mcp_refresh_", 32) {
        Ok(token) => token,
        Err(error) => return oauth_error(StatusCode::INTERNAL_SERVER_ERROR, "server_error", error),
    };
    let mut replacement = old.clone();
    replacement.caller = Some(caller.clone());
    replacement.expires_at = now_seconds().saturating_add(REFRESH_TOKEN_SECONDS);
    let replacement_value = match serde_json::to_string(&replacement) {
        Ok(value) => value,
        Err(error) => {
            return oauth_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "server_error",
                format!("cannot encode OAuth refresh token: {error}"),
            );
        }
    };
    let rotated = match tokio::task::block_in_place(|| {
        oauth.store.rotate_refresh(
            &old_key,
            RefreshRotation {
                client_id: &client.client_id,
                resource,
                now: now_seconds(),
                new_key: &digest_key(&new_refresh),
                new_value: &replacement_value,
            },
        )
    }) {
        Ok(Some(_)) => true,
        Ok(None) => false,
        Err(error) => {
            return oauth_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "server_error",
                storage_error(error),
            );
        }
    };
    if !rotated {
        return oauth_error(
            StatusCode::BAD_REQUEST,
            "invalid_grant",
            "refresh token is invalid, expired or already used",
        );
    }
    issue_access(
        &oauth,
        client,
        resource,
        subject,
        &caller,
        Some(new_refresh),
    )
}

fn issue_tokens(
    oauth: &OAuthService,
    client: &RegisteredClient,
    resource: &str,
    subject: &str,
    caller: &str,
) -> Response {
    let refresh = match random_token("mcp_refresh_", 32) {
        Ok(token) => token,
        Err(error) => return oauth_error(StatusCode::INTERNAL_SERVER_ERROR, "server_error", error),
    };
    let grant = Grant {
        client_id: client.client_id.clone(),
        resource: resource.to_owned(),
        redirect_uri: None,
        code_challenge: None,
        subject: Some(subject.to_owned()),
        caller: Some(caller.to_owned()),
        expires_at: now_seconds().saturating_add(REFRESH_TOKEN_SECONDS),
    };
    let encoded = match serde_json::to_string(&grant) {
        Ok(encoded) => encoded,
        Err(error) => {
            return oauth_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "server_error",
                format!("cannot encode OAuth refresh token: {error}"),
            );
        }
    };
    if let Err(error) =
        tokio::task::block_in_place(|| oauth.store.put("refresh", &digest_key(&refresh), &encoded))
    {
        return oauth_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "server_error",
            storage_error(error),
        );
    }
    issue_access(oauth, client, resource, subject, caller, Some(refresh))
}

fn issue_access(
    oauth: &OAuthService,
    client: &RegisteredClient,
    resource: &str,
    subject: &str,
    caller: &str,
    refresh: Option<String>,
) -> Response {
    let access = match random_token("mcp_access_", 32) {
        Ok(token) => token,
        Err(error) => return oauth_error(StatusCode::INTERNAL_SERVER_ERROR, "server_error", error),
    };
    let payload = TokenPayload {
        client_id: client.client_id.clone(),
        resource: resource.to_owned(),
        subject: subject.to_owned(),
        caller: caller.to_owned(),
        expires_at: now_seconds().saturating_add(ACCESS_TOKEN_SECONDS),
    };
    let encoded = match serde_json::to_string(&payload) {
        Ok(encoded) => encoded,
        Err(error) => {
            return oauth_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "server_error",
                format!("cannot encode OAuth access token: {error}"),
            );
        }
    };
    if let Err(error) =
        tokio::task::block_in_place(|| oauth.store.put("access", &digest_key(&access), &encoded))
    {
        return oauth_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "server_error",
            storage_error(error),
        );
    }
    let mut response = json!({
        "access_token": access,
        "token_type": "Bearer",
        "expires_in": ACCESS_TOKEN_SECONDS
    });
    if let Some(refresh) = refresh {
        response["refresh_token"] = json!(refresh);
    }
    (
        StatusCode::OK,
        [(CACHE_CONTROL, "no-store"), (PRAGMA, "no-cache")],
        Json(response),
    )
        .into_response()
}

fn authenticate_client(
    headers: &HeaderMap,
    form: &HashMap<String, String>,
    client: &RegisteredClient,
) -> Result<(), String> {
    let Some(expected) = client.secret_digest else {
        if form.contains_key("client_secret") || headers.contains_key(AUTHORIZATION) {
            return Err("public OAuth client must not authenticate with a secret".to_owned());
        }
        return Ok(());
    };
    let secret = if let Some(secret) = form.get("client_secret") {
        secret.as_str()
    } else if let Some(header) = headers.get(AUTHORIZATION) {
        let raw = header
            .to_str()
            .map_err(|_| "invalid client authorization header".to_owned())?;
        let encoded = raw
            .strip_prefix("Basic ")
            .ok_or_else(|| "unsupported client authorization scheme".to_owned())?;
        let decoded = base64::engine::general_purpose::STANDARD
            .decode(encoded)
            .map_err(|_| "invalid Basic client credentials".to_owned())?;
        let decoded = String::from_utf8(decoded)
            .map_err(|_| "invalid Basic client credentials".to_owned())?;
        let (id, secret) = decoded
            .split_once(':')
            .ok_or_else(|| "invalid Basic client credentials".to_owned())?;
        if id != client.client_id {
            return Err("Basic client id does not match the request".to_owned());
        }
        return verify_secret(secret, &expected);
    } else {
        return Err("confidential OAuth client is missing a secret".to_owned());
    };
    verify_secret(secret, &expected)
}

fn verify_secret(secret: &str, expected: &[u8; 32]) -> Result<(), String> {
    let candidate: [u8; 32] = Sha256::digest(secret.as_bytes()).into();
    if constant_time_eq_32(&candidate, expected) {
        Ok(())
    } else {
        Err("client secret is invalid".to_owned())
    }
}

fn validate_redirect_uris(values: Vec<String>) -> Result<Vec<String>, String> {
    if values.is_empty() {
        return Err("redirect_uris must contain at least one URI".to_owned());
    }
    let mut unique = HashSet::new();
    for value in &values {
        let parsed = parse_url("redirect_uri", value)?;
        if parsed.fragment().is_some() {
            return Err("redirect_uri must not contain a fragment".to_owned());
        }
        if !matches!(parsed.scheme(), "http" | "https") {
            return Err("redirect_uri must use http or https".to_owned());
        }
        if !unique.insert(value.clone()) {
            return Err("redirect_uris must not contain duplicates".to_owned());
        }
    }
    Ok(values)
}

fn parse_url(field: &str, value: &str) -> Result<Url, String> {
    let url = Url::parse(value).map_err(|error| format!("{field} is not a URL: {error}"))?;
    if url.cannot_be_a_base() || url.host_str().is_none() {
        return Err(format!("{field} must be an absolute URL"));
    }
    Ok(url)
}

fn read_secret_file(config_file: &Path, path: PathBuf, field: &str) -> Result<String, String> {
    let path = resolve_path(config_file, path);
    let secret = fs::read_to_string(&path)
        .map_err(|error| format!("cannot read {field} {}: {error}", path.display()))?;
    let secret = secret.trim_end_matches(['\r', '\n']).to_owned();
    if secret.is_empty() || secret.chars().any(char::is_control) {
        return Err(format!(
            "{field} must contain a non-empty single-line secret"
        ));
    }
    Ok(secret)
}

fn resolve_path(config_file: &Path, path: PathBuf) -> PathBuf {
    if path.is_absolute() {
        path
    } else {
        config_file
            .parent()
            .unwrap_or_else(|| Path::new("."))
            .join(path)
    }
}

fn nonempty(field: &str, value: String) -> Result<String, String> {
    if value.is_empty() || value.chars().any(char::is_control) {
        Err(format!("{field} must not be empty"))
    } else {
        Ok(value)
    }
}

fn required<'a>(values: &'a HashMap<String, String>, name: &str) -> Result<&'a str, String> {
    values
        .get(name)
        .filter(|value| !value.is_empty())
        .map(String::as_str)
        .ok_or_else(|| format!("missing {name}"))
}

fn now_seconds() -> u64 {
    minymaton_core::unix_seconds()
}

fn random_token(prefix: &str, bytes: usize) -> Result<String, String> {
    let mut random = vec![0u8; bytes];
    getrandom::fill(&mut random)
        .map_err(|error| format!("the OS random number generator failed: {error}"))?;
    Ok(format!("{prefix}{}", base64url(&random)))
}

fn digest_key(secret: &str) -> String {
    let digest: [u8; 32] = Sha256::digest(secret.as_bytes()).into();
    let mut encoded = String::with_capacity(64);
    const HEX: &[u8; 16] = b"0123456789abcdef";
    for byte in digest {
        encoded.push(char::from(HEX[usize::from(byte >> 4)]));
        encoded.push(char::from(HEX[usize::from(byte & 15)]));
    }
    encoded
}

fn pkce_challenge(verifier: &str) -> String {
    base64url(&Sha256::digest(verifier.as_bytes()))
}

fn valid_verifier(verifier: &str) -> bool {
    (43..=128).contains(&verifier.len())
        && verifier
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~'))
}

fn valid_s256_challenge(challenge: &str) -> bool {
    challenge.len() == 43
        && challenge
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
}

fn base64url(bytes: &[u8]) -> String {
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)
}

fn oauth_error(status: StatusCode, code: &'static str, description: impl Into<String>) -> Response {
    (
        status,
        [(CACHE_CONTROL, "no-store"), (PRAGMA, "no-cache")],
        Json(json!({"error": code, "error_description": description.into()})),
    )
        .into_response()
}

fn redirect_error(redirect: &str, error: &str, state: &str) -> Response {
    let Ok(mut url) = Url::parse(redirect) else {
        return oauth_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "server_error",
            "registered redirect_uri became invalid",
        );
    };
    url.query_pairs_mut()
        .append_pair("error", error)
        .append_pair("state", state);
    redirect_to(url.as_str())
}

fn redirect_to(url: &str) -> Response {
    (
        StatusCode::FOUND,
        [
            (LOCATION, url.to_owned()),
            (CACHE_CONTROL, "no-store".to_owned()),
        ],
    )
        .into_response()
}

fn storage_error(error: String) -> String {
    eprintln!("minymaton-server: OAuth storage failed: {error}");
    "OAuth storage is unavailable".to_owned()
}

pub(crate) fn extract_bearer_token(headers: &HeaderMap) -> Option<&str> {
    let mut values = headers.get_all(AUTHORIZATION).iter();
    let value = values.next()?;
    if values.next().is_some() {
        return None;
    }
    let raw = value.to_str().ok()?.trim();
    let (scheme, rest) = raw.split_once([' ', '\t'])?;
    if !scheme.eq_ignore_ascii_case("Bearer") {
        return None;
    }
    let token = rest.trim();
    if token.is_empty() || token.chars().any(char::is_whitespace) {
        return None;
    }
    Some(token)
}

fn constant_time_eq_32(left: &[u8; 32], right: &[u8; 32]) -> bool {
    let mut diff = 0u8;
    for index in 0..32 {
        diff |= black_box(left[index] ^ right[index]);
    }
    black_box(diff) == 0
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::oauth_store::SqliteGrantStore;

    #[test]
    fn oauth_reload_cancels_authentication_checked_before_revocation() {
        let dir = tempfile::tempdir().unwrap();
        let enrolled_token = random_token("enrolled_", 32).unwrap();
        let bearer_file = dir.path().join("tokens");
        fs::write(&bearer_file, format!("owner\t{enrolled_token}\n")).unwrap();
        let bearer = Arc::new(BearerAuthenticator::load(&bearer_file, 16, 16).unwrap());
        fs::write(
            dir.path().join("github-secret"),
            random_token("", 32).unwrap(),
        )
        .unwrap();
        let config_file = dir.path().join("oauth.toml");
        let without_binding = r#"issuer = "https://oauth.example"
resource = "https://oauth.example/minymaton/mcp"
grant_db = "grants.sqlite3"
[github]
client_id = "reload-test"
client_secret_file = "github-secret"
authorize_url = "https://github.example/authorize"
token_url = "https://github.example/token"
user_url = "https://github.example/user"
"#;
        fs::write(
            &config_file,
            format!("{without_binding}\n[[subject]]\ngithub_id = 12345\ncaller = \"owner\"\n"),
        )
        .unwrap();
        let store: Arc<dyn GrantStore> =
            Arc::new(SqliteGrantStore::open(&dir.path().join("grants.sqlite3"), None).unwrap());
        let oauth = OAuthService::load(&config_file, Some(&bearer), Arc::clone(&store)).unwrap();
        let token = random_token("access_", 32).unwrap();
        store
            .put(
                "access",
                &digest_key(&token),
                &serde_json::to_string(&TokenPayload {
                    client_id: "reload-test".to_owned(),
                    resource: oauth.snapshot().resource.clone(),
                    subject: "12345".to_owned(),
                    caller: "owner".to_owned(),
                    expires_at: now_seconds() + ACCESS_TOKEN_SECONDS,
                })
                .unwrap(),
            )
            .unwrap();
        let controller = AuthController::new(
            Some(Arc::clone(&bearer)),
            Some(Arc::clone(&oauth)),
            16,
            16,
            false,
        );
        let mut headers = HeaderMap::new();
        headers.insert(AUTHORIZATION, format!("Bearer {token}").parse().unwrap());
        let (_, before) = controller.authenticate(&headers).unwrap().unwrap();
        assert!(!before.unwrap().is_cancelled());

        fs::write(&config_file, without_binding).unwrap();
        let revoked = oauth.prepare_reload(&bearer).unwrap();
        // Force the SIGHUP config-commit boundary after the old binding was checked.
        *controller.after_oauth_authentication.lock().unwrap() =
            Some(Box::new(move || oauth.install_reload(revoked)));
        let (_, cancellation) = controller.authenticate(&headers).unwrap().unwrap();
        assert!(controller.authenticate(&headers).unwrap().is_none());
        headers.insert(
            AUTHORIZATION,
            format!("Bearer {enrolled_token}").parse().unwrap(),
        );
        let (_, bearer_cancellation) = controller.authenticate(&headers).unwrap().unwrap();
        assert!(bearer_cancellation.is_none());
        assert!(
            cancellation.unwrap().is_cancelled(),
            "authentication checked a revoked binding but retained a live request cancellation token"
        );
    }
}
