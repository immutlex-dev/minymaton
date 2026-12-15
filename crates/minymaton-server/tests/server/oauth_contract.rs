//! Public SQLite OAuth contract over the real server's HTTP boundary.

use std::collections::HashMap;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use axum::extract::{Form, Query, Request, State};
use axum::response::{IntoResponse, Redirect, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use reqwest::StatusCode;
use reqwest::header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE, LOCATION, WWW_AUTHENTICATE};
use rmcp::model::{ClientCapabilities, ClientConfig, Implementation, ProtocolVersion};
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use url::Url;

use crate::common::{Lifecycle, McpClient, Server};

const REDIRECT: &str = "http://127.0.0.1:9876/callback";
// Public RFC 7636 appendix B test vector, not an enrolled credential.
const VERIFIER: &str = "dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk";
const CHALLENGE: &str = "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM";

fn random_token() -> String {
    let mut bytes = [0u8; 32];
    getrandom::fill(&mut bytes).expect("generate an ephemeral test credential");
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

struct Fixture {
    server: Server,
    config_dir: TempDir,
    issuer: String,
    resource: String,
    alice_token: String,
    bob_token: String,
    witness_token: String,
    github: Arc<GitHub>,
    http: reqwest::Client,
    upstream: Arc<Mutex<String>>,
    proxy_task: JoinHandle<()>,
    github_task: JoinHandle<()>,
}

struct GitHub {
    subject: AtomicU64,
    require_user_agent: AtomicBool,
    secret: String,
    codes: Mutex<HashMap<String, u64>>,
    tokens: Mutex<HashMap<String, u64>>,
    user_response: Mutex<Option<Value>>,
    authenticated_user_requests: AtomicU64,
}

async fn github_authorize(
    State(github): State<Arc<GitHub>>,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    assert_eq!(
        query.get("client_id").map(String::as_str),
        Some("contract-fixture")
    );
    let code = random_token();
    github
        .codes
        .lock()
        .expect("GitHub codes")
        .insert(code.clone(), github.subject.load(Ordering::SeqCst));
    let mut redirect = Url::parse(query.get("redirect_uri").expect("upstream redirect"))
        .expect("upstream redirect URL");
    redirect
        .query_pairs_mut()
        .append_pair("code", &code)
        .append_pair("state", query.get("state").expect("upstream state"));
    Redirect::to(redirect.as_str()).into_response()
}

async fn github_token(
    State(github): State<Arc<GitHub>>,
    Form(form): Form<HashMap<String, String>>,
) -> Response {
    if form.get("client_id").map(String::as_str) != Some("contract-fixture")
        || form.get("client_secret") != Some(&github.secret)
    {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "bad_client"})),
        )
            .into_response();
    }
    let subject = github
        .codes
        .lock()
        .expect("GitHub codes")
        .remove(form.get("code").expect("upstream authorization code"));
    let Some(subject) = subject else {
        return (StatusCode::BAD_REQUEST, Json(json!({"error": "bad_code"}))).into_response();
    };
    let token = random_token();
    github
        .tokens
        .lock()
        .expect("GitHub tokens")
        .insert(token.clone(), subject);
    Json(json!({"access_token": token, "token_type": "bearer", "scope": "read:user"}))
        .into_response()
}

async fn github_user(
    State(github): State<Arc<GitHub>>,
    headers: axum::http::HeaderMap,
) -> Response {
    if github.require_user_agent.load(Ordering::SeqCst)
        && headers
            .get("user-agent")
            .is_none_or(|value| value.as_bytes().is_empty())
    {
        return StatusCode::FORBIDDEN.into_response();
    }
    let token = headers
        .get(AUTHORIZATION)
        .and_then(|header| header.to_str().ok())
        .and_then(|header| {
            header
                .strip_prefix("Bearer ")
                .or_else(|| header.strip_prefix("token "))
        });
    let subject = token.and_then(|token| {
        github
            .tokens
            .lock()
            .expect("GitHub tokens")
            .get(token)
            .copied()
    });
    let Some(subject) = subject else {
        return StatusCode::UNAUTHORIZED.into_response();
    };
    github
        .authenticated_user_requests
        .fetch_add(1, Ordering::SeqCst);
    let body = github
        .user_response
        .lock()
        .expect("GitHub response override")
        .clone()
        .unwrap_or_else(|| json!({"id": subject, "login": "fixture-user"}));
    Json(body).into_response()
}

async fn proxy(State(upstream): State<Arc<Mutex<String>>>, request: Request) -> Response {
    let upstream = upstream.lock().expect("proxy upstream").clone();
    let (parts, body) = request.into_parts();
    let path = parts.uri.path_and_query().expect("request path").as_str();
    let path = path.strip_prefix("/minymaton").unwrap_or(path);
    let body = axum::body::to_bytes(body, 1_048_576)
        .await
        .expect("proxy request body");
    let response = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .expect("proxy HTTP client")
        .request(parts.method, format!("{upstream}{path}"))
        .headers(parts.headers)
        .body(body)
        .send()
        .await
        .map_err(reqwest::Error::without_url)
        .expect("forward to real server");
    let status = response.status();
    let headers = response.headers().clone();
    let body = axum::body::Body::from_stream(response.bytes_stream());
    let mut response = (status, body).into_response();
    *response.headers_mut() = headers;
    response
}

impl Fixture {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("proxy listener");
        let issuer = format!("http://{}", listener.local_addr().expect("proxy address"));
        let resource = format!("{issuer}/minymaton/mcp");
        let github_listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("GitHub listener");
        let github_url = format!(
            "http://{}",
            github_listener.local_addr().expect("GitHub address")
        );
        let github = Arc::new(GitHub {
            subject: AtomicU64::new(12345),
            require_user_agent: AtomicBool::new(false),
            secret: random_token(),
            codes: Mutex::new(HashMap::new()),
            tokens: Mutex::new(HashMap::new()),
            user_response: Mutex::new(None),
            authenticated_user_requests: AtomicU64::new(0),
        });
        let routes = Router::new()
            .route("/authorize", get(github_authorize))
            .route("/token", post(github_token))
            .route("/user", get(github_user))
            .with_state(Arc::clone(&github));
        let github_task = tokio::spawn(async move {
            axum::serve(github_listener, routes)
                .await
                .expect("GitHub fixture server");
        });
        let dir = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).expect("config directory");
        let config = dir.path().join("oauth.toml");
        let secret_file = dir.path().join("github-secret");
        std::fs::write(&secret_file, &github.secret).expect("write ephemeral GitHub credential");
        std::fs::write(
            &config,
            format!(
                "issuer = \"{issuer}\"\n\
                 resource = \"{resource}\"\n\
                 grant_db = \"{}\"\n\
                 [github]\n\
                 client_id = \"contract-fixture\"\n\
                 client_secret_file = \"{}\"\n\
                 authorize_url = \"{github_url}/authorize\"\n\
                 token_url = \"{github_url}/token\"\n\
                 user_url = \"{github_url}/user\"\n\
                 [[subject]]\n\
                 github_id = 12345\n\
                 caller = \"alice\"\n\
                 [[subject]]\n\
                 github_id = 67890\n\
                 caller = \"bob\"\n\
                 [[client]]\n\
                 client_id = \"pre-registered\"\n\
                 redirect_uris = [\"{REDIRECT}\"]\n",
                dir.path().join("grants.sqlite3").display(),
                secret_file.display()
            ),
        )
        .expect("write isolated OAuth configuration");
        let alice_token = random_token();
        let bob_token = random_token();
        let witness_token = random_token();
        let server = Server::start_with_bearer_tokens_and_options(
            &format!("alice\t{alice_token}\nbob\t{bob_token}\nwitness\t{witness_token}\n"),
            &["--oauth-config", config.to_str().expect("config path")],
        )
        .await;
        let upstream = Arc::new(Mutex::new(
            server
                .url()
                .strip_suffix("/mcp")
                .expect("upstream base")
                .to_owned(),
        ));
        let routes = Router::new()
            .fallback(proxy)
            .with_state(Arc::clone(&upstream));
        let proxy_task = tokio::spawn(async move {
            axum::serve(listener, routes).await.expect("resource proxy");
        });
        Self {
            server,
            config_dir: dir,
            issuer,
            resource,
            alice_token,
            bob_token,
            witness_token,
            github,
            upstream,
            http: reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .expect("browser client"),
            proxy_task,
            github_task,
        }
    }

    fn url(&self, path: &str) -> String {
        format!("{}{path}", self.issuer)
    }

    async fn client(&self, token: &str) -> McpClient {
        McpClient::connect_as(
            &self.resource,
            Some(token),
            Lifecycle::Discover(ProtocolVersion::V_2026_07_28),
            ClientCapabilities::default(),
        )
        .await
    }

    async fn register(&self) -> String {
        let response = self
            .http
            .post(self.url("/oauth/register"))
            .header(CONTENT_TYPE, "application/json")
            .body(
                json!({
                    "redirect_uris": [REDIRECT],
                    "token_endpoint_auth_method": "none",
                    "grant_types": ["authorization_code", "refresh_token"],
                    "response_types": ["code"]
                })
                .to_string(),
            )
            .send()
            .await
            .expect("dynamic client registration");
        assert_eq!(response.status(), StatusCode::CREATED);
        let body = json_body(response).await;
        assert!(
            body.get("client_secret").is_none(),
            "public clients need no shared secret"
        );
        body["client_id"]
            .as_str()
            .expect("registered client ID")
            .to_owned()
    }

    async fn authorize(&self, client: &str, changes: &[(&str, Option<&str>)]) -> reqwest::Response {
        let mut query = HashMap::from([
            ("response_type", "code"),
            ("client_id", client),
            ("redirect_uri", REDIRECT),
            ("code_challenge", CHALLENGE),
            ("code_challenge_method", "S256"),
            ("state", "downstream-state"),
            ("resource", self.resource.as_str()),
        ]);
        for (key, value) in changes {
            if let Some(value) = value {
                query.insert(key, value);
            } else {
                query.remove(key);
            }
        }
        let mut url = Url::parse(&self.url("/oauth/authorize")).expect("authorize URL");
        url.query_pairs_mut().extend_pairs(query);
        self.http
            .get(url)
            .send()
            .await
            .expect("authorization request")
    }

    async fn callback(&self, client: &str) -> reqwest::Response {
        let response = self.authorize(client, &[]).await;
        assert!(
            response.status().is_redirection(),
            "authorize must redirect to GitHub"
        );
        let location = response
            .headers()
            .get(LOCATION)
            .expect("GitHub redirect")
            .to_str()
            .unwrap();
        let github = self
            .http
            .get(location)
            .send()
            .await
            .map_err(reqwest::Error::without_url)
            .expect("GitHub login");
        assert!(github.status().is_redirection());
        let location = github
            .headers()
            .get(LOCATION)
            .expect("callback redirect")
            .to_str()
            .unwrap();
        self.http
            .get(location)
            .send()
            .await
            .map_err(reqwest::Error::without_url)
            .expect("OAuth callback")
    }

    async fn code(&self, client: &str) -> String {
        let callback = self.callback(client).await;
        assert!(
            callback.status().is_redirection(),
            "callback must return to the registered client"
        );
        let redirect = Url::parse(
            callback
                .headers()
                .get(LOCATION)
                .expect("client redirect")
                .to_str()
                .unwrap(),
        )
        .expect("client redirect URL");
        assert_eq!(redirect.origin(), Url::parse(REDIRECT).unwrap().origin());
        assert_eq!(redirect.path(), "/callback");
        let query: HashMap<_, _> = redirect.query_pairs().into_owned().collect();
        assert_eq!(
            query.get("state").map(String::as_str),
            Some("downstream-state")
        );
        assert_eq!(
            self.github
                .authenticated_user_requests
                .load(Ordering::SeqCst),
            1
        );
        query.get("code").expect("authorization code").clone()
    }

    async fn token_request(&self, form: &[(&str, &str)]) -> reqwest::Response {
        self.token_request_at(&self.url("/oauth/token"), form).await
    }

    async fn token_request_at(&self, url: &str, form: &[(&str, &str)]) -> reqwest::Response {
        let body = url::form_urlencoded::Serializer::new(String::new())
            .extend_pairs(form.iter().copied())
            .finish();
        self.http
            .post(url)
            .header(CONTENT_TYPE, "application/x-www-form-urlencoded")
            .body(body)
            .send()
            .await
            .expect("token request")
    }

    async fn second_gateway(&self) -> Server {
        let config = self.config_dir.path().join("oauth.toml");
        Server::start_with_bearer_tokens_and_options(
            &format!(
                "alice\t{}\nbob\t{}\nwitness\t{}\n",
                self.alice_token, self.bob_token, self.witness_token,
            ),
            &["--oauth-config", config.to_str().expect("config path")],
        )
        .await
    }

    async fn exchange(&self, client: &str, code: &str) -> Value {
        let response = self
            .token_request(&[
                ("grant_type", "authorization_code"),
                ("client_id", client),
                ("code", code),
                ("redirect_uri", REDIRECT),
                ("code_verifier", VERIFIER),
                ("resource", &self.resource),
            ])
            .await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers().get("cache-control").unwrap(), "no-store");
        let body = json_body(response).await;
        assert_eq!(
            body["token_type"].as_str().unwrap().to_ascii_lowercase(),
            "bearer"
        );
        assert!(
            body["expires_in"]
                .as_u64()
                .is_some_and(|seconds| seconds > 0 && seconds <= 3600)
        );
        assert!(
            body["access_token"]
                .as_str()
                .is_some_and(|token| !token.is_empty())
        );
        assert!(
            body["refresh_token"]
                .as_str()
                .is_some_and(|token| !token.is_empty())
        );
        let log = serde_json::to_string(&self.server.requests()).expect("request log");
        for credential in [
            code,
            body["access_token"].as_str().unwrap(),
            body["refresh_token"].as_str().unwrap(),
            self.github.secret.as_str(),
            self.alice_token.as_str(),
            self.bob_token.as_str(),
        ] {
            assert!(
                !log.contains(credential),
                "an OAuth credential reached the MCP request log"
            );
        }
        body
    }

    async fn grant(&self) -> (String, Value) {
        let client = self.register().await;
        let code = self.code(&client).await;
        let grant = self.exchange(&client, &code).await;
        (client, grant)
    }

    async fn refresh(&self, client: &str, token: &str) -> reqwest::Response {
        self.token_request(&[
            ("grant_type", "refresh_token"),
            ("client_id", client),
            ("refresh_token", token),
            ("resource", &self.resource),
        ])
        .await
    }

    async fn restart(&mut self) {
        self.server.restart().await;
        *self.upstream.lock().expect("proxy upstream") =
            self.server.url().strip_suffix("/mcp").unwrap().to_owned();
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.proxy_task.abort();
        self.github_task.abort();
    }
}

async fn json_body(response: reqwest::Response) -> Value {
    serde_json::from_str(&response.text().await.expect("HTTP body")).expect("JSON response")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn oauth_disabled_preserves_original_route_surface() {
    let token = random_token();
    let server = Server::start_with_bearer_tokens(&format!("alice\t{token}\n")).await;
    let base = server.url().strip_suffix("/mcp").unwrap();
    let http = reqwest::Client::new();
    for path in ["/minymaton/mcp", "/minymaton/mcp/agent/worker"] {
        let response = http.post(format!("{base}{path}"))
            .bearer_auth(&token)
            .header(ACCEPT, "application/json, text/event-stream")
            .header(CONTENT_TYPE, "application/json")
            .body(json!({
                "jsonrpc": "2.0", "id": 1, "method": "initialize",
                "params": ClientConfig::new(ClientCapabilities::default(), Implementation::new("oauth-disabled", "0"))
                    .with_protocol_version(ProtocolVersion::V_2025_11_25),
            }).to_string())
            .send().await.expect("OAuth-disabled prefixed request");
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn oauth_github_login_sends_required_user_agent() {
    let fixture = Fixture::start().await;
    fixture
        .github
        .require_user_agent
        .store(true, Ordering::SeqCst);
    let (_, grant) = fixture.grant().await;
    let access = fixture
        .client(grant["access_token"].as_str().unwrap())
        .await;
    assert_eq!(
        access.call("stream", json!({"action": "list"})).await.ok()["streams"],
        json!(["agents"])
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn oauth_protected_resource_metadata_is_public_at_both_discovery_paths() {
    let fixture = Fixture::start().await;
    let http = reqwest::Client::new();
    for path in [
        "/.well-known/oauth-protected-resource",
        "/.well-known/oauth-protected-resource/minymaton/mcp",
    ] {
        let response = http.get(fixture.url(path)).send().await.expect("discovery");
        assert_eq!(response.status(), StatusCode::OK, "{path}");
        let body = json_body(response).await;
        assert_eq!(body["resource"], fixture.resource);
        assert_eq!(body["authorization_servers"], json!([fixture.issuer]));
        assert_eq!(body["bearer_methods_supported"], json!(["header"]));
    }
    assert!(
        fixture.server.requests().is_empty(),
        "discovery must not enter the MCP request log"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn oauth_authorization_metadata_advertises_s256_and_refresh() {
    let fixture = Fixture::start().await;
    let response = reqwest::get(fixture.url("/.well-known/oauth-authorization-server"))
        .await
        .expect("authorization metadata");
    assert_eq!(response.status(), StatusCode::OK);
    let body = json_body(response).await;
    assert_eq!(body["issuer"], fixture.issuer);
    assert_eq!(
        body["authorization_endpoint"],
        fixture.url("/oauth/authorize")
    );
    assert_eq!(body["token_endpoint"], fixture.url("/oauth/token"));
    assert_eq!(
        body["registration_endpoint"],
        fixture.url("/oauth/register")
    );
    assert_eq!(body["code_challenge_methods_supported"], json!(["S256"]));
    assert_eq!(body["response_types_supported"], json!(["code"]));
    assert_eq!(
        body["grant_types_supported"],
        json!(["authorization_code", "refresh_token"])
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn oauth_unauthorized_mcp_points_to_resource_metadata() {
    let fixture = Fixture::start().await;
    let http = reqwest::Client::new();
    for url in [
        fixture.resource.clone(),
        format!("{}/agent/worker", fixture.resource),
    ] {
        let response = http
            .post(url)
            .header(ACCEPT, "application/json, text/event-stream")
            .header(CONTENT_TYPE, "application/json")
            .body(json!({"jsonrpc": "2.0", "id": 1, "method": "server/discover"}).to_string())
            .send()
            .await
            .expect("unauthenticated MCP request");
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(
            response
                .headers()
                .get(WWW_AUTHENTICATE)
                .expect("bearer challenge")
                .to_str()
                .expect("ASCII challenge"),
            format!(
                "Bearer resource_metadata=\"{}/.well-known/oauth-protected-resource/minymaton/mcp\"",
                fixture.issuer
            )
        );
        let challenge = response
            .headers()
            .get(WWW_AUTHENTICATE)
            .unwrap()
            .to_str()
            .unwrap();
        let metadata_url = challenge
            .strip_prefix("Bearer resource_metadata=\"")
            .unwrap()
            .strip_suffix('"')
            .unwrap();
        let metadata = http
            .get(metadata_url)
            .send()
            .await
            .expect("follow the advertised discovery URL");
        assert_eq!(metadata.status(), StatusCode::OK);
        assert_eq!(json_body(metadata).await["resource"], fixture.resource);
    }
    assert!(fixture.server.requests().is_empty());
}

async fn rejected(response: reqwest::Response, error: &str) {
    assert!(
        response.status().is_client_error(),
        "OAuth request must be refused"
    );
    let body = json_body(response).await;
    assert_eq!(body["error"], error);
    assert!(body.get("access_token").is_none());
    assert!(body.get("refresh_token").is_none());
}

async fn refused_start(db: PathBuf, config: PathBuf, tokens: PathBuf) -> String {
    tokio::task::spawn_blocking(move || {
        let mut child = Command::new(env!("CARGO_BIN_EXE_minymaton-server"))
            .args(["--listen", "127.0.0.1:0"])
            .arg("--db")
            .arg(db)
            .arg("--oauth-config")
            .arg(config)
            .arg("--bearer-token-file")
            .arg(tokens)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("run startup refusal");
        let mut line = String::new();
        BufReader::new(child.stdout.take().expect("startup stdout"))
            .read_line(&mut line)
            .expect("startup readiness or EOF");
        if !line.is_empty() {
            child.kill().expect("stop unexpectedly admitted server");
        }
        let output = child.wait_with_output().expect("reap refused server");
        assert!(line.is_empty(), "invalid OAuth configuration was admitted");
        assert!(
            !output.status.success(),
            "invalid OAuth configuration must fail startup"
        );
        String::from_utf8(output.stderr).expect("UTF-8 startup error")
    })
    .await
    .expect("startup observer")
}

fn checkpoint(path: &Path) {
    let connection = rusqlite::Connection::open(path).expect("open stopped database");
    connection
        .execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")
        .expect("checkpoint stopped database");
    connection.close().expect("close checkpoint connection");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn oauth_foreign_grant_schema_is_refused_without_writes() {
    let fixture = Fixture::start().await;
    let dir = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let grants = dir.path().join("foreign.sqlite3");
    let conn = rusqlite::Connection::open(&grants).unwrap();
    conn.execute_batch(
        "CREATE TABLE unrelated (value TEXT); INSERT INTO unrelated VALUES ('preserve');",
    )
    .unwrap();
    conn.close().unwrap();
    let before = std::fs::read(&grants).unwrap();
    let original = fixture.config_dir.path().join("grants.sqlite3");
    let config = dir.path().join("oauth.toml");
    let text = std::fs::read_to_string(fixture.config_dir.path().join("oauth.toml")).unwrap();
    std::fs::write(
        &config,
        text.replace(original.to_str().unwrap(), grants.to_str().unwrap()),
    )
    .unwrap();
    let error = refused_start(
        dir.path().join("queue.sqlite3"),
        config,
        fixture.server.token_file(),
    )
    .await;
    assert!(
        error.contains("grant"),
        "the grant schema must be the refusal reason"
    );
    assert!(
        std::fs::read(&grants).unwrap() == before,
        "foreign database bytes changed on refusal"
    );
    assert!(!dir.path().join("foreign.sqlite3-wal").exists());
    assert!(!dir.path().join("foreign.sqlite3-shm").exists());
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn oauth_grant_database_cannot_alias_the_queue() {
    let mut fixture = Fixture::start().await;
    fixture.server.stop();
    let queue = fixture.server.db_path();
    checkpoint(&queue);
    let before = std::fs::read(&queue).unwrap();
    let alias = fixture.config_dir.path().join("queue-alias.sqlite3");
    std::fs::hard_link(&queue, &alias).expect("same-inode alias");
    let original = fixture.config_dir.path().join("grants.sqlite3");
    let config = fixture.config_dir.path().join("alias.toml");
    let text = std::fs::read_to_string(fixture.config_dir.path().join("oauth.toml")).unwrap();
    std::fs::write(
        &config,
        text.replace(original.to_str().unwrap(), alias.to_str().unwrap()),
    )
    .unwrap();
    let error = refused_start(queue.clone(), config, fixture.server.token_file()).await;
    assert!(
        error.contains("grant"),
        "the grant alias must be the refusal reason"
    );
    assert!(
        std::fs::read(&queue).unwrap() == before,
        "queue bytes changed on alias refusal"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn oauth_invalid_configuration_fails_before_creating_a_queue() {
    let fixture = Fixture::start().await;
    let text = std::fs::read_to_string(fixture.config_dir.path().join("oauth.toml")).unwrap();
    let cases = [
        text.replace(&format!("issuer = \"{}\"\n", fixture.issuer), ""),
        text.replace(&format!("resource = \"{}\"\n", fixture.resource), ""),
        text.replace("github_id = 12345", "github_id = \"12345\""),
        text.replace("caller = \"alice\"", "caller = \"not-enrolled\""),
        text.replace("caller = \"alice\"", "caller = \"\""),
    ];
    for text in cases {
        invalid_configuration(&text, fixture.server.token_file()).await;
    }
}

async fn invalid_configuration(text: &str, tokens: PathBuf) {
    let dir = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let config = dir.path().join("invalid.toml");
    let queue = dir.path().join("queue.sqlite3");
    std::fs::write(&config, text).unwrap();
    refused_start(queue.clone(), config, tokens).await;
    assert!(!queue.exists(), "invalid configuration created a queue");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn oauth_authorization_code_is_single_use() {
    let fixture = Fixture::start().await;
    let client = fixture.register().await;
    let code = fixture.code(&client).await;
    let _grant = fixture.exchange(&client, &code).await;
    let replay = fixture
        .token_request(&[
            ("grant_type", "authorization_code"),
            ("client_id", &client),
            ("code", &code),
            ("redirect_uri", REDIRECT),
            ("code_verifier", VERIFIER),
            ("resource", &fixture.resource),
        ])
        .await;
    rejected(replay, "invalid_grant").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn oauth_refresh_rotation_rejects_replay() {
    let fixture = Fixture::start().await;
    let (client, original) = fixture.grant().await;
    let old_refresh = original["refresh_token"].as_str().unwrap();
    let response = fixture.refresh(&client, old_refresh).await;
    assert_eq!(response.status(), StatusCode::OK);
    let rotated = json_body(response).await;
    assert!(
        rotated["refresh_token"]
            .as_str()
            .is_some_and(|token| token != old_refresh)
    );
    let access = fixture
        .client(rotated["access_token"].as_str().unwrap())
        .await;
    assert_eq!(
        access.call("stream", json!({"action": "list"})).await.ok()["streams"],
        json!(["agents"])
    );
    rejected(fixture.refresh(&client, old_refresh).await, "invalid_grant").await;
}

async fn one_winner(first: reqwest::Response, second: reqwest::Response) {
    assert_eq!(
        usize::from(first.status() == StatusCode::OK)
            + usize::from(second.status() == StatusCode::OK),
        1,
        "exactly one gateway may consume a one-use credential"
    );
    let loser = if first.status() == StatusCode::OK {
        second
    } else {
        first
    };
    rejected(loser, "invalid_grant").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn oauth_two_gateways_cannot_redeem_the_same_code() {
    let fixture = Fixture::start().await;
    let client = fixture.register().await;
    let code = fixture.code(&client).await;
    let second = fixture.second_gateway().await;
    let second_token = format!("{}/oauth/token", second.url().strip_suffix("/mcp").unwrap());
    let form = [
        ("grant_type", "authorization_code"),
        ("client_id", client.as_str()),
        ("code", code.as_str()),
        ("redirect_uri", REDIRECT),
        ("code_verifier", VERIFIER),
        ("resource", fixture.resource.as_str()),
    ];
    let (first, second) = tokio::join!(
        fixture.token_request(&form),
        fixture.token_request_at(&second_token, &form),
    );
    one_winner(first, second).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn oauth_two_gateways_cannot_rotate_the_same_refresh_token() {
    let fixture = Fixture::start().await;
    let (client, grant) = fixture.grant().await;
    let second = fixture.second_gateway().await;
    let second_token = format!("{}/oauth/token", second.url().strip_suffix("/mcp").unwrap());
    let form = [
        ("grant_type", "refresh_token"),
        ("client_id", client.as_str()),
        ("refresh_token", grant["refresh_token"].as_str().unwrap()),
        ("resource", fixture.resource.as_str()),
    ];
    let (first, second) = tokio::join!(
        fixture.token_request(&form),
        fixture.token_request_at(&second_token, &form),
    );
    one_winner(first, second).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn oauth_redirect_uri_tampering_is_rejected() {
    let fixture = Fixture::start().await;
    let client = fixture.register().await;
    let response = fixture
        .authorize(
            &client,
            &[("redirect_uri", Some("http://127.0.0.1:9876/other"))],
        )
        .await;
    assert!(response.status().is_client_error());
    assert!(
        response.headers().get(LOCATION).is_none(),
        "never redirect to an unregistered URI"
    );
    let code = fixture.code(&client).await;
    let response = fixture
        .token_request(&[
            ("grant_type", "authorization_code"),
            ("client_id", &client),
            ("code", &code),
            ("redirect_uri", "http://127.0.0.1:9876/callback?injected=1"),
            ("code_verifier", VERIFIER),
            ("resource", &fixture.resource),
        ])
        .await;
    rejected(response, "invalid_grant").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn oauth_pkce_plain_and_missing_challenge_are_rejected() {
    let fixture = Fixture::start().await;
    let client = fixture.register().await;
    for changes in [
        vec![
            ("code_challenge_method", Some("plain")),
            ("code_challenge", Some(VERIFIER)),
        ],
        vec![("code_challenge_method", None)],
        vec![("code_challenge", None)],
    ] {
        let response = fixture.authorize(&client, &changes).await;
        assert!(
            response.status().is_client_error(),
            "PKCE S256 must be mandatory"
        );
    }
    assert_eq!(
        fixture
            .github
            .authenticated_user_requests
            .load(Ordering::SeqCst),
        0
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn oauth_wrong_and_missing_verifier_are_rejected() {
    for verifier in [Some(random_token()), None] {
        let fixture = Fixture::start().await;
        let client = fixture.register().await;
        let code = fixture.code(&client).await;
        let mut form = vec![
            ("grant_type", "authorization_code"),
            ("client_id", &client),
            ("code", &code),
            ("redirect_uri", REDIRECT),
            ("resource", &fixture.resource),
        ];
        if let Some(verifier) = &verifier {
            form.push(("code_verifier", verifier.as_str()));
        }
        let response = fixture.token_request(&form).await;
        assert!(response.status().is_client_error());
        assert!(json_body(response).await.get("access_token").is_none());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn oauth_dcr_client_cannot_redeem_another_clients_code() {
    let fixture = Fixture::start().await;
    let owner = fixture.register().await;
    let attacker = fixture.register().await;
    assert_ne!(owner, attacker);
    let code = fixture.code(&owner).await;
    let response = fixture
        .token_request(&[
            ("grant_type", "authorization_code"),
            ("client_id", &attacker),
            ("code", &code),
            ("redirect_uri", REDIRECT),
            ("code_verifier", VERIFIER),
            ("resource", &fixture.resource),
        ])
        .await;
    rejected(response, "invalid_grant").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn oauth_unmapped_github_subject_cannot_get_tokens() {
    let fixture = Fixture::start().await;
    fixture.github.subject.store(99999, Ordering::SeqCst);
    let client = fixture.register().await;
    let code = fixture.code(&client).await;
    let response = fixture
        .token_request(&[
            ("grant_type", "authorization_code"),
            ("client_id", &client),
            ("code", &code),
            ("redirect_uri", REDIRECT),
            ("code_verifier", VERIFIER),
            ("resource", &fixture.resource),
        ])
        .await;
    rejected(response, "access_denied").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn oauth_invalid_github_subject_types_fail_login() {
    for user in [
        json!({"id": "12345"}),
        json!({"id": 12345.0}),
        json!({"id": -1}),
        json!({}),
    ] {
        let fixture = Fixture::start().await;
        *fixture.github.user_response.lock().unwrap() = Some(user);
        let client = fixture.register().await;
        let response = fixture.callback(&client).await;
        if response.status().is_redirection() {
            let location = response.headers().get(LOCATION).unwrap().to_str().unwrap();
            let redirect = Url::parse(location).unwrap();
            let query: HashMap<_, _> = redirect.query_pairs().into_owned().collect();
            assert_eq!(
                query.get("error").map(String::as_str),
                Some("access_denied")
            );
            assert!(
                !query.contains_key("code"),
                "malformed identity received an authorization code"
            );
        } else {
            rejected(response, "access_denied").await;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn oauth_access_token_preserves_caller_and_private_membership() {
    let fixture = Fixture::start().await;
    let alice = fixture.client(&fixture.alice_token).await;
    alice
        .call(
            "stream",
            json!({"action": "create", "name": "alice-only", "members": []}),
        )
        .await
        .ok();
    let alice_handle = alice.create_subscription("alice-only", "reader").await;
    fixture.github.subject.store(67890, Ordering::SeqCst);
    let (_, grant) = fixture.grant().await;
    let oauth_bob = fixture
        .client(grant["access_token"].as_str().unwrap())
        .await;
    for (tool, args) in [
        (
            "publish",
            json!({"stream": "alice-only", "idempotency_key": "forbidden", "payload": "denied"}),
        ),
        (
            "subscription",
            json!({"action": "create", "stream": "alice-only", "label": "outsider"}),
        ),
        (
            "receive",
            json!({"handle": alice_handle, "max_events": 1, "max_bytes": 16384, "wait": false}),
        ),
    ] {
        assert_eq!(
            oauth_bob.call(tool, args).await.err()["code"],
            "stream_forbidden"
        );
    }
    let bob = fixture.client(&fixture.bob_token).await;
    let handle = bob.create_subscription("agents", "bob-reader").await;
    oauth_bob
        .publish("agents", "oauth-publisher", json!("same-caller"))
        .await;
    let events = bob
        .call(
            "receive",
            json!({"handle": handle, "max_events": 1, "max_bytes": 16384, "wait": false}),
        )
        .await
        .ok();
    assert_eq!(events["events"][0]["publisher"], "bob");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn oauth_grants_and_refresh_survive_sqlite_restart() {
    let mut fixture = Fixture::start().await;
    let (client, grant) = fixture.grant().await;
    fixture.restart().await;
    let access = fixture
        .client(grant["access_token"].as_str().unwrap())
        .await;
    assert_eq!(
        access.call("stream", json!({"action": "list"})).await.ok()["streams"],
        json!(["agents"])
    );
    let response = fixture
        .refresh(&client, grant["refresh_token"].as_str().unwrap())
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    let refreshed = json_body(response).await;
    let access = fixture
        .client(refreshed["access_token"].as_str().unwrap())
        .await;
    let handle = access.create_subscription("agents", "after-restart").await;
    access
        .publish("agents", "after-restart", json!("durable"))
        .await;
    let events = access
        .call(
            "receive",
            json!({"handle": handle, "max_events": 1, "max_bytes": 16384, "wait": false}),
        )
        .await
        .ok();
    assert_eq!(events["events"][0]["publisher"], "alice");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn oauth_refresh_refuses_removed_subject_mapping() {
    let mut fixture = Fixture::start().await;
    let (client, grant) = fixture.grant().await;
    let config = fixture.config_dir.path().join("oauth.toml");
    let text = std::fs::read_to_string(&config).unwrap();
    std::fs::write(
        &config,
        text.replace("[[subject]]\ngithub_id = 12345\ncaller = \"alice\"\n", ""),
    )
    .unwrap();
    fixture.restart().await;
    rejected(
        fixture
            .refresh(&client, grant["refresh_token"].as_str().unwrap())
            .await,
        "invalid_grant",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn oauth_token_for_another_resource_is_refused() {
    let mut fixture = Fixture::start().await;
    let (client, grant) = fixture.grant().await;
    let config = fixture.config_dir.path().join("oauth.toml");
    let text = std::fs::read_to_string(&config).unwrap();
    std::fs::write(
        &config,
        text.replace(&fixture.resource, &format!("{}/other/mcp", fixture.issuer)),
    )
    .unwrap();
    fixture.restart().await;
    let response = fixture
        .http
        .post(&fixture.resource)
        .bearer_auth(grant["access_token"].as_str().unwrap())
        .header(ACCEPT, "application/json, text/event-stream")
        .header(CONTENT_TYPE, "application/json")
        .body(json!({"jsonrpc": "2.0", "id": 1, "method": "server/discover"}).to_string())
        .send()
        .await
        .expect("wrong-audience MCP request");
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    rejected(
        fixture
            .refresh(&client, grant["refresh_token"].as_str().unwrap())
            .await,
        "invalid_target",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn oauth_host_header_cannot_change_discovery_issuer_or_resource() {
    let mut fixture = Fixture::start().await;
    let mut headers = reqwest::header::HeaderMap::new();
    headers.insert("host", "evil.example".parse().unwrap());
    headers.insert("x-forwarded-host", "evil.example".parse().unwrap());
    headers.insert("x-forwarded-proto", "https".parse().unwrap());
    fixture.http = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .default_headers(headers)
        .build()
        .unwrap();
    for (path, key, expected) in [
        (
            "/.well-known/oauth-protected-resource",
            "resource",
            fixture.resource.as_str(),
        ),
        (
            "/.well-known/oauth-authorization-server",
            "issuer",
            fixture.issuer.as_str(),
        ),
    ] {
        let response = fixture
            .http
            .get(fixture.url(path))
            .header("host", "evil.example")
            .header("x-forwarded-host", "evil.example")
            .header("x-forwarded-proto", "https")
            .send()
            .await
            .expect("spoofed Host request");
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(json_body(response).await[key], expected);
    }
    let (_, grant) = fixture.grant().await;
    let access = fixture
        .client(grant["access_token"].as_str().unwrap())
        .await;
    assert_eq!(
        access.call("stream", json!({"action": "list"})).await.ok()["streams"],
        json!(["agents"])
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn oauth_pre_registered_client_uses_the_same_pkce_flow() {
    let fixture = Fixture::start().await;
    let code = fixture.code("pre-registered").await;
    let grant = fixture.exchange("pre-registered", &code).await;
    let access = fixture
        .client(grant["access_token"].as_str().unwrap())
        .await;
    assert_eq!(
        access.call("stream", json!({"action": "list"})).await.ok()["streams"],
        json!(["agents"])
    );
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn oauth_existing_session_cannot_bypass_unenrollment() {
    let fixture = Fixture::start().await;
    let (_, grant) = fixture.grant().await;
    let token = grant["access_token"].as_str().unwrap();
    let response = fixture.http.post(&fixture.resource)
        .bearer_auth(token)
        .header(ACCEPT, "application/json, text/event-stream")
        .header(CONTENT_TYPE, "application/json")
        .body(json!({
            "jsonrpc": "2.0", "id": 1, "method": "initialize",
            "params": ClientConfig::new(ClientCapabilities::default(), Implementation::new("oauth-contract", "0"))
                .with_protocol_version(ProtocolVersion::V_2025_11_25),
        }).to_string())
        .send().await.expect("create OAuth session");
    assert_eq!(response.status(), StatusCode::OK);
    let session = response
        .headers()
        .get("mcp-session-id")
        .expect("session ID")
        .clone();
    let _ = response.bytes().await.unwrap();
    let before = fixture
        .http
        .post(&fixture.resource)
        .bearer_auth(token)
        .header("mcp-session-id", &session)
        .header("mcp-protocol-version", "2025-11-25")
        .header(ACCEPT, "application/json, text/event-stream")
        .header(CONTENT_TYPE, "application/json")
        .body(json!({"jsonrpc": "2.0", "id": 2, "method": "tools/list"}).to_string())
        .send()
        .await
        .expect("live OAuth session before unenrollment");
    assert_eq!(before.status(), StatusCode::OK);
    let _ = before.bytes().await.unwrap();

    let bearer = fixture.client(&fixture.witness_token).await;
    let handle = bearer
        .create_subscription("agents", "revocation-witness")
        .await;
    let mut parked = bearer
        .start(
            "receive",
            json!({
                "handle": handle, "max_events": 1, "max_bytes": 16384, "wait": true
            }),
        )
        .await;
    parked.window_open().await;
    let config = fixture.config_dir.path().join("oauth.toml");
    let text = std::fs::read_to_string(&config).unwrap();
    std::fs::write(
        &config,
        text.replace("[[subject]]\ngithub_id = 12345\ncaller = \"alice\"\n", ""),
    )
    .unwrap();
    std::fs::write(
        fixture.server.token_file(),
        format!(
            "alice\t{}\nbob\t{}\n",
            fixture.alice_token, fixture.bob_token,
        ),
    )
    .unwrap();
    let status = std::process::Command::new("kill")
        .args(["-HUP", &fixture.server.pid().to_string()])
        .status()
        .expect("signal enrollment reload");
    assert!(status.success());
    assert!(
        parked.finish_result().await.is_err(),
        "revocation must terminate the enrolled caller's parked request"
    );
    let still_enrolled = fixture.client(&fixture.alice_token).await;
    assert_eq!(
        still_enrolled
            .call("stream", json!({"action": "list"}))
            .await
            .ok()["streams"],
        json!(["agents"]),
        "removing the OAuth subject must not revoke the original bearer credential"
    );

    let response = fixture
        .http
        .post(&fixture.resource)
        .bearer_auth(token)
        .header("mcp-session-id", session)
        .header("mcp-protocol-version", "2025-11-25")
        .header(ACCEPT, "application/json, text/event-stream")
        .header(CONTENT_TYPE, "application/json")
        .body(json!({"jsonrpc": "2.0", "id": 3, "method": "tools/list"}).to_string())
        .send()
        .await
        .expect("old session after unenrollment");
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn oauth_dynamic_client_for_mapped_subject_lists_aidevbox_with_full_tools() {
    let fixture = Fixture::start().await;
    let alice = fixture.client(&fixture.alice_token).await;
    alice
        .call("stream", json!({"action": "create", "name": "aidevbox"}))
        .await
        .ok();
    drop(alice);

    let (client, grant) = fixture.grant().await;
    let session = fixture
        .client(grant["access_token"].as_str().unwrap())
        .await;
    assert!(
        session.tool_names().contains(&"purge".to_owned()),
        "mapped subject on dynamic client must receive full tools: {:?}",
        session.tool_names()
    );
    let listed = session.call("stream", json!({"action": "list"})).await.ok();
    assert!(
        listed["streams"]
            .as_array()
            .unwrap()
            .contains(&json!("aidevbox")),
        "mapped subject on dynamic client must list aidevbox: {listed:#}"
    );
    drop(session);

    let refreshed_resp = fixture
        .refresh(&client, grant["refresh_token"].as_str().unwrap())
        .await;
    assert_eq!(refreshed_resp.status(), StatusCode::OK);
    let refreshed = json_body(refreshed_resp).await;
    let refreshed_session = fixture
        .client(refreshed["access_token"].as_str().unwrap())
        .await;
    assert!(
        refreshed_session.tool_names().contains(&"purge".to_owned()),
        "refreshed dynamic client must keep full tools: {:?}",
        refreshed_session.tool_names()
    );
    let listed_refreshed = refreshed_session
        .call("stream", json!({"action": "list"}))
        .await
        .ok();
    assert!(
        listed_refreshed["streams"]
            .as_array()
            .unwrap()
            .contains(&json!("aidevbox")),
        "refreshed dynamic client must list aidevbox: {listed_refreshed:#}"
    );
}
