//! Public SQLite OAuth contract over the real server's HTTP boundary.

use reqwest::StatusCode;
use reqwest::header::{ACCEPT, CONTENT_TYPE, WWW_AUTHENTICATE};
use serde_json::{Value, json};
use tempfile::TempDir;

use crate::common::Server;

const RESOURCE: &str = "https://resource.example/minymaton/mcp";
const ISSUER: &str = "https://resource.example";

fn random_token() -> String {
    let mut bytes = [0u8; 32];
    getrandom::fill(&mut bytes).expect("generate an ephemeral test credential");
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

struct Fixture {
    server: Server,
    _config_dir: TempDir,
}

impl Fixture {
    async fn start() -> Self {
        let dir = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).expect("config directory");
        let config = dir.path().join("oauth.toml");
        let secret_file = dir.path().join("github-secret");
        std::fs::write(&secret_file, random_token()).expect("write ephemeral GitHub credential");
        std::fs::write(
            &config,
            format!(
                "issuer = \"{ISSUER}\"\n\
                 resource = \"{RESOURCE}\"\n\
                 [github]\n\
                 client_id = \"oauth-contract-fixture\"\n\
                 client_secret_file = \"{}\"\n\
                 authorize_url = \"http://127.0.0.1:1/authorize\"\n\
                 token_url = \"http://127.0.0.1:1/token\"\n\
                 user_url = \"http://127.0.0.1:1/user\"\n\
                 [[subject]]\n\
                 github_id = 12345\n\
                 caller = \"alice\"\n",
                secret_file.display()
            ),
        )
        .expect("write isolated OAuth configuration");
        let server = Server::start_with_bearer_tokens_and_options(
            &format!("alice\t{}\n", random_token()),
            &["--oauth-config", config.to_str().expect("config path")],
        )
        .await;
        Self {
            server,
            _config_dir: dir,
        }
    }

    fn url(&self, path: &str) -> String {
        format!(
            "{}{path}",
            self.server.url().strip_suffix("/mcp").expect("server base")
        )
    }
}

async fn json_body(response: reqwest::Response) -> Value {
    serde_json::from_str(&response.text().await.expect("HTTP body")).expect("JSON response")
}

#[tokio::test(flavor = "multi_thread")]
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
        assert_eq!(body["resource"], RESOURCE);
        assert_eq!(body["authorization_servers"], json!([ISSUER]));
        assert_eq!(body["bearer_methods_supported"], json!(["header"]));
    }
    assert!(
        fixture.server.requests().is_empty(),
        "discovery must not enter the MCP request log"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn oauth_authorization_metadata_advertises_s256_and_refresh() {
    let fixture = Fixture::start().await;
    let response = reqwest::get(fixture.url("/.well-known/oauth-authorization-server"))
        .await
        .expect("authorization metadata");
    assert_eq!(response.status(), StatusCode::OK);
    let body = json_body(response).await;
    assert_eq!(body["issuer"], ISSUER);
    assert_eq!(
        body["authorization_endpoint"],
        format!("{ISSUER}/oauth/authorize")
    );
    assert_eq!(body["token_endpoint"], format!("{ISSUER}/oauth/token"));
    assert_eq!(
        body["registration_endpoint"],
        format!("{ISSUER}/oauth/register")
    );
    assert_eq!(body["code_challenge_methods_supported"], json!(["S256"]));
    assert_eq!(body["response_types_supported"], json!(["code"]));
    assert_eq!(
        body["grant_types_supported"],
        json!(["authorization_code", "refresh_token"])
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn oauth_unauthorized_mcp_points_to_resource_metadata() {
    let fixture = Fixture::start().await;
    let http = reqwest::Client::new();
    for url in [
        fixture.server.url().to_owned(),
        fixture.server.agent_url("worker"),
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
                "Bearer resource_metadata=\"{ISSUER}/.well-known/oauth-protected-resource/minymaton/mcp\""
            )
        );
    }
    assert!(fixture.server.requests().is_empty());
}
