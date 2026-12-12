//! Reopen the same real queue with the previous release and the OAuth build.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use rmcp::model::ProtocolVersion;
use serde_json::json;
use sha2::{Digest, Sha256};
use tempfile::TempDir;

use crate::common::{Lifecycle, Server};

struct QueueFixture {
    dir: Arc<TempDir>,
    baseline: PathBuf,
    token: String,
    digest: [u8; 32],
}

impl QueueFixture {
    async fn from_previous_release() -> Self {
        let baseline =
            PathBuf::from(std::env::var_os("MINYMATON_BASELINE_SERVER").expect(
                "MINYMATON_BASELINE_SERVER must name the separately built previous release",
            ));
        assert!(baseline.is_file(), "the previous release binary is missing");
        let dir = Arc::new(
            tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).expect("compatibility directory"),
        );
        let credential = || {
            let mut bytes = [0u8; 32];
            getrandom::fill(&mut bytes).expect("ephemeral compatibility credential");
            bytes
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>()
        };
        let token = credential();
        std::fs::write(dir.path().join("tokens.conf"), format!("owner\t{token}\n")).unwrap();
        let secret = dir.path().join("github-secret");
        std::fs::write(&secret, credential()).unwrap();
        std::fs::write(
            dir.path().join("oauth.toml"),
            format!(
                "issuer = \"http://127.0.0.1:30000\"\n\
                 resource = \"http://127.0.0.1:30000/minymaton/mcp\"\n\
                 grant_db = \"{}\"\n\
                 [github]\n\
                 client_id = \"compatibility-fixture\"\n\
                 client_secret_file = \"{}\"\n\
                 authorize_url = \"http://127.0.0.1:1/authorize\"\n\
                 token_url = \"http://127.0.0.1:1/token\"\n\
                 user_url = \"http://127.0.0.1:1/user\"\n\
                 [[subject]]\n\
                 github_id = 12345\n\
                 caller = \"owner\"\n",
                dir.path().join("grants.sqlite3").display(),
                secret.display()
            ),
        )
        .unwrap();
        let mut fixture = Self {
            dir,
            baseline,
            token,
            digest: [0u8; 32],
        };
        let mut server = fixture.start(&fixture.baseline, false).await;
        let client = server
            .client_with_token(
                &fixture.token,
                Lifecycle::Initialize(ProtocolVersion::V_2025_11_25),
            )
            .await;
        client.create_stream("preserved").await;
        drop(client);
        server.stop();
        fixture.checkpoint();
        fixture.digest = fixture.queue_digest();
        fixture
    }

    async fn start(&self, binary: &Path, oauth: bool) -> Server {
        let mut options = vec![
            "--bearer-token-file".to_owned(),
            self.dir
                .path()
                .join("tokens.conf")
                .to_str()
                .unwrap()
                .to_owned(),
        ];
        if oauth {
            options.extend([
                "--oauth-config".to_owned(),
                self.dir
                    .path()
                    .join("oauth.toml")
                    .to_str()
                    .unwrap()
                    .to_owned(),
            ]);
        }
        Server::start_binary_in(binary, Arc::clone(&self.dir), options).await
    }

    fn checkpoint(&self) {
        let connection = rusqlite::Connection::open(self.dir.path().join("queue.sqlite3")).unwrap();
        let (busy, _, _): (i64, i64, i64) = connection
            .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?))
            })
            .unwrap();
        assert_eq!(busy, 0, "checkpoint must finish after the server exits");
        connection.close().unwrap();
    }

    fn queue_digest(&self) -> [u8; 32] {
        Sha256::digest(std::fs::read(self.dir.path().join("queue.sqlite3")).unwrap()).into()
    }

    async fn reopen(&self, binary: &Path, oauth: bool) {
        let mut server = self.start(binary, oauth).await;
        let client = server
            .client_with_token(
                &self.token,
                Lifecycle::Initialize(ProtocolVersion::V_2025_11_25),
            )
            .await;
        assert_eq!(
            client.call("stream", json!({"action": "list"})).await.ok()["streams"],
            json!(["agents", "preserved"])
        );
        drop(client);
        server.stop();
        self.checkpoint();
        assert_eq!(
            self.queue_digest(),
            self.digest,
            "the existing queue bytes changed"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn oauth_existing_queue_without_oauth_reopens_byte_for_byte() {
    let fixture = QueueFixture::from_previous_release().await;
    fixture
        .reopen(Path::new(env!("CARGO_BIN_EXE_minymaton-server")), false)
        .await;
    assert!(!fixture.dir.path().join("grants.sqlite3").exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn oauth_enabling_oauth_leaves_existing_queue_unchanged() {
    let fixture = QueueFixture::from_previous_release().await;
    fixture
        .reopen(Path::new(env!("CARGO_BIN_EXE_minymaton-server")), true)
        .await;
    assert!(fixture.dir.path().join("grants.sqlite3").exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn oauth_previous_release_reopens_queue_after_oauth() {
    let fixture = QueueFixture::from_previous_release().await;
    fixture
        .reopen(Path::new(env!("CARGO_BIN_EXE_minymaton-server")), true)
        .await;
    fixture.reopen(&fixture.baseline, false).await;
}
