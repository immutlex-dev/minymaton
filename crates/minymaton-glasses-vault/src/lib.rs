//! Capability-keyed session state storage for the Minymaton glasses web app.

use std::collections::HashMap;
use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};

use axum::extract::{DefaultBodyLimit, Path as AxumPath, State};
use axum::http::StatusCode;
use axum::http::header::CACHE_CONTROL;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

const MAX_BODY_BYTES: usize = 64 * 1024;
const MIN_KEY_LEN: usize = 32;
const MAX_KEY_LEN: usize = 128;

type KeyLock = Arc<Mutex<()>>;
type LockMap = Arc<Mutex<HashMap<[u8; 32], KeyLock>>>;

#[derive(Clone)]
pub struct VaultState {
    dir: PathBuf,
    locks: LockMap,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct SlotPayload {
    pub state: Value,
}

impl VaultState {
    pub fn open(dir: impl Into<PathBuf>) -> io::Result<Self> {
        let dir = dir.into();
        fs::create_dir_all(&dir)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&dir, fs::Permissions::from_mode(0o700))?;
        }
        Ok(Self {
            dir,
            locks: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    fn key_lock(&self, digest: &[u8; 32]) -> KeyLock {
        let mut map = self.locks.lock().unwrap_or_else(PoisonError::into_inner);
        Arc::clone(map.entry(*digest).or_insert_with(|| Arc::new(Mutex::new(()))))
    }

    fn slot_path(&self, digest: &[u8; 32]) -> PathBuf {
        let mut hex = String::with_capacity(64);
        for byte in digest {
            hex.push_str(&format!("{byte:02x}"));
        }
        self.dir.join(format!("{hex}.json"))
    }

    fn write_atomic(&self, path: &Path, bytes: &[u8]) -> io::Result<()> {
        let mut rand_bytes = [0u8; 8];
        getrandom::fill(&mut rand_bytes).map_err(|err| io::Error::other(err.to_string()))?;
        let suffix = u64::from_le_bytes(rand_bytes);
        let tmp = self.dir.join(format!(".tmp-{suffix:016x}"));
        let mut opts = OpenOptions::new();
        opts.create_new(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        let mut file = opts.open(&tmp)?;
        if let Err(err) = file.write_all(bytes).and_then(|()| file.sync_all()) {
            let _ = fs::remove_file(&tmp);
            return Err(err);
        }
        drop(file);
        if let Err(err) = fs::rename(&tmp, path) {
            let _ = fs::remove_file(&tmp);
            return Err(err);
        }
        Ok(())
    }
}

pub fn router(state: VaultState) -> Router {
    Router::new()
        .route("/api/slots", post(create_slot))
        .route("/api/slots/{key}", get(get_slot).put(put_slot))
        .layer(DefaultBodyLimit::max(MAX_BODY_BYTES))
        .with_state(state)
}

fn valid_key(key: &str) -> bool {
    (MIN_KEY_LEN..=MAX_KEY_LEN).contains(&key.len())
        && key
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

fn key_digest(key: &str) -> Option<[u8; 32]> {
    if !valid_key(key) {
        return None;
    }
    Some(Sha256::digest(key.as_bytes()).into())
}

fn no_store_json(status: StatusCode, body: Value) -> Response {
    (status, [(CACHE_CONTROL, "no-store")], Json(body)).into_response()
}

fn err_response(status: StatusCode, code: &str, message: &str) -> Response {
    no_store_json(status, json!({ "code": code, "message": message }))
}

async fn create_slot(
    State(vault): State<VaultState>,
    Json(payload): Json<SlotPayload>,
) -> Response {
    if !payload.state.is_object() {
        return err_response(StatusCode::BAD_REQUEST, "invalid_state", "state must be a JSON object");
    }
    let mut raw_key = [0u8; 32];
    if let Err(err) = getrandom::fill(&mut raw_key) {
        return err_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            "rng_failed",
            &format!("cannot generate slot key: {err}"),
        );
    }
    let key = URL_SAFE_NO_PAD.encode(raw_key);
    let digest: [u8; 32] = Sha256::digest(key.as_bytes()).into();
    let encoded = match serde_json::to_vec(&payload.state) {
        Ok(bytes) => bytes,
        Err(err) => {
            return err_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "encode_failed",
                &format!("cannot encode slot state: {err}"),
            );
        }
    };
    let lock = vault.key_lock(&digest);
    let _guard = lock.lock().unwrap_or_else(PoisonError::into_inner);
    let path = vault.slot_path(&digest);
    if let Err(err) = vault.write_atomic(&path, &encoded) {
        return err_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            "write_failed",
            &format!("cannot persist slot: {err}"),
        );
    }
    no_store_json(StatusCode::CREATED, json!({ "key": key, "state": payload.state }))
}

async fn get_slot(
    State(vault): State<VaultState>,
    AxumPath(key): AxumPath<String>,
) -> Response {
    let Some(digest) = key_digest(&key) else {
        return err_response(StatusCode::NOT_FOUND, "not_found", "unknown slot");
    };
    let lock = vault.key_lock(&digest);
    let _guard = lock.lock().unwrap_or_else(PoisonError::into_inner);
    let path = vault.slot_path(&digest);
    let bytes = match fs::read(&path) {
        Ok(bytes) => bytes,
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            return err_response(StatusCode::NOT_FOUND, "not_found", "unknown slot");
        }
        Err(err) => {
            return err_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "read_failed",
                &format!("cannot read slot: {err}"),
            );
        }
    };
    let state: Value = match serde_json::from_slice(&bytes) {
        Ok(val) => val,
        Err(err) => {
            return err_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "corrupt_slot",
                &format!("corrupt slot JSON: {err}"),
            );
        }
    };
    no_store_json(StatusCode::OK, json!({ "state": state }))
}

async fn put_slot(
    State(vault): State<VaultState>,
    AxumPath(key): AxumPath<String>,
    Json(payload): Json<SlotPayload>,
) -> Response {
    if !payload.state.is_object() {
        return err_response(StatusCode::BAD_REQUEST, "invalid_state", "state must be a JSON object");
    }
    let Some(digest) = key_digest(&key) else {
        return err_response(StatusCode::NOT_FOUND, "not_found", "unknown slot");
    };
    let lock = vault.key_lock(&digest);
    let _guard = lock.lock().unwrap_or_else(PoisonError::into_inner);
    let path = vault.slot_path(&digest);
    if !path.exists() {
        return err_response(StatusCode::NOT_FOUND, "not_found", "unknown slot");
    }
    let encoded = match serde_json::to_vec(&payload.state) {
        Ok(bytes) => bytes,
        Err(err) => {
            return err_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "encode_failed",
                &format!("cannot encode slot state: {err}"),
            );
        }
    };
    if let Err(err) = vault.write_atomic(&path, &encoded) {
        return err_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            "write_failed",
            &format!("cannot persist slot: {err}"),
        );
    }
    no_store_json(StatusCode::OK, json!({ "state": payload.state }))
}
