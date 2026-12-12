//! Durable OAuth state outside the Minymaton queue schema.

use std::path::{Path, PathBuf};
use std::sync::{Mutex, PoisonError};

use rusqlite::{Connection, OpenFlags, OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize};

const SCHEMA: &str = "CREATE TABLE oauth_state (
    kind TEXT NOT NULL,
    key TEXT NOT NULL,
    value TEXT NOT NULL,
    PRIMARY KEY (kind, key)
) STRICT, WITHOUT ROWID;";

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Grant {
    pub(crate) client_id: String,
    pub(crate) resource: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) redirect_uri: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) code_challenge: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) subject: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) caller: Option<String>,
    pub(crate) expires_at: u64,
}

pub(crate) struct CodeRedemption<'a> {
    pub(crate) client_id: &'a str,
    pub(crate) redirect_uri: &'a str,
    pub(crate) resource: &'a str,
    pub(crate) challenge: &'a str,
    pub(crate) now: u64,
}

pub(crate) struct RefreshRotation<'a> {
    pub(crate) client_id: &'a str,
    pub(crate) resource: &'a str,
    pub(crate) now: u64,
    pub(crate) new_key: &'a str,
    pub(crate) new_value: &'a str,
}

pub(crate) trait GrantStore: Send + Sync {
    fn get(&self, kind: &str, key: &str) -> Result<Option<String>, String>;
    fn get_live(&self, kind: &str, key: &str, now: u64) -> Result<Option<String>, String>;
    fn put(&self, kind: &str, key: &str, value: &str) -> Result<(), String>;
    fn take_live(&self, kind: &str, key: &str, now: u64) -> Result<Option<String>, String>;
    fn redeem_code(&self, key: &str, expected: CodeRedemption<'_>)
    -> Result<Option<Grant>, String>;
    fn rotate_refresh(
        &self,
        key: &str,
        expected: RefreshRotation<'_>,
    ) -> Result<Option<Grant>, String>;
}

pub(crate) struct SqliteGrantStore {
    conn: Mutex<Connection>,
    lock: Mutex<std::fs::File>,
}

impl SqliteGrantStore {
    pub(crate) fn open(path: &Path, queue_path: Option<&Path>) -> Result<Self, String> {
        refuse_queue_alias(path, queue_path)?;
        let existing = path.exists();
        if existing {
            let check = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)
                .map_err(|error| {
                    format!(
                        "cannot read OAuth grant database {}: {error}",
                        path.display()
                    )
                })?;
            if inventory(&check)? != expected_inventory()? {
                return Err(format!("{} is not an OAuth grant database", path.display()));
            }
        }
        let lock_path = path.with_extension(format!(
            "{}lock",
            path.extension()
                .and_then(|value| value.to_str())
                .map_or_else(String::new, |value| format!("{value}."))
        ));
        let lock = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&lock_path)
            .map_err(|error| {
                format!(
                    "cannot open OAuth grant database lock {}: {error}",
                    lock_path.display()
                )
            })?;
        fs2::FileExt::lock_exclusive(&lock)
            .map_err(|error| format!("cannot lock {}: {error}", lock_path.display()))?;
        let conn = Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_CREATE,
        )
        .map_err(|error| {
            format!(
                "cannot open OAuth grant database {}: {error}",
                path.display()
            )
        })?;
        if !existing && inventory(&conn)?.is_empty() {
            conn.execute_batch(SCHEMA).map_err(|error| {
                format!(
                    "cannot prepare OAuth grant database {}: {error}",
                    path.display()
                )
            })?;
        } else if inventory(&conn)? != expected_inventory()? {
            return Err(format!("{} is not an OAuth grant database", path.display()));
        }
        fs2::FileExt::unlock(&lock)
            .map_err(|error| format!("cannot unlock {}: {error}", lock_path.display()))?;
        Ok(Self {
            conn: Mutex::new(conn),
            lock: Mutex::new(lock),
        })
    }

    fn with_lock<T>(
        &self,
        work: impl FnOnce(&mut Connection) -> Result<T, String>,
    ) -> Result<T, String> {
        let lock = self.lock.lock().unwrap_or_else(PoisonError::into_inner);
        fs2::FileExt::lock_exclusive(&*lock)
            .map_err(|error| format!("cannot lock OAuth grant database: {error}"))?;
        let result = {
            let mut conn = self.conn.lock().unwrap_or_else(PoisonError::into_inner);
            work(&mut conn)
        };
        let unlocked = fs2::FileExt::unlock(&*lock)
            .map_err(|error| format!("cannot unlock OAuth grant database: {error}"));
        let value = result?;
        unlocked?;
        Ok(value)
    }
}

impl GrantStore for SqliteGrantStore {
    fn get(&self, kind: &str, key: &str) -> Result<Option<String>, String> {
        self.with_lock(|conn| {
            conn.query_row(
                "SELECT value FROM oauth_state WHERE kind = ?1 AND key = ?2",
                params![kind, key],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql)
        })
    }

    fn get_live(&self, kind: &str, key: &str, now: u64) -> Result<Option<String>, String> {
        self.with_lock(|conn| {
            conn.query_row(
                "SELECT value FROM oauth_state \
                 WHERE kind = ?1 AND key = ?2 AND json_extract(value, '$.expires_at') > ?3",
                params![kind, key, now],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql)
        })
    }

    fn put(&self, kind: &str, key: &str, value: &str) -> Result<(), String> {
        self.with_lock(|conn| {
            conn.execute(
                "INSERT INTO oauth_state (kind, key, value) VALUES (?1, ?2, ?3) \
                 ON CONFLICT(kind, key) DO UPDATE SET value = excluded.value",
                params![kind, key, value],
            )
            .map_err(sql)?;
            Ok(())
        })
    }

    fn take_live(&self, kind: &str, key: &str, now: u64) -> Result<Option<String>, String> {
        self.with_lock(|conn| {
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql)?;
            let value: Option<String> = tx
                .query_row(
                    "SELECT value FROM oauth_state \
                     WHERE kind = ?1 AND key = ?2 AND json_extract(value, '$.expires_at') > ?3",
                    params![kind, key, now],
                    |row| row.get(0),
                )
                .optional()
                .map_err(sql)?;
            tx.execute(
                "DELETE FROM oauth_state WHERE kind = ?1 AND key = ?2",
                params![kind, key],
            )
            .map_err(sql)?;
            tx.commit().map_err(sql)?;
            Ok(value)
        })
    }

    fn redeem_code(
        &self,
        key: &str,
        expected: CodeRedemption<'_>,
    ) -> Result<Option<Grant>, String> {
        self.with_lock(|conn| {
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql)?;
            let value: Option<String> = tx
                .query_row(
                    "SELECT value FROM oauth_state WHERE kind = 'code' AND key = ?1",
                    [key],
                    |row| row.get(0),
                )
                .optional()
                .map_err(sql)?;
            let Some(value) = value else {
                tx.commit().map_err(sql)?;
                return Ok(None);
            };
            let grant = decode_grant(&value)?;
            if !valid_code(&grant, &expected) {
                tx.commit().map_err(sql)?;
                return Ok(None);
            }
            tx.execute(
                "DELETE FROM oauth_state WHERE kind = 'code' AND key = ?1",
                [key],
            )
            .map_err(sql)?;
            tx.commit().map_err(sql)?;
            Ok(Some(grant))
        })
    }

    fn rotate_refresh(
        &self,
        key: &str,
        expected: RefreshRotation<'_>,
    ) -> Result<Option<Grant>, String> {
        self.with_lock(|conn| {
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql)?;
            let value: Option<String> = tx
                .query_row(
                    "SELECT value FROM oauth_state WHERE kind = 'refresh' AND key = ?1",
                    [key],
                    |row| row.get(0),
                )
                .optional()
                .map_err(sql)?;
            let Some(value) = value else {
                tx.commit().map_err(sql)?;
                return Ok(None);
            };
            let grant = decode_grant(&value)?;
            if grant.client_id != expected.client_id
                || grant.resource != expected.resource
                || grant.expires_at <= expected.now
            {
                tx.commit().map_err(sql)?;
                return Ok(None);
            }
            tx.execute(
                "DELETE FROM oauth_state WHERE kind = 'refresh' AND key = ?1",
                [key],
            )
            .map_err(sql)?;
            tx.execute(
                "INSERT INTO oauth_state (kind, key, value) VALUES ('refresh', ?1, ?2)",
                params![expected.new_key, expected.new_value],
            )
            .map_err(sql)?;
            tx.commit().map_err(sql)?;
            Ok(Some(grant))
        })
    }
}

fn decode_grant(value: &str) -> Result<Grant, String> {
    serde_json::from_str(value).map_err(|error| format!("stored OAuth grant is malformed: {error}"))
}

fn valid_code(grant: &Grant, expected: &CodeRedemption<'_>) -> bool {
    grant.client_id == expected.client_id
        && grant.redirect_uri.as_deref() == Some(expected.redirect_uri)
        && grant.resource == expected.resource
        && grant.code_challenge.as_deref() == Some(expected.challenge)
        && grant.expires_at > expected.now
}

fn sql(error: rusqlite::Error) -> String {
    format!("OAuth grant database failed: {error}")
}

fn inventory(conn: &Connection) -> Result<Vec<String>, String> {
    conn.prepare(
        "SELECT type, name, tbl_name, sql FROM sqlite_master \
         WHERE name NOT LIKE 'sqlite\\_%' ESCAPE '\\' ORDER BY type, name",
    )
    .and_then(|mut statement| {
        statement
            .query_map([], |row| {
                Ok(format!(
                    "{}|{}|{}|{}",
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, Option<String>>(3)?.unwrap_or_default()
                ))
            })?
            .collect()
    })
    .map_err(sql)
}

fn expected_inventory() -> Result<Vec<String>, String> {
    let expected = Connection::open_in_memory().map_err(sql)?;
    expected.execute_batch(SCHEMA).map_err(sql)?;
    inventory(&expected)
}

#[cfg(unix)]
fn refuse_queue_alias(path: &Path, queue_path: Option<&Path>) -> Result<(), String> {
    use std::os::unix::fs::MetadataExt;
    let Some(queue_path) = queue_path else {
        return Ok(());
    };
    if path == queue_path || absolute_path(path)? == absolute_path(queue_path)? {
        return Err("OAuth grant_db aliases the Minymaton queue database".to_owned());
    }
    let (Ok(grant), Ok(queue)) = (path.metadata(), queue_path.metadata()) else {
        return Ok(());
    };
    if grant.dev() == queue.dev() && grant.ino() == queue.ino() {
        return Err("OAuth grant_db aliases the Minymaton queue database".to_owned());
    }
    Ok(())
}

#[cfg(not(unix))]
fn refuse_queue_alias(path: &Path, queue_path: Option<&Path>) -> Result<(), String> {
    if let Some(queue_path) = queue_path
        && (path == queue_path || absolute_path(path)? == absolute_path(queue_path)?)
    {
        return Err("OAuth grant_db aliases the Minymaton queue database".to_owned());
    }
    if let (Some(queue), Some(grant)) = (
        queue_path.and_then(|path| path.canonicalize().ok()),
        path.canonicalize().ok(),
    ) && grant == queue
    {
        return Err("OAuth grant_db aliases the Minymaton queue database".to_owned());
    }
    Ok(())
}

fn absolute_path(path: &Path) -> Result<PathBuf, String> {
    if path.is_absolute() {
        Ok(path.to_owned())
    } else {
        std::env::current_dir()
            .map(|cwd| cwd.join(path))
            .map_err(|error| format!("cannot resolve OAuth database path: {error}"))
    }
}
