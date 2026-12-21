use proxy_types::{ApiCallRecord, ProxyCallRecord};
use rusqlite::{params, Connection, Result as SqlResult};
use std::fs;
use std::path::Path;
use std::sync::mpsc::{self, Receiver, SyncSender};
use std::thread::{self, JoinHandle};
use tokio::sync::oneshot;
use uuid::Uuid;

const MAX_BATCH_SIZE: usize = 128;
const DB_CHANNEL_CAPACITY: usize = 2048;

pub enum DbEvent {
    ApiCall(ApiCallRecord),
    ProxyCall(ProxyCallRecord),
    Flush(oneshot::Sender<()>),
    ShrinkMemory(oneshot::Sender<()>),
    Shutdown(oneshot::Sender<()>),
}

fn configure_pragmas(conn: &Connection) -> SqlResult<()> {
    conn.execute_batch(
        "
        PRAGMA journal_mode = WAL;
        PRAGMA synchronous = NORMAL;
        PRAGMA temp_store = MEMORY;
        PRAGMA cache_size = -4096;
        PRAGMA journal_size_limit = 4194304;
        PRAGMA busy_timeout = 5000;
        ",
    )
}

fn ensure_optional_columns(conn: &Connection, table: &str) {
    let cols = [
        ("call_type", "TEXT", Some("'chat'")),
        ("calls_count", "INTEGER", Some("1")),
        ("route_name", "TEXT", None),
        ("upstream_url", "TEXT", None),
        ("retries_attempted", "INTEGER", Some("0")),
        ("absorbed_429", "INTEGER", Some("0")),
    ];
    for (col, col_type, default_val) in cols {
        let sql = match default_val {
            Some(def) => format!("ALTER TABLE {table} ADD COLUMN {col} {col_type} DEFAULT {def}"),
            None => format!("ALTER TABLE {table} ADD COLUMN {col} {col_type}"),
        };
        let _ = conn.execute(&sql, []);
    }
}

fn ensure_telemetry_meta(conn: &Connection) -> SqlResult<()> {
    conn.execute_batch(
        "
        CREATE TABLE IF NOT EXISTS _telemetry_meta (
            key TEXT PRIMARY KEY,
            value TEXT
        );
        ",
    )?;
    let has_id: bool = conn
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM _telemetry_meta WHERE key = 'db_instance_id')",
            [],
            |r| r.get(0),
        )
        .unwrap_or(false);
    if !has_id {
        let id = Uuid::new_v4().simple().to_string();
        conn.execute(
            "INSERT OR IGNORE INTO _telemetry_meta (key, value) VALUES ('db_instance_id', ?1)",
            [&id],
        )?;
    }
    conn.execute(
        "INSERT OR IGNORE INTO _telemetry_meta (key, value) VALUES ('compaction_version', '1')",
        [],
    )?;
    Ok(())
}

pub fn init_db_sync(path: &Path) -> SqlResult<()> {
    if let Some(parent) = path.parent() {
        let _ = fs::create_dir_all(parent);
    }
    if let Ok(meta) = fs::metadata(path) {
        if meta.len() == 0 {
            let _ = fs::remove_file(path);
        }
    }
    let conn = Connection::open(path)?;
    configure_pragmas(&conn)?;
    conn.execute_batch(
        "
        CREATE TABLE IF NOT EXISTS api_calls (
            id                INTEGER PRIMARY KEY AUTOINCREMENT,
            timestamp         TEXT    NOT NULL,
            model             TEXT,
            endpoint          TEXT,
            input_tokens      INTEGER,
            output_tokens     INTEGER,
            ttfb_ms           REAL,
            total_ms          REAL,
            tokens_per_s      REAL,
            server_running    REAL,
            server_tok_s      REAL,
            server_model      TEXT,
            status_code       INTEGER,
            error             TEXT,
            call_type         TEXT DEFAULT 'chat',
            calls_count       INTEGER DEFAULT 1,
            route_name        TEXT,
            upstream_url      TEXT,
            retries_attempted INTEGER DEFAULT 0,
            absorbed_429      INTEGER DEFAULT 0
        );
        CREATE TABLE IF NOT EXISTS proxy_calls (
            id                INTEGER PRIMARY KEY AUTOINCREMENT,
            timestamp         TEXT    NOT NULL,
            endpoint          TEXT,
            method            TEXT,
            call_type         TEXT,
            model             TEXT,
            status_code       INTEGER,
            error             TEXT,
            logged            INTEGER DEFAULT 0,
            ttfb_ms           REAL,
            total_ms          REAL,
            calls_count       INTEGER DEFAULT 1,
            route_name        TEXT,
            upstream_url      TEXT,
            retries_attempted INTEGER DEFAULT 0,
            absorbed_429      INTEGER DEFAULT 0
        );
        ",
    )?;
    ensure_optional_columns(&conn, "api_calls");
    ensure_optional_columns(&conn, "proxy_calls");

    conn.execute_batch(
        "
        CREATE INDEX IF NOT EXISTS idx_ts ON api_calls(timestamp);
        CREATE INDEX IF NOT EXISTS idx_model ON api_calls(model);
        CREATE INDEX IF NOT EXISTS idx_type ON api_calls(call_type);
        CREATE INDEX IF NOT EXISTS idx_api_calls_ts_id ON api_calls(timestamp DESC, id DESC);
        CREATE INDEX IF NOT EXISTS idx_api_calls_model_ts ON api_calls(model, timestamp DESC);
        CREATE INDEX IF NOT EXISTS idx_proxy_ts ON proxy_calls(timestamp);
        CREATE INDEX IF NOT EXISTS idx_proxy_calls_ts_id ON proxy_calls(timestamp DESC, id DESC);
        ",
    )?;
    ensure_telemetry_meta(&conn)?;
    Ok(())
}

pub struct TelemetryDbWriter {
    tx: SyncSender<DbEvent>,
    handle: Option<JoinHandle<()>>,
}

impl TelemetryDbWriter {
    pub fn start(db_path: &Path) -> SqlResult<Self> {
        init_db_sync(db_path)?;
        let conn = Connection::open(db_path)?;
        configure_pragmas(&conn)?;

        let (tx, rx) = mpsc::sync_channel::<DbEvent>(DB_CHANNEL_CAPACITY);
        let handle = thread::Builder::new()
            .name("telemetry-db-writer".to_string())
            .spawn(move || Self::writer_loop(conn, rx))
            .expect("spawn telemetry-db-writer thread");

        Ok(Self {
            tx,
            handle: Some(handle),
        })
    }

    pub fn send_api_call(&self, rec: ApiCallRecord) {
        if let Err(mpsc::TrySendError::Full(_)) = self.tx.try_send(DbEvent::ApiCall(rec)) {
            eprintln!("[telemetry] Warning: DB writer channel full ({DB_CHANNEL_CAPACITY}); dropping ApiCall record");
        }
    }

    pub fn send_proxy_call(&self, rec: ProxyCallRecord) {
        if let Err(mpsc::TrySendError::Full(_)) = self.tx.try_send(DbEvent::ProxyCall(rec)) {
            eprintln!("[telemetry] Warning: DB writer channel full ({DB_CHANNEL_CAPACITY}); dropping ProxyCall record");
        }
    }

    pub async fn flush(&self) {
        let (tx, rx) = oneshot::channel();
        if self.tx.send(DbEvent::Flush(tx)).is_ok() {
            let _ = rx.await;
        }
    }

    pub async fn shrink_memory(&self) {
        let (tx, rx) = oneshot::channel();
        if self.tx.send(DbEvent::ShrinkMemory(tx)).is_ok() {
            let _ = rx.await;
        }
    }

    pub async fn shutdown(mut self) {
        let (tx, rx) = oneshot::channel();
        if self.tx.send(DbEvent::Shutdown(tx)).is_ok() {
            let _ = rx.await;
        }
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }

    fn writer_loop(conn: Connection, rx: Receiver<DbEvent>) {
        let mut batch: Vec<DbEvent> = Vec::with_capacity(MAX_BATCH_SIZE);
        loop {
            let Ok(first) = rx.recv() else {
                break;
            };
            batch.push(first);
            while batch.len() < MAX_BATCH_SIZE {
                match rx.try_recv() {
                    Ok(ev) => batch.push(ev),
                    Err(_) => break,
                }
            }

            let mut flush_acks: Vec<oneshot::Sender<()>> = Vec::new();
            let mut shrink_acks: Vec<oneshot::Sender<()>> = Vec::new();
            let mut shutdown_acks: Vec<oneshot::Sender<()>> = Vec::new();

            let has_writes = batch
                .iter()
                .any(|ev| matches!(ev, DbEvent::ApiCall(_) | DbEvent::ProxyCall(_)));

            let in_tx = if has_writes {
                let ok = conn.execute_batch("BEGIN IMMEDIATE;").is_ok();
                if !ok {
                    eprintln!("[telemetry] Warning: BEGIN IMMEDIATE failed; falling back to autocommit for batch of {} events", batch.len());
                }
                ok
            } else {
                false
            };
            for ev in batch.drain(..) {
                match ev {
                    DbEvent::ApiCall(r) => {
                        if let Ok(mut stmt) = conn.prepare_cached(
                            "INSERT INTO api_calls (
                                timestamp, model, endpoint, input_tokens, output_tokens,
                                ttfb_ms, total_ms, tokens_per_s, server_running, server_tok_s,
                                server_model, status_code, error, call_type, calls_count,
                                route_name, upstream_url, retries_attempted, absorbed_429
                            ) VALUES (
                                ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10,
                                ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19
                            )",
                        ) {
                            let _ = stmt.execute(params![
                                r.timestamp,
                                r.model,
                                r.endpoint,
                                r.input_tokens,
                                r.output_tokens,
                                r.ttfb_ms,
                                r.total_ms,
                                r.tokens_per_s,
                                r.server_running,
                                r.server_tok_s,
                                r.server_model,
                                r.status_code,
                                r.error,
                                r.call_type,
                                r.calls_count,
                                r.route_name,
                                r.upstream_url,
                                r.retries_attempted,
                                r.absorbed_429,
                            ]);
                        }
                    }
                    DbEvent::ProxyCall(r) => {
                        if let Ok(mut stmt) = conn.prepare_cached(
                            "INSERT INTO proxy_calls (
                                timestamp, endpoint, method, call_type, model,
                                status_code, error, logged, ttfb_ms, total_ms,
                                calls_count, route_name, upstream_url, retries_attempted, absorbed_429
                            ) VALUES (
                                ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10,
                                ?11, ?12, ?13, ?14, ?15
                            )",
                        ) {
                            let _ = stmt.execute(params![
                                r.timestamp,
                                r.endpoint,
                                r.method,
                                r.call_type,
                                r.model,
                                r.status_code,
                                r.error,
                                r.logged,
                                r.ttfb_ms,
                                r.total_ms,
                                r.calls_count,
                                r.route_name,
                                r.upstream_url,
                                r.retries_attempted,
                                r.absorbed_429,
                            ]);
                        }
                    }
                    DbEvent::Flush(tx) => flush_acks.push(tx),
                    DbEvent::ShrinkMemory(tx) => shrink_acks.push(tx),
                    DbEvent::Shutdown(tx) => shutdown_acks.push(tx),
                }
            }
            if in_tx {
                if let Err(e) = conn.execute_batch("COMMIT;") {
                    eprintln!("[telemetry] Warning: COMMIT failed: {e}");
                    let _ = conn.execute_batch("ROLLBACK;");
                }
            }

            if !shrink_acks.is_empty() {
                let _ = conn.execute_batch("PRAGMA shrink_memory;");
                batch.shrink_to(MAX_BATCH_SIZE);
                for tx in shrink_acks {
                    let _ = tx.send(());
                }
            }

            for tx in flush_acks {
                let _ = tx.send(());
            }
            if !shutdown_acks.is_empty() {
                for tx in shutdown_acks {
                    let _ = tx.send(());
                }
                break;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proxy_types::utc_iso_now;

    #[tokio::test]
    async fn test_db_writer_init_batch_and_flush() {
        let tmp_dir = std::env::temp_dir().join(format!("llm_proxy_db_test_{}", std::process::id()));
        let _ = fs::create_dir_all(&tmp_dir);
        let db_path = tmp_dir.join("test_telemetry.db");
        let _ = fs::remove_file(&db_path);

        let writer = TelemetryDbWriter::start(&db_path).unwrap();
        writer.send_api_call(ApiCallRecord {
            timestamp: utc_iso_now(),
            model: "gpt-4o".to_string(),
            endpoint: "/v1/chat/completions".to_string(),
            input_tokens: Some(10),
            output_tokens: Some(20),
            ttfb_ms: Some(12.5),
            total_ms: Some(45.0),
            tokens_per_s: Some(100.0),
            server_running: None,
            server_tok_s: None,
            server_model: None,
            status_code: Some(200),
            error: None,
            call_type: "chat".to_string(),
            calls_count: 1,
            route_name: Some("Default".to_string()),
            upstream_url: Some("https://example.com/v1".to_string()),
            retries_attempted: 0,
            absorbed_429: 0,
        });
        writer.send_proxy_call(ProxyCallRecord {
            timestamp: utc_iso_now(),
            endpoint: "/v1/models".to_string(),
            method: "GET".to_string(),
            call_type: "model_list".to_string(),
            model: String::new(),
            status_code: Some(200),
            error: None,
            logged: 0,
            ttfb_ms: Some(5.0),
            total_ms: Some(6.0),
            calls_count: 1,
            route_name: Some("Default".to_string()),
            upstream_url: Some("https://example.com/v1".to_string()),
            retries_attempted: 0,
            absorbed_429: 0,
        });
        writer.flush().await;
        writer.shutdown().await;

        let conn = Connection::open(&db_path).unwrap();
        let api_cnt: i64 = conn
            .query_row("SELECT COUNT(*) FROM api_calls", [], |r| r.get(0))
            .unwrap();
        let proxy_cnt: i64 = conn
            .query_row("SELECT COUNT(*) FROM proxy_calls", [], |r| r.get(0))
            .unwrap();
        let idx_cnt: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE type='index' AND name LIKE 'idx_%'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(api_cnt, 1);
        assert_eq!(proxy_cnt, 1);
        assert_eq!(idx_cnt, 7);

        let _ = fs::remove_dir_all(&tmp_dir);
    }
}
