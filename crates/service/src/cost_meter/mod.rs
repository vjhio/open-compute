pub(crate) mod http;
pub mod pricing;

use open_compute_core::{ErrorCode, PlatformError, WorkerId};
use open_compute_storage::PlatformStorage;
use pricing::{CostSummary, StorageUsage, WorkerUsage, evaluate_costs};
use rusqlite::{Connection, OptionalExtension as _, params};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{Duration, Instant};

const DO_MEMORY_GB: f64 = 0.125;
const MAX_REQUEST_IO_ENTRIES: usize = 4096;
const REQUEST_IO_TTL: Duration = Duration::from_secs(300);

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WorkerMeterEntry {
    pub worker: String,
    pub usage: WorkerUsage,
    pub cost: CostSummary,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct MeterReport {
    pub schema_version: u32,
    pub started_at_ms: i64,
    pub captured_at_ms: i64,
    pub elapsed_seconds: f64,
    pub cpu_ms_mode: String,
    pub d1_rows_read_mode: String,
    pub storage: StorageUsage,
    pub workers: Vec<WorkerMeterEntry>,
    pub totals: WorkerMeterEntry,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct EmptyMeterResult {
    pub status: String,
    pub outcome: String,
    pub worker: Option<String>,
    pub cleared_workers: u64,
    pub started_at_ms: i64,
}

#[derive(Default)]
struct MeterBuffer {
    pending: BTreeMap<String, WorkerUsage>,
    request_io_ms: HashMap<String, (f64, Instant)>,
    worker_names: HashMap<WorkerId, String>,
}

pub struct CostMeter {
    db_path: PathBuf,
    data_root: PathBuf,
    buffer: Mutex<MeterBuffer>,
    db_lock: Mutex<()>,
}

impl std::fmt::Debug for CostMeter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CostMeter")
            .field("db_path", &self.db_path)
            .finish_non_exhaustive()
    }
}

impl CostMeter {
    pub fn open(data_root: &Path) -> Result<Self, PlatformError> {
        let db_path = data_root.join("metering.sqlite");
        let conn = open_db(&db_path)?;
        init_schema(&conn)?;
        Ok(Self {
            db_path,
            data_root: data_root.to_path_buf(),
            buffer: Mutex::new(MeterBuffer::default()),
            db_lock: Mutex::new(()),
        })
    }

    pub fn register_worker(&self, worker_id: WorkerId, name: &str) {
        let mut guard = self
            .buffer
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.worker_names.insert(worker_id, name.to_owned());
    }

    pub fn resolve_worker_name(&self, worker_id: WorkerId, storage: &PlatformStorage) -> String {
        {
            let guard = self
                .buffer
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(name) = guard.worker_names.get(&worker_id) {
                return name.clone();
            }
        }
        let resolved = storage
            .db()
            .worker_name(worker_id)
            .unwrap_or_else(|| worker_id.to_string());
        self.register_worker(worker_id, &resolved);
        resolved
    }

    pub fn record_request_io(&self, request_id: &str, duration: Duration) {
        if request_id.is_empty() {
            return;
        }
        let ms = duration.as_secs_f64() * 1000.0;
        let now = Instant::now();
        let mut guard = self
            .buffer
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if guard.request_io_ms.len() >= MAX_REQUEST_IO_ENTRIES {
            guard
                .request_io_ms
                .retain(|_, (_, seen)| now.saturating_duration_since(*seen) < REQUEST_IO_TTL);
        }
        guard
            .request_io_ms
            .entry(request_id.to_owned())
            .and_modify(|(total, seen)| {
                *total += ms;
                *seen = now;
            })
            .or_insert((ms, now));
    }

    pub fn record_worker_request(
        &self,
        worker: &str,
        request_id: &str,
        wall: Duration,
        static_asset: bool,
    ) {
        let wall_ms = wall.as_secs_f64() * 1000.0;
        let mut guard = self
            .buffer
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let io_ms = guard
            .request_io_ms
            .remove(request_id)
            .map_or(0.0, |(ms, _)| ms);
        let entry = guard.pending.entry(worker.to_owned()).or_default();
        if static_asset {
            entry.workers_static_requests = entry.workers_static_requests.saturating_add(1);
        } else {
            entry.workers_requests = entry.workers_requests.saturating_add(1);
            entry.workers_wall_ms += wall_ms;
            entry.workers_est_cpu_ms += (wall_ms - io_ms).max(0.0);
        }
    }

    pub fn record_d1(&self, worker: &str, rows_read: u64, rows_written: u64) {
        let mut guard = self
            .buffer
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let entry = guard.pending.entry(worker.to_owned()).or_default();
        entry.d1_rows_read = entry.d1_rows_read.saturating_add(rows_read);
        entry.d1_rows_written = entry.d1_rows_written.saturating_add(rows_written);
    }

    pub fn record_r2_class_a(&self, worker: &str, count: u64) {
        let mut guard = self
            .buffer
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let entry = guard.pending.entry(worker.to_owned()).or_default();
        entry.r2_class_a_ops = entry.r2_class_a_ops.saturating_add(count);
    }

    pub fn record_r2_class_b(&self, worker: &str, count: u64) {
        let mut guard = self
            .buffer
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let entry = guard.pending.entry(worker.to_owned()).or_default();
        entry.r2_class_b_ops = entry.r2_class_b_ops.saturating_add(count);
    }

    pub fn record_r2_free(&self, worker: &str, count: u64) {
        let mut guard = self
            .buffer
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let entry = guard.pending.entry(worker.to_owned()).or_default();
        entry.r2_free_ops = entry.r2_free_ops.saturating_add(count);
    }

    pub fn record_do_request(&self, worker: &str, duration: Duration) {
        let mut guard = self
            .buffer
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let entry = guard.pending.entry(worker.to_owned()).or_default();
        entry.do_requests = entry.do_requests.saturating_add(1);
        entry.do_duration_gb_s += duration.as_secs_f64() * DO_MEMORY_GB;
    }

    pub fn record_do_alarm(&self, worker: &str, duration: Duration) {
        let mut guard = self
            .buffer
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let entry = guard.pending.entry(worker.to_owned()).or_default();
        entry.do_alarms = entry.do_alarms.saturating_add(1);
        entry.do_requests = entry.do_requests.saturating_add(1);
        entry.do_duration_gb_s += duration.as_secs_f64() * DO_MEMORY_GB;
    }

    pub fn record_kv(&self, worker: &str, reads: u64, writes: u64, deletes: u64, lists: u64) {
        let mut guard = self
            .buffer
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let entry = guard.pending.entry(worker.to_owned()).or_default();
        entry.kv_reads = entry.kv_reads.saturating_add(reads);
        entry.kv_writes = entry.kv_writes.saturating_add(writes);
        entry.kv_deletes = entry.kv_deletes.saturating_add(deletes);
        entry.kv_lists = entry.kv_lists.saturating_add(lists);
    }

    pub fn record_queues_ops(&self, worker: &str, ops: u64) {
        let mut guard = self
            .buffer
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let entry = guard.pending.entry(worker.to_owned()).or_default();
        entry.queues_ops = entry.queues_ops.saturating_add(ops);
    }

    pub fn flush(&self) -> Result<(), PlatformError> {
        let drained = {
            let mut guard = self
                .buffer
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if guard.pending.is_empty() {
                return Ok(());
            }
            std::mem::take(&mut guard.pending)
        };
        let _lock = self
            .db_lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut conn = open_db(&self.db_path)?;
        let tx = conn.transaction().map_err(|_| db_err())?;
        let now_ms = open_compute_core::wall_time_ms();
        for (worker, u) in drained {
            tx.execute(
                "INSERT INTO meter_usage (
                    worker_name, workers_requests, workers_static_requests,
                    workers_wall_ms, workers_est_cpu_ms, d1_rows_read, d1_rows_written,
                    r2_class_a_ops, r2_class_b_ops, r2_free_ops,
                    do_requests, do_alarms, do_duration_gb_s,
                    kv_reads, kv_writes, kv_deletes, kv_lists, queues_ops, updated_at_ms
                 ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19)
                 ON CONFLICT(worker_name) DO UPDATE SET
                    workers_requests = workers_requests + excluded.workers_requests,
                    workers_static_requests = workers_static_requests + excluded.workers_static_requests,
                    workers_wall_ms = workers_wall_ms + excluded.workers_wall_ms,
                    workers_est_cpu_ms = workers_est_cpu_ms + excluded.workers_est_cpu_ms,
                    d1_rows_read = d1_rows_read + excluded.d1_rows_read,
                    d1_rows_written = d1_rows_written + excluded.d1_rows_written,
                    r2_class_a_ops = r2_class_a_ops + excluded.r2_class_a_ops,
                    r2_class_b_ops = r2_class_b_ops + excluded.r2_class_b_ops,
                    r2_free_ops = r2_free_ops + excluded.r2_free_ops,
                    do_requests = do_requests + excluded.do_requests,
                    do_alarms = do_alarms + excluded.do_alarms,
                    do_duration_gb_s = do_duration_gb_s + excluded.do_duration_gb_s,
                    kv_reads = kv_reads + excluded.kv_reads,
                    kv_writes = kv_writes + excluded.kv_writes,
                    kv_deletes = kv_deletes + excluded.kv_deletes,
                    kv_lists = kv_lists + excluded.kv_lists,
                    queues_ops = queues_ops + excluded.queues_ops,
                    updated_at_ms = excluded.updated_at_ms",
                params![
                    worker,
                    to_i64(u.workers_requests),
                    to_i64(u.workers_static_requests),
                    u.workers_wall_ms,
                    u.workers_est_cpu_ms,
                    to_i64(u.d1_rows_read),
                    to_i64(u.d1_rows_written),
                    to_i64(u.r2_class_a_ops),
                    to_i64(u.r2_class_b_ops),
                    to_i64(u.r2_free_ops),
                    to_i64(u.do_requests),
                    to_i64(u.do_alarms),
                    u.do_duration_gb_s,
                    to_i64(u.kv_reads),
                    to_i64(u.kv_writes),
                    to_i64(u.kv_deletes),
                    to_i64(u.kv_lists),
                    to_i64(u.queues_ops),
                    now_ms,
                ],
            )
            .map_err(|_| db_err())?;
        }
        tx.commit().map_err(|_| db_err())
    }

    pub fn snapshot(&self, storage: Option<&PlatformStorage>) -> Result<MeterReport, PlatformError> {
        self.flush()?;
        let _lock = self
            .db_lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let conn = open_db(&self.db_path)?;
        let captured_at_ms = open_compute_core::wall_time_ms();
        let started_at_ms = read_started_at_ms(&conn).unwrap_or(captured_at_ms);
        let elapsed_seconds = ((captured_at_ms - started_at_ms).max(1_000) as f64) / 1000.0;
        let rows = read_usage_rows(&conn)?;
        let storage_usage = measure_storage(&self.data_root, storage);
        let mut totals_usage = WorkerUsage::default();
        let mut workers = Vec::with_capacity(rows.len());
        for (worker, usage) in rows {
            totals_usage.add_assign(&usage);
            let cost = evaluate_costs(&usage, None, elapsed_seconds, true);
            workers.push(WorkerMeterEntry {
                worker,
                usage,
                cost,
            });
        }
        let totals_cost = evaluate_costs(&totals_usage, Some(storage_usage), elapsed_seconds, true);
        Ok(MeterReport {
            schema_version: 1,
            started_at_ms,
            captured_at_ms,
            elapsed_seconds,
            cpu_ms_mode: "estimated_wall_minus_binding_io".to_owned(),
            d1_rows_read_mode: "max_output_or_fullscan_step".to_owned(),
            storage: storage_usage,
            workers,
            totals: WorkerMeterEntry {
                worker: "__total__".to_owned(),
                usage: totals_usage,
                cost: totals_cost,
            },
        })
    }

    pub fn empty(&self, worker: Option<&str>) -> Result<EmptyMeterResult, PlatformError> {
        {
            let mut guard = self
                .buffer
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            match worker {
                Some(name) => {
                    guard.pending.remove(name);
                }
                None => {
                    guard.pending.clear();
                    guard.request_io_ms.clear();
                }
            }
        }
        let _lock = self
            .db_lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let conn = open_db(&self.db_path)?;
        let now_ms = open_compute_core::wall_time_ms();
        let cleared = match worker {
            Some(name) => conn
                .execute("DELETE FROM meter_usage WHERE worker_name = ?1", [name])
                .map_err(|_| db_err())?,
            None => {
                let count = conn
                    .execute("DELETE FROM meter_usage", [])
                    .map_err(|_| db_err())?;
                conn.execute(
                    "INSERT INTO meter_meta (key, value) VALUES ('started_at_ms', ?1)
                     ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                    [now_ms.to_string()],
                )
                .map_err(|_| db_err())?;
                count
            }
        };
        let started_at_ms = read_started_at_ms(&conn).unwrap_or(now_ms);
        let outcome = if cleared == 0 && worker.is_some() {
            "unchanged"
        } else {
            "emptied"
        };
        Ok(EmptyMeterResult {
            status: "ok".to_owned(),
            outcome: outcome.to_owned(),
            worker: worker.map(ToOwned::to_owned),
            cleared_workers: u64::try_from(cleared).unwrap_or(0),
            started_at_ms,
        })
    }
}

pub fn queue_message_ops(body_bytes: u64) -> u64 {
    body_bytes.saturating_add(100).div_ceil(64_000).max(1)
}

fn open_db(path: &Path) -> Result<Connection, PlatformError> {
    let conn = Connection::open(path).map_err(|_| db_err())?;
    conn.busy_timeout(Duration::from_secs(5))
        .map_err(|_| db_err())?;
    conn.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;")
        .map_err(|_| db_err())?;
    Ok(conn)
}

fn init_schema(conn: &Connection) -> Result<(), PlatformError> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS meter_meta (
           key TEXT PRIMARY KEY,
           value TEXT NOT NULL
         ) STRICT;
         CREATE TABLE IF NOT EXISTS meter_usage (
           worker_name TEXT PRIMARY KEY,
           workers_requests INTEGER NOT NULL DEFAULT 0,
           workers_static_requests INTEGER NOT NULL DEFAULT 0,
           workers_wall_ms REAL NOT NULL DEFAULT 0,
           workers_est_cpu_ms REAL NOT NULL DEFAULT 0,
           d1_rows_read INTEGER NOT NULL DEFAULT 0,
           d1_rows_written INTEGER NOT NULL DEFAULT 0,
           r2_class_a_ops INTEGER NOT NULL DEFAULT 0,
           r2_class_b_ops INTEGER NOT NULL DEFAULT 0,
           r2_free_ops INTEGER NOT NULL DEFAULT 0,
           do_requests INTEGER NOT NULL DEFAULT 0,
           do_alarms INTEGER NOT NULL DEFAULT 0,
           do_duration_gb_s REAL NOT NULL DEFAULT 0,
           kv_reads INTEGER NOT NULL DEFAULT 0,
           kv_writes INTEGER NOT NULL DEFAULT 0,
           kv_deletes INTEGER NOT NULL DEFAULT 0,
           kv_lists INTEGER NOT NULL DEFAULT 0,
           queues_ops INTEGER NOT NULL DEFAULT 0,
           updated_at_ms INTEGER NOT NULL DEFAULT 0
         ) STRICT;",
    )
    .map_err(|_| db_err())?;
    let now_ms = open_compute_core::wall_time_ms();
    conn.execute(
        "INSERT OR IGNORE INTO meter_meta (key, value) VALUES ('started_at_ms', ?1)",
        [now_ms.to_string()],
    )
    .map_err(|_| db_err())?;
    Ok(())
}

fn read_started_at_ms(conn: &Connection) -> Option<i64> {
    conn.query_row(
        "SELECT value FROM meter_meta WHERE key = 'started_at_ms'",
        [],
        |row| row.get::<_, String>(0),
    )
    .optional()
    .ok()
    .flatten()
    .and_then(|value| value.parse::<i64>().ok())
}

fn read_usage_rows(conn: &Connection) -> Result<Vec<(String, WorkerUsage)>, PlatformError> {
    let mut stmt = conn
        .prepare(
            "SELECT worker_name, workers_requests, workers_static_requests,
                    workers_wall_ms, workers_est_cpu_ms, d1_rows_read, d1_rows_written,
                    r2_class_a_ops, r2_class_b_ops, r2_free_ops,
                    do_requests, do_alarms, do_duration_gb_s,
                    kv_reads, kv_writes, kv_deletes, kv_lists, queues_ops
             FROM meter_usage ORDER BY worker_name",
        )
        .map_err(|_| db_err())?;
    let mapped = stmt
        .query_map([], |row| {
            let name: String = row.get(0)?;
            let usage = WorkerUsage {
                workers_requests: to_u64(row.get::<_, i64>(1)?),
                workers_static_requests: to_u64(row.get::<_, i64>(2)?),
                workers_wall_ms: row.get(3)?,
                workers_est_cpu_ms: row.get(4)?,
                d1_rows_read: to_u64(row.get::<_, i64>(5)?),
                d1_rows_written: to_u64(row.get::<_, i64>(6)?),
                r2_class_a_ops: to_u64(row.get::<_, i64>(7)?),
                r2_class_b_ops: to_u64(row.get::<_, i64>(8)?),
                r2_free_ops: to_u64(row.get::<_, i64>(9)?),
                do_requests: to_u64(row.get::<_, i64>(10)?),
                do_alarms: to_u64(row.get::<_, i64>(11)?),
                do_duration_gb_s: row.get(12)?,
                kv_reads: to_u64(row.get::<_, i64>(13)?),
                kv_writes: to_u64(row.get::<_, i64>(14)?),
                kv_deletes: to_u64(row.get::<_, i64>(15)?),
                kv_lists: to_u64(row.get::<_, i64>(16)?),
                queues_ops: to_u64(row.get::<_, i64>(17)?),
            };
            Ok((name, usage))
        })
        .map_err(|_| db_err())?;
    mapped
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| db_err())
}

fn measure_storage(data_root: &Path, storage: Option<&PlatformStorage>) -> StorageUsage {
    let r2_bytes = storage.map_or(0, |s| s.db().total_r2_object_bytes());
    StorageUsage {
        d1_bytes: directory_bytes(&data_root.join("d1")),
        r2_bytes,
        kv_bytes: directory_bytes(&data_root.join("kv")),
        do_bytes: directory_bytes(&data_root.join("do")),
    }
}

fn directory_bytes(path: &Path) -> u64 {
    let Ok(entries) = std::fs::read_dir(path) else {
        return 0;
    };
    let mut total = 0_u64;
    for entry in entries.flatten() {
        let Ok(meta) = entry.metadata() else {
            continue;
        };
        if meta.is_file() {
            total = total.saturating_add(meta.len());
        } else if meta.is_dir() {
            total = total.saturating_add(directory_bytes(&entry.path()));
        }
    }
    total
}

fn to_i64(value: u64) -> i64 {
    i64::try_from(value).unwrap_or(i64::MAX)
}

fn to_u64(value: i64) -> u64 {
    u64::try_from(value).unwrap_or(0)
}

fn db_err() -> PlatformError {
    PlatformError::new(ErrorCode::PlatformUnavailable, "cost metering database error")
}
