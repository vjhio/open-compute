use serde::{Deserialize, Serialize};

pub const PAID_BASE_MONTHLY_USD: f64 = 5.0;
const SECONDS_PER_DAY: f64 = 86_400.0;
const SECONDS_PER_MONTH: f64 = 30.0 * SECONDS_PER_DAY;
const BYTES_PER_GB: f64 = 1_000_000_000.0;

const FREE_WORKERS_REQ_DAY: f64 = 100_000.0;
const FREE_WORKERS_CPU_MS_PER_REQ: f64 = 10.0;
const FREE_D1_ROWS_READ_DAY: f64 = 5_000_000.0;
const FREE_D1_ROWS_WRITTEN_DAY: f64 = 100_000.0;
const FREE_D1_STORAGE_GB: f64 = 5.0;
const FREE_R2_CLASS_A_MONTH: f64 = 1_000_000.0;
const FREE_R2_CLASS_B_MONTH: f64 = 10_000_000.0;
const FREE_R2_STORAGE_GB: f64 = 10.0;
const FREE_DO_REQ_DAY: f64 = 100_000.0;
const FREE_DO_GB_S_DAY: f64 = 13_000.0;
const FREE_DO_STORAGE_GB: f64 = 5.0;
const FREE_KV_READS_DAY: f64 = 100_000.0;
const FREE_KV_WRITES_DAY: f64 = 1_000.0;
const FREE_KV_DELETES_DAY: f64 = 1_000.0;
const FREE_KV_LISTS_DAY: f64 = 1_000.0;
const FREE_KV_STORAGE_GB: f64 = 1.0;
const FREE_QUEUES_OPS_DAY: f64 = 10_000.0;

const PAID_WORKERS_REQ_INC: f64 = 10_000_000.0;
const PAID_WORKERS_REQ_PER_M: f64 = 0.30;
const PAID_WORKERS_CPU_MS_INC: f64 = 30_000_000.0;
const PAID_WORKERS_CPU_MS_PER_M: f64 = 0.02;
const PAID_D1_READS_INC: f64 = 25_000_000_000.0;
const PAID_D1_READS_PER_M: f64 = 0.001;
const PAID_D1_WRITES_INC: f64 = 50_000_000.0;
const PAID_D1_WRITES_PER_M: f64 = 1.00;
const PAID_D1_STORAGE_INC_GB: f64 = 5.0;
const PAID_D1_STORAGE_PER_GB: f64 = 0.75;
const PAID_R2_CLASS_A_INC: f64 = 1_000_000.0;
const PAID_R2_CLASS_A_PER_M: f64 = 4.50;
const PAID_R2_CLASS_B_INC: f64 = 10_000_000.0;
const PAID_R2_CLASS_B_PER_M: f64 = 0.36;
const PAID_R2_STORAGE_INC_GB: f64 = 10.0;
const PAID_R2_STORAGE_PER_GB: f64 = 0.015;
const PAID_DO_REQ_INC: f64 = 1_000_000.0;
const PAID_DO_REQ_PER_M: f64 = 0.15;
const PAID_DO_GB_S_INC: f64 = 400_000.0;
const PAID_DO_GB_S_PER_M: f64 = 12.50;
const PAID_DO_STORAGE_INC_GB: f64 = 5.0;
const PAID_DO_STORAGE_PER_GB: f64 = 0.20;
const PAID_KV_READS_INC: f64 = 10_000_000.0;
const PAID_KV_READS_PER_M: f64 = 0.50;
const PAID_KV_WRITES_INC: f64 = 1_000_000.0;
const PAID_KV_WRITES_PER_M: f64 = 5.00;
const PAID_KV_DELETES_INC: f64 = 1_000_000.0;
const PAID_KV_DELETES_PER_M: f64 = 5.00;
const PAID_KV_LISTS_INC: f64 = 1_000_000.0;
const PAID_KV_LISTS_PER_M: f64 = 5.00;
const PAID_KV_STORAGE_INC_GB: f64 = 1.0;
const PAID_KV_STORAGE_PER_GB: f64 = 0.50;
const PAID_QUEUES_OPS_INC: f64 = 1_000_000.0;
const PAID_QUEUES_OPS_PER_M: f64 = 0.40;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct WorkerUsage {
    pub workers_requests: u64,
    pub workers_static_requests: u64,
    pub workers_wall_ms: f64,
    pub workers_est_cpu_ms: f64,
    pub d1_rows_read: u64,
    pub d1_rows_written: u64,
    pub r2_class_a_ops: u64,
    pub r2_class_b_ops: u64,
    pub r2_free_ops: u64,
    pub do_requests: u64,
    pub do_alarms: u64,
    pub do_duration_gb_s: f64,
    pub kv_reads: u64,
    pub kv_writes: u64,
    pub kv_deletes: u64,
    pub kv_lists: u64,
    pub queues_ops: u64,
}

impl WorkerUsage {
    pub fn add_assign(&mut self, other: &Self) {
        self.workers_requests = self.workers_requests.saturating_add(other.workers_requests);
        self.workers_static_requests = self
            .workers_static_requests
            .saturating_add(other.workers_static_requests);
        self.workers_wall_ms += other.workers_wall_ms;
        self.workers_est_cpu_ms += other.workers_est_cpu_ms;
        self.d1_rows_read = self.d1_rows_read.saturating_add(other.d1_rows_read);
        self.d1_rows_written = self.d1_rows_written.saturating_add(other.d1_rows_written);
        self.r2_class_a_ops = self.r2_class_a_ops.saturating_add(other.r2_class_a_ops);
        self.r2_class_b_ops = self.r2_class_b_ops.saturating_add(other.r2_class_b_ops);
        self.r2_free_ops = self.r2_free_ops.saturating_add(other.r2_free_ops);
        self.do_requests = self.do_requests.saturating_add(other.do_requests);
        self.do_alarms = self.do_alarms.saturating_add(other.do_alarms);
        self.do_duration_gb_s += other.do_duration_gb_s;
        self.kv_reads = self.kv_reads.saturating_add(other.kv_reads);
        self.kv_writes = self.kv_writes.saturating_add(other.kv_writes);
        self.kv_deletes = self.kv_deletes.saturating_add(other.kv_deletes);
        self.kv_lists = self.kv_lists.saturating_add(other.kv_lists);
        self.queues_ops = self.queues_ops.saturating_add(other.queues_ops);
    }
}

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
pub struct StorageUsage {
    pub d1_bytes: u64,
    pub r2_bytes: u64,
    pub kv_bytes: u64,
    pub do_bytes: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct MetricLine {
    pub metric: String,
    pub observed: f64,
    pub unit: String,
    pub free_limit: f64,
    pub free_period: String,
    pub free_pct: f64,
    pub paid_overage_usd: f64,
    pub paid_projected_monthly_overage_usd: f64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CostSummary {
    pub free_peak_pct: f64,
    pub free_exceeded: bool,
    pub top_driver: String,
    pub paid_observed_overage_usd: f64,
    pub paid_projected_monthly_usd: f64,
    pub breakdown: Vec<MetricLine>,
}

pub fn evaluate_costs(
    usage: &WorkerUsage,
    storage: Option<StorageUsage>,
    elapsed_seconds: f64,
    include_base_plan: bool,
) -> CostSummary {
    let month_scale = SECONDS_PER_MONTH / elapsed_seconds.max(1.0);
    let mut lines = Vec::with_capacity(18);

    push_metric(
        &mut lines,
        "workers_requests",
        usage.workers_requests as f64,
        "req",
        FREE_WORKERS_REQ_DAY,
        "day",
        PAID_WORKERS_REQ_INC,
        PAID_WORKERS_REQ_PER_M,
        month_scale,
    );
    let avg_cpu_ms = if usage.workers_requests > 0 {
        usage.workers_est_cpu_ms / usage.workers_requests as f64
    } else {
        0.0
    };
    lines.push(MetricLine {
        metric: "workers_est_cpu_ms".to_owned(),
        observed: round2(usage.workers_est_cpu_ms),
        unit: "ms".to_owned(),
        free_limit: FREE_WORKERS_CPU_MS_PER_REQ,
        free_period: "per_req".to_owned(),
        free_pct: round2((avg_cpu_ms / FREE_WORKERS_CPU_MS_PER_REQ) * 100.0),
        paid_overage_usd: round4(overage_per_million(
            usage.workers_est_cpu_ms,
            PAID_WORKERS_CPU_MS_INC,
            PAID_WORKERS_CPU_MS_PER_M,
        )),
        paid_projected_monthly_overage_usd: round4(overage_per_million(
            usage.workers_est_cpu_ms * month_scale,
            PAID_WORKERS_CPU_MS_INC,
            PAID_WORKERS_CPU_MS_PER_M,
        )),
    });
    push_metric(
        &mut lines,
        "d1_rows_read",
        usage.d1_rows_read as f64,
        "rows",
        FREE_D1_ROWS_READ_DAY,
        "day",
        PAID_D1_READS_INC,
        PAID_D1_READS_PER_M,
        month_scale,
    );
    push_metric(
        &mut lines,
        "d1_rows_written",
        usage.d1_rows_written as f64,
        "rows",
        FREE_D1_ROWS_WRITTEN_DAY,
        "day",
        PAID_D1_WRITES_INC,
        PAID_D1_WRITES_PER_M,
        month_scale,
    );
    push_metric(
        &mut lines,
        "r2_class_a_ops",
        usage.r2_class_a_ops as f64,
        "ops",
        FREE_R2_CLASS_A_MONTH,
        "month",
        PAID_R2_CLASS_A_INC,
        PAID_R2_CLASS_A_PER_M,
        month_scale,
    );
    push_metric(
        &mut lines,
        "r2_class_b_ops",
        usage.r2_class_b_ops as f64,
        "ops",
        FREE_R2_CLASS_B_MONTH,
        "month",
        PAID_R2_CLASS_B_INC,
        PAID_R2_CLASS_B_PER_M,
        month_scale,
    );
    push_metric(
        &mut lines,
        "do_requests",
        usage.do_requests as f64,
        "req",
        FREE_DO_REQ_DAY,
        "day",
        PAID_DO_REQ_INC,
        PAID_DO_REQ_PER_M,
        month_scale,
    );
    push_metric(
        &mut lines,
        "do_duration_gb_s",
        usage.do_duration_gb_s,
        "GB-s",
        FREE_DO_GB_S_DAY,
        "day",
        PAID_DO_GB_S_INC,
        PAID_DO_GB_S_PER_M,
        month_scale,
    );
    push_metric(
        &mut lines,
        "kv_reads",
        usage.kv_reads as f64,
        "ops",
        FREE_KV_READS_DAY,
        "day",
        PAID_KV_READS_INC,
        PAID_KV_READS_PER_M,
        month_scale,
    );
    push_metric(
        &mut lines,
        "kv_writes",
        usage.kv_writes as f64,
        "ops",
        FREE_KV_WRITES_DAY,
        "day",
        PAID_KV_WRITES_INC,
        PAID_KV_WRITES_PER_M,
        month_scale,
    );
    push_metric(
        &mut lines,
        "kv_deletes",
        usage.kv_deletes as f64,
        "ops",
        FREE_KV_DELETES_DAY,
        "day",
        PAID_KV_DELETES_INC,
        PAID_KV_DELETES_PER_M,
        month_scale,
    );
    push_metric(
        &mut lines,
        "kv_lists",
        usage.kv_lists as f64,
        "ops",
        FREE_KV_LISTS_DAY,
        "day",
        PAID_KV_LISTS_INC,
        PAID_KV_LISTS_PER_M,
        month_scale,
    );
    push_metric(
        &mut lines,
        "queues_ops",
        usage.queues_ops as f64,
        "ops",
        FREE_QUEUES_OPS_DAY,
        "day",
        PAID_QUEUES_OPS_INC,
        PAID_QUEUES_OPS_PER_M,
        month_scale,
    );
    if let Some(storage) = storage {
        push_storage_metric(
            &mut lines,
            "d1_storage_gb",
            storage.d1_bytes,
            FREE_D1_STORAGE_GB,
            PAID_D1_STORAGE_INC_GB,
            PAID_D1_STORAGE_PER_GB,
        );
        push_storage_metric(
            &mut lines,
            "r2_storage_gb",
            storage.r2_bytes,
            FREE_R2_STORAGE_GB,
            PAID_R2_STORAGE_INC_GB,
            PAID_R2_STORAGE_PER_GB,
        );
        push_storage_metric(
            &mut lines,
            "do_storage_gb",
            storage.do_bytes,
            FREE_DO_STORAGE_GB,
            PAID_DO_STORAGE_INC_GB,
            PAID_DO_STORAGE_PER_GB,
        );
        push_storage_metric(
            &mut lines,
            "kv_storage_gb",
            storage.kv_bytes,
            FREE_KV_STORAGE_GB,
            PAID_KV_STORAGE_INC_GB,
            PAID_KV_STORAGE_PER_GB,
        );
    }

    let mut free_peak_pct = 0.0_f64;
    let mut top_driver = "none".to_owned();
    let mut paid_observed_overage = 0.0_f64;
    let mut paid_projected_overage = 0.0_f64;
    for line in &lines {
        if line.free_pct > free_peak_pct {
            free_peak_pct = line.free_pct;
            top_driver = line.metric.clone();
        }
        paid_observed_overage += line.paid_overage_usd;
        paid_projected_overage += line.paid_projected_monthly_overage_usd;
    }
    let base = if include_base_plan {
        PAID_BASE_MONTHLY_USD
    } else {
        0.0
    };
    CostSummary {
        free_peak_pct: round2(free_peak_pct),
        free_exceeded: free_peak_pct >= 100.0,
        top_driver,
        paid_observed_overage_usd: round4(paid_observed_overage),
        paid_projected_monthly_usd: round2(base + paid_projected_overage),
        breakdown: lines,
    }
}

fn push_metric(
    out: &mut Vec<MetricLine>,
    metric: &str,
    observed: f64,
    unit: &str,
    free_limit: f64,
    free_period: &str,
    paid_included: f64,
    paid_per_million: f64,
    month_scale: f64,
) {
    let free_pct = if free_limit > 0.0 {
        (observed / free_limit) * 100.0
    } else {
        0.0
    };
    out.push(MetricLine {
        metric: metric.to_owned(),
        observed: round2(observed),
        unit: unit.to_owned(),
        free_limit,
        free_period: free_period.to_owned(),
        free_pct: round2(free_pct),
        paid_overage_usd: round4(overage_per_million(
            observed,
            paid_included,
            paid_per_million,
        )),
        paid_projected_monthly_overage_usd: round4(overage_per_million(
            observed * month_scale,
            paid_included,
            paid_per_million,
        )),
    });
}

fn push_storage_metric(
    out: &mut Vec<MetricLine>,
    metric: &str,
    bytes: u64,
    free_gb: f64,
    paid_included_gb: f64,
    paid_per_gb: f64,
) {
    let gb = bytes as f64 / BYTES_PER_GB;
    let overage = (gb - paid_included_gb).max(0.0) * paid_per_gb;
    out.push(MetricLine {
        metric: metric.to_owned(),
        observed: round4(gb),
        unit: "GB".to_owned(),
        free_limit: free_gb,
        free_period: "total".to_owned(),
        free_pct: round2((gb / free_gb) * 100.0),
        paid_overage_usd: round4(overage),
        paid_projected_monthly_overage_usd: round4(overage),
    });
}

fn overage_per_million(amount: f64, included: f64, rate_per_million: f64) -> f64 {
    ((amount - included).max(0.0) / 1_000_000.0) * rate_per_million
}

fn round2(value: f64) -> f64 {
    (value * 100.0).round() / 100.0
}

fn round4(value: f64) -> f64 {
    (value * 10_000.0).round() / 10_000.0
}
