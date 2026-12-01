use crate::auth::resolve_admin_auth;
use crate::cli::{MetersCommand, OperatorDeps};
use crate::config_load::load_platform_config_from;
use crate::cost_meter::{CostMeter, EmptyMeterResult, MeterReport, WorkerMeterEntry};
use crate::instance_control::{probe_status, runtime_dir_for};
use crate::instance_ops::resolve_online_instance;
use crate::instance_registry::ServiceScope;
use crate::target_registry::read_target_token;
use open_compute_core::{InstanceSelector, PlatformError, SecretString, TargetName};
use serde_json::{Map, Value, json};
use std::io::{IsTerminal, Write};
use std::net::{IpAddr, SocketAddr};
use std::path::Path;
use std::process::ExitCode;

const VALID_LIST_FIELDS: &[&str] = &[
    "worker",
    "free_peak_pct",
    "paid_mo_usd",
    "top_driver",
    "requests",
    "static_requests",
    "wall_ms",
    "est_cpu_ms",
    "d1_reads",
    "d1_writes",
    "r2_class_a",
    "r2_class_b",
    "do_requests",
    "do_alarms",
    "do_gb_s",
    "kv_reads",
    "kv_writes",
    "kv_deletes",
    "kv_lists",
    "queues_ops",
    "free_exceeded",
    "paid_observed_overage_usd",
];

const DEFAULT_LIST_FIELDS: &[&str] = &["worker", "free_peak_pct", "paid_mo_usd", "top_driver"];

enum MeterEndpoint {
    Http { base_url: String, token: SecretString },
    Offline { data_root: std::path::PathBuf },
}

pub(super) async fn run_meters(
    command: &MetersCommand,
    config: Option<&Path>,
    instance: Option<&InstanceSelector>,
    scope: ServiceScope,
    startup_cwd: &Path,
    deps: &OperatorDeps,
    stdout: &mut impl Write,
    stderr: &mut impl Write,
) -> Result<ExitCode, PlatformError> {
    let json_mode = match command {
        MetersCommand::List { json, .. }
        | MetersCommand::Get { json, .. } => json.is_some(),
        MetersCommand::Empty { json, .. } => *json,
    };
    let result = run_meters_inner(
        command,
        config,
        instance,
        scope,
        startup_cwd,
        deps,
        stdout,
        stderr,
    )
    .await;
    match result {
        Ok(code) => Ok(code),
        Err(err) => {
            emit_meter_error(&err, json_mode, stderr);
            Ok(ExitCode::from(err.exit_code))
        }
    }
}

struct MeterCliError {
    exit_code: u8,
    reason: &'static str,
    message: String,
    closest: Option<String>,
}

impl MeterCliError {
    fn usage(reason: &'static str, message: impl Into<String>, closest: Option<String>) -> Self {
        Self {
            exit_code: 2,
            reason,
            message: message.into(),
            closest,
        }
    }

    fn operational(reason: &'static str, message: impl Into<String>) -> Self {
        Self {
            exit_code: 1,
            reason,
            message: message.into(),
            closest: None,
        }
    }
}

fn emit_meter_error(err: &MeterCliError, json_mode: bool, stderr: &mut impl Write) {
    if json_mode {
        let mut payload = json!({
            "status": "error",
            "reason": err.reason,
            "message": err.message,
            "retryable": false
        });
        if let Some(closest) = &err.closest
            && let Some(obj) = payload.as_object_mut()
        {
            obj.insert("data".to_owned(), json!({ "closest": closest }));
        }
        let _ = writeln!(stderr, "{payload}");
    } else if let Some(closest) = &err.closest {
        let _ = writeln!(stderr, "{} | closest: {closest}", err.message);
    } else {
        let _ = writeln!(stderr, "{}", err.message);
    }
}

async fn run_meters_inner(
    command: &MetersCommand,
    config: Option<&Path>,
    instance: Option<&InstanceSelector>,
    scope: ServiceScope,
    startup_cwd: &Path,
    deps: &OperatorDeps,
    stdout: &mut impl Write,
    stderr: &mut impl Write,
) -> Result<ExitCode, MeterCliError> {
    match command {
        MetersCommand::List {
            target,
            limit,
            fields,
            json,
            quiet,
        } => {
            let selected = resolve_fields(fields.as_deref(), json.as_deref())?;
            if json.is_none() && selected.len() > 6 {
                return Err(MeterCliError::usage(
                    "too_many_fields",
                    "table output supports at most 6 columns; use --json for wider projections",
                    None,
                ));
            }
            let endpoint = resolve_endpoint(
                target.as_ref(),
                config,
                instance,
                scope,
                startup_cwd,
                deps,
            )?;
            let report = fetch_report(&endpoint).await?;
            render_list(&report, *limit, &selected, json.is_some(), *quiet, stdout, stderr)
        }
        MetersCommand::Get {
            worker,
            target,
            all,
            fields,
            json,
            quiet,
        } => {
            let endpoint = resolve_endpoint(
                target.as_ref(),
                config,
                instance,
                scope,
                startup_cwd,
                deps,
            )?;
            let report = fetch_report(&endpoint).await?;
            let entry = find_worker(&report, worker)?;
            render_get(
                &report,
                entry,
                *all,
                fields.as_deref(),
                json.as_deref(),
                json.is_some(),
                *quiet,
                stdout,
                stderr,
            )
        }
        MetersCommand::Empty {
            worker,
            target,
            yes,
            dry_run,
            json,
            quiet,
        } => {
            if !*dry_run && !*yes {
                return Err(MeterCliError::usage(
                    "confirmation_required",
                    "meters empty clears stored usage counters; pass --yes to confirm or --dry-run to preview",
                    Some("--yes".to_owned()),
                ));
            }
            let endpoint = resolve_endpoint(
                target.as_ref(),
                config,
                instance,
                scope,
                startup_cwd,
                deps,
            )?;
            if *dry_run {
                let report = fetch_report(&endpoint).await?;
                let matched = match worker {
                    Some(name) => report
                        .workers
                        .iter()
                        .filter(|entry| entry.worker == *name)
                        .count() as u64,
                    None => report.workers.len() as u64,
                };
                let preview = EmptyMeterResult {
                    status: "ok".to_owned(),
                    outcome: "planned".to_owned(),
                    worker: worker.clone(),
                    cleared_workers: matched,
                    started_at_ms: report.started_at_ms,
                };
                return render_empty(&preview, *json, *quiet, stdout, stderr);
            }
            let emptied = post_empty(&endpoint, worker.as_deref()).await?;
            render_empty(&emptied, *json, *quiet, stdout, stderr)
        }
    }
}

fn resolve_endpoint(
    target: Option<&TargetName>,
    config: Option<&Path>,
    instance: Option<&InstanceSelector>,
    scope: ServiceScope,
    startup_cwd: &Path,
    deps: &OperatorDeps,
) -> Result<MeterEndpoint, MeterCliError> {
    if let Some(name) = target {
        let record = deps
            .targets
            .get(name)
            .map_err(|err| MeterCliError::operational("target_not_found", err.message()))?;
        let token = read_target_token(&record.token_file)
            .map_err(|err| MeterCliError::operational("token_unavailable", err.message()))?;
        let base_url = record
            .api_base_url
            .to_string()
            .trim_end_matches("/client/v4")
            .trim_end_matches('/')
            .to_owned();
        return Ok(MeterEndpoint::Http { base_url, token });
    }
    if let Ok(record) = resolve_online_instance(config, instance, startup_cwd, &deps.registry, scope, None)
        && let Ok(id) = record.instance_id()
        && let Ok(runtime) = runtime_dir_for(record.service_scope, &id, None)
        && let Ok(Some(descriptor)) = probe_status(&runtime)
        && let Ok(server) = deps.registry.server_config(record.service_scope)
        && let Ok(token) = resolve_admin_auth(&server.admin_auth)
    {
        let listener = if server.admin_bind.is_some() {
            descriptor.admin_listener.as_deref()
        } else {
            descriptor.public_listener.as_deref()
        };
        if let Some(raw) = listener
            && let Ok(addr) = raw.parse::<SocketAddr>()
        {
            let loopback = match addr.ip() {
                IpAddr::V4(ip) if ip.is_unspecified() => SocketAddr::from(([127, 0, 0, 1], addr.port())),
                IpAddr::V6(ip) if ip.is_unspecified() => {
                    SocketAddr::from(([0, 0, 0, 0, 0, 0, 0, 1], addr.port()))
                }
                _ => addr,
            };
            return Ok(MeterEndpoint::Http {
                base_url: format!("http://{loopback}"),
                token,
            });
        }
    }
    if let Some(cfg) = config {
        let loaded = load_platform_config_from(cfg, startup_cwd)
            .map_err(|err| MeterCliError::operational("config_invalid", err.message()))?;
        return Ok(MeterEndpoint::Offline {
            data_root: loaded.config.data.path,
        });
    }
    Err(MeterCliError::operational(
        "instance_unavailable",
        "no running local instance found; start ocd, pass --config <compute.toml>, or pass --target <name>",
    ))
}

async fn fetch_report(endpoint: &MeterEndpoint) -> Result<MeterReport, MeterCliError> {
    match endpoint {
        MeterEndpoint::Http { base_url, token } => {
            let client = reqwest::Client::builder()
                .timeout(std::time::Duration::from_secs(10))
                .build()
                .map_err(|_| MeterCliError::operational("http_error", "failed to initialize HTTP client"))?;
            let url = format!("{base_url}/operator/v1/meters");
            let resp = client
                .get(&url)
                .bearer_auth(token.expose())
                .send()
                .await
                .map_err(|_| MeterCliError::operational("connection_failed", format!("failed to reach {url}")))?;
            if !resp.status().is_success() {
                return Err(MeterCliError::operational(
                    "http_status",
                    format!("meter endpoint returned HTTP {}", resp.status().as_u16()),
                ));
            }
            let bytes = resp
                .bytes()
                .await
                .map_err(|_| MeterCliError::operational("invalid_response", "failed to read meter response"))?;
            serde_json::from_slice::<MeterReport>(&bytes)
                .map_err(|_| MeterCliError::operational("invalid_response", "invalid meter JSON payload"))
        }
        MeterEndpoint::Offline { data_root } => {
            let root = data_root.clone();
            tokio::task::spawn_blocking(move || {
                let meter = CostMeter::open(&root)?;
                meter.snapshot(None)
            })
            .await
            .map_err(|_| MeterCliError::operational("io_error", "meter task failed"))?
            .map_err(|err| MeterCliError::operational("storage_error", err.message()))
        }
    }
}

async fn post_empty(
    endpoint: &MeterEndpoint,
    worker: Option<&str>,
) -> Result<EmptyMeterResult, MeterCliError> {
    match endpoint {
        MeterEndpoint::Http { base_url, token } => {
            let client = reqwest::Client::builder()
                .timeout(std::time::Duration::from_secs(10))
                .build()
                .map_err(|_| MeterCliError::operational("http_error", "failed to initialize HTTP client"))?;
            let url = format!("{base_url}/operator/v1/meters/empty");
            let payload = match worker {
                Some(name) => json!({ "worker": name }),
                None => json!({}),
            };
            let body = serde_json::to_vec(&payload)
                .map_err(|_| MeterCliError::operational("encode_error", "failed to serialize request"))?;
            let resp = client
                .post(&url)
                .bearer_auth(token.expose())
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .body(body)
                .send()
                .await
                .map_err(|_| MeterCliError::operational("connection_failed", format!("failed to reach {url}")))?;
            if !resp.status().is_success() {
                return Err(MeterCliError::operational(
                    "http_status",
                    format!("meter empty endpoint returned HTTP {}", resp.status().as_u16()),
                ));
            }
            let bytes = resp
                .bytes()
                .await
                .map_err(|_| MeterCliError::operational("invalid_response", "failed to read meter empty response"))?;
            serde_json::from_slice::<EmptyMeterResult>(&bytes)
                .map_err(|_| MeterCliError::operational("invalid_response", "invalid meter empty JSON payload"))
        }
        MeterEndpoint::Offline { data_root } => {
            let root = data_root.clone();
            let target = worker.map(ToOwned::to_owned);
            tokio::task::spawn_blocking(move || {
                let meter = CostMeter::open(&root)?;
                meter.empty(target.as_deref())
            })
            .await
            .map_err(|_| MeterCliError::operational("io_error", "meter empty task failed"))?
            .map_err(|err| MeterCliError::operational("storage_error", err.message()))
        }
    }
}

fn resolve_fields(
    fields_flag: Option<&str>,
    json_flag: Option<&str>,
) -> Result<Vec<String>, MeterCliError> {
    let raw = match (fields_flag, json_flag) {
        (Some(f), _) if !f.is_empty() => f,
        (_, Some(j)) if !j.is_empty() => j,
        _ => return Ok(DEFAULT_LIST_FIELDS.iter().map(|s| (*s).to_owned()).collect()),
    };
    let mut out = Vec::new();
    for item in raw.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        if !VALID_LIST_FIELDS.contains(&item) {
            return Err(MeterCliError::usage(
                "unknown_field",
                format!("unknown field {item}"),
                closest_match(item, VALID_LIST_FIELDS),
            ));
        }
        if !out.iter().any(|existing| existing == item) {
            out.push(item.to_owned());
        }
    }
    if out.is_empty() {
        return Ok(DEFAULT_LIST_FIELDS.iter().map(|s| (*s).to_owned()).collect());
    }
    Ok(out)
}

fn find_worker<'a>(
    report: &'a MeterReport,
    name: &str,
) -> Result<&'a WorkerMeterEntry, MeterCliError> {
    if name == "__total__" || name == "total" {
        return Ok(&report.totals);
    }
    if let Some(entry) = report.workers.iter().find(|entry| entry.worker == name) {
        return Ok(entry);
    }
    let names: Vec<&str> = report.workers.iter().map(|w| w.worker.as_str()).collect();
    Err(MeterCliError::operational(
        "worker_not_found",
        match closest_match(name, &names) {
            Some(closest) => format!("worker {name} has no metered usage | closest: {closest}"),
            None => format!("worker {name} has no metered usage"),
        },
    ))
}

fn render_list(
    report: &MeterReport,
    limit: usize,
    fields: &[String],
    json_mode: bool,
    quiet: bool,
    stdout: &mut impl Write,
    stderr: &mut impl Write,
) -> Result<ExitCode, MeterCliError> {
    let total = report.workers.len();
    let shown: Vec<&WorkerMeterEntry> = report.workers.iter().take(limit).collect();
    if json_mode {
        let workers: Vec<Value> = shown
            .iter()
            .map(|entry| project_worker_json(entry, fields))
            .collect();
        let envelope = json!({
            "schema_version": report.schema_version,
            "elapsed_seconds": report.elapsed_seconds,
            "cpu_ms_mode": report.cpu_ms_mode,
            "d1_rows_read_mode": report.d1_rows_read_mode,
            "storage": report.storage,
            "totals": project_worker_json(&report.totals, fields),
            "workers": workers,
        });
        writeln!(stdout, "{envelope}").map_err(write_err)?;
        return Ok(ExitCode::SUCCESS);
    }
    if total == 0 {
        writeln!(stdout, "0 of 0 | no metered workers yet").map_err(write_err)?;
        return Ok(ExitCode::SUCCESS);
    }
    let mut rows: Vec<Vec<String>> = Vec::with_capacity(shown.len() + 2);
    rows.push(fields.to_vec());
    for entry in &shown {
        rows.push(
            fields
                .iter()
                .map(|field| worker_field_text(entry, field))
                .collect(),
        );
    }
    rows.push(
        fields
            .iter()
            .map(|field| worker_field_text(&report.totals, field))
            .collect(),
    );
    write_table(&rows, std::io::stdout().is_terminal(), stdout)?;
    writeln!(
        stdout,
        "{} of {total} | --limit, --fields, --json",
        shown.len()
    )
    .map_err(write_err)?;
    if !quiet && let Some(first) = shown.first() {
        let _ = writeln!(stderr, "next: ocd meters get {}", first.worker);
    }
    Ok(ExitCode::SUCCESS)
}

fn render_get(
    report: &MeterReport,
    entry: &WorkerMeterEntry,
    show_all: bool,
    fields_flag: Option<&str>,
    json_flag: Option<&str>,
    json_mode: bool,
    quiet: bool,
    stdout: &mut impl Write,
    stderr: &mut impl Write,
) -> Result<ExitCode, MeterCliError> {
    if json_mode {
        let raw_fields = fields_flag.or(json_flag).unwrap_or("");
        let out = if raw_fields.is_empty() {
            json!({
                "worker": entry.worker,
                "elapsed_seconds": report.elapsed_seconds,
                "cpu_ms_mode": report.cpu_ms_mode,
                "d1_rows_read_mode": report.d1_rows_read_mode,
                "usage": entry.usage,
                "cost": entry.cost,
            })
        } else {
            let fields = resolve_fields(fields_flag, json_flag)?;
            project_worker_json(entry, &fields)
        };
        writeln!(stdout, "{out}").map_err(write_err)?;
        return Ok(ExitCode::SUCCESS);
    }
    let free_state = if entry.cost.free_exceeded {
        "exceeded"
    } else {
        "ok"
    };
    writeln!(stdout, "worker: {}", entry.worker).map_err(write_err)?;
    writeln!(stdout, "window_s: {:.1}", report.elapsed_seconds).map_err(write_err)?;
    writeln!(
        stdout,
        "free_plan: {free_state} (peak {:.2}%, driver: {})",
        entry.cost.free_peak_pct, entry.cost.top_driver
    )
    .map_err(write_err)?;
    writeln!(
        stdout,
        "paid_5_usd_plan: ${:.2}/mo projected (observed overage ${:.4})",
        entry.cost.paid_projected_monthly_usd, entry.cost.paid_observed_overage_usd
    )
    .map_err(write_err)?;
    writeln!(stdout, "cpu_ms_mode: {}", report.cpu_ms_mode).map_err(write_err)?;
    writeln!(stdout, "d1_rows_read_mode: {}", report.d1_rows_read_mode).map_err(write_err)?;
    writeln!(stdout).map_err(write_err)?;

    let mut rows = vec![vec![
        "metric".to_owned(),
        "observed".to_owned(),
        "free_pct".to_owned(),
        "paid_mo_overage".to_owned(),
    ]];
    let mut visible = 0_usize;
    for line in &entry.cost.breakdown {
        if !show_all && line.observed == 0.0 {
            continue;
        }
        visible += 1;
        rows.push(vec![
            line.metric.clone(),
            format!("{} {}", line.observed, line.unit),
            format!("{:.2}%/{}", line.free_pct, line.free_period),
            format!("${:.4}", line.paid_projected_monthly_overage_usd),
        ]);
    }
    if visible == 0 {
        writeln!(stdout, "0 of {} | --all", entry.cost.breakdown.len()).map_err(write_err)?;
    } else {
        write_table(&rows, std::io::stdout().is_terminal(), stdout)?;
        writeln!(
            stdout,
            "{visible} of {} | --all, --json",
            entry.cost.breakdown.len()
        )
        .map_err(write_err)?;
    }
    if !quiet {
        let _ = writeln!(stderr, "next: ocd meters empty {} --yes", entry.worker);
    }
    Ok(ExitCode::SUCCESS)
}

fn render_empty(
    result: &EmptyMeterResult,
    json_mode: bool,
    quiet: bool,
    stdout: &mut impl Write,
    stderr: &mut impl Write,
) -> Result<ExitCode, MeterCliError> {
    if json_mode {
        let line = serde_json::to_string(result)
            .map_err(|_| MeterCliError::operational("encode_error", "failed to serialize result"))?;
        writeln!(stdout, "{line}").map_err(write_err)?;
        return Ok(ExitCode::SUCCESS);
    }
    let scope = result.worker.as_deref().unwrap_or("all");
    writeln!(
        stdout,
        "{} meters for {scope} (cleared_workers: {})",
        result.outcome, result.cleared_workers
    )
    .map_err(write_err)?;
    if !quiet && result.outcome == "planned" {
        let _ = writeln!(stderr, "next: re-run with --yes to empty meters");
    }
    Ok(ExitCode::SUCCESS)
}

fn project_worker_json(entry: &WorkerMeterEntry, fields: &[String]) -> Value {
    let mut map = Map::new();
    for field in fields {
        map.insert(field.clone(), worker_field_json(entry, field));
    }
    Value::Object(map)
}

fn worker_field_json(entry: &WorkerMeterEntry, field: &str) -> Value {
    match field {
        "worker" => json!(entry.worker),
        "free_peak_pct" => json!(entry.cost.free_peak_pct),
        "free_exceeded" => json!(entry.cost.free_exceeded),
        "paid_mo_usd" => json!(entry.cost.paid_projected_monthly_usd),
        "paid_observed_overage_usd" => json!(entry.cost.paid_observed_overage_usd),
        "top_driver" => json!(entry.cost.top_driver),
        "requests" => json!(entry.usage.workers_requests),
        "static_requests" => json!(entry.usage.workers_static_requests),
        "wall_ms" => json!(entry.usage.workers_wall_ms),
        "est_cpu_ms" => json!(entry.usage.workers_est_cpu_ms),
        "d1_reads" => json!(entry.usage.d1_rows_read),
        "d1_writes" => json!(entry.usage.d1_rows_written),
        "r2_class_a" => json!(entry.usage.r2_class_a_ops),
        "r2_class_b" => json!(entry.usage.r2_class_b_ops),
        "do_requests" => json!(entry.usage.do_requests),
        "do_alarms" => json!(entry.usage.do_alarms),
        "do_gb_s" => json!(entry.usage.do_duration_gb_s),
        "kv_reads" => json!(entry.usage.kv_reads),
        "kv_writes" => json!(entry.usage.kv_writes),
        "kv_deletes" => json!(entry.usage.kv_deletes),
        "kv_lists" => json!(entry.usage.kv_lists),
        "queues_ops" => json!(entry.usage.queues_ops),
        _ => Value::Null,
    }
}

fn worker_field_text(entry: &WorkerMeterEntry, field: &str) -> String {
    match field {
        "worker" => entry.worker.clone(),
        "free_peak_pct" => format!("{:.2}%", entry.cost.free_peak_pct),
        "free_exceeded" => entry.cost.free_exceeded.to_string(),
        "paid_mo_usd" => format!("${:.2}", entry.cost.paid_projected_monthly_usd),
        "paid_observed_overage_usd" => format!("${:.4}", entry.cost.paid_observed_overage_usd),
        "top_driver" => entry.cost.top_driver.clone(),
        "requests" => entry.usage.workers_requests.to_string(),
        "static_requests" => entry.usage.workers_static_requests.to_string(),
        "wall_ms" => format!("{:.1}", entry.usage.workers_wall_ms),
        "est_cpu_ms" => format!("{:.1}", entry.usage.workers_est_cpu_ms),
        "d1_reads" => entry.usage.d1_rows_read.to_string(),
        "d1_writes" => entry.usage.d1_rows_written.to_string(),
        "r2_class_a" => entry.usage.r2_class_a_ops.to_string(),
        "r2_class_b" => entry.usage.r2_class_b_ops.to_string(),
        "do_requests" => entry.usage.do_requests.to_string(),
        "do_alarms" => entry.usage.do_alarms.to_string(),
        "do_gb_s" => format!("{:.4}", entry.usage.do_duration_gb_s),
        "kv_reads" => entry.usage.kv_reads.to_string(),
        "kv_writes" => entry.usage.kv_writes.to_string(),
        "kv_deletes" => entry.usage.kv_deletes.to_string(),
        "kv_lists" => entry.usage.kv_lists.to_string(),
        "queues_ops" => entry.usage.queues_ops.to_string(),
        _ => String::new(),
    }
}

fn write_table(
    rows: &[Vec<String>],
    tty: bool,
    stdout: &mut impl Write,
) -> Result<(), MeterCliError> {
    if rows.is_empty() {
        return Ok(());
    }
    if !tty {
        for row in rows {
            writeln!(stdout, "{}", row.join("\t")).map_err(write_err)?;
        }
        return Ok(());
    }
    let cols = rows[0].len();
    let mut widths = vec![0_usize; cols];
    for row in rows {
        for (i, cell) in row.iter().enumerate() {
            widths[i] = widths[i].max(cell.len());
        }
    }
    for row in rows {
        let mut line = String::new();
        for (i, cell) in row.iter().enumerate() {
            if i > 0 {
                line.push_str("  ");
            }
            line.push_str(cell);
            if i + 1 < cols {
                line.push_str(&" ".repeat(widths[i] - cell.len()));
            }
        }
        writeln!(stdout, "{line}").map_err(write_err)?;
    }
    Ok(())
}

fn closest_match(query: &str, candidates: &[&str]) -> Option<String> {
    candidates
        .iter()
        .map(|candidate| (*candidate, edit_distance(query, candidate)))
        .min_by_key(|(_, dist)| *dist)
        .filter(|(_, dist)| *dist <= 5)
        .map(|(candidate, _)| candidate.to_owned())
}

fn edit_distance(a: &str, b: &str) -> usize {
    let a: Vec<char> = a.chars().collect();
    let b: Vec<char> = b.chars().collect();
    let mut prev: Vec<usize> = (0..=b.len()).collect();
    let mut curr = vec![0_usize; b.len() + 1];
    for (i, ca) in a.iter().enumerate() {
        curr[0] = i + 1;
        for (j, cb) in b.iter().enumerate() {
            let cost = usize::from(ca != cb);
            curr[j + 1] = (prev[j + 1] + 1).min(curr[j] + 1).min(prev[j] + cost);
        }
        std::mem::swap(&mut prev, &mut curr);
    }
    prev[b.len()]
}

fn write_err(_: std::io::Error) -> MeterCliError {
    MeterCliError::operational("io_error", "failed to write output")
}
