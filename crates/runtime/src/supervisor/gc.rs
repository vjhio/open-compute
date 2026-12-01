use futures::{SinkExt as _, StreamExt as _};
use serde::Deserialize;
use std::time::Duration;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::Message;

const MAX_TARGETS_RESPONSE: usize = 512 * 1024;
const HTTP_TIMEOUT: Duration = Duration::from_secs(2);
const ISOLATE_GC_TIMEOUT: Duration = Duration::from_secs(2);
const GC_COMMAND: &str = r#"{"id":1,"method":"Runtime.evaluate","params":{"expression":"if(typeof gc==='function')gc()"}}"#;

#[derive(Deserialize)]
struct InspectorTarget {
    #[serde(rename = "webSocketDebuggerUrl")]
    web_socket_debugger_url: Option<String>,
}

#[derive(Deserialize)]
struct CdpResponse {
    id: Option<u64>,
}

pub(super) struct PeriodicGcHandle {
    task: tokio::task::JoinHandle<()>,
}

impl PeriodicGcHandle {
    pub(super) fn spawn(port: u16, interval: Duration) -> Self {
        let task = tokio::spawn(run_loop(port, interval));
        Self { task }
    }

    pub(super) fn abort(self) {
        self.task.abort();
    }
}

impl Drop for PeriodicGcHandle {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn run_loop(port: u16, interval: Duration) {
    tracing::info!(
        port,
        interval_secs = interval.as_secs(),
        "workerd periodic gc started"
    );
    let mut ticker = tokio::time::interval(interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    ticker.tick().await;
    let mut logged_first = false;
    loop {
        ticker.tick().await;
        match collect_all_isolates(port).await {
            Ok(collected) if collected > 0 && !logged_first => {
                logged_first = true;
                tracing::info!(port, isolates = collected, "workerd periodic gc completed");
            }
            Ok(collected) if collected > 0 => {
                tracing::debug!(port, isolates = collected, "workerd periodic gc completed");
            }
            Ok(_) => {}
            Err(reason) => {
                tracing::warn!(port, reason, "workerd periodic gc pass failed");
            }
        }
    }
}

async fn collect_all_isolates(port: u16) -> Result<usize, &'static str> {
    let urls = list_targets(port).await?;
    let mut collected = 0_usize;
    for url in urls {
        if tokio::time::timeout(ISOLATE_GC_TIMEOUT, trigger_isolate_gc(&url))
            .await
            .is_ok_and(|res| res.is_ok())
        {
            collected = collected.saturating_add(1);
        }
    }
    Ok(collected)
}

async fn list_targets(port: u16) -> Result<Vec<String>, &'static str> {
    let mut stream = tokio::time::timeout(HTTP_TIMEOUT, TcpStream::connect(("127.0.0.1", port)))
        .await
        .map_err(|_| "connect_timeout")?
        .map_err(|_| "connect_failed")?;
    let request = format!(
        "GET /json HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\n\r\n"
    );
    tokio::time::timeout(HTTP_TIMEOUT, stream.write_all(request.as_bytes()))
        .await
        .map_err(|_| "write_timeout")?
        .map_err(|_| "write_failed")?;
    let mut response = Vec::new();
    let mut buf = [0_u8; 4096];
    let mut header_end = None;
    let mut content_length = None;
    loop {
        if let (Some(end), Some(len)) = (header_end, content_length)
            && response.len() >= end + 4 + len
        {
            break;
        }
        let read = tokio::time::timeout(HTTP_TIMEOUT, stream.read(&mut buf))
            .await
            .map_err(|_| "read_timeout")?
            .map_err(|_| "read_failed")?;
        if read == 0 {
            break;
        }
        if response.len().saturating_add(read) > MAX_TARGETS_RESPONSE {
            return Err("response_too_large");
        }
        response.extend_from_slice(&buf[..read]);
        if header_end.is_none()
            && let Some(pos) = response.windows(4).position(|window| window == b"\r\n\r\n")
        {
            header_end = Some(pos);
            content_length = parse_content_length(&response[..pos]);
        }
    }
    let end = header_end.ok_or("missing_headers")?;
    let body_start = end + 4;
    let body_end = content_length
        .map(|len| (body_start + len).min(response.len()))
        .unwrap_or(response.len());
    let targets: Vec<InspectorTarget> =
        serde_json::from_slice(&response[body_start..body_end]).map_err(|_| "invalid_json")?;
    Ok(targets
        .into_iter()
        .filter_map(|target| target.web_socket_debugger_url)
        .filter(|url| url.starts_with("ws://127.0.0.1:"))
        .collect())
}

fn parse_content_length(headers: &[u8]) -> Option<usize> {
    let text = std::str::from_utf8(headers).ok()?;
    for line in text.lines() {
        if let Some((name, value)) = line.split_once(':')
            && name.trim().eq_ignore_ascii_case("content-length")
        {
            return value.trim().parse::<usize>().ok();
        }
    }
    None
}

async fn trigger_isolate_gc(url: &str) -> Result<(), ()> {
    let (mut ws, _) = tokio_tungstenite::connect_async(url)
        .await
        .map_err(|_| ())?;
    ws.send(Message::Text(GC_COMMAND.into()))
        .await
        .map_err(|_| ())?;
    while let Some(frame) = ws.next().await {
        let Ok(message) = frame else {
            break;
        };
        if let Message::Text(text) = message
            && serde_json::from_str::<CdpResponse>(&text)
                .ok()
                .and_then(|resp| resp.id)
                == Some(1)
        {
            break;
        }
    }
    let _ = ws.close(None).await;
    Ok(())
}
