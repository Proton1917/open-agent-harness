use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    path::PathBuf,
    process::Stdio,
    sync::{
        Arc, Mutex as StdMutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

use anyhow::{Context, Result, bail};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufRead, AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWriteExt, BufReader},
    process::{Child, ChildStdin, Command},
    sync::{Mutex, broadcast, oneshot},
    task::JoinHandle,
    time::{Instant, timeout, timeout_at},
};

use crate::process::{
    ProcessTreeGuard, SecretEnvScrubber, resolve_trusted_executable, spawn_managed,
};

const MAX_RPC_MESSAGE_BYTES: usize = 8 * 1024 * 1024;
const MAX_RPC_REQUEST_BYTES: usize = 4 * 1024 * 1024;
const MAX_RPC_HEADER_BYTES: usize = 16 * 1024;
const MAX_RPC_STDERR_BYTES: usize = 64 * 1024;
const SHUTDOWN_GRACE: Duration = Duration::from_secs(2);
const MAX_PENDING_RPC_REQUESTS: usize = 128;

type Pending = Arc<StdMutex<HashMap<String, oneshot::Sender<std::result::Result<Value, String>>>>>;
type SharedWriter = Arc<Mutex<Option<ChildStdin>>>;

struct PendingRequest {
    pending: Pending,
    key: String,
}

impl Drop for PendingRequest {
    fn drop(&mut self) {
        self.pending
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .remove(&self.key);
    }
}

struct PartialWrite {
    closed: Arc<AtomicBool>,
    process_tree: ProcessTreeGuard,
    armed: bool,
}

impl Drop for PartialWrite {
    fn drop(&mut self) {
        if self.armed {
            self.closed.store(true, Ordering::Release);
            self.process_tree.terminate();
        }
    }
}

struct ReaderLoopState {
    framing: RpcFraming,
    writer: SharedWriter,
    pending: Pending,
    events: broadcast::Sender<Value>,
    closed: Arc<AtomicBool>,
    label: String,
    server_request_handler: Option<RpcServerRequestHandler>,
    process_tree: ProcessTreeGuard,
    request_timeout: Duration,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RpcFraming {
    Newline,
    ContentLength,
}

pub type RpcServerRequestHandler = Arc<dyn Fn(&str, Option<&Value>) -> Option<Value> + Send + Sync>;

#[derive(Clone)]
pub struct StdioRpcConfig {
    pub label: String,
    pub command: String,
    pub args: Vec<String>,
    pub env: BTreeMap<String, String>,
    pub cwd: PathBuf,
    pub framing: RpcFraming,
    pub request_timeout: Duration,
    pub server_request_handler: Option<RpcServerRequestHandler>,
}

pub struct StdioRpcClient {
    label: String,
    framing: RpcFraming,
    request_timeout: Duration,
    writer: SharedWriter,
    child: Mutex<Child>,
    pending: Pending,
    events: broadcast::Sender<Value>,
    stderr: Arc<Mutex<VecDeque<u8>>>,
    reader_task: Mutex<Option<JoinHandle<()>>>,
    stderr_task: Mutex<Option<JoinHandle<()>>>,
    next_id: AtomicU64,
    closed: Arc<AtomicBool>,
    shutdown_started: AtomicBool,
    process_tree: ProcessTreeGuard,
}

impl StdioRpcClient {
    pub async fn spawn(config: StdioRpcConfig) -> Result<Self> {
        Self::spawn_with_secret_env_scrubber(config, SecretEnvScrubber::default()).await
    }

    pub(crate) async fn spawn_with_secret_env_scrubber(
        config: StdioRpcConfig,
        secret_env_scrubber: SecretEnvScrubber,
    ) -> Result<Self> {
        if config.command.trim().is_empty() {
            bail!("{} RPC command 不能为空", config.label)
        }
        let executable = resolve_trusted_executable(&config.command, &config.cwd)
            .with_context(|| format!("{} RPC executable 不可信", config.label))?;
        let mut command = Command::new(executable);
        command
            .args(&config.args)
            .envs(&config.env)
            .current_dir(&config.cwd)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        secret_env_scrubber.scrub_tokio(&mut command);
        let (mut child, process_tree) = spawn_managed(&mut command)
            .with_context(|| format!("无法启动 {} RPC process", config.label))?;
        let stdin = child.stdin.take().context("无法打开 RPC stdin")?;
        let stdout = child.stdout.take().context("无法打开 RPC stdout")?;
        let stderr_pipe = child.stderr.take().context("无法打开 RPC stderr")?;
        let writer = Arc::new(Mutex::new(Some(stdin)));
        let pending = Arc::new(StdMutex::new(HashMap::new()));
        let stderr = Arc::new(Mutex::new(VecDeque::new()));
        let closed = Arc::new(AtomicBool::new(false));
        let (events, _) = broadcast::channel(128);

        let reader_task = tokio::spawn(reader_loop(
            BufReader::new(stdout),
            ReaderLoopState {
                framing: config.framing,
                writer: Arc::clone(&writer),
                pending: Arc::clone(&pending),
                events: events.clone(),
                closed: Arc::clone(&closed),
                label: config.label.clone(),
                server_request_handler: config.server_request_handler,
                process_tree: process_tree.clone(),
                request_timeout: config.request_timeout,
            },
        ));
        let stderr_task = tokio::spawn(drain_stderr(stderr_pipe, Arc::clone(&stderr)));

        Ok(Self {
            label: config.label,
            framing: config.framing,
            request_timeout: config.request_timeout,
            writer,
            child: Mutex::new(child),
            pending,
            events,
            stderr,
            reader_task: Mutex::new(Some(reader_task)),
            stderr_task: Mutex::new(Some(stderr_task)),
            next_id: AtomicU64::new(1),
            closed,
            shutdown_started: AtomicBool::new(false),
            process_tree,
        })
    }

    pub fn subscribe(&self) -> broadcast::Receiver<Value> {
        self.events.subscribe()
    }

    pub async fn request(&self, method: &str, params: Option<Value>) -> Result<Value> {
        self.request_with_timeout(method, params, self.request_timeout)
            .await
    }

    pub async fn request_with_timeout(
        &self,
        method: &str,
        params: Option<Value>,
        request_timeout: Duration,
    ) -> Result<Value> {
        if self.closed.load(Ordering::Acquire) {
            bail!("{} RPC process 已关闭", self.label)
        }
        let deadline = Instant::now()
            .checked_add(request_timeout)
            .context("RPC timeout 超出计时范围")?;
        let id = self
            .next_id
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
            .map_err(|_| anyhow::anyhow!("{} RPC request id 已耗尽", self.label))?;
        let mut message = json!({"jsonrpc": "2.0", "id": id, "method": method});
        if let Some(params) = params {
            message["params"] = params;
        }
        let (sender, receiver) = oneshot::channel();
        let key = id_key(&json!(id))?;
        {
            let mut pending = self
                .pending
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            if pending.len() >= MAX_PENDING_RPC_REQUESTS {
                bail!("RPC pending request 超过 {MAX_PENDING_RPC_REQUESTS} 个限制")
            }
            pending.insert(key.clone(), sender);
        }
        let _pending = PendingRequest {
            pending: Arc::clone(&self.pending),
            key,
        };

        match timeout_at(deadline, async {
            write_message(
                &self.writer,
                self.framing,
                &message,
                &self.closed,
                &self.process_tree,
            )
            .await
            .with_context(|| format!("发送 {method} RPC request 失败"))?;
            match receiver.await {
                Ok(Ok(value)) => Ok(value),
                Ok(Err(error)) => bail!("{error}"),
                Err(_) => bail!("{} RPC process 在响应前关闭", self.label),
            }
        })
        .await
        {
            Ok(result) => result,
            Err(_) => {
                self.cancel_request(id).await;
                bail!(
                    "{} RPC request {method} 超过 {}ms timeout",
                    self.label,
                    request_timeout.as_millis()
                )
            }
        }
    }

    pub async fn notify(&self, method: &str, params: Option<Value>) -> Result<()> {
        if self.closed.load(Ordering::Acquire) {
            bail!("{} RPC process 已关闭", self.label)
        }
        let mut message = json!({"jsonrpc": "2.0", "method": method});
        if let Some(params) = params {
            message["params"] = params;
        }
        timeout(
            self.request_timeout,
            write_message(
                &self.writer,
                self.framing,
                &message,
                &self.closed,
                &self.process_tree,
            ),
        )
        .await
        .context("RPC notification 发送超时")?
        .with_context(|| format!("发送 {method} RPC notification 失败"))
    }

    async fn cancel_request(&self, id: u64) {
        let (method, params) = match self.framing {
            RpcFraming::Newline => (
                "notifications/cancelled",
                json!({"requestId": id, "reason": "client timeout"}),
            ),
            RpcFraming::ContentLength => ("$/cancelRequest", json!({"id": id})),
        };
        let _ = timeout(
            Duration::from_millis(100),
            self.notify(method, Some(params)),
        )
        .await;
    }

    pub async fn stderr_excerpt(&self) -> String {
        let bytes = self.stderr.lock().await.iter().copied().collect::<Vec<_>>();
        String::from_utf8_lossy(&bytes)
            .chars()
            .filter(|character| !character.is_control() || matches!(character, '\n' | '\r' | '\t'))
            .collect::<String>()
    }

    pub async fn shutdown(&self) {
        if self.shutdown_started.swap(true, Ordering::AcqRel) {
            return;
        }
        self.closed.store(true, Ordering::Release);
        match timeout(SHUTDOWN_GRACE, self.writer.lock()).await {
            Ok(mut writer) => {
                writer.take();
            }
            Err(_) => {
                self.process_tree.terminate();
                self.writer.lock().await.take();
            }
        }
        fail_pending(
            &self.pending,
            format!("{} RPC process 正在关闭", self.label),
        );

        let mut child = self.child.lock().await;
        if child.try_wait().ok().flatten().is_none() {
            match timeout(SHUTDOWN_GRACE, child.wait()).await {
                Ok(Ok(_)) => {}
                Ok(Err(_)) | Err(_) => {
                    self.process_tree.terminate();
                    let _ = child.start_kill();
                    let _ = child.wait().await;
                }
            }
        }
        self.process_tree.terminate();
        drop(child);

        if let Some(mut task) = self.reader_task.lock().await.take() {
            let _ = timeout(Duration::from_secs(1), &mut task).await;
            task.abort();
        }
        if let Some(mut task) = self.stderr_task.lock().await.take() {
            let _ = timeout(Duration::from_secs(1), &mut task).await;
            task.abort();
        }
    }
}

impl Drop for StdioRpcClient {
    fn drop(&mut self) {
        self.closed.store(true, Ordering::Release);
        if let Ok(mut writer) = self.writer.try_lock() {
            writer.take();
        }
        let child = self.child.get_mut();
        self.process_tree.terminate();
        if child.try_wait().ok().flatten().is_none() {
            let _ = child.start_kill();
        }
        if let Some(task) = self.reader_task.get_mut().take() {
            task.abort();
        }
        if let Some(task) = self.stderr_task.get_mut().take() {
            task.abort();
        }
    }
}

async fn reader_loop<R>(mut reader: R, state: ReaderLoopState)
where
    R: AsyncBufRead + Unpin,
{
    let ReaderLoopState {
        framing,
        writer,
        pending,
        events,
        closed,
        label,
        server_request_handler,
        process_tree,
        request_timeout,
    } = state;
    let outcome = async {
        while let Some(message) = read_message(&mut reader, framing, MAX_RPC_MESSAGE_BYTES).await? {
            if message.get("jsonrpc").and_then(Value::as_str) != Some("2.0") {
                bail!("{label} RPC message 缺少 jsonrpc=2.0")
            }
            if let Some(method) = message.get("method").and_then(Value::as_str) {
                let _ = events.send(message.clone());
                if let Some(id) = message.get("id") {
                    let result = if method == "ping" {
                        Some(json!({}))
                    } else {
                        server_request_handler
                            .as_ref()
                            .and_then(|handler| handler(method, message.get("params")))
                    };
                    let response = result.map_or_else(
                        || {
                            json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "error": {"code": -32601, "message": "Client method not supported"}
                            })
                        },
                        |result| json!({"jsonrpc": "2.0", "id": id, "result": result}),
                    );
                    timeout(
                        request_timeout,
                        write_message(&writer, framing, &response, &closed, &process_tree),
                    )
                    .await
                    .context("RPC server-request reply 发送超时")??;
                }
                continue;
            }
            let Some(id) = message.get("id") else {
                bail!("{label} RPC response 缺少 id")
            };
            let key = id_key(id)?;
            let Some(sender) = pending
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .remove(&key)
            else {
                continue;
            };
            let result = response_result(&message, &label);
            let _ = sender.send(result);
        }
        Ok::<(), anyhow::Error>(())
    }
    .await;

    closed.store(true, Ordering::Release);
    process_tree.terminate();
    let reason = outcome.err().map_or_else(
        || format!("{label} RPC stdout 已关闭"),
        |error| format!("{error:#}"),
    );
    fail_pending(&pending, reason);
}

fn response_result(message: &Value, label: &str) -> std::result::Result<Value, String> {
    match (message.get("result"), message.get("error")) {
        (Some(result), None) => Ok(result.clone()),
        (None, Some(error)) => {
            let code = error.get("code").and_then(Value::as_i64).unwrap_or(-32603);
            let text = error
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("unknown RPC error");
            let data = error
                .get("data")
                .map(|value| bounded_json(value, 2048))
                .unwrap_or_default();
            Err(format!(
                "{label} RPC error {code}: {text}{}",
                if data.is_empty() {
                    String::new()
                } else {
                    format!(" ({data})")
                }
            ))
        }
        _ => Err(format!(
            "{label} RPC response 必须且只能包含 result 或 error"
        )),
    }
}

fn fail_pending(pending: &Pending, reason: String) {
    let senders = pending
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .drain()
        .map(|(_, sender)| sender)
        .collect::<Vec<_>>();
    for sender in senders {
        let _ = sender.send(Err(reason.clone()));
    }
}

fn id_key(id: &Value) -> Result<String> {
    match id {
        Value::String(value) => Ok(format!("s:{value}")),
        Value::Number(value) => Ok(format!("n:{value}")),
        _ => bail!("RPC id 必须是 string 或 number"),
    }
}

async fn write_message(
    writer: &SharedWriter,
    framing: RpcFraming,
    message: &Value,
    closed: &Arc<AtomicBool>,
    process_tree: &ProcessTreeGuard,
) -> Result<()> {
    let encoded = encode_message(message, framing)?;
    let mut writer = writer.lock().await;
    if closed.load(Ordering::Acquire) {
        bail!("RPC stdin 已关闭")
    }
    let writer = writer.as_mut().context("RPC stdin 已关闭")?;
    let mut partial = PartialWrite {
        closed: Arc::clone(closed),
        process_tree: process_tree.clone(),
        armed: true,
    };
    writer.write_all(&encoded).await?;
    writer.flush().await?;
    partial.armed = false;
    Ok(())
}

fn encode_message(message: &Value, framing: RpcFraming) -> Result<Vec<u8>> {
    let body = serde_json::to_vec(message).context("无法编码 RPC message")?;
    if body.len() > MAX_RPC_REQUEST_BYTES {
        bail!("RPC request 超过 {MAX_RPC_REQUEST_BYTES} 字节限制")
    }
    match framing {
        RpcFraming::Newline => {
            let mut encoded = body;
            encoded.push(b'\n');
            Ok(encoded)
        }
        RpcFraming::ContentLength => {
            let header = format!("Content-Length: {}\r\n\r\n", body.len());
            let mut encoded = Vec::with_capacity(header.len() + body.len());
            encoded.extend_from_slice(header.as_bytes());
            encoded.extend_from_slice(&body);
            Ok(encoded)
        }
    }
}

async fn read_message<R>(reader: &mut R, framing: RpcFraming, limit: usize) -> Result<Option<Value>>
where
    R: AsyncBufRead + Unpin,
{
    let bytes = match framing {
        RpcFraming::Newline => loop {
            let Some(line) = read_line_limited(reader, limit).await? else {
                return Ok(None);
            };
            if line.len() > limit {
                bail!("RPC message 超过 {limit} 字节限制")
            }
            if !line.is_empty() {
                break line;
            }
        },
        RpcFraming::ContentLength => {
            let mut header_bytes = 0usize;
            let mut content_length = None;
            loop {
                let Some(line) = read_line_limited(reader, MAX_RPC_HEADER_BYTES).await? else {
                    return if header_bytes == 0 {
                        Ok(None)
                    } else {
                        Err(anyhow::anyhow!("RPC header 在完成前结束"))
                    };
                };
                header_bytes = header_bytes
                    .checked_add(line.len() + 2)
                    .context("RPC header 大小溢出")?;
                if header_bytes > MAX_RPC_HEADER_BYTES {
                    bail!("RPC header 超过 {MAX_RPC_HEADER_BYTES} 字节限制")
                }
                if line.is_empty() {
                    break;
                }
                let text = std::str::from_utf8(&line).context("RPC header 不是 UTF-8")?;
                match text.split_once(':') {
                    Some((name, value)) if name.eq_ignore_ascii_case("content-length") => {
                        content_length = Some(
                            value
                                .trim()
                                .parse::<usize>()
                                .context("Content-Length 无效")?,
                        );
                    }
                    _ => {}
                }
            }
            let length = content_length.context("RPC header 缺少 Content-Length")?;
            if length > limit {
                bail!("RPC message 超过 {limit} 字节限制")
            }
            let mut body = vec![0; length];
            reader
                .read_exact(&mut body)
                .await
                .context("RPC body 在完成前结束")?;
            body
        }
    };
    let value = serde_json::from_slice(&bytes).context("RPC message 不是有效 JSON")?;
    Ok(Some(value))
}

async fn read_line_limited<R>(reader: &mut R, limit: usize) -> Result<Option<Vec<u8>>>
where
    R: AsyncBufRead + Unpin,
{
    let mut line = Vec::new();
    loop {
        let available = reader.fill_buf().await?;
        if available.is_empty() {
            return if line.is_empty() {
                Ok(None)
            } else {
                Ok(Some(trim_line_end(line)))
            };
        }
        let newline = available.iter().position(|byte| *byte == b'\n');
        let take = newline.map_or(available.len(), |index| index + 1);
        if line.len().saturating_add(take) > limit.saturating_add(1) {
            bail!("RPC line 超过 {limit} 字节限制")
        }
        line.extend_from_slice(&available[..take]);
        reader.consume(take);
        if newline.is_some() {
            return Ok(Some(trim_line_end(line)));
        }
    }
}

fn trim_line_end(mut line: Vec<u8>) -> Vec<u8> {
    if line.last() == Some(&b'\n') {
        line.pop();
    }
    if line.last() == Some(&b'\r') {
        line.pop();
    }
    line
}

async fn drain_stderr<R>(mut reader: R, target: Arc<Mutex<VecDeque<u8>>>)
where
    R: AsyncRead + Unpin,
{
    let mut buffer = [0u8; 8192];
    loop {
        let count = match reader.read(&mut buffer).await {
            Ok(0) | Err(_) => return,
            Ok(count) => count,
        };
        let mut target = target.lock().await;
        target.extend(&buffer[..count]);
        while target.len() > MAX_RPC_STDERR_BYTES {
            target.pop_front();
        }
    }
}

fn bounded_json(value: &Value, limit: usize) -> String {
    let mut rendered = value.to_string();
    if rendered.len() <= limit {
        return rendered;
    }
    let mut end = limit;
    while !rendered.is_char_boundary(end) {
        end -= 1;
    }
    rendered.truncate(end);
    rendered.push('…');
    rendered
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(unix)]
    use crate::config::Settings;

    #[tokio::test]
    async fn newline_framing_round_trips_without_raw_newlines() {
        let value = json!({"jsonrpc":"2.0","id":1,"result":{"text":"a\nb"}});
        let encoded = encode_message(&value, RpcFraming::Newline).unwrap();
        assert_eq!(encoded.iter().filter(|byte| **byte == b'\n').count(), 1);
        let (mut writer, reader) = tokio::io::duplex(1024);
        writer.write_all(&encoded).await.unwrap();
        drop(writer);
        let mut reader = BufReader::new(reader);
        let decoded = read_message(&mut reader, RpcFraming::Newline, 1024)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(decoded, value);
    }

    #[tokio::test]
    async fn content_length_framing_round_trips() {
        let value = json!({"jsonrpc":"2.0","id":2,"result":{}});
        let encoded = encode_message(&value, RpcFraming::ContentLength).unwrap();
        let (mut writer, reader) = tokio::io::duplex(1024);
        writer.write_all(&encoded).await.unwrap();
        drop(writer);
        let mut reader = BufReader::new(reader);
        let decoded = read_message(&mut reader, RpcFraming::ContentLength, 1024)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(decoded, value);
    }

    #[tokio::test]
    async fn oversized_newline_message_is_rejected_before_unbounded_growth() {
        let (mut writer, reader) = tokio::io::duplex(4096);
        writer.write_all(&vec![b'x'; 2048]).await.unwrap();
        writer.write_all(b"\n").await.unwrap();
        drop(writer);
        let mut reader = BufReader::new(reader);
        let error = read_message(&mut reader, RpcFraming::Newline, 1024)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("1024"));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn stdio_rpc_scrubs_declared_secret_even_from_explicit_child_env() {
        let temp = tempfile::tempdir().unwrap();
        let secret_name = "MCP_RPC_SECRET_TEST";
        let scrubber = SecretEnvScrubber::from_settings(&Settings {
            raw: json!({"mcpServers":{"local":{"auth":{
                "type":"bearer-env", "env":secret_name
            }}}}),
        })
        .unwrap();
        let mut env = BTreeMap::new();
        env.insert(secret_name.to_owned(), "must-not-leak".to_owned());
        let script = format!(
            "read request; if [ -z \"${{{secret_name}+x}}\" ]; then value=true; else value=false; fi; printf '{{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{{\"scrubbed\":%s}}}}\\n' \"$value\""
        );
        let client = StdioRpcClient::spawn_with_secret_env_scrubber(
            StdioRpcConfig {
                label: "secret scrub test".to_owned(),
                command: "/bin/sh".to_owned(),
                args: vec!["-c".to_owned(), script],
                env,
                cwd: temp.path().to_owned(),
                framing: RpcFraming::Newline,
                request_timeout: Duration::from_secs(2),
                server_request_handler: None,
            },
            scrubber,
        )
        .await
        .unwrap();
        let response = client.request("ping", None).await.unwrap();
        assert_eq!(response, json!({"scrubbed":true}));
        client.shutdown().await;
    }

    #[cfg(unix)]
    async fn idle_rpc() -> (StdioRpcClient, tempfile::TempDir) {
        let temp = tempfile::tempdir().unwrap();
        let client = StdioRpcClient::spawn(StdioRpcConfig {
            label: "idle fixture".into(),
            command: "/bin/sh".into(),
            args: vec!["-c".into(), "sleep 30".into()],
            env: BTreeMap::new(),
            cwd: temp.path().to_owned(),
            framing: RpcFraming::Newline,
            request_timeout: Duration::from_secs(1),
            server_request_handler: None,
        })
        .await
        .unwrap();
        (client, temp)
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn cancelled_request_releases_its_pending_slot() {
        let (client, _temp) = idle_rpc().await;
        assert!(
            timeout(Duration::from_millis(100), client.request("wait", None))
                .await
                .is_err()
        );
        let count = client.pending.lock().unwrap().len();
        let remains_open = !client.closed.load(Ordering::Acquire);
        client.shutdown().await;
        assert_eq!(count, 0, "cancelled request leaked its sender");
        assert!(
            remains_open,
            "cancelling a reply wait unnecessarily closed the server"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn request_timeout_includes_a_blocked_stdin_write() {
        let (client, _temp) = idle_rpc().await;
        let result = timeout(
            Duration::from_secs(1),
            client.request_with_timeout(
                "large",
                Some(json!({"data":"x".repeat(1024 * 1024)})),
                Duration::from_millis(100),
            ),
        )
        .await;
        let closed = client.closed.load(Ordering::Acquire);
        client.shutdown().await;
        assert!(
            result.is_ok(),
            "RPC ignored its deadline while writing stdin"
        );
        assert!(result.unwrap().is_err());
        assert!(
            closed,
            "partial RPC frame left a reusable corrupted transport"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn rpc_pending_capacity_and_id_exhaustion_fail_closed() {
        let (client, _temp) = idle_rpc().await;
        for index in 0..MAX_PENDING_RPC_REQUESTS {
            let (sender, _receiver) = oneshot::channel();
            client
                .pending
                .lock()
                .unwrap()
                .insert(format!("fixture:{index}"), sender);
        }
        let error = client.request("overflow", None).await.unwrap_err();
        assert!(error.to_string().contains("pending request"));
        client.pending.lock().unwrap().clear();
        client.next_id.store(u64::MAX, Ordering::Relaxed);
        for _ in 0..2 {
            assert!(
                client
                    .request("exhausted", None)
                    .await
                    .unwrap_err()
                    .to_string()
                    .contains("耗尽")
            );
        }
        assert_eq!(client.next_id.load(Ordering::Relaxed), u64::MAX);
        assert!(client.pending.lock().unwrap().is_empty());
        client.shutdown().await;
    }
}
