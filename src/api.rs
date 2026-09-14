use std::{
    collections::HashMap,
    ops::Range,
    sync::{Arc, RwLock},
    time::Duration,
};

use anyhow::{Context, Result, bail};
use futures_util::StreamExt;
use reqwest::{
    Client, StatusCode,
    header::{HeaderMap, HeaderValue},
};
use serde_json::Value;
use tokio::time::sleep;

use crate::{
    config::{EndpointConfig, validate_model_id},
    network_trust::process_network_trust,
    prompt::with_runtime_model_context,
    protocol::{
        ApiFormat, ReasoningEffort, RequestParts, StreamDecoder, encode_request_with_effort,
        parse_response,
    },
    types::{Message, ModelResponse},
};

#[derive(Clone)]
pub struct ModelClient {
    http: Client,
    endpoint: EndpointConfig,
    messages_url: reqwest::Url,
    model_routes: Arc<RwLock<HashMap<String, ModelRoute>>>,
    effort: Option<ReasoningEffort>,
    retry_sink: Option<Arc<dyn Fn(ApiRetryEvent) + Send + Sync>>,
    output_progress_sink: Option<Arc<dyn Fn(ApiOutputProgress) + Send + Sync>>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ApiOutputProgress {
    pub output_tokens: u64,
    pub estimated: bool,
}

impl ApiOutputProgress {
    fn from_output(bytes: usize, reported: Option<u64>, complete: bool) -> Self {
        match reported.filter(|tokens| *tokens > 0 || complete && bytes == 0) {
            Some(output_tokens) => Self {
                output_tokens,
                estimated: false,
            },
            None => Self {
                output_tokens: bytes.saturating_add(2) as u64 / 4,
                estimated: true,
            },
        }
    }
}

#[derive(Clone)]
struct ModelRoute {
    http: Client,
    endpoint: EndpointConfig,
    messages_url: reqwest::Url,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApiRetryEvent {
    pub attempt: u32,
    pub max_attempts: u32,
    pub delay_ms: u128,
    pub reason: String,
}

const MAX_RESPONSE_BYTES: usize = 16 * 1024 * 1024;
const MAX_REQUEST_BYTES: usize = 16 * 1024 * 1024;
const MAX_ERROR_BYTES: usize = 64 * 1024;
const MAX_SSE_FRAME_BYTES: usize = 4 * 1024 * 1024;
const MAX_RETRY_DELAY: Duration = Duration::from_secs(60);

pub struct MessageResult {
    pub response: ModelResponse,
    pub streamed_text: bool,
}

#[derive(Debug, thiserror::Error)]
#[error("Model endpoint {status}: {message}")]
pub struct ModelEndpointError {
    status: u16,
    code: Option<String>,
    kind: Option<String>,
    message: String,
}

#[derive(Debug, thiserror::Error)]
#[error("{operation}失败 ({category})")]
struct OpaqueTransportError {
    operation: &'static str,
    category: &'static str,
}

fn opaque_transport_error(operation: &'static str, error: &reqwest::Error) -> anyhow::Error {
    let category = if error.is_timeout() {
        "timeout"
    } else if error.is_connect() {
        "connect"
    } else if error.is_body() {
        "body"
    } else if error.is_decode() {
        "decode"
    } else if error.is_request() {
        "request"
    } else if error.is_redirect() {
        "redirect"
    } else if error.is_builder() {
        "builder"
    } else {
        "transport"
    };
    OpaqueTransportError {
        operation,
        category,
    }
    .into()
}

impl ModelEndpointError {
    fn is_size_rejection(&self) -> bool {
        if self.status == StatusCode::PAYLOAD_TOO_LARGE.as_u16() {
            return true;
        }
        // Some streaming APIs acknowledge the HTTP request with 200 and then
        // report a structured terminal error event. Only exact classifiers or
        // size-specific wording below can make that synthetic status retryable.
        if !matches!(self.status, 200 | 400 | 422) {
            return false;
        }

        let classified = self
            .code
            .iter()
            .chain(self.kind.iter())
            .map(|value| normalize_error_classifier(value))
            .any(|value| {
                matches!(
                    value.as_str(),
                    "context_length_exceeded"
                        | "context_window_exceeded"
                        | "model_context_window_exceeded"
                        | "maximum_context_length_exceeded"
                        | "input_too_long"
                        | "prompt_too_long"
                        | "request_too_large"
                        | "payload_too_large"
                        | "too_many_tokens"
                        | "media_too_large"
                        | "image_too_large"
                        | "pdf_too_large"
                )
            });
        classified || size_rejection_message(&self.message)
    }
}

/// Returns true only for endpoint rejections that a bounded history/media
/// compaction retry can plausibly repair. Transport failures and generic 4xx
/// responses deliberately remain non-retryable here.
pub fn is_size_rejection(error: &anyhow::Error) -> bool {
    error
        .downcast_ref::<ModelEndpointError>()
        .is_some_and(ModelEndpointError::is_size_rejection)
}

impl ModelClient {
    pub fn new(endpoint: EndpointConfig) -> Result<Self> {
        let route = build_model_route(endpoint)?;
        Ok(Self {
            http: route.http,
            endpoint: route.endpoint,
            messages_url: route.messages_url,
            model_routes: Arc::new(RwLock::new(HashMap::new())),
            effort: None,
            retry_sink: None,
            output_progress_sink: None,
        })
    }

    pub fn set_model_routes(&self, routes: HashMap<String, EndpointConfig>) -> Result<()> {
        if routes.len() > 64 {
            bail!("model endpoint routes 超过 64 个限制")
        }
        let mut built = HashMap::with_capacity(routes.len());
        for (model, endpoint) in routes {
            crate::config::validate_model_id(&model)?;
            built.insert(model, build_model_route(endpoint)?);
        }
        *self
            .model_routes
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = built;
        Ok(())
    }

    pub fn set_effort(&mut self, effort: Option<ReasoningEffort>) {
        self.effort = effort;
    }

    pub fn set_retry_sink(&mut self, sink: Option<Arc<dyn Fn(ApiRetryEvent) + Send + Sync>>) {
        self.retry_sink = sink;
    }

    pub fn set_output_progress_sink(
        &mut self,
        sink: Option<Arc<dyn Fn(ApiOutputProgress) + Send + Sync>>,
    ) {
        self.output_progress_sink = sink;
    }

    fn notify_retry(&self, attempt: u32, delay: Duration, reason: impl Into<String>) {
        if let Some(sink) = &self.retry_sink {
            sink(ApiRetryEvent {
                attempt,
                max_attempts: 4,
                delay_ms: delay.as_millis(),
                reason: reason.into(),
            });
        }
    }

    pub async fn messages(
        &self,
        model: &str,
        max_tokens: u32,
        system: &str,
        messages: &[Message],
        tools: &[Value],
        on_text_delta: Option<&(dyn Fn(&str) + Send + Sync)>,
    ) -> Result<MessageResult> {
        validate_model_id(model)?;
        if system.len() > MAX_REQUEST_BYTES {
            bail!("system prompt 超过 request 字节限制")
        }
        let system = with_runtime_model_context(system, model);
        let selected_route = self
            .model_routes
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(model)
            .cloned();
        let (http, endpoint, messages_url) = selected_route
            .as_ref()
            .map_or((&self.http, &self.endpoint, &self.messages_url), |route| {
                (&route.http, &route.endpoint, &route.messages_url)
            });
        let body = encode_request_with_effort(
            endpoint.api_format,
            RequestParts {
                model,
                max_tokens,
                system: &system,
                messages,
                tools,
                stream: endpoint.stream,
                chat_tokens_field: endpoint.chat_tokens_field,
                include_stream_usage: endpoint.include_stream_usage,
            },
            self.effort,
        )?;
        let encoded_body = serde_json::to_vec(&body).context("无法编码 model request")?;
        if encoded_body.len() > MAX_REQUEST_BYTES {
            bail!("model request 超过 {MAX_REQUEST_BYTES} 字节限制")
        }
        let mut last_error = None;
        if let Some(sink) = &self.output_progress_sink {
            sink(ApiOutputProgress::from_output(0, None, false));
        }
        for attempt in 0..4u32 {
            let mut request = http
                .post(messages_url.clone())
                .header("content-type", "application/json")
                .body(encoded_body.clone());
            if let Some(token) = &endpoint.token {
                request = request.bearer_auth(token);
            }
            let response = match request.send().await {
                Ok(response) => response,
                Err(error) => {
                    last_error = Some(opaque_transport_error("API 请求", &error));
                    if attempt < 3 {
                        let delay = Duration::from_secs(1 << attempt);
                        self.notify_retry(attempt + 2, delay, "transport error");
                        sleep(delay).await;
                        continue;
                    }
                    break;
                }
            };
            let status = response.status();
            let retry_after = retry_after(response.headers());
            if status.is_success() {
                let is_sse = response_is_sse(response.headers());
                if is_sse {
                    return parse_sse(
                        response,
                        endpoint.api_format,
                        on_text_delta,
                        self.output_progress_sink.as_deref(),
                        endpoint.token.as_deref(),
                    )
                    .await;
                }
                let bytes = read_body_limited(response, MAX_RESPONSE_BYTES, "API 响应").await?;
                let mut value: Value = serde_json::from_slice(&bytes).with_context(|| {
                    format!(
                        "API 返回了无法解析的 JSON 响应: {}",
                        truncate(
                            &redact_text(
                                &String::from_utf8_lossy(&bytes),
                                endpoint.token.as_deref()
                            ),
                            1000
                        )
                    )
                })?;
                redact_value(&mut value, endpoint.token.as_deref());
                let mut response = parse_response(endpoint.api_format, value)
                    .context("API 返回了无效的 model response")?;
                redact_response(&mut response, endpoint.token.as_deref());
                if let Some(sink) = &self.output_progress_sink {
                    sink(ApiOutputProgress::from_output(
                        response_output_bytes(&response),
                        response.usage.as_ref().map(|usage| usage.output_tokens),
                        true,
                    ));
                }
                return Ok(MessageResult {
                    response,
                    streamed_text: false,
                });
            }
            let bytes = read_body_limited(response, MAX_ERROR_BYTES, "API 错误响应").await?;
            let text = String::from_utf8_lossy(&bytes);
            let error = api_error(status, &text, endpoint.token.as_deref());
            if retryable(status) && attempt < 3 {
                last_error = Some(error);
                let delay = retry_after
                    .unwrap_or_else(|| Duration::from_secs(1 << attempt))
                    .min(MAX_RETRY_DELAY);
                self.notify_retry(attempt + 2, delay, format!("HTTP {}", status.as_u16()));
                sleep(delay).await;
                continue;
            }
            return Err(error);
        }
        Err(last_error.unwrap_or_else(|| anyhow::anyhow!("API 请求失败")))
    }
}

fn build_model_route(mut endpoint: EndpointConfig) -> Result<ModelRoute> {
    let messages_url = build_messages_url(&endpoint)?;
    endpoint.api_format = endpoint.api_format.infer(&endpoint.messages_path);
    let mut builder = Client::builder()
        .connect_timeout(Duration::from_secs(30))
        .timeout(Duration::from_secs(600))
        .redirect(reqwest::redirect::Policy::none());
    if !endpoint.allow_env_proxy {
        builder = builder.no_proxy();
    }
    builder = process_network_trust().apply_reqwest(builder)?;
    let http = builder.build().context("无法创建 HTTP client")?;
    Ok(ModelRoute {
        http,
        endpoint,
        messages_url,
    })
}

async fn parse_sse(
    response: reqwest::Response,
    api_format: ApiFormat,
    on_text_delta: Option<&(dyn Fn(&str) + Send + Sync)>,
    on_output_progress: Option<&(dyn Fn(ApiOutputProgress) + Send + Sync)>,
    secret: Option<&str>,
) -> Result<MessageResult> {
    if response
        .content_length()
        .is_some_and(|length| length > MAX_RESPONSE_BYTES as u64)
    {
        bail!("SSE 响应超过 {MAX_RESPONSE_BYTES} 字节限制")
    }
    let mut stream = response.bytes_stream();
    let mut buffer = Vec::new();
    let mut frames = SseFrameCursor::default();
    let mut received = 0usize;
    let mut decoder = StreamDecoder::new(api_format)?;
    let mut streamed_text = false;
    let mut last_progress = None;
    let mut reported_anchor = None;
    let mut emit_progress = |decoder: &StreamDecoder| {
        if let Some(sink) = on_output_progress {
            let (bytes, reported) = decoder.output_progress();
            if let Some(tokens) = reported.filter(|tokens| *tokens > 0) {
                if reported_anchor.is_none_or(|(previous, _)| previous != tokens) {
                    reported_anchor = Some((tokens, bytes));
                }
            }
            let progress = if let Some((tokens, at_bytes)) = reported_anchor {
                let extra = bytes.saturating_sub(at_bytes);
                ApiOutputProgress {
                    output_tokens: tokens.saturating_add(
                        ApiOutputProgress::from_output(extra, None, false).output_tokens,
                    ),
                    estimated: extra > 0,
                }
            } else {
                ApiOutputProgress::from_output(bytes, None, false)
            };
            if last_progress != Some(progress) {
                sink(progress);
                last_progress = Some(progress);
            }
        }
    };
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|error| opaque_transport_error("读取 SSE chunk", &error))?;
        received = received
            .checked_add(chunk.len())
            .context("SSE 响应大小溢出")?;
        if received > MAX_RESPONSE_BYTES {
            bail!("SSE 响应超过 {MAX_RESPONSE_BYTES} 字节限制")
        }
        buffer.extend_from_slice(&chunk);
        while let Some(frame) = frames.next_frame(&buffer, false) {
            if frame.len() > MAX_SSE_FRAME_BYTES {
                bail!("SSE frame 超过 {MAX_SSE_FRAME_BYTES} 字节限制")
            }
            streamed_text |= decode_sse_frame(&buffer[frame], &mut decoder, on_text_delta, secret)?;
            emit_progress(&decoder);
        }
        if frames.pending_len(buffer.len()) > MAX_SSE_FRAME_BYTES {
            bail!("SSE frame 超过 {MAX_SSE_FRAME_BYTES} 字节限制")
        }
    }

    // A trailing CR is ambiguous until the next byte arrives. Resolve it as a
    // standalone line ending only after EOF, while keeping the incremental scan
    // cursor so every response byte is inspected a constant number of times.
    while let Some(frame) = frames.next_frame(&buffer, true) {
        if frame.len() > MAX_SSE_FRAME_BYTES {
            bail!("SSE frame 超过 {MAX_SSE_FRAME_BYTES} 字节限制")
        }
        streamed_text |= decode_sse_frame(&buffer[frame], &mut decoder, on_text_delta, secret)?;
        emit_progress(&decoder);
    }
    let pending = frames.pending(&buffer);
    if !pending.iter().all(u8::is_ascii_whitespace) {
        streamed_text |= decode_sse_frame(pending, &mut decoder, on_text_delta, secret)?;
        emit_progress(&decoder);
    }
    let (output_bytes, _) = decoder.output_progress();
    let mut response = decoder.finish()?;
    redact_response(&mut response, secret);
    if let Some(sink) = on_output_progress {
        sink(ApiOutputProgress::from_output(
            output_bytes.max(response_output_bytes(&response)),
            response.usage.as_ref().map(|usage| usage.output_tokens),
            true,
        ));
    }
    Ok(MessageResult {
        response,
        streamed_text,
    })
}

fn response_output_bytes(response: &ModelResponse) -> usize {
    response
        .content
        .iter()
        .map(|block| match block["type"].as_str() {
            Some("text") => block["text"].as_str().map_or(0, str::len),
            Some("thinking") => block["thinking"].as_str().map_or(0, str::len),
            Some("tool_use") => {
                block["name"].as_str().map_or(0, str::len) + block["input"].to_string().len()
            }
            Some("provider_state") => block["reasoning"].as_str().map_or(0, str::len),
            _ => 0,
        })
        .sum()
}

fn decode_sse_frame(
    frame: &[u8],
    decoder: &mut StreamDecoder,
    on_text_delta: Option<&(dyn Fn(&str) + Send + Sync)>,
    secret: Option<&str>,
) -> Result<bool> {
    let Some(data) = frame_data(frame)? else {
        return Ok(false);
    };
    if data == "[DONE]" {
        decoder.mark_done()?;
        return Ok(false);
    }
    let mut event: Value = serde_json::from_str(&data).with_context(|| {
        format!(
            "无法解析 SSE data: {}",
            truncate(&redact_text(&data, secret), 1000)
        )
    })?;
    redact_value(&mut event, secret);
    if let Some(error) = stream_size_rejection(&event) {
        return Err(error.into());
    }
    decoder.apply(event, on_text_delta)
}

fn stream_size_rejection(event: &Value) -> Option<ModelEndpointError> {
    let error = event
        .get("error")
        .filter(|value| !value.is_null())
        .or_else(|| {
            event
                .pointer("/response/error")
                .filter(|value| !value.is_null())
        })?;
    let get = |field: &str| {
        error
            .get(field)
            .and_then(Value::as_str)
            .map(ToOwned::to_owned)
    };
    let message = get("message").or_else(|| error.as_str().map(ToOwned::to_owned))?;
    let candidate = ModelEndpointError {
        status: StatusCode::OK.as_u16(),
        code: get("code"),
        kind: get("type"),
        message,
    };
    candidate.is_size_rejection().then_some(candidate)
}

#[derive(Default)]
struct SseFrameCursor {
    frame_start: usize,
    scan_index: usize,
    #[cfg(test)]
    inspected: usize,
}

impl SseFrameCursor {
    fn next_frame(&mut self, buffer: &[u8], eof: bool) -> Option<Range<usize>> {
        if self.scan_index == 0 {
            const UTF8_BOM: &[u8] = b"\xef\xbb\xbf";
            if !eof && buffer.len() < UTF8_BOM.len() && UTF8_BOM.starts_with(buffer) {
                return None;
            }
            if buffer.starts_with(UTF8_BOM) {
                self.frame_start = UTF8_BOM.len();
                self.scan_index = self.frame_start;
            }
        }
        while self.scan_index < buffer.len() {
            #[cfg(test)]
            {
                self.inspected += 1;
            }
            let index = self.scan_index;
            let first = match line_ending(buffer, index, eof) {
                LineEnding::Complete(length) => length,
                LineEnding::Incomplete => return None,
                LineEnding::Absent => {
                    self.scan_index += 1;
                    continue;
                }
            };
            let second_index = index + first;
            match line_ending(buffer, second_index, eof) {
                LineEnding::Complete(second) => {
                    let frame = self.frame_start..index;
                    self.frame_start = second_index + second;
                    self.scan_index = self.frame_start;
                    return Some(frame);
                }
                LineEnding::Incomplete => return None,
                LineEnding::Absent => {
                    // The first line ending cannot begin a separator. Resume
                    // immediately after it; bytes before that point never need
                    // to be scanned again.
                    self.scan_index = second_index;
                }
            }
        }
        None
    }

    fn pending_len(&self, buffer_len: usize) -> usize {
        buffer_len.saturating_sub(self.frame_start)
    }

    fn pending<'a>(&self, buffer: &'a [u8]) -> &'a [u8] {
        &buffer[self.frame_start..]
    }
}

enum LineEnding {
    Complete(usize),
    Incomplete,
    Absent,
}

fn line_ending(buffer: &[u8], index: usize, eof: bool) -> LineEnding {
    match buffer.get(index) {
        Some(b'\r') if buffer.get(index + 1) == Some(&b'\n') => LineEnding::Complete(2),
        Some(b'\r') if buffer.get(index + 1).is_none() && !eof => LineEnding::Incomplete,
        Some(b'\r' | b'\n') => LineEnding::Complete(1),
        None if !eof => LineEnding::Incomplete,
        _ => LineEnding::Absent,
    }
}

#[cfg(test)]
fn find_frame_end(buffer: &[u8]) -> Option<(usize, usize)> {
    let mut cursor = SseFrameCursor::default();
    cursor.next_frame(buffer, true).map(|frame| {
        let separator_len = cursor.frame_start - frame.end;
        (frame.end, separator_len)
    })
}

fn frame_data(frame: &[u8]) -> Result<Option<String>> {
    let text = std::str::from_utf8(frame).context("SSE frame 不是有效 UTF-8")?;
    let normalized = text.replace("\r\n", "\n").replace('\r', "\n");
    let parts = normalized
        .split('\n')
        .filter_map(|line| line.strip_prefix("data:").map(str::trim_start))
        .collect::<Vec<_>>();
    let data = parts.join("\n");
    Ok((!data.is_empty()).then_some(data))
}

fn response_is_sse(headers: &HeaderMap) -> bool {
    headers
        .get("content-type")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .is_some_and(|media_type| media_type.trim().eq_ignore_ascii_case("text/event-stream"))
}

fn retryable(status: StatusCode) -> bool {
    status == StatusCode::TOO_MANY_REQUESTS
        || status == StatusCode::REQUEST_TIMEOUT
        || status.as_u16() == 529
        || status.is_server_error()
}

fn retry_after(headers: &HeaderMap) -> Option<Duration> {
    headers
        .get("retry-after")
        .and_then(|value: &HeaderValue| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok())
        .map(Duration::from_secs)
}

fn build_messages_url(endpoint: &EndpointConfig) -> Result<reqwest::Url> {
    let base = reqwest::Url::parse(&endpoint.base_url).context("HARNESS_BASE_URL 无效")?;
    if !matches!(base.scheme(), "http" | "https") || base.host_str().is_none() {
        bail!("HARNESS_BASE_URL 只支持带 host 的 http/https URL")
    }
    if !base.username().is_empty() || base.password().is_some() {
        bail!("HARNESS_BASE_URL 不得内嵌用户名或密码")
    }
    if base.query().is_some() || base.fragment().is_some() {
        bail!("HARNESS_BASE_URL 不得包含 query 或 fragment")
    }
    if endpoint.messages_path.contains('?') || endpoint.messages_path.contains('#') {
        bail!("HARNESS_API_PATH/HARNESS_MESSAGES_PATH 不得包含 query 或 fragment")
    }
    let separator = if endpoint.messages_path.starts_with('/') {
        ""
    } else {
        "/"
    };
    let candidate = format!(
        "{}{}{}",
        endpoint.base_url.trim_end_matches('/'),
        separator,
        endpoint.messages_path
    );
    let url = reqwest::Url::parse(&candidate).context("messages endpoint 无效")?;
    let same_origin = url.scheme() == base.scheme()
        && url.host_str() == base.host_str()
        && url.port_or_known_default() == base.port_or_known_default()
        && url.username().is_empty()
        && url.password().is_none();
    if !same_origin {
        bail!("HARNESS_API_PATH/HARNESS_MESSAGES_PATH 不得改变 endpoint origin")
    }
    if url.query().is_some() || url.fragment().is_some() {
        bail!("HARNESS_API_PATH/HARNESS_MESSAGES_PATH 不得包含 query 或 fragment")
    }
    Ok(url)
}

async fn read_body_limited(
    response: reqwest::Response,
    limit: usize,
    label: &str,
) -> Result<Vec<u8>> {
    if response
        .content_length()
        .is_some_and(|length| length > limit as u64)
    {
        bail!("{label}超过 {limit} 字节限制")
    }
    let mut stream = response.bytes_stream();
    let mut body = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk =
            chunk.map_err(|error| opaque_transport_error("读取 API response body", &error))?;
        if body.len().saturating_add(chunk.len()) > limit {
            bail!("{label}超过 {limit} 字节限制")
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

fn api_error(status: StatusCode, body: &str, secret: Option<&str>) -> anyhow::Error {
    let parsed = serde_json::from_str::<Value>(body).ok();
    let message = parsed
        .as_ref()
        .and_then(|value| value.pointer("/error/message").and_then(Value::as_str))
        .map(ToOwned::to_owned)
        .unwrap_or_else(|| truncate(body, 2000));
    let message = redact_text(&message, secret);
    let field = |pointer: &str| {
        parsed
            .as_ref()
            .and_then(|value| value.pointer(pointer).and_then(Value::as_str))
            .map(|value| redact_text(value, secret))
    };
    ModelEndpointError {
        status: status.as_u16(),
        code: field("/error/code").or_else(|| field("/code")),
        kind: field("/error/type").or_else(|| field("/type")),
        message,
    }
    .into()
}

fn normalize_error_classifier(value: &str) -> String {
    value
        .trim()
        .to_ascii_lowercase()
        .chars()
        .map(|character| match character {
            '-' | ' ' | '.' => '_',
            other => other,
        })
        .collect()
}

fn size_rejection_message(message: &str) -> bool {
    let message = message.to_ascii_lowercase();
    [
        "prompt is too long",
        "context length exceeded",
        "context window exceeded",
        "maximum context length",
        "input length and `max_tokens` exceed context limit",
        "too many input tokens",
        "request body too large",
        "payload too large",
        "image exceeds the maximum",
        "image dimensions exceed",
        "media is too large",
        "pdf is too large",
    ]
    .iter()
    .any(|pattern| message.contains(pattern))
}

fn redact_response(response: &mut ModelResponse, secret: Option<&str>) {
    response.id = redact_text(&response.id, secret);
    if let Some(reason) = &mut response.stop_reason {
        *reason = redact_text(reason, secret);
    }
    for block in &mut response.content {
        redact_value(block, secret);
    }
}

fn redact_value(value: &mut Value, secret: Option<&str>) {
    match value {
        Value::String(text) => *text = redact_text(text, secret),
        Value::Array(values) => {
            for value in values {
                redact_value(value, secret);
            }
        }
        Value::Object(values) => {
            for value in values.values_mut() {
                redact_value(value, secret);
            }
        }
        Value::Null | Value::Bool(_) | Value::Number(_) => {}
    }
}

fn redact_text(value: &str, secret: Option<&str>) -> String {
    match secret.filter(|secret| !secret.is_empty()) {
        Some(secret) => {
            let redacted = value.replace(secret, "<redacted-endpoint-token>");
            let encoded = serde_json::to_string(secret).unwrap_or_default();
            let escaped = encoded
                .strip_prefix('"')
                .and_then(|value| value.strip_suffix('"'))
                .unwrap_or("");
            if escaped.is_empty() || escaped == secret {
                redacted
            } else {
                redacted.replace(escaped, "<redacted-endpoint-token>")
            }
        }
        None => value.to_owned(),
    }
}

fn truncate(value: &str, max: usize) -> String {
    if value.chars().count() <= max {
        return value.to_owned();
    }
    value.chars().take(max).collect::<String>() + "…"
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn output_progress_keeps_estimates_when_usage_is_missing_or_zero() {
        for reported in [None, Some(0)] {
            let progress = ApiOutputProgress::from_output(80, reported, true);
            assert_eq!(progress.output_tokens, 20);
            assert!(progress.estimated);
        }
        let progress = ApiOutputProgress::from_output(80, Some(250), true);
        assert_eq!(progress.output_tokens, 250);
        assert!(!progress.estimated);
    }
    use serde_json::json;

    fn endpoint(base_url: &str, messages_path: &str) -> EndpointConfig {
        EndpointConfig {
            token: None,
            base_url: base_url.into(),
            messages_path: messages_path.into(),
            api_format: ApiFormat::Auto,
            stream: true,
            chat_tokens_field: crate::protocol::ChatTokensField::MaxCompletionTokens,
            include_stream_usage: true,
            allow_env_proxy: false,
        }
    }

    #[test]
    fn endpoint_validation_preserves_prefix_and_rejects_credentials() {
        let url =
            build_messages_url(&endpoint("https://example.invalid/root", "/messages")).unwrap();
        assert_eq!(url.as_str(), "https://example.invalid/root/messages");
        assert!(url.query().is_none());
        assert!(url.fragment().is_none());
        assert!(build_messages_url(&endpoint("file:///tmp/socket", "/messages")).is_err());
        assert!(
            build_messages_url(&endpoint(
                "https://user:secret@example.invalid",
                "/messages"
            ))
            .is_err()
        );

        for path in [
            "/messages?api_key=path-query-sentinel",
            "/messages#path-fragment-sentinel",
        ] {
            let error =
                build_messages_url(&endpoint("https://example.invalid/root", path)).unwrap_err();
            let display = format!("{error}");
            let debug = format!("{error:?}");
            assert!(!display.contains("sentinel"), "{display}");
            assert!(!debug.contains("sentinel"), "{debug}");
        }
    }

    #[tokio::test]
    async fn opaque_transport_errors_never_retain_the_request_url() {
        let listener = tokio::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            drop(stream);
        });
        let sentinel = "transport-url-sentinel";
        let raw = reqwest::Client::new()
            .get(format!("http://{address}/{sentinel}"))
            .send()
            .await
            .unwrap_err();
        server.await.unwrap();
        assert!(
            format!("{raw}").contains(sentinel) || format!("{raw:?}").contains(sentinel),
            "test precondition: reqwest error should retain its request URL"
        );

        for operation in ["API 请求", "读取 API response body", "读取 SSE chunk"] {
            let error = opaque_transport_error(operation, &raw);
            let display = format!("{error}");
            let debug = format!("{error:?}");
            assert!(!display.contains(sentinel), "{display}");
            assert!(!debug.contains(sentinel), "{debug}");
            assert!(display.contains(operation));
        }
    }

    async fn truncated_response(content_type: &str, sentinel: &str) -> reqwest::Response {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let address = listener.local_addr().unwrap();
        let content_type = content_type.to_owned();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            let mut chunk = [0u8; 1024];
            while !request.windows(4).any(|window| window == b"\r\n\r\n") {
                let read = stream.read(&mut chunk).await.unwrap();
                assert!(read > 0);
                request.extend_from_slice(&chunk[..read]);
            }
            stream
                .write_all(
                    format!(
                        "HTTP/1.1 200 OK\r\ncontent-type: {content_type}\r\ncontent-length: 64\r\nconnection: close\r\n\r\ndata: "
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
        });
        let response = reqwest::Client::new()
            .get(format!("http://{address}/{sentinel}"))
            .send()
            .await
            .unwrap();
        server.await.unwrap();
        response
    }

    #[tokio::test]
    async fn body_and_sse_transport_errors_never_retain_the_request_url() {
        let sentinel = "stream-url-sentinel";
        let response = truncated_response("application/json", sentinel).await;
        let error = read_body_limited(response, MAX_RESPONSE_BYTES, "test body")
            .await
            .unwrap_err();
        assert!(!format!("{error}").contains(sentinel));
        assert!(!format!("{error:?}").contains(sentinel));

        let response = truncated_response("text/event-stream", sentinel).await;
        let error = parse_sse(response, ApiFormat::Messages, None, None, None)
            .await
            .err()
            .expect("truncated SSE body must fail");
        assert!(!format!("{error}").contains(sentinel));
        assert!(!format!("{error:?}").contains(sentinel));
    }

    #[tokio::test]
    async fn retry_observer_reports_bounded_attempt_before_success() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            for attempt in 0..2 {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut request = Vec::new();
                let mut chunk = [0u8; 1024];
                while !request.windows(4).any(|window| window == b"\r\n\r\n") {
                    let read = stream.read(&mut chunk).await.unwrap();
                    assert!(read > 0);
                    request.extend_from_slice(&chunk[..read]);
                }
                if attempt == 0 {
                    let body = r#"{"error":"busy"}"#;
                    stream
                        .write_all(
                            format!(
                                "HTTP/1.1 503 Service Unavailable\r\ncontent-type: application/json\r\nretry-after: 0\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                                body.len()
                            )
                            .as_bytes(),
                        )
                        .await
                        .unwrap();
                } else {
                    let body = r#"{"id":"retry-ok","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}"#;
                    stream
                        .write_all(
                            format!(
                                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                                body.len()
                            )
                            .as_bytes(),
                        )
                        .await
                        .unwrap();
                }
            }
        });

        let mut config = endpoint(&format!("http://{address}"), "/chat/completions");
        config.stream = false;
        let mut client = ModelClient::new(config).unwrap();
        let events = Arc::new(std::sync::Mutex::new(Vec::<ApiRetryEvent>::new()));
        let captured = Arc::clone(&events);
        client.set_retry_sink(Some(Arc::new(move |event| {
            captured.lock().unwrap().push(event);
        })));
        let response = client
            .messages(
                "test-model",
                32,
                "",
                &[Message::user_text("hello")],
                &[],
                None,
            )
            .await
            .unwrap();
        server.await.unwrap();

        assert_eq!(response.response.id, "retry-ok");
        assert_eq!(
            *events.lock().unwrap(),
            vec![ApiRetryEvent {
                attempt: 2,
                max_attempts: 4,
                delay_ms: 0,
                reason: "HTTP 503".to_owned(),
            }]
        );
    }

    #[tokio::test]
    async fn model_routes_switch_endpoint_protocol_and_keep_default_token_isolated() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        async fn serve_once(
            listener: tokio::net::TcpListener,
            expected_auth: Option<&'static str>,
            body_marker: &'static str,
            response: &'static str,
        ) {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            let mut chunk = [0u8; 2048];
            let header_end = loop {
                if let Some(index) = request.windows(4).position(|window| window == b"\r\n\r\n") {
                    break index + 4;
                }
                let read = stream.read(&mut chunk).await.unwrap();
                assert!(read > 0);
                request.extend_from_slice(&chunk[..read]);
            };
            let headers = String::from_utf8_lossy(&request[..header_end]);
            let content_length = headers
                .lines()
                .find_map(|line| {
                    line.split_once(':').and_then(|(name, value)| {
                        name.eq_ignore_ascii_case("content-length")
                            .then(|| value.trim().parse::<usize>().unwrap())
                    })
                })
                .unwrap();
            while request.len() < header_end + content_length {
                let read = stream.read(&mut chunk).await.unwrap();
                assert!(read > 0);
                request.extend_from_slice(&chunk[..read]);
            }
            let request = String::from_utf8_lossy(&request);
            assert!(request.contains(body_marker), "{request}");
            match expected_auth {
                Some(value) => assert!(
                    request
                        .to_ascii_lowercase()
                        .contains(&format!("authorization: bearer {value}")),
                    "{request}"
                ),
                None => assert!(
                    !request.to_ascii_lowercase().contains("authorization:"),
                    "{request}"
                ),
            }
            stream
                .write_all(
                    format!(
                        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{response}",
                        response.len()
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
        }

        let default_listener = tokio::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let routed_listener = tokio::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let default_address = default_listener.local_addr().unwrap();
        let routed_address = routed_listener.local_addr().unwrap();
        let default_server = tokio::spawn(serve_once(
            default_listener,
            Some("base-route-secret"),
            "\"messages\"",
            r#"{"id":"base-response","type":"message","role":"assistant","content":[{"type":"text","text":"base"}],"stop_reason":"end_turn","usage":{"input_tokens":1,"output_tokens":1}}"#,
        ));
        let routed_server = tokio::spawn(serve_once(
            routed_listener,
            None,
            "\"input\"",
            r#"{"id":"routed-response","status":"completed","output":[{"type":"message","id":"routed-message","status":"completed","role":"assistant","content":[{"type":"output_text","text":"routed"}]}],"usage":{"input_tokens":1,"output_tokens":1}}"#,
        ));

        let mut default_endpoint = endpoint(&format!("http://{default_address}"), "/v1/messages");
        default_endpoint.token = Some("base-route-secret".to_owned());
        default_endpoint.api_format = ApiFormat::Messages;
        default_endpoint.stream = false;
        let client = ModelClient::new(default_endpoint).unwrap();
        let mut routed_endpoint = endpoint(&format!("http://{routed_address}"), "/v1/responses");
        routed_endpoint.api_format = ApiFormat::Responses;
        routed_endpoint.stream = false;
        client
            .set_model_routes(HashMap::from([(
                "routed-model".to_owned(),
                routed_endpoint,
            )]))
            .unwrap();

        let routed = client
            .messages(
                "routed-model",
                32,
                "",
                &[Message::user_text("route me")],
                &[],
                None,
            )
            .await
            .unwrap();
        assert_eq!(routed.response.id, "routed-response");
        let base = client
            .messages(
                "base-model",
                32,
                "",
                &[Message::user_text("use base")],
                &[],
                None,
            )
            .await
            .unwrap();
        assert_eq!(base.response.id, "base-response");
        routed_server.await.unwrap();
        default_server.await.unwrap();
    }

    #[test]
    fn endpoint_token_is_redacted_from_responses_and_errors() {
        let secret = "token-\"private\"";
        let mut response = ModelResponse {
            id: secret.into(),
            content: vec![json!({"type":"text","text":format!("echo {secret}")})],
            stop_reason: Some(secret.into()),
            usage: None,
        };
        redact_response(&mut response, Some(secret));
        assert!(!serde_json::to_string(&response).unwrap().contains(secret));

        let body = json!({"error":{"message":format!("reflected {secret}")}}).to_string();
        let error = api_error(StatusCode::BAD_REQUEST, &body, Some(secret));
        assert!(!error.to_string().contains(secret));
        assert!(error.to_string().contains("redacted-endpoint-token"));
    }

    #[test]
    fn size_rejection_requires_specific_status_or_endpoint_signal() {
        let payload = api_error(
            StatusCode::PAYLOAD_TOO_LARGE,
            r#"{"error":{"message":"opaque rejection"}}"#,
            None,
        );
        assert!(is_size_rejection(&payload));

        let coded = api_error(
            StatusCode::BAD_REQUEST,
            r#"{"error":{"type":"context_length_exceeded","message":"limit"}}"#,
            None,
        );
        assert!(is_size_rejection(&coded));

        let worded = api_error(
            StatusCode::UNPROCESSABLE_ENTITY,
            r#"{"error":{"message":"Prompt is too long: 10 > 8"}}"#,
            None,
        );
        assert!(is_size_rejection(&worded));

        let unrelated = api_error(
            StatusCode::BAD_REQUEST,
            r#"{"error":{"type":"invalid_request_error","message":"unknown model"}}"#,
            None,
        );
        assert!(!is_size_rejection(&unrelated));

        let server_error = api_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            r#"{"error":{"message":"context length exceeded"}}"#,
            None,
        );
        assert!(!is_size_rejection(&server_error));
    }

    #[test]
    fn streaming_size_errors_are_typed_but_unrelated_errors_are_not_reclassified() {
        let error = stream_size_rejection(&json!({
            "type":"response.failed",
            "response":{"error":{
                "code":"model_context_window_exceeded",
                "message":"limit"
            }}
        }))
        .expect("structured stream size error");
        assert!(error.is_size_rejection());

        assert!(
            stream_size_rejection(&json!({
                "type":"error",
                "error":{"type":"authentication_error", "message":"bad key"}
            }))
            .is_none()
        );
        assert!(stream_size_rejection(&json!({"type":"message_stop"})).is_none());
    }

    #[test]
    fn sse_framing_uses_the_earliest_mixed_line_ending() {
        let buffer = b"data: one\n\ndata: two\r\n\r\n";
        assert_eq!(find_frame_end(buffer), Some((9, 2)));
        assert_eq!(frame_data(&buffer[..9]).unwrap().as_deref(), Some("one"));
        assert_eq!(find_frame_end(b"data: one\r\r"), Some((9, 2)));
    }

    #[test]
    fn sse_bom_can_span_chunks_and_is_only_ignored_at_stream_start() {
        let buffer = b"\xef\xbb\xbfdata: one\r\n\r\n";
        let mut cursor = SseFrameCursor::default();
        for length in 0..buffer.len() {
            assert!(cursor.next_frame(&buffer[..length], false).is_none());
        }
        let frame = cursor.next_frame(buffer, false).unwrap();
        assert_eq!(frame_data(&buffer[frame]).unwrap().as_deref(), Some("one"));
        let mut extended = buffer.to_vec();
        extended.extend_from_slice(b"\xef\xbb\xbfdata: two\n\n");
        let frame = cursor.next_frame(&extended, false).unwrap();
        assert_eq!(frame_data(&extended[frame]).unwrap(), None);
    }

    #[test]
    fn single_byte_sse_chunks_are_scanned_linearly() {
        const PAYLOAD_BYTES: usize = 256 * 1024;
        let mut buffer = vec![b'x'; PAYLOAD_BYTES];
        let mut cursor = SseFrameCursor::default();

        for length in 1..=PAYLOAD_BYTES {
            assert!(cursor.next_frame(&buffer[..length], false).is_none());
        }
        for byte in b"\r\n\r\n" {
            buffer.push(*byte);
            if buffer.len() < PAYLOAD_BYTES + 4 {
                assert!(cursor.next_frame(&buffer, false).is_none());
            }
        }

        assert_eq!(cursor.next_frame(&buffer, false), Some(0..PAYLOAD_BYTES));
        assert_eq!(cursor.pending_len(buffer.len()), 0);
        assert!(
            cursor.inspected <= buffer.len() + 4,
            "{} bytes caused {} scan steps",
            buffer.len(),
            cursor.inspected
        );
    }

    #[test]
    fn empty_data_and_comment_frames_are_ignored() {
        assert_eq!(frame_data(b"data:").unwrap(), None);
        assert_eq!(frame_data(b": keepalive").unwrap(), None);
    }

    #[test]
    fn sse_media_type_is_case_insensitive_and_ignores_parameters() {
        let mut headers = HeaderMap::new();
        headers.insert(
            "content-type",
            HeaderValue::from_static("Text/Event-Stream; charset=UTF-8"),
        );
        assert!(response_is_sse(&headers));
    }
}
