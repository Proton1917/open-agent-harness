//! Optional black-box comparison. Launch adapters and reference-specific
//! setup stay in an explicit external JSON fixture, outside the product.
#![cfg(unix)]

use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs::File,
    io::{Read, Write},
    net::{TcpListener, TcpStream},
    os::{fd::FromRawFd, unix::process::CommandExt},
    path::Path,
    process::{Child, Command, Stdio},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

#[derive(Deserialize)]
struct Suite {
    adapters: BTreeMap<String, Adapter>,
    #[serde(default)]
    cases: Vec<Case>,
}
#[derive(Deserialize)]
struct Adapter {
    executable: String,
    args: Vec<String>,
    env: BTreeMap<String, String>,
    #[serde(default)]
    files: BTreeMap<String, String>,
}
#[derive(Deserialize)]
struct Case {
    name: String,
    #[serde(default)]
    responses: Vec<Value>,
    steps: Vec<Step>,
    #[serde(default)]
    request_contains: Vec<String>,
    #[serde(default)]
    last_request_contains: Vec<String>,
    #[serde(default)]
    last_request_excludes: Vec<String>,
    #[serde(default)]
    tool_result_contains: Vec<String>,
    #[serde(default)]
    exit: bool,
}
#[derive(Deserialize)]
struct Step {
    #[serde(default)]
    expected_requests: Option<usize>,
    #[serde(default)]
    inspect: bool,
    #[serde(default)]
    send: BTreeMap<String, String>,
    #[serde(default)]
    expect: BTreeMap<String, String>,
    #[serde(default)]
    pause_ms: u64,
}

struct Process {
    child: Child,
    terminal: Option<File>,
    screen: vt100::Parser,
    bytes: usize,
}
impl Drop for Process {
    fn drop(&mut self) {
        if self.child.try_wait().ok().flatten().is_none() {
            unsafe {
                libc::kill(-(self.child.id() as i32), libc::SIGTERM);
            }
            let deadline = Instant::now() + Duration::from_secs(1);
            while self.child.try_wait().ok().flatten().is_none() && Instant::now() < deadline {
                if let Some(terminal) = self.terminal.as_mut() {
                    let mut buffer = [0; 8192];
                    for _ in 0..32 {
                        if !matches!(terminal.read(&mut buffer), Ok(count) if count > 0) {
                            break;
                        }
                    }
                }
                thread::sleep(Duration::from_millis(20));
            }
            if self.child.try_wait().ok().flatten().is_none() {
                unsafe {
                    libc::kill(-(self.child.id() as i32), libc::SIGKILL);
                }
            }
        }
        // Closing the PTY also releases kernel terminal-exit/drain waits on
        // platforms where a killed session leader cannot finish while the
        // master stays open. Cleanup itself must remain bounded on failures.
        drop(self.terminal.take());
        let deadline = Instant::now() + Duration::from_secs(2);
        while self.child.try_wait().ok().flatten().is_none() && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(20));
        }
    }
}

struct MockServer {
    stop: Arc<AtomicBool>,
    worker: Option<thread::JoinHandle<()>>,
}
impl Drop for MockServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}
impl Process {
    fn start(adapter: &Adapter, root: &Path, address: &str) -> Self {
        let expand = |text: &str| {
            text.replace("{root}", root.to_str().unwrap())
                .replace("{endpoint}", address)
                .replace("{candidate}", env!("CARGO_BIN_EXE_open-agent-harness"))
        };
        for (name, text) in &adapter.files {
            assert!(
                !Path::new(name).is_absolute()
                    && !Path::new(name)
                        .components()
                        .any(|part| part == std::path::Component::ParentDir)
            );
            let file = root.join(name);
            std::fs::create_dir_all(file.parent().unwrap()).unwrap();
            std::fs::write(file, expand(text)).unwrap();
        }
        let (mut master, mut slave) = (-1, -1);
        let mut size = libc::winsize {
            ws_row: 36,
            ws_col: 110,
            ws_xpixel: 0,
            ws_ypixel: 0,
        };
        assert_eq!(
            unsafe {
                libc::openpty(
                    &mut master,
                    &mut slave,
                    std::ptr::null_mut(),
                    std::ptr::null_mut(),
                    &mut size,
                )
            },
            0
        );
        assert_eq!(
            unsafe { libc::fcntl(master, libc::F_SETFD, libc::FD_CLOEXEC) },
            0
        );
        let input = unsafe { File::from_raw_fd(slave) };
        let mut command = Command::new(expand(&adapter.executable));
        command
            .args(adapter.args.iter().map(|arg| expand(arg)))
            .env_clear()
            .env("PATH", std::env::var_os("PATH").unwrap_or_default())
            .env("HOME", root)
            .env("USERPROFILE", root)
            .env("TERM", "xterm-256color")
            .envs(adapter.env.iter().map(|(key, value)| (key, expand(value))))
            .current_dir(root)
            .stdin(Stdio::from(input.try_clone().unwrap()))
            .stdout(Stdio::from(input.try_clone().unwrap()))
            .stderr(Stdio::from(input));
        unsafe {
            command.pre_exec(move || {
                if libc::setsid() < 0 || libc::ioctl(0, libc::TIOCSCTTY as _, 0) < 0 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
        let child = command.spawn().unwrap();
        let flags = unsafe { libc::fcntl(master, libc::F_GETFL) };
        assert_eq!(
            unsafe { libc::fcntl(master, libc::F_SETFL, flags | libc::O_NONBLOCK) },
            0
        );
        Self {
            child,
            terminal: Some(unsafe { File::from_raw_fd(master) }),
            screen: vt100::Parser::new(36, 110, 2000),
            bytes: 0,
        }
    }
    fn pump(&mut self) {
        let mut buffer = [0; 8192];
        loop {
            match self.terminal.as_mut().unwrap().read(&mut buffer) {
                Ok(0) => break,
                Ok(count) => {
                    self.bytes += count;
                    assert!(self.bytes <= 8 * 1024 * 1024, "terminal output limit");
                    self.screen.process(&buffer[..count]);
                }
                Err(error)
                    if error.kind() == std::io::ErrorKind::WouldBlock
                        || error.raw_os_error() == Some(libc::EIO) =>
                {
                    break;
                }
                Err(error) => panic!("PTY: {error}"),
            }
        }
    }
    fn expect(&mut self, text: &str, case: &str, adapter: &str) {
        let deadline = Instant::now() + Duration::from_secs(12);
        loop {
            self.pump();
            let visible = self.screen.screen().contents();
            if visible.contains(text) {
                return;
            }
            assert!(
                Instant::now() < deadline && self.child.try_wait().unwrap().is_none(),
                "{case}/{adapter}: missing {text:?}\n{visible}"
            );
            thread::sleep(Duration::from_millis(20));
        }
    }
}

fn read_request(stream: &mut TcpStream) -> Option<Value> {
    stream
        .set_read_timeout(Some(Duration::from_millis(500)))
        .ok()?;
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut data = Vec::new();
    let mut buffer = [0; 8192];
    loop {
        if Instant::now() >= deadline {
            return None;
        }
        let count = stream.read(&mut buffer).ok()?;
        if count == 0 || data.len() + count > 8 * 1024 * 1024 {
            return None;
        }
        data.extend_from_slice(&buffer[..count]);
        if let Some(offset) = data.windows(4).position(|part| part == b"\r\n\r\n") {
            let length: usize = String::from_utf8_lossy(&data[..offset])
                .lines()
                .find_map(|line| {
                    let (name, value) = line.split_once(':')?;
                    name.eq_ignore_ascii_case("content-length")
                        .then(|| value.trim().parse().unwrap())
                })
                .unwrap_or(0);
            if length > 8 * 1024 * 1024 {
                return None;
            }
            if data.len() >= offset + 4 + length {
                return Some(
                    serde_json::from_slice(&data[offset + 4..offset + 4 + length])
                        .unwrap_or(Value::Null),
                );
            }
        }
    }
}

fn stream_response(content: &Value) -> String {
    let mut events = vec![
        json!({"type":"message_start","message":{"id":"fixture-response","type":"message","role":"assistant","model":"fixture-model","content":[],"usage":{"input_tokens":10,"output_tokens":0}}}),
    ];
    let blocks = content.as_array().unwrap();
    for (index, block) in blocks.iter().enumerate() {
        let mut start = block.clone();
        if block["type"] == "text" {
            start["text"] = json!("");
        }
        if block["type"] == "tool_use" {
            start["input"] = json!({});
        }
        events.push(json!({"type":"content_block_start","index":index,"content_block":start}));
        let delta = if block["type"] == "tool_use" {
            json!({"type":"input_json_delta","partial_json":block["input"].to_string()})
        } else {
            json!({"type":"text_delta","text":block["text"]})
        };
        events.push(json!({"type":"content_block_delta","index":index,"delta":delta}));
        events.push(json!({"type":"content_block_stop","index":index}));
    }
    let stop = if blocks.iter().any(|block| block["type"] == "tool_use") {
        "tool_use"
    } else {
        "end_turn"
    };
    events.push(json!({"type":"message_delta","delta":{"stop_reason":stop,"stop_sequence":null},"usage":{"output_tokens":8}}));
    events.push(json!({"type":"message_stop"}));
    events
        .into_iter()
        .map(|value| {
            format!(
                "event: {}\ndata: {value}\n\n",
                value["type"].as_str().unwrap()
            )
        })
        .collect()
}

#[test]
#[ignore = "requires OAH_DIFFERENTIAL_SPEC with explicit reference launch adapters"]
fn compare_external_reference_behaviors() {
    let spec = std::env::var("OAH_DIFFERENTIAL_SPEC").expect("explicit fixture path required");
    let mut bytes = Vec::new();
    File::open(spec)
        .unwrap()
        .take(1024 * 1024 + 1)
        .read_to_end(&mut bytes)
        .unwrap();
    assert!(bytes.len() <= 1024 * 1024);
    let mut suite: Suite = serde_json::from_slice(&bytes).unwrap();
    if suite.cases.is_empty() {
        suite.cases =
            serde_json::from_str(include_str!("fixtures/terminal-behavior-cases.json")).unwrap();
    }
    assert_eq!(suite.adapters.len(), 2, "compare reference and candidate");
    assert!(suite.cases.len() <= 32);
    for case in &suite.cases {
        assert!(case.steps.len() <= 64);
        for (name, adapter) in &suite.adapters {
            let directory = tempfile::tempdir().unwrap();
            let root = directory.path().canonicalize().unwrap();
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let endpoint = format!("http://{}", listener.local_addr().unwrap());
            listener.set_nonblocking(true).unwrap();
            let stop = Arc::new(AtomicBool::new(false));
            let server_stop = Arc::clone(&stop);
            let requests = Arc::new(Mutex::new(Vec::<Value>::new()));
            let captured = Arc::clone(&requests);
            let responses = case.responses.clone();
            let server = thread::spawn(move || {
                let deadline = Instant::now() + Duration::from_secs(120);
                let mut response_index = 0;
                while !server_stop.load(Ordering::Acquire) && Instant::now() < deadline {
                    let Ok((mut connection, _)) = listener.accept() else {
                        thread::sleep(Duration::from_millis(10));
                        continue;
                    };
                    let Some(request) = read_request(&mut connection) else {
                        continue;
                    };
                    if request.get("messages").is_none() || request.get("max_tokens").is_none() {
                        let _ = write!(
                            connection,
                            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: 19\r\nconnection: close\r\n\r\n{{\"input_tokens\":10}}"
                        );
                        continue;
                    }
                    if request
                        .get("tools")
                        .and_then(Value::as_array)
                        .is_none_or(Vec::is_empty)
                    {
                        let body =
                            stream_response(&json!([{"type":"text","text":"Fixture session"}]));
                        let _ = write!(
                            connection,
                            "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                            body.len()
                        );
                        continue;
                    }
                    captured.lock().unwrap().push(request);
                    let fallback = json!([{"type":"text","text":"FIXTURE_DONE"}]);
                    let body = stream_response(responses.get(response_index).unwrap_or(&fallback));
                    response_index += 1;
                    let _ = write!(
                        connection,
                        "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                        body.len()
                    );
                }
            });
            let mut server = MockServer {
                stop: Arc::clone(&stop),
                worker: Some(server),
            };
            let mut process = Process::start(adapter, &root, &endpoint);
            for (index, step) in case.steps.iter().enumerate() {
                if let Some(send) = step.send.get(name).or_else(|| step.send.get("both")) {
                    process
                        .terminal
                        .as_mut()
                        .unwrap()
                        .write_all(send.as_bytes())
                        .unwrap_or_else(|error| {
                            panic!(
                                "{}/{name} step {index}: {error}; status {:?}",
                                case.name,
                                process.child.try_wait()
                            )
                        });
                }
                if let Some(expect) = step.expect.get(name).or_else(|| step.expect.get("both")) {
                    process.expect(expect, &case.name, name);
                }
                assert!(step.pause_ms <= 2000);
                let until = Instant::now() + Duration::from_millis(step.pause_ms);
                while Instant::now() < until {
                    process.pump();
                    thread::sleep(Duration::from_millis(10));
                }
                if step.inspect {
                    println!("SCREEN {name}:\n{}", process.screen.screen().contents());
                }
                if let Some(expected) = step.expected_requests {
                    assert_eq!(
                        requests.lock().unwrap().len(),
                        expected,
                        "{}/{name} step {index}: unexpected model request",
                        case.name
                    );
                }
            }
            if case.exit {
                let deadline = Instant::now() + Duration::from_secs(5);
                loop {
                    process.pump();
                    if let Some(status) = process.child.try_wait().unwrap() {
                        assert!(status.success(), "{name}: {status}");
                        break;
                    }
                    assert!(Instant::now() < deadline, "{name} did not exit");
                    thread::sleep(Duration::from_millis(20));
                }
            }
            let request_text = serde_json::to_string(&*requests.lock().unwrap()).unwrap();
            for expected in &case.request_contains {
                assert!(
                    request_text.contains(expected),
                    "{}/{name}: request missing {expected}",
                    case.name
                );
            }
            let last_request = requests
                .lock()
                .unwrap()
                .last()
                .map(Value::to_string)
                .unwrap_or_default();
            for expected in &case.last_request_contains {
                assert!(
                    last_request.contains(expected),
                    "{}/{name}: final request missing {expected}",
                    case.name
                );
            }
            for excluded in &case.last_request_excludes {
                assert!(
                    !last_request.contains(excluded),
                    "{}/{name}: final request retained {excluded}",
                    case.name
                );
            }
            let results = requests
                .lock()
                .unwrap()
                .iter()
                .flat_map(|request| request["messages"].as_array().into_iter().flatten())
                .flat_map(|message| message["content"].as_array().into_iter().flatten())
                .filter(|block| block["type"] == "tool_result" && block["is_error"] != true)
                .map(|block| block["content"].clone())
                .collect::<Vec<_>>();
            let result_text = serde_json::to_string(&results).unwrap();
            for expected in &case.tool_result_contains {
                assert!(
                    result_text.contains(expected),
                    "{}/{name}: successful tool result missing {expected}",
                    case.name
                );
            }
            stop.store(true, Ordering::Release);
            server.worker.take().unwrap().join().unwrap();
            println!("PASS {} / {name}", case.name);
        }
    }
}
