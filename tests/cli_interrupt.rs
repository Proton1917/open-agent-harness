#![cfg(unix)]

use std::{
    io::Read,
    net::TcpListener,
    process::{Child, Command, Stdio},
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};

struct ChildGuard(Child);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn print_mode_ctrl_c_cancels_the_request_and_exits_130() {
    let workspace = tempfile::tempdir().unwrap();
    let state_root = tempfile::tempdir().unwrap();
    use std::os::unix::fs::PermissionsExt as _;
    std::fs::set_permissions(state_root.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    listener.set_nonblocking(true).unwrap();
    let (ready_tx, ready_rx) = mpsc::channel();
    let server = thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut stream = loop {
            match listener.accept() {
                Ok((stream, _)) => break stream,
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    if Instant::now() >= deadline {
                        return;
                    }
                    thread::sleep(Duration::from_millis(10));
                }
                Err(error) => panic!("mock accept failed: {error}"),
            }
        };
        stream.set_nonblocking(false).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        read_http_request(&mut stream);
        ready_tx.send(()).unwrap();
        let mut buffer = [0u8; 128];
        while stream.read(&mut buffer).unwrap_or(0) != 0 {}
    });

    let mut child = ChildGuard(
        Command::new(env!("CARGO_BIN_EXE_open-agent-harness"))
            .args([
                "--print",
                "--bare",
                "--model",
                "interrupt-test",
                "wait for model",
            ])
            .arg("--session-state-root")
            .arg(state_root.path())
            .current_dir(workspace.path())
            .env("HARNESS_BASE_URL", format!("http://{address}"))
            .env("HARNESS_API_PATH", "/v1/messages")
            .env("HARNESS_API_FORMAT", "messages")
            .env("HARNESS_STREAM", "1")
            .env("HARNESS_ALLOW_ENV_PROXY", "0")
            .env_remove("HARNESS_API_KEY")
            .env_remove("HARNESS_AUTH_TOKEN")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );

    if let Err(error) = ready_rx.recv_timeout(Duration::from_secs(5)) {
        let _ = child.0.kill();
        let mut stderr = String::new();
        child
            .0
            .stderr
            .as_mut()
            .unwrap()
            .read_to_string(&mut stderr)
            .unwrap();
        panic!("mock request was not received: {error}; {stderr}");
    }
    // SAFETY: child.id() is the live process spawned directly above; SIGINT is non-destructive
    // and the return value is checked.
    assert_eq!(unsafe { libc::kill(child.0.id() as i32, libc::SIGINT) }, 0);

    let deadline = Instant::now() + Duration::from_secs(5);
    let status = loop {
        if let Some(status) = child.0.try_wait().unwrap() {
            break status;
        }
        if Instant::now() >= deadline {
            panic!("print mode did not exit after SIGINT");
        }
        thread::sleep(Duration::from_millis(10));
    };
    server.join().unwrap();
    assert_eq!(status.code(), Some(130));
    let projects = state_root.path().join("projects");
    let mut transcript = String::new();
    for project in std::fs::read_dir(projects).unwrap() {
        for file in std::fs::read_dir(project.unwrap().path()).unwrap() {
            let path = file.unwrap().path();
            if path
                .extension()
                .is_some_and(|extension| extension == "jsonl")
            {
                transcript.push_str(&std::fs::read_to_string(path).unwrap());
            }
        }
    }
    assert!(
        transcript.contains("wait for model"),
        "interrupted prompt was not persisted: {transcript}"
    );
    assert!(
        transcript.contains("Completed work is retained"),
        "{transcript}"
    );
}

fn read_http_request(stream: &mut std::net::TcpStream) {
    let mut buffer = Vec::new();
    let mut chunk = [0u8; 4096];
    let header_end = loop {
        let count = stream.read(&mut chunk).unwrap();
        assert!(count > 0);
        buffer.extend_from_slice(&chunk[..count]);
        if let Some(index) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
            break index + 4;
        }
    };
    let headers = String::from_utf8_lossy(&buffer[..header_end]);
    let content_length = headers
        .lines()
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.eq_ignore_ascii_case("content-length")
                .then(|| value.trim().parse::<usize>().unwrap())
        })
        .unwrap();
    while buffer.len() < header_end + content_length {
        let count = stream.read(&mut chunk).unwrap();
        assert!(count > 0);
        buffer.extend_from_slice(&chunk[..count]);
    }
}
