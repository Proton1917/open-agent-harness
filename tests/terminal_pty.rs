#![cfg(unix)]

use std::{
    fmt::Write as _,
    fs::File,
    io::{self, Read, Write},
    net::TcpListener,
    os::{
        fd::{AsRawFd, FromRawFd},
        unix::process::CommandExt,
    },
    process::{Child, Command, Stdio},
    sync::{Arc, Mutex, MutexGuard, OnceLock, mpsc},
    thread,
    time::{Duration, Instant},
};

use std::os::unix::fs::PermissionsExt as _;

#[path = "support/vt_screen.rs"]
mod vt_screen;

#[test]
fn resumed_session_stays_listed_and_repeated_selection_keeps_its_history() {
    use open_agent_harness::{
        session::{SessionStateRoot, SessionStore},
        types::Message,
    };
    let _serial = serial_terminal_test();
    let workspace = tempfile::tempdir().unwrap();
    let storage = tempfile::tempdir().unwrap();
    std::fs::set_permissions(storage.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let root = SessionStateRoot::open(storage.path()).unwrap();
    let (mut child, mut terminal) = spawn_terminal_in(
        &[],
        &["--session-state-root", storage.path().to_str().unwrap()],
        false,
        Some(workspace.path()),
    );
    read_command_ready(&mut terminal, "? for shortcuts");
    terminal.write_all(b"/resume\r").unwrap();
    read_command_ready(&mut terminal, "No persisted sessions are available");
    let saved = SessionStore::create_in(workspace.path(), &root, true).unwrap();
    let history = vec![
        Message::user_text("Resume fixture prompt"),
        Message::assistant(vec![
            serde_json::json!({"type":"text","text":"Resume fixture answer"}),
        ]),
    ];
    saved.append(&history).unwrap();
    saved.rename("Resume repeat fixture").unwrap();
    terminal.write_all(b"/resume\r").unwrap();
    read_until(
        &mut terminal,
        "Resume repeat fixture",
        Duration::from_secs(5),
    );
    wait_for_raw_mode(&terminal, Duration::from_secs(2));
    terminal.write_all(b"\r").unwrap();
    read_command_ready(&mut terminal, &format!("Resumed session {}", saved.id));
    terminal.write_all(b"/resume\r").unwrap();
    let picker = read_until(
        &mut terminal,
        "(current) Resume repeat fixture",
        Duration::from_secs(5),
    );
    assert!(!picker.contains("No persisted sessions"), "{picker}");
    wait_for_raw_mode(&terminal, Duration::from_secs(2));
    terminal.write_all(b"\r").unwrap();
    read_command_ready(
        &mut terminal,
        &format!("Session {} is already active", saved.id),
    );
    terminal.write_all(b"\x15/stats\r").unwrap();
    let stats = read_command_ready(&mut terminal, "messages: 1 user · 1 assistant/tool");
    assert!(stats.contains(&saved.id.to_string()), "{stats}");
    terminal.write_all(b"\x1b").unwrap();
    read_until(&mut terminal, "Press Esc again", Duration::from_secs(3));
    terminal.write_all(b"\x1b").unwrap();
    read_until(
        &mut terminal,
        "Restore conversation",
        Duration::from_secs(3),
    );
    terminal.write_all(b"\x1b").unwrap();
    read_until(&mut terminal, "Rewind cancelled", Duration::from_secs(3));
    assert_eq!(saved.load_history().unwrap(), history);
    terminal
        .write_all(b"/branch Branch roundtrip fixture\r")
        .unwrap();
    read_command_ready(&mut terminal, "Branched into session");
    let branch = SessionStore::list_in(workspace.path(), &root, 20)
        .unwrap()
        .into_iter()
        .find(|session| session.title.as_deref() == Some("Branch roundtrip fixture"))
        .unwrap();
    assert_eq!(branch.parent_session_id, Some(saved.id));
    terminal.write_all(b"/clear\r").unwrap();
    read_command_ready(&mut terminal, "Conversation cleared");
    terminal.write_all(b"\x15/stats\r").unwrap();
    read_command_ready(&mut terminal, "messages: 0 user · 0 assistant/tool");
    terminal
        .write_all(format!("/resume {}\r", saved.id).as_bytes())
        .unwrap();
    read_command_ready(&mut terminal, &format!("Resumed session {}", saved.id));
    terminal
        .write_all(b"/rewind conversation:0 --confirm\r")
        .unwrap();
    read_command_ready(&mut terminal, "Conversation restored in fork");
    terminal.write_all(b"\x15/stats\r").unwrap();
    read_command_ready(&mut terminal, "messages: 0 user · 0 assistant/tool");
    terminal
        .write_all(format!("/resume {}\r", branch.id).as_bytes())
        .unwrap();
    read_command_ready(&mut terminal, &format!("Resumed session {}", branch.id));
    terminal.write_all(b"\x15/stats\r").unwrap();
    read_command_ready(&mut terminal, "messages: 1 user · 1 assistant/tool");
    assert_eq!(saved.load_history().unwrap(), history);
    assert_eq!(
        SessionStore::resume_in(workspace.path(), branch.id, &root, true)
            .unwrap()
            .1,
        history
    );
    exit_with_slash(&mut child, &mut terminal);
}

#[test]
fn rewind_keyboard_and_slash_restore_text_and_images_as_an_unsent_draft() {
    use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64};
    use open_agent_harness::{
        session::{SessionStateRoot, SessionStore},
        types::Message,
    };
    let _serial = serial_terminal_test();
    let workspace = tempfile::tempdir().unwrap();
    let storage = tempfile::tempdir().unwrap();
    std::fs::set_permissions(storage.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let root = SessionStateRoot::open(storage.path()).unwrap();
    let saved = SessionStore::create_in(workspace.path(), &root, true).unwrap();
    let mut image = std::io::Cursor::new(Vec::new());
    image::DynamicImage::new_rgb8(2, 2)
        .write_to(&mut image, image::ImageFormat::Png)
        .unwrap();
    let history = vec![
        Message {
            local_permission_mode: Some(
                open_agent_harness::permissions::PermissionMode::AcceptEdits,
            ),
            local_plan_return_mode: None,
            local_prompt: None,
            local_image_count: None,
            role: open_agent_harness::types::Role::User,
            content: serde_json::json!([
                {"type":"text","text":"Restore this question"},
                {"type":"image","source":{"type":"base64","media_type":"image/png","data":BASE64.encode(image.into_inner())}}
            ]),
        },
        Message::assistant(vec![serde_json::json!({"type":"text","text":"Old answer"})]),
    ];
    saved.append(&history).unwrap();
    for keyboard in [true, false] {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        listener.set_nonblocking(true).unwrap();
        let requests = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let count = Arc::clone(&requests);
        let server = thread::spawn(move || {
            let deadline = Instant::now() + Duration::from_secs(10);
            let mut stream = loop {
                match listener.accept() {
                    Ok((stream, _)) => break stream,
                    Err(error)
                        if error.kind() == io::ErrorKind::WouldBlock
                            && Instant::now() < deadline =>
                    {
                        thread::sleep(Duration::from_millis(10))
                    }
                    Err(error) => panic!("rewind request missing: {error}"),
                }
            };
            stream.set_nonblocking(false).unwrap();
            let request = read_request(&mut stream);
            count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let body: serde_json::Value =
                serde_json::from_str(request.split("\r\n\r\n").nth(1).unwrap()).unwrap();
            assert!(body["system"].to_string().contains("Mode: accept-edits."));
            let messages = body["messages"].as_array().unwrap();
            assert_eq!(
                messages.len(),
                1,
                "restored history must stop before the edited question"
            );
            let content = messages[0]["content"].as_array().unwrap();
            assert!(
                content
                    .iter()
                    .any(|block| block["text"] == "Restore this question updated")
            );
            let image = content
                .iter()
                .find(|block| block["type"] == "image")
                .unwrap();
            let decoded = image::load_from_memory(
                &BASE64
                    .decode(image["source"]["data"].as_str().unwrap())
                    .unwrap(),
            )
            .unwrap();
            assert_eq!((decoded.width(), decoded.height()), (2, 2));
            let response = text_stream("REWIND_EDITED_DONE");
            write!(stream, "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{response}", response.len()).unwrap();
        });
        let (mut child, mut terminal) = spawn_terminal_in(
            &[&format!("HARNESS_BASE_URL=http://{address}")],
            &[
                "--session-state-root",
                storage.path().to_str().unwrap(),
                "--resume",
                &saved.id.to_string(),
            ],
            false,
            Some(workspace.path()),
        );
        read_command_ready(&mut terminal, "? for shortcuts");
        if keyboard {
            terminal.write_all(b"\x1b").unwrap();
            read_until(&mut terminal, "Press Esc again", Duration::from_secs(3));
            terminal.write_all(b"\x1b").unwrap();
        } else {
            terminal.write_all(b"/rewind\r").unwrap();
        }
        read_until(
            &mut terminal,
            "Restore conversation",
            Duration::from_secs(3),
        );
        terminal.write_all(b"\x1b[A\r").unwrap();
        read_until(&mut terminal, "Restore scope", Duration::from_secs(3));
        terminal.write_all(b"\r").unwrap();
        let restored = read_command_ready(&mut terminal, "Restored message draft");
        assert!(restored.contains("Restore this question"), "{restored}");
        read_available(&mut terminal, Duration::from_millis(200));
        assert_eq!(
            requests.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "rewind must not submit the draft"
        );
        terminal.write_all(b" updated\r").unwrap();
        read_command_ready(&mut terminal, "REWIND_EDITED_DONE");
        assert_eq!(saved.load_history().unwrap(), history);
        exit_with_slash(&mut child, &mut terminal);
        server.join().unwrap();
    }
}

#[test]
fn rewind_resubmits_file_references_with_fresh_media_and_recorded_mode() {
    use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64};
    use open_agent_harness::{
        permissions::PermissionMode,
        session::{SessionStateRoot, SessionStore},
    };
    let _serial = serial_terminal_test();
    let workspace = tempfile::tempdir().unwrap();
    let storage = tempfile::tempdir().unwrap();
    std::fs::set_permissions(storage.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let root = SessionStateRoot::open(storage.path()).unwrap();
    let attachment = workspace.path().join("attachment.png");
    image::DynamicImage::new_rgb8(2, 2)
        .save(&attachment)
        .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    listener.set_nonblocking(true).unwrap();
    let requests = Arc::new(Mutex::new(Vec::<serde_json::Value>::new()));
    let captured = Arc::clone(&requests);
    let server = thread::spawn(move || {
        for marker in ["FILE_FIRST_DONE", "FILE_REWOUND_DONE"] {
            let deadline = Instant::now() + Duration::from_secs(15);
            let mut stream = loop {
                match listener.accept() {
                    Ok((stream, _)) => break stream,
                    Err(error)
                        if error.kind() == io::ErrorKind::WouldBlock
                            && Instant::now() < deadline =>
                    {
                        thread::sleep(Duration::from_millis(10))
                    }
                    Err(error) => panic!("file resubmission request missing: {error}"),
                }
            };
            stream.set_nonblocking(false).unwrap();
            let request = read_request(&mut stream);
            captured
                .lock()
                .unwrap()
                .push(serde_json::from_str(request.split("\r\n\r\n").nth(1).unwrap()).unwrap());
            let response = text_stream(marker);
            write!(stream, "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{response}", response.len()).unwrap();
        }
    });
    let (mut child, mut terminal) = spawn_terminal_in(
        &[&format!("HARNESS_BASE_URL=http://{address}")],
        &[
            "--session-state-root",
            storage.path().to_str().unwrap(),
            "--permission-mode",
            "accept-edits",
        ],
        false,
        Some(workspace.path()),
    );
    read_command_ready(&mut terminal, "accept edits on");
    terminal.write_all(b"inspect @attachment.png\r").unwrap();
    read_command_ready(&mut terminal, "FILE_FIRST_DONE");
    terminal.write_all(b"/stats\r").unwrap();
    read_command_ready(&mut terminal, "messages: 1 user · 1 assistant/tool");
    let saved = SessionStore::list_in(workspace.path(), &root, 10)
        .unwrap()
        .remove(0);
    let (_, history) = SessionStore::resume_in(workspace.path(), saved.id, &root, true).unwrap();
    assert_eq!(
        history[0].local_prompt.as_deref(),
        Some("inspect @attachment.png")
    );
    assert_eq!(history[0].local_image_count, Some(0));
    assert_eq!(
        history[0].local_permission_mode,
        Some(PermissionMode::AcceptEdits)
    );
    image::DynamicImage::new_rgb8(3, 2)
        .save(&attachment)
        .unwrap();
    terminal.write_all(b"\x1b[27;2u").unwrap();
    read_command_ready(&mut terminal, "default mode");
    terminal
        .write_all(b"/rewind conversation:0 --confirm\r")
        .unwrap();
    let restored = read_command_ready(&mut terminal, "Restored message draft");
    assert!(restored.contains("inspect @attachment.png"), "{restored}");
    read_available(&mut terminal, Duration::from_millis(200));
    assert_eq!(
        requests.lock().unwrap().len(),
        1,
        "rewind must not auto-submit"
    );
    terminal.write_all(b" again\r").unwrap();
    read_command_ready(&mut terminal, "FILE_REWOUND_DONE");
    exit_with_slash(&mut child, &mut terminal);
    server.join().unwrap();
    let requests = requests.lock().unwrap();
    assert_eq!(requests.len(), 2);
    for (index, request) in requests.iter().enumerate() {
        assert!(
            request["system"]
                .to_string()
                .contains("Mode: accept-edits.")
        );
        let messages = request["messages"].as_array().unwrap();
        assert_eq!(messages.len(), 1, "rewind should drop the previous answer");
        let images = messages[0]["content"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|block| block["type"] == "image")
            .collect::<Vec<_>>();
        assert_eq!(
            images.len(),
            1,
            "file images must not also become clipboard images"
        );
        let image = image::load_from_memory(
            &BASE64
                .decode(images[0]["source"]["data"].as_str().unwrap())
                .unwrap(),
        )
        .unwrap();
        assert_eq!(
            image.width(),
            2 + index as u32,
            "file must be read again after rewind"
        );
        assert!(messages[0].get("local_prompt").is_none());
        assert!(messages[0].get("permission_mode").is_none());
    }
}

#[test]
fn question_preview_pages_without_moving_choice_rows() {
    let _serial = serial_terminal_test();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let preview = (0..40)
        .map(|index| format!("    preview-line-{index:02}\n"))
        .collect::<String>();
    let question = serde_json::json!({
        "questions":[{"question":"Compare these previews?", "header":"Preview", "options":[
            {"label":"Long", "description":"Long preview", "preview":preview},
            {"label":"Short", "description":"Short detail"}
        ]}]
    });
    let response = ask_user_question_input_stream(question);
    let server = thread::spawn(move || {
        for body in [response, text_stream("PREVIEW_DONE")] {
            let (mut stream, _) = listener.accept().unwrap();
            read_request(&mut stream);
            write!(stream, "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len()).unwrap();
        }
    });
    let (mut child, mut terminal) =
        spawn_terminal(&[&format!("HARNESS_BASE_URL=http://{address}")]);
    read_command_ready(&mut terminal, "? for shortcuts");
    terminal.write_all(b"show previews\r").unwrap();
    let mut screen = vt100::Parser::new(30, 100, 0);
    screen.process(read_until(&mut terminal, "preview-line-00", Duration::from_secs(5)).as_bytes());
    screen.process(read_available(&mut terminal, Duration::from_millis(100)).as_bytes());
    let row = |screen: &vt100::Parser| {
        screen
            .screen()
            .rows(0, 100)
            .position(|line| line.contains("1. Long"))
            .unwrap()
    };
    let first_row = row(&screen);
    assert!(screen.screen().contents().contains("    preview-line-00"));
    terminal.write_all(b"\x1b[B").unwrap();
    screen.process(read_until(&mut terminal, "Short detail", Duration::from_secs(3)).as_bytes());
    assert_eq!(
        row(&screen),
        first_row,
        "different detail lengths must not move choices"
    );
    terminal.write_all(b"\x1b[A").unwrap();
    screen.process(read_until(&mut terminal, "preview-line-00", Duration::from_secs(3)).as_bytes());
    terminal.write_all(b"\x1b[6~\x1b[6~\x1b[6~").unwrap();
    screen.process(read_until(&mut terminal, "preview-line-39", Duration::from_secs(3)).as_bytes());
    assert_eq!(row(&screen), first_row);
    assert!(screen.screen().contents().contains("    preview-line-39"));
    terminal.write_all(b"\r").unwrap();
    read_command_ready(&mut terminal, "PREVIEW_DONE");
    exit_with_slash(&mut child, &mut terminal);
    server.join().unwrap();
}

#[test]
fn invalid_session_commands_keep_the_current_conversation_usable() {
    use open_agent_harness::{
        session::{SessionStateRoot, SessionStore},
        types::Message,
    };
    let _serial = serial_terminal_test();
    let workspace = tempfile::tempdir().unwrap();
    let storage = tempfile::tempdir().unwrap();
    std::fs::set_permissions(storage.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let root = SessionStateRoot::open(storage.path()).unwrap();
    let saved = SessionStore::create_in(workspace.path(), &root, true).unwrap();
    let history = vec![Message::user_text("Keep this history")];
    saved.append(&history).unwrap();
    let (mut child, mut terminal) = spawn_terminal_in(
        &[],
        &[
            "--session-state-root",
            storage.path().to_str().unwrap(),
            "--resume",
            &saved.id.to_string(),
        ],
        false,
        Some(workspace.path()),
    );
    read_command_ready(&mut terminal, "? for shortcuts");
    terminal
        .write_all(b"/resume missing-conversation\r")
        .unwrap();
    read_command_ready(&mut terminal, "Resume failed");
    let broken = saved.start_new_after_clear().unwrap();
    let path = std::fs::read_dir(storage.path().join("projects"))
        .unwrap()
        .map(|entry| entry.unwrap().path().join(format!("{}.jsonl", broken.id)))
        .find(|path| path.is_file())
        .unwrap();
    std::fs::write(&path, b"invalid terminated json\n").unwrap();
    terminal
        .write_all(format!("/resume {}\r", broken.id).as_bytes())
        .unwrap();
    read_command_ready(&mut terminal, "Resume failed");
    terminal
        .write_all(format!("\x1b[200~/branch {}\x1b[201~\r", "x".repeat(600)).as_bytes())
        .unwrap();
    read_command_ready(&mut terminal, "Branch failed");
    terminal.write_all(b"/stats\r").unwrap();
    let stats = read_command_ready(&mut terminal, "messages: 1 user · 0 assistant/tool");
    assert!(stats.contains(&saved.id.to_string()), "{stats}");
    assert_eq!(saved.load_history().unwrap(), history);
    assert_eq!(std::fs::read(path).unwrap(), b"invalid terminated json\n");
    exit_with_slash(&mut child, &mut terminal);
}

#[test]
fn resume_discovery_uses_the_session_directory_and_restores_each_saved_cwd() {
    use open_agent_harness::{
        session::{SessionStateRoot, SessionStore},
        types::Message,
    };
    let _serial = serial_terminal_test();
    let workspace = tempfile::tempdir().unwrap();
    let cwd = std::fs::canonicalize(workspace.path()).unwrap();
    assert!(
        Command::new("git")
            .args(["init", "-q"])
            .current_dir(&cwd)
            .status()
            .unwrap()
            .success()
    );
    let nested = cwd.join("nested");
    std::fs::create_dir(&nested).unwrap();
    let storage = tempfile::tempdir().unwrap();
    std::fs::set_permissions(storage.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let root = SessionStateRoot::open(storage.path()).unwrap();
    let nested_session = SessionStore::create_in(&cwd, &root, true).unwrap();
    nested_session
        .append(&[Message::user_text("Nested session prompt")])
        .unwrap();
    nested_session
        .record_current_cwd_transition(&nested, &cwd)
        .unwrap();
    nested_session.rename("Nested cwd fixture").unwrap();
    let launch_session = SessionStore::create_in(&cwd, &root, true).unwrap();
    launch_session
        .append(&[Message::user_text("Launch session prompt")])
        .unwrap();
    let missing = cwd.join("removed-cwd");
    std::fs::create_dir(&missing).unwrap();
    let missing_session = SessionStore::create_in(&cwd, &root, true).unwrap();
    missing_session
        .append(&[Message::user_text("Missing cwd prompt")])
        .unwrap();
    missing_session
        .record_current_cwd_transition(&missing, &cwd)
        .unwrap();
    std::fs::remove_dir(missing).unwrap();
    let (mut child, mut terminal) = spawn_terminal_in(
        &[],
        &[
            "--session-state-root",
            storage.path().to_str().unwrap(),
            "--resume",
            &nested_session.id.to_string(),
        ],
        false,
        Some(&cwd),
    );
    read_command_ready(&mut terminal, "? for shortcuts");
    terminal.write_all(b"/resume\r").unwrap();
    read_until(
        &mut terminal,
        "(current) Nested cwd fixture",
        Duration::from_secs(5),
    );
    terminal.write_all(b"\x1b").unwrap();
    read_command_ready(&mut terminal, "? for shortcuts");
    for (session, expected_cwd) in [(&launch_session, &cwd), (&nested_session, &nested)] {
        terminal
            .write_all(format!("/resume {}\r", session.id).as_bytes())
            .unwrap();
        read_command_ready(&mut terminal, &format!("Resumed session {}", session.id));
        terminal.write_all(b"/status\r").unwrap();
        read_command_ready(
            &mut terminal,
            &format!("  cwd: {}\r\n", expected_cwd.display()),
        );
    }
    terminal
        .write_all(format!("/resume {}\r", missing_session.id).as_bytes())
        .unwrap();
    read_command_ready(&mut terminal, "Resume failed");
    terminal.write_all(b"/status\r").unwrap();
    let status = read_command_ready(&mut terminal, &format!("  cwd: {}\r\n", nested.display()));
    assert!(status.contains(&nested_session.id.to_string()), "{status}");
    assert_eq!(nested_session.load_history().unwrap().len(), 1);
    assert_eq!(launch_session.load_history().unwrap().len(), 1);
    exit_with_slash(&mut child, &mut terminal);
}

#[test]
fn token_display_smooths_a_received_batch_and_finishes_with_reported_usage() {
    use serde_json::{Value, json};
    let _serial = serial_terminal_test();
    for fullscreen in [false, true] {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let (release, gate) = mpsc::channel();
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            read_request(&mut stream);
            write!(
                stream,
                "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\nconnection: close\r\n\r\n"
            )
            .unwrap();
            let send = |stream: &mut std::net::TcpStream, events: Vec<Value>| {
                for event in events {
                    write!(stream, "data: {event}\n\n").unwrap();
                }
                stream.flush().unwrap();
            };
            send(
                &mut stream,
                vec![
                    json!({"type":"message_start","message":{"type":"message","role":"assistant","id":"smooth","content":[],"usage":{"input_tokens":10,"output_tokens":0}}}),
                    json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}),
                    json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"abcdefghijabcdefghij"}}),
                ],
            );
            gate.recv_timeout(Duration::from_secs(8)).unwrap();
            send(
                &mut stream,
                vec![
                    json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":" more streamed text"}}),
                    json!({"type":"content_block_stop","index":0}),
                    json!({"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":77}}),
                    json!({"type":"message_stop"}),
                ],
            );
        });
        let (mut child, mut terminal) =
            spawn_terminal(&[&format!("HARNESS_BASE_URL=http://{address}")]);
        let mut screen = vt100::Parser::new(30, 100, 0);
        screen.process(read_command_ready(&mut terminal, "? for shortcuts").as_bytes());
        if fullscreen {
            terminal.write_all(b"/tui fullscreen\r").unwrap();
            screen.process(read_command_ready(&mut terminal, "TUI mode: fullscreen").as_bytes());
        }
        terminal.write_all(b"smooth the received batch\r").unwrap();
        let output = read_until(&mut terminal, "↓ 5 tokens", Duration::from_secs(5));
        let mut after = 0;
        for token in 1..=5 {
            let needle = format!("↓ {token} tokens");
            let index = output[after..].find(&needle).unwrap_or_else(|| {
                panic!("missing intermediate count {token}, fullscreen={fullscreen}: {output}")
            });
            after += index + needle.len();
        }
        screen.process(output.as_bytes());
        assert!(screen.screen().contents().contains("↓ 5 tokens"));
        let quiet = read_available(&mut terminal, Duration::from_millis(400));
        let counts = quiet
            .split("↓ ")
            .skip(1)
            .map(|rest| {
                rest.split_whitespace()
                    .next()
                    .unwrap()
                    .parse::<u64>()
                    .unwrap()
            })
            .collect::<Vec<_>>();
        assert!(
            counts.len() >= 2 && counts.iter().all(|count| *count == 5),
            "waiting must not invent tokens: {quiet}"
        );
        release.send(()).unwrap();
        read_command_ready(&mut terminal, "↓ 77 tokens");
        exit_with_slash(&mut child, &mut terminal);
        server.join().unwrap();
    }
}

#[test]
fn live_output_counts_reasoning_and_tool_arguments_and_survives_every_phase() {
    use serde_json::{Value, json};
    let _serial = serial_terminal_test();
    for fullscreen in [false, true] {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let (advance, gate) = mpsc::channel();
        let server = thread::spawn(move || {
            let send = |stream: &mut std::net::TcpStream, events: Vec<Value>| {
                for event in events {
                    write!(stream, "data: {event}\n\n").unwrap();
                }
                stream.flush().unwrap();
            };
            let (mut stream, _) = listener.accept().unwrap();
            read_request(&mut stream);
            write!(
                stream,
                "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\nconnection: close\r\n\r\n"
            )
            .unwrap();
            send(
                &mut stream,
                vec![
                    json!({"type":"message_start","message":{"type":"message","role":"assistant","id":"count-tool","content":[],"usage":{"input_tokens":30,"output_tokens":1}}}),
                    json!({"type":"content_block_start","index":0,"content_block":{"type":"thinking","thinking":""}}),
                    json!({"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":"r".repeat(80)}}),
                ],
            );
            gate.recv_timeout(Duration::from_secs(8)).unwrap();
            send(
                &mut stream,
                vec![
                    json!({"type":"content_block_delta","index":0,"delta":{"type":"signature_delta","signature":"opaque-signature-must-not-count".repeat(30)}}),
                    json!({"type":"content_block_stop","index":0}),
                    json!({"type":"content_block_start","index":1,"content_block":{"type":"tool_use","id":"count-bash","name":"Bash","input":{}}}),
                    json!({"type":"content_block_delta","index":1,"delta":{"type":"input_json_delta","partial_json":format!("{{\"command\":\"sleep 0.3; printf LIVE_TOOL_DONE\",\"description\":\"{}", "x".repeat(80))}}),
                ],
            );
            gate.recv_timeout(Duration::from_secs(8)).unwrap();
            send(
                &mut stream,
                vec![
                    json!({"type":"content_block_delta","index":1,"delta":{"type":"input_json_delta","partial_json":format!("{}\"}}", "x".repeat(80))}}),
                ],
            );
            gate.recv_timeout(Duration::from_secs(8)).unwrap();
            send(
                &mut stream,
                vec![
                    json!({"type":"content_block_stop","index":1}),
                    json!({"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":900}}),
                    json!({"type":"message_stop"}),
                ],
            );
            drop(stream);
            let (mut stream, _) = listener.accept().unwrap();
            let request = read_request(&mut stream);
            assert!(request.contains("LIVE_TOOL_DONE"));
            write!(
                stream,
                "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\nconnection: close\r\n\r\n"
            )
            .unwrap();
            send(
                &mut stream,
                vec![
                    json!({"type":"message_start","message":{"type":"message","role":"assistant","id":"count-text","content":[],"usage":{"input_tokens":50,"output_tokens":0}}}),
                    json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}),
                    json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"VISIBLE1234"}}),
                ],
            );
            gate.recv_timeout(Duration::from_secs(8)).unwrap();
            for index in 0..6 {
                send(
                    &mut stream,
                    vec![
                        json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":format!(" piece{index}")}}),
                    ],
                );
                gate.recv_timeout(Duration::from_secs(8)).unwrap();
            }
            send(
                &mut stream,
                vec![
                    json!({"type":"content_block_stop","index":0}),
                    json!({"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":17}}),
                    json!({"type":"message_stop"}),
                ],
            );
        });
        let (mut child, mut terminal) = spawn_terminal_with_args(
            &[&format!("HARNESS_BASE_URL=http://{address}")],
            &["--permission-mode", "bypass-permissions"],
        );
        let mut screen = vt100::Parser::new(30, 100, 0);
        screen.process(read_command_ready(&mut terminal, "bypass permissions on").as_bytes());
        if fullscreen {
            terminal.write_all(b"/tui fullscreen\r").unwrap();
            screen.process(read_command_ready(&mut terminal, "TUI mode: fullscreen").as_bytes());
        }
        terminal.write_all(b"count all generated output\r").unwrap();
        let first = read_until(&mut terminal, "↓ 21 tokens", Duration::from_secs(5));
        assert!(
            !first.contains(&"r".repeat(40)),
            "private reasoning leaked into terminal"
        );
        screen.process(first.as_bytes());
        let count = |screen: &vt100::Parser| {
            let visible = screen.screen().contents();
            let values = visible
                .lines()
                .filter_map(|line| {
                    line.split_once("↓ ").map(|(_, rest)| {
                        rest.split_whitespace()
                            .next()
                            .unwrap()
                            .parse::<u64>()
                            .unwrap()
                    })
                })
                .collect::<Vec<_>>();
            assert_eq!(
                values.len(),
                1,
                "one continuous status row required: {visible}"
            );
            values[0]
        };
        assert_eq!(count(&screen), 21);
        advance.send(()).unwrap();
        screen.process(read_available(&mut terminal, Duration::from_millis(350)).as_bytes());
        let partial = count(&screen);
        assert!(
            partial > 21 && partial < 100,
            "arguments missing or signature counted: {partial}"
        );
        advance.send(()).unwrap();
        screen.process(read_available(&mut terminal, Duration::from_millis(350)).as_bytes());
        assert!(
            count(&screen) > partial,
            "tool argument deltas must update output count"
        );
        advance.send(()).unwrap();
        screen.process(
            read_until(&mut terminal, "Running 1 tool", Duration::from_secs(5)).as_bytes(),
        );
        assert_eq!(
            count(&screen),
            900,
            "provider usage must reconcile before tool execution"
        );
        screen.process(read_until(&mut terminal, "VISIBLE1234", Duration::from_secs(5)).as_bytes());
        assert!(count(&screen) >= 900, "text redraw removed the status row");
        let quiet = read_available(&mut terminal, Duration::from_millis(450));
        screen.process(quiet.as_bytes());
        assert_eq!(
            count(&screen),
            903,
            "completed requests must accumulate with current output"
        );
        assert!(
            quiet.matches("tokens").count() >= 2,
            "clock stopped during a quiet stream"
        );
        terminal.write_all(b"\x0f").unwrap();
        screen.process(
            read_until(&mut terminal, "transcript all", Duration::from_secs(3)).as_bytes(),
        );
        let modal = read_available(&mut terminal, Duration::from_millis(250));
        screen.process(modal.as_bytes());
        assert!(
            !modal.contains("Continuing"),
            "background clock repainted over the transcript"
        );
        terminal.write_all(b"\x0f").unwrap();
        screen.process(
            read_until(&mut terminal, "esc to interrupt", Duration::from_secs(3)).as_bytes(),
        );
        screen.process(read_available(&mut terminal, Duration::from_millis(250)).as_bytes());
        assert_eq!(count(&screen), 903, "modal return lost live progress");
        for index in 0..6 {
            advance.send(()).unwrap();
            screen.process(
                read_until(
                    &mut terminal,
                    &format!("piece{index}"),
                    Duration::from_secs(3),
                )
                .as_bytes(),
            );
            assert!(
                count(&screen) >= 903,
                "status missing immediately after a text delta"
            );
        }
        advance.send(()).unwrap();
        read_command_ready(&mut terminal, "↓ 917 tokens");
        exit_with_slash(&mut child, &mut terminal);
        server.join().unwrap();
    }
}

#[test]
fn streamed_response_reflows_in_place_and_reconciles_exact_output_usage() {
    let _serial = serial_terminal_test();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let (release_stream, wait_for_release) = mpsc::channel();
    let server = thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let _ = read_request(&mut stream);
        let events = [
            serde_json::json!({"type":"message_start","message":{
                "type":"message","role":"assistant","id":"live-token-turn","content":[],
                "usage":{"input_tokens":11,"output_tokens":0}
            }}),
            serde_json::json!({"type":"content_block_start","index":0,"content_block":{
                "type":"text","text":""
            }}),
            serde_json::json!({"type":"content_block_delta","index":0,"delta":{
                "type":"text_delta","text":"LIVE1234"
            }}),
            serde_json::json!({"type":"content_block_delta","index":0,"delta":{
                "type":"text_delta","text":"_TOKEN_COUNT_OK!"
            }}),
            serde_json::json!({"type":"content_block_stop","index":0}),
            serde_json::json!({"type":"message_delta","delta":{"stop_reason":"end_turn"},
                "usage":{"output_tokens":7}
            }),
            serde_json::json!({"type":"message_stop"}),
        ]
        .into_iter()
        .map(|value| format!("data: {value}\n\n"))
        .collect::<Vec<_>>();
        let content_length = events.iter().map(String::len).sum::<usize>();
        write!(
            stream,
            "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: {content_length}\r\nconnection: close\r\n\r\n"
        )
        .unwrap();
        for (index, event) in events.iter().enumerate() {
            stream.write_all(event.as_bytes()).unwrap();
            stream.flush().unwrap();
            if index == 2 || index == 3 {
                wait_for_release
                    .recv_timeout(Duration::from_secs(5))
                    .unwrap();
            }
        }
    });
    let base_url = format!("HARNESS_BASE_URL=http://{address}");
    let (mut child, mut terminal) = spawn_terminal(&[&base_url, "NO_COLOR="]);
    let mut output = read_until(&mut terminal, "? for shortcuts", Duration::from_secs(5));
    wait_for_raw_mode(&terminal, Duration::from_secs(2));

    terminal.write_all(b"count live tokens\r").unwrap();
    output.push_str(&read_until(
        &mut terminal,
        "esc to interrupt",
        Duration::from_secs(3),
    ));
    assert!(output.contains("esc to interrupt"), "{output}");
    if !output.contains("LIVE1234") {
        output.push_str(&read_until(
            &mut terminal,
            "LIVE1234",
            Duration::from_secs(3),
        ));
    }
    assert!(output.contains("LIVE1234"), "{output}");
    assert!(!output.contains("_TOKEN_COUNT_OK!"), "{output}");
    let quiet = read_available(&mut terminal, Duration::from_millis(700));
    assert!(!quiet.contains("LIVE1234"), "{quiet}");
    assert!(
        quiet.matches("Working").count() >= 2,
        "live progress did not update: {quiet}"
    );
    assert!(
        quiet.contains("↓ 2 tokens"),
        "token count was hidden during a short ordinary turn: {quiet}"
    );
    output.push_str(&quiet);
    let mut active_screen = vt100::Parser::new(30, 100, 0);
    active_screen.process(output.as_bytes());
    let row = active_screen
        .screen()
        .rows(0, 100)
        .position(|row| row.contains("Working") && row.contains("↓ 2 tokens"))
        .expect("live status must occupy a visible row") as u16;
    for column in 0..100 {
        let cell = active_screen.screen().cell(row, column).unwrap();
        if matches!(cell.contents().as_str(), "W" | "↓") {
            assert_eq!(
                cell.fgcolor(),
                vt100::Color::Idx(12),
                "live status is not blue"
            );
        }
    }
    let mut live_capture = vt_screen::Screen::new(100, 30);
    live_capture.feed(&output);
    live_capture.capture("live-token-blue");
    release_stream.send(()).unwrap();
    output.push_str(&read_until(
        &mut terminal,
        "_TOKEN_COUNT_OK!",
        Duration::from_secs(5),
    ));
    if !output.contains("↓ 6 tokens") {
        output.push_str(&read_until(
            &mut terminal,
            "↓ 6 tokens",
            Duration::from_secs(3),
        ));
    }
    assert!(
        !output.contains("↓ 7 tokens"),
        "usage arrived before the stream finished"
    );
    release_stream.send(()).unwrap();
    if !output.contains("↓ 7 tokens") {
        output.push_str(&read_until(
            &mut terminal,
            "↓ 7 tokens",
            Duration::from_secs(3),
        ));
    }
    assert!(output.matches("LIVE1234").count() <= 3, "{output}");
    assert!(output.matches("_TOKEN_COUNT_OK!").count() <= 2, "{output}");
    assert!(output.contains("LIVE1234_TOKEN_COUNT_OK!"), "{output}");
    let mut screen = vt_screen::Screen::new(100, 30);
    screen.feed(&output);
    let rendered = screen.text();
    screen.capture("completed-stream");
    assert_eq!(
        rendered.matches("LIVE1234_TOKEN_COUNT_OK!").count(),
        1,
        "{rendered}"
    );
    assert!(
        !rendered.contains("Working"),
        "transient progress leaked into scrollback: {rendered}"
    );
    assert!(output.contains("↓ 7 tokens"), "{output}");
    assert!(output.contains("? for shortcuts"), "{output}");
    assert!(child.try_wait().unwrap().is_none());

    wait_for_raw_mode(&terminal, Duration::from_secs(2));
    terminal.write_all(b"/clear\r").unwrap();
    let cleared = read_command_ready(&mut terminal, "Conversation cleared");
    let mut cleared_screen = vt100::Parser::new(30, 100, 0);
    cleared_screen.process(output.as_bytes());
    cleared_screen.process(cleared.as_bytes());
    let visible = cleared_screen.screen().contents();
    assert!(
        !visible.contains("↓ 7 tokens"),
        "previous turn usage leaked into a new conversation: {visible}"
    );
    exit_with_slash(&mut child, &mut terminal);
    server.join().unwrap();
}

#[test]
fn streamed_markdown_is_rendered_during_the_conversation() {
    let _serial = serial_terminal_test();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let server = thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let _ = read_request(&mut stream);
        let response = text_stream("**MARKDOWN_BOLD**\n\n- `inline_code`\n- second item");
        write!(
            stream,
            "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
            response.len(),
            response
        )
        .unwrap();
    });
    let base_url = format!("HARNESS_BASE_URL=http://{address}");
    let (mut child, mut terminal) = spawn_terminal(&[&base_url]);
    let _ = read_until(&mut terminal, "? for shortcuts", Duration::from_secs(5));

    terminal.write_all(b"render markdown\r").unwrap();
    let mut output = read_until(&mut terminal, "inline_code", Duration::from_secs(5));
    if !output.contains("? for shortcuts") {
        output.push_str(&read_until(
            &mut terminal,
            "? for shortcuts",
            Duration::from_secs(3),
        ));
    }
    assert!(output.contains("MARKDOWN_BOLD"), "{output:?}");
    assert!(output.contains("inline_code"), "{output:?}");
    assert!(!output.contains("**MARKDOWN_BOLD**"), "{output:?}");
    assert!(!output.contains("`inline_code`"), "{output:?}");
    assert!(output.contains("- inline_code"), "{output:?}");
    assert!(child.try_wait().unwrap().is_none());

    exit_with_slash(&mut child, &mut terminal);
    server.join().unwrap();
}

#[test]
fn streamed_response_wraps_inside_the_message_gutter_across_deltas() {
    let _serial = serial_terminal_test();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let server = thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let _ = read_request(&mut stream);
        let events = [
            serde_json::json!({"type":"message_start","message":{
                "type":"message","role":"assistant","id":"wrapped-turn","content":[],
                "usage":{"input_tokens":3,"output_tokens":0}
            }}),
            serde_json::json!({"type":"content_block_start","index":0,"content_block":{
                "type":"text","text":""
            }}),
            serde_json::json!({"type":"content_block_delta","index":0,"delta":{
                "type":"text_delta","text":"xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"
            }}),
            serde_json::json!({"type":"content_block_delta","index":0,"delta":{
                "type":"text_delta","text":"xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxTAIL"
            }}),
            serde_json::json!({"type":"content_block_stop","index":0}),
            serde_json::json!({"type":"message_delta","delta":{"stop_reason":"end_turn"},
                "usage":{"output_tokens":5}
            }),
            serde_json::json!({"type":"message_stop"}),
        ]
        .into_iter()
        .map(|value| format!("data: {value}\n\n"))
        .collect::<Vec<_>>();
        let content_length = events.iter().map(String::len).sum::<usize>();
        write!(
            stream,
            "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: {content_length}\r\nconnection: close\r\n\r\n"
        )
        .unwrap();
        for event in events {
            stream.write_all(event.as_bytes()).unwrap();
            stream.flush().unwrap();
        }
    });
    let base_url = format!("HARNESS_BASE_URL=http://{address}");
    let (mut child, mut terminal) = spawn_terminal(&[&base_url]);
    let _ = read_until(&mut terminal, "? for shortcuts", Duration::from_secs(5));
    set_terminal_size(&terminal, 160, 60);
    let _ = read_until(&mut terminal, "? for shortcuts", Duration::from_secs(3));

    terminal.write_all(b"wrap streamed response\r").unwrap();
    let mut output = read_until(&mut terminal, "TAIL", Duration::from_secs(5));
    if !output.contains("\r\n  TAIL") {
        output.push_str(&read_available(&mut terminal, Duration::from_millis(300)));
    }
    let wrap_marker = format!("{}\r\n  TAIL", "x".repeat(77));
    let marker_start = output
        .find(&wrap_marker)
        .unwrap_or_else(|| panic!("{output}"));
    assert_no_bare_line_feeds(
        &output.as_bytes()[marker_start..marker_start.saturating_add(wrap_marker.len())],
    );
    assert!(child.try_wait().unwrap().is_none());

    exit_with_slash(&mut child, &mut terminal);
    server.join().unwrap();
}

#[test]
fn empty_refusal_stream_is_rendered_instead_of_disappearing() {
    let _serial = serial_terminal_test();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let server = thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let _ = read_request(&mut stream);
        let response = empty_refusal_stream();
        write!(
            stream,
            "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
            response.len(),
            response
        )
        .unwrap();
    });
    let base_url = format!("HARNESS_BASE_URL=http://{address}");
    let (mut child, mut terminal) = spawn_terminal(&[&base_url]);
    let _ = read_until(&mut terminal, "? for shortcuts", Duration::from_secs(5));

    terminal.write_all(b"trigger refusal\r").unwrap();
    let failure = read_until(&mut terminal, "stop_reason=refusal", Duration::from_secs(5));
    assert!(failure.contains("Error:"), "{failure}");
    assert!(failure.contains("没有返回可显示"), "{failure}");
    let idle = if failure.contains("? for shortcuts") {
        failure
    } else {
        read_until(&mut terminal, "? for shortcuts", Duration::from_secs(3))
    };
    assert!(idle.contains("? for shortcuts"), "{idle}");
    assert!(child.try_wait().unwrap().is_none());

    exit_with_slash(&mut child, &mut terminal);
    server.join().unwrap();
}

#[test]
fn composer_handles_mode_help_and_slash_exit() {
    let _serial = serial_terminal_test();
    let (mut child, mut terminal) = spawn_terminal(&[]);
    let mut output = read_until(&mut terminal, "? for shortcuts", Duration::from_secs(5));
    assert!(output.contains("open-agent-harness"));
    assert!(output.contains("default"));

    terminal.write_all(b"XYZ").unwrap();
    output.push_str(&read_until(&mut terminal, "XYZ", Duration::from_secs(3)));
    terminal.write_all(b"\x7f").unwrap();
    let redraw = read_until(&mut terminal, "XY", Duration::from_secs(3));
    assert_no_bare_line_feeds(redraw.as_bytes());
    output.push_str(&redraw);

    set_terminal_size(&terminal, 40, 8);
    let resized = read_until(&mut terminal, "? for shortcuts", Duration::from_secs(3));
    assert!(
        !resized.contains("\x1b[2J"),
        "resize must not clear the committed transcript"
    );
    assert!(resized.contains("XY"));
    assert_no_bare_line_feeds(resized.as_bytes());
    output.push_str(&resized);
    set_terminal_size(&terminal, 100, 30);
    output.push_str(&read_until(
        &mut terminal,
        "? for shortcuts",
        Duration::from_secs(3),
    ));

    terminal.write_all(b"\x1b[Z").unwrap();
    output.push_str(&read_until(
        &mut terminal,
        "accept edits mode",
        Duration::from_secs(3),
    ));
    terminal
        .write_all(b"\x1b[200~first line\nsecond line\x1b[201~")
        .unwrap();
    output.push_str(&read_until(
        &mut terminal,
        "second line",
        Duration::from_secs(3),
    ));
    terminal.write_all(b"\x03").unwrap();
    output.push_str(&read_until(
        &mut terminal,
        "Input cleared",
        Duration::from_secs(3),
    ));
    terminal.write_all(b"/help\r").unwrap();
    let help = read_until(&mut terminal, "Available commands:", Duration::from_secs(3));
    let composer_ready = help.contains("accept edits on (shift+tab to cycle)");
    output.push_str(&help);
    if !composer_ready {
        output.push_str(&read_until(
            &mut terminal,
            "accept edits on (shift+tab to cycle)",
            Duration::from_secs(3),
        ));
    }
    exit_with_slash(&mut child, &mut terminal);
    assert!(output.contains("accept edits"));
}

#[test]
fn shortcut_help_permission_changes_and_timed_double_exit_are_real() {
    let _serial = serial_terminal_test();
    let (mut child, mut terminal) = spawn_terminal(&[]);
    read_command_ready(&mut terminal, "? for shortcuts");
    terminal.write_all(b"?").unwrap();
    read_until(&mut terminal, "Keyboard shortcuts", Duration::from_secs(3));
    terminal.write_all(b"\x1b").unwrap();
    read_until(&mut terminal, "? for shortcuts", Duration::from_secs(3));
    terminal.write_all(b"\x1b[Z").unwrap();
    read_until(&mut terminal, "accept edits mode", Duration::from_secs(3));
    terminal.write_all(b"\x1b[Z").unwrap();
    read_until(&mut terminal, "plan mode", Duration::from_secs(3));
    terminal.write_all(b"\x1b[27;2u").unwrap();
    read_until(&mut terminal, "default mode", Duration::from_secs(3));
    terminal.write_all(b"/status\r").unwrap();
    let status = read_command_ready(&mut terminal, "permission: default");
    assert!(status.contains("default"), "{status}");
    terminal.write_all(b"\x03").unwrap();
    read_until(&mut terminal, "Press Ctrl-C again", Duration::from_secs(3));
    thread::sleep(Duration::from_millis(900));
    assert!(child.try_wait().unwrap().is_none());
    terminal.write_all(b"\x03").unwrap();
    read_until(&mut terminal, "Press Ctrl-C again", Duration::from_secs(3));
    assert!(child.try_wait().unwrap().is_none());
    terminal.write_all(b"\x03").unwrap();
    assert!(wait_for_exit(&mut child, Some(&mut terminal), Duration::from_secs(3)).success());
}

#[test]
fn authorized_bypass_can_be_reentered_after_leaving_it() {
    let _serial = serial_terminal_test();
    for args in [
        vec!["--dangerously-skip-permissions"],
        vec!["--permission-mode", "bypassPermissions"],
        vec![
            "--settings",
            r#"{"permissions":{"defaultMode":"bypassPermissions"}}"#,
        ],
    ] {
        let (mut child, mut terminal) = spawn_terminal_with_args(&[], &args);
        read_until(
            &mut terminal,
            "bypass permissions on",
            Duration::from_secs(5),
        );
        wait_for_raw_mode(&terminal, Duration::from_secs(2));
        for expected in [
            "default mode",
            "accept edits mode",
            "plan mode",
            "bypass permissions mode",
        ] {
            terminal.write_all(b"\x1b[Z").unwrap();
            read_until(&mut terminal, expected, Duration::from_secs(3));
        }
        terminal.write_all(b"/status\r").unwrap();
        read_until(
            &mut terminal,
            "permission: bypassPermissions",
            Duration::from_secs(3),
        );
        exit_with_slash(&mut child, &mut terminal);
    }
}

#[test]
fn optional_bypass_starts_normal_then_runs_a_tool_without_confirmation() {
    let _serial = serial_terminal_test();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    listener.set_nonblocking(true).unwrap();
    let server = thread::spawn(move || {
        for (index, response) in [
            single_tool_stream("bypass-fixture", "printf BYPASS_EXECUTED"),
            text_stream("BYPASS_FLOW_DONE"),
        ]
        .into_iter()
        .enumerate()
        {
            let deadline = Instant::now() + Duration::from_secs(10);
            let mut stream = loop {
                match listener.accept() {
                    Ok((stream, _)) => break stream,
                    Err(error)
                        if error.kind() == io::ErrorKind::WouldBlock
                            && Instant::now() < deadline =>
                    {
                        thread::sleep(Duration::from_millis(10))
                    }
                    Err(error) => panic!("bypass mock request did not arrive: {error}"),
                }
            };
            stream.set_nonblocking(false).unwrap();
            let request = read_request(&mut stream);
            if index == 1 {
                let request: serde_json::Value =
                    serde_json::from_str(request.split("\r\n\r\n").nth(1).unwrap()).unwrap();
                let results = request["messages"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .flat_map(|message| message["content"].as_array().into_iter().flatten())
                    .filter(|block| block["type"] == "tool_result")
                    .collect::<Vec<_>>();
                assert!(
                    results.iter().any(|result| result["is_error"] == false
                        && result["content"]
                            .as_str()
                            .is_some_and(|text| text.contains("BYPASS_EXECUTED"))),
                    "{results:?}"
                );
            }
            write!(stream, "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{response}", response.len()).unwrap();
        }
    });
    let (mut child, mut terminal) = spawn_terminal_with_args(
        &[&format!("HARNESS_BASE_URL=http://{address}")],
        &["--allow-dangerously-skip-permissions"],
    );
    read_command_ready(&mut terminal, "? for shortcuts");
    terminal.write_all(b"/status\r").unwrap();
    read_command_ready(&mut terminal, "permission: default");
    for expected in ["accept edits mode", "plan mode", "bypass permissions mode"] {
        terminal.write_all(b"\x1b[Z").unwrap();
        read_until(&mut terminal, expected, Duration::from_secs(3));
    }
    terminal.write_all(b"run the bypass fixture\r").unwrap();
    let output = read_until(&mut terminal, "BYPASS_FLOW_DONE", Duration::from_secs(8));
    assert!(!output.contains("Do you want to proceed?"), "{output}");
    wait_for_raw_mode(&terminal, Duration::from_secs(2));
    read_available(&mut terminal, Duration::from_millis(150));
    terminal.write_all(b"\x1b[Z").unwrap();
    read_until(&mut terminal, "default mode", Duration::from_secs(3));
    exit_with_slash(&mut child, &mut terminal);
    server.join().unwrap();
}

#[test]
fn a_startup_plan_mode_can_be_changed_by_the_root_terminal() {
    let _serial = serial_terminal_test();
    for key in [b"\x1b[Z".as_slice(), b"\x1b[27;2u".as_slice()] {
        let (mut child, mut terminal) =
            spawn_terminal_with_args(&[], &["--permission-mode", "plan"]);
        read_until(&mut terminal, "plan on", Duration::from_secs(5));
        wait_for_raw_mode(&terminal, Duration::from_secs(2));
        terminal.write_all(key).unwrap();
        read_until(&mut terminal, "default mode", Duration::from_secs(3));
        terminal.write_all(b"/status\r").unwrap();
        let status = read_command_ready(&mut terminal, "permission: default");
        assert!(!status.contains("Mode unchanged"), "{status}");
        exit_with_slash(&mut child, &mut terminal);
    }
}

#[test]
fn plan_approval_owns_the_terminal_and_restores_the_entry_mode() {
    let _serial = serial_terminal_test();
    for (answer, approved, interrupted) in [
        (b"y".as_slice(), true, false),
        (b"n".as_slice(), false, false),
        (b"\x1b".as_slice(), false, false),
        (b"\x03".as_slice(), false, true),
    ] {
        let home = tempfile::tempdir().unwrap();
        let workspace = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        listener.set_nonblocking(true).unwrap();
        let plan = format!("{}END_OF_PLAN", "检查边界并修复，再验证结果。\n".repeat(70));
        let server = thread::spawn(move || {
            let responses = [
                named_tool_stream(
                    "plan-discovery",
                    "ToolSearch",
                    serde_json::json!({"query":"select:EnterPlanMode,ExitPlanMode"}),
                ),
                named_tool_stream("plan-enter", "EnterPlanMode", serde_json::json!({})),
                named_tool_stream(
                    "plan-exit",
                    "ExitPlanMode",
                    serde_json::json!({"plan":plan}),
                ),
                text_stream("PLAN_DIALOG_DONE"),
            ];
            for (index, response) in responses.into_iter().enumerate() {
                let deadline = Instant::now() + Duration::from_secs(10);
                let mut stream = loop {
                    match listener.accept() {
                        Ok((stream, _)) => break stream,
                        Err(error)
                            if error.kind() == io::ErrorKind::WouldBlock
                                && Instant::now() < deadline =>
                        {
                            thread::sleep(Duration::from_millis(10))
                        }
                        Err(error) => panic!("plan mock request did not arrive: {error}"),
                    }
                };
                stream.set_nonblocking(false).unwrap();
                let request = read_request(&mut stream);
                if index == 3 {
                    let body: serde_json::Value =
                        serde_json::from_str(request.split("\r\n\r\n").nth(1).unwrap()).unwrap();
                    let expected = if approved {
                        "Mode: accept-edits."
                    } else {
                        "Mode: plan."
                    };
                    assert!(
                        body["system"].to_string().contains(expected),
                        "{expected} was not applied"
                    );
                }
                write!(stream, "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{response}", response.len()).unwrap();
            }
        });
        let (mut child, mut terminal) = spawn_terminal_in(
            &[
                &format!("HOME={}", home.path().display()),
                &format!("HARNESS_BASE_URL=http://{address}"),
            ],
            &[
                "--settings",
                r#"{"permissions":{"defaultMode":"bypassPermissions"}}"#,
            ],
            false,
            Some(workspace.path()),
        );
        read_until(
            &mut terminal,
            "bypass permissions on",
            Duration::from_secs(5),
        );
        wait_for_raw_mode(&terminal, Duration::from_secs(2));
        for expected in ["default mode", "accept edits mode"] {
            terminal.write_all(b"\x1b[Z").unwrap();
            read_until(&mut terminal, expected, Duration::from_secs(3));
        }
        terminal
            .write_all(b"prepare the implementation plan\r")
            .unwrap();
        let preview = read_until(&mut terminal, "y approve", Duration::from_secs(8));
        assert!(preview.contains("Review implementation plan"), "{preview}");
        assert_no_bare_line_feeds(preview.as_bytes());
        set_terminal_size(&terminal, 50, 14);
        read_until(&mut terminal, "y approve", Duration::from_secs(3));
        terminal.write_all(b"\x1b[F").unwrap();
        read_until(&mut terminal, "END_OF_PLAN", Duration::from_secs(3));
        terminal.write_all(answer).unwrap();
        if interrupted {
            read_until(&mut terminal, "Interrupted", Duration::from_secs(5));
            wait_for_raw_mode(&terminal, Duration::from_secs(2));
            read_available(&mut terminal, Duration::from_millis(150));
            terminal
                .write_all(b"continue after the interrupted plan review\r")
                .unwrap();
        }
        read_until(&mut terminal, "PLAN_DIALOG_DONE", Duration::from_secs(5));
        wait_for_raw_mode(&terminal, Duration::from_secs(2));
        read_available(&mut terminal, Duration::from_millis(150));
        terminal.write_all(b"/status\r").unwrap();
        read_until(
            &mut terminal,
            if approved {
                "permission: acceptEdits"
            } else {
                "permission: plan"
            },
            Duration::from_secs(3),
        );
        exit_with_slash(&mut child, &mut terminal);
        server.join().unwrap();
    }
}

#[test]
fn terminal_panel_is_explicit_and_restores_the_live_composer() {
    let _serial = serial_terminal_test();
    let programs = tempfile::tempdir().unwrap();
    let shell = programs.path().join("panel-shell");
    let marker = programs.path().join("opened");
    std::fs::write(
        &shell,
        format!(
            "#!/bin/sh\nprintf 'opened' > '{}'\nprintf 'PANEL_SHELL_OPENED\\n'\n",
            marker.display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(&shell, std::fs::Permissions::from_mode(0o700)).unwrap();
    let shell_env = format!("SHELL={}", shell.display());
    let path_env = format!("PATH={}", programs.path().display());
    let (mut child, mut terminal) = spawn_terminal(&[&shell_env, &path_env]);
    let _ = read_until(&mut terminal, "? for shortcuts", Duration::from_secs(5));
    wait_for_raw_mode(&terminal, Duration::from_secs(2));

    terminal.write_all(b"\x1bj").unwrap();
    let disabled = read_until(
        &mut terminal,
        "Terminal panel disabled",
        Duration::from_secs(3),
    );
    assert!(disabled.contains("terminalPanelEnabled"), "{disabled}");
    assert!(!marker.exists());

    terminal
        .write_all(b"/config terminalPanelEnabled=true\r")
        .unwrap();
    let updated = read_until(
        &mut terminal,
        "Updated UI setting terminalPanelEnabled.",
        Duration::from_secs(3),
    );
    if !updated.contains("? for shortcuts") {
        let _ = read_until(&mut terminal, "? for shortcuts", Duration::from_secs(3));
    }
    wait_for_raw_mode(&terminal, Duration::from_secs(2));
    terminal.write_all(b"\x1bj").unwrap();
    let opened = read_until(&mut terminal, "PANEL_SHELL_OPENED", Duration::from_secs(5));
    let restored = if opened.contains("Returned from direct terminal shell") {
        opened
    } else {
        read_until(
            &mut terminal,
            "Returned from direct terminal shell",
            Duration::from_secs(3),
        )
    };
    assert!(marker.exists());
    assert!(restored.contains("❯ "), "{restored}");
    assert!(restored.contains("Returned from direct terminal shell"));
    assert!(child.try_wait().unwrap().is_none());

    exit_with_slash(&mut child, &mut terminal);
}

#[test]
fn context_command_renders_partitioned_usage_and_memory_status() {
    let _serial = serial_terminal_test();
    let (mut child, mut terminal) = spawn_terminal(&[]);
    let _ = read_until(&mut terminal, "? for shortcuts", Duration::from_secs(5));
    wait_for_raw_mode(&terminal, Duration::from_secs(2));
    terminal.write_all(b"/context\r").unwrap();
    let report = read_until(&mut terminal, "Workspace memory", Duration::from_secs(4));
    assert!(report.contains("Context usage"), "{report}");
    assert!(report.contains("Estimated usage by category"), "{report}");
    assert!(report.contains("Base instructions"), "{report}");
    assert!(report.contains("Tool definitions"), "{report}");
    assert!(report.contains("Free before auto-compact"), "{report}");
    assert!(child.try_wait().unwrap().is_none());

    let ready = if report.contains("? for shortcuts") {
        report
    } else {
        read_until(&mut terminal, "? for shortcuts", Duration::from_secs(3))
    };
    assert!(ready.contains("? for shortcuts"));
    exit_with_slash(&mut child, &mut terminal);
}

#[test]
fn workspace_quick_open_and_global_search_insert_source_style_paths() {
    let _serial = serial_terminal_test();
    let (mut child, mut terminal) = spawn_terminal(&[]);
    let _ = read_until(&mut terminal, "? for shortcuts", Duration::from_secs(5));
    wait_for_raw_mode(&terminal, Duration::from_secs(2));

    // Ctrl-X Ctrl-P is the classic-PTY fallback for Ctrl/Cmd-Shift-P.
    terminal.write_all(b"\x18\x10").unwrap();
    let quick = read_until(&mut terminal, "Quick Open", Duration::from_secs(3));
    assert!(quick.contains("Enter open"), "{quick}");
    terminal.write_all(b"Cargo.toml").unwrap();
    let quick_match = read_until(
        &mut terminal,
        "Preview · Cargo.toml",
        Duration::from_secs(3),
    );
    assert!(quick_match.contains("Cargo.toml"), "{quick_match}");
    terminal.write_all(b"\t").unwrap();
    let mentioned = read_until(&mut terminal, "@Cargo.toml", Duration::from_secs(3));
    assert!(mentioned.contains("@Cargo.toml"), "{mentioned}");

    terminal.write_all(b"\x15").unwrap();
    let _ = read_until(
        &mut terminal,
        "Ctrl+Y to paste deleted text",
        Duration::from_secs(3),
    );
    // Ctrl-X Ctrl-F is the classic-PTY fallback for Ctrl/Cmd-Shift-F.
    terminal.write_all(b"\x18\x06").unwrap();
    let global = read_until(&mut terminal, "Global Search", Duration::from_secs(3));
    assert!(global.contains("Type to search workspace text"), "{global}");
    terminal
        .write_all(b"provider-neutral Rust coding-agent harness")
        .unwrap();
    let global_match = read_until(&mut terminal, "Cargo.toml:6", Duration::from_secs(5));
    assert!(global_match.contains("provider-neutral"), "{global_match}");
    terminal.write_all(b"\x1b[Z").unwrap();
    let inserted = read_until(&mut terminal, "? for shortcuts", Duration::from_secs(3));
    assert!(inserted.contains("Cargo.toml:6"), "{inserted}");
    assert!(child.try_wait().unwrap().is_none());

    terminal.write_all(b"\x03").unwrap();
    let _ = read_until(&mut terminal, "Input cleared", Duration::from_secs(3));
    thread::sleep(Duration::from_millis(900));
    exit_with_slash(&mut child, &mut terminal);
}

#[test]
fn composer_exits_when_its_controlling_pty_hangs_up() {
    let _serial = serial_terminal_test();
    let (mut child, mut terminal) = spawn_terminal(&[]);
    let _ = read_until(&mut terminal, "? for shortcuts", Duration::from_secs(5));
    wait_for_raw_mode(&terminal, Duration::from_secs(2));

    // The child must not inherit the PTY master. Closing the parent's only
    // master descriptor should therefore deliver a terminal hangup instead of
    // leaving a detached harness process behind.
    drop(terminal);
    let _ = wait_for_exit(&mut child, None, Duration::from_secs(3));
}

#[test]
fn bracketed_paste_with_an_incomplete_escape_preserves_unicode_and_keeps_tui_alive() {
    let _serial = serial_terminal_test();
    let (mut child, mut terminal) = spawn_terminal(&[]);
    let _ = read_until(&mut terminal, "? for shortcuts", Duration::from_secs(5));
    wait_for_raw_mode(&terminal, Duration::from_secs(2));
    terminal
        .write_all("\u{1b}[200~\u{1b}中文👩‍💻\u{1b}[201~".as_bytes())
        .unwrap();
    let output = read_until(&mut terminal, "中文👩‍💻", Duration::from_secs(3));
    assert!(output.contains("中文👩‍💻"), "{output}");
    assert!(child.try_wait().unwrap().is_none());
    terminal.write_all(b"\x03").unwrap();
    let cleared = read_until(&mut terminal, "Input cleared", Duration::from_secs(3));
    assert!(cleared.contains("Input cleared"), "{cleared}");
    exit_with_slash(&mut child, &mut terminal);
}

#[test]
fn composer_collapses_large_paste_expands_on_submit_and_completes_mid_input_slash() {
    let _serial = serial_terminal_test();
    let (mut child, mut terminal) = spawn_terminal(&[]);
    let _ = read_until(&mut terminal, "? for shortcuts", Duration::from_secs(5));
    wait_for_raw_mode(&terminal, Duration::from_secs(2));

    terminal.write_all(b"please /mo").unwrap();
    let hinted = read_until(
        &mut terminal,
        "Tab/Right completes /model",
        Duration::from_secs(3),
    );
    assert!(hinted.contains("please /mo"));
    terminal.write_all(b"\t").unwrap();
    let completed = read_until(&mut terminal, "please /model", Duration::from_secs(3));
    assert!(completed.contains("Completed /model"));
    terminal.write_all(b"\x03").unwrap();
    let _ = read_until(&mut terminal, "Input cleared", Duration::from_secs(3));

    let pasted = format!("/tag {}", "x".repeat(801));
    terminal.write_all(b"\x1b[200~").unwrap();
    terminal.write_all(pasted.as_bytes()).unwrap();
    terminal.write_all(b"\x1b[201~").unwrap();
    let collapsed = read_until(&mut terminal, "[Pasted text #1]", Duration::from_secs(3));
    assert!(collapsed.contains("Large paste collapsed"));

    terminal.write_all(b"\r").unwrap();
    let rejected = read_until(
        &mut terminal,
        "Session tag unchanged:",
        Duration::from_secs(3),
    );
    assert!(
        rejected.contains("Session tag unchanged:"),
        "expanded slash command was not dispatched: {rejected}"
    );
    assert!(child.try_wait().unwrap().is_none());

    exit_with_slash(&mut child, &mut terminal);
}

#[test]
fn composer_restores_terminal_around_job_control_suspend() {
    let _serial = serial_terminal_test();
    let (mut child, mut terminal) = spawn_terminal(&[]);
    let _ = read_until(&mut terminal, "? for shortcuts", Duration::from_secs(5));
    wait_for_raw_mode(&terminal, Duration::from_secs(2));
    let _ = read_available(&mut terminal, Duration::from_millis(100));

    let pid = child.id() as libc::pid_t;
    assert_eq!(unsafe { libc::kill(pid, libc::SIGTSTP) }, 0);
    let suspended = read_until(&mut terminal, "\u{1b}[?2004l", Duration::from_secs(3));
    assert!(
        suspended.contains("\u{1b}[?2004l"),
        "bracketed paste must be disabled before the process stops"
    );

    let mut status = 0;
    let started = Instant::now();
    loop {
        let result = unsafe { libc::waitpid(pid, &mut status, libc::WUNTRACED | libc::WNOHANG) };
        assert!(result >= 0, "{}", io::Error::last_os_error());
        if result == pid && libc::WIFSTOPPED(status) {
            break;
        }
        assert!(
            started.elapsed() < Duration::from_secs(3),
            "child did not enter a stopped state"
        );
        thread::sleep(Duration::from_millis(20));
    }

    assert_eq!(unsafe { libc::kill(pid, libc::SIGCONT) }, 0);
    let resumed = read_until(&mut terminal, "\u{1b}[?2004h", Duration::from_secs(3));
    assert!(resumed.contains("\u{1b}[?2004h"));
    let ready = if resumed.contains("? for shortcuts") {
        resumed
    } else {
        read_until(&mut terminal, "? for shortcuts", Duration::from_secs(3))
    };
    assert!(ready.contains("? for shortcuts"));
    assert!(child.try_wait().unwrap().is_none());

    exit_with_slash(&mut child, &mut terminal);
}

#[test]
fn external_termination_signals_restore_raw_and_fullscreen_terminal_modes() {
    let _serial = serial_terminal_test();
    for (name, signal) in [
        ("SIGHUP", libc::SIGHUP),
        ("SIGINT", libc::SIGINT),
        ("SIGQUIT", libc::SIGQUIT),
        ("SIGTERM", libc::SIGTERM),
    ] {
        let (mut child, mut terminal) = spawn_terminal(&[]);
        let _ = read_until(&mut terminal, "? for shortcuts", Duration::from_secs(5));
        wait_for_raw_mode(&terminal, Duration::from_secs(2));

        terminal.write_all(b"/tui fullscreen\r").unwrap();
        let entered = read_until(&mut terminal, "\x1b[?1049h", Duration::from_secs(3));
        assert!(entered.contains("\x1b[?1049h"), "{name}: {entered:?}");

        // SAFETY: child.id() is the live isolated PTY child spawned above. The
        // return value is checked and each child is reaped before the next case.
        assert_eq!(unsafe { libc::kill(child.id() as i32, signal) }, 0);
        let restored = read_until(&mut terminal, "\x1b[?1049l", Duration::from_secs(3));
        assert!(restored.contains("\x1b[?2004l"), "{name}: {restored:?}");
        assert!(restored.contains("\x1b[?25h"), "{name}: {restored:?}");
        assert_eq!(
            wait_for_exit(&mut child, Some(&mut terminal), Duration::from_secs(3)).code(),
            Some(128 + signal),
            "{name}"
        );
    }
}

#[test]
fn composer_preserves_forward_delete_and_double_ctrl_d_exits() {
    let _serial = serial_terminal_test();
    let (mut child, mut terminal) = spawn_terminal(&[]);
    let _ = read_until(&mut terminal, "? for shortcuts", Duration::from_secs(5));

    terminal.write_all("a界b".as_bytes()).unwrap();
    let _ = read_until(&mut terminal, "a界b", Duration::from_secs(3));
    terminal.write_all(b"\x01\x06").unwrap();
    let _ = read_until(&mut terminal, "a界b", Duration::from_secs(3));
    terminal.write_all(b"\x04").unwrap();
    let deleted = read_until(&mut terminal, "❯ ab", Duration::from_secs(3));
    assert!(deleted.contains("❯ ab"));
    assert!(child.try_wait().unwrap().is_none());

    terminal.write_all(b"\x03").unwrap();
    let _ = read_until(&mut terminal, "Input cleared", Duration::from_secs(3));
    terminal.write_all(b"\x04").unwrap();
    let first = read_until(
        &mut terminal,
        "Press Ctrl-D again to exit",
        Duration::from_secs(3),
    );
    assert!(first.contains("Press Ctrl-D again to exit"));
    assert!(child.try_wait().unwrap().is_none());

    terminal.write_all(b"\x04").unwrap();
    assert!(wait_for_exit(&mut child, Some(&mut terminal), Duration::from_secs(3)).success());
}

#[test]
fn slash_palette_and_model_picker_follow_interactive_command_flow() {
    let _serial = serial_terminal_test();
    let settings = r#"{"models":[{"value":"model-a","displayName":"Model A","description":"Primary"},{"value":"model-b","displayName":"Model B","description":"Fallback"}]}"#;
    let (mut child, mut terminal) =
        spawn_terminal_with_args(&[], &["--model", "model-b", "--settings", settings]);
    let _ = read_until(&mut terminal, "? for shortcuts", Duration::from_secs(5));
    wait_for_raw_mode(&terminal, Duration::from_secs(2));
    let palette = open_slash_palette(&mut terminal);
    assert_no_bare_line_feeds(palette.as_bytes());
    terminal.write_all(b"\x0e").unwrap();
    let next = read_until(&mut terminal, "› /agents", Duration::from_secs(3));
    assert!(next.contains("› /agents"));
    terminal.write_all(b"\x10").unwrap();
    let previous = read_until(&mut terminal, "› /add-dir", Duration::from_secs(3));
    assert!(previous.contains("› /add-dir"));

    terminal.write_all(b"mo").unwrap();
    let filtered = read_until(&mut terminal, "/model", Duration::from_secs(3));
    assert!(filtered.contains("Set the model for this session"));
    terminal.write_all(b"\t").unwrap();
    let completed = read_until(&mut terminal, "model-a", Duration::from_secs(3));
    assert!(completed.contains("/model"));
    terminal.write_all(b"\x7f\r").unwrap();
    let picker = read_until(&mut terminal, "Select model", Duration::from_secs(3));
    assert!(picker.contains("Model A"));
    assert!(picker.contains("Model B"));
    assert!(picker.contains("Enter confirm"));

    terminal.write_all(b"\x1b[A\r").unwrap();
    let selected = read_until(
        &mut terminal,
        "Set model to model-a",
        Duration::from_secs(3),
    );
    assert_no_bare_line_feeds(selected.as_bytes());
    thread::sleep(Duration::from_millis(100));

    terminal.write_all(b"/model current\r").unwrap();
    let current = read_until(
        &mut terminal,
        "Current model: model-a",
        Duration::from_secs(3),
    );
    assert!(current.contains("Current model: model-a"));

    let _ = open_slash_palette(&mut terminal);
    terminal.write_all(b"\x1b").unwrap();
    let dismissed = read_until(
        &mut terminal,
        "Suggestions dismissed",
        Duration::from_secs(3),
    );
    assert!(dismissed.contains("Suggestions dismissed"));

    exit_with_slash(&mut child, &mut terminal);
}

#[test]
fn theme_picker_previews_without_persisting_on_escape() {
    let _serial = serial_terminal_test();
    let (mut child, mut terminal) = spawn_terminal(&[]);
    let _ = read_until(&mut terminal, "? for shortcuts", Duration::from_secs(5));

    terminal.write_all(b"/theme\r").unwrap();
    let mut initial = read_until(&mut terminal, "Preview · demo.rs", Duration::from_secs(3));
    if !initial.contains("+ let message = \"after\";") {
        initial.push_str(&read_until(
            &mut terminal,
            "+ let message = \"after\";",
            Duration::from_secs(3),
        ));
    }
    assert!(initial.contains("- let message = \"before\";"));
    assert!(initial.contains("+ let message = \"after\";"));

    terminal.write_all(b"\x14").unwrap();
    let mut syntax = read_until(&mut terminal, "syntax off", Duration::from_secs(3));
    if !syntax.contains("Ctrl-T toggles code syntax highlighting") {
        syntax.push_str(&read_until(
            &mut terminal,
            "Ctrl-T toggles code syntax highlighting",
            Duration::from_secs(3),
        ));
    }
    assert!(syntax.contains("Ctrl-T toggles code syntax highlighting"));

    terminal.write_all(b"\x1b[B").unwrap();
    let focused = read_until(&mut terminal, "› 2. Dark", Duration::from_secs(3));
    assert!(focused.contains("› 2. Dark"));
    terminal.write_all(b"\x1b").unwrap();
    let cancelled = read_until(
        &mut terminal,
        "Theme unchanged: auto",
        Duration::from_secs(3),
    );
    assert!(cancelled.contains("Theme unchanged: auto"));

    exit_with_slash(&mut child, &mut terminal);
}

#[test]
fn status_line_refreshes_while_composer_is_idle_after_mode_change() {
    let _serial = serial_terminal_test();
    let (mut child, mut terminal) = spawn_terminal(&[]);
    let _ = read_until(&mut terminal, "? for shortcuts", Duration::from_secs(5));

    terminal
        .write_all(b"/statusline grep -o '\"permissionMode\":\"[^\"]*\"'\r")
        .unwrap();
    let mut configured = read_until(
        &mut terminal,
        "Status line configured from trusted user settings.",
        Duration::from_secs(3),
    );
    assert!(configured.contains("Status line configured"));
    if !configured.contains("\"permissionMode\":\"default\"") {
        configured.push_str(&read_until(
            &mut terminal,
            "\"permissionMode\":\"default\"",
            Duration::from_secs(5),
        ));
    }
    assert!(configured.contains("\"permissionMode\":\"default\""));

    terminal.write_all(b"\x1b[Z").unwrap();
    let refreshed = read_until(
        &mut terminal,
        "\"permissionMode\":\"acceptEdits\"",
        Duration::from_secs(5),
    );
    assert!(refreshed.contains("\"permissionMode\":\"acceptEdits\""));

    exit_with_slash(&mut child, &mut terminal);
}

#[test]
fn file_typeahead_accepts_selection_without_submitting_the_prompt() {
    let _serial = serial_terminal_test();
    let (mut child, mut terminal) = spawn_terminal(&[]);
    let _ = read_until(&mut terminal, "? for shortcuts", Duration::from_secs(5));

    terminal.write_all(b"inspect @src/ter").unwrap();
    let palette = read_until(&mut terminal, "@src/terminal.rs", Duration::from_secs(5));
    assert!(palette.contains("@src/terminal.rs"));
    assert_no_bare_line_feeds(palette.as_bytes());

    terminal.write_all(b"\r").unwrap();
    let accepted = read_until(
        &mut terminal,
        "File reference inserted",
        Duration::from_secs(3),
    );
    assert!(accepted.contains("inspect @src/terminal.rs"));
    assert!(!accepted.contains("❯ inspect @src/terminal.rs\r\n\r\n"));
    assert!(child.try_wait().unwrap().is_none());

    exit_with_slash(&mut child, &mut terminal);
}

#[test]
fn interactive_management_commands_open_real_dialogs_and_return_to_composer() {
    let _serial = serial_terminal_test();
    let (mut child, mut terminal) = spawn_terminal(&[]);
    let _ = read_until(&mut terminal, "? for shortcuts", Duration::from_secs(5));

    terminal.write_all(b"/permissions\r").unwrap();
    let permissions = read_until(&mut terminal, "Workspace", Duration::from_secs(3));
    assert!(permissions.contains("Allow"));
    assert!(permissions.contains("Workspace"));
    terminal.write_all(b"\x1b").unwrap();
    let _ = read_until(&mut terminal, "? for shortcuts", Duration::from_secs(3));

    terminal.write_all(b"/config\r").unwrap();
    let settings = read_until(&mut terminal, "Syntax highlighting", Duration::from_secs(3));
    assert!(settings.contains("Syntax highlighting"));
    terminal.write_all(b"\x1b").unwrap();
    let _ = read_until(&mut terminal, "? for shortcuts", Duration::from_secs(3));

    terminal.write_all(b"/tasks\r").unwrap();
    let tasks = read_until(&mut terminal, "No background tasks", Duration::from_secs(3));
    assert!(tasks.contains("No background tasks"));
    terminal.write_all(b"\x1b").unwrap();
    let _ = read_until(&mut terminal, "? for shortcuts", Duration::from_secs(3));

    exit_with_slash(&mut child, &mut terminal);
}

#[test]
fn composer_history_stash_multiline_and_transcript_shortcuts_are_live() {
    let _serial = serial_terminal_test();
    let (mut child, mut terminal) = spawn_terminal(&[]);
    let _ = read_until(&mut terminal, "? for shortcuts", Duration::from_secs(5));

    terminal.write_all(b"/status\r").unwrap();
    let status = read_until(&mut terminal, "Session status:", Duration::from_secs(3));
    if !status.contains("? for shortcuts") {
        let _ = read_until(&mut terminal, "? for shortcuts", Duration::from_secs(3));
    }
    terminal.write_all(b"\x12").unwrap();
    let search = read_until(&mut terminal, "reverse-i-search", Duration::from_secs(3));
    assert!(search.contains("/status"));
    terminal.write_all(b"\x03").unwrap();
    let cancelled = read_until(
        &mut terminal,
        "History search cancelled",
        Duration::from_secs(3),
    );
    assert!(cancelled.contains("History search cancelled"));

    terminal.write_all(b"first\\\rsecond").unwrap();
    let multiline = read_until(&mut terminal, "second", Duration::from_secs(3));
    assert!(multiline.contains("first"));
    terminal.write_all(b"\x13").unwrap();
    let stashed = read_until(&mut terminal, "Prompt stashed", Duration::from_secs(3));
    assert!(stashed.contains("Prompt stashed"));
    terminal.write_all(b"\x13").unwrap();
    let restored = read_until(
        &mut terminal,
        "Restored stashed prompt",
        Duration::from_secs(3),
    );
    assert!(restored.contains("second"));
    terminal.write_all(b"\x03").unwrap();
    let _ = read_until(&mut terminal, "Input cleared", Duration::from_secs(3));

    terminal.write_all(b"\x0f").unwrap();
    let viewer = read_until(&mut terminal, "transcript", Duration::from_secs(3));
    assert!(viewer.contains("Transcript is empty."));
    terminal.write_all(b"q").unwrap();
    let _ = read_until(
        &mut terminal,
        "Returned from transcript",
        Duration::from_secs(3),
    );

    exit_with_slash(&mut child, &mut terminal);
}

#[test]
fn direct_shell_mode_uses_the_tool_path_and_returns_output_to_the_model() {
    let _serial = serial_terminal_test();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let server = thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let request = read_request(&mut stream);
        assert!(request.contains("&lt;shell-command&gt;") || request.contains("shell-command"));
        assert!(request.contains("pwd"));
        let response = text_stream("SHELL_MODE_OK");
        write!(
            stream,
            "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
            response.len(),
            response
        )
        .unwrap();
    });
    let base_url = format!("HARNESS_BASE_URL=http://{address}");
    let (mut child, mut terminal) = spawn_terminal(&[&base_url]);
    let _ = read_until(&mut terminal, "? for shortcuts", Duration::from_secs(5));
    terminal.write_all(b"! pwd\r").unwrap();
    let output = read_until(&mut terminal, "SHELL_MODE_OK", Duration::from_secs(10));
    assert!(output.contains("$ pwd"));
    assert!(!output.contains("Permission required"));

    if !output.contains("? for shortcuts") {
        let _ = read_until(&mut terminal, "? for shortcuts", Duration::from_secs(3));
    }
    wait_for_raw_mode(&terminal, Duration::from_secs(2));
    exit_with_slash(&mut child, &mut terminal);
    server.join().unwrap();
}

#[test]
fn active_turn_btw_answers_without_interrupting_or_mutating_the_main_queue() {
    let _serial = serial_terminal_test();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let requests = Arc::new(Mutex::new(Vec::<String>::new()));
    let captured = Arc::clone(&requests);
    let server = thread::spawn(move || {
        let (mut main_stream, _) = listener.accept().unwrap();
        captured
            .lock()
            .unwrap()
            .push(read_request(&mut main_stream));
        let main_worker = thread::spawn(move || {
            thread::sleep(Duration::from_secs(2));
            let response = text_stream("MAIN_TURN_DONE");
            write!(
                main_stream,
                "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
                response.len(),
                response
            )
            .unwrap();
        });

        let (mut side_stream, _) = listener.accept().unwrap();
        captured
            .lock()
            .unwrap()
            .push(read_request(&mut side_stream));
        let response = text_stream("SIDE_QUESTION_ANSWER");
        write!(
            side_stream,
            "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
            response.len(),
            response
        )
        .unwrap();

        let (mut queued_stream, _) = listener.accept().unwrap();
        captured
            .lock()
            .unwrap()
            .push(read_request(&mut queued_stream));
        let response = text_stream("QUEUED_TURN_DONE");
        write!(
            queued_stream,
            "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
            response.len(),
            response
        )
        .unwrap();
        main_worker.join().unwrap();
    });
    let base_url = format!("HARNESS_BASE_URL=http://{address}");
    let (mut child, mut terminal) = spawn_terminal(&[&base_url]);
    let _ = read_until(&mut terminal, "? for shortcuts", Duration::from_secs(5));

    terminal.write_all(b"main objective\r").unwrap();
    let active = read_until(&mut terminal, "esc to interrupt", Duration::from_secs(5));
    assert_no_bare_line_feeds(active.as_bytes());
    terminal
        .write_all(b"/btw what is the active objective?\r")
        .unwrap();
    let side_started = read_until(
        &mut terminal,
        "BTW answering separately",
        Duration::from_secs(3),
    );
    assert!(side_started.contains("main turn still running"));

    terminal.write_all(b"queued follow-up\r").unwrap();
    let queued = read_until(
        &mut terminal,
        "Queued for the next turn",
        Duration::from_secs(3),
    );
    assert!(queued.contains("1/8"));

    let mut side_answer = format!("{side_started}{queued}");
    if !side_answer.contains("SIDE_QUESTION_ANSWER") {
        side_answer.push_str(&read_until(
            &mut terminal,
            "SIDE_QUESTION_ANSWER",
            Duration::from_secs(5),
        ));
    }
    assert!(side_answer.contains("BTW"));
    let side_position = side_answer.find("SIDE_QUESTION_ANSWER").unwrap();
    if let Some(main_position) = side_answer.find("MAIN_TURN_DONE") {
        assert!(
            side_position < main_position,
            "the delayed main request completed before the independent side answer"
        );
    }
    let queued_answer = read_until(&mut terminal, "QUEUED_TURN_DONE", Duration::from_secs(10));
    assert!(queued_answer.contains("MAIN_TURN_DONE"));

    if !queued_answer.contains("? for shortcuts") {
        let _ = read_until(&mut terminal, "? for shortcuts", Duration::from_secs(3));
    }
    exit_with_slash(&mut child, &mut terminal);
    server.join().unwrap();

    let requests = requests.lock().unwrap();
    assert_eq!(requests.len(), 3);
    assert!(requests[1].contains("main objective"));
    assert!(requests[1].contains("what is the active objective?"));
    assert!(requests[1].contains("\"tools\":[]"));
    assert!(requests[2].contains("queued follow-up"));
    assert!(!requests[2].contains("SIDE_QUESTION_ANSWER"));
    assert!(!requests[2].contains("what is the active objective?"));
}

#[test]
fn active_turn_terminal_panel_suspends_and_restores_without_cancelling_the_turn() {
    let _serial = serial_terminal_test();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let server = thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let _ = read_request(&mut stream);
        thread::sleep(Duration::from_secs(2));
        let response = text_stream("ACTIVE_PANEL_TURN_DONE");
        write!(
            stream,
            "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
            response.len(),
            response
        )
        .unwrap();
    });
    let programs = tempfile::tempdir().unwrap();
    let shell = programs.path().join("active-panel-shell");
    std::fs::write(&shell, "#!/bin/sh\nprintf 'ACTIVE_PANEL_SHELL_OPENED\\n'\n").unwrap();
    std::fs::set_permissions(&shell, std::fs::Permissions::from_mode(0o700)).unwrap();
    let base_url = format!("HARNESS_BASE_URL=http://{address}");
    let shell_env = format!("SHELL={}", shell.display());
    let path_env = format!("PATH={}", programs.path().display());
    let (mut child, mut terminal) = spawn_terminal(&[&base_url, &shell_env, &path_env]);
    let _ = read_until(&mut terminal, "? for shortcuts", Duration::from_secs(5));
    terminal
        .write_all(b"/config terminalPanelEnabled=true\r")
        .unwrap();
    let configured = read_until(
        &mut terminal,
        "Updated UI setting terminalPanelEnabled.",
        Duration::from_secs(3),
    );
    if !configured.contains("? for shortcuts") {
        let _ = read_until(&mut terminal, "? for shortcuts", Duration::from_secs(3));
    }
    wait_for_raw_mode(&terminal, Duration::from_secs(2));
    terminal.write_all(b"keep the main turn alive\r").unwrap();
    let active = read_until(&mut terminal, "esc to interrupt", Duration::from_secs(5));
    assert!(active.contains("esc to interrupt"), "{active}");

    terminal.write_all(b"\x1bj").unwrap();
    let shell_output = read_until(
        &mut terminal,
        "ACTIVE_PANEL_SHELL_OPENED",
        Duration::from_secs(5),
    );
    let mut restored = shell_output;
    if !restored.contains("main turn still running") {
        restored.push_str(&read_until(
            &mut terminal,
            "main turn still running",
            Duration::from_secs(3),
        ));
    }
    assert!(
        restored.contains("Returned from direct terminal shell"),
        "{restored}"
    );
    let completed = read_until(
        &mut terminal,
        "ACTIVE_PANEL_TURN_DONE",
        Duration::from_secs(6),
    );
    assert!(completed.contains("ACTIVE_PANEL_TURN_DONE"));
    assert!(child.try_wait().unwrap().is_none());

    if !completed.contains("? for shortcuts") {
        let _ = read_until(&mut terminal, "? for shortcuts", Duration::from_secs(3));
    }
    exit_with_slash(&mut child, &mut terminal);
    server.join().unwrap();
}

#[test]
fn active_turn_composer_ctrl_c_interrupts_and_returns_to_idle_input() {
    let _serial = serial_terminal_test();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let (request_ready_tx, request_ready_rx) = std::sync::mpsc::sync_channel(1);
    let (release_tx, release_rx) = mpsc::channel();
    let server = thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let _ = read_request(&mut stream);
        request_ready_tx.send(()).unwrap();
        if release_rx.recv_timeout(Duration::from_secs(10)).is_err() {
            return;
        }
        let response = text_stream("MUST_NOT_COMMIT");
        let _ = write!(
            stream,
            "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
            response.len(),
            response
        );
    });
    let base_url = format!("HARNESS_BASE_URL=http://{address}");
    let (mut child, mut terminal) = spawn_terminal(&[&base_url]);
    let ready = read_until(&mut terminal, "? for shortcuts", Duration::from_secs(5));
    assert!(ready.contains("? for shortcuts"), "{ready}");
    wait_for_raw_mode(&terminal, Duration::from_secs(2));

    terminal.write_all(b"cancel this active turn\r").unwrap();
    let active = read_until(&mut terminal, "esc to interrupt", Duration::from_secs(5));
    assert!(active.contains("esc to interrupt"), "{active}");
    wait_for_request_while_reading(&mut terminal, &request_ready_rx, Duration::from_secs(5));
    terminal.write_all(b"\x0f").unwrap();
    read_until(&mut terminal, "transcript all", Duration::from_secs(3));
    terminal.write_all(b"\x0f").unwrap();
    read_until(&mut terminal, "esc to interrupt", Duration::from_secs(3));
    terminal.write_all(b"\x03").unwrap();
    let interrupted = read_until(&mut terminal, "? for shortcuts", Duration::from_secs(5));
    release_tx.send(()).unwrap();
    assert!(interrupted.contains("Interrupted"));
    assert!(!interrupted.contains("MUST_NOT_COMMIT"));

    exit_with_slash(&mut child, &mut terminal);
    server.join().unwrap();
}

#[test]
fn active_turn_composer_escape_interrupts_and_returns_to_idle_input() {
    let _serial = serial_terminal_test();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let (request_ready_tx, request_ready_rx) = std::sync::mpsc::sync_channel(1);
    let server = thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let _ = read_request(&mut stream);
        let events = [
            serde_json::json!({"type":"message_start","message":{
                "type":"message","role":"assistant","id":"escape-turn","content":[],"usage":{}
            }}),
            serde_json::json!({"type":"content_block_start","index":0,"content_block":{
                "type":"text","text":""
            }}),
            serde_json::json!({"type":"content_block_delta","index":0,"delta":{
                "type":"text_delta","text":"**PARTIAL_BEFORE_ESCAPE**"
            }}),
            serde_json::json!({"type":"content_block_delta","index":0,"delta":{
                "type":"text_delta","text":" ESCAPE_MUST_NOT_COMMIT"
            }}),
            serde_json::json!({"type":"content_block_stop","index":0}),
            serde_json::json!({"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{}}),
            serde_json::json!({"type":"message_stop"}),
        ]
        .into_iter()
        .map(|value| format!("data: {value}\n\n"))
        .collect::<Vec<_>>();
        let content_length = events.iter().map(String::len).sum::<usize>();
        write!(
            stream,
            "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: {content_length}\r\nconnection: close\r\n\r\n"
        )
        .unwrap();
        for event in &events[..3] {
            stream.write_all(event.as_bytes()).unwrap();
        }
        stream.flush().unwrap();
        request_ready_tx.send(()).unwrap();
        thread::sleep(Duration::from_millis(500));
        for event in &events[3..] {
            let _ = stream.write_all(event.as_bytes());
        }
        let _ = stream.flush();
    });
    let base_url = format!("HARNESS_BASE_URL=http://{address}");
    let (mut child, mut terminal) = spawn_terminal(&[&base_url]);
    let _ = read_until(&mut terminal, "? for shortcuts", Duration::from_secs(5));

    terminal
        .write_all(b"cancel this active turn with escape\r")
        .unwrap();
    let mut active = read_until(&mut terminal, "esc to interrupt", Duration::from_secs(5));
    assert!(active.matches('─').count() >= 2, "{active}");
    assert!(!active.contains("\u{1b}7"), "{active}");
    assert!(!active.contains("\u{1b}8"), "{active}");
    active.push_str(&wait_for_request_while_reading(
        &mut terminal,
        &request_ready_rx,
        Duration::from_secs(5),
    ));
    let partial = if active.contains("PARTIAL_BEFORE_ESCAPE") {
        active
    } else {
        read_until(
            &mut terminal,
            "PARTIAL_BEFORE_ESCAPE",
            Duration::from_secs(3),
        )
    };
    assert!(!partial.contains("**PARTIAL_BEFORE_ESCAPE**"), "{partial}");
    terminal.write_all(b"\x1b\x1b\x1b").unwrap();
    let interrupted = read_until(&mut terminal, "? for shortcuts", Duration::from_secs(5));
    assert!(interrupted.contains("Interrupted"), "{interrupted}");
    assert!(
        partial.contains("PARTIAL_BEFORE_ESCAPE") || interrupted.contains("PARTIAL_BEFORE_ESCAPE"),
        "{partial}{interrupted}"
    );
    assert!(!interrupted.contains("ESCAPE_MUST_NOT_COMMIT"));
    assert!(!interrupted.contains("Active-turn input cleared"));
    assert!(child.try_wait().unwrap().is_none());

    terminal.write_all(b"/status\r").unwrap();
    let status = read_until(&mut terminal, "Session status:", Duration::from_secs(3));
    assert!(status.contains("Session status:"), "{status}");

    exit_with_slash(&mut child, &mut terminal);
    server.join().unwrap();
}

#[test]
fn fullscreen_active_turn_keeps_btw_composer_live() {
    let _serial = serial_terminal_test();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let server = thread::spawn(move || {
        let (mut main_stream, _) = listener.accept().unwrap();
        let _ = read_request(&mut main_stream);
        let main_worker = thread::spawn(move || {
            thread::sleep(Duration::from_secs(1));
            let response = text_stream("FULLSCREEN_MAIN_DONE");
            write!(
                main_stream,
                "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
                response.len(),
                response
            )
            .unwrap();
        });
        let (mut side_stream, _) = listener.accept().unwrap();
        let request = read_request(&mut side_stream);
        assert!(request.contains("fullscreen objective"));
        assert!(request.contains("answer in fullscreen"));
        let response = text_stream("FULLSCREEN_SIDE_ANSWER");
        write!(
            side_stream,
            "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
            response.len(),
            response
        )
        .unwrap();
        main_worker.join().unwrap();
    });
    let base_url = format!("HARNESS_BASE_URL=http://{address}");
    let (mut child, mut terminal) = spawn_terminal(&[&base_url]);
    let _ = read_until(&mut terminal, "? for shortcuts", Duration::from_secs(5));
    terminal.write_all(b"/tui fullscreen\r").unwrap();
    let entered = read_until(
        &mut terminal,
        "TUI mode: fullscreen",
        Duration::from_secs(3),
    );
    if !entered.contains("? for shortcuts") {
        let _ = read_until(&mut terminal, "? for shortcuts", Duration::from_secs(3));
    }
    wait_for_raw_mode(&terminal, Duration::from_secs(2));

    terminal.write_all(b"fullscreen objective").unwrap();
    let _ = read_until(
        &mut terminal,
        "fullscreen objective",
        Duration::from_secs(3),
    );
    terminal.write_all(b"\r").unwrap();
    let _ = read_until(&mut terminal, "esc to interrupt", Duration::from_secs(5));
    terminal.write_all(b"/btw answer in fullscreen").unwrap();
    let _ = read_until(
        &mut terminal,
        "/btw answer in fullscreen",
        Duration::from_secs(3),
    );
    terminal.write_all(b"\r").unwrap();
    let mut output = read_until(
        &mut terminal,
        "FULLSCREEN_SIDE_ANSWER",
        Duration::from_secs(5),
    );
    if !output.contains("FULLSCREEN_MAIN_DONE") {
        output.push_str(&read_until(
            &mut terminal,
            "FULLSCREEN_MAIN_DONE",
            Duration::from_secs(5),
        ));
    }
    assert!(output.contains("BTW"));
    assert!(child.try_wait().unwrap().is_none());

    terminal.write_all(b"/tui default\r").unwrap();
    let _ = read_until(&mut terminal, "TUI mode: default", Duration::from_secs(3));
    exit_with_slash(&mut child, &mut terminal);
    server.join().unwrap();
}

#[test]
fn idle_terminal_notification_cancels_on_activity_and_rearms_after_next_turn() {
    let _serial = serial_terminal_test();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let server = thread::spawn(move || {
        for response in [
            text_stream("FIRST_IDLE_TURN"),
            text_stream("SECOND_IDLE_TURN"),
        ] {
            let (mut stream, _) = listener.accept().unwrap();
            let _ = read_request(&mut stream);
            write!(
                stream,
                "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
                response.len(),
                response
            )
            .unwrap();
        }
    });
    let base_url = format!("HARNESS_BASE_URL=http://{address}");
    let (mut child, mut terminal) = spawn_terminal(&[&base_url]);
    let _ = read_until(&mut terminal, "? for shortcuts", Duration::from_secs(5));

    terminal
        .write_all(b"/config preferredNotifChannel=iterm2\r")
        .unwrap();
    let _ = read_until(
        &mut terminal,
        "Updated UI setting preferredNotifChannel.",
        Duration::from_secs(3),
    );
    wait_for_raw_mode(&terminal, Duration::from_secs(2));
    terminal
        .write_all(b"/config messageIdleNotifThresholdMs=1000\r")
        .unwrap();
    let _ = read_until(
        &mut terminal,
        "Updated UI setting messageIdleNotifThresholdMs.",
        Duration::from_secs(3),
    );
    wait_for_raw_mode(&terminal, Duration::from_secs(2));

    terminal.write_all(b"first idle turn\r").unwrap();
    let first = read_until(&mut terminal, "FIRST_IDLE_TURN", Duration::from_secs(10));
    if !first.contains("? for shortcuts") {
        let _ = read_until(&mut terminal, "? for shortcuts", Duration::from_secs(3));
    }
    terminal.write_all(b"x").unwrap();
    let _ = read_until(&mut terminal, "❯ x", Duration::from_secs(3));
    let cancelled_window = read_available(&mut terminal, Duration::from_millis(1_300));
    assert!(
        !cancelled_window.contains("\x1b]9;"),
        "typing after completion must cancel the idle notification: {cancelled_window:?}"
    );
    terminal.write_all(b"\x03").unwrap();
    let _ = read_until(&mut terminal, "Input cleared", Duration::from_secs(3));

    terminal.write_all(b"second idle turn\r").unwrap();
    let second = read_until(&mut terminal, "SECOND_IDLE_TURN", Duration::from_secs(10));
    if !second.contains("? for shortcuts") {
        let _ = read_until(&mut terminal, "? for shortcuts", Duration::from_secs(3));
    }
    let notification = read_until(
        &mut terminal,
        "\x1b]9;\n\nOpen Agent Harness:",
        Duration::from_secs(4),
    );
    assert!(notification.contains("The agent is waiting for your input"));

    exit_with_slash(&mut child, &mut terminal);
    server.join().unwrap();
}

#[test]
fn interactive_prompt_suggestion_cancels_stale_work_rearms_and_accepts() {
    let _serial = serial_terminal_test();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let requests = Arc::new(Mutex::new(Vec::<String>::new()));
    let captured = Arc::clone(&requests);
    let server = thread::spawn(move || {
        for (delay, response) in [
            (Duration::ZERO, text_stream("FIRST_TURN_DONE")),
            (Duration::from_millis(1_500), text_stream("run the tests")),
            (Duration::ZERO, text_stream("SECOND_TURN_DONE")),
            (Duration::ZERO, text_stream("commit changes")),
            (Duration::ZERO, text_stream("SUGGESTION_ACCEPTED")),
            (Duration::ZERO, text_stream("push it")),
        ] {
            let (mut stream, _) = listener.accept().unwrap();
            captured.lock().unwrap().push(read_request(&mut stream));
            thread::sleep(delay);
            let _ = write!(
                stream,
                "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
                response.len(),
                response
            );
        }
    });
    let base_url = format!("HARNESS_BASE_URL=http://{address}");
    let (mut child, mut terminal) =
        spawn_terminal_with_args(&[&base_url], &["--prompt-suggestions"]);
    let _ = read_until(&mut terminal, "? for shortcuts", Duration::from_secs(5));

    terminal.write_all(b"first turn\r").unwrap();
    let mut first = read_until(&mut terminal, "FIRST_TURN_DONE", Duration::from_secs(10));
    let completed_at = first.find("FIRST_TURN_DONE").unwrap();
    if !first[completed_at..].contains("? for shortcuts") {
        first.push_str(&read_until(
            &mut terminal,
            "? for shortcuts",
            Duration::from_secs(3),
        ));
    }
    let accepted_first_suggestion_request = Instant::now();
    while requests.lock().unwrap().len() < 2 {
        assert!(
            accepted_first_suggestion_request.elapsed() < Duration::from_secs(3),
            "prompt suggestion request did not start"
        );
        let _ = read_available(&mut terminal, Duration::from_millis(20));
    }
    terminal.write_all(b"x").unwrap();
    let typed = read_until(&mut terminal, "❯ x", Duration::from_secs(3));
    assert!(!typed.contains("run the tests"));
    let stale_window = read_available(&mut terminal, Duration::from_millis(1_700));
    assert!(
        !stale_window.contains("run the tests"),
        "cancelled generation repopulated the composer: {stale_window:?}"
    );
    terminal.write_all(b"\x03").unwrap();
    let _ = read_until(&mut terminal, "Input cleared", Duration::from_secs(3));

    terminal.write_all(b"prepare next\r").unwrap();
    let second = read_until(&mut terminal, "SECOND_TURN_DONE", Duration::from_secs(10));
    let mut suggestion = if second.contains("commit changes") {
        second
    } else {
        read_until(&mut terminal, "commit changes", Duration::from_secs(5))
    };
    if !suggestion.contains("Enter send") {
        suggestion.push_str(&read_until(
            &mut terminal,
            "Enter send",
            Duration::from_secs(3),
        ));
    }
    assert!(suggestion.contains("commit changes"));
    assert!(suggestion.contains("Enter send"));
    assert!(suggestion.contains("Tab/→ edit"));
    terminal.write_all(b"\r").unwrap();
    let accepted = read_until(
        &mut terminal,
        "SUGGESTION_ACCEPTED",
        Duration::from_secs(10),
    );
    assert!(accepted.contains("commit changes"));
    if !accepted.contains("push it") {
        let _ = read_until(&mut terminal, "push it", Duration::from_secs(5));
    }

    let requests = requests.lock().unwrap();
    assert_eq!(requests.len(), 6);
    assert!(requests[1].contains("\"tools\":[]"));
    assert!(requests[3].contains("\"tools\":[]"));
    assert!(requests[4].contains("commit changes"));
    drop(requests);

    exit_with_slash(&mut child, &mut terminal);
    server.join().unwrap();
}

#[test]
fn permission_escape_denies_only_the_action_and_keeps_the_tui_alive() {
    let _serial = serial_terminal_test();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let server = thread::spawn(move || {
        for response in [
            single_tool_stream("escape-denied-tool", "printf ESCAPE_TOOL_MUST_NOT_RUN"),
            text_stream("PERMISSION_DENIAL_CONTINUED"),
        ] {
            let (mut stream, _) = listener.accept().unwrap();
            let _ = read_request(&mut stream);
            write!(
                stream,
                "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
                response.len(),
                response
            )
            .unwrap();
        }
    });
    let base_url = format!("HARNESS_BASE_URL=http://{address}");
    let (mut child, mut terminal) = spawn_terminal(&[&base_url]);
    let _ = read_until(&mut terminal, "? for shortcuts", Duration::from_secs(5));
    set_terminal_size(&terminal, 50, 30);
    let _ = read_until(&mut terminal, "? for shortcuts", Duration::from_secs(3));

    terminal.write_all(b"request denied command\r").unwrap();
    let prompt = read_until(
        &mut terminal,
        "Do you want to proceed?",
        Duration::from_secs(5),
    );
    assert!(prompt.contains("Bash · Permission required"), "{prompt}");
    assert!(prompt.contains("Command"), "{prompt}");
    assert!(
        prompt.contains("$ printf ESCAPE_TOOL_MUST_NOT_RUN"),
        "{prompt}"
    );
    assert!(prompt.contains("Yes · allow once"), "{prompt}");
    assert!(!prompt.contains("Proposed action"), "{prompt}");
    assert!(!prompt.contains("{\"command\""), "{prompt}");
    assert_no_bare_line_feeds(prompt.as_bytes());

    terminal.write_all(b"\x1b").unwrap();
    let continued = read_until(
        &mut terminal,
        "PERMISSION_DENIAL_CONTINUED",
        Duration::from_secs(8),
    );
    assert!(continued.contains("Denied"), "{continued}");
    assert!(
        !continued.contains("ESCAPE_TOOL_MUST_NOT_RUN"),
        "{continued}"
    );
    if !continued.contains("? for shortcuts") {
        let _ = read_until(&mut terminal, "? for shortcuts", Duration::from_secs(3));
    }
    assert!(child.try_wait().unwrap().is_none());

    exit_with_slash(&mut child, &mut terminal);
    server.join().unwrap();
}

#[test]
fn permission_interrupt_rolls_back_turn_and_returns_to_composer() {
    let _serial = serial_terminal_test();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let server = thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let _ = read_request(&mut stream);
        let response = tool_use_stream();
        write!(
            stream,
            "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
            response.len(),
            response
        )
        .unwrap();
    });
    let base_url = format!("HARNESS_BASE_URL=http://{address}");
    let (mut child, mut terminal) = spawn_terminal(&[&base_url]);
    let _ = read_until(&mut terminal, "? for shortcuts", Duration::from_secs(5));
    terminal.write_all(b"run command\r").unwrap();
    let mut output = read_until(&mut terminal, "Permission required", Duration::from_secs(5));
    terminal.write_all(b"\x03").unwrap();
    output.push_str(&read_until(
        &mut terminal,
        "? for shortcuts",
        Duration::from_secs(5),
    ));
    assert!(output.contains("Interrupted"));
    assert_eq!(output.matches("Permission required").count(), 1);
    exit_with_slash(&mut child, &mut terminal);
    server.join().unwrap();
}

#[test]
fn ask_user_question_custom_text_reaches_the_model_and_restores_the_active_turn() {
    let _serial = serial_terminal_test();
    exercise_custom_question(false);
}

#[test]
fn ask_user_question_multi_select_keeps_labels_and_custom_text() {
    let _serial = serial_terminal_test();
    exercise_custom_question(true);
}

fn exercise_custom_question(multi: bool) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let followup_request = Arc::new(Mutex::new(String::new()));
    let captured = Arc::clone(&followup_request);
    let server = thread::spawn(move || {
        let (mut first, _) = listener.accept().unwrap();
        let _ = read_request(&mut first);
        let response = ask_user_question_stream(multi);
        write!(
            first,
            "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
            response.len(),
            response
        )
        .unwrap();

        let (mut second, _) = listener.accept().unwrap();
        *captured.lock().unwrap() = read_request(&mut second);
        let response = text_stream("ASK_USER_MODAL_DONE");
        write!(
            second,
            "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
            response.len(),
            response
        )
        .unwrap();
    });
    let base_url = format!("HARNESS_BASE_URL=http://{address}");
    let (mut child, mut terminal) = spawn_terminal(&[&base_url]);
    let _ = read_until(&mut terminal, "? for shortcuts", Duration::from_secs(5));
    set_terminal_size(&terminal, 50, 30);
    let _ = read_until(&mut terminal, "? for shortcuts", Duration::from_secs(3));

    terminal.write_all(b"ask me before continuing\r").unwrap();
    let prompt = read_until(&mut terminal, "Esc 取消", Duration::from_secs(5));
    wait_for_raw_mode(&terminal, Duration::from_secs(2));
    assert!(prompt.contains("[Layout]"), "{prompt}");
    assert!(prompt.contains("Keep lines"), "{prompt}");
    assert!(prompt.contains("Interrupt"), "{prompt}");
    assert!(!prompt.contains("Active-turn input cleared"));
    assert_no_bare_line_feeds(prompt.as_bytes());

    if multi {
        terminal.write_all(b" ").unwrap();
    }
    terminal.write_all(b"3").unwrap();
    read_until(&mut terminal, "> ", Duration::from_secs(3));
    terminal.write_all(b"\r").unwrap();
    read_until(&mut terminal, "请输入自定义答案", Duration::from_secs(3));
    terminal
        .write_all("自定义 \"quoted\" answer".as_bytes())
        .unwrap();
    if multi {
        read_until(&mut terminal, "quoted", Duration::from_secs(3));
        terminal.write_all(b"\x1b[B\r").unwrap();
        read_until(&mut terminal, "Review answers", Duration::from_secs(3));
        terminal.write_all(b"\r").unwrap();
    } else {
        terminal.write_all(b"\r").unwrap();
    }
    let completed = read_until(&mut terminal, "ASK_USER_MODAL_DONE", Duration::from_secs(8));
    assert!(completed.contains("ASK_USER_MODAL_DONE"));
    wait_for_raw_mode(&terminal, Duration::from_secs(2));
    let request = followup_request.lock().unwrap();
    let body: serde_json::Value =
        serde_json::from_str(request.split("\r\n\r\n").nth(1).unwrap()).unwrap();
    let result = body["messages"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|message| message["content"].as_array().into_iter().flatten())
        .find(|block| block["type"] == "tool_result")
        .unwrap();
    let answer = result["content"].as_str().unwrap();
    assert!(answer.contains("自定义 \\\"quoted\\\" answer"), "{answer}");
    assert!(!answer.contains("=\"3\""), "{answer}");
    assert_eq!(answer.contains("Keep lines,"), multi, "{answer}");
    drop(request);

    if !completed.contains("? for shortcuts") {
        let _ = read_until(&mut terminal, "? for shortcuts", Duration::from_secs(3));
    }
    exit_with_slash(&mut child, &mut terminal);
    server.join().unwrap();
}

#[test]
fn full_tool_output_can_be_expanded_during_and_after_the_turn() {
    let _serial = serial_terminal_test();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let (ready_tx, ready_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let server = thread::spawn(move || {
        let (mut first, _) = listener.accept().unwrap();
        read_request(&mut first);
        let response = single_tool_stream(
            "expanded-result",
            "printf 'line01\nline02\nline03\nline04\nline05\nline06\nline07\nline08\nline09\nline10\nFULL_TOOL_TAIL\n'",
        );
        write!(first, "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{response}", response.len()).unwrap();
        let (mut next, _) = listener.accept().unwrap();
        read_request(&mut next);
        ready_tx.send(()).unwrap();
        release_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        let response = text_stream("EXPANSION_DONE");
        write!(next, "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{response}", response.len()).unwrap();
    });
    let (mut child, mut terminal) = spawn_terminal_with_args(
        &[&format!("HARNESS_BASE_URL=http://{address}")],
        &["--dangerously-skip-permissions"],
    );
    read_until(&mut terminal, "bypass permissions", Duration::from_secs(5));
    wait_for_raw_mode(&terminal, Duration::from_secs(2));
    terminal.write_all(b"show a long tool result\r").unwrap();
    wait_for_request_while_reading(&mut terminal, &ready_rx, Duration::from_secs(5));
    terminal.write_all(b"\x0f").unwrap();
    read_until(&mut terminal, "FULL_TOOL_TAIL", Duration::from_secs(3));
    terminal.write_all(b"\x0f").unwrap();
    read_until(&mut terminal, "esc to interrupt", Duration::from_secs(3));
    release_tx.send(()).unwrap();
    read_until(&mut terminal, "EXPANSION_DONE", Duration::from_secs(5));
    wait_for_raw_mode(&terminal, Duration::from_secs(2));
    read_available(&mut terminal, Duration::from_millis(150));
    terminal.write_all(b"\x0f").unwrap();
    read_until(&mut terminal, "FULL_TOOL_TAIL", Duration::from_secs(3));
    terminal.write_all(b"\x0f").unwrap();
    read_until(
        &mut terminal,
        "Returned from transcript",
        Duration::from_secs(3),
    );
    exit_with_slash(&mut child, &mut terminal);
    server.join().unwrap();
}

#[test]
fn cancelling_question_keeps_the_session_usable_for_a_followup() {
    let _serial = serial_terminal_test();
    for cancel in [b"\x1b".as_slice(), b"\x03".as_slice()] {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let server = thread::spawn(move || {
            for response in [
                ask_user_question_stream(false),
                text_stream("QUESTION_CANCEL_CONTINUED"),
            ] {
                let (mut stream, _) = listener.accept().unwrap();
                read_request(&mut stream);
                write!(stream, "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{response}", response.len()).unwrap();
            }
        });
        let (mut child, mut terminal) =
            spawn_terminal(&[&format!("HARNESS_BASE_URL=http://{address}")]);
        read_command_ready(&mut terminal, "? for shortcuts");
        terminal.write_all(b"ask before proceeding\r").unwrap();
        read_until(&mut terminal, "Esc 取消", Duration::from_secs(5));
        terminal.write_all(cancel).unwrap();
        read_command_ready(&mut terminal, "Interrupted");
        terminal
            .write_all(b"continue after the cancelled question\r")
            .unwrap();
        read_command_ready(&mut terminal, "QUESTION_CANCEL_CONTINUED");
        exit_with_slash(&mut child, &mut terminal);
        server.join().unwrap();
    }
}

#[test]
fn exact_session_permission_is_reused_without_a_second_prompt() {
    let _serial = serial_terminal_test();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let server = thread::spawn(move || {
        for response in [
            single_tool_stream("session-tool-1", "printf session-grant-ok"),
            single_tool_stream("session-tool-2", "printf session-grant-ok"),
            text_stream("SESSION_GRANT_OK"),
        ] {
            let (mut stream, _) = listener.accept().unwrap();
            let _ = read_request(&mut stream);
            write!(
                stream,
                "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
                response.len(),
                response
            )
            .unwrap();
        }
    });
    let base_url = format!("HARNESS_BASE_URL=http://{address}");
    let (mut child, mut terminal) = spawn_terminal(&[&base_url]);
    let _ = read_until(&mut terminal, "? for shortcuts", Duration::from_secs(5));
    terminal.write_all(b"repeat exact action\r").unwrap();
    let mut output = read_until(
        &mut terminal,
        "Do you want to proceed?",
        Duration::from_secs(5),
    );
    assert!(output.contains("Bash · Permission required"), "{output}");
    assert!(output.contains("Yes · allow once"), "{output}");
    assert!(!output.contains("Proposed action"), "{output}");
    terminal.write_all(b"\x1b[B\r").unwrap();
    output.push_str(&read_until(
        &mut terminal,
        "SESSION_GRANT_OK",
        Duration::from_secs(10),
    ));
    assert!(
        output.matches("Permission required").count() <= 2,
        "{output}"
    );

    if !output.contains("? for shortcuts") {
        let _ = read_until(&mut terminal, "? for shortcuts", Duration::from_secs(3));
    }
    exit_with_slash(&mut child, &mut terminal);
    server.join().unwrap();
}

fn spawn_terminal(extra_env: &[&str]) -> (Child, File) {
    spawn_terminal_with_args(extra_env, &[])
}

#[test]
fn startup_screen_has_aligned_identity_model_workspace_and_composer() {
    let _serial = serial_terminal_test();
    let (mut child, mut terminal) = spawn_terminal(&["NO_COLOR="]);
    let output = read_until(&mut terminal, "? for shortcuts", Duration::from_secs(5));
    let mut screen = vt_screen::Screen::new(100, 30);
    screen.feed(&output);
    screen.capture("startup");
    let rendered = screen.text();
    assert!(
        rendered.contains("╭───────╮   open-agent-harness"),
        "{rendered}"
    );
    assert!(rendered.contains("│  >_   │"), "{rendered}");
    assert!(rendered.contains("❯"), "{rendered}");
    assert!(rendered.contains("? for shortcuts"), "{rendered}");
    exit_with_slash(&mut child, &mut terminal);
}

#[test]
fn multiline_followup_permission_and_tool_output_render_as_one_conversation() {
    let _serial = serial_terminal_test();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let (ready_tx, ready_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let server = thread::spawn(move || {
        for step in 0..3 {
            let (mut stream, _) = listener.accept().unwrap();
            let request = read_request(&mut stream);
            let body = match step {
                0 => {
                    ready_tx.send(()).unwrap();
                    release_rx.recv_timeout(Duration::from_secs(10)).unwrap();
                    text_stream("First turn finished.")
                }
                1 => {
                    assert!(request.contains("line one\\nline two"), "{request}");
                    single_tool_stream(
                        "render-output",
                        "printf 'first output\\nsecond output\\nthird output\\nfourth output\\n'",
                    )
                }
                _ => text_stream(
                    "## Summary\n\n- Preserved the multiline follow-up.\n- Rendered the command output.\n\nWORKFLOW_COMPLETE",
                ),
            };
            write!(stream, "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len()).unwrap();
        }
    });
    let base_url = format!("HARNESS_BASE_URL=http://{address}");
    let (mut child, mut terminal) = spawn_terminal(&[&base_url, "NO_COLOR="]);
    let mut output = read_until(&mut terminal, "? for shortcuts", Duration::from_secs(5));
    wait_for_raw_mode(&terminal, Duration::from_secs(2));
    terminal.write_all(b"show workflow\r").unwrap();
    output.push_str(&read_until(
        &mut terminal,
        "esc to interrupt",
        Duration::from_secs(5),
    ));
    output.push_str(&wait_for_request_while_reading(
        &mut terminal,
        &ready_rx,
        Duration::from_secs(5),
    ));
    terminal
        .write_all(b"\x1b[200~line one\nline two\x1b[201~")
        .unwrap();
    output.push_str(&read_until(
        &mut terminal,
        "line two",
        Duration::from_secs(3),
    ));
    let mut active = vt_screen::Screen::new(100, 30);
    active.feed(&output);
    active.capture("active-multiline");
    assert!(active.text().contains("line one\n  line two"));
    terminal.write_all(b"\r").unwrap();
    output.push_str(&read_until(
        &mut terminal,
        "Queued for the next turn",
        Duration::from_secs(3),
    ));
    release_tx.send(()).unwrap();
    output.push_str(&read_until(
        &mut terminal,
        "Do you want to proceed?",
        Duration::from_secs(5),
    ));
    let mut permission = vt_screen::Screen::new(100, 30);
    permission.feed(&output);
    permission.capture("permission");
    assert!(permission.text().contains("1. Yes"));
    terminal.write_all(b"1\r").unwrap();
    output.push_str(&read_until(
        &mut terminal,
        "WORKFLOW_COMPLETE",
        Duration::from_secs(5),
    ));
    if !output.ends_with("? for shortcuts") {
        output.push_str(&read_available(&mut terminal, Duration::from_millis(150)));
    }
    let mut complete = vt_screen::Screen::new(100, 30);
    complete.feed(&output);
    complete.capture("conversation");
    let visible = complete.text();
    assert!(
        visible
            .contains("⎿  first output\n     second output\n     third output\n     fourth output"),
        "{visible}"
    );
    assert_eq!(visible.matches("WORKFLOW_COMPLETE").count(), 1, "{visible}");
    assert!(!visible.contains("Working…"), "{visible}");
    exit_with_slash(&mut child, &mut terminal);
    server.join().unwrap();
}

#[test]
fn closing_terminal_exits_even_when_sighup_delivery_is_blocked() {
    let _serial = serial_terminal_test();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let address = listener.local_addr().unwrap();
    let (request_seen_tx, request_seen_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let server = thread::spawn(move || {
        let started = Instant::now();
        let (mut stream, _) = loop {
            match listener.accept() {
                Ok(connection) => break connection,
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    assert!(started.elapsed() < Duration::from_secs(10));
                    thread::sleep(Duration::from_millis(20));
                }
                Err(error) => panic!("terminal disconnect server failed: {error}"),
            }
        };
        let _ = read_request(&mut stream);
        request_seen_tx.send(()).unwrap();
        let _ = release_rx.recv_timeout(Duration::from_secs(5));
    });
    let base_url = format!("HARNESS_BASE_URL=http://{address}");
    let (mut child, mut terminal) = spawn_terminal_with_options(&[&base_url], &[], true);
    let _ = read_until(&mut terminal, "? for shortcuts", Duration::from_secs(5));
    wait_for_raw_mode(&terminal, Duration::from_secs(2));
    terminal.write_all(b"keep the request active\r").unwrap();
    let _ = read_until(&mut terminal, "esc to interrupt", Duration::from_secs(3));
    wait_for_request_while_reading(&mut terminal, &request_seen_rx, Duration::from_secs(10));

    drop(terminal);
    let status = wait_for_exit(&mut child, None, Duration::from_secs(3));
    assert_eq!(status.code(), Some(128 + libc::SIGHUP));
    release_tx.send(()).unwrap();
    server.join().unwrap();
}

fn wait_for_request_while_reading(
    terminal: &mut File,
    ready: &mpsc::Receiver<()>,
    timeout: Duration,
) -> String {
    let started = Instant::now();
    let mut output = String::new();
    loop {
        match ready.try_recv() {
            Ok(()) => return output,
            Err(mpsc::TryRecvError::Disconnected) => panic!("mock server disconnected: {output}"),
            Err(mpsc::TryRecvError::Empty) => {}
        }
        assert!(
            started.elapsed() < timeout,
            "request not received: {output}"
        );
        // A real terminal keeps consuming output. Pausing the PTY reader while
        // waiting for HTTP can block a complete render frame before send().
        output.push_str(&read_available(terminal, Duration::from_millis(20)));
    }
}

fn serial_terminal_test() -> MutexGuard<'static, ()> {
    static SERIAL: OnceLock<Mutex<()>> = OnceLock::new();
    SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn spawn_terminal_with_args(extra_env: &[&str], extra_args: &[&str]) -> (Child, File) {
    spawn_terminal_with_options(extra_env, extra_args, false)
}

fn spawn_terminal_with_options(
    extra_env: &[&str],
    extra_args: &[&str],
    block_sighup: bool,
) -> (Child, File) {
    spawn_terminal_in(extra_env, extra_args, block_sighup, None)
}

fn spawn_terminal_in(
    extra_env: &[&str],
    extra_args: &[&str],
    block_sighup: bool,
    cwd: Option<&std::path::Path>,
) -> (Child, File) {
    let mut master = -1;
    let mut slave = -1;
    let size = libc::winsize {
        ws_row: 30,
        ws_col: 100,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    let size_ptr = std::ptr::addr_of!(size).cast_mut();
    let result = unsafe {
        libc::openpty(
            &mut master,
            &mut slave,
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            size_ptr,
        )
    };
    assert_eq!(result, 0, "{}", io::Error::last_os_error());
    let descriptor_flags = unsafe { libc::fcntl(master, libc::F_GETFD) };
    assert!(descriptor_flags >= 0, "{}", io::Error::last_os_error());
    assert_eq!(
        unsafe { libc::fcntl(master, libc::F_SETFD, descriptor_flags | libc::FD_CLOEXEC,) },
        0,
        "{}",
        io::Error::last_os_error()
    );
    let stdout = unsafe { libc::dup(slave) };
    let stderr = unsafe { libc::dup(slave) };
    assert!(stdout >= 0 && stderr >= 0);

    let mut command = Command::new(env!("CARGO_BIN_EXE_open-agent-harness"));
    command.arg("--bare");
    if !extra_args.contains(&"--session-state-root") {
        command.arg("--no-session-persistence");
    }
    if let Some(cwd) = cwd {
        command.current_dir(cwd);
    }
    command
        .args(extra_args)
        .env("NO_COLOR", "1")
        .env_remove("HARNESS_API_KEY")
        .env_remove("HARNESS_AUTH_TOKEN")
        .stdin(unsafe { Stdio::from_raw_fd(slave) })
        .stdout(unsafe { Stdio::from_raw_fd(stdout) })
        .stderr(unsafe { Stdio::from_raw_fd(stderr) });
    for entry in extra_env {
        let (name, value) = entry.split_once('=').unwrap();
        if name == "NO_COLOR" && value.is_empty() {
            command.env_remove(name);
        } else {
            command.env(name, value);
        }
    }
    unsafe {
        command.pre_exec(move || {
            if libc::setsid() < 0 {
                return Err(io::Error::last_os_error());
            }
            if libc::ioctl(libc::STDIN_FILENO, libc::TIOCSCTTY as _, 0) < 0 {
                return Err(io::Error::last_os_error());
            }
            if block_sighup {
                let mut signals = std::mem::zeroed::<libc::sigset_t>();
                if libc::sigemptyset(&mut signals) < 0
                    || libc::sigaddset(&mut signals, libc::SIGHUP) < 0
                    || libc::sigprocmask(libc::SIG_BLOCK, &signals, std::ptr::null_mut()) < 0
                {
                    return Err(io::Error::last_os_error());
                }
            }
            Ok(())
        });
    }
    let child = command.spawn().unwrap();
    let flags = unsafe { libc::fcntl(master, libc::F_GETFL) };
    assert!(flags >= 0);
    assert_eq!(
        unsafe { libc::fcntl(master, libc::F_SETFL, flags | libc::O_NONBLOCK) },
        0
    );
    (child, unsafe { File::from_raw_fd(master) })
}

fn read_until(terminal: &mut File, needle: &str, timeout: Duration) -> String {
    let started = Instant::now();
    let mut output = Vec::new();
    let mut buffer = [0u8; 8192];
    while started.elapsed() < timeout {
        match terminal.read(&mut buffer) {
            Ok(0) => break,
            Ok(count) => {
                output.extend_from_slice(&buffer[..count]);
                if let Ok(text) = std::str::from_utf8(&output) {
                    if text.contains(needle) {
                        return text.to_owned();
                    }
                }
            }
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_millis(20));
            }
            Err(error) if error.raw_os_error() == Some(libc::EIO) => {
                thread::sleep(Duration::from_millis(20));
            }
            Err(error) => panic!("terminal read failed: {error}"),
        }
    }
    panic!(
        "terminal output did not contain {needle:?}: {}",
        String::from_utf8_lossy(&output)
    )
}

fn read_command_ready(terminal: &mut File, needle: &str) -> String {
    let mut output = read_until(terminal, needle, Duration::from_secs(5));
    let deadline = Instant::now() + Duration::from_secs(5);
    while !output.contains("? for shortcuts")
        && !output.contains("Restored message draft")
        && !output.contains("on (shift+tab to cycle)")
    {
        assert!(
            Instant::now() < deadline,
            "composer did not return after {needle:?}: {output}"
        );
        output.push_str(&read_available(terminal, Duration::from_millis(20)));
    }
    wait_for_raw_mode(terminal, Duration::from_secs(2));
    output
}

fn read_available(terminal: &mut File, timeout: Duration) -> String {
    let started = Instant::now();
    let mut output = Vec::new();
    let mut buffer = [0u8; 8192];
    while started.elapsed() < timeout
        || (std::str::from_utf8(&output).is_err()
            && started.elapsed() < timeout + Duration::from_millis(200))
    {
        match terminal.read(&mut buffer) {
            Ok(0) => break,
            Ok(count) => output.extend_from_slice(&buffer[..count]),
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_millis(10));
            }
            Err(error) if error.raw_os_error() == Some(libc::EIO) => {
                thread::sleep(Duration::from_millis(10));
            }
            Err(error) => panic!("terminal read failed: {error}"),
        }
    }
    String::from_utf8(output).expect("PTY observation ended inside a UTF-8 character")
}

fn open_slash_palette(terminal: &mut File) -> String {
    let mut output = String::new();
    for _ in 0..5 {
        // Synthetic PTYs can race an injected byte with a termios transition
        // between prompt-boundary raw-mode guards. Clear before retrying.
        terminal.write_all(b"\x15/").unwrap();
        output.push_str(&read_available(terminal, Duration::from_millis(500)));
        if output.contains("/clear") {
            return output;
        }
    }
    panic!("slash palette did not open: {output}")
}

fn wait_for_exit(
    child: &mut Child,
    mut terminal: Option<&mut File>,
    timeout: Duration,
) -> std::process::ExitStatus {
    let started = Instant::now();
    while started.elapsed() < timeout {
        if let Some(status) = child.try_wait().unwrap() {
            return status;
        }
        if let Some(terminal) = terminal.as_deref_mut() {
            let mut output = [0u8; 8192];
            loop {
                match terminal.read(&mut output) {
                    Ok(0) => break,
                    Ok(_) => continue,
                    Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
                    Err(error) if error.raw_os_error() == Some(libc::EIO) => break,
                    Err(error) => panic!("terminal read failed while awaiting exit: {error}"),
                }
            }
        }
        thread::sleep(Duration::from_millis(20));
    }
    let _ = child.kill();
    panic!("terminal child did not exit")
}

fn wait_for_raw_mode(terminal: &File, timeout: Duration) {
    let started = Instant::now();
    while started.elapsed() < timeout {
        let mut state = std::mem::MaybeUninit::<libc::termios>::uninit();
        let result = unsafe { libc::tcgetattr(terminal.as_raw_fd(), state.as_mut_ptr()) };
        if result == 0 {
            let state = unsafe { state.assume_init() };
            if state.c_lflag & (libc::ICANON | libc::ECHO) == 0 {
                return;
            }
        }
        thread::sleep(Duration::from_millis(10));
    }
    panic!("PTY did not enter raw mode before injected input")
}

fn exit_with_slash(child: &mut Child, terminal: &mut File) {
    wait_for_raw_mode(terminal, Duration::from_secs(2));
    terminal.write_all(b"\x15/exit\r").unwrap();
    assert!(wait_for_exit(child, Some(terminal), Duration::from_secs(3)).success());
}

fn assert_no_bare_line_feeds(output: &[u8]) {
    for (index, byte) in output.iter().enumerate() {
        if *byte == b'\n' {
            assert!(
                index > 0 && output[index - 1] == b'\r',
                "raw-mode PTY output contained a bare line feed: {:?}",
                String::from_utf8_lossy(output)
            );
        }
    }
}

fn set_terminal_size(terminal: &File, columns: u16, rows: u16) {
    let size = libc::winsize {
        ws_row: rows,
        ws_col: columns,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    let result = unsafe { libc::ioctl(terminal.as_raw_fd(), libc::TIOCSWINSZ as _, &size) };
    assert_eq!(result, 0, "{}", io::Error::last_os_error());
}

fn tool_use_stream() -> String {
    [
        serde_json::json!({"type":"message_start","message":{
            "type":"message","role":"assistant","id":"permission-turn","content":[],"usage":{}
        }}),
        serde_json::json!({"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"permission-tool","name":"Bash","input":{}}}),
        serde_json::json!({"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{\"command\":\"printf should-not-run\"}"}}),
        serde_json::json!({"type":"content_block_stop","index":0}),
        serde_json::json!({"type":"content_block_start","index":1,"content_block":{"type":"tool_use","id":"must-not-run","name":"Bash","input":{}}}),
        serde_json::json!({"type":"content_block_delta","index":1,"delta":{"type":"input_json_delta","partial_json":"{\"command\":\"printf second-command-must-not-run\"}"}}),
        serde_json::json!({"type":"content_block_stop","index":1}),
        serde_json::json!({"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{}}),
        serde_json::json!({"type":"message_stop"}),
    ]
    .into_iter()
    .fold(String::new(), |mut body, value| {
        write!(body, "data: {value}\n\n").expect("writing to a String cannot fail");
        body
    })
}

fn single_tool_stream(id: &str, command: &str) -> String {
    named_tool_stream(id, "Bash", serde_json::json!({"command": command}))
}

fn named_tool_stream(id: &str, name: &str, input: serde_json::Value) -> String {
    [
        serde_json::json!({"type":"message_start","message":{
            "type":"message","role":"assistant","id":format!("message-{id}"),"content":[],"usage":{}
        }}),
        serde_json::json!({"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":id,"name":name,"input":{}}}),
        serde_json::json!({"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":input.to_string()}}),
        serde_json::json!({"type":"content_block_stop","index":0}),
        serde_json::json!({"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{}}),
        serde_json::json!({"type":"message_stop"}),
    ]
    .into_iter()
    .fold(String::new(), |mut body, value| {
        write!(body, "data: {value}\n\n").expect("writing to a String cannot fail");
        body
    })
}

fn ask_user_question_stream(multi: bool) -> String {
    let input = serde_json::json!({
        "questions": [{
            "question": "Which terminal behavior should remain stable while the model is running?",
            "header": "Layout",
            "options": [
                {
                    "label": "Keep lines",
                    "description": "Keep the two composer rules and wrap every option inside the terminal width."
                },
                {
                    "label": "Interrupt",
                    "description": "Allow Escape to stop the active model request immediately."
                }
            ],
            "multiSelect": multi
        }]
    });
    ask_user_question_input_stream(input)
}

fn ask_user_question_input_stream(input: serde_json::Value) -> String {
    [
        serde_json::json!({"type":"message_start","message":{
            "type":"message","role":"assistant","id":"ask-user-turn","content":[],"usage":{}
        }}),
        serde_json::json!({"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"ask-user-tool","name":"AskUserQuestion","input":{}}}),
        serde_json::json!({"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":input.to_string()}}),
        serde_json::json!({"type":"content_block_stop","index":0}),
        serde_json::json!({"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{}}),
        serde_json::json!({"type":"message_stop"}),
    ]
    .into_iter()
    .fold(String::new(), |mut body, value| {
        write!(body, "data: {value}\n\n").expect("writing to a String cannot fail");
        body
    })
}

fn text_stream(text: &str) -> String {
    [
        serde_json::json!({"type":"message_start","message":{
            "type":"message","role":"assistant","id":"session-final","content":[],"usage":{}
        }}),
        serde_json::json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}),
        serde_json::json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":text}}),
        serde_json::json!({"type":"content_block_stop","index":0}),
        serde_json::json!({"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{}}),
        serde_json::json!({"type":"message_stop"}),
    ]
    .into_iter()
    .fold(String::new(), |mut body, value| {
        write!(body, "data: {value}\n\n").expect("writing to a String cannot fail");
        body
    })
}

fn empty_refusal_stream() -> String {
    [
        serde_json::json!({"type":"message_start","message":{
            "type":"message","role":"assistant","id":"refusal-turn","content":[],
            "usage":{"input_tokens":11,"output_tokens":0}
        }}),
        serde_json::json!({"type":"message_delta","delta":{"stop_reason":"refusal"},
            "usage":{"output_tokens":0}
        }),
        serde_json::json!({"type":"message_stop"}),
    ]
    .into_iter()
    .fold(String::new(), |mut body, value| {
        write!(body, "data: {value}\n\n").expect("writing to a String cannot fail");
        body
    })
}

fn read_request(stream: &mut std::net::TcpStream) -> String {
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
    let length = headers
        .lines()
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.eq_ignore_ascii_case("content-length")
                .then(|| value.trim().parse::<usize>().unwrap())
        })
        .unwrap();
    while buffer.len() < header_end + length {
        let count = stream.read(&mut chunk).unwrap();
        assert!(count > 0);
        buffer.extend_from_slice(&chunk[..count]);
    }
    String::from_utf8_lossy(&buffer).into_owned()
}
