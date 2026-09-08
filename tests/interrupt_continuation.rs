use std::{
    io::{Read, Write},
    net::{TcpListener, TcpStream},
    sync::{Arc, Mutex},
    thread,
    time::{Duration, Instant},
};

use open_agent_harness::{
    api::ModelClient,
    config::EndpointConfig,
    file_history::FileHistory,
    permissions::{PermissionManager, PermissionMode},
    protocol::{ApiFormat, ChatTokensField},
    query::{QueryEngine, QueryEvent, QueryOptions, TextDeltaSink},
    tools::{ToolContext, ToolRegistry},
};
use serde_json::{Value, json};

fn request(stream: &mut TcpStream) -> Value {
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let mut data = Vec::new();
    let mut chunk = [0; 4096];
    let end = loop {
        let n = stream.read(&mut chunk).unwrap();
        assert!(n > 0 && data.len() < 1024 * 1024);
        data.extend_from_slice(&chunk[..n]);
        if let Some(at) = data.windows(4).position(|p| p == b"\r\n\r\n") {
            break at + 4;
        }
    };
    let length: usize = String::from_utf8_lossy(&data[..end])
        .lines()
        .find_map(|line| {
            let (key, value) = line.split_once(':')?;
            key.eq_ignore_ascii_case("content-length")
                .then(|| value.trim().parse().unwrap())
        })
        .unwrap();
    assert!(length < 1024 * 1024);
    while data.len() < end + length {
        let n = stream.read(&mut chunk).unwrap();
        assert!(n > 0);
        data.extend_from_slice(&chunk[..n]);
    }
    serde_json::from_slice(&data[end..end + length]).unwrap()
}

fn response(stream: &mut TcpStream, content: Value, stop: &str) {
    let body = json!({"type":"message", "role":"assistant", "id":"fixture",
        "content":content, "stop_reason":stop})
    .to_string();
    write!(stream, "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len()).unwrap();
}

fn accept_with_deadline(listener: &TcpListener) -> TcpStream {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match listener.accept() {
            Ok((stream, _)) => {
                stream.set_nonblocking(false).unwrap();
                return stream;
            }
            Err(error)
                if error.kind() == std::io::ErrorKind::WouldBlock && Instant::now() < deadline =>
            {
                thread::sleep(Duration::from_millis(10))
            }
            Err(error) => panic!("mock request did not arrive: {error}"),
        }
    }
}

fn engine(
    address: std::net::SocketAddr,
    workspace: &std::path::Path,
    history: &std::path::Path,
    sink: Option<TextDeltaSink>,
) -> QueryEngine {
    let context = ToolContext::new(
        workspace.to_owned(),
        PermissionManager::new(PermissionMode::BypassPermissions, false, vec![], vec![]),
    );
    context.set_file_history(
        FileHistory::create_in(workspace, uuid::Uuid::new_v4(), history, true).unwrap(),
    );
    QueryEngine::new(
        ModelClient::new(EndpointConfig {
            token: None,
            base_url: format!("http://{address}"),
            messages_path: "/v1/messages".to_owned(),
            api_format: ApiFormat::Messages,
            stream: true,
            chat_tokens_field: ChatTokensField::MaxCompletionTokens,
            include_stream_usage: true,
            allow_env_proxy: false,
        })
        .unwrap(),
        ToolRegistry::default(),
        context,
        QueryOptions {
            model: "fixture".to_owned(),
            max_tokens: 1024,
            system: "local fixture".to_owned(),
            messages: vec![],
            debug: false,
            text_delta_sink: sink,
            compact_config: None,
        },
    )
}

#[tokio::test]
async fn user_interrupt_preserves_completed_write_partial_text_and_followup_context() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let server = thread::spawn(move || {
        let (mut first, _) = listener.accept().unwrap();
        request(&mut first);
        response(
            &mut first,
            json!([{"type":"tool_use", "id":"write", "name":"Write",
            "input":{"file_path":"result.txt", "content":"completed work"}}]),
            "tool_use",
        );
        drop(first);
        let (mut second, _) = listener.accept().unwrap();
        request(&mut second);
        write!(
            second,
            "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\nconnection: close\r\n\r\n"
        )
        .unwrap();
        for event in [
            json!({"type":"message_start","message":{"type":"message","role":"assistant","id":"partial","content":[]}}),
            json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}),
            json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"Partial explanation retained"}}),
        ] {
            write!(second, "data: {event}\n\n").unwrap();
        }
        second.flush().unwrap();
        let mut byte = [0];
        let _ = second.read(&mut byte);
        drop(second);
        let (mut third, _) = listener.accept().unwrap();
        let continued = request(&mut third);
        let messages = continued["messages"].to_string();
        assert!(messages.contains("make a result"), "{messages}");
        assert!(
            messages.contains("Partial explanation retained"),
            "{messages}"
        );
        assert!(
            messages.contains("Completed work is retained"),
            "{messages}"
        );
        assert!(messages.contains("tool_result"), "{messages}");
        response(
            &mut third,
            json!([{"type":"text", "text":"continued"}]),
            "end_turn",
        );
    });
    let workspace = tempfile::tempdir().unwrap();
    let history = tempfile::tempdir().unwrap();
    let (cancel_tx, cancel_rx) = tokio::sync::oneshot::channel();
    let cancel = Mutex::new(Some(cancel_tx));
    let mut engine = engine(
        address,
        workspace.path(),
        history.path(),
        Some(Arc::new(move |text| {
            if text.contains("Partial explanation") {
                if let Some(sender) = cancel.lock().unwrap().take() {
                    let _ = sender.send(());
                }
            }
        })),
    );
    assert!(
        engine
            .run_turn_content_cancellable(json!("make a result"), async {
                let _ = cancel_rx.await;
            })
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        std::fs::read_to_string(workspace.path().join("result.txt")).unwrap(),
        "completed work"
    );
    let retained = engine.take_interrupted_turn().unwrap();
    assert!(
        serde_json::to_string(&retained.new_messages)
            .unwrap()
            .contains("Partial explanation retained")
    );
    assert!(engine.take_interrupted_turn().is_none());
    assert!(engine.last_checkpoint().is_some());
    assert_eq!(
        engine.run_turn("continue".to_owned()).await.unwrap().text,
        "continued"
    );
    engine.shutdown().await;
    server.join().unwrap();
}

#[tokio::test]
async fn interrupted_tool_batch_keeps_finished_results_and_repairs_pending_pairs() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    listener.set_nonblocking(true).unwrap();
    let server = thread::spawn(move || {
        let mut stream = accept_with_deadline(&listener);
        request(&mut stream);
        response(
            &mut stream,
            json!([
                {"type":"tool_use", "id":"write", "name":"Write", "input":{"file_path":"result.txt", "content":"kept"}},
                {"type":"tool_use", "id":"pending", "name":"Bash", "input":{"command":"sleep 10"}},
            ]),
            "tool_use",
        );
        drop(stream);
        let mut continued = accept_with_deadline(&listener);
        let body = request(&mut continued);
        let messages = body["messages"].as_array().unwrap();
        for message in messages {
            if message["role"] != "user" {
                continue;
            }
            let Some(blocks) = message["content"].as_array() else {
                continue;
            };
            if blocks.iter().any(|block| block["type"] == "tool_result") {
                assert!(blocks.iter().all(|block| block["type"] == "tool_result"));
            }
        }
        assert!(
            body["messages"]
                .to_string()
                .contains("Completed work is retained")
        );
        response(
            &mut continued,
            json!([{"type":"text","text":"continued after interruption"}]),
            "end_turn",
        );
    });
    let workspace = tempfile::tempdir().unwrap();
    let history = tempfile::tempdir().unwrap();
    let (cancel_tx, cancel_rx) = tokio::sync::oneshot::channel();
    let cancel = Mutex::new(Some(cancel_tx));
    let mut engine = engine(address, workspace.path(), history.path(), None);
    engine.set_event_sink(Some(Arc::new(move |event| {
        if matches!(event, QueryEvent::ToolStarted { name, .. } if name == "Bash") {
            if let Some(sender) = cancel.lock().unwrap().take() {
                let _ = sender.send(());
            }
        }
    })));
    assert!(
        engine
            .run_turn_content_cancellable(json!("write then wait"), async {
                let _ = cancel_rx.await;
            })
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        std::fs::read_to_string(workspace.path().join("result.txt")).unwrap(),
        "kept"
    );
    let results = engine
        .messages
        .iter()
        .filter_map(|message| message.content.as_array())
        .flatten()
        .filter(|block| block["type"] == "tool_result")
        .collect::<Vec<_>>();
    assert_eq!(results.len(), 2);
    assert_eq!(results[0]["tool_use_id"], "write");
    assert_eq!(results[0]["is_error"], false);
    assert_eq!(results[1]["tool_use_id"], "pending");
    assert_eq!(results[1]["is_error"], true);
    let checkpoint = engine.last_checkpoint().unwrap();
    assert_eq!(
        engine
            .run_turn("continue after cancellation".into())
            .await
            .unwrap()
            .text,
        "continued after interruption"
    );
    server.join().unwrap();
    engine.rewind_files(checkpoint).unwrap();
    assert!(!workspace.path().join("result.txt").exists());
    engine.shutdown().await;
}
