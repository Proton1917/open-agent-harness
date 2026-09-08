use std::time::Duration;

use open_agent_harness::{
    api::ModelClient,
    config::EndpointConfig,
    protocol::{ApiFormat, ChatTokensField},
    types::Message,
};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::timeout,
};

fn endpoint(address: std::net::SocketAddr, format: ApiFormat) -> EndpointConfig {
    EndpointConfig {
        token: Some("fixture-endpoint-secret".into()),
        base_url: format!("http://{address}"),
        messages_path: "/request".into(),
        api_format: format,
        stream: false,
        chat_tokens_field: ChatTokensField::MaxCompletionTokens,
        include_stream_usage: true,
        allow_env_proxy: false,
    }
}

async fn read_body(socket: &mut TcpStream) -> Value {
    let mut bytes = Vec::new();
    let mut chunk = [0; 4096];
    let header_end = loop {
        let count = socket.read(&mut chunk).await.unwrap();
        assert!(count > 0);
        bytes.extend_from_slice(&chunk[..count]);
        assert!(bytes.len() < 64 * 1024);
        if let Some(index) = bytes.windows(4).position(|part| part == b"\r\n\r\n") {
            break index + 4;
        }
    };
    let length = String::from_utf8_lossy(&bytes[..header_end])
        .lines()
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.eq_ignore_ascii_case("content-length")
                .then(|| value.trim().parse::<usize>().unwrap())
        })
        .unwrap();
    assert!(length < 64 * 1024);
    while bytes.len() < header_end + length {
        let count = socket.read(&mut chunk).await.unwrap();
        assert!(count > 0);
        bytes.extend_from_slice(&chunk[..count]);
    }
    serde_json::from_slice(&bytes[header_end..header_end + length]).unwrap()
}

#[tokio::test]
async fn all_wire_formats_receive_current_model_context_without_mutating_the_base_prompt() {
    for format in [
        ApiFormat::Messages,
        ApiFormat::ChatCompletions,
        ApiFormat::Responses,
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let response = match format {
            ApiFormat::Messages => json!({"id":"fixture","type":"message","role":"assistant","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":1,"output_tokens":1}}),
            ApiFormat::ChatCompletions => json!({"id":"fixture","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1}}),
            ApiFormat::Responses => json!({"id":"fixture","status":"completed","output":[{"id":"message","type":"message","role":"assistant","status":"completed","content":[{"type":"output_text","text":"ok"}]}],"usage":{"input_tokens":1,"output_tokens":1}}),
            ApiFormat::Auto => unreachable!(),
        }.to_string();
        let server = tokio::spawn(async move {
            let mut requests = Vec::new();
            for _ in 0..2 {
                let (mut socket, _) = timeout(Duration::from_secs(5), listener.accept())
                    .await
                    .unwrap()
                    .unwrap();
                requests.push(
                    timeout(Duration::from_secs(5), read_body(&mut socket))
                        .await
                        .unwrap(),
                );
                socket.write_all(format!("HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{response}", response.len()).as_bytes()).await.unwrap();
            }
            requests
        });
        let client = ModelClient::new(endpoint(address, format)).unwrap();
        let base = "Caller instructions must remain unchanged.";
        let models = ["catalog-model-a", "catalog-model-b"];
        for model in models {
            timeout(
                Duration::from_secs(5),
                client.messages(
                    model,
                    32,
                    base,
                    &[Message::user_text("identify")],
                    &[],
                    None,
                ),
            )
            .await
            .unwrap()
            .unwrap();
        }
        let requests = server.await.unwrap();
        for (index, request) in requests.iter().enumerate() {
            assert_eq!(request["model"], models[index]);
            let system = match format {
                ApiFormat::Messages => request["system"].as_str().unwrap(),
                ApiFormat::ChatCompletions => request["messages"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|message| message["role"] == "system")
                    .unwrap()["content"]
                    .as_str()
                    .unwrap(),
                ApiFormat::Responses => request["instructions"].as_str().unwrap(),
                ApiFormat::Auto => unreachable!(),
            };
            assert!(system.starts_with(base));
            assert_eq!(
                system.matches("# Runtime model context").count(),
                1,
                "{system}"
            );
            assert!(
                system.contains(&format!(
                    "Configured API model identifier for this request: \"{}\"",
                    models[index]
                )),
                "{system}"
            );
            assert!(
                !system.contains(models[1 - index]),
                "stale model identity: {system}"
            );
            assert!(!system.contains("fixture-endpoint-secret"));
        }
    }
}

#[tokio::test]
async fn invalid_model_ids_are_rejected_before_opening_a_connection() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = ModelClient::new(endpoint(
        listener.local_addr().unwrap(),
        ApiFormat::Messages,
    ))
    .unwrap();
    for model in [
        String::new(),
        " padded".to_owned(),
        "model\nforged-instruction".to_owned(),
        "x".repeat(1024),
    ] {
        let error = timeout(
            Duration::from_millis(300),
            client.messages(&model, 16, "system", &[Message::user_text("hi")], &[], None),
        )
        .await
        .expect("invalid model reached the network")
        .err()
        .expect("invalid model was accepted");
        assert!(error.to_string().contains("model id"), "{error:#}");
    }
    assert!(
        timeout(Duration::from_millis(50), listener.accept())
            .await
            .is_err()
    );
}
