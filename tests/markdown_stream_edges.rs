use open_agent_harness::markdown::{MarkdownRenderOptions, StreamingMarkdown, render_markdown};

#[test]
fn incremental_frames_match_one_shot_at_every_character() {
    let sources = [
        "",
        "   \n\t\n",
        "# 标题\n\n- α\n- 👨‍👩‍👧‍👦\n\n```rust\nfn main() {}\n```\n\ntail",
        "first\n\nsecond\n\nthird\n\nfourth",
        "heading\n---\n\nnext",
        "- first\n\n- second\n\nparagraph",
        "[docs][ref]\n\nnext\n\n[ref]: http://127.0.0.1:9/docs\n\nlast",
        "before\n\n| a | b |\n|---|---|\n| 中 | 文 |\n\nafter",
        "first\r\n\r\nsecond\r\n\r\nthird",
        "intro\n\n[ref]: http://127.0.0.1:9/docs\n\n[docs][ref]\n\ntail",
        "first\n\n```rust\nlet a = [1, 2];\n```\n\ntail",
        "- **first**\n  - nested\n\n  second paragraph\n\nafter",
        "# one\n## two\n> quote\n> next\n\nlast",
        "before\n\n| a | b |\n|---|---|\n| | |\n\nafter",
    ];
    for columns in [1, 2, 8, 24, 80] {
        let options = MarkdownRenderOptions {
            columns,
            syntax_highlighting: true,
        };
        for source in sources {
            let mut stream = StreamingMarkdown::new(options);
            let mut committed = Vec::new();
            for (offset, character) in source.char_indices() {
                let end = offset + character.len_utf8();
                let frame = stream.append(&source[offset..end]);
                assert!(frame.stable.lines.starts_with(&committed));
                committed = frame.stable.lines.clone();
                assert_eq!(
                    frame.combined(),
                    render_markdown(&source[..end], options),
                    "columns={columns}, source={source:?}, end={end}"
                );
            }
        }
    }
}

#[test]
fn code_and_inline_link_brackets_do_not_delay_stable_output() {
    let mut stream = StreamingMarkdown::new(MarkdownRenderOptions::default());
    let frame = stream.append(
        "intro\n\n```rust\nlet a = [1, 2];\n```\n\n[docs](http://127.0.0.1:9/docs)\n\n`[literal]` and \\[escaped]\n\ntail",
    );
    let stable = frame.stable.plain_text();
    assert!(stable.contains("let a = [1, 2];"));
    assert!(stable.contains("docs"));
    assert!(stable.contains("[literal] and [escaped]"));
    assert_eq!(frame.unstable.plain_text(), "tail");
    assert_eq!(frame.combined(), stream.finish());
}

#[test]
fn truncated_stream_remains_an_exact_prefix() {
    let mut stream = StreamingMarkdown::with_max_source_bytes(MarkdownRenderOptions::default(), 7);
    stream.append("你好世");
    stream.append("x");
    assert_eq!(stream.source(), "你好");
    let replaced = stream.replace("ok");
    assert!(!replaced.truncated);
    assert_eq!(replaced.combined().plain_text(), "ok");
}
