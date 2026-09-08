pub struct Screen {
    parser: vt100::Parser,
    raw: String,
}

impl Screen {
    pub fn new(width: usize, height: usize) -> Self {
        Self {
            parser: vt100::Parser::new(height as u16, width as u16, 4096),
            raw: String::new(),
        }
    }

    pub fn feed(&mut self, text: &str) {
        self.parser.process(text.as_bytes());
        assert!(self.raw.len() + text.len() <= 4 * 1024 * 1024);
        self.raw.push_str(text);
    }

    pub fn text(&mut self) -> String {
        self.parser.set_scrollback(usize::MAX);
        let history = self.parser.screen().scrollback();
        let columns = self.parser.screen().size().1;
        let mut lines = Vec::new();
        for offset in (1..=history).rev() {
            self.parser.set_scrollback(offset);
            lines.push(
                self.parser
                    .screen()
                    .rows(0, columns)
                    .next()
                    .unwrap_or_default(),
            );
        }
        self.parser.set_scrollback(0);
        lines.push(self.parser.screen().contents());
        lines.join("\n")
    }

    pub fn capture(&self, name: &str) {
        let Ok(root) = std::env::var("OAH_UI_CAPTURE_DIR") else {
            return;
        };
        let mut html = String::from(
            "<!doctype html><meta charset=utf-8><style>body{margin:0;background:#171717;color:#e4e4e4}pre{font:15px/22px Menlo,monospace;padding:24px;margin:0;white-space:pre}</style><pre>",
        );
        let (rows, cols) = self.parser.screen().size();
        for row in 0..rows {
            for col in 0..cols {
                let cell = self.parser.screen().cell(row, col).unwrap();
                if cell.is_wide_continuation() {
                    continue;
                }
                let color = match cell.fgcolor() {
                    vt100::Color::Default => "inherit".to_owned(),
                    vt100::Color::Rgb(r, g, b) => format!("rgb({r},{g},{b})"),
                    vt100::Color::Idx(index) => match index {
                        0 | 8 => "#888888",
                        1 | 9 => "#e78284",
                        2 | 10 => "#a6d189",
                        3 | 11 => "#e5c890",
                        4 | 12 => "#8caaee",
                        5 | 13 => "#ca9ee6",
                        6 | 14 => "#81c8be",
                        _ => "#eeeeee",
                    }
                    .to_owned(),
                };
                let text = cell.contents();
                let escaped = if text.is_empty() {
                    " ".to_owned()
                } else {
                    text.replace('&', "&amp;")
                        .replace('<', "&lt;")
                        .replace('>', "&gt;")
                };
                html.push_str(&format!(
                    "<span style=\"color:{color};font-weight:{}\">{escaped}</span>",
                    if cell.bold() { "bold" } else { "normal" }
                ));
            }
            html.push('\n');
        }
        html.push_str("</pre>");
        std::fs::create_dir_all(&root).unwrap();
        std::fs::write(
            std::path::Path::new(&root).join(format!("{name}.ansi")),
            &self.raw,
        )
        .unwrap();
        std::fs::write(
            std::path::Path::new(&root).join(format!("{name}.html")),
            html,
        )
        .unwrap();
    }
}
