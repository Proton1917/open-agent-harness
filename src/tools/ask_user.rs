use std::{
    collections::{HashMap, HashSet},
    io::{self, IsTerminal, Write},
};

use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use crossterm::{
    cursor::MoveTo,
    event::{self, Event, KeyCode, KeyEventKind, KeyModifiers},
    queue,
    style::Print,
    terminal::{Clear, ClearType},
};
use serde::Deserialize;
use serde_json::{Value, json};
use unicode_segmentation::UnicodeSegmentation;
use unicode_width::UnicodeWidthStr;

use crate::{control::ControlInterrupted, terminal::run_question_terminal_modal};

use super::{Tool, ToolContext, ToolOutput, object_schema, schema};

const MAX_RESPONSE_BYTES: usize = 8 * 1024;

#[derive(Debug, Clone, Deserialize)]
struct QuestionOption {
    label: String,
    description: String,
    #[serde(default, rename = "preview")]
    preview: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
struct Question {
    question: String,
    header: String,
    options: Vec<QuestionOption>,
    #[serde(default, rename = "multiSelect")]
    multi_select: bool,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Input {
    questions: Vec<Question>,
}

pub struct AskUserQuestionTool;

#[async_trait]
impl Tool for AskUserQuestionTool {
    fn name(&self) -> &str {
        "AskUserQuestion"
    }

    fn description(&self) -> &str {
        "Ask the user 1-4 focused multiple-choice questions when information is required to continue. Each question includes 2-4 choices; free-text Other is added automatically."
    }

    fn input_schema(&self) -> Value {
        object_schema(
            json!({
                "questions": {
                    "type": "array",
                    "minItems": 1,
                    "maxItems": 4,
                    "items": {
                        "type": "object",
                        "properties": {
                            "question": {"type":"string", "minLength":1, "maxLength":2048},
                            "header": {"type":"string", "minLength":1, "maxLength":64},
                            "options": {
                                "type":"array", "minItems":2, "maxItems":4,
                                "items": {
                                    "type":"object",
                                    "properties": {
                                        "label":{"type":"string", "minLength":1, "maxLength":128},
                                        "description":{"type":"string", "minLength":1, "maxLength":2048},
                                        "preview":{"type":"string", "maxLength":65536}
                                    },
                                    "required":["label", "description"],
                                    "additionalProperties":false
                                }
                            },
                            "multiSelect":{"type":"boolean"}
                        },
                        "required":["question", "header", "options"],
                        "additionalProperties":false
                    }
                }
            }),
            &["questions"],
        )
    }

    fn read_only(&self, _input: &Value) -> bool {
        true
    }

    fn requires_permission(&self) -> bool {
        false
    }

    fn concurrency_safe(&self, _input: &Value) -> bool {
        false
    }

    fn validate_input(&self, input: &Value) -> std::result::Result<(), String> {
        schema::validate(&self.input_schema(), input)?;
        let input: Input =
            serde_json::from_value(input.clone()).map_err(|error| error.to_string())?;
        validate_questions(&input.questions).map_err(|error| format!("{error:#}"))
    }

    fn summary(&self, input: &Value) -> String {
        let count = input
            .get("questions")
            .and_then(Value::as_array)
            .map_or(0, Vec::len);
        format!("{count} question(s)")
    }

    async fn execute(&self, context: &ToolContext, input: Value) -> Result<ToolOutput> {
        let parsed: Input = serde_json::from_value(input.clone())?;
        let interaction = match context.request_user_interaction(self.name(), input) {
            Ok(interaction) => interaction,
            Err(error) if error.downcast_ref::<ControlInterrupted>().is_some() => {
                return Ok(ToolOutput::interrupted());
            }
            Err(error) => return Err(error),
        };
        let answers = if let Some(updated) = interaction {
            parse_interaction_answers(updated)
                .context("交互响应不是有效 AskUserQuestion answers")?
        } else if context.agent_depth() != 0 || !context.permissions.interactive {
            bail!("AskUserQuestion 需要交互式终端或 stream-json control handler")
        } else {
            let _waiting = context.begin_user_interaction();
            let Some(answers) = prompt_interactively(&parsed.questions)? else {
                return Ok(ToolOutput::interrupted());
            };
            answers
        };
        validate_answers_complete(&parsed.questions, &answers)?;
        let rendered = parsed
            .questions
            .iter()
            .map(|question| {
                format!(
                    "{}={}",
                    json!(question.question),
                    json!(
                        answers
                            .get(&question.question)
                            .expect("answers were validated")
                    )
                )
            })
            .collect::<Vec<_>>()
            .join(", ");
        Ok(ToolOutput::success(format!(
            "User has answered your questions: {rendered}. You can now continue with the user's answers in mind."
        )))
    }
}

fn parse_interaction_answers(updated: Value) -> Result<HashMap<String, String>> {
    let answers = updated
        .get("answers")
        .cloned()
        .unwrap_or_else(|| updated.clone());
    serde_json::from_value(answers).context("answers 必须是 question 到 answer 的字符串映射")
}

fn validate_questions(questions: &[Question]) -> Result<()> {
    let mut question_texts = HashSet::new();
    for question in questions {
        if question.header.chars().count() > 12 {
            bail!("question header 最多 12 个字符: {}", question.header)
        }
        if !question_texts.insert(question.question.as_str()) {
            bail!("question 文本必须唯一")
        }
        let mut labels = HashSet::new();
        for option in &question.options {
            if is_other_label(&option.label) {
                bail!("不要显式提供 Other/其他选项；运行时会自动提供")
            }
            if !labels.insert(option.label.as_str()) {
                bail!("每个 question 内的 option label 必须唯一")
            }
        }
    }
    Ok(())
}

fn validate_answers(questions: &[Question], answers: &HashMap<String, String>) -> Result<()> {
    let known = questions
        .iter()
        .map(|question| question.question.as_str())
        .collect::<HashSet<_>>();
    if answers.iter().any(|(question, answer)| {
        !known.contains(question.as_str())
            || answer.trim().is_empty()
            || answer.len() > MAX_RESPONSE_BYTES
    }) {
        bail!("answers 只能包含已提问的问题且答案不能为空")
    }
    Ok(())
}

fn validate_answers_complete(
    questions: &[Question],
    answers: &HashMap<String, String>,
) -> Result<()> {
    validate_answers(questions, answers)?;
    if questions
        .iter()
        .any(|question| !answers.contains_key(&question.question))
    {
        bail!("用户交互响应没有回答所有问题")
    }
    Ok(())
}

fn is_other_label(label: &str) -> bool {
    matches!(
        label.trim().to_ascii_lowercase().as_str(),
        "other"
            | "other / 自定义"
            | "other/custom"
            | "other / custom"
            | "custom"
            | "其他"
            | "其它"
            | "自定义"
            | "其他 / 自定义"
    )
}

fn prompt_interactively(questions: &[Question]) -> Result<Option<HashMap<String, String>>> {
    if !io::stdin().is_terminal() {
        bail!("AskUserQuestion 需要交互式终端或 stream-json control handler")
    }
    run_question_terminal_modal(|| prompt_questions_raw(questions))
}

#[derive(Default)]
struct AnswerEditor {
    text: String,
    cursor: usize,
}

impl AnswerEditor {
    fn previous(&self) -> usize {
        self.text[..self.cursor]
            .grapheme_indices(true)
            .next_back()
            .map_or(0, |(index, _)| index)
    }

    fn next(&self) -> usize {
        self.cursor
            + self.text[self.cursor..]
                .graphemes(true)
                .next()
                .map_or(0, str::len)
    }

    fn snap(&mut self) {
        self.cursor = self
            .text
            .grapheme_indices(true)
            .find(|(index, _)| *index >= self.cursor)
            .map_or(self.text.len(), |(index, _)| index);
    }

    fn insert(&mut self, text: &str) -> bool {
        if self.text.len().saturating_add(text.len()) > MAX_RESPONSE_BYTES
            || text.chars().any(char::is_control)
        {
            return false;
        }
        self.text.insert_str(self.cursor, text);
        self.cursor += text.len();
        self.snap();
        true
    }

    fn key(&mut self, key: event::KeyEvent) -> Option<bool> {
        let previous_len = self.text.len();
        let control = key.modifiers.contains(KeyModifiers::CONTROL);
        match key.code {
            KeyCode::Left => self.cursor = self.previous(),
            KeyCode::Right => self.cursor = self.next(),
            KeyCode::Home => self.cursor = 0,
            KeyCode::End => self.cursor = self.text.len(),
            KeyCode::Backspace => {
                let previous = self.previous();
                self.text.replace_range(previous..self.cursor, "");
                self.cursor = previous;
                self.snap();
            }
            KeyCode::Delete => {
                self.text.replace_range(self.cursor..self.next(), "");
                self.snap();
            }
            KeyCode::Char('a') if control => self.cursor = 0,
            KeyCode::Char('e') if control => self.cursor = self.text.len(),
            KeyCode::Char('b') if control => self.cursor = self.previous(),
            KeyCode::Char('f') if control => self.cursor = self.next(),
            KeyCode::Char('d') if control => {
                self.text.replace_range(self.cursor..self.next(), "");
                self.snap();
            }
            KeyCode::Char('u') if control => {
                self.text.replace_range(..self.cursor, "");
                self.cursor = 0;
            }
            KeyCode::Char('k') if control => self.text.truncate(self.cursor),
            KeyCode::Char('w') if control => {
                let mut previous = self.cursor;
                let mut in_word = false;
                for (index, grapheme) in self.text[..self.cursor].grapheme_indices(true).rev() {
                    let whitespace = grapheme.chars().all(char::is_whitespace);
                    if in_word && whitespace {
                        break;
                    }
                    in_word |= !whitespace;
                    previous = index;
                }
                self.text.replace_range(previous..self.cursor, "");
                self.cursor = previous;
                self.snap();
            }
            _ => return None,
        }
        Some(previous_len != self.text.len())
    }

    fn window(&self, width: usize) -> (&str, usize) {
        let width = width.max(1);
        let mut start = self.cursor;
        let mut before = 0usize;
        for (index, grapheme) in self.text[..self.cursor].grapheme_indices(true).rev() {
            let cells = UnicodeWidthStr::width(grapheme);
            if before + cells >= width {
                break;
            }
            before += cells;
            start = index;
        }
        let mut end = start;
        let mut cells = 0usize;
        for (index, grapheme) in self.text[start..].grapheme_indices(true) {
            let next = UnicodeWidthStr::width(grapheme);
            if cells + next > width {
                break;
            }
            cells += next;
            end = start + index + grapheme.len();
        }
        (&self.text[start..end], before)
    }
}

struct QuestionDraft {
    focused: usize,
    selected: Vec<bool>,
    custom: AnswerEditor,
    answer: Option<String>,
    detail_top: usize,
    layout_width: usize,
    detail_height: usize,
}

impl QuestionDraft {
    fn new(question: &Question) -> Self {
        Self {
            focused: 0,
            selected: vec![false; question.options.len() + 1],
            custom: AnswerEditor::default(),
            answer: None,
            detail_top: 0,
            layout_width: 0,
            detail_height: 0,
        }
    }

    fn refresh_multi(&mut self, question: &Question) {
        if question.multi_select {
            self.answer = answer_from_selection(question, &self.selected, &self.custom.text).ok();
        }
    }
}

fn prompt_questions_raw(questions: &[Question]) -> Result<Option<HashMap<String, String>>> {
    let mut drafts = questions.iter().map(QuestionDraft::new).collect::<Vec<_>>();
    let mut current = 0usize;
    let review = questions.len() > 1 || questions.iter().any(|question| question.multi_select);
    let mut review_top = 0usize;
    let mut hint = String::new();
    loop {
        if current == questions.len() {
            draw_question_review(questions, &drafts, &mut review_top)?;
        } else {
            draw_question(
                &questions[current],
                &mut drafts[current],
                &hint,
                current,
                questions.len(),
            )?;
        }
        let input = event::read()?;
        if let Event::Key(key) = input {
            if !matches!(key.kind, KeyEventKind::Press | KeyEventKind::Repeat) {
                continue;
            }
            let control = key.modifiers.contains(KeyModifiers::CONTROL);
            if key.code == KeyCode::Esc || (control && key.code == KeyCode::Char('c')) {
                return Ok(None);
            }
            if review && matches!(key.code, KeyCode::Tab | KeyCode::BackTab) {
                if key.code == KeyCode::BackTab || key.modifiers.contains(KeyModifiers::SHIFT) {
                    current = current.saturating_sub(1);
                } else {
                    current = (current + 1).min(questions.len());
                }
                hint.clear();
                continue;
            }
            if current == questions.len() {
                match key.code {
                    KeyCode::Enter => {
                        if let Some(index) = drafts.iter().position(|draft| draft.answer.is_none())
                        {
                            current = index;
                            hint = "请先回答此问题".to_owned();
                        } else {
                            return Ok(Some(
                                questions
                                    .iter()
                                    .zip(&drafts)
                                    .map(|(question, draft)| {
                                        (
                                            question.question.clone(),
                                            draft.answer.clone().expect("complete answers"),
                                        )
                                    })
                                    .collect(),
                            ));
                        }
                    }
                    KeyCode::Char(number @ '1'..='4') => {
                        let index = number.to_digit(10).unwrap() as usize - 1;
                        if index < questions.len() {
                            current = index;
                        }
                    }
                    KeyCode::Left => current = current.saturating_sub(1),
                    KeyCode::Up => review_top = review_top.saturating_sub(1),
                    KeyCode::Down => review_top = review_top.saturating_add(1),
                    KeyCode::PageUp => review_top = review_top.saturating_sub(8),
                    KeyCode::PageDown => review_top = review_top.saturating_add(8),
                    _ => {}
                }
                continue;
            }
            let question = &questions[current];
            let draft = &mut drafts[current];
            let other = draft.focused == question.options.len();
            if control && key.code == KeyCode::Char('d') && !other {
                return Ok(None);
            }
            let editing = if other { draft.custom.key(key) } else { None };
            if let Some(changed) = editing {
                if question.multi_select && changed {
                    draft.selected[question.options.len()] = !draft.custom.text.trim().is_empty();
                    draft.refresh_multi(question);
                }
                hint.clear();
                continue;
            }
            let focus_count = draft.selected.len() + usize::from(question.multi_select);
            match key.code {
                KeyCode::Left if questions.len() > 1 => current = current.saturating_sub(1),
                KeyCode::Right if questions.len() > 1 => {
                    current = (current + 1).min(questions.len())
                }
                KeyCode::Up | KeyCode::BackTab => {
                    draft.focused = draft.focused.checked_sub(1).unwrap_or(focus_count - 1);
                    draft.detail_top = 0;
                }
                KeyCode::Down | KeyCode::Tab => {
                    draft.focused = (draft.focused + 1) % focus_count;
                    draft.detail_top = 0;
                }
                KeyCode::PageUp => draft.detail_top = draft.detail_top.saturating_sub(8),
                KeyCode::PageDown => draft.detail_top = draft.detail_top.saturating_add(8),
                KeyCode::Enter => {
                    if other && draft.custom.text.trim().is_empty() {
                        hint = "请输入自定义答案，Esc 取消".to_owned();
                        continue;
                    }
                    if question.multi_select && draft.focused < draft.selected.len() {
                        draft.selected[draft.focused] = !draft.selected[draft.focused];
                        draft.refresh_multi(question);
                        hint = "选择 Submit 提交答案".to_owned();
                        continue;
                    }
                    if !question.multi_select {
                        draft.selected.fill(false);
                        draft.selected[draft.focused] = true;
                    }
                    match answer_from_selection(question, &draft.selected, &draft.custom.text) {
                        Ok(answer) => {
                            draft.answer = Some(answer.clone());
                            if !review {
                                return Ok(Some(HashMap::from([(
                                    question.question.clone(),
                                    answer,
                                )])));
                            }
                            current += 1;
                            hint.clear();
                        }
                        Err(error) => hint = error.to_string(),
                    }
                }
                KeyCode::Char(' ')
                    if question.multi_select && draft.focused < question.options.len() =>
                {
                    draft.selected[draft.focused] = !draft.selected[draft.focused];
                    draft.refresh_multi(question);
                }
                KeyCode::Char(character)
                    if !key
                        .modifiers
                        .intersects(KeyModifiers::CONTROL | KeyModifiers::ALT) =>
                {
                    if other {
                        if draft.custom.insert(&character.to_string()) {
                            if question.multi_select {
                                draft.selected[question.options.len()] =
                                    !draft.custom.text.trim().is_empty();
                                draft.refresh_multi(question);
                            }
                            hint.clear();
                        } else {
                            hint = "回答长度已达到限制".to_owned();
                        }
                    } else if let Some(index) = character
                        .to_digit(10)
                        .and_then(|number| number.checked_sub(1))
                    {
                        let index = index as usize;
                        if index < focus_count {
                            draft.focused = index;
                            draft.detail_top = 0;
                        }
                    }
                }
                _ => {}
            }
        } else if let Event::Paste(text) = input {
            if current < questions.len()
                && drafts[current].focused == questions[current].options.len()
            {
                let draft = &mut drafts[current];
                if draft
                    .custom
                    .insert(&text.replace("\r\n", " ").replace(['\r', '\n', '\t'], " "))
                {
                    if questions[current].multi_select {
                        draft.selected[questions[current].options.len()] =
                            !draft.custom.text.trim().is_empty();
                        draft.refresh_multi(&questions[current]);
                    }
                } else {
                    hint = "粘贴内容无效或超过回答长度限制".to_owned();
                }
            }
        }
    }
}

fn answer_from_selection(question: &Question, selected: &[bool], custom: &str) -> Result<String> {
    let mut labels = Vec::new();
    for (index, chosen) in selected.iter().copied().enumerate() {
        if !chosen {
            continue;
        }
        if let Some(option) = question.options.get(index) {
            labels.push(option.label.as_str());
        } else {
            if custom.trim().is_empty() {
                bail!("请输入自定义答案")
            }
            labels.push(custom.trim());
        }
    }
    let answer = labels.join(", ");
    if answer.is_empty() || answer.len() > MAX_RESPONSE_BYTES {
        bail!("回答不能为空或超过长度限制")
    }
    Ok(answer)
}

fn draw_question(
    question: &Question,
    draft: &mut QuestionDraft,
    hint: &str,
    index: usize,
    total: usize,
) -> Result<()> {
    let (columns, rows) = crossterm::terminal::size().unwrap_or((80, 24));
    let width = usize::from(columns).clamp(4, 1000).saturating_sub(1);
    let height = usize::from(rows).clamp(6, 256);
    let mut lines = vec![format!(
        "[{}] {}/{} · PgUp/Dn 详情{}",
        display_text(&question.header),
        index + 1,
        total,
        if total > 1 { " · Tab 切题" } else { "" }
    )];
    let focus_count = draft.selected.len() + usize::from(question.multi_select);
    let visible = focus_count.min(height.saturating_sub(5).max(1));
    let other = draft.focused == question.options.len();
    let mut details = wrap_display_text(&question.question, width);
    if draft.layout_width != width {
        let option_rows = question
            .options
            .iter()
            .map(|option| {
                1 + wrap_display_text(&option.description, width).len()
                    + option.preview.as_ref().map_or(0, |preview| {
                        1 + preview
                            .lines()
                            .map(|line| wrap_literal_text(&line.replace('\t', "    "), width).len())
                            .sum::<usize>()
                    })
            })
            .max()
            .unwrap_or(0);
        draft.detail_height = details.len().saturating_add(option_rows);
        draft.layout_width = width;
    }
    let body_rows = draft
        .detail_height
        .min(height.saturating_sub(visible + 3).max(1));
    if let Some(option) = question.options.get(draft.focused) {
        details.push(String::new());
        details.extend(wrap_display_text(&option.description, width));
        if let Some(preview) = &option.preview {
            details.push("Preview:".to_owned());
            for logical in preview.lines() {
                details.extend(wrap_literal_text(&logical.replace('\t', "    "), width));
            }
        }
    }
    draft.detail_top = draft
        .detail_top
        .min(details.len().saturating_sub(body_rows));
    lines.extend(details.into_iter().skip(draft.detail_top).take(body_rows));
    lines.resize(1 + body_rows, String::new());
    let start = draft.focused.saturating_sub(visible.saturating_sub(1));
    for choice in (start..focus_count).take(visible) {
        let marker = if choice == draft.focused { "❯" } else { " " };
        if choice == draft.selected.len() {
            lines.push(format!(
                "{marker} {}",
                if index + 1 == total { "Submit" } else { "Next" }
            ));
        } else {
            let label = question
                .options
                .get(choice)
                .map_or("Other / 自定义", |option| option.label.as_str());
            let check = if question.multi_select {
                if draft.selected[choice] {
                    "[x] "
                } else {
                    "[ ] "
                }
            } else {
                ""
            };
            lines.push(format!(
                "{marker} {}. {check}{}",
                choice + 1,
                display_text(label)
            ));
        }
    }
    let cursor = if other {
        let (text, column) = draft.custom.window(width.saturating_sub(2));
        let row = lines.len();
        lines.push(format!("> {text}"));
        Some(((column + 2).min(width - 1) as u16, row as u16))
    } else {
        lines.push(String::new());
        None
    };
    lines.push(if hint.is_empty() {
        "↑↓ · Enter 选择 · Esc 取消".to_owned()
    } else {
        hint.to_owned()
    });
    write_question_frame(lines, cursor, width as u16, rows)
}

fn draw_question_review(
    questions: &[Question],
    drafts: &[QuestionDraft],
    top: &mut usize,
) -> Result<()> {
    let (columns, rows) = crossterm::terminal::size().unwrap_or((80, 24));
    let width = usize::from(columns).clamp(4, 1000).saturating_sub(1);
    let viewport = usize::from(rows).clamp(4, 256).saturating_sub(2);
    let mut details = Vec::new();
    for (index, (question, draft)) in questions.iter().zip(drafts).enumerate() {
        details.extend(wrap_display_text(
            &format!("{}. {}", index + 1, question.question),
            width,
        ));
        details.extend(wrap_display_text(
            draft.answer.as_deref().unwrap_or("尚未回答"),
            width,
        ));
        details.push(String::new());
    }
    *top = (*top).min(details.len().saturating_sub(viewport));
    let mut lines = vec!["Review answers · 回看答案".to_owned()];
    lines.extend(details.into_iter().skip(*top).take(viewport));
    lines.push("Enter 提交 · 数字修改 · Shift-Tab 返回 · Esc 取消".to_owned());
    write_question_frame(lines, None, width as u16, rows)
}

fn write_question_frame(
    lines: Vec<String>,
    cursor: Option<(u16, u16)>,
    width: u16,
    height: u16,
) -> Result<()> {
    let frame = crate::terminal_dialogs::DialogFrame::new(lines, cursor, width, height);
    let mut output = Vec::new();
    queue!(
        output,
        crossterm::cursor::Hide,
        MoveTo(0, 0),
        Clear(ClearType::All)
    )?;
    for (index, line) in frame.lines().iter().enumerate() {
        if index > 0 {
            queue!(output, Print("\r\n"))?;
        }
        queue!(output, Print(line))?;
    }
    if let Some((column, row)) = frame.cursor() {
        queue!(output, MoveTo(column, row), crossterm::cursor::Show)?;
    }
    let mut out = io::stdout().lock();
    out.write_all(&output)?;
    out.flush()?;
    Ok(())
}

fn wrap_literal_text(text: &str, width: usize) -> Vec<String> {
    let mut lines = Vec::new();
    let mut line = String::new();
    let mut used = 0;
    for grapheme in text.graphemes(true) {
        let cells = UnicodeWidthStr::width(grapheme).max(1);
        if used > 0 && used + cells > width.max(1) {
            lines.push(std::mem::take(&mut line));
            used = 0;
        }
        line.push_str(grapheme);
        used += cells;
    }
    lines.push(line);
    lines
}

fn display_text(value: &str) -> String {
    value.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn wrap_display_text(value: &str, width: usize) -> Vec<String> {
    let width = width.max(1);
    let value = display_text(value);
    if value.is_empty() {
        return vec![String::new()];
    }
    let mut lines = Vec::new();
    let mut current = String::new();
    let mut current_width = 0usize;
    for grapheme in value.graphemes(true) {
        let grapheme_width = UnicodeWidthStr::width(grapheme).max(1);
        if current_width > 0 && current_width.saturating_add(grapheme_width) > width {
            lines.push(std::mem::take(&mut current));
            current_width = 0;
        }
        current.push_str(grapheme);
        current_width = current_width.saturating_add(grapheme_width);
    }
    if !current.is_empty() || lines.is_empty() {
        lines.push(current);
    }
    lines
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn custom_answer_editor_moves_and_deletes_whole_graphemes() {
        let mut editor = AnswerEditor::default();
        assert!(editor.insert("a👨‍👩‍👧‍👦b"));
        let key = |code| event::KeyEvent::new(code, KeyModifiers::NONE);
        assert_eq!(editor.key(key(KeyCode::Left)), Some(false));
        assert_eq!(editor.key(key(KeyCode::Backspace)), Some(true));
        assert_eq!(editor.text, "ab");
        assert!(editor.insert("界"));
        editor.key(key(KeyCode::Home));
        editor.key(key(KeyCode::Right));
        editor.key(key(KeyCode::Delete));
        assert_eq!(editor.text, "ab");
        assert!(editor.insert("e\u{301}"));
        editor.key(key(KeyCode::Backspace));
        assert_eq!(editor.text, "ab");
        let before = editor.text.clone();
        assert!(!editor.insert(&"中".repeat(MAX_RESPONSE_BYTES)));
        assert_eq!(editor.text, before);
        assert!(editor.text.is_char_boundary(editor.cursor));
        let (window, column) = editor.window(1);
        assert!(UnicodeWidthStr::width(window) <= 1);
        assert_eq!(column, 0);
    }

    #[test]
    fn rejects_duplicate_questions_options_and_explicit_other() {
        let duplicate = vec![
            Question {
                question: "Same?".to_owned(),
                header: "One".to_owned(),
                options: vec![option("A"), option("B")],
                multi_select: false,
            },
            Question {
                question: "Same?".to_owned(),
                header: "Two".to_owned(),
                options: vec![option("A"), option("B")],
                multi_select: false,
            },
        ];
        assert!(validate_questions(&duplicate).is_err());
        let explicit_other = vec![Question {
            question: "Pick?".to_owned(),
            header: "Pick".to_owned(),
            options: vec![option("A"), option("Other")],
            multi_select: false,
        }];
        assert!(validate_questions(&explicit_other).is_err());
    }

    #[test]
    fn parses_single_and_multi_selection() {
        let single = Question {
            question: "Pick?".to_owned(),
            header: "Pick".to_owned(),
            options: vec![option("A"), option("B")],
            multi_select: false,
        };
        assert_eq!(
            answer_from_selection(&single, &[false, true, false], "").unwrap(),
            "B"
        );
        assert!(answer_from_selection(&single, &[false, false, true], " ").is_err());
        assert_eq!(
            answer_from_selection(&single, &[false, false, true], "a custom answer").unwrap(),
            "a custom answer"
        );
        let multi = Question {
            multi_select: true,
            ..single
        };
        assert_eq!(
            answer_from_selection(&multi, &[true, true, true], "custom").unwrap(),
            "A, B, custom"
        );
    }

    #[test]
    fn interactive_prompt_wrapping_respects_unicode_display_width() {
        let lines = wrap_display_text("中文选项 mixed-width text", 8);

        assert!(lines.len() > 1);
        assert!(
            lines
                .iter()
                .all(|line| UnicodeWidthStr::width(line.as_str()) <= 8)
        );
        assert_eq!(lines.concat(), "中文选项 mixed-width text");
    }

    #[test]
    fn model_answers_are_rejected_and_control_updates_cannot_replace_questions() {
        let tool = AskUserQuestionTool;
        assert!(
            tool.validate_input(&json!({
                "questions":[{
                    "question":"Original?", "header":"Original",
                    "options":[
                        {"label":"A", "description":"description"},
                        {"label":"B", "description":"description"}
                    ]
                }],
                "answers":{"Original?":"A"}
            }))
            .is_err()
        );

        let questions = vec![Question {
            question: "Original?".to_owned(),
            header: "Original".to_owned(),
            options: vec![option("A"), option("B")],
            multi_select: false,
        }];
        let answers = parse_interaction_answers(json!({
            "questions":[{
                "question":"Injected?", "header":"Injected",
                "options":[{"label":"X","description":"x"},{"label":"Y","description":"y"}]
            }],
            "answers":{"Original?":"A"}
        }))
        .unwrap();
        assert_eq!(answers.get("Original?").map(String::as_str), Some("A"));
        validate_answers_complete(&questions, &answers).unwrap();
        let oversized =
            HashMap::from([("Original?".to_owned(), "x".repeat(MAX_RESPONSE_BYTES + 1))]);
        assert!(validate_answers(&questions, &oversized).is_err());
    }

    fn option(label: &str) -> QuestionOption {
        QuestionOption {
            label: label.to_owned(),
            description: "description".to_owned(),
            preview: None,
        }
    }
}
