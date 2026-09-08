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
    _preview: Option<String>,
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

fn prompt_questions_raw(questions: &[Question]) -> Result<Option<HashMap<String, String>>> {
    let mut answers = HashMap::new();
    for question in questions {
        let mut focused = 0usize;
        let mut selected = vec![false; question.options.len() + 1];
        let focus_count = selected.len() + usize::from(question.multi_select);
        let mut custom = String::new();
        let mut hint = String::new();
        loop {
            draw_question(question, focused, &selected, &custom, &hint)?;
            match event::read()? {
                Event::Key(key)
                    if matches!(key.kind, KeyEventKind::Press | KeyEventKind::Repeat) =>
                {
                    if key.code == KeyCode::Esc
                        || (key.modifiers.contains(KeyModifiers::CONTROL)
                            && matches!(key.code, KeyCode::Char('c' | 'd')))
                    {
                        return Ok(None);
                    }
                    let other = focused == question.options.len();
                    match key.code {
                        KeyCode::Up | KeyCode::BackTab => {
                            focused = focused.checked_sub(1).unwrap_or(focus_count - 1);
                        }
                        KeyCode::Down | KeyCode::Tab => focused = (focused + 1) % focus_count,
                        KeyCode::Enter => {
                            if other && custom.trim().is_empty() {
                                hint = "请输入自定义答案，Esc 取消".to_owned();
                                continue;
                            }
                            if question.multi_select && focused < selected.len() {
                                selected[focused] = !selected[focused];
                                hint = "选择 Submit 提交答案".to_owned();
                                continue;
                            } else if !question.multi_select {
                                selected.fill(false);
                                selected[focused] = true;
                            }
                            match answer_from_selection(question, &selected, &custom) {
                                Ok(answer) => {
                                    answers.insert(question.question.clone(), answer);
                                    break;
                                }
                                Err(error) => hint = error.to_string(),
                            }
                        }
                        KeyCode::Backspace if other => {
                            let last = custom.grapheme_indices(true).next_back().map(|(i, _)| i);
                            if let Some(index) = last {
                                custom.truncate(index);
                            }
                            if question.multi_select {
                                selected[focused] = !custom.trim().is_empty();
                            }
                        }
                        KeyCode::Char('u')
                            if other && key.modifiers.contains(KeyModifiers::CONTROL) =>
                        {
                            custom.clear();
                            if question.multi_select {
                                selected[focused] = false;
                            }
                        }
                        KeyCode::Char(' ')
                            if question.multi_select && focused < question.options.len() =>
                        {
                            selected[focused] = !selected[focused]
                        }
                        KeyCode::Char(character)
                            if !key
                                .modifiers
                                .intersects(KeyModifiers::CONTROL | KeyModifiers::ALT) =>
                        {
                            if other {
                                if !character.is_control()
                                    && custom.len() + character.len_utf8() <= MAX_RESPONSE_BYTES
                                {
                                    custom.push(character);
                                    if question.multi_select {
                                        selected[focused] = !custom.trim().is_empty();
                                    }
                                    hint.clear();
                                } else {
                                    hint = "回答长度已达到限制".to_owned();
                                }
                            } else if let Some(index) =
                                character.to_digit(10).and_then(|n| n.checked_sub(1))
                            {
                                let index = index as usize;
                                if index < selected.len() {
                                    focused = index;
                                }
                            }
                        }
                        _ => {}
                    }
                }
                Event::Paste(text) if focused == question.options.len() => {
                    let text = text.replace(['\r', '\n'], " ");
                    if !text.chars().any(char::is_control)
                        && custom.len().saturating_add(text.len()) <= MAX_RESPONSE_BYTES
                    {
                        custom.push_str(&text);
                        if question.multi_select {
                            selected[focused] = !custom.trim().is_empty();
                        }
                    } else {
                        hint = "粘贴内容无效或超过回答长度限制".to_owned();
                    }
                }
                _ => {}
            }
        }
    }
    Ok(Some(answers))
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
    focused: usize,
    selected: &[bool],
    custom: &str,
    hint: &str,
) -> Result<()> {
    let (columns, rows) = crossterm::terminal::size().unwrap_or((80, 24));
    let width = usize::from(columns.saturating_sub(1)).max(1);
    let height = usize::from(rows).max(1);
    let mut lines = vec![format!("[{}]", display_text(&question.header))];
    let question_lines = wrap_display_text(&question.question, width);
    lines.extend(
        question_lines
            .into_iter()
            .take(height.saturating_sub(7).clamp(1, 4)),
    );
    let visible = height.saturating_sub(lines.len() + 3).max(1);
    let start = focused.saturating_sub(visible.saturating_sub(1));
    let focus_count = selected.len() + usize::from(question.multi_select);
    for index in (start..focus_count).take(visible) {
        if index == selected.len() {
            lines.push(format!(
                "{} Submit",
                if index == focused { "❯" } else { " " }
            ));
            continue;
        }
        let label = question
            .options
            .get(index)
            .map_or("Other / 自定义", |option| option.label.as_str());
        let check = if question.multi_select {
            if selected[index] { "[x] " } else { "[ ] " }
        } else {
            ""
        };
        lines.push(format!(
            "{} {}. {check}{}",
            if index == focused { "❯" } else { " " },
            index + 1,
            display_text(label)
        ));
    }
    if focused == question.options.len() {
        let tail = wrap_display_text(custom, width.saturating_sub(2).max(1))
            .pop()
            .unwrap_or_default();
        lines.push(format!("> {tail}"));
    } else if let Some(option) = question.options.get(focused) {
        lines.push(display_text(&option.description));
    }
    lines.push(if hint.is_empty() {
        if question.multi_select {
            "↑↓ · Space 多选 · Enter 提交 · Esc 取消"
        } else {
            "↑↓ · Enter 提交 · Esc 取消"
        }
        .to_owned()
    } else {
        hint.to_owned()
    });
    let frame = crate::terminal_dialogs::DialogFrame::new(
        lines,
        None,
        columns.saturating_sub(1).max(1),
        rows,
    );
    let mut out = io::stdout().lock();
    queue!(out, MoveTo(0, 0), Clear(ClearType::All))?;
    for (index, line) in frame.lines().iter().enumerate() {
        if index > 0 {
            queue!(out, Print("\r\n"))?;
        }
        queue!(out, Print(line))?;
    }
    out.flush()?;
    Ok(())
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
            _preview: None,
        }
    }
}
