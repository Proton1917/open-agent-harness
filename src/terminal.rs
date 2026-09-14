use std::{
    collections::{HashMap, VecDeque},
    io::{self, IsTerminal, Read, Write},
    panic,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex, Once, OnceLock, Weak,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use anyhow::{Context, Result};
use crossterm::{
    cursor,
    event::{
        self, DisableBracketedPaste, DisableMouseCapture, EnableBracketedPaste, EnableMouseCapture,
        Event, KeyCode, KeyEvent, KeyEventKind, KeyModifiers, KeyboardEnhancementFlags,
        MouseButton, MouseEventKind, PopKeyboardEnhancementFlags, PushKeyboardEnhancementFlags,
    },
    execute, queue,
    style::{Attribute, Color, Print, ResetColor, SetAttribute, SetForegroundColor},
    terminal::{self, Clear, ClearType, EnterAlternateScreen, LeaveAlternateScreen},
};
use serde_json::Value;
use unicode_segmentation::UnicodeSegmentation;
use unicode_width::UnicodeWidthStr;

#[cfg(unix)]
use std::sync::atomic::AtomicBool;

#[cfg(unix)]
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};

use crate::{
    clipboard::{ClipboardImage, read_clipboard_image, write_clipboard_text},
    config::ModelOption,
    fullscreen::{
        ClickKind, FrameSpec, FullscreenLimits, FullscreenState, SelectionFocusMove,
        TranscriptAction, ViewportPoint, WheelDirection,
    },
    input_history::HistoryScope,
    keybindings::{KeyResolution, KeybindingManager},
    markdown::{
        MarkdownRenderOptions, RenderedLine, RenderedMarkdown, StreamingMarkdown,
        StreamingMarkdownFrame, SyntaxClass, TextStyle,
    },
    permissions::PermissionMode,
    query::QueryEvent,
    terminal_dialogs::{
        AlternateScreenRenderer, DialogInput, DialogUpdate, PermissionManagerAction,
        PermissionManagerDialog, SettingsDialog, SettingsDialogAction, TaskDialog,
        TaskDialogAction,
    },
    types::SessionUsage,
    ui_settings::ThemePreset,
    vim::{VimAction, VimEvent, VimKey, VimMode, VimState},
    workspace_search::{
        WorkspacePreview, WorkspaceSearchItem, WorkspaceSearchKind, WorkspaceSearchProvider,
        WorkspaceSearchUpdate,
    },
};

const MAX_INPUT_BYTES: usize = 1024 * 1024;
const MAX_VISIBLE_INPUT_LINES: usize = 10;
const PASTE_COLLAPSE_THRESHOLD: usize = 800;
const MAX_FILE_CANDIDATES_SCANNED: usize = 4_096;
const MAX_FILE_SUGGESTIONS: usize = 100;
const RAW_LINE_END: &str = "\r\n";
const SYNC_OUTPUT_START: &[u8] = b"\x1b[?2026h";
const SYNC_OUTPUT_END: &[u8] = b"\x1b[?2026l";
const KILL_RING_LIMIT: usize = 10;
const MAX_HISTORY_SEARCH_QUERY_BYTES: usize = 4 * 1024;
const MAX_HISTORY_SEARCH_ENTRY_BYTES: usize = 64 * 1024;
const MAX_WORKSPACE_SEARCH_QUERY_BYTES: usize = 256;
const MAX_CLIPBOARD_ATTACHMENTS: usize = 8;
const MAX_CLIPBOARD_ATTACHMENT_BYTES: usize = 8 * 1024 * 1024;
const MAX_FULLSCREEN_STREAM_BYTES: usize = 64 * 1024;
const MAX_PERMISSION_PREVIEW_BYTES: usize = 64 * 1024;
const FULLSCREEN_CLICK_WINDOW: Duration = Duration::from_millis(500);
const EMPTY_TRANSCRIPT_MESSAGE: &str = "Transcript is empty.";
const DOUBLE_PRESS_TIMEOUT: Duration = Duration::from_millis(800);
const MESSAGE_GUTTER_WIDTH: usize = 2;
const MACOS_SPINNER_FRAMES: &[&str] = &["·", "✢", "✳", "✶", "✻", "✽", "✽", "✻", "✶", "✳", "✢", "·"];
const GHOSTTY_SPINNER_FRAMES: &[&str] =
    &["·", "✢", "✳", "✶", "✻", "*", "*", "✻", "✶", "✳", "✢", "·"];
const OTHER_SPINNER_FRAMES: &[&str] = &["·", "✢", "*", "✶", "✻", "✽", "✽", "✻", "✶", "*", "✢", "·"];

fn spinner_frames_for(term: Option<&str>, is_macos: bool) -> &'static [&'static str] {
    if term == Some("xterm-ghostty") {
        GHOSTTY_SPINNER_FRAMES
    } else if is_macos {
        MACOS_SPINNER_FRAMES
    } else {
        OTHER_SPINNER_FRAMES
    }
}

fn spinner_frames() -> &'static [&'static str] {
    spinner_frames_for(
        std::env::var("TERM").ok().as_deref(),
        cfg!(target_os = "macos"),
    )
}

fn message_gutter(glyph: &str) -> String {
    let padding = MESSAGE_GUTTER_WIDTH.saturating_sub(UnicodeWidthStr::width(glyph));
    format!("{glyph}{}", " ".repeat(padding))
}

fn active_tools_label(active: &HashMap<String, ActiveToolDisplay>) -> String {
    let mut names = active
        .values()
        .map(|tool| tool.name.as_str())
        .collect::<Vec<_>>();
    names.sort_unstable();
    names.dedup();
    let visible = names.iter().take(2).copied().collect::<Vec<_>>().join(", ");
    let extra = active.len().saturating_sub(2);
    if extra == 0 {
        format!(
            "Running {} tool{} · {visible}",
            active.len(),
            if active.len() == 1 { "" } else { "s" }
        )
    } else {
        format!("Running {} tools · {visible} +{extra}", active.len())
    }
}

#[derive(Clone)]
pub struct ConversationUi {
    inner: Arc<Mutex<OutputState>>,
    progress_epoch: Arc<AtomicU64>,
    color: bool,
}

struct OutputState {
    assistant_open: bool,
    status_open: bool,
    status_below_assistant: bool,
    turn_started_at: Option<Instant>,
    progress_label: String,
    progress_color: bool,
    live_output: Option<(u64, bool)>,
    output_counter: SmoothedTokenCount,
    last_progress_tick: Option<Instant>,
    last_progress_tokens: u64,
    last_turn_duration: Option<Duration>,
    response_chars: usize,
    pending_stream_chars: usize,
    last_turn_usage: SessionUsage,
    verbose: bool,
    fullscreen: FullscreenState,
    fullscreen_guard: Option<AlternateScreenGuard>,
    fullscreen_header: String,
    fullscreen_stream: String,
    fullscreen_composer_reserve: u16,
    tool_displays: HashMap<String, ToolDisplay>,
    tool_display_order: VecDeque<String>,
    markdown_stream: StreamingMarkdown,
    markdown_committed_lines: usize,
    markdown_preview_rows: usize,
    final_markdown: Option<RenderedMarkdown>,
    syntax_highlighting: bool,
    trusted_roots: Vec<PathBuf>,
    prompt_color: Option<String>,
    active_tools: HashMap<String, ActiveToolDisplay>,
    active_turn_input: Option<ActiveTurnInputFrame>,
    active_turn_input_inline_drawn: bool,
    active_turn_input_modal_depth: usize,
    last_fullscreen_frame: Option<Vec<u8>>,
}

#[derive(Clone)]
struct ActiveTurnInputFrame {
    bytes: Vec<u8>,
    rows: u16,
    cursor_row: u16,
    cursor_column: u16,
}

struct ToolDisplay {
    name: String,
    content: String,
    preview: String,
    is_error: bool,
    elapsed_ms: u128,
    expanded: bool,
}

struct ActiveToolDisplay {
    name: String,
}

const TOKEN_ANIMATION_FRAME: Duration = Duration::from_millis(20);
const TOKEN_CATCH_UP_LIMIT: Duration = Duration::from_millis(600);

/// Presentation only: the authoritative usage and request counters stay separate.
#[derive(Default)]
struct SmoothedTokenCount {
    displayed: u64,
    target: u64,
    last_step: Option<Instant>,
    deadline: Option<Instant>,
}

impl SmoothedTokenCount {
    fn retarget(&mut self, target: u64, now: Instant) {
        if target <= self.displayed {
            self.snap(target);
        } else {
            self.target = target;
            if self.deadline.is_none() {
                self.last_step = Some(now);
                self.deadline = Some(now + TOKEN_CATCH_UP_LIMIT);
            }
        }
    }

    fn snap(&mut self, target: u64) {
        self.displayed = target;
        self.target = target;
        self.last_step = None;
        self.deadline = None;
    }

    fn advance(&mut self, now: Instant) -> u64 {
        let Some(deadline) = self.deadline else {
            return self.displayed;
        };
        if now >= deadline {
            self.snap(self.target);
        } else if self
            .last_step
            .is_none_or(|at| now.saturating_duration_since(at) >= TOKEN_ANIMATION_FRAME)
        {
            let remaining_frames = (deadline.duration_since(now).as_millis()
                / TOKEN_ANIMATION_FRAME.as_millis()) as u64
                + 1;
            let gap = self.target - self.displayed;
            let step = if self.displayed == 0 {
                1
            } else {
                gap.div_ceil(remaining_frames)
            };
            self.displayed += step.min(gap);
            self.last_step = Some(now);
            if self.displayed == self.target {
                self.snap(self.target);
            }
        }
        self.displayed
    }
}

impl Default for OutputState {
    fn default() -> Self {
        Self {
            assistant_open: false,
            status_open: false,
            status_below_assistant: false,
            turn_started_at: None,
            progress_label: "Working".to_owned(),
            progress_color: false,
            live_output: None,
            output_counter: SmoothedTokenCount::default(),
            last_progress_tick: None,
            last_progress_tokens: 0,
            last_turn_duration: None,
            response_chars: 0,
            pending_stream_chars: 0,
            last_turn_usage: SessionUsage::default(),
            verbose: false,
            fullscreen: FullscreenState::new(24, 80, 1, FullscreenLimits::default()),
            fullscreen_guard: None,
            fullscreen_header: "open-agent-harness".to_owned(),
            fullscreen_stream: String::new(),
            fullscreen_composer_reserve: 1,
            tool_displays: HashMap::new(),
            tool_display_order: VecDeque::new(),
            markdown_stream: StreamingMarkdown::new(MarkdownRenderOptions::default()),
            markdown_committed_lines: 0,
            markdown_preview_rows: 0,
            final_markdown: None,
            syntax_highlighting: true,
            trusted_roots: Vec::new(),
            prompt_color: None,
            active_tools: HashMap::new(),
            active_turn_input: None,
            active_turn_input_inline_drawn: false,
            active_turn_input_modal_depth: 0,
            last_fullscreen_frame: None,
        }
    }
}

#[derive(Clone)]
struct ActiveFullscreenHandle {
    state: Weak<Mutex<OutputState>>,
}

fn active_fullscreen_slot() -> &'static Mutex<Option<ActiveFullscreenHandle>> {
    static ACTIVE: OnceLock<Mutex<Option<ActiveFullscreenHandle>>> = OnceLock::new();
    ACTIVE.get_or_init(|| Mutex::new(None))
}

fn terminal_modal_slot() -> &'static Mutex<()> {
    static MODAL: OnceLock<Mutex<()>> = OnceLock::new();
    MODAL.get_or_init(|| Mutex::new(()))
}

#[derive(Clone)]
struct ActiveTurnInputHandle {
    state: Weak<Mutex<OutputState>>,
}

fn active_turn_input_slot() -> &'static Mutex<Option<ActiveTurnInputHandle>> {
    static ACTIVE: OnceLock<Mutex<Option<ActiveTurnInputHandle>>> = OnceLock::new();
    ACTIVE.get_or_init(|| Mutex::new(None))
}

struct TerminalModalGuard {
    _guard: std::sync::MutexGuard<'static, ()>,
    active_turn_input: Option<ActiveTurnInputHandle>,
}

impl TerminalModalGuard {
    fn acquire() -> Self {
        let guard = terminal_modal_slot()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let active_turn_input = active_turn_input_slot()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone();
        if let Some(handle) = &active_turn_input {
            if let Some(state) = handle.state.upgrade() {
                suspend_active_turn_input_for_modal(
                    &mut state
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner()),
                );
            }
        }
        Self {
            _guard: guard,
            active_turn_input,
        }
    }
}

impl Drop for TerminalModalGuard {
    fn drop(&mut self) {
        let Some(handle) = &self.active_turn_input else {
            return;
        };
        let Some(state) = handle.state.upgrade() else {
            return;
        };
        resume_active_turn_input_after_modal(
            &mut state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()),
        );
    }
}

struct ActiveFullscreenSuspendGuard {
    state: Weak<Mutex<OutputState>>,
    restore: bool,
}

impl ActiveFullscreenSuspendGuard {
    fn acquire() -> Result<Self> {
        let handle = active_fullscreen_slot()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone();
        let Some(handle) = handle else {
            return Ok(Self {
                state: Weak::new(),
                restore: false,
            });
        };
        let Some(state) = handle.state.upgrade() else {
            return Ok(Self {
                state: Weak::new(),
                restore: false,
            });
        };
        let restore = {
            let mut state = state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            // Cover the screen transition as well as the dialog itself. The
            // per-turn clock must not paint between alternate-screen guards.
            state.active_turn_input_modal_depth =
                state.active_turn_input_modal_depth.saturating_add(1);
            state.last_fullscreen_frame = None;
            state.fullscreen_guard.take().is_some()
        };
        Ok(Self {
            state: Arc::downgrade(&state),
            restore,
        })
    }
}

impl Drop for ActiveFullscreenSuspendGuard {
    fn drop(&mut self) {
        let Some(state) = self.state.upgrade() else {
            return;
        };
        let mut state = state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.active_turn_input_modal_depth = state.active_turn_input_modal_depth.saturating_sub(1);
        if self.restore && state.fullscreen_guard.is_none() {
            if let Ok(guard) = AlternateScreenGuard::enter() {
                state.fullscreen_guard = Some(guard);
                state.last_fullscreen_frame = None;
                let _ = render_fullscreen_locked(&mut state, None);
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TuiMode {
    Default,
    Fullscreen,
}

#[derive(Debug, Clone, Copy)]
enum FullscreenScroll {
    PageUp,
    PageDown,
    Top,
    Bottom,
    WheelUp(Duration),
    WheelDown(Duration),
}

impl TuiMode {
    pub fn label(self) -> &'static str {
        match self {
            Self::Default => "default",
            Self::Fullscreen => "fullscreen",
        }
    }
}

impl ConversationUi {
    pub fn detect() -> Self {
        let ui = Self {
            inner: Arc::new(Mutex::new(OutputState::default())),
            progress_epoch: Arc::new(AtomicU64::new(0)),
            color: io::stdout().is_terminal() && std::env::var_os("NO_COLOR").is_none(),
        };
        *active_fullscreen_slot()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(ActiveFullscreenHandle {
            state: Arc::downgrade(&ui.inner),
        });
        ui
    }

    pub fn interactive(&self) -> bool {
        io::stdin().is_terminal() && io::stdout().is_terminal()
    }

    pub fn set_syntax_highlighting(&self, enabled: bool) {
        let mut state = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.syntax_highlighting = enabled;
        let columns = terminal::size().map_or(80, |(columns, _)| usize::from(columns));
        state.markdown_stream = StreamingMarkdown::new(MarkdownRenderOptions {
            columns: conversation_content_columns(columns),
            syntax_highlighting: enabled,
        });
        state.markdown_committed_lines = 0;
        state.markdown_preview_rows = 0;
        state.final_markdown = None;
    }

    pub fn set_verbose(&self, enabled: bool) {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .verbose = enabled;
    }

    fn footer_token_usage(&self) -> Option<(u64, bool)> {
        let state = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.last_turn_duration.map(|_| {
            if let Some((tokens, estimated)) = state.live_output {
                (tokens.max(state.last_turn_usage.output_tokens), estimated)
            } else if state.last_turn_usage.output_tokens > 0 {
                (state.last_turn_usage.output_tokens, false)
            } else {
                (estimated_response_tokens(state.response_chars) as u64, true)
            }
        })
    }

    pub fn set_trusted_roots(&self, roots: Vec<PathBuf>) {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .trusted_roots = roots;
    }

    pub fn set_prompt_color(&self, color: Option<&str>) -> Result<()> {
        if color.is_some_and(|color| prompt_color_value(color).is_none()) {
            anyhow::bail!("unknown prompt color")
        }
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .prompt_color = color.map(ToOwned::to_owned);
        Ok(())
    }

    pub fn tui_mode(&self) -> TuiMode {
        let state = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if state.fullscreen_guard.is_some() {
            TuiMode::Fullscreen
        } else {
            TuiMode::Default
        }
    }

    pub fn set_tui_mode(&self, mode: TuiMode) -> Result<()> {
        let mut state = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        match mode {
            TuiMode::Default => {
                state.fullscreen_composer_reserve = 1;
                state.fullscreen.set_composer_reserve(1);
                state.last_fullscreen_frame = None;
                drop(state.fullscreen_guard.take());
            }
            TuiMode::Fullscreen => {
                if state.fullscreen_guard.is_none() {
                    state.fullscreen_guard = Some(AlternateScreenGuard::enter()?);
                    state.last_fullscreen_frame = None;
                }
                render_fullscreen_locked(&mut state, None)?;
            }
        }
        Ok(())
    }

    pub fn set_fullscreen_header(&self, header: String) -> Result<()> {
        let mut state = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.fullscreen_header = single_line(&header, 512);
        if state.fullscreen_guard.is_some() {
            render_fullscreen_locked(&mut state, None)?;
        }
        Ok(())
    }

    pub fn replace_fullscreen_transcript(&self, lines: &[String]) -> Result<()> {
        self.progress_epoch.fetch_add(1, Ordering::AcqRel);
        let mut state = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.turn_started_at = None;
        state.last_turn_duration = None;
        state.last_turn_usage = SessionUsage::default();
        state.response_chars = 0;
        state.pending_stream_chars = 0;
        state.live_output = None;
        state.output_counter = SmoothedTokenCount::default();
        state.last_progress_tick = None;
        state.last_progress_tokens = 0;
        state.fullscreen_stream.clear();
        state.active_tools.clear();
        state.tool_displays.clear();
        state.tool_display_order.clear();
        reset_markdown_stream(&mut state);
        state.fullscreen.clear();
        let empty = lines.len() == 1 && lines[0] == EMPTY_TRANSCRIPT_MESSAGE;
        if !empty {
            for line in lines {
                state.fullscreen.push_message(line);
            }
        }
        if state.fullscreen_guard.is_some() {
            render_fullscreen_locked(&mut state, None)?;
        }
        Ok(())
    }

    pub fn record_user_input(&self, input: &str) -> Result<()> {
        let mut state = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.fullscreen.push_message(&format!("You\n{input}"));
        if state.fullscreen_guard.is_some() {
            state.fullscreen_composer_reserve = 1;
            state.fullscreen.set_composer_reserve(1);
            render_fullscreen_locked(&mut state, None)?;
        }
        Ok(())
    }

    pub fn queued_user_input(&self, input: &str) -> Result<()> {
        if !self.fullscreen_active() {
            let mut frame = new_inline_frame();
            print_committed_prompt(&mut frame, input)?;
            flush_inline_frame(frame)?;
        }
        Ok(())
    }

    fn fullscreen_active(&self) -> bool {
        self.tui_mode() == TuiMode::Fullscreen
    }

    fn render_fullscreen_prompt(&self, composer: &[u8], reserve: u16) -> Result<()> {
        let mut state = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if state.fullscreen_guard.is_none() {
            return Ok(());
        }
        state.fullscreen_composer_reserve = reserve.max(1);
        let reserve = state.fullscreen_composer_reserve;
        state.fullscreen.set_composer_reserve(reserve);
        render_fullscreen_locked(&mut state, Some(composer))
    }

    fn set_active_turn_input(&self, buffer: &str, cursor_byte: usize, hint: &str) -> Result<()> {
        let frame = render_active_turn_input_frame(buffer, cursor_byte, hint, self.color)?;
        let frame_rows = frame.rows;
        let mut state = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if state.fullscreen_guard.is_none() && state.active_turn_input_inline_drawn {
            let mut out = io::stdout().lock();
            suspend_inline_active_turn_input(&mut out, &mut state)?;
            out.flush()?;
        }
        state.active_turn_input = Some(frame);
        state.fullscreen_composer_reserve = frame_rows;
        state.fullscreen.set_composer_reserve(frame_rows);
        if state.active_turn_input_modal_depth > 0 {
            return Ok(());
        }
        if state.fullscreen_guard.is_some() {
            return render_fullscreen_locked(&mut state, None);
        }
        let mut out = io::stdout().lock();
        resume_inline_active_turn_input(&mut out, &mut state)?;
        out.flush()?;
        Ok(())
    }

    fn clear_active_turn_input(&self) -> Result<()> {
        let mut state = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if state.fullscreen_guard.is_some() {
            state.active_turn_input = None;
            state.fullscreen_composer_reserve = 1;
            state.fullscreen.set_composer_reserve(1);
            return render_fullscreen_locked(&mut state, None);
        }
        let mut out = io::stdout().lock();
        suspend_inline_active_turn_input(&mut out, &mut state)?;
        state.active_turn_input = None;
        out.flush()?;
        Ok(())
    }

    fn fullscreen_scroll(&self, direction: FullscreenScroll) -> Result<()> {
        let mut state = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if state.fullscreen_guard.is_none() {
            return Ok(());
        }
        match direction {
            FullscreenScroll::PageUp => state.fullscreen.scroll_half_page(WheelDirection::Up),
            FullscreenScroll::PageDown => state.fullscreen.scroll_half_page(WheelDirection::Down),
            FullscreenScroll::Top => state.fullscreen.scroll_to_top(),
            FullscreenScroll::Bottom => state.fullscreen.scroll_to_bottom(),
            FullscreenScroll::WheelUp(at) => {
                state.fullscreen.clear_selection();
                state.fullscreen.wheel(WheelDirection::Up, at);
            }
            FullscreenScroll::WheelDown(at) => {
                state.fullscreen.clear_selection();
                state.fullscreen.wheel(WheelDirection::Down, at);
            }
        }
        Ok(())
    }

    fn fullscreen_selection_start(&self, row: u16, column: u16, kind: ClickKind) -> bool {
        let mut state = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if state.fullscreen_guard.is_none() || row == 0 {
            return false;
        }
        state.fullscreen.click(
            ViewportPoint {
                row: usize::from(row - 1),
                column: usize::from(column),
            },
            kind,
        )
    }

    pub fn view_live_transcript(&self) -> Result<()> {
        let lines = {
            let state = self
                .inner
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let mut lines = VecDeque::new();
            let mut bytes = 0usize;
            for (text, action) in state.fullscreen.transcript_rows() {
                let expanded = match action {
                    Some(TranscriptAction::ToggleTool(id)) => state
                        .tool_displays
                        .get(id)
                        .map(|display| display.content.as_str()),
                    _ => None,
                };
                for line in std::iter::once(text).chain(expanded.into_iter().flat_map(str::lines)) {
                    let mut end = line.len().min(16 * 1024);
                    while !line.is_char_boundary(end) {
                        end -= 1;
                    }
                    let line = line[..end].to_owned();
                    bytes = bytes.saturating_add(line.len());
                    lines.push_back(line);
                    while bytes > 8 * 1024 * 1024 || lines.len() > 10_000 {
                        if let Some(old) = lines.pop_front() {
                            bytes = bytes.saturating_sub(old.len());
                        }
                    }
                }
            }
            lines.into_iter().collect::<Vec<_>>()
        };
        view_transcript(&lines)
    }

    fn fullscreen_action_at(&self, row: u16, column: u16) -> Option<TranscriptAction> {
        let state = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if state.fullscreen_guard.is_none() || row == 0 {
            return None;
        }
        state.fullscreen.action_at(ViewportPoint {
            row: usize::from(row - 1),
            column: usize::from(column),
        })
    }

    fn perform_fullscreen_action(&self, action: &TranscriptAction) -> Result<String> {
        let mut state = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        match action {
            TranscriptAction::ToggleTool(id) => {
                let Some(display) = state.tool_displays.get_mut(id) else {
                    return Ok("Tool result is no longer available".to_owned());
                };
                display.expanded = !display.expanded;
                let expanded = display.expanded;
                let symbol = if display.is_error { "✗" } else { "✓" };
                let mut text = format!(
                    "  ╰─ {symbol} {} {}",
                    display.name,
                    format_duration(display.elapsed_ms)
                );
                if expanded {
                    for line in display.content.lines() {
                        text.push_str("\n      ");
                        text.push_str(line);
                    }
                    text.push_str("\n      (click to collapse)");
                } else {
                    if !display.preview.is_empty() {
                        text.push_str(" · ");
                        text.push_str(&display.preview);
                    }
                    text.push_str(" (click to expand)");
                }
                let action = TranscriptAction::ToggleTool(id.clone());
                state.fullscreen.replace_action_message(&action, &text);
                if state.fullscreen_guard.is_some() {
                    render_fullscreen_locked(&mut state, None)?;
                }
                Ok(if expanded {
                    "Expanded tool result".to_owned()
                } else {
                    "Collapsed tool result".to_owned()
                })
            }
            TranscriptAction::OpenUrl(target) => {
                let target = target.clone();
                drop(state);
                open_external_url(&target)?;
                Ok("Opened link".to_owned())
            }
            TranscriptAction::OpenFile(path) => {
                let path = trusted_file_path(path, &state.trusted_roots)
                    .context("file is outside the trusted workspace or no longer exists")?;
                drop(state);
                open_external_file(&path)?;
                Ok("Opened file".to_owned())
            }
        }
    }

    fn fullscreen_selection_drag(&self, row: u16, column: u16) -> bool {
        let mut state = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if state.fullscreen_guard.is_none() || row == 0 {
            return false;
        }
        state.fullscreen.drag_to(ViewportPoint {
            row: usize::from(row - 1),
            column: usize::from(column),
        })
    }

    fn fullscreen_selection_finish(&self) -> Option<String> {
        let mut state = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.fullscreen.finish_selection();
        state.fullscreen.selected_text()
    }

    fn fullscreen_has_selection(&self) -> bool {
        let state = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.fullscreen.has_selection()
    }

    fn fullscreen_selection_move(&self, movement: SelectionFocusMove) -> bool {
        let mut state = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.fullscreen.move_selection_focus(movement)
    }

    fn fullscreen_selection_clear(&self) -> bool {
        let mut state = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let had_selection = state.fullscreen.has_selection();
        state.fullscreen.clear_selection();
        had_selection
    }

    fn fullscreen_selection_take(&self) -> Option<String> {
        let mut state = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let selected = state.fullscreen.selected_text();
        state.fullscreen.clear_selection();
        selected
    }

    fn resize_fullscreen(&self, columns: u16, rows: u16) -> Result<()> {
        let mut state = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if state.fullscreen_guard.is_none() {
            return Ok(());
        }
        state.fullscreen.resize(rows, columns);
        state.last_fullscreen_frame = None;
        Ok(())
    }

    fn invalidate_fullscreen_frame(&self) {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .last_fullscreen_frame = None;
    }

    pub fn banner(
        &self,
        model: &str,
        cwd: &std::path::Path,
        _session: uuid::Uuid,
        mode: PermissionMode,
    ) -> Result<()> {
        if self.fullscreen_active() {
            // The caller seeds the richer session header before acquiring the
            // alternate screen. Do not overwrite it with the inline banner's
            // reduced metadata after the first fullscreen frame is visible.
            return Ok(());
        }
        let width = terminal::size()
            .map(|(width, _)| usize::from(width).max(20))
            .unwrap_or(80);
        let accent = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .prompt_color
            .as_deref()
            .and_then(prompt_color_value)
            .unwrap_or(Color::Rgb {
                r: 210,
                g: 120,
                b: 86,
            });
        let emblem = if width >= 44 {
            ["╭───────╮", "│  >_   │", "╰───────╯"]
        } else {
            ["", "", ""]
        };
        let gutter = if width >= 44 { 14 } else { 2 };
        let text_width = width.saturating_sub(gutter + 1);
        let details = [
            format!("open-agent-harness v{}", env!("CARGO_PKG_VERSION")),
            format!("{} · {}", model, mode_label(mode)),
            compact_display_path(cwd, text_width),
        ];
        let mut out = new_inline_frame();
        queue!(out, Print(RAW_LINE_END))?;
        for (index, detail) in details.iter().enumerate() {
            queue!(out, Print("  "))?;
            if self.color {
                queue!(out, SetForegroundColor(accent))?;
            }
            if !emblem[index].is_empty() {
                queue!(out, Print(emblem[index]), Print("   "))?;
            }
            if self.color {
                queue!(
                    out,
                    ResetColor,
                    SetAttribute(if index == 0 {
                        Attribute::Bold
                    } else {
                        Attribute::Dim
                    })
                )?;
            }
            let detail = visible_line(detail, text_width);
            if index == 0 && self.color {
                let version = detail.find(" v").unwrap_or(detail.len());
                queue!(
                    out,
                    Print(&detail[..version]),
                    SetAttribute(Attribute::Reset),
                    SetAttribute(Attribute::Dim),
                    Print(&detail[version..])
                )?;
            } else {
                queue!(out, Print(detail))?;
            }
            if self.color {
                queue!(out, ResetColor, SetAttribute(Attribute::Reset))?;
            }
            queue!(out, Print(RAW_LINE_END))?;
        }
        queue!(out, Print(RAW_LINE_END))?;
        flush_inline_frame(out)?;
        Ok(())
    }

    pub fn event(&self, event: &QueryEvent) {
        if let QueryEvent::OutputProgress {
            output_tokens,
            estimated,
        } = event
        {
            let mut state = self.inner.lock().unwrap_or_else(|error| error.into_inner());
            if state.turn_started_at.is_some() {
                state.live_output = Some((*output_tokens, *estimated));
                state
                    .output_counter
                    .retarget(*output_tokens, Instant::now());
            }
            return;
        }
        let start_progress = matches!(event, QueryEvent::TurnStarted) && self.interactive();
        let generation = if matches!(
            event,
            QueryEvent::TurnStarted
                | QueryEvent::TurnFinished { .. }
                | QueryEvent::TurnInterrupted
                | QueryEvent::TurnFailed { .. }
        ) {
            self.progress_epoch
                .fetch_add(1, Ordering::AcqRel)
                .saturating_add(1)
        } else {
            self.progress_epoch.load(Ordering::Acquire)
        };
        let mut progress_label = match event {
            QueryEvent::RequestStarted { round: 1 } => Some("Working".to_owned()),
            QueryEvent::RequestStarted { round } => Some(format!("Continuing · round {round}")),
            QueryEvent::RequestRetry {
                attempt,
                max_attempts,
                delay_ms,
                reason,
            } => Some(format!(
                "Retrying request {attempt}/{max_attempts} in {:.1}s · {}",
                *delay_ms as f64 / 1000.0,
                single_line(reason, 80)
            )),
            QueryEvent::CompactStarted { .. } => Some("Compressing context".to_owned()),
            _ => None,
        };
        let mut state = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.progress_color = self.color;
        match event {
            QueryEvent::TurnStarted => {
                state.turn_started_at = Some(Instant::now());
                state.last_turn_duration = None;
                state.response_chars = 0;
                state.pending_stream_chars = 0;
                state.live_output = None;
                state.output_counter = SmoothedTokenCount::default();
                state.last_progress_tick = None;
                state.last_progress_tokens = 0;
                state.progress_label = "Working".to_owned();
            }
            QueryEvent::AssistantMessage { display_text, .. } => {
                let display_chars = display_text.chars().count();
                state.response_chars = state
                    .response_chars
                    .saturating_sub(state.pending_stream_chars)
                    .saturating_add(state.pending_stream_chars.max(display_chars));
                state.pending_stream_chars = 0;
                let tokens = state.live_output.map_or_else(
                    || estimated_response_tokens(state.response_chars) as u64,
                    |(tokens, _)| tokens,
                );
                state.output_counter.snap(tokens);
            }
            QueryEvent::ToolStarted { id, name, .. } => {
                state
                    .active_tools
                    .insert(id.clone(), ActiveToolDisplay { name: name.clone() });
            }
            QueryEvent::ToolFinished { id, .. } => {
                state.active_tools.remove(id);
            }
            QueryEvent::TurnFinished { usage } => {
                state.active_tools.clear();
                state.last_turn_duration = state.turn_started_at.take().map(|at| at.elapsed());
                state.last_turn_usage = usage.clone();
                state.pending_stream_chars = 0;
                let tokens = state
                    .live_output
                    .map_or(usage.output_tokens, |(tokens, _)| {
                        tokens.max(usage.output_tokens)
                    });
                state.output_counter.snap(tokens);
            }
            QueryEvent::TurnInterrupted | QueryEvent::TurnFailed { .. } => {
                state.active_tools.clear();
                state.turn_started_at = None;
                state.pending_stream_chars = 0;
            }
            _ => {}
        }
        if matches!(
            event,
            QueryEvent::ToolStarted { .. } | QueryEvent::ToolFinished { .. }
        ) && !state.active_tools.is_empty()
        {
            progress_label = Some(active_tools_label(&state.active_tools));
        }
        if let Some(label) = &progress_label {
            state.progress_label.clone_from(label);
        } else if matches!(event, QueryEvent::ToolFinished { .. }) && state.active_tools.is_empty()
        {
            state.progress_label = "Working".to_owned();
        }
        apply_fullscreen_event(&mut state, event);
        if state.fullscreen_guard.is_some() {
            if let Some(label) = progress_label.as_deref() {
                state.fullscreen.set_status(Some(label));
            }
        }
        if state.fullscreen_guard.is_some() {
            let _ = render_fullscreen_locked(&mut state, None);
            drop(state);
            if start_progress {
                self.start_progress(generation);
            }
            return;
        }
        let mut out = new_inline_frame();
        let _ = suspend_inline_active_turn_input(&mut out, &mut state);
        match event {
            QueryEvent::OutputProgress { .. } => unreachable!("numeric progress handled above"),
            QueryEvent::TurnStarted => {
                clear_status(&mut out, &mut state);
            }
            QueryEvent::RequestStarted { .. } => {
                clear_status(&mut out, &mut state);
            }
            QueryEvent::RequestRetry {
                attempt,
                max_attempts,
                delay_ms,
                reason,
            } => {
                clear_status(&mut out, &mut state);
                close_assistant(&mut out, &mut state);
                let label = format!(
                    "Retrying request {attempt}/{max_attempts} in {:.1}s · {}",
                    *delay_ms as f64 / 1000.0,
                    single_line(reason, 80)
                );
                state.progress_label = label;
            }
            QueryEvent::AssistantMessage { .. } => {
                clear_status(&mut out, &mut state);
                let rendered = state.final_markdown.take().unwrap_or_default();
                let preview_anchor =
                    clear_assistant_markdown_preview(&mut out, &mut state).unwrap_or(false);
                let start = state.markdown_committed_lines.min(rendered.lines.len());
                if start < rendered.lines.len() {
                    let _ = write_assistant_markdown_lines_at(
                        &mut out,
                        self.color,
                        &mut state.assistant_open,
                        &rendered.lines[start..],
                        preview_anchor,
                    );
                }
                state.markdown_committed_lines = rendered.lines.len();
            }
            QueryEvent::CheckpointCreated { .. } => {}
            QueryEvent::ToolStarted { name, summary, .. } => {
                clear_status(&mut out, &mut state);
                close_assistant(&mut out, &mut state);
                let columns = terminal::size().map_or(80, |(columns, _)| usize::from(columns));
                let available = conversation_content_columns(columns);
                let label = visible_line(&sanitize_inline(name), available);
                let _ = queue!(out, Print(message_gutter(assistant_bullet())));
                if self.color {
                    let _ = queue!(out, SetAttribute(Attribute::Bold));
                }
                let _ = queue!(out, Print(&label));
                if self.color {
                    let _ = queue!(out, SetAttribute(Attribute::Reset));
                }
                if !summary.is_empty() {
                    let remaining =
                        available.saturating_sub(UnicodeWidthStr::width(label.as_str()));
                    let _ = queue!(
                        out,
                        Print(visible_line(
                            &format!("({})", single_line(summary, 4096)),
                            remaining
                        ))
                    );
                }
                let _ = queue!(out, Print(RAW_LINE_END));
            }
            QueryEvent::ToolFinished {
                content, is_error, ..
            } => {
                clear_status(&mut out, &mut state);
                close_assistant(&mut out, &mut state);
                if self.color {
                    let _ = queue!(
                        out,
                        SetForegroundColor(if *is_error {
                            Color::Red
                        } else {
                            Color::DarkGrey
                        })
                    );
                }
                let columns = terminal::size().map_or(80, |(columns, _)| usize::from(columns));
                for line in tool_result_lines(content, columns, state.verbose) {
                    let _ = queue!(out, Print(line), Print(RAW_LINE_END));
                }
                if self.color {
                    let _ = queue!(out, ResetColor);
                }
            }
            QueryEvent::CompactStarted { .. } => {
                clear_status(&mut out, &mut state);
                close_assistant(&mut out, &mut state);
            }
            QueryEvent::CompactFinished {
                before_tokens,
                after_tokens,
                ..
            } => {
                clear_status(&mut out, &mut state);
                let _ = muted_line(
                    &mut out,
                    self.color,
                    &format!(
                        "{}Context {before_tokens} → {after_tokens} estimated tokens",
                        message_gutter("✓")
                    ),
                );
            }
            QueryEvent::TurnFinished { .. } => {
                clear_status(&mut out, &mut state);
                close_assistant(&mut out, &mut state);
                if let Some(duration) = state
                    .last_turn_duration
                    .filter(|duration| *duration > Duration::from_secs(30))
                {
                    let _ = muted_line(
                        &mut out,
                        self.color,
                        &format!(
                            "{}Worked for {}",
                            message_gutter("✻"),
                            format_duration(duration.as_millis())
                        ),
                    );
                }
                let _ = queue!(out, Print(RAW_LINE_END));
            }
            QueryEvent::TurnInterrupted => {
                clear_status(&mut out, &mut state);
                let _ = finish_interrupted_markdown(&mut out, self.color, &mut state);
                close_assistant(&mut out, &mut state);
                let _ = muted_line(
                    &mut out,
                    self.color,
                    &format!("{}Interrupted", message_gutter("■")),
                );
                let _ = queue!(out, Print(RAW_LINE_END));
            }
            QueryEvent::TurnFailed { message } => {
                clear_status(&mut out, &mut state);
                let _ = finish_interrupted_markdown(&mut out, self.color, &mut state);
                close_assistant(&mut out, &mut state);
                if self.color {
                    let _ = queue!(out, SetForegroundColor(Color::Red));
                }
                for (index, line) in bounded_error_lines(message).iter().enumerate() {
                    let prefix = if index == 0 { "  Error: " } else { "         " };
                    let _ = queue!(out, Print(prefix), Print(line), Print(RAW_LINE_END));
                }
                let _ = queue!(out, Print(RAW_LINE_END));
                if self.color {
                    let _ = queue!(out, ResetColor);
                }
            }
        }
        let _ = resume_inline_active_turn_input(&mut out, &mut state);
        let _ = flush_inline_frame(out);
        drop(state);
        if start_progress {
            self.start_progress(generation);
        }
    }

    fn start_progress(&self, generation: u64) {
        let ui = self.clone();
        std::thread::spawn(move || {
            loop {
                std::thread::sleep(TOKEN_ANIMATION_FRAME);
                if ui.progress_epoch.load(Ordering::Acquire) != generation {
                    break;
                }
                ui.tick_progress(generation);
            }
        });
    }

    fn tick_progress(&self, generation: u64) {
        if self.progress_epoch.load(Ordering::Acquire) != generation {
            return;
        }
        let mut state = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if self.progress_epoch.load(Ordering::Acquire) != generation
            || state.turn_started_at.is_none()
            || state.active_turn_input_modal_depth > 0
        {
            return;
        }
        let now = Instant::now();
        let tokens = state.output_counter.advance(now);
        if state.last_progress_tokens == tokens
            && state
                .last_progress_tick
                .is_some_and(|at| now.saturating_duration_since(at) < Duration::from_millis(120))
        {
            return;
        }
        state.last_progress_tick = Some(now);
        state.last_progress_tokens = tokens;
        let frames = spinner_frames();
        let elapsed = state
            .turn_started_at
            .map_or(Duration::ZERO, |at| now.saturating_duration_since(at));
        let glyph = frames[(elapsed.as_millis() / 120) as usize % frames.len()];
        let columns = terminal::size().map_or(80, |(columns, _)| usize::from(columns));
        let status = live_progress_status(&state, conversation_content_columns(columns));
        if state.fullscreen_guard.is_some() {
            state
                .fullscreen
                .set_status(Some(&format!("{glyph} {status}")));
            let _ = render_fullscreen_locked(&mut state, None);
            return;
        }
        let mut out = new_inline_frame();
        if state.status_open && state.active_turn_input_inline_drawn {
            if let Some(input) = &state.active_turn_input {
                let distance = input.cursor_row.saturating_add(1);
                let _ = queue!(
                    out,
                    cursor::MoveUp(distance),
                    cursor::MoveToColumn(0),
                    Clear(ClearType::CurrentLine)
                );
                let _ = styled_status_frame(&mut out, self.color, glyph, &status);
                let _ = queue!(
                    out,
                    cursor::MoveDown(distance),
                    cursor::MoveToColumn(input.cursor_column)
                );
                let _ = flush_inline_frame(out);
                return;
            }
        }
        let _ = suspend_inline_active_turn_input(&mut out, &mut state);
        clear_status(&mut out, &mut state);
        let status_below_assistant = state.assistant_open;
        if status_below_assistant {
            let _ = queue!(out, Print(RAW_LINE_END));
        }
        let _ = styled_status_frame(&mut out, self.color, glyph, &status);
        state.status_open = true;
        state.status_below_assistant = status_below_assistant;
        let _ = resume_inline_active_turn_input(&mut out, &mut state);
        let _ = flush_inline_frame(out);
    }

    pub fn text_delta(&self, delta: &str) {
        let mut state = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let delta_chars = delta.chars().count();
        state.response_chars = state.response_chars.saturating_add(delta_chars);
        state.pending_stream_chars = state.pending_stream_chars.saturating_add(delta_chars);
        if state.live_output.is_none() && state.turn_started_at.is_some() {
            let tokens = estimated_response_tokens(state.response_chars) as u64;
            state.output_counter.retarget(tokens, Instant::now());
        }
        refresh_markdown_stream_columns(&mut state);
        let frame = append_bounded_fullscreen_stream(&mut state, delta);
        if state.fullscreen_guard.is_some() {
            let _ = render_fullscreen_locked(&mut state, None);
            return;
        }
        let mut out = new_inline_frame();
        let _ = suspend_inline_active_turn_input(&mut out, &mut state);
        clear_status(&mut out, &mut state);
        let mut preview_anchor =
            clear_assistant_markdown_preview(&mut out, &mut state).unwrap_or(false);
        let start = state.markdown_committed_lines.min(frame.stable.lines.len());
        if start < frame.stable.lines.len() {
            let _ = write_assistant_markdown_lines_at(
                &mut out,
                self.color,
                &mut state.assistant_open,
                &frame.stable.lines[start..],
                preview_anchor,
            );
            state.markdown_committed_lines = frame.stable.lines.len();
            preview_anchor = false;
        }
        if !frame.unstable.lines.is_empty() {
            let (columns, rows) = terminal::size()
                .map(|(columns, rows)| (usize::from(columns), usize::from(rows)))
                .unwrap_or((80, 24));
            let bounded_preview = bounded_markdown_preview(
                &frame.unstable.lines,
                columns,
                rows.saturating_sub(
                    state
                        .active_turn_input
                        .as_ref()
                        .map_or(4, |frame| usize::from(frame.rows) + 1),
                )
                .max(1),
            );
            let preview_lines = bounded_preview
                .as_deref()
                .unwrap_or(frame.unstable.lines.as_slice());
            let _ = write_assistant_markdown_lines_at(
                &mut out,
                self.color,
                &mut state.assistant_open,
                preview_lines,
                preview_anchor,
            );
            state.markdown_preview_rows = rendered_markdown_rows(preview_lines, columns);
        }
        let _ = resume_inline_active_turn_input(&mut out, &mut state);
        let _ = flush_inline_frame(out);
    }

    pub fn response(&self, text: &str) -> Result<()> {
        if text.is_empty() {
            return Ok(());
        }
        let mut state = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        refresh_markdown_stream_columns(&mut state);
        let frame = append_bounded_fullscreen_stream(&mut state, text);
        finish_fullscreen_stream(&mut state);
        if state.fullscreen_guard.is_some() {
            render_fullscreen_locked(&mut state, None)?;
            reset_markdown_stream(&mut state);
            return Ok(());
        }
        let mut out = io::stdout().lock();
        suspend_inline_active_turn_input(&mut out, &mut state)?;
        clear_status(&mut out, &mut state);
        let mut preview_anchor = clear_assistant_markdown_preview(&mut out, &mut state)?;
        let stable_start = state.markdown_committed_lines.min(frame.stable.lines.len());
        if stable_start < frame.stable.lines.len() {
            write_assistant_markdown_lines_at(
                &mut out,
                self.color,
                &mut state.assistant_open,
                &frame.stable.lines[stable_start..],
                preview_anchor,
            )?;
            state.markdown_committed_lines = frame.stable.lines.len();
            preview_anchor = false;
        }
        let rendered = state.markdown_stream.finish();
        let start = state.markdown_committed_lines.min(rendered.lines.len());
        if start < rendered.lines.len() {
            write_assistant_markdown_lines_at(
                &mut out,
                self.color,
                &mut state.assistant_open,
                &rendered.lines[start..],
                preview_anchor,
            )?;
        }
        close_assistant(&mut out, &mut state);
        queue!(out, Print(RAW_LINE_END))?;
        resume_inline_active_turn_input(&mut out, &mut state)?;
        out.flush()?;
        reset_markdown_stream(&mut state);
        Ok(())
    }
}

fn render_fullscreen_locked(state: &mut OutputState, composer: Option<&[u8]>) -> Result<()> {
    let (columns, rows) = terminal::size().unwrap_or((80, 24));
    if let Some(started) = state.turn_started_at {
        let frames = spinner_frames();
        let glyph = frames[(started.elapsed().as_millis() / 120) as usize % frames.len()];
        state.fullscreen.set_status(Some(&format!(
            "{glyph} {}",
            live_progress_status(state, conversation_content_columns(usize::from(columns)))
        )));
    }
    state.fullscreen.resize(rows, columns);
    state
        .fullscreen
        .set_composer_reserve(state.fullscreen_composer_reserve.max(1));
    let rendered = state
        .fullscreen
        .render_ansi(FrameSpec::new(&state.fullscreen_header, &[]));
    let mut frame = Vec::with_capacity(rendered.bytes.len().saturating_add(512));
    let synchronized = synchronized_output_supported();
    if synchronized {
        frame.extend_from_slice(SYNC_OUTPUT_START);
    }
    frame.extend_from_slice(rendered.bytes.as_bytes());
    let active_composer = (state.active_turn_input_modal_depth == 0)
        .then(|| {
            state
                .active_turn_input
                .as_ref()
                .map(|frame| frame.bytes.as_slice())
        })
        .flatten();
    if let Some(composer) = composer.or(active_composer) {
        let composer_row = rendered
            .rows
            .saturating_sub(usize::from(state.fullscreen_composer_reserve))
            .min(usize::from(u16::MAX)) as u16;
        queue!(frame, cursor::MoveTo(0, composer_row), cursor::Show)?;
        frame.extend_from_slice(composer);
    } else {
        queue!(frame, cursor::Hide)?;
    }
    if synchronized {
        frame.extend_from_slice(SYNC_OUTPUT_END);
    }
    if state.last_fullscreen_frame.as_deref() == Some(frame.as_slice()) {
        return Ok(());
    }
    let mut out = io::stdout().lock();
    out.write_all(&frame)?;
    out.flush()?;
    state.last_fullscreen_frame = Some(frame);
    Ok(())
}

fn render_active_turn_input_frame(
    buffer: &str,
    cursor_byte: usize,
    hint: &str,
    color: bool,
) -> Result<ActiveTurnInputFrame> {
    let (columns, height) = terminal::size().map_or((80, 24), |(columns, rows)| {
        (usize::from(columns).max(4), usize::from(rows))
    });
    let prefix = if columns >= 2 { "❯ " } else { "❯" };
    let prefix_width = UnicodeWidthStr::width(prefix);
    let available = columns
        .saturating_sub(prefix_width)
        .saturating_sub(1)
        .max(1);
    let cursor_byte = cursor_byte.min(buffer.len());
    let rows = wrapped_input_rows(buffer, available);
    let cursor_row = wrapped_cursor_row(&rows, cursor_byte);
    let limit = height.saturating_sub(6).clamp(1, MAX_VISIBLE_INPUT_LINES);
    let start = cursor_row.saturating_sub(limit - 1);
    let end = (start + limit).min(rows.len());
    let visible_rows = end - start;
    let cursor_column = UnicodeWidthStr::width(&buffer[rows[cursor_row].byte_start..cursor_byte]);
    let rule = "─".repeat(columns.saturating_sub(1));
    let mut bytes = Vec::with_capacity(columns.saturating_mul(10));
    if color {
        queue!(bytes, SetForegroundColor(Color::DarkGrey))?;
    }
    queue!(
        bytes,
        cursor::MoveToColumn(0),
        Clear(ClearType::CurrentLine),
        Print(&rule),
        Print(RAW_LINE_END)
    )?;
    if color {
        queue!(bytes, ResetColor)?;
    }
    for (index, row) in rows[start..end].iter().enumerate() {
        queue!(bytes, Print(if index == 0 { prefix } else { "  " }))?;
        if buffer.is_empty() {
            if color {
                queue!(bytes, SetForegroundColor(Color::DarkGrey))?;
            }
            queue!(
                bytes,
                Print(visible_line("Send a follow-up message", available))
            )?;
            if color {
                queue!(bytes, ResetColor)?;
            }
        } else {
            queue!(bytes, Print(&buffer[row.byte_start..row.byte_end]))?;
        }
        queue!(bytes, Print(RAW_LINE_END))?;
    }
    if color {
        queue!(bytes, SetForegroundColor(Color::DarkGrey))?;
    }
    queue!(
        bytes,
        Print(&rule),
        Print(RAW_LINE_END),
        Print("  "),
        Print(visible_line(hint, columns.saturating_sub(4)))
    )?;
    if color {
        queue!(bytes, ResetColor)?;
    }
    queue!(
        bytes,
        cursor::MoveUp((visible_rows - (cursor_row - start) + 1) as u16),
        cursor::MoveToColumn(
            prefix_width
                .saturating_add(cursor_column)
                .min(columns.saturating_sub(1))
                .min(usize::from(u16::MAX)) as u16
        ),
        cursor::Show
    )?;
    Ok(ActiveTurnInputFrame {
        bytes,
        rows: (visible_rows + 3) as u16,
        cursor_row: (cursor_row - start + 1) as u16,
        cursor_column: prefix_width.saturating_add(cursor_column).min(columns - 1) as u16,
    })
}

fn draw_inline_active_turn_input(out: &mut impl Write, state: &OutputState) -> io::Result<()> {
    if state.active_turn_input_modal_depth > 0 {
        return Ok(());
    }
    if let Some(frame) = &state.active_turn_input {
        out.write_all(&frame.bytes)?;
    }
    Ok(())
}

fn suspend_inline_active_turn_input(
    out: &mut impl Write,
    state: &mut OutputState,
) -> io::Result<()> {
    if state.active_turn_input_inline_drawn {
        let Some(frame) = state.active_turn_input.as_ref() else {
            state.active_turn_input_inline_drawn = false;
            return Ok(());
        };
        queue!(
            out,
            cursor::MoveUp(frame.cursor_row),
            cursor::MoveToColumn(0),
            Clear(ClearType::FromCursorDown),
            cursor::MoveUp(1),
            cursor::MoveToColumn(0)
        )?;
        state.active_turn_input_inline_drawn = false;
    }
    Ok(())
}

fn resume_inline_active_turn_input(
    out: &mut impl Write,
    state: &mut OutputState,
) -> io::Result<()> {
    ensure_inline_progress(out, state)?;
    if state.active_turn_input.is_none()
        || state.active_turn_input_modal_depth > 0
        || state.active_turn_input_inline_drawn
    {
        return Ok(());
    }
    queue!(out, Print(RAW_LINE_END))?;
    state.active_turn_input_inline_drawn = true;
    draw_inline_active_turn_input(out, state)
}

fn ensure_inline_progress(out: &mut impl Write, state: &mut OutputState) -> io::Result<()> {
    let Some(started) = state.turn_started_at else {
        return Ok(());
    };
    if state.status_open
        || state.fullscreen_guard.is_some()
        || state.active_turn_input_modal_depth > 0
    {
        return Ok(());
    }
    let columns = terminal::size().map_or(80, |(columns, _)| usize::from(columns));
    let status = live_progress_status(state, conversation_content_columns(columns));
    let frames = spinner_frames();
    let glyph = frames[(started.elapsed().as_millis() / 120) as usize % frames.len()];
    if state.assistant_open {
        queue!(out, Print(RAW_LINE_END))?;
    }
    styled_status_frame(out, state.progress_color, glyph, &status)?;
    state.status_open = true;
    state.status_below_assistant = state.assistant_open;
    Ok(())
}

fn suspend_active_turn_input_for_modal(state: &mut OutputState) {
    state.active_turn_input_modal_depth = state.active_turn_input_modal_depth.saturating_add(1);
    if state.active_turn_input_modal_depth > 1 || state.active_turn_input.is_none() {
        return;
    }
    if state.fullscreen_guard.is_some() {
        let _ = render_fullscreen_locked(state, None);
    } else {
        let mut out = io::stdout().lock();
        let _ = suspend_inline_active_turn_input(&mut out, state);
        let _ = out.flush();
    }
}

fn resume_active_turn_input_after_modal(state: &mut OutputState) {
    state.active_turn_input_modal_depth = state.active_turn_input_modal_depth.saturating_sub(1);
    if state.active_turn_input_modal_depth > 0 || state.active_turn_input.is_none() {
        return;
    }
    if state.fullscreen_guard.is_some() {
        let _ = render_fullscreen_locked(state, None);
    } else {
        let mut out = io::stdout().lock();
        let _ = resume_inline_active_turn_input(&mut out, state);
        let _ = out.flush();
    }
}

fn finish_fullscreen_stream(state: &mut OutputState) {
    state.fullscreen.commit_streaming_line();
    state.fullscreen_stream.clear();
}

// Re-wraps the buffered assistant markdown at the live terminal width after a
// mid-turn resize. Skipped once lines were committed to the scrollback: those
// were wrapped at the old width and re-wrapping would desynchronize
// `markdown_committed_lines`.
fn refresh_markdown_stream_columns(state: &mut OutputState) {
    if state.markdown_committed_lines != 0 {
        return;
    }
    // Only rewrap on a definitive probe: falling back to a default width here
    // would flap the wrap width whenever the size ioctl transiently fails.
    if let Ok((columns, _)) = terminal::size() {
        state
            .markdown_stream
            .set_columns(conversation_content_columns(usize::from(columns)));
    }
}

fn reset_markdown_stream(state: &mut OutputState) {
    let columns = terminal::size().map_or(80, |(columns, _)| usize::from(columns));
    state.markdown_stream = StreamingMarkdown::new(MarkdownRenderOptions {
        columns: conversation_content_columns(columns),
        syntax_highlighting: state.syntax_highlighting,
    });
    state.markdown_committed_lines = 0;
    state.markdown_preview_rows = 0;
    state.final_markdown = None;
}

fn append_bounded_fullscreen_stream(
    state: &mut OutputState,
    delta: &str,
) -> StreamingMarkdownFrame {
    // Normalize controls, CRLF and tabs in the accumulated Markdown source;
    // normalizing each chunk independently corrupts split CRLF and code tabs.
    let frame = state.markdown_stream.append(delta);
    let delta = sanitize_multiline(delta);
    let available = MAX_FULLSCREEN_STREAM_BYTES.saturating_sub(state.fullscreen_stream.len());
    let mut end = available.min(delta.len());
    while !delta.is_char_boundary(end) {
        end = end.saturating_sub(1);
    }
    state.fullscreen_stream.push_str(&delta[..end]);
    let visible = format!("Assistant · {}", frame.combined().plain_text());
    state.fullscreen.set_streaming_line(Some(&visible));
    frame
}

fn apply_fullscreen_event(state: &mut OutputState, event: &QueryEvent) {
    match event {
        QueryEvent::OutputProgress { .. } => {}
        QueryEvent::TurnStarted => {
            finish_fullscreen_stream(state);
            state.fullscreen.set_status(None);
            let columns = terminal::size().map_or(80, |(columns, _)| usize::from(columns));
            state.markdown_stream = StreamingMarkdown::new(MarkdownRenderOptions {
                columns: conversation_content_columns(columns),
                syntax_highlighting: state.syntax_highlighting,
            });
            state.markdown_committed_lines = 0;
            state.markdown_preview_rows = 0;
            state.final_markdown = None;
        }
        QueryEvent::RequestStarted { round } => {
            let status = if *round == 1 {
                "Working…".to_owned()
            } else {
                format!("Continuing · round {round}…")
            };
            state.fullscreen.set_status(Some(&status));
        }
        QueryEvent::RequestRetry {
            attempt,
            max_attempts,
            delay_ms,
            reason,
        } => state.fullscreen.set_status(Some(&format!(
            "Retrying request {attempt}/{max_attempts} in {:.1}s · {}",
            *delay_ms as f64 / 1000.0,
            single_line(reason, 80)
        ))),
        QueryEvent::AssistantMessage { display_text, .. } => {
            state.fullscreen.set_status(None);
            refresh_markdown_stream_columns(state);
            state.markdown_stream.replace(display_text);
            let rendered = state.markdown_stream.finish();
            state.final_markdown = Some(rendered.clone());
            if !state.fullscreen_stream.is_empty() {
                state.fullscreen.set_streaming_line(None);
                state.fullscreen_stream.clear();
            }
            if !display_text.is_empty() {
                for (index, line) in rendered.lines.iter().enumerate() {
                    let text = if index == 0 {
                        format!("Assistant · {}", line.plain)
                    } else {
                        line.plain.clone()
                    };
                    if let Some(link) = line.links.first() {
                        state.fullscreen.push_action_message(
                            &text,
                            TranscriptAction::OpenUrl(link.target.clone()),
                        );
                    } else {
                        state.fullscreen.push_message(&text);
                    }
                }
            }
        }
        QueryEvent::CheckpointCreated { .. } => {}
        QueryEvent::ToolStarted {
            name,
            summary,
            path,
            ..
        } => {
            finish_fullscreen_stream(state);
            state.fullscreen.set_status(None);
            let summary = single_line(summary, 120);
            let line = if summary.is_empty() {
                format!("● {name}")
            } else {
                format!("● {name} · {summary}")
            };
            if let Some(path) = path
                .as_deref()
                .and_then(|path| trusted_file_path(path, &state.trusted_roots))
            {
                state.fullscreen.push_action_message(
                    &line,
                    TranscriptAction::OpenFile(path.display().to_string()),
                );
            } else {
                state.fullscreen.push_message(&line);
            }
        }
        QueryEvent::ToolFinished {
            id,
            name,
            content,
            preview,
            collapsed,
            is_error,
            elapsed_ms,
            ..
        } => {
            let symbol = if *is_error { "✗" } else { "✓" };
            let preview = single_line(preview, 100);
            let mut suffix = if preview.is_empty() {
                String::new()
            } else {
                format!(" · {preview}")
            };
            if *collapsed {
                suffix.push_str(" (select to expand)");
            }
            let line = format!(
                "  ╰─ {symbol} {name} {}{suffix}",
                format_duration(*elapsed_ms)
            );
            if *collapsed {
                if !state.tool_displays.contains_key(id) {
                    state.tool_display_order.push_back(id.clone());
                }
                state.tool_displays.insert(
                    id.clone(),
                    ToolDisplay {
                        name: name.clone(),
                        content: content.clone(),
                        preview: preview.clone(),
                        is_error: *is_error,
                        elapsed_ms: *elapsed_ms,
                        expanded: false,
                    },
                );
                while state.tool_display_order.len() > 128
                    || state
                        .tool_displays
                        .values()
                        .map(|display| display.content.len())
                        .sum::<usize>()
                        > 8 * 1024 * 1024
                {
                    let Some(expired) = state.tool_display_order.pop_front() else {
                        break;
                    };
                    state.tool_displays.remove(&expired);
                }
                state.fullscreen.push_action_message(
                    &line.replace("(select to expand)", "(click to expand)"),
                    TranscriptAction::ToggleTool(id.clone()),
                );
            } else {
                state.fullscreen.push_message(&line);
            }
        }
        QueryEvent::CompactStarted { .. } => {
            finish_fullscreen_stream(state);
            state.fullscreen.set_status(Some("Compressing context…"));
        }
        QueryEvent::CompactFinished {
            before_tokens,
            after_tokens,
            ..
        } => {
            state.fullscreen.set_status(None);
            state.fullscreen.push_message(&format!(
                "✓ Context {before_tokens} → {after_tokens} estimated tokens"
            ));
        }
        QueryEvent::TurnFinished { .. } => {
            finish_fullscreen_stream(state);
            state.fullscreen.set_status(None);
            if let Some(duration) = state
                .last_turn_duration
                .filter(|duration| *duration > Duration::from_secs(30))
            {
                state.fullscreen.push_message(&format!(
                    "✻ Worked for {}",
                    format_duration(duration.as_millis())
                ));
            }
        }
        QueryEvent::TurnInterrupted => {
            finish_fullscreen_stream(state);
            state.fullscreen.set_status(None);
            state.fullscreen.push_message("■ Interrupted");
        }
        QueryEvent::TurnFailed { message } => {
            finish_fullscreen_stream(state);
            state.fullscreen.set_status(None);
            for (index, line) in bounded_error_lines(message).iter().enumerate() {
                state.fullscreen.push_message(&if index == 0 {
                    format!("Error: {line}")
                } else {
                    format!("       {line}")
                });
            }
        }
    }
}

pub struct InputEditor {
    history: Vec<String>,
    project_history: Vec<String>,
    everywhere_history: Vec<String>,
    history_limit: usize,
    stashed_prompt: Option<EditorSnapshot>,
    next_draft: Option<PromptDraft>,
    keybindings: KeybindingManager,
    vim: Option<VimState>,
    ui: Option<ConversationUi>,
    fullscreen_wheel_epoch: Instant,
    prompt_color: Option<String>,
}

enum BindingDispatch {
    Key(KeyEvent),
    Command(String),
    FullscreenScroll(FullscreenScroll),
    CopySelection,
    Redraw,
    ClearInput,
    ClearScreen,
    PasteImage,
    TerminalPanel,
    WorkspaceSearch(WorkspaceSearchKind),
    Unsupported(String),
}

fn canonical_key(code: KeyCode, modifiers: KeyModifiers) -> KeyEvent {
    KeyEvent::new(code, modifiers)
}

fn dispatch_binding(action: String) -> BindingDispatch {
    if let Some(command) = action.strip_prefix("command:") {
        return BindingDispatch::Command(format!("/{command}"));
    }
    let key = match action.as_str() {
        "app:interrupt" => canonical_key(KeyCode::Char('c'), KeyModifiers::CONTROL),
        "app:exit" => canonical_key(KeyCode::Char('d'), KeyModifiers::CONTROL),
        "app:toggleTodos" => canonical_key(KeyCode::Char('t'), KeyModifiers::CONTROL),
        "app:toggleTranscript" => canonical_key(KeyCode::Char('o'), KeyModifiers::CONTROL),
        "history:search" | "historySearch:next" => {
            canonical_key(KeyCode::Char('r'), KeyModifiers::CONTROL)
        }
        "history:previous" | "autocomplete:previous" => {
            canonical_key(KeyCode::Up, KeyModifiers::NONE)
        }
        "history:next" | "autocomplete:next" => canonical_key(KeyCode::Down, KeyModifiers::NONE),
        "chat:cancel" | "autocomplete:dismiss" | "historySearch:accept" => {
            canonical_key(KeyCode::Esc, KeyModifiers::NONE)
        }
        "chat:cycleMode" => canonical_key(KeyCode::BackTab, KeyModifiers::SHIFT),
        "chat:modelPicker" => canonical_key(KeyCode::Char('p'), KeyModifiers::ALT),
        "chat:submit" | "historySearch:execute" => {
            canonical_key(KeyCode::Enter, KeyModifiers::NONE)
        }
        "chat:newline" => canonical_key(KeyCode::Char('j'), KeyModifiers::CONTROL),
        "chat:undo" => canonical_key(KeyCode::Char('_'), KeyModifiers::CONTROL),
        "chat:externalEditor" => canonical_key(KeyCode::Char('g'), KeyModifiers::CONTROL),
        "chat:stash" => canonical_key(KeyCode::Char('s'), KeyModifiers::CONTROL),
        "autocomplete:accept" => canonical_key(KeyCode::Tab, KeyModifiers::NONE),
        "historySearch:cancel" => canonical_key(KeyCode::Char('c'), KeyModifiers::CONTROL),
        "historySearch:cycleScope" => canonical_key(KeyCode::Char('s'), KeyModifiers::CONTROL),
        "app:redraw" => return BindingDispatch::Redraw,
        "chat:clearInput" => return BindingDispatch::ClearInput,
        "chat:clearScreen" => return BindingDispatch::ClearScreen,
        "chat:imagePaste" => return BindingDispatch::PasteImage,
        "app:toggleTerminal" => return BindingDispatch::TerminalPanel,
        "app:quickOpen" => {
            return BindingDispatch::WorkspaceSearch(WorkspaceSearchKind::QuickOpen);
        }
        "app:globalSearch" => {
            return BindingDispatch::WorkspaceSearch(WorkspaceSearchKind::GlobalSearch);
        }
        "attachments:next" => canonical_key(KeyCode::Right, KeyModifiers::NONE),
        "attachments:previous" => canonical_key(KeyCode::Left, KeyModifiers::NONE),
        "attachments:remove" => canonical_key(KeyCode::Backspace, KeyModifiers::NONE),
        "attachments:exit" => canonical_key(KeyCode::Down, KeyModifiers::NONE),
        "scroll:pageUp" => return BindingDispatch::FullscreenScroll(FullscreenScroll::PageUp),
        "scroll:pageDown" => {
            return BindingDispatch::FullscreenScroll(FullscreenScroll::PageDown);
        }
        "scroll:top" => return BindingDispatch::FullscreenScroll(FullscreenScroll::Top),
        "scroll:bottom" => return BindingDispatch::FullscreenScroll(FullscreenScroll::Bottom),
        "selection:copy" => return BindingDispatch::CopySelection,
        _ => return BindingDispatch::Unsupported(action),
    };
    BindingDispatch::Key(key)
}

fn vim_event(key: KeyEvent) -> Option<VimEvent> {
    if key
        .modifiers
        .intersects(KeyModifiers::SUPER | KeyModifiers::HYPER)
    {
        return None;
    }
    let mut control = key.modifiers.contains(KeyModifiers::CONTROL);
    let mut alt = key.modifiers.contains(KeyModifiers::ALT);
    let mut shift = key.modifiers.contains(KeyModifiers::SHIFT);
    let key = match key.code {
        KeyCode::Char(character) => VimKey::Char(character),
        KeyCode::Esc => VimKey::Escape,
        KeyCode::Enter if shift || alt => {
            control = false;
            alt = false;
            shift = false;
            VimKey::Newline
        }
        KeyCode::Enter => VimKey::Enter,
        KeyCode::Backspace => VimKey::Backspace,
        KeyCode::Delete => VimKey::Delete,
        KeyCode::Left => VimKey::Left,
        KeyCode::Right => VimKey::Right,
        KeyCode::Up => VimKey::Up,
        KeyCode::Down => VimKey::Down,
        KeyCode::Home => VimKey::Home,
        KeyCode::End => VimKey::End,
        _ => return None,
    };
    Some(VimEvent {
        key,
        control,
        alt,
        shift,
    })
}

fn vim_mode_name(mode: VimMode) -> &'static str {
    match mode {
        VimMode::Insert => "INSERT",
        VimMode::Normal => "NORMAL",
        VimMode::Visual => "VISUAL",
        VimMode::VisualLine => "VISUAL LINE",
    }
}

#[derive(Debug, Clone)]
struct EditorSnapshot {
    text: String,
    cursor_byte: usize,
    clipboard_images: Arc<Vec<ClipboardImage>>,
    pasted_texts: Arc<HashMap<u32, String>>,
}

fn take_clipboard_images(images: &mut Arc<Vec<ClipboardImage>>) -> Vec<ClipboardImage> {
    Arc::try_unwrap(std::mem::take(images)).unwrap_or_else(|shared| shared.as_ref().clone())
}

fn pasted_text_placeholder(id: u32, text: &str) -> String {
    let lines = text.matches('\n').count();
    if lines == 0 {
        format!("[Pasted text #{id}]")
    } else {
        format!("[Pasted text #{id} +{lines} lines]")
    }
}

fn expand_pasted_text_refs(buffer: &str, pasted_texts: &HashMap<u32, String>) -> String {
    let mut replacements = Vec::new();
    for (id, text) in pasted_texts {
        let placeholder = pasted_text_placeholder(*id, text);
        for (start, _) in buffer.match_indices(&placeholder) {
            replacements.push((start, placeholder.len(), text.as_str()));
        }
    }
    replacements.sort_unstable_by_key(|(start, _, _)| *start);
    let mut expanded = buffer.to_owned();
    for (start, length, text) in replacements.into_iter().rev() {
        expanded.replace_range(start..start + length, text);
    }
    expanded
}

fn prune_pasted_texts(buffer: &str, pasted_texts: &mut Arc<HashMap<u32, String>>) {
    if pasted_texts
        .iter()
        .all(|(id, text)| buffer.contains(&pasted_text_placeholder(*id, text)))
    {
        return;
    }
    Arc::make_mut(pasted_texts)
        .retain(|id, text| buffer.contains(&pasted_text_placeholder(*id, text)));
}

#[derive(Debug)]
struct HistorySearch {
    original: EditorSnapshot,
    query: String,
    matches: Vec<String>,
    selected: usize,
    scope: HistoryScope,
}

impl HistorySearch {
    fn new(
        history: &[String],
        scope: HistoryScope,
        text: String,
        cursor_byte: usize,
        pasted_texts: Arc<HashMap<u32, String>>,
    ) -> Self {
        let mut search = Self {
            original: EditorSnapshot {
                text,
                cursor_byte,
                clipboard_images: Arc::new(Vec::new()),
                pasted_texts,
            },
            query: String::new(),
            matches: Vec::new(),
            selected: 0,
            scope,
        };
        search.refresh(history);
        search
    }

    fn refresh(&mut self, history: &[String]) {
        let mut seen = std::collections::HashSet::new();
        let query = self.query.to_lowercase();
        self.matches = history
            .iter()
            .rev()
            .filter(|entry| {
                entry.len() <= MAX_HISTORY_SEARCH_ENTRY_BYTES
                    && entry.to_lowercase().contains(&query)
                    && seen.insert((*entry).clone())
            })
            .take(100)
            .cloned()
            .collect();
        self.selected = self.selected.min(self.matches.len().saturating_sub(1));
    }

    fn current(&self) -> &str {
        self.matches
            .get(self.selected)
            .map_or(self.original.text.as_str(), String::as_str)
    }

    fn hint(&self) -> String {
        let scope = match self.scope {
            HistoryScope::Session => "session",
            HistoryScope::Project => "project",
            HistoryScope::Everywhere => "everywhere",
        };
        if self.matches.is_empty() {
            format!(
                "reverse-i-search `{}`: no match · {scope} · Ctrl-S scope",
                self.query
            )
        } else {
            format!(
                "reverse-i-search `{}`: {}/{} · {scope} · Ctrl-R next · Ctrl-S scope · Enter run · Esc accept",
                self.query,
                self.selected + 1,
                self.matches.len()
            )
        }
    }
}

fn push_kill(ring: &mut VecDeque<String>, text: String) {
    if text.is_empty() {
        return;
    }
    if ring.front() != Some(&text) {
        ring.push_front(text);
        ring.truncate(KILL_RING_LIMIT);
    }
}

struct TemporaryPromptFile(std::path::PathBuf);

impl Drop for TemporaryPromptFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

pub fn open_file_in_external_editor(path: &std::path::Path) -> Result<()> {
    open_file_in_external_editor_at(path, None)
}

pub fn open_file_in_external_editor_at(path: &std::path::Path, line: Option<usize>) -> Result<()> {
    if line.is_some_and(|line| line == 0 || line > 10_000_000) {
        anyhow::bail!("external editor line must be between 1 and 10000000")
    }
    let editor = std::env::var("VISUAL")
        .ok()
        .filter(|value| !value.trim().is_empty())
        .or_else(|| {
            std::env::var("EDITOR")
                .ok()
                .filter(|value| !value.trim().is_empty())
        })
        .unwrap_or_else(|| {
            if cfg!(windows) {
                "notepad".to_owned()
            } else {
                "vi".to_owned()
            }
        });
    let mut parts = editor.split_whitespace();
    let executable = parts
        .next()
        .ok_or_else(|| anyhow::anyhow!("external editor command is empty"))?;
    let mut arguments = parts.take(31).map(ToOwned::to_owned).collect::<Vec<_>>();
    let editor_name = std::path::Path::new(executable)
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or(executable)
        .to_ascii_lowercase();
    if (matches!(
        editor_name.as_str(),
        "code" | "code-insiders" | "codium" | "cursor" | "windsurf"
    ) || editor_name == "subl")
        && !arguments
            .iter()
            .any(|argument| argument == "-w" || argument == "--wait")
    {
        arguments.push("--wait".to_owned());
    }
    let mut command = std::process::Command::new(executable);
    command.args(arguments);
    match (editor_name.as_str(), line) {
        ("code" | "code-insiders" | "codium" | "cursor" | "windsurf", Some(line)) => {
            let path = path
                .to_str()
                .context("line-aware editor navigation requires a UTF-8 path")?;
            command.arg("--goto").arg(format!("{path}:{line}:1"));
        }
        ("subl", Some(line)) => {
            let path = path
                .to_str()
                .context("line-aware editor navigation requires a UTF-8 path")?;
            command.arg(format!("{path}:{line}"));
        }
        ("vi" | "vim" | "nvim", Some(line)) => {
            command.arg(format!("+{line}")).arg(path);
        }
        ("emacs" | "emacsclient", Some(line)) => {
            command.arg(format!("+{line}:1")).arg(path);
        }
        (_, _) => {
            command.arg(path);
        }
    }
    let status = command
        .status()
        .map_err(|error| anyhow::anyhow!("cannot launch external editor: {error}"))?;
    if !status.success() {
        anyhow::bail!("external editor exited with {status}")
    }
    Ok(())
}

fn open_external_url(target: &str) -> Result<()> {
    let parsed =
        url::Url::parse(target).map_err(|error| anyhow::anyhow!("invalid URL: {error}"))?;
    if !matches!(parsed.scheme(), "http" | "https")
        || !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.host_str().is_none()
        || target.chars().any(char::is_control)
    {
        anyhow::bail!("only credential-free http/https URLs can be opened")
    }
    let mut command = if cfg!(target_os = "macos") {
        let mut command = std::process::Command::new("open");
        command.arg(target);
        command
    } else if cfg!(windows) {
        let mut command = std::process::Command::new("rundll32");
        command.args(["url.dll,FileProtocolHandler", target]);
        command
    } else {
        let mut command = std::process::Command::new("xdg-open");
        command.arg(target);
        command
    };
    command
        .spawn()
        .map_err(|error| anyhow::anyhow!("cannot open URL: {error}"))?;
    Ok(())
}

fn trusted_file_path(candidate: &str, roots: &[PathBuf]) -> Option<PathBuf> {
    if candidate.is_empty() || candidate.len() > 4_096 || candidate.chars().any(char::is_control) {
        return None;
    }
    let candidate = Path::new(candidate);
    let candidates = if candidate.is_absolute() {
        vec![candidate.to_owned()]
    } else {
        roots.iter().map(|root| root.join(candidate)).collect()
    };
    candidates.into_iter().find_map(|candidate| {
        let canonical = std::fs::canonicalize(candidate).ok()?;
        let metadata = std::fs::metadata(&canonical).ok()?;
        if !metadata.is_file() && !metadata.is_dir() {
            return None;
        }
        roots
            .iter()
            .filter_map(|root| std::fs::canonicalize(root).ok())
            .any(|root| canonical.starts_with(root))
            .then_some(canonical)
    })
}

fn open_external_file(path: &Path) -> Result<()> {
    let mut command = if cfg!(target_os = "macos") {
        std::process::Command::new("open")
    } else if cfg!(windows) {
        std::process::Command::new("explorer")
    } else {
        std::process::Command::new("xdg-open")
    };
    command
        .arg(path)
        .spawn()
        .map_err(|error| anyhow::anyhow!("cannot open file: {error}"))?;
    Ok(())
}

fn edit_prompt_externally(prompt: &str) -> Result<String> {
    let path = std::env::temp_dir().join(format!(
        "open-agent-harness-prompt-{}.md",
        uuid::Uuid::new_v4()
    ));
    let cleanup = TemporaryPromptFile(path.clone());
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options
        .open(&path)
        .map_err(|error| anyhow::anyhow!("cannot create private prompt file: {error}"))?;
    file.write_all(prompt.as_bytes())?;
    file.flush()?;
    drop(file);

    open_file_in_external_editor(&path)?;

    let mut edited = Vec::new();
    std::fs::File::open(&path)?
        .take((MAX_INPUT_BYTES + 1) as u64)
        .read_to_end(&mut edited)?;
    if edited.len() > MAX_INPUT_BYTES {
        anyhow::bail!("external editor result exceeds the input limit")
    }
    let edited = String::from_utf8(edited)
        .map_err(|_| anyhow::anyhow!("external editor result is not valid UTF-8"))?;
    drop(cleanup);
    Ok(sanitize_paste(&edited))
}

pub struct PromptRead {
    pub text: String,
    pub permission_mode: PermissionMode,
    pub clipboard_images: Vec<ClipboardImage>,
}

pub struct PromptDraft {
    text: String,
    images: Vec<ClipboardImage>,
}

impl PromptDraft {
    pub fn new(text: String, images: Vec<ClipboardImage>) -> Result<Self> {
        if text.len() > MAX_INPUT_BYTES
            || images.len() > MAX_CLIPBOARD_ATTACHMENTS
            || images.iter().fold(0usize, |total, image| {
                total.saturating_add(image.bytes.len())
            }) > MAX_CLIPBOARD_ATTACHMENT_BYTES
        {
            anyhow::bail!("restored prompt exceeds editor resource limits")
        }
        Ok(Self { text, images })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ActiveTurnAction {
    Submit(String),
    Interrupt,
    ToggleTerminal,
    ViewTranscript,
}

pub struct ActiveTurnInput {
    ui: ConversationUi,
    raw_guard: Option<RawModeGuard>,
    buffer: String,
    cursor_byte: usize,
    hint: String,
    fullscreen_wheel_epoch: Instant,
    active: bool,
}

impl ActiveTurnInput {
    pub fn begin(ui: ConversationUi, _terminal_panel_enabled: bool) -> Result<Self> {
        let raw_guard = RawModeGuard::enter()?;
        let handle = ActiveTurnInputHandle {
            state: Arc::downgrade(&ui.inner),
        };
        {
            let mut slot = active_turn_input_slot()
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if slot
                .as_ref()
                .and_then(|active| active.state.upgrade())
                .is_some()
            {
                anyhow::bail!("an active-turn terminal input is already registered")
            }
            *slot = Some(handle);
        }
        let mut input = Self {
            ui,
            raw_guard: Some(raw_guard),
            buffer: String::new(),
            cursor_byte: 0,
            hint: "esc to interrupt".to_owned(),
            fullscreen_wheel_epoch: Instant::now(),
            active: true,
        };
        if let Err(error) = input.redraw() {
            let _ = input.finish();
            return Err(error);
        }
        Ok(input)
    }

    pub fn poll(&mut self) -> Result<Option<ActiveTurnAction>> {
        // A modal owns the shared terminal event reader as well as its rows.
        // The active composer must never consume its approval/navigation keys.
        let _reader = match terminal_modal_slot().try_lock() {
            Ok(guard) => guard,
            Err(std::sync::TryLockError::Poisoned(error)) => error.into_inner(),
            Err(std::sync::TryLockError::WouldBlock) => return Ok(None),
        };
        for _ in 0..32 {
            if !event::poll(Duration::ZERO)? {
                return Ok(None);
            }
            let event = event::read()?;
            let mut changed = false;
            match event {
                Event::Key(KeyEvent {
                    code: KeyCode::Char('c'),
                    modifiers,
                    kind: KeyEventKind::Press | KeyEventKind::Repeat,
                    ..
                }) if modifiers.contains(KeyModifiers::CONTROL)
                    && !modifiers.intersects(
                        KeyModifiers::ALT
                            | KeyModifiers::SHIFT
                            | KeyModifiers::SUPER
                            | KeyModifiers::HYPER,
                    ) =>
                {
                    self.buffer.clear();
                    self.cursor_byte = 0;
                    self.hint = "Interrupting the active turn…".to_owned();
                    self.redraw()?;
                    return Ok(Some(ActiveTurnAction::Interrupt));
                }
                Event::Key(KeyEvent {
                    code: KeyCode::Char('o'),
                    modifiers: KeyModifiers::CONTROL,
                    kind: KeyEventKind::Press,
                    ..
                }) => return Ok(Some(ActiveTurnAction::ViewTranscript)),
                Event::Key(KeyEvent {
                    code: KeyCode::Char('u'),
                    modifiers,
                    kind: KeyEventKind::Press | KeyEventKind::Repeat,
                    ..
                }) if modifiers.contains(KeyModifiers::CONTROL) => {
                    self.buffer.clear();
                    self.cursor_byte = 0;
                    self.hint = "Active-turn input cleared".to_owned();
                    changed = true;
                }
                Event::Key(KeyEvent {
                    code: KeyCode::Char('j'),
                    modifiers,
                    kind: KeyEventKind::Press | KeyEventKind::Repeat,
                    ..
                }) if modifiers.intersects(KeyModifiers::ALT | KeyModifiers::SUPER)
                    && !modifiers.intersects(
                        KeyModifiers::CONTROL | KeyModifiers::SHIFT | KeyModifiers::HYPER,
                    ) =>
                {
                    return Ok(Some(ActiveTurnAction::ToggleTerminal));
                }
                Event::Key(KeyEvent {
                    code: KeyCode::Enter,
                    modifiers,
                    kind: KeyEventKind::Press | KeyEventKind::Repeat,
                    ..
                }) if modifiers.intersects(KeyModifiers::SHIFT | KeyModifiers::ALT) => {
                    if self.buffer.len() < MAX_INPUT_BYTES {
                        self.buffer.insert(self.cursor_byte, '\n');
                        self.cursor_byte += 1;
                        changed = true;
                    }
                }
                Event::Key(KeyEvent {
                    code: KeyCode::Char('j'),
                    modifiers,
                    kind: KeyEventKind::Press | KeyEventKind::Repeat,
                    ..
                }) if modifiers.contains(KeyModifiers::CONTROL) => {
                    if self.buffer.len() < MAX_INPUT_BYTES {
                        self.buffer.insert(self.cursor_byte, '\n');
                        self.cursor_byte += 1;
                        changed = true;
                    }
                }
                Event::Key(KeyEvent {
                    code: code @ (KeyCode::Up | KeyCode::Down),
                    kind: KeyEventKind::Press | KeyEventKind::Repeat,
                    ..
                }) => {
                    if let Some(cursor) = move_visual_vertical(
                        &self.buffer,
                        self.cursor_byte,
                        if code == KeyCode::Up { -1 } else { 1 },
                        composer_text_width(),
                    ) {
                        self.cursor_byte = cursor;
                        changed = true;
                    }
                }
                Event::Key(KeyEvent {
                    code: KeyCode::Enter,
                    modifiers: KeyModifiers::NONE,
                    kind: KeyEventKind::Press,
                    ..
                }) => {
                    let submitted = self.buffer.trim().to_owned();
                    if submitted.is_empty() {
                        self.hint = "Type /btw <question>, or a message to queue".to_owned();
                        changed = true;
                    } else {
                        self.buffer.clear();
                        self.cursor_byte = 0;
                        self.hint = "Input accepted".to_owned();
                        self.redraw()?;
                        return Ok(Some(ActiveTurnAction::Submit(submitted)));
                    }
                }
                Event::Key(KeyEvent {
                    code: KeyCode::Backspace,
                    kind: KeyEventKind::Press | KeyEventKind::Repeat,
                    ..
                }) if self.cursor_byte > 0 => {
                    let previous = previous_boundary(&self.buffer, self.cursor_byte);
                    self.buffer.drain(previous..self.cursor_byte);
                    self.cursor_byte = previous;
                    changed = true;
                }
                Event::Key(KeyEvent {
                    code: KeyCode::Delete,
                    kind: KeyEventKind::Press | KeyEventKind::Repeat,
                    ..
                }) if self.cursor_byte < self.buffer.len() => {
                    let next = next_boundary(&self.buffer, self.cursor_byte);
                    self.buffer.drain(self.cursor_byte..next);
                    changed = true;
                }
                Event::Key(KeyEvent {
                    code: KeyCode::Left,
                    kind: KeyEventKind::Press | KeyEventKind::Repeat,
                    ..
                }) => {
                    self.cursor_byte = previous_boundary(&self.buffer, self.cursor_byte);
                    changed = true;
                }
                Event::Key(KeyEvent {
                    code: KeyCode::Right,
                    kind: KeyEventKind::Press | KeyEventKind::Repeat,
                    ..
                }) => {
                    self.cursor_byte = next_boundary(&self.buffer, self.cursor_byte);
                    changed = true;
                }
                Event::Key(KeyEvent {
                    code: KeyCode::Home,
                    kind: KeyEventKind::Press | KeyEventKind::Repeat,
                    ..
                }) => {
                    self.cursor_byte = 0;
                    changed = true;
                }
                Event::Key(KeyEvent {
                    code: KeyCode::End,
                    kind: KeyEventKind::Press | KeyEventKind::Repeat,
                    ..
                }) => {
                    self.cursor_byte = self.buffer.len();
                    changed = true;
                }
                Event::Key(KeyEvent {
                    code: KeyCode::Esc,
                    kind: KeyEventKind::Press | KeyEventKind::Repeat,
                    ..
                }) => {
                    self.buffer.clear();
                    self.cursor_byte = 0;
                    self.hint = "Interrupting the active turn…".to_owned();
                    self.redraw()?;
                    return Ok(Some(ActiveTurnAction::Interrupt));
                }
                Event::Key(KeyEvent {
                    code: KeyCode::Char(character),
                    modifiers,
                    kind: KeyEventKind::Press | KeyEventKind::Repeat,
                    ..
                }) if !character.is_control()
                    && !modifiers.intersects(
                        KeyModifiers::CONTROL
                            | KeyModifiers::ALT
                            | KeyModifiers::SUPER
                            | KeyModifiers::HYPER,
                    ) =>
                {
                    if self.buffer.len().saturating_add(character.len_utf8()) <= MAX_INPUT_BYTES {
                        self.buffer.insert(self.cursor_byte, character);
                        self.cursor_byte = self.cursor_byte.saturating_add(character.len_utf8());
                        changed = true;
                    } else {
                        self.hint = "Active-turn input exceeds the 1 MiB limit".to_owned();
                        changed = true;
                    }
                }
                Event::Paste(pasted) => {
                    let pasted = sanitize_paste(&pasted);
                    if self.buffer.len().saturating_add(pasted.len()) <= MAX_INPUT_BYTES {
                        self.buffer.insert_str(self.cursor_byte, &pasted);
                        self.cursor_byte = self.cursor_byte.saturating_add(pasted.len());
                    } else {
                        self.hint = "Active-turn paste exceeds the 1 MiB limit".to_owned();
                    }
                    changed = true;
                }
                Event::Resize(columns, rows) => {
                    self.ui.resize_fullscreen(columns, rows)?;
                    changed = true;
                }
                Event::Mouse(mouse) if mouse.kind == MouseEventKind::ScrollUp => {
                    self.ui.fullscreen_scroll(FullscreenScroll::WheelUp(
                        self.fullscreen_wheel_epoch.elapsed(),
                    ))?;
                }
                Event::Mouse(mouse) if mouse.kind == MouseEventKind::ScrollDown => {
                    self.ui.fullscreen_scroll(FullscreenScroll::WheelDown(
                        self.fullscreen_wheel_epoch.elapsed(),
                    ))?;
                }
                _ => {}
            }
            if changed {
                self.redraw()?;
            }
        }
        Ok(None)
    }

    pub fn set_hint(&mut self, hint: impl Into<String>) -> Result<()> {
        self.hint = hint.into();
        self.redraw()
    }

    /// Temporarily releases raw/fullscreen ownership for an interactive child
    /// process, then restores the active-turn composer even when the child
    /// action itself fails.
    pub fn run_modal<T>(&mut self, action: impl FnOnce() -> Result<T>) -> Result<T> {
        self.ui.clear_active_turn_input()?;
        drop(self.raw_guard.take());
        let fullscreen = ActiveFullscreenSuspendGuard::acquire()?;
        let result = action();
        drop(fullscreen);
        flush_terminal_input_buffer();
        self.raw_guard = Some(RawModeGuard::enter()?);
        self.redraw()?;
        result
    }

    pub fn finish(&mut self) -> Result<()> {
        if !self.active {
            return Ok(());
        }
        self.active = false;
        let clear = self.ui.clear_active_turn_input();
        let target = Arc::downgrade(&self.ui.inner);
        let mut slot = active_turn_input_slot()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if slot
            .as_ref()
            .is_some_and(|handle| Weak::ptr_eq(&handle.state, &target))
        {
            *slot = None;
        }
        drop(slot);
        self.raw_guard.take();
        clear
    }

    fn redraw(&mut self) -> Result<()> {
        self.ui
            .set_active_turn_input(&self.buffer, self.cursor_byte, &self.hint)
    }
}

impl Drop for ActiveTurnInput {
    fn drop(&mut self) {
        let _ = self.finish();
    }
}

pub struct InputReadContext<'a> {
    pub commands: &'a [SlashCommandSuggestion],
    pub files: &'a [FileSuggestion],
    pub todos: &'a [String],
    pub task_count: usize,
    pub status_line: Option<&'a str>,
    pub theme: ThemePreset,
    pub copy_on_select: bool,
}

pub struct InputReadActions<'a> {
    pub set_permission_mode: &'a mut dyn FnMut(PermissionMode) -> Result<PermissionMode>,
    pub cycle_permission_mode: &'a mut dyn FnMut() -> Result<PermissionMode>,
    pub scheduled_prompt: &'a mut dyn FnMut() -> Result<Option<String>>,
    pub model_picker: &'a mut dyn FnMut() -> Result<ModelPickerOutcome>,
    pub rewind_picker: &'a mut dyn FnMut() -> Result<ModelPickerOutcome>,
    pub workspace_search: &'a mut dyn FnMut(WorkspaceSearchKind) -> Result<WorkspaceSearchOutcome>,
    pub terminal_panel: &'a mut dyn FnMut() -> Result<String>,
    pub transcript_viewer: &'a mut dyn FnMut() -> Result<()>,
    /// Returns `Some(new_value)` only when an asynchronous refresh completed.
    /// The inner `None` clears an existing status line.
    pub status_line_refresh:
        &'a mut dyn FnMut(PermissionMode, Option<VimMode>) -> Option<Option<String>>,
    /// Returns a new bounded task/todo snapshot only when live state changed.
    pub task_refresh: &'a mut dyn FnMut() -> Option<TaskUiUpdate>,
    /// Returns a completed background notice without blocking composer input.
    pub notice_refresh: &'a mut dyn FnMut() -> Option<AsyncInputNotice>,
    /// Returns a raw, already-sanitized terminal notification sequence.
    pub terminal_notification_refresh: &'a mut dyn FnMut() -> Option<Vec<u8>>,
    /// Records any terminal interaction so a pending idle notification can be cancelled.
    pub user_activity: &'a mut dyn FnMut(),
    /// Returns a newly completed tool-free next-prompt suggestion.
    pub prompt_suggestion_refresh: &'a mut dyn FnMut() -> Option<String>,
    /// Cancels or invalidates a pending suggestion after editable input.
    pub prompt_suggestion_activity: &'a mut dyn FnMut(),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AsyncInputNotice {
    pub title: String,
    pub body: String,
    pub is_error: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TaskUiUpdate {
    pub lines: Vec<String>,
    pub active_count: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct TranscriptMatch {
    line: usize,
    start: usize,
    end: usize,
}

fn transcript_matches(lines: &[&String], query: &str) -> Vec<TranscriptMatch> {
    if query.is_empty() {
        return Vec::new();
    }
    let Ok(pattern) = regex::RegexBuilder::new(&regex::escape(query))
        .case_insensitive(true)
        .unicode(true)
        .build()
    else {
        return Vec::new();
    };
    lines
        .iter()
        .enumerate()
        .flat_map(|(line, text)| {
            pattern.find_iter(text).map(move |found| TranscriptMatch {
                line,
                start: found.start(),
                end: found.end(),
            })
        })
        .take(1_000)
        .collect()
}

fn queue_transcript_search_line(
    out: &mut impl Write,
    line: &str,
    width: usize,
    matches: &[TranscriptMatch],
    line_index: usize,
    selected: Option<TranscriptMatch>,
) -> io::Result<()> {
    let visible = visible_line(line, width);
    let mut cursor = 0usize;
    for found in matches.iter().filter(|found| found.line == line_index) {
        let start = found.start.min(visible.len());
        let end = found.end.min(visible.len());
        if start >= end
            || start < cursor
            || !visible.is_char_boundary(start)
            || !visible.is_char_boundary(end)
        {
            continue;
        }
        queue!(out, Print(&visible[cursor..start]))?;
        if selected == Some(*found) {
            queue!(out, SetAttribute(Attribute::Reverse))?;
        } else {
            queue!(out, SetAttribute(Attribute::Underlined))?;
        }
        queue!(
            out,
            Print(&visible[start..end]),
            SetAttribute(Attribute::Reset)
        )?;
        cursor = end;
    }
    queue!(out, Print(&visible[cursor..]))
}

pub fn view_transcript(lines: &[String]) -> Result<()> {
    if !io::stdin().is_terminal() || !io::stdout().is_terminal() {
        for line in lines {
            println!("{line}");
        }
        return Ok(());
    }
    let _modal = TerminalModalGuard::acquire();
    let _raw = RawModeGuard::enter()?;
    let _fullscreen = ActiveFullscreenSuspendGuard::acquire()?;
    let _alternate = AlternateScreenGuard::enter()?;
    let mut out = io::stdout();
    const MAX_TRANSCRIPT_VIEW_BYTES: usize = 8 * 1024 * 1024;
    let mut bounded = VecDeque::new();
    let mut bounded_bytes = 0usize;
    for line in lines.iter().rev().take(10_000) {
        let next = bounded_bytes.saturating_add(line.len());
        if next > MAX_TRANSCRIPT_VIEW_BYTES {
            break;
        }
        bounded.push_front(line);
        bounded_bytes = next;
    }
    let full = bounded.into_iter().collect::<Vec<_>>();
    let compact = compact_transcript(&full);
    let mut show_all = true;
    let mut top = full.len().saturating_sub(1);
    let mut search = None::<String>;
    let mut matches = Vec::<TranscriptMatch>::new();
    let mut selected_match = 0usize;
    let mut search_origin_top = 0usize;
    let mut dump_to_scrollback = false;

    loop {
        let active = if show_all { &full } else { &compact };
        let (width, height) = terminal::size()
            .map(|(width, height)| (usize::from(width).max(4), usize::from(height).max(4)))
            .unwrap_or((80, 24));
        let viewport = height.saturating_sub(2).max(1);
        top = top.min(active.len().saturating_sub(viewport));
        let mut frame = Vec::new();
        if synchronized_output_supported() {
            frame.extend_from_slice(SYNC_OUTPUT_START);
        }
        queue!(frame, cursor::MoveTo(0, 0), Clear(ClearType::All))?;
        let selected = matches.get(selected_match).copied();
        for (line_index, line) in active.iter().enumerate().skip(top).take(viewport) {
            queue_transcript_search_line(
                &mut frame,
                line,
                width.saturating_sub(1),
                &matches,
                line_index,
                selected,
            )?;
            queue!(frame, Print(RAW_LINE_END))?;
        }
        let footer = if let Some(query) = &search {
            format!(
                "/{query} · {}/{} · Enter accept · Esc close search",
                selected_match.saturating_add(usize::from(!matches.is_empty())),
                matches.len()
            )
        } else {
            format!(
                "transcript {} · {}/{} · Ctrl-E toggle detail · ↑↓/PgUp/PgDn · / search · [ dump · Ctrl-O/q exit",
                if show_all { "all" } else { "compact" },
                top.saturating_add(1),
                active.len().max(1)
            )
        };
        queue!(
            frame,
            SetForegroundColor(Color::DarkGrey),
            Print(visible_line(&footer, width.saturating_sub(1))),
            ResetColor
        )?;
        if synchronized_output_supported() {
            frame.extend_from_slice(SYNC_OUTPUT_END);
        }
        out.write_all(&frame)?;
        out.flush()?;

        let event = event::read()?;
        if let Event::Mouse(mouse) = event {
            match mouse.kind {
                MouseEventKind::ScrollUp => top = top.saturating_sub(3),
                MouseEventKind::ScrollDown => {
                    top = (top + 3).min(active.len().saturating_sub(viewport));
                }
                _ => {}
            }
            continue;
        }
        let Event::Key(key) = event else { continue };
        if !matches!(key.kind, KeyEventKind::Press | KeyEventKind::Repeat) {
            continue;
        }
        if let Some(query) = search.as_mut() {
            match key {
                KeyEvent {
                    code: KeyCode::Enter,
                    ..
                } => search = None,
                KeyEvent {
                    code: KeyCode::Esc, ..
                } => {
                    search = None;
                    top = search_origin_top;
                    matches.clear();
                    selected_match = 0;
                }
                KeyEvent {
                    code: KeyCode::Backspace,
                    ..
                } => {
                    query.pop();
                }
                KeyEvent {
                    code: KeyCode::Char('c'),
                    modifiers: KeyModifiers::CONTROL,
                    ..
                } => {
                    search = None;
                    top = search_origin_top;
                    matches.clear();
                    selected_match = 0;
                }
                KeyEvent {
                    code: KeyCode::Char(character),
                    modifiers: KeyModifiers::NONE | KeyModifiers::SHIFT,
                    ..
                } if query.len().saturating_add(character.len_utf8()) <= 4 * 1024 => {
                    query.push(character);
                }
                _ => {}
            }
            if let Some(query) = &search {
                matches = transcript_matches(active, query);
                selected_match = 0;
                if let Some(found) = matches.first() {
                    top = found.line.min(active.len().saturating_sub(viewport));
                }
            }
            continue;
        }
        match key {
            KeyEvent {
                code: KeyCode::Char('q') | KeyCode::Esc,
                ..
            }
            | KeyEvent {
                code: KeyCode::Char('c' | 'o'),
                modifiers: KeyModifiers::CONTROL,
                ..
            } => break,
            KeyEvent {
                code: KeyCode::Up | KeyCode::Char('k'),
                modifiers: KeyModifiers::NONE,
                ..
            } => top = top.saturating_sub(1),
            KeyEvent {
                code: KeyCode::Down | KeyCode::Char('j'),
                modifiers: KeyModifiers::NONE,
                ..
            } => top = (top + 1).min(active.len().saturating_sub(viewport)),
            KeyEvent {
                code: KeyCode::Char('p'),
                modifiers: KeyModifiers::CONTROL,
                ..
            } => top = top.saturating_sub(1),
            KeyEvent {
                code: KeyCode::Char('n'),
                modifiers: KeyModifiers::CONTROL,
                ..
            } => top = (top + 1).min(active.len().saturating_sub(viewport)),
            KeyEvent {
                code: KeyCode::PageUp,
                ..
            } => top = top.saturating_sub(viewport),
            KeyEvent {
                code: KeyCode::PageDown | KeyCode::Char(' '),
                ..
            } => top = (top + viewport).min(active.len().saturating_sub(viewport)),
            KeyEvent {
                code: KeyCode::Char('u'),
                modifiers: KeyModifiers::CONTROL,
                ..
            } => top = top.saturating_sub(viewport.div_ceil(2)),
            KeyEvent {
                code: KeyCode::Char('d'),
                modifiers: KeyModifiers::CONTROL,
                ..
            } => {
                top = (top + viewport.div_ceil(2)).min(active.len().saturating_sub(viewport));
            }
            KeyEvent {
                code: KeyCode::Char('b'),
                modifiers: KeyModifiers::CONTROL,
                ..
            } => top = top.saturating_sub(viewport),
            KeyEvent {
                code: KeyCode::Char('f'),
                modifiers: KeyModifiers::CONTROL,
                ..
            } => top = (top + viewport).min(active.len().saturating_sub(viewport)),
            KeyEvent {
                code: KeyCode::Home,
                ..
            } => top = 0,
            KeyEvent {
                code: KeyCode::Char('g'),
                modifiers: KeyModifiers::NONE,
                ..
            } => top = 0,
            KeyEvent {
                code: KeyCode::End, ..
            } => top = active.len().saturating_sub(viewport),
            KeyEvent {
                code: KeyCode::Char('G'),
                modifiers: KeyModifiers::NONE | KeyModifiers::SHIFT,
                ..
            } => top = active.len().saturating_sub(viewport),
            KeyEvent {
                code: KeyCode::Char('e'),
                modifiers: KeyModifiers::CONTROL,
                ..
            } => {
                show_all = !show_all;
                let next = if show_all { &full } else { &compact };
                top = next.len().saturating_sub(viewport);
                matches.clear();
                selected_match = 0;
            }
            KeyEvent {
                code: KeyCode::Char('/'),
                modifiers: KeyModifiers::NONE,
                ..
            } => {
                search_origin_top = top;
                search = Some(String::new());
            }
            KeyEvent {
                code: KeyCode::Char('n' | 'N'),
                modifiers,
                ..
            } if !matches.is_empty() => {
                selected_match = if modifiers.contains(KeyModifiers::SHIFT) {
                    selected_match.checked_sub(1).unwrap_or(matches.len() - 1)
                } else {
                    (selected_match + 1) % matches.len()
                };
                top = matches[selected_match]
                    .line
                    .min(active.len().saturating_sub(viewport));
            }
            KeyEvent {
                code: KeyCode::Char('['),
                ..
            } => {
                dump_to_scrollback = true;
                break;
            }
            _ => {}
        }
    }
    drop(_alternate);
    drop(_raw);
    if dump_to_scrollback {
        for line in full {
            println!("{line}");
        }
    }
    Ok(())
}

fn compact_transcript<'a>(lines: &[&'a String]) -> Vec<&'a String> {
    let mut compact = Vec::with_capacity(lines.len());
    let mut hide_tool_result = false;
    for line in lines {
        if matches!(line.as_str(), "You" | "Assistant") {
            hide_tool_result = false;
            compact.push(*line);
        } else if line.starts_with("  [tool call:") {
            continue;
        } else if line.starts_with("  [tool result]") || line.starts_with("  [tool error]") {
            hide_tool_result = true;
        } else if !hide_tool_result {
            compact.push(*line);
        }
    }
    compact
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlashCommandSuggestion {
    pub name: String,
    pub aliases: Vec<String>,
    pub description: String,
    pub argument_hint: Option<String>,
    pub execute_on_enter: bool,
    pub argument_candidates: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ArgumentToken {
    start: usize,
    end: usize,
    query: String,
}

fn argument_matches<'a>(
    buffer: &str,
    cursor_byte: usize,
    commands: &'a [SlashCommandSuggestion],
) -> Option<(ArgumentToken, Vec<&'a String>)> {
    let before = buffer.get(..cursor_byte)?;
    let rest = before.strip_prefix('/')?;
    if rest.contains('\n') {
        return None;
    }
    let split = rest.find(char::is_whitespace)?;
    let command_name = &rest[..split];
    let command = commands.iter().find(|command| {
        command.name == command_name || command.aliases.iter().any(|alias| alias == command_name)
    })?;
    if command.argument_candidates.is_empty() {
        return None;
    }
    let argument_start = 1
        + split
        + rest[split..]
            .len()
            .saturating_sub(rest[split..].trim_start().len());
    let current_start = before[argument_start..]
        .rfind(char::is_whitespace)
        .map_or(argument_start, |offset| argument_start + offset + 1);
    let query = &before[current_start..];
    if before[argument_start..current_start]
        .split_whitespace()
        .count()
        > 0
    {
        return None;
    }
    let query_lower = query.to_ascii_lowercase();
    let mut matches = command
        .argument_candidates
        .iter()
        .filter(|candidate| candidate.to_ascii_lowercase().contains(&query_lower))
        .collect::<Vec<_>>();
    matches.sort_by_key(|candidate| {
        let normalized = candidate.to_ascii_lowercase();
        (
            usize::from(normalized != query_lower),
            usize::from(!normalized.starts_with(&query_lower)),
            normalized,
        )
    });
    (!matches.is_empty()).then_some((
        ArgumentToken {
            start: current_start,
            end: cursor_byte,
            query: query.to_owned(),
        },
        matches,
    ))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileSuggestion {
    pub display_path: String,
    pub is_dir: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct FileToken {
    start: usize,
    end: usize,
    query: String,
    quoted: bool,
}

fn file_token_at_cursor(buffer: &str, cursor_byte: usize) -> Option<FileToken> {
    let before_cursor = buffer.get(..cursor_byte)?;
    for (start, _) in before_cursor.rmatch_indices("@\"") {
        if !file_reference_boundary(before_cursor[..start].chars().next_back()) {
            continue;
        }
        let raw_query = &before_cursor[start + 2..];
        if let Some(query) = unescape_open_quoted_path(raw_query) {
            return Some(FileToken {
                start,
                end: quoted_file_token_end(buffer, cursor_byte),
                query,
                quoted: true,
            });
        }
    }

    let start = before_cursor
        .char_indices()
        .rev()
        .find(|(_, character)| character.is_whitespace() || is_open_bracket(*character))
        .map_or(0, |(index, character)| index + character.len_utf8());
    let query = before_cursor[start..].strip_prefix('@')?;
    if query.contains('"') {
        return None;
    }
    Some(FileToken {
        start,
        end: plain_file_token_end(buffer, cursor_byte),
        query: query.to_owned(),
        quoted: false,
    })
}

fn quoted_file_token_end(buffer: &str, cursor_byte: usize) -> usize {
    let mut escaped = false;
    for (offset, character) in buffer[cursor_byte..].char_indices() {
        if escaped {
            escaped = false;
            continue;
        }
        match character {
            '\\' => escaped = true,
            '"' => return cursor_byte + offset + character.len_utf8(),
            _ => {}
        }
    }
    cursor_byte
}

fn plain_file_token_end(buffer: &str, cursor_byte: usize) -> usize {
    buffer[cursor_byte..]
        .char_indices()
        .find(|(_, character)| character.is_whitespace() || matches!(character, ')' | ']' | '}'))
        .map_or(buffer.len(), |(offset, _)| cursor_byte + offset)
}

fn file_reference_boundary(previous: Option<char>) -> bool {
    previous.is_none_or(|character| character.is_whitespace() || is_open_bracket(character))
}

fn is_open_bracket(character: char) -> bool {
    matches!(character, '(' | '[' | '{')
}

fn unescape_open_quoted_path(value: &str) -> Option<String> {
    let mut output = String::with_capacity(value.len());
    let mut characters = value.chars();
    while let Some(character) = characters.next() {
        match character {
            '"' => return None,
            '\\' => match characters.next() {
                Some('"') => output.push('"'),
                Some('\\') => output.push('\\'),
                Some(next) => {
                    output.push('\\');
                    output.push(next);
                }
                None => output.push('\\'),
            },
            _ => output.push(character),
        }
    }
    Some(output)
}

fn file_matches<'a>(token: &FileToken, files: &'a [FileSuggestion]) -> Vec<&'a FileSuggestion> {
    let query = token.query.to_ascii_lowercase();
    let mut matches = files
        .iter()
        .take(MAX_FILE_CANDIDATES_SCANNED)
        .filter_map(|file| {
            if if file.is_dir {
                format!("{}/", file.display_path.trim_end_matches('/')) == token.query
            } else {
                file.display_path == token.query
            } {
                return None;
            }
            let path = file.display_path.to_ascii_lowercase();
            let basename = path.rsplit('/').next().unwrap_or(&path);
            let score = if query.is_empty() || path.starts_with(&query) {
                (0, path.len())
            } else if basename.starts_with(&query) {
                (1, path.len())
            } else if path.contains(&query) {
                (2, path.len())
            } else if fuzzy_subsequence(&path, &query) {
                (3, path.len())
            } else if edit_distance(basename, &query)
                <= usize::max(1, query.chars().count().saturating_mul(3).div_ceil(10))
            {
                (4, path.len())
            } else {
                return None;
            };
            Some((score, file))
        })
        .collect::<Vec<_>>();
    matches.sort_by(|(left_score, left), (right_score, right)| {
        left_score
            .cmp(right_score)
            .then_with(|| left.display_path.cmp(&right.display_path))
    });
    matches
        .into_iter()
        .map(|(_, file)| file)
        .take(MAX_FILE_SUGGESTIONS)
        .collect()
}

fn fuzzy_subsequence(value: &str, query: &str) -> bool {
    let mut query = query.chars();
    let mut expected = query.next();
    for character in value.chars() {
        if Some(character) == expected {
            expected = query.next();
            if expected.is_none() {
                return true;
            }
        }
    }
    expected.is_none()
}

fn common_file_prefix(files: &[&FileSuggestion]) -> String {
    let Some(first) = files.first() else {
        return String::new();
    };
    let mut common = first.display_path.clone();
    for file in &files[1..] {
        let mut bytes = 0usize;
        for (left, right) in common
            .graphemes(true)
            .zip(file.display_path.graphemes(true))
        {
            if left != right {
                break;
            }
            bytes += left.len();
        }
        common.truncate(bytes);
        if common.is_empty() {
            break;
        }
    }
    common
}

fn replace_file_token(
    buffer: &mut String,
    _cursor_byte: usize,
    token: &FileToken,
    path: &str,
    is_dir: bool,
    partial: bool,
) -> usize {
    let mut path = path.to_owned();
    if is_dir && !path.ends_with('/') {
        path.push('/');
    }
    let quote = token.quoted || path.chars().any(char::is_whitespace);
    let replacement = if quote {
        format!("@\"{}\"", escape_file_reference(&path))
    } else {
        format!("@{path}")
    };
    buffer.replace_range(token.start..token.end, &replacement);
    let end = token.start + replacement.len();
    if quote && (partial || is_dir) {
        end - 1
    } else {
        end
    }
}

fn escape_file_reference(path: &str) -> String {
    path.replace('\\', "\\\\").replace('"', "\\\"")
}

fn command_matches<'a>(
    buffer: &str,
    commands: &'a [SlashCommandSuggestion],
) -> Vec<&'a SlashCommandSuggestion> {
    let Some(rest) = buffer.strip_prefix('/') else {
        return Vec::new();
    };
    if buffer.contains('\n') {
        return Vec::new();
    }
    let Some((command_part, arguments)) = rest.split_once(char::is_whitespace) else {
        return ranked_command_matches(rest, commands);
    };
    if !arguments.trim().is_empty()
        || commands.iter().any(|command| {
            command.name == command_part
                || command.aliases.iter().any(|alias| alias == command_part)
        })
    {
        return Vec::new();
    }
    ranked_command_matches(command_part, commands)
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct MidInputCommandCompletion {
    command_start: usize,
    command_end: usize,
    name: String,
}

fn mid_input_command_completion(
    buffer: &str,
    cursor_byte: usize,
    commands: &[SlashCommandSuggestion],
) -> Option<MidInputCommandCompletion> {
    if buffer.starts_with('/') {
        return None;
    }
    let before = buffer.get(..cursor_byte)?;
    let slash = before.rfind('/')?;
    if slash == 0 || !before[..slash].chars().next_back()?.is_whitespace() {
        return None;
    }
    let partial = &before[slash + 1..];
    if partial.is_empty()
        || !partial
            .chars()
            .all(|character| character.is_ascii_alphanumeric() || "_:-".contains(character))
    {
        return None;
    }
    let partial_lower = partial.to_ascii_lowercase();
    let command = commands
        .iter()
        .filter(|command| {
            command
                .name
                .to_ascii_lowercase()
                .starts_with(&partial_lower)
        })
        .min_by_key(|command| (command.name.len(), command.name.as_str()))?;
    (command.name.len() > partial.len()).then(|| MidInputCommandCompletion {
        command_start: slash + 1,
        command_end: cursor_byte,
        name: command.name.clone(),
    })
}

fn ranked_command_matches<'a>(
    query: &str,
    commands: &'a [SlashCommandSuggestion],
) -> Vec<&'a SlashCommandSuggestion> {
    let query = query.to_ascii_lowercase();
    if query.is_empty() {
        return commands.iter().collect();
    }
    let mut matches = commands
        .iter()
        .filter_map(|command| {
            let name = command.name.to_ascii_lowercase();
            let aliases = command
                .aliases
                .iter()
                .map(|alias| alias.to_ascii_lowercase())
                .collect::<Vec<_>>();
            let score = if name == query {
                Some((0, name.len()))
            } else if aliases.iter().any(|alias| alias == &query) {
                Some((1, name.len()))
            } else if name.starts_with(&query) {
                Some((2, name.len()))
            } else if aliases.iter().any(|alias| alias.starts_with(&query)) {
                Some((3, name.len()))
            } else if name == "exit" {
                None
            } else if name
                .split([':', '_', '-'])
                .any(|part| part.starts_with(&query))
                || name.contains(&query)
            {
                Some((4, name.len()))
            } else if command
                .description
                .split_whitespace()
                .any(|word| word.to_ascii_lowercase().starts_with(&query))
            {
                Some((5, name.len()))
            } else if edit_distance(&name, &query)
                <= usize::max(1, query.chars().count().saturating_mul(3).div_ceil(10))
            {
                Some((6, name.len()))
            } else {
                None
            }?;
            Some((score, command))
        })
        .collect::<Vec<_>>();
    matches.sort_by(|(left_score, left), (right_score, right)| {
        left_score
            .cmp(right_score)
            .then_with(|| left.name.cmp(&right.name))
    });
    matches.into_iter().map(|(_, command)| command).collect()
}

fn command_argument_hint<'a>(
    buffer: &str,
    commands: &'a [SlashCommandSuggestion],
) -> Option<&'a str> {
    let command = buffer.strip_prefix('/')?.strip_suffix(' ')?;
    if command.contains(char::is_whitespace) {
        return None;
    }
    commands
        .iter()
        .find(|candidate| {
            candidate.name == command || candidate.aliases.iter().any(|alias| alias == command)
        })
        .and_then(|candidate| candidate.argument_hint.as_deref())
}

fn edit_distance(left: &str, right: &str) -> usize {
    let right = right.chars().collect::<Vec<_>>();
    let mut previous = (0..=right.len()).collect::<Vec<_>>();
    for (left_index, left_character) in left.chars().enumerate() {
        let mut current = vec![left_index + 1; right.len() + 1];
        for (right_index, right_character) in right.iter().enumerate() {
            current[right_index + 1] = usize::min(
                usize::min(current[right_index] + 1, previous[right_index + 1] + 1),
                previous[right_index] + usize::from(left_character != *right_character),
            );
        }
        previous = current;
    }
    previous[right.len()]
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PermissionChoice {
    Allow,
    AllowForSession,
    Deny,
    Interrupt,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ModelPickerOutcome {
    Selected(String),
    Cancelled,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkspaceSearchSelection {
    Open(WorkspaceSearchItem),
    Mention(WorkspaceSearchItem),
    InsertPath(WorkspaceSearchItem),
    Cancelled,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkspaceSearchOutcome {
    Inserted(String),
    Opened(String),
    Cancelled,
}

struct WorkspaceSearchDialogState {
    kind: WorkspaceSearchKind,
    query: String,
    items: Vec<WorkspaceSearchItem>,
    focused: usize,
    visible_from: usize,
    visible_count: usize,
    searching: bool,
    truncated: bool,
    error: Option<String>,
    preview: Option<WorkspacePreview>,
    hint: String,
}

impl WorkspaceSearchDialogState {
    fn new(kind: WorkspaceSearchKind, items: Vec<WorkspaceSearchItem>) -> Self {
        Self {
            kind,
            query: String::new(),
            items,
            focused: 0,
            visible_from: 0,
            visible_count: 1,
            searching: false,
            truncated: false,
            error: None,
            preview: None,
            hint: String::new(),
        }
    }

    fn focused_item(&self) -> Option<&WorkspaceSearchItem> {
        self.items.get(self.focused)
    }

    fn replace_items(&mut self, items: Vec<WorkspaceSearchItem>, truncated: bool) {
        self.items = items;
        self.focused = self.focused.min(self.items.len().saturating_sub(1));
        self.truncated = truncated;
        self.error = None;
        self.keep_visible();
    }

    fn fit_terminal(&mut self, width: u16, height: u16) {
        let cap = match self.kind {
            WorkspaceSearchKind::QuickOpen => 8,
            WorkspaceSearchKind::GlobalSearch => 12,
        };
        let reserve = if width >= 120 { 7 } else { 13 };
        self.visible_count = usize::from(height)
            .saturating_sub(reserve)
            .clamp(1, cap)
            .min(self.items.len().max(1));
        self.keep_visible();
    }

    fn keep_visible(&mut self) {
        if self.items.is_empty() {
            self.focused = 0;
            self.visible_from = 0;
            return;
        }
        self.focused = self.focused.min(self.items.len() - 1);
        if self.focused < self.visible_from {
            self.visible_from = self.focused;
        } else if self.focused >= self.visible_from + self.visible_count {
            self.visible_from = self.focused + 1 - self.visible_count;
        }
        self.visible_from = self
            .visible_from
            .min(self.items.len().saturating_sub(self.visible_count));
    }

    fn next(&mut self) {
        if !self.items.is_empty() {
            self.focused = (self.focused + 1) % self.items.len();
            self.keep_visible();
        }
    }

    fn previous(&mut self) {
        if self.items.is_empty() {
            return;
        }
        self.focused = if self.focused == 0 {
            self.items.len() - 1
        } else {
            self.focused - 1
        };
        self.keep_visible();
    }

    fn page_down(&mut self) {
        if !self.items.is_empty() {
            self.focused = (self.focused + self.visible_count).min(self.items.len() - 1);
            self.keep_visible();
        }
    }

    fn page_up(&mut self) {
        self.focused = self.focused.saturating_sub(self.visible_count);
        self.keep_visible();
    }

    fn refresh_preview(&mut self, provider: &WorkspaceSearchProvider) {
        self.preview = self.focused_item().map(|item| {
            provider.preview(item).unwrap_or_else(|_| WorkspacePreview {
                title: workspace_item_label(item),
                lines: vec!["Preview unavailable".to_owned()],
                truncated: false,
            })
        });
    }
}

pub fn select_workspace_search(
    kind: WorkspaceSearchKind,
    provider: &mut WorkspaceSearchProvider,
) -> Result<WorkspaceSearchSelection> {
    let _modal = TerminalModalGuard::acquire();
    let _raw = RawModeGuard::enter()?;
    let _fullscreen = ActiveFullscreenSuspendGuard::acquire()?;
    let mut screen = DialogScreenGuard::enter()?;
    let initial = match kind {
        WorkspaceSearchKind::QuickOpen => provider.quick_open(""),
        WorkspaceSearchKind::GlobalSearch => Vec::new(),
    };
    let mut state = WorkspaceSearchDialogState::new(kind, initial);
    if kind == WorkspaceSearchKind::GlobalSearch {
        provider.request_global("")?;
        let _ = provider.poll_global();
    }
    state.refresh_preview(provider);
    loop {
        if kind == WorkspaceSearchKind::GlobalSearch {
            if let Some(update) = provider.poll_global() {
                state.searching = false;
                match update {
                    WorkspaceSearchUpdate::Ready {
                        items, truncated, ..
                    } => state.replace_items(items, truncated),
                    WorkspaceSearchUpdate::Failed { message, .. } => {
                        state.items.clear();
                        state.focused = 0;
                        state.visible_from = 0;
                        state.error = Some(single_line(&message, 160));
                    }
                }
                state.refresh_preview(provider);
            }
        }
        let (width, height) = screen.renderer.size();
        state.fit_terminal(width, height);
        let frame = render_workspace_search_frame(&state, width, height);
        screen.renderer.draw(&mut io::stdout(), &frame)?;
        if !event::poll(Duration::from_millis(50))? {
            continue;
        }
        let event = event::read()?;
        match event {
            Event::Resize(width, height) => screen.renderer.resize(width, height),
            Event::Paste(value) => {
                let changed = append_workspace_query(&mut state.query, &value);
                if changed {
                    refresh_workspace_search(&mut state, provider)?;
                }
            }
            Event::Key(key) if matches!(key.kind, KeyEventKind::Press | KeyEventKind::Repeat) => {
                let plain_modifiers = !key.modifiers.intersects(
                    KeyModifiers::CONTROL
                        | KeyModifiers::ALT
                        | KeyModifiers::SUPER
                        | KeyModifiers::HYPER,
                );
                match key {
                    KeyEvent {
                        code: KeyCode::Esc, ..
                    } => return Ok(WorkspaceSearchSelection::Cancelled),
                    KeyEvent {
                        code: KeyCode::Char('c'),
                        modifiers,
                        ..
                    } if modifiers.contains(KeyModifiers::CONTROL) => {
                        return Ok(WorkspaceSearchSelection::Cancelled);
                    }
                    KeyEvent {
                        code: KeyCode::Char('d'),
                        modifiers,
                        ..
                    } if modifiers.contains(KeyModifiers::CONTROL) => {
                        return Ok(WorkspaceSearchSelection::Cancelled);
                    }
                    KeyEvent {
                        code: KeyCode::Up, ..
                    } => {
                        state.hint.clear();
                        state.previous();
                        state.refresh_preview(provider);
                    }
                    KeyEvent {
                        code: KeyCode::Down,
                        ..
                    } => {
                        state.hint.clear();
                        state.next();
                        state.refresh_preview(provider);
                    }
                    KeyEvent {
                        code: KeyCode::PageUp,
                        ..
                    } => {
                        state.hint.clear();
                        state.page_up();
                        state.refresh_preview(provider);
                    }
                    KeyEvent {
                        code: KeyCode::PageDown,
                        ..
                    } => {
                        state.hint.clear();
                        state.page_down();
                        state.refresh_preview(provider);
                    }
                    KeyEvent {
                        code: KeyCode::Enter,
                        ..
                    } => {
                        if let Some(item) = state.focused_item().cloned() {
                            return Ok(WorkspaceSearchSelection::Open(item));
                        }
                    }
                    KeyEvent {
                        code: KeyCode::BackTab,
                        ..
                    }
                    | KeyEvent {
                        code: KeyCode::Tab,
                        modifiers: KeyModifiers::SHIFT,
                        ..
                    } => {
                        if let Some(item) = state.focused_item().cloned() {
                            return Ok(WorkspaceSearchSelection::InsertPath(item));
                        }
                    }
                    KeyEvent {
                        code: KeyCode::Tab, ..
                    } => {
                        if let Some(item) = state.focused_item().cloned() {
                            return Ok(WorkspaceSearchSelection::Mention(item));
                        }
                    }
                    KeyEvent {
                        code: KeyCode::Backspace,
                        ..
                    } => {
                        if state.query.pop().is_some() {
                            refresh_workspace_search(&mut state, provider)?;
                        }
                    }
                    KeyEvent {
                        code: KeyCode::Char(character),
                        ..
                    } if plain_modifiers => {
                        if append_workspace_query(&mut state.query, &character.to_string()) {
                            refresh_workspace_search(&mut state, provider)?;
                        } else {
                            state.hint = format!(
                                "Search query is limited to {MAX_WORKSPACE_SEARCH_QUERY_BYTES} bytes"
                            );
                        }
                    }
                    _ => {}
                }
            }
            _ => {}
        }
    }
}

fn refresh_workspace_search(
    state: &mut WorkspaceSearchDialogState,
    provider: &mut WorkspaceSearchProvider,
) -> Result<()> {
    state.focused = 0;
    state.visible_from = 0;
    state.error = None;
    state.hint.clear();
    match state.kind {
        WorkspaceSearchKind::QuickOpen => {
            state.searching = false;
            state.replace_items(provider.quick_open(&state.query), false);
            state.refresh_preview(provider);
        }
        WorkspaceSearchKind::GlobalSearch => {
            provider.request_global(&state.query)?;
            state.items.clear();
            state.preview = None;
            state.searching = !state.query.is_empty();
            state.truncated = false;
        }
    }
    Ok(())
}

fn append_workspace_query(query: &mut String, value: &str) -> bool {
    let before = query.len();
    for character in value.chars() {
        let character = if character == '\t' { ' ' } else { character };
        if character.is_control() {
            continue;
        }
        if query.len().saturating_add(character.len_utf8()) > MAX_WORKSPACE_SEARCH_QUERY_BYTES {
            break;
        }
        query.push(character);
    }
    query.len() != before
}

fn render_workspace_search_frame(
    state: &WorkspaceSearchDialogState,
    width: u16,
    height: u16,
) -> crate::terminal_dialogs::DialogFrame {
    let wide = width >= 120;
    let total_width = usize::from(width.max(1));
    let left_width = if wide {
        (total_width.saturating_mul(11) / 20).clamp(52, total_width.saturating_sub(34))
    } else {
        total_width
    };
    let placeholder = match state.kind {
        WorkspaceSearchKind::QuickOpen => "Type to search files…",
        WorkspaceSearchKind::GlobalSearch => "Type to search…",
    };
    let query_line = if state.query.is_empty() {
        format!("Search › {placeholder}")
    } else {
        format!("Search › {}", state.query)
    };
    let status = if let Some(error) = &state.error {
        error.clone()
    } else if state.searching {
        "Searching…".to_owned()
    } else if state.items.is_empty() {
        if state.query.is_empty() {
            match state.kind {
                WorkspaceSearchKind::QuickOpen => "No workspace files".to_owned(),
                WorkspaceSearchKind::GlobalSearch => "Type to search workspace text".to_owned(),
            }
        } else {
            "No matches".to_owned()
        }
    } else {
        format!(
            "{}{} match{}",
            state.items.len(),
            if state.truncated { "+" } else { "" },
            if state.items.len() == 1 { "" } else { "es" }
        )
    };
    let mut left = vec![
        state.kind.title().to_owned(),
        query_line,
        status,
        String::new(),
    ];
    if state.items.is_empty() {
        left.push("  —".to_owned());
    } else {
        for (index, item) in state
            .items
            .iter()
            .enumerate()
            .skip(state.visible_from)
            .take(state.visible_count)
        {
            let marker = if index == state.focused { '›' } else { ' ' };
            let row = match state.kind {
                WorkspaceSearchKind::QuickOpen => format!("{marker} {}", item.path),
                WorkspaceSearchKind::GlobalSearch => {
                    format!("{marker} {}  {}", workspace_item_label(item), item.text)
                }
            };
            left.push(row);
        }
    }
    left.push(String::new());
    left.push(if state.hint.is_empty() {
        "↑↓ navigate · Enter open · Tab mention · Shift-Tab insert path · Esc close".to_owned()
    } else {
        state.hint.clone()
    });

    let mut preview = vec!["Preview".to_owned()];
    if let Some(file) = &state.preview {
        preview[0] = format!("Preview · {}", file.title);
        preview.extend(file.lines.iter().cloned());
        if file.truncated {
            preview.push("… preview limited to 256 KiB".to_owned());
        }
    } else {
        preview.push("No file selected".to_owned());
    }

    let lines = if wide {
        let right_width = total_width.saturating_sub(left_width + 3);
        let rows = left.len().max(preview.len());
        (0..rows)
            .map(|row| {
                let left_line = left.get(row).map_or("", String::as_str);
                let right_line = preview.get(row).map_or("", String::as_str);
                format!(
                    "{} │ {}",
                    pad_visible(left_line, left_width),
                    visible_line(right_line, right_width)
                )
            })
            .collect()
    } else {
        left.push("─".repeat(total_width.min(160)));
        left.extend(preview);
        left
    };
    let query_column = UnicodeWidthStr::width("Search › ")
        + if state.query.is_empty() {
            0
        } else {
            UnicodeWidthStr::width(state.query.as_str())
        };
    crate::terminal_dialogs::DialogFrame::new(
        lines,
        Some((u16::try_from(query_column).unwrap_or(u16::MAX), 1)),
        width,
        height,
    )
}

fn workspace_item_label(item: &WorkspaceSearchItem) -> String {
    item.line
        .map(|line| format!("{}:{line}", item.path))
        .unwrap_or_else(|| item.path.clone())
}

fn pad_visible(value: &str, width: usize) -> String {
    let value = visible_line(value, width);
    let padding = width.saturating_sub(UnicodeWidthStr::width(value.as_str()));
    format!("{value}{}", " ".repeat(padding))
}

#[derive(Debug, Clone, Copy)]
struct PickerText<'a> {
    title: &'a str,
    help: &'a str,
    preview_theme: bool,
    syntax_highlighting: bool,
    query: Option<&'a str>,
}

#[derive(Debug, Clone)]
struct ModelPickerState {
    focused: usize,
    visible_from: usize,
    visible_count: usize,
    option_count: usize,
}

impl ModelPickerState {
    fn new(options: &[ModelOption], current: &str) -> Self {
        let option_count = options.len();
        let visible_count = option_count.min(10);
        let focused = options
            .iter()
            .position(|option| option.value == current)
            .unwrap_or(0);
        let visible_from = if focused < visible_count {
            0
        } else {
            focused + 1 - visible_count
        };
        Self {
            focused,
            visible_from,
            visible_count,
            option_count,
        }
    }

    fn next(&mut self) {
        if self.option_count == 0 {
            return;
        }
        self.focused = (self.focused + 1) % self.option_count;
        if self.focused == 0 {
            self.visible_from = 0;
        } else if self.focused >= self.visible_from + self.visible_count {
            self.visible_from = self.focused + 1 - self.visible_count;
        }
    }

    fn previous(&mut self) {
        if self.option_count == 0 {
            return;
        }
        if self.focused == 0 {
            self.focused = self.option_count - 1;
            self.visible_from = self.option_count.saturating_sub(self.visible_count);
        } else {
            self.focused -= 1;
            if self.focused < self.visible_from {
                self.visible_from = self.focused;
            }
        }
    }

    fn next_page(&mut self) {
        if self.option_count == 0 {
            return;
        }
        self.focused = (self.focused + self.visible_count).min(self.option_count - 1);
        let visible_to = (self.focused + 1).min(self.option_count);
        self.visible_from = visible_to.saturating_sub(self.visible_count);
    }

    fn previous_page(&mut self) {
        self.focused = self.focused.saturating_sub(self.visible_count);
        self.visible_from = self.focused;
    }

    fn fit_terminal(&mut self) {
        let rows = terminal::size()
            .map(|(_, rows)| usize::from(rows))
            .unwrap_or(24);
        self.visible_count = self.option_count.min(rows.saturating_sub(6).clamp(1, 10));
        if self.focused < self.visible_from {
            self.visible_from = self.focused;
        } else if self.focused >= self.visible_from + self.visible_count {
            self.visible_from = self.focused + 1 - self.visible_count;
        }
        self.visible_from = self
            .visible_from
            .min(self.option_count.saturating_sub(self.visible_count));
    }
}

pub fn select_model(options: &[ModelOption], current: &str) -> Result<ModelPickerOutcome> {
    select_option(
        options,
        current,
        "Select model",
        "Switch between models configured for this backend. Use /model <id> for another model.",
        false,
    )
}

fn show_keyboard_shortcuts() -> Result<()> {
    let shortcuts = [
        ("?", "Open keyboard shortcuts from an empty prompt"),
        (
            "Shift-Tab",
            "Cycle permissions, including bypass when authorized at startup",
        ),
        ("Shift-Esc", "Return to default permissions"),
        ("Esc Esc", "Open rewind from an empty prompt"),
        (
            "Ctrl-C",
            "Interrupt work or clear input; press twice at idle to exit",
        ),
        (
            "Ctrl-O",
            "Expand transcript including full retained tool results",
        ),
        ("Ctrl-R", "Search input history"),
        ("Ctrl-J / Alt-Enter", "Insert a newline"),
        ("Ctrl-T", "Show task progress"),
        ("Alt-P", "Choose a model"),
        ("Ctrl-G", "Edit prompt in the external editor"),
        ("Ctrl-S", "Stash or restore a prompt"),
    ];
    let options = shortcuts
        .into_iter()
        .map(|(key, description)| ModelOption {
            value: key.to_owned(),
            display_name: key.to_owned(),
            description: description.to_owned(),
        })
        .collect::<Vec<_>>();
    select_option_dialog(
        &options,
        "?",
        "Keyboard shortcuts",
        "↑↓ browse · Enter or Esc close",
    )?;
    Ok(())
}

pub fn select_rewind_checkpoint(options: &[ModelOption]) -> Result<ModelPickerOutcome> {
    let mut choices = options.to_vec();
    if !choices.is_empty() {
        choices.push(ModelOption {
            value: "__current__".to_owned(),
            display_name: "(current)".to_owned(),
            description: "Keep the current conversation".to_owned(),
        });
    }
    let outcome = select_option(
        &choices,
        "__current__",
        "Restore conversation",
        "Choose a prior user-message boundary. Enter opens restore options; Escape keeps the current conversation.",
        false,
    )?;
    Ok(match outcome {
        ModelPickerOutcome::Selected(value) if value == "__current__" => {
            ModelPickerOutcome::Cancelled
        }
        outcome => outcome,
    })
}

pub fn select_option_dialog(
    options: &[ModelOption],
    current: &str,
    title: &str,
    help: &str,
) -> Result<ModelPickerOutcome> {
    select_option(options, current, title, help, false)
}

pub fn select_searchable_option(
    options: &[ModelOption],
    current: &str,
    title: &str,
    help: &str,
) -> Result<ModelPickerOutcome> {
    select_option_internal(options, current, title, help, false, true, true)
        .map(|(outcome, _)| outcome)
}

pub fn select_theme(
    options: &[ModelOption],
    current: &str,
    syntax_highlighting: bool,
) -> Result<(ModelPickerOutcome, bool)> {
    select_option_with_syntax(
        options,
        current,
        "Select theme",
        "Choose a color preset. Ctrl-T toggles code syntax highlighting; Escape cancels.",
        true,
        syntax_highlighting,
    )
}

trait TerminalDialog {
    type Action;

    fn render_dialog(&self, width: u16, height: u16) -> crate::terminal_dialogs::DialogFrame;
    fn handle_dialog(&mut self, input: DialogInput, now_millis: u64) -> DialogUpdate<Self::Action>;
}

impl TerminalDialog for PermissionManagerDialog {
    type Action = PermissionManagerAction;

    fn render_dialog(&self, width: u16, height: u16) -> crate::terminal_dialogs::DialogFrame {
        self.render(width, height)
    }

    fn handle_dialog(&mut self, input: DialogInput, now_millis: u64) -> DialogUpdate<Self::Action> {
        self.handle_at(input, now_millis)
    }
}

impl TerminalDialog for TaskDialog {
    type Action = TaskDialogAction;

    fn render_dialog(&self, width: u16, height: u16) -> crate::terminal_dialogs::DialogFrame {
        self.render(width, height)
    }

    fn handle_dialog(&mut self, input: DialogInput, now_millis: u64) -> DialogUpdate<Self::Action> {
        self.handle_at(input, now_millis)
    }
}

impl TerminalDialog for SettingsDialog {
    type Action = SettingsDialogAction;

    fn render_dialog(&self, width: u16, height: u16) -> crate::terminal_dialogs::DialogFrame {
        self.render(width, height)
    }

    fn handle_dialog(&mut self, input: DialogInput, now_millis: u64) -> DialogUpdate<Self::Action> {
        self.handle_at(input, now_millis)
    }
}

struct DialogScreenGuard {
    renderer: AlternateScreenRenderer,
}

impl DialogScreenGuard {
    fn enter() -> Result<Self> {
        let (width, height) = terminal::size().unwrap_or((80, 24));
        let mut renderer = AlternateScreenRenderer::new(width, height);
        renderer.enter(&mut io::stdout())?;
        Ok(Self { renderer })
    }
}

impl Drop for DialogScreenGuard {
    fn drop(&mut self) {
        let _ = self.renderer.leave(&mut io::stdout());
    }
}

fn run_terminal_dialog<D: TerminalDialog>(mut dialog: D) -> Result<D::Action> {
    let _modal = TerminalModalGuard::acquire();
    let _raw = RawModeGuard::enter()?;
    let _fullscreen = ActiveFullscreenSuspendGuard::acquire()?;
    let mut screen = DialogScreenGuard::enter()?;
    let started = Instant::now();

    loop {
        let (width, height) = screen.renderer.size();
        let frame = dialog.render_dialog(width, height);
        screen.renderer.draw(&mut io::stdout(), &frame)?;
        match event::read()? {
            Event::Resize(width, height) => screen.renderer.resize(width, height),
            Event::Key(key) => {
                let Some(input) = DialogInput::from_key_event(key) else {
                    continue;
                };
                let millis = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
                match dialog.handle_dialog(input, millis) {
                    DialogUpdate::Continue => {}
                    DialogUpdate::Action(action) => return Ok(action),
                }
            }
            _ => {}
        }
    }
}

pub fn manage_permissions_dialog(
    dialog: PermissionManagerDialog,
) -> Result<PermissionManagerAction> {
    run_terminal_dialog(dialog)
}

pub fn show_tasks_dialog(dialog: TaskDialog) -> Result<TaskDialogAction> {
    run_terminal_dialog(dialog)
}

pub fn configure_ui_dialog(dialog: SettingsDialog) -> Result<SettingsDialogAction> {
    run_terminal_dialog(dialog)
}

fn select_option(
    options: &[ModelOption],
    current: &str,
    title: &str,
    help: &str,
    preview_theme: bool,
) -> Result<ModelPickerOutcome> {
    select_option_with_syntax(options, current, title, help, preview_theme, true)
        .map(|(outcome, _)| outcome)
}

fn select_option_with_syntax(
    options: &[ModelOption],
    current: &str,
    title: &str,
    help: &str,
    preview_theme: bool,
    syntax_highlighting: bool,
) -> Result<(ModelPickerOutcome, bool)> {
    select_option_internal(
        options,
        current,
        title,
        help,
        preview_theme,
        syntax_highlighting,
        false,
    )
}

fn select_option_internal(
    options: &[ModelOption],
    current: &str,
    title: &str,
    help: &str,
    preview_theme: bool,
    syntax_highlighting: bool,
    searchable: bool,
) -> Result<(ModelPickerOutcome, bool)> {
    if options.is_empty() || !io::stdin().is_terminal() || !io::stdout().is_terminal() {
        return Ok((ModelPickerOutcome::Cancelled, syntax_highlighting));
    }
    let _modal = TerminalModalGuard::acquire();
    let _raw = RawModeGuard::enter()?;
    let _fullscreen = ActiveFullscreenSuspendGuard::acquire()?;
    let mut out = io::stdout();
    let mut visible_options = options.to_vec();
    let mut state = ModelPickerState::new(&visible_options, current);
    let mut rendered = RenderedPicker::default();
    let mut query = String::new();
    let mut text = PickerText {
        title,
        help,
        preview_theme,
        syntax_highlighting,
        query: None,
    };

    loop {
        state.fit_terminal();
        let draw_text = PickerText {
            query: searchable.then_some(query.as_str()),
            ..text
        };
        rendered.redraw(&mut out, &visible_options, current, &state, None, draw_text)?;
        match event::read()? {
            Event::Key(key) if matches!(key.kind, KeyEventKind::Press | KeyEventKind::Repeat) => {
                let exit_key = match key {
                    KeyEvent {
                        code: KeyCode::Char('c'),
                        modifiers: KeyModifiers::CONTROL,
                        ..
                    } => Some(KeyCode::Char('c')),
                    KeyEvent {
                        code: KeyCode::Char('d'),
                        modifiers: KeyModifiers::CONTROL,
                        ..
                    } => Some(KeyCode::Char('d')),
                    _ => None,
                };
                if let Some(code) = exit_key {
                    let _ = code;
                    rendered.erase(&mut out)?;
                    return Ok((ModelPickerOutcome::Cancelled, text.syntax_highlighting));
                }
                match key {
                    KeyEvent {
                        code: KeyCode::Char('t'),
                        modifiers: KeyModifiers::CONTROL,
                        ..
                    } if preview_theme => {
                        text.syntax_highlighting = !text.syntax_highlighting;
                    }
                    KeyEvent {
                        code: KeyCode::Up | KeyCode::Char('k'),
                        modifiers: KeyModifiers::NONE,
                        ..
                    }
                    | KeyEvent {
                        code: KeyCode::Char('p'),
                        modifiers: KeyModifiers::CONTROL,
                        ..
                    } => state.previous(),
                    KeyEvent {
                        code: KeyCode::Down | KeyCode::Char('j'),
                        modifiers: KeyModifiers::NONE,
                        ..
                    }
                    | KeyEvent {
                        code: KeyCode::Char('n'),
                        modifiers: KeyModifiers::CONTROL,
                        ..
                    } => state.next(),
                    KeyEvent {
                        code: KeyCode::PageUp,
                        ..
                    } => state.previous_page(),
                    KeyEvent {
                        code: KeyCode::PageDown,
                        ..
                    } => state.next_page(),
                    KeyEvent {
                        code: KeyCode::Char(digit @ '1'..='9'),
                        modifiers: KeyModifiers::NONE,
                        ..
                    } if !searchable => {
                        let index = digit.to_digit(10).unwrap_or_default() as usize - 1;
                        if let Some(option) = visible_options.get(index) {
                            rendered.erase(&mut out)?;
                            return Ok((
                                ModelPickerOutcome::Selected(option.value.clone()),
                                text.syntax_highlighting,
                            ));
                        }
                    }
                    KeyEvent {
                        code: KeyCode::Enter,
                        ..
                    } if !visible_options.is_empty() => {
                        let selected = visible_options[state.focused].value.clone();
                        rendered.erase(&mut out)?;
                        return Ok((
                            ModelPickerOutcome::Selected(selected),
                            text.syntax_highlighting,
                        ));
                    }
                    KeyEvent {
                        code: KeyCode::Esc, ..
                    } => {
                        rendered.erase(&mut out)?;
                        return Ok((ModelPickerOutcome::Cancelled, text.syntax_highlighting));
                    }
                    KeyEvent {
                        code: KeyCode::Backspace,
                        modifiers: KeyModifiers::NONE,
                        ..
                    } if searchable => {
                        query.pop();
                        visible_options = filter_picker_options(options, &query);
                        state = ModelPickerState::new(&visible_options, current);
                    }
                    KeyEvent {
                        code: KeyCode::Char('u'),
                        modifiers: KeyModifiers::CONTROL,
                        ..
                    } if searchable => {
                        query.clear();
                        visible_options = options.to_vec();
                        state = ModelPickerState::new(&visible_options, current);
                    }
                    KeyEvent {
                        code: KeyCode::Char(character),
                        modifiers: KeyModifiers::NONE | KeyModifiers::SHIFT,
                        ..
                    } if searchable && !character.is_control() && query.len() < 256 => {
                        query.push(character);
                        visible_options = filter_picker_options(options, &query);
                        state = ModelPickerState::new(&visible_options, current);
                    }
                    _ => {}
                }
            }
            Event::Resize(_, _) => rendered.reset_viewport(&mut out)?,
            _ => {}
        }
    }
}

fn filter_picker_options(options: &[ModelOption], query: &str) -> Vec<ModelOption> {
    let query = query.trim().to_lowercase();
    if query.is_empty() {
        return options.to_vec();
    }
    options
        .iter()
        .filter(|option| {
            option.value.to_lowercase().contains(&query)
                || option.display_name.to_lowercase().contains(&query)
                || option.description.to_lowercase().contains(&query)
        })
        .cloned()
        .collect()
}

pub fn request_permission(
    tool: &str,
    input: &serde_json::Value,
    summary: &str,
    session_available: bool,
) -> Result<PermissionChoice> {
    if !io::stdin().is_terminal() || !io::stdout().is_terminal() {
        return Ok(PermissionChoice::Deny);
    }
    let _modal = TerminalModalGuard::acquire();
    let _raw = RawModeGuard::enter()?;
    let _fullscreen = ActiveFullscreenSuspendGuard::acquire()?;
    let mut out = io::stdout();
    let tool = sanitize_inline(tool);
    let summary = single_line(summary, 4 * 1024);
    if serde_json::to_vec(input)?.len() > MAX_PERMISSION_PREVIEW_BYTES {
        queue!(
            out,
            Print(RAW_LINE_END),
            Print("  Permission denied"),
            Print(RAW_LINE_END),
            Print(format!(
                "  {tool} input exceeds the {MAX_PERMISSION_PREVIEW_BYTES}-byte exact preview limit"
            )),
            Print(RAW_LINE_END),
            Print("  Refusing to authorize an action whose full input cannot be displayed."),
            Print(RAW_LINE_END),
            Print(RAW_LINE_END)
        )?;
        out.flush()?;
        return Ok(PermissionChoice::Deny);
    }
    let mut selected = 0usize;
    let mut rendered_rows = render_permission_prompt(
        &mut out,
        &tool,
        input,
        &summary,
        session_available,
        selected,
        0,
    )?;
    loop {
        match event::read()? {
            Event::Key(KeyEvent {
                code: KeyCode::Char(number @ '1'..='3'),
                modifiers: KeyModifiers::NONE,
                kind: KeyEventKind::Press,
                ..
            }) => {
                let index = (number as u8 - b'1') as usize;
                if index < if session_available { 3 } else { 2 } {
                    selected = index;
                    rendered_rows = render_permission_prompt(
                        &mut out,
                        &tool,
                        input,
                        &summary,
                        session_available,
                        selected,
                        rendered_rows,
                    )?;
                }
            }
            Event::Key(KeyEvent {
                code: KeyCode::Char('y' | 'Y'),
                modifiers,
                kind: KeyEventKind::Press,
                ..
            }) if !modifiers.contains(KeyModifiers::CONTROL) => {
                finish_permission_prompt(&mut out, rendered_rows, "Allowed")?;
                return Ok(PermissionChoice::Allow);
            }
            Event::Key(KeyEvent {
                code: KeyCode::Char('s' | 'S'),
                modifiers,
                kind: KeyEventKind::Press,
                ..
            }) if session_available && !modifiers.contains(KeyModifiers::CONTROL) => {
                finish_permission_prompt(
                    &mut out,
                    rendered_rows,
                    "Allowed exact action for this session",
                )?;
                return Ok(PermissionChoice::AllowForSession);
            }
            Event::Key(KeyEvent {
                code: KeyCode::Char('n' | 'N') | KeyCode::Esc,
                kind: KeyEventKind::Press,
                ..
            }) => {
                finish_permission_prompt(&mut out, rendered_rows, "Denied")?;
                return Ok(PermissionChoice::Deny);
            }
            Event::Key(KeyEvent {
                code: KeyCode::Char('c'),
                modifiers: KeyModifiers::CONTROL,
                kind: KeyEventKind::Press,
                ..
            }) => {
                finish_permission_prompt(&mut out, rendered_rows, "Interrupted")?;
                return Ok(PermissionChoice::Interrupt);
            }
            Event::Key(KeyEvent {
                code: KeyCode::Up | KeyCode::BackTab,
                kind: KeyEventKind::Press | KeyEventKind::Repeat,
                ..
            }) => {
                let option_count = if session_available { 3 } else { 2 };
                selected = selected.checked_sub(1).unwrap_or(option_count - 1);
                rendered_rows = render_permission_prompt(
                    &mut out,
                    &tool,
                    input,
                    &summary,
                    session_available,
                    selected,
                    rendered_rows,
                )?;
            }
            Event::Key(KeyEvent {
                code: KeyCode::Down | KeyCode::Tab,
                kind: KeyEventKind::Press | KeyEventKind::Repeat,
                ..
            }) => {
                let option_count = if session_available { 3 } else { 2 };
                selected = (selected + 1) % option_count;
                rendered_rows = render_permission_prompt(
                    &mut out,
                    &tool,
                    input,
                    &summary,
                    session_available,
                    selected,
                    rendered_rows,
                )?;
            }
            Event::Key(KeyEvent {
                code: KeyCode::Enter,
                kind: KeyEventKind::Press,
                ..
            }) => {
                let choice = match (selected, session_available) {
                    (0, _) => PermissionChoice::Allow,
                    (1, true) => PermissionChoice::AllowForSession,
                    _ => PermissionChoice::Deny,
                };
                let outcome = match choice {
                    PermissionChoice::Allow => "Allowed",
                    PermissionChoice::AllowForSession => "Allowed exact action for this session",
                    PermissionChoice::Deny => "Denied",
                    PermissionChoice::Interrupt => unreachable!("not selectable"),
                };
                finish_permission_prompt(&mut out, rendered_rows, outcome)?;
                return Ok(choice);
            }
            Event::Resize(_, _) => {
                rendered_rows = render_permission_prompt(
                    &mut out,
                    &tool,
                    input,
                    &summary,
                    session_available,
                    selected,
                    rendered_rows,
                )?;
            }
            _ => {}
        }
    }
}

#[derive(Clone, Copy)]
enum PermissionPromptLineKind {
    Border,
    Title,
    Label,
    Value,
    Question,
    Option { selected: bool },
    Footer,
}

struct PermissionPromptLine {
    text: String,
    kind: PermissionPromptLineKind,
}

fn render_permission_prompt(
    out: &mut impl Write,
    tool: &str,
    input: &serde_json::Value,
    summary: &str,
    session_available: bool,
    selected: usize,
    previous_rows: usize,
) -> Result<usize> {
    let target = out;
    let mut frame = new_inline_frame();
    let out = &mut frame;
    if previous_rows > 0 {
        erase_permission_prompt(out, previous_rows)?;
    } else {
        queue!(out, Print(RAW_LINE_END))?;
    }
    let columns = terminal::size().map_or(80, |(columns, _)| usize::from(columns).max(20));
    let lines = permission_prompt_lines(tool, input, summary, session_available, selected, columns);
    let color = std::env::var_os("NO_COLOR").is_none();
    for (index, line) in lines.iter().enumerate() {
        if color {
            match line.kind {
                PermissionPromptLineKind::Border => {
                    queue!(out, SetForegroundColor(Color::Cyan))?;
                }
                PermissionPromptLineKind::Title | PermissionPromptLineKind::Question => {
                    queue!(out, SetAttribute(Attribute::Bold))?;
                }
                PermissionPromptLineKind::Label => {
                    queue!(out, SetForegroundColor(Color::DarkGrey))?;
                }
                PermissionPromptLineKind::Value => {}
                PermissionPromptLineKind::Option { selected: true } => {
                    queue!(
                        out,
                        SetForegroundColor(Color::Cyan),
                        SetAttribute(Attribute::Bold)
                    )?;
                }
                PermissionPromptLineKind::Option { selected: false }
                | PermissionPromptLineKind::Footer => {
                    queue!(out, SetForegroundColor(Color::DarkGrey))?;
                }
            }
        }
        queue!(out, Print(&line.text))?;
        if color {
            queue!(out, ResetColor, SetAttribute(Attribute::Reset))?;
        }
        if index + 1 < lines.len() {
            queue!(out, Print(RAW_LINE_END))?;
        }
    }
    write_inline_frame(target, frame)?;
    Ok(lines.len())
}

fn erase_permission_prompt(out: &mut impl Write, rows: usize) -> io::Result<()> {
    if rows == 0 {
        return Ok(());
    }
    queue!(out, cursor::MoveToColumn(0), Clear(ClearType::CurrentLine))?;
    for _ in 1..rows {
        queue!(
            out,
            cursor::MoveUp(1),
            cursor::MoveToColumn(0),
            Clear(ClearType::CurrentLine)
        )?;
    }
    Ok(())
}

fn finish_permission_prompt(
    out: &mut impl Write,
    rendered_rows: usize,
    outcome: &str,
) -> Result<()> {
    erase_permission_prompt(out, rendered_rows)?;
    if outcome.starts_with("Allowed") {
        out.flush()?;
        return Ok(());
    }
    queue!(
        out,
        Print(format!("  {outcome}")),
        Print(RAW_LINE_END),
        Print(RAW_LINE_END)
    )?;
    out.flush()?;
    Ok(())
}

fn permission_prompt_lines(
    tool: &str,
    input: &serde_json::Value,
    summary: &str,
    session_available: bool,
    selected: usize,
    columns: usize,
) -> Vec<PermissionPromptLine> {
    let columns = columns.max(20);
    let content_width = columns;
    let mut lines = Vec::new();
    lines.push(PermissionPromptLine {
        text: "─".repeat(columns.saturating_sub(1)),
        kind: PermissionPromptLineKind::Border,
    });
    push_permission_wrapped(
        &mut lines,
        &format!("{tool} · Permission required"),
        "  ",
        "  ",
        content_width,
        PermissionPromptLineKind::Title,
    );
    let already_shown = input
        .as_object()
        .is_some_and(|fields| fields.values().any(|value| value.as_str() == Some(summary)));
    if !summary.is_empty() && !already_shown {
        push_permission_wrapped(
            &mut lines,
            summary,
            "  ",
            "  ",
            content_width,
            PermissionPromptLineKind::Value,
        );
    }
    lines.push(PermissionPromptLine {
        text: String::new(),
        kind: PermissionPromptLineKind::Value,
    });
    match input.as_object() {
        Some(fields) if fields.is_empty() => lines.push(PermissionPromptLine {
            text: "  Input: {}".to_owned(),
            kind: PermissionPromptLineKind::Label,
        }),
        Some(fields) => {
            for (name, value) in fields {
                let label = permission_field_label(name);
                push_permission_wrapped(
                    &mut lines,
                    &label,
                    "  ",
                    "  ",
                    content_width,
                    PermissionPromptLineKind::Label,
                );
                let display = match value {
                    Value::String(value) if value.is_empty() => "\"\"".to_owned(),
                    Value::String(value) => sanitize_multiline(value),
                    value => serde_json::to_string(value).unwrap_or_else(|_| "null".to_owned()),
                };
                let first_prefix = if name == "command" { "    $ " } else { "    " };
                push_permission_wrapped(
                    &mut lines,
                    &display,
                    first_prefix,
                    "      ",
                    content_width,
                    PermissionPromptLineKind::Value,
                );
            }
        }
        None => {
            lines.push(PermissionPromptLine {
                text: "  Input".to_owned(),
                kind: PermissionPromptLineKind::Label,
            });
            push_permission_wrapped(
                &mut lines,
                &serde_json::to_string(input).unwrap_or_else(|_| "null".to_owned()),
                "    ",
                "    ",
                content_width,
                PermissionPromptLineKind::Value,
            );
        }
    }
    lines.push(PermissionPromptLine {
        text: String::new(),
        kind: PermissionPromptLineKind::Value,
    });
    push_permission_wrapped(
        &mut lines,
        "Do you want to proceed?",
        "  ",
        "  ",
        content_width,
        PermissionPromptLineKind::Question,
    );
    let mut options = vec![("Yes", "allow once")];
    if session_available {
        options.push((
            "Yes, and don't ask again",
            "allow this exact action for the session",
        ));
    }
    options.push(("No", "deny this action"));
    for (index, (label, description)) in options.into_iter().enumerate() {
        let marker = if index == selected { "❯" } else { " " };
        push_permission_wrapped(
            &mut lines,
            &format!("{}. {label} · {description}", index + 1),
            &format!("  {marker} "),
            "    ",
            content_width,
            PermissionPromptLineKind::Option {
                selected: index == selected,
            },
        );
    }
    push_permission_wrapped(
        &mut lines,
        "↑↓ navigate · Enter select · Esc deny · Ctrl-C interrupt",
        "  ",
        "  ",
        content_width,
        PermissionPromptLineKind::Footer,
    );
    lines
}

fn permission_field_label(name: &str) -> String {
    let name = sanitize_inline(name);
    name.split('_')
        .filter(|part| !part.is_empty())
        .map(|part| {
            let mut characters = part.chars();
            characters.next().map_or_else(String::new, |first| {
                format!("{}{}", first.to_uppercase(), characters.as_str())
            })
        })
        .collect::<Vec<_>>()
        .join(" ")
}

fn push_permission_wrapped(
    lines: &mut Vec<PermissionPromptLine>,
    value: &str,
    first_prefix: &str,
    continuation_prefix: &str,
    width: usize,
    kind: PermissionPromptLineKind,
) {
    let mut first = true;
    for logical in value.split('\n') {
        let mut remaining = logical;
        loop {
            let prefix = if first {
                first_prefix
            } else {
                continuation_prefix
            };
            let available = width.saturating_sub(UnicodeWidthStr::width(prefix)).max(1);
            let mut end = 0usize;
            let mut used = 0usize;
            for (index, grapheme) in remaining.grapheme_indices(true) {
                let grapheme_width = UnicodeWidthStr::width(grapheme).max(1);
                if used.saturating_add(grapheme_width) > available {
                    break;
                }
                used = used.saturating_add(grapheme_width);
                end = index + grapheme.len();
            }
            if end == 0 && !remaining.is_empty() {
                end = remaining
                    .char_indices()
                    .nth(1)
                    .map_or(remaining.len(), |(index, _)| index);
            }
            let chunk = &remaining[..end];
            lines.push(PermissionPromptLine {
                text: format!("{prefix}{chunk}"),
                kind,
            });
            first = false;
            if end >= remaining.len() {
                break;
            }
            remaining = &remaining[end..];
        }
    }
}

impl Default for InputEditor {
    fn default() -> Self {
        Self {
            history: Vec::new(),
            project_history: Vec::new(),
            everywhere_history: Vec::new(),
            history_limit: 200,
            stashed_prompt: None,
            next_draft: None,
            keybindings: KeybindingManager::new(KeybindingManager::default_user_path()),
            vim: None,
            ui: None,
            fullscreen_wheel_epoch: Instant::now(),
            prompt_color: None,
        }
    }
}

impl InputEditor {
    pub fn restore_draft(&mut self, draft: PromptDraft) {
        self.next_draft = Some(draft);
    }
    pub fn attach_ui(&mut self, ui: ConversationUi) {
        self.ui = Some(ui);
    }

    pub fn set_prompt_color(&mut self, color: Option<&str>) -> Result<()> {
        if color.is_some_and(|color| prompt_color_value(color).is_none()) {
            anyhow::bail!("unknown prompt color")
        }
        self.prompt_color = color.map(ToOwned::to_owned);
        Ok(())
    }

    pub fn toggle_vim(&mut self) -> bool {
        if self.vim.is_some() {
            self.vim = None;
            false
        } else {
            self.vim = Some(VimState::new());
            true
        }
    }

    pub fn vim_mode(&self) -> Option<VimMode> {
        self.vim.as_ref().map(VimState::mode)
    }

    pub fn finish_prompt(&mut self) {
        if let Some(vim) = self.vim.as_mut() {
            vim.reset_buffer();
        }
    }

    pub fn seed_history(&mut self, entries: impl IntoIterator<Item = String>) {
        for entry in entries {
            if !entry.trim().is_empty() && entry.len() <= MAX_INPUT_BYTES {
                self.push_history(entry);
            }
        }
    }

    pub fn seed_scoped_history(
        &mut self,
        project: impl IntoIterator<Item = String>,
        everywhere: impl IntoIterator<Item = String>,
    ) {
        self.project_history = bounded_history(project, self.history_limit);
        self.everywhere_history = bounded_history(everywhere, self.history_limit);
    }

    fn history_for_scope(&self, scope: HistoryScope) -> &[String] {
        match scope {
            HistoryScope::Session => &self.history,
            HistoryScope::Project => &self.project_history,
            HistoryScope::Everywhere => &self.everywhere_history,
        }
    }

    pub fn read(
        &mut self,
        initial_mode: PermissionMode,
        context: InputReadContext<'_>,
        actions: InputReadActions<'_>,
    ) -> Result<Option<PromptRead>> {
        let InputReadContext {
            commands,
            files,
            todos,
            task_count,
            status_line,
            theme,
            copy_on_select,
        } = context;
        let InputReadActions {
            set_permission_mode,
            cycle_permission_mode,
            scheduled_prompt,
            model_picker,
            rewind_picker,
            workspace_search,
            terminal_panel,
            transcript_viewer,
            status_line_refresh,
            task_refresh,
            notice_refresh,
            terminal_notification_refresh,
            user_activity,
            prompt_suggestion_refresh,
            prompt_suggestion_activity,
        } = actions;
        let mut raw_guard = Some(RawModeGuard::enter()?);
        #[cfg(unix)]
        let suspend_signal = SuspendSignalGuard::register()?;
        let mut out = io::stdout();
        let restored = self.next_draft.take();
        let restored_draft = restored.is_some();
        let (mut buffer, images) = restored.map_or_else(
            || (String::new(), Vec::new()),
            |draft| (draft.text, draft.images),
        );
        let mut cursor_byte = buffer.len();
        let mut rendered = RenderedInput::default();
        let mut navigation_history = self.project_history.clone();
        navigation_history.retain(|entry| !self.history.contains(entry));
        navigation_history.extend(self.history.iter().cloned());
        if navigation_history.len() > self.history_limit {
            navigation_history.drain(..navigation_history.len() - self.history_limit);
        }
        let mut history_index = navigation_history.len();
        let mut draft = String::new();
        let mut mode = initial_mode;
        let mut live_status_line = status_line.map(ToOwned::to_owned);
        let mut live_tasks = todos.to_vec();
        let mut live_task_count = task_count;
        let mut hint = if restored_draft {
            format!(
                "Restored message draft · {} mode · edit before sending",
                mode_label(mode)
            )
        } else {
            String::new()
        };
        let mut kill_ring = VecDeque::<String>::new();
        let mut last_yank: Option<(usize, usize, usize)> = None;
        let mut undo_stack = Vec::<EditorSnapshot>::new();
        let mut history_search: Option<HistorySearch> = None;
        let mut show_todos = false;
        let mut selected_attachment: Option<usize> = None;
        let mut fullscreen_last_click: Option<(Instant, u16, u16, u8)> = None;
        let mut pending_fullscreen_action: Option<(Instant, u16, u16, TranscriptAction)> = None;
        let mut fullscreen_selecting = false;
        let mut fullscreen_composer_hit_map = FullscreenComposerHitMap::default();
        let mut clipboard_images: Arc<Vec<ClipboardImage>> = Arc::new(images);
        let mut pasted_texts: Arc<HashMap<u32, String>> = Arc::new(HashMap::new());
        let mut next_paste_id = 1u32;
        let mut selected_suggestion = 0usize;
        let mut dismissed_suggestions_for: Option<String> = None;
        let mut selected_file_suggestion = 0usize;
        let mut dismissed_file_suggestions_for: Option<(String, usize)> = None;
        let mut selected_argument_suggestion = 0usize;
        let mut dismissed_argument_suggestions_for: Option<(String, usize)> = None;
        let mut live_prompt_suggestion: Option<String> = None;
        let mut needs_redraw = true;
        let mut last_exit_press = None::<(KeyCode, Instant)>;
        let mut last_escape_press = None::<Instant>;

        loop {
            if last_exit_press.is_some_and(|(_, time)| time.elapsed() > DOUBLE_PRESS_TIMEOUT) {
                last_exit_press = None;
                if hint.starts_with("Press Ctrl-") {
                    hint.clear();
                    needs_redraw = true;
                }
            }
            if last_escape_press.is_some_and(|time| time.elapsed() > DOUBLE_PRESS_TIMEOUT) {
                last_escape_press = None;
                if hint == "Press Esc again to rewind" || hint == "Press Esc again to clear input" {
                    hint.clear();
                    needs_redraw = true;
                }
            }
            #[cfg(unix)]
            if suspend_signal.take() {
                let was_fullscreen = self
                    .ui
                    .as_ref()
                    .is_some_and(ConversationUi::fullscreen_active);
                if was_fullscreen {
                    self.ui
                        .as_ref()
                        .expect("fullscreen UI was checked")
                        .set_tui_mode(TuiMode::Default)?;
                } else {
                    rendered.erase(&mut out)?;
                }
                drop(raw_guard.take());
                signal_hook::low_level::raise(signal_hook::consts::signal::SIGSTOP)?;
                flush_terminal_input_buffer();
                raw_guard = Some(RawModeGuard::enter()?);
                if was_fullscreen {
                    self.ui
                        .as_ref()
                        .expect("fullscreen UI was checked")
                        .set_tui_mode(TuiMode::Fullscreen)?;
                }
                rendered = RenderedInput::default();
                fullscreen_composer_hit_map = FullscreenComposerHitMap::default();
                needs_redraw = true;
                continue;
            }
            if let Some(refreshed) = status_line_refresh(mode, self.vim_mode()) {
                if live_status_line != refreshed {
                    live_status_line = refreshed;
                    needs_redraw = true;
                }
            }
            if let Some(refreshed) = task_refresh() {
                if live_tasks != refreshed.lines || live_task_count != refreshed.active_count {
                    live_tasks = refreshed.lines;
                    live_task_count = refreshed.active_count;
                    needs_redraw = true;
                }
            }
            if let Some(notice) = notice_refresh() {
                let text = format!(
                    "## {}{}\n\n{}",
                    notice.title,
                    if notice.is_error { " failed" } else { "" },
                    notice.body
                );
                if let Some(ui) = self.ui.as_ref() {
                    if !ui.fullscreen_active() {
                        rendered.erase(&mut out)?;
                    }
                    ui.response(&text)?;
                } else {
                    rendered.erase(&mut out)?;
                    queue!(out, Print(text), Print(RAW_LINE_END))?;
                    out.flush()?;
                }
                rendered = RenderedInput::default();
                hint = if notice.is_error {
                    "Background question failed".to_owned()
                } else {
                    "Background answer received".to_owned()
                };
                needs_redraw = true;
            }
            if let Some(sequence) = terminal_notification_refresh() {
                out.write_all(&sequence)?;
                out.flush()?;
            }
            if let Some(suggestion) = prompt_suggestion_refresh() {
                if live_prompt_suggestion.as_ref() != Some(&suggestion) {
                    live_prompt_suggestion = Some(suggestion);
                    needs_redraw = true;
                }
            }
            if pending_fullscreen_action
                .as_ref()
                .is_some_and(|(at, _, _, _)| at.elapsed() >= FULLSCREEN_CLICK_WINDOW)
            {
                if let Some((_, _, _, action)) = pending_fullscreen_action.take() {
                    if let Some(ui) = self.ui.as_ref() {
                        hint = ui.perform_fullscreen_action(&action)?;
                        needs_redraw = true;
                    }
                }
            }
            if self.keybindings.reload_if_due(false) {
                needs_redraw = true;
            }
            if let Some(warning) = self.keybindings.take_warning() {
                hint = warning;
                needs_redraw = true;
            }
            let suggestions = if history_search.is_some()
                || dismissed_suggestions_for.as_deref() == Some(buffer.as_str())
            {
                Vec::new()
            } else {
                command_matches(&buffer, commands)
            };
            if suggestions.is_empty() {
                selected_suggestion = 0;
            } else {
                selected_suggestion = selected_suggestion.min(suggestions.len() - 1);
            }
            let file_token = if history_search.is_some()
                || dismissed_file_suggestions_for
                    .as_ref()
                    .is_some_and(|(dismissed, cursor)| {
                        dismissed == &buffer && *cursor == cursor_byte
                    }) {
                None
            } else {
                file_token_at_cursor(&buffer, cursor_byte)
            };
            let file_suggestions = file_token
                .as_ref()
                .map_or_else(Vec::new, |token| file_matches(token, files));
            if file_suggestions.is_empty() {
                selected_file_suggestion = 0;
            } else {
                selected_file_suggestion = selected_file_suggestion.min(file_suggestions.len() - 1);
            }
            let (argument_token, argument_suggestions) = if history_search.is_some()
                || dismissed_argument_suggestions_for
                    .as_ref()
                    .is_some_and(|(dismissed, cursor)| {
                        dismissed == &buffer && *cursor == cursor_byte
                    }) {
                (None, Vec::new())
            } else {
                argument_matches(&buffer, cursor_byte, commands).map_or_else(
                    || (None, Vec::new()),
                    |(token, matches)| (Some(token), matches),
                )
            };
            if argument_suggestions.is_empty() {
                selected_argument_suggestion = 0;
            } else {
                selected_argument_suggestion =
                    selected_argument_suggestion.min(argument_suggestions.len() - 1);
            }
            let argument_hint = command_argument_hint(&buffer, commands);
            let mid_command_completion =
                mid_input_command_completion(&buffer, cursor_byte, commands);
            if needs_redraw {
                let vim_mode = self.vim_mode();
                let vim_selection = self
                    .vim
                    .as_ref()
                    .and_then(|vim| vim.selection(&buffer, cursor_byte));
                let mut display_hint = vim_mode.map_or_else(
                    || hint.clone(),
                    |vim_mode| {
                        if hint.is_empty() {
                            format!("Vim {}", vim_mode_name(vim_mode))
                        } else {
                            format!("{hint} · Vim {}", vim_mode_name(vim_mode))
                        }
                    },
                );
                if display_hint.is_empty() {
                    if let Some(completion) = &mid_command_completion {
                        display_hint = format!("Tab/Right completes /{}", completion.name);
                    }
                }
                if !clipboard_images.is_empty() {
                    let attachments = selected_attachment
                        .and_then(|selected| clipboard_images.get(selected).map(|image| (selected, image)))
                        .map_or_else(
                            || {
                                format!(
                                    "{} image attachment{}",
                                    clipboard_images.len(),
                                    if clipboard_images.len() == 1 { "" } else { "s" }
                                )
                            },
                            |(selected, image)| {
                                format!(
                                    "image {}/{} · {}×{} · Left/Right navigate · Backspace remove · Down exit",
                                    selected + 1,
                                    clipboard_images.len(),
                                    image.width,
                                    image.height
                                )
                            },
                        );
                    display_hint = if display_hint.is_empty() {
                        attachments
                    } else {
                        format!("{display_hint} · {attachments}")
                    };
                }
                let token_usage = self
                    .ui
                    .as_ref()
                    .and_then(ConversationUi::footer_token_usage);
                let render_state = InputRenderState {
                    buffer: &buffer,
                    cursor_byte,
                    mode,
                    hint: &display_hint,
                    suggestions: &suggestions,
                    selected_suggestion,
                    file_suggestions: &file_suggestions,
                    selected_file_suggestion,
                    argument_suggestions: &argument_suggestions,
                    selected_argument_suggestion,
                    argument_hint,
                    todos: show_todos.then_some(live_tasks.as_slice()),
                    task_count: live_task_count,
                    status_line: live_status_line.as_deref(),
                    prompt_suggestion: live_prompt_suggestion.as_deref(),
                    token_usage,
                    theme,
                    vim_mode,
                    vim_selection,
                    prompt_color: self.prompt_color.as_deref(),
                };
                if let Some(ui) = self.ui.as_ref().filter(|ui| ui.fullscreen_active()) {
                    let mut probe = RenderedInput::default();
                    let mut composer = Vec::new();
                    probe.draw(&mut composer, render_state)?;
                    let reserve = probe.rows.saturating_add(1);
                    let terminal_rows = terminal::size().map_or(24, |(_, rows)| rows);
                    fullscreen_composer_hit_map = FullscreenComposerHitMap {
                        top_row: terminal_rows.saturating_sub(reserve),
                        rows: probe.input_rows.clone(),
                    };
                    ui.render_fullscreen_prompt(&composer, reserve)?;
                    rendered = RenderedInput::default();
                } else {
                    fullscreen_composer_hit_map = FullscreenComposerHitMap::default();
                    rendered.redraw(&mut out, render_state)?;
                }
                needs_redraw = false;
            }

            if !event::poll(Duration::from_millis(100))? {
                if let Some(prompt) = scheduled_prompt()? {
                    user_activity();
                    if !buffer.trim().is_empty() || !clipboard_images.is_empty() {
                        self.stashed_prompt = Some(EditorSnapshot {
                            text: buffer.clone(),
                            cursor_byte,
                            clipboard_images: std::mem::take(&mut clipboard_images),
                            pasted_texts: std::mem::take(&mut pasted_texts),
                        });
                    }
                    rendered.erase(&mut out)?;
                    return Ok(Some(PromptRead {
                        text: prompt,
                        permission_mode: mode,
                        clipboard_images: Vec::new(),
                    }));
                }
                continue;
            }
            let event = event::read()?;
            user_activity();
            if let Event::Key(key) = &event {
                if key.kind != KeyEventKind::Press
                    && (key.code == KeyCode::Esc
                        || (key.modifiers == KeyModifiers::CONTROL
                            && matches!(key.code, KeyCode::Char('c' | 'd'))))
                {
                    continue;
                }
                if key.modifiers != KeyModifiers::CONTROL
                    || !matches!(key.code, KeyCode::Char('c' | 'd'))
                {
                    last_exit_press = None;
                }
                if key.code != KeyCode::Esc || key.modifiers != KeyModifiers::NONE {
                    last_escape_press = None;
                }
                if key.code == KeyCode::Esc && key.modifiers == KeyModifiers::SHIFT {
                    match set_permission_mode(PermissionMode::Default) {
                        Ok(actual) => {
                            mode = actual;
                            hint = format!("{} mode", mode_label(actual));
                        }
                        Err(error) => hint = format!("Mode unchanged: {error:#}"),
                    }
                    needs_redraw = true;
                    continue;
                }
                if key.code == KeyCode::Char('?')
                    && buffer.is_empty()
                    && clipboard_images.is_empty()
                    && !key
                        .modifiers
                        .intersects(KeyModifiers::CONTROL | KeyModifiers::ALT)
                {
                    rendered.erase(&mut out)?;
                    drop(raw_guard.take());
                    show_keyboard_shortcuts()?;
                    raw_guard = Some(RawModeGuard::enter()?);
                    rendered = RenderedInput::default();
                    hint.clear();
                    needs_redraw = true;
                    continue;
                }
            }
            let accepts_prompt_suggestion = matches!(
                &event,
                Event::Key(KeyEvent {
                    code: KeyCode::Enter | KeyCode::Tab | KeyCode::Right,
                    modifiers: KeyModifiers::NONE,
                    kind: KeyEventKind::Press | KeyEventKind::Repeat,
                    ..
                })
            ) && buffer.is_empty()
                && clipboard_images.is_empty()
                && suggestions.is_empty()
                && file_suggestions.is_empty()
                && argument_suggestions.is_empty()
                && live_prompt_suggestion.is_some();
            if !accepts_prompt_suggestion && matches!(&event, Event::Key(_) | Event::Paste(_)) {
                live_prompt_suggestion = None;
                prompt_suggestion_activity();
            }
            needs_redraw = true;
            if let Some(ui) = self.ui.as_ref().filter(|ui| ui.fullscreen_active()) {
                match &event {
                    Event::Mouse(mouse)
                        if mouse.kind == MouseEventKind::Down(MouseButton::Left) =>
                    {
                        if let Some(next_cursor) =
                            fullscreen_composer_hit_map.cursor_at(mouse.row, mouse.column, &buffer)
                        {
                            cursor_byte = next_cursor.min(buffer.len());
                            ui.fullscreen_selection_clear();
                            fullscreen_selecting = false;
                            fullscreen_last_click = None;
                            continue;
                        }
                        let now = Instant::now();
                        let count = fullscreen_last_click
                            .filter(|(at, row, column, _)| {
                                now.duration_since(*at) <= FULLSCREEN_CLICK_WINDOW
                                    && *row == mouse.row
                                    && *column == mouse.column
                            })
                            .map_or(1, |(_, _, _, count)| count.saturating_add(1).min(3));
                        fullscreen_last_click = Some((now, mouse.row, mouse.column, count));
                        let kind = match count {
                            1 => ClickKind::Single,
                            2 => ClickKind::Double,
                            _ => ClickKind::Triple,
                        };
                        if count == 1 {
                            if let Some(action) = ui.fullscreen_action_at(mouse.row, mouse.column) {
                                if let Some((_, _, _, prior)) = pending_fullscreen_action.replace((
                                    now,
                                    mouse.row,
                                    mouse.column,
                                    action,
                                )) {
                                    hint = ui.perform_fullscreen_action(&prior)?;
                                }
                                fullscreen_selecting = false;
                                continue;
                            }
                        } else if pending_fullscreen_action.as_ref().is_some_and(
                            |(_, row, column, _)| *row == mouse.row && *column == mouse.column,
                        ) {
                            pending_fullscreen_action = None;
                        }
                        fullscreen_selecting =
                            ui.fullscreen_selection_start(mouse.row, mouse.column, kind);
                        if fullscreen_selecting {
                            continue;
                        }
                    }
                    Event::Mouse(mouse)
                        if mouse.kind == MouseEventKind::Drag(MouseButton::Left)
                            && (fullscreen_selecting || pending_fullscreen_action.is_some()) =>
                    {
                        if let Some((_, row, column, _)) = pending_fullscreen_action.take() {
                            fullscreen_selecting =
                                ui.fullscreen_selection_start(row, column, ClickKind::Single);
                        }
                        ui.fullscreen_selection_drag(mouse.row, mouse.column);
                        continue;
                    }
                    Event::Mouse(mouse)
                        if mouse.kind == MouseEventKind::Up(MouseButton::Left)
                            && pending_fullscreen_action.is_some() =>
                    {
                        continue;
                    }
                    Event::Mouse(mouse)
                        if mouse.kind == MouseEventKind::Up(MouseButton::Left)
                            && fullscreen_selecting =>
                    {
                        fullscreen_selecting = false;
                        if let Some(selected) = ui.fullscreen_selection_finish() {
                            if copy_on_select {
                                hint = match write_clipboard_text(&selected) {
                                    Ok(()) => "Selected transcript text copied".to_owned(),
                                    Err(error) => format!("Selection copy failed: {error}"),
                                };
                            }
                        }
                        continue;
                    }
                    Event::Key(KeyEvent {
                        code: KeyCode::Esc,
                        kind: KeyEventKind::Press | KeyEventKind::Repeat,
                        ..
                    }) if ui.fullscreen_has_selection() => {
                        ui.fullscreen_selection_clear();
                        hint.clear();
                        continue;
                    }
                    Event::Key(KeyEvent {
                        code: KeyCode::Char('c'),
                        modifiers,
                        kind: KeyEventKind::Press | KeyEventKind::Repeat,
                        ..
                    }) if ui.fullscreen_has_selection()
                        && modifiers.contains(KeyModifiers::CONTROL)
                        && !modifiers.intersects(
                            KeyModifiers::SHIFT | KeyModifiers::ALT | KeyModifiers::SUPER,
                        ) =>
                    {
                        hint = match ui.fullscreen_selection_take() {
                            Some(selected) => match write_clipboard_text(&selected) {
                                Ok(()) => "Selected transcript text copied".to_owned(),
                                Err(error) => format!("Selection copy failed: {error}"),
                            },
                            None => "No transcript selection to copy".to_owned(),
                        };
                        continue;
                    }
                    Event::Key(KeyEvent {
                        code,
                        modifiers,
                        kind: KeyEventKind::Press | KeyEventKind::Repeat,
                        ..
                    }) if ui.fullscreen_has_selection()
                        && modifiers.contains(KeyModifiers::SHIFT)
                        && !modifiers.contains(KeyModifiers::ALT)
                        && matches!(
                            code,
                            KeyCode::Left
                                | KeyCode::Right
                                | KeyCode::Up
                                | KeyCode::Down
                                | KeyCode::Home
                                | KeyCode::End
                        ) =>
                    {
                        let movement = match code {
                            KeyCode::Left => SelectionFocusMove::Left,
                            KeyCode::Right => SelectionFocusMove::Right,
                            KeyCode::Up => SelectionFocusMove::Up,
                            KeyCode::Down => SelectionFocusMove::Down,
                            KeyCode::Home => SelectionFocusMove::LineStart,
                            KeyCode::End => SelectionFocusMove::LineEnd,
                            _ => unreachable!("selection movement was matched above"),
                        };
                        ui.fullscreen_selection_move(movement);
                        continue;
                    }
                    _ => {}
                }
                let wheel_up = match &event {
                    Event::Mouse(mouse) if mouse.kind == MouseEventKind::ScrollUp => Some(true),
                    Event::Mouse(mouse) if mouse.kind == MouseEventKind::ScrollDown => Some(false),
                    _ => None,
                };
                if let Some(up) = wheel_up {
                    match self.keybindings.resolve_wheel(up, &["Scroll"]) {
                        KeyResolution::Match(action)
                            if action
                                == if up {
                                    "scroll:lineUp"
                                } else {
                                    "scroll:lineDown"
                                } =>
                        {
                            let at = self.fullscreen_wheel_epoch.elapsed();
                            ui.fullscreen_scroll(if up {
                                FullscreenScroll::WheelUp(at)
                            } else {
                                FullscreenScroll::WheelDown(at)
                            })?;
                        }
                        KeyResolution::Unbound => {}
                        KeyResolution::Match(action) => {
                            hint = format!("Action {action} is unavailable for mouse wheel");
                        }
                        KeyResolution::ChordStarted => {
                            hint = "Mouse wheel chord started".to_owned();
                        }
                        KeyResolution::ChordCancelled => {
                            hint = "Mouse wheel chord cancelled".to_owned();
                        }
                        KeyResolution::None => {}
                    }
                    continue;
                }
                if let Event::Resize(columns, rows) = &event {
                    ui.resize_fullscreen(*columns, *rows)?;
                    continue;
                }
            }
            let previous_buffer = buffer.clone();
            let previous_cursor_byte = cursor_byte;
            let previous_clipboard_images = Arc::clone(&clipboard_images);
            let previous_pasted_texts = Arc::clone(&pasted_texts);
            let mut restored_undo = false;
            let mut accepted_file_reference = false;
            let mut open_external_editor = false;
            let previous_selected_name = suggestions
                .get(selected_suggestion)
                .map(|suggestion| suggestion.name.clone());
            let previous_selected_file = file_suggestions
                .get(selected_file_suggestion)
                .map(|suggestion| suggestion.display_path.clone());
            let previous_selected_argument = argument_suggestions
                .get(selected_argument_suggestion)
                .map(|suggestion| (*suggestion).clone());
            match event {
                Event::Key(key)
                    if matches!(key.kind, KeyEventKind::Press | KeyEventKind::Repeat) =>
                {
                    let vim_history_search = matches!(
                        key,
                        KeyEvent {
                            code: KeyCode::Char('/'),
                            modifiers: KeyModifiers::NONE,
                            ..
                        }
                    ) && self
                        .vim
                        .as_ref()
                        .is_some_and(|vim| vim.mode() == VimMode::Normal && !vim.pending_command());
                    let overlay_navigation = (!file_suggestions.is_empty()
                        || !argument_suggestions.is_empty()
                        || !suggestions.is_empty())
                        && matches!(
                            key.code,
                            KeyCode::Up
                                | KeyCode::Down
                                | KeyCode::Tab
                                | KeyCode::BackTab
                                | KeyCode::Enter
                        );
                    let idle_vim_escape = key.code == KeyCode::Esc
                        && buffer.is_empty()
                        && self
                            .vim
                            .as_ref()
                            .is_some_and(|vim| vim.mode() == VimMode::Normal);
                    let key = if !idle_vim_escape
                        && history_search.is_none()
                        && !overlay_navigation
                        && !vim_history_search
                    {
                        if let (Some(vim), Some(vim_event)) = (self.vim.as_mut(), vim_event(key)) {
                            let outcome =
                                vim.handle_event(&mut buffer, &mut cursor_byte, vim_event);
                            if outcome.changed {
                                dismissed_suggestions_for = None;
                                dismissed_file_suggestions_for = None;
                                dismissed_argument_suggestions_for = None;
                            }
                            match outcome.action {
                                Some(VimAction::Submit) => key,
                                Some(VimAction::LimitReached) => {
                                    hint = "Vim edit exceeds an input resource limit".to_owned();
                                    continue;
                                }
                                None if outcome.handled => {
                                    if matches!(key.code, KeyCode::Esc) {
                                        if !suggestions.is_empty() {
                                            dismissed_suggestions_for = Some(buffer.clone());
                                        }
                                        if !file_suggestions.is_empty() {
                                            dismissed_file_suggestions_for =
                                                Some((buffer.clone(), cursor_byte));
                                        }
                                        if !argument_suggestions.is_empty() {
                                            dismissed_argument_suggestions_for =
                                                Some((buffer.clone(), cursor_byte));
                                        }
                                    }
                                    continue;
                                }
                                None => key,
                            }
                        } else {
                            key
                        }
                    } else {
                        key
                    };
                    let key = if vim_history_search {
                        KeyEvent {
                            code: KeyCode::Char('r'),
                            modifiers: KeyModifiers::CONTROL,
                            ..key
                        }
                    } else {
                        key
                    };
                    let mut contexts = Vec::with_capacity(4);
                    if selected_attachment.is_some() && !clipboard_images.is_empty() {
                        contexts.push("Attachments");
                        contexts.push("Chat");
                    } else if history_search.is_some() {
                        contexts.push("HistorySearch");
                    } else if !file_suggestions.is_empty()
                        || !argument_suggestions.is_empty()
                        || !suggestions.is_empty()
                    {
                        contexts.push("Autocomplete");
                        contexts.push("Chat");
                    } else {
                        contexts.push("Chat");
                    }
                    if self
                        .ui
                        .as_ref()
                        .is_some_and(ConversationUi::fullscreen_active)
                    {
                        contexts.push("Scroll");
                    }
                    contexts.push("Global");
                    let key = match self.keybindings.resolve(key, &contexts) {
                        KeyResolution::None => key,
                        KeyResolution::Unbound => {
                            hint = "Keybinding disabled".to_owned();
                            continue;
                        }
                        KeyResolution::ChordStarted => {
                            hint = format!(
                                "Chord {} …",
                                self.keybindings.pending_display().unwrap_or_default()
                            );
                            continue;
                        }
                        KeyResolution::ChordCancelled => {
                            hint = "Keybinding chord cancelled".to_owned();
                            continue;
                        }
                        KeyResolution::Match(action) => match dispatch_binding(action) {
                            BindingDispatch::Key(key) => key,
                            BindingDispatch::Command(command) => {
                                rendered.erase(&mut out)?;
                                print_committed_prompt(&mut out, &command)?;
                                return Ok(Some(PromptRead {
                                    text: command,
                                    permission_mode: mode,
                                    clipboard_images: take_clipboard_images(&mut clipboard_images),
                                }));
                            }
                            BindingDispatch::FullscreenScroll(scroll) => {
                                if let Some(ui) =
                                    self.ui.as_ref().filter(|ui| ui.fullscreen_active())
                                {
                                    ui.fullscreen_scroll(scroll)?;
                                }
                                continue;
                            }
                            BindingDispatch::CopySelection => {
                                let selected = self
                                    .ui
                                    .as_ref()
                                    .filter(|ui| ui.fullscreen_active())
                                    .and_then(ConversationUi::fullscreen_selection_take);
                                hint = match selected {
                                    Some(selected) => match write_clipboard_text(&selected) {
                                        Ok(()) => "Selected transcript text copied".to_owned(),
                                        Err(error) => {
                                            format!("Selection copy failed: {error}")
                                        }
                                    },
                                    None => "No transcript selection to copy".to_owned(),
                                };
                                continue;
                            }
                            BindingDispatch::Redraw => {
                                if let Some(ui) =
                                    self.ui.as_ref().filter(|ui| ui.fullscreen_active())
                                {
                                    ui.invalidate_fullscreen_frame();
                                } else {
                                    rendered.reset_viewport(&mut out)?;
                                }
                                hint = "Redrawn".to_owned();
                                continue;
                            }
                            BindingDispatch::ClearInput => {
                                buffer.clear();
                                cursor_byte = 0;
                                clipboard_images = Arc::new(Vec::new());
                                pasted_texts = Arc::new(HashMap::new());
                                selected_attachment = None;
                                hint = "Input cleared".to_owned();
                                continue;
                            }
                            BindingDispatch::ClearScreen => {
                                if let Some(ui) =
                                    self.ui.as_ref().filter(|ui| ui.fullscreen_active())
                                {
                                    ui.invalidate_fullscreen_frame();
                                } else {
                                    execute!(out, Clear(ClearType::All), cursor::MoveTo(0, 0))?;
                                    rendered = RenderedInput::default();
                                }
                                continue;
                            }
                            BindingDispatch::PasteImage => {
                                let used = clipboard_images
                                    .iter()
                                    .map(|image| image.bytes.len())
                                    .sum::<usize>();
                                if clipboard_images.len() >= MAX_CLIPBOARD_ATTACHMENTS {
                                    hint = format!(
                                        "Clipboard image limit reached ({MAX_CLIPBOARD_ATTACHMENTS})"
                                    );
                                } else if let Some(image) = read_clipboard_image() {
                                    if used.saturating_add(image.bytes.len())
                                        > MAX_CLIPBOARD_ATTACHMENT_BYTES
                                    {
                                        hint = "Clipboard images exceed the 8 MiB total limit"
                                            .to_owned();
                                    } else {
                                        let width = image.width;
                                        let height = image.height;
                                        Arc::make_mut(&mut clipboard_images).push(image);
                                        selected_attachment =
                                            Some(clipboard_images.len().saturating_sub(1));
                                        hint = format!(
                                            "Attached clipboard image {width}×{height} ({}/{MAX_CLIPBOARD_ATTACHMENTS})",
                                            clipboard_images.len()
                                        );
                                    }
                                } else {
                                    hint =
                                        "Clipboard does not contain a supported image".to_owned();
                                }
                                continue;
                            }
                            BindingDispatch::TerminalPanel => {
                                if let Some(ui) =
                                    self.ui.as_ref().filter(|ui| ui.fullscreen_active())
                                {
                                    ui.render_fullscreen_prompt(&[], 1)?;
                                } else {
                                    rendered.erase(&mut out)?;
                                }
                                drop(raw_guard.take());
                                let fullscreen = ActiveFullscreenSuspendGuard::acquire()?;
                                let outcome = terminal_panel();
                                drop(fullscreen);
                                flush_terminal_input_buffer();
                                raw_guard = Some(RawModeGuard::enter()?);
                                rendered = RenderedInput::default();
                                hint = match outcome {
                                    Ok(message) => single_line(&message, 160),
                                    Err(error) => format!(
                                        "Terminal panel failed: {}",
                                        single_line(&format!("{error:#}"), 160)
                                    ),
                                };
                                continue;
                            }
                            BindingDispatch::WorkspaceSearch(kind) => {
                                if let Some(ui) =
                                    self.ui.as_ref().filter(|ui| ui.fullscreen_active())
                                {
                                    ui.render_fullscreen_prompt(&[], 1)?;
                                } else {
                                    rendered.erase(&mut out)?;
                                }
                                drop(raw_guard.take());
                                let outcome = workspace_search(kind);
                                flush_terminal_input_buffer();
                                raw_guard = Some(RawModeGuard::enter()?);
                                rendered = RenderedInput::default();
                                match outcome {
                                    Ok(WorkspaceSearchOutcome::Inserted(value)) => {
                                        let value = sanitize_paste(&value);
                                        if value.is_empty() {
                                            hint = "Workspace search returned an empty path"
                                                .to_owned();
                                            continue;
                                        }
                                        if buffer.len().saturating_add(value.len())
                                            > MAX_INPUT_BYTES
                                        {
                                            hint =
                                                "Workspace path exceeds the input limit".to_owned();
                                            continue;
                                        }
                                        buffer.insert_str(cursor_byte, &value);
                                        cursor_byte += value.len();
                                        canonical_key(KeyCode::Null, KeyModifiers::NONE)
                                    }
                                    Ok(WorkspaceSearchOutcome::Opened(label)) => {
                                        hint = format!("Opened {}", single_line(&label, 120));
                                        continue;
                                    }
                                    Ok(WorkspaceSearchOutcome::Cancelled) => {
                                        hint = "Workspace search cancelled".to_owned();
                                        continue;
                                    }
                                    Err(error) => {
                                        hint = format!(
                                            "Workspace search failed: {}",
                                            single_line(&format!("{error:#}"), 160)
                                        );
                                        continue;
                                    }
                                }
                            }
                            BindingDispatch::Unsupported(action) => {
                                hint = format!("Action {action} is unavailable in this view");
                                continue;
                            }
                        },
                    };
                    if let Some(ui) = self
                        .ui
                        .as_ref()
                        .filter(|ui| ui.fullscreen_active() && ui.fullscreen_has_selection())
                    {
                        let navigation = matches!(
                            key.code,
                            KeyCode::Left
                                | KeyCode::Right
                                | KeyCode::Up
                                | KeyCode::Down
                                | KeyCode::Home
                                | KeyCode::End
                                | KeyCode::PageUp
                                | KeyCode::PageDown
                        );
                        let preserves_selection = navigation
                            && key.modifiers.intersects(
                                KeyModifiers::SHIFT | KeyModifiers::ALT | KeyModifiers::SUPER,
                            );
                        if !preserves_selection {
                            ui.fullscreen_selection_clear();
                        }
                    }
                    if let Some(search) = history_search.as_mut() {
                        match key {
                            KeyEvent {
                                code: KeyCode::Char('r'),
                                modifiers: KeyModifiers::CONTROL,
                                ..
                            } => {
                                if !search.matches.is_empty() {
                                    search.selected = (search.selected + 1) % search.matches.len();
                                }
                            }
                            KeyEvent {
                                code: KeyCode::Char('s'),
                                modifiers: KeyModifiers::CONTROL,
                                ..
                            } => {
                                search.scope = search.scope.next();
                                search.selected = 0;
                                let entries = match search.scope {
                                    HistoryScope::Project => navigation_history.as_slice(),
                                    scope => self.history_for_scope(scope),
                                };
                                search.refresh(entries);
                            }
                            KeyEvent {
                                code: KeyCode::Backspace,
                                ..
                            } if search.query.is_empty() => {
                                buffer.clone_from(&search.original.text);
                                cursor_byte = search.original.cursor_byte.min(buffer.len());
                                pasted_texts = Arc::clone(&search.original.pasted_texts);
                                history_search = None;
                                hint = "History search cancelled".to_owned();
                                continue;
                            }
                            KeyEvent {
                                code: KeyCode::Backspace,
                                ..
                            } => {
                                search.query.pop();
                                search.selected = 0;
                                search.refresh(self.history_for_scope(search.scope));
                            }
                            KeyEvent {
                                code: KeyCode::Char('c'),
                                modifiers: KeyModifiers::CONTROL,
                                ..
                            } => {
                                buffer.clone_from(&search.original.text);
                                cursor_byte = search.original.cursor_byte.min(buffer.len());
                                pasted_texts = Arc::clone(&search.original.pasted_texts);
                                history_search = None;
                                hint = "History search cancelled".to_owned();
                                continue;
                            }
                            KeyEvent {
                                code: KeyCode::Esc | KeyCode::Tab,
                                ..
                            } => {
                                pasted_texts = if search.matches.get(search.selected).is_some() {
                                    Arc::new(HashMap::new())
                                } else {
                                    Arc::clone(&search.original.pasted_texts)
                                };
                                buffer = search.current().to_owned();
                                cursor_byte = buffer.len();
                                history_search = None;
                                hint = "History match accepted".to_owned();
                                continue;
                            }
                            KeyEvent {
                                code: KeyCode::Enter,
                                modifiers: KeyModifiers::NONE,
                                ..
                            } => {
                                let Some(found) = search.matches.get(search.selected) else {
                                    hint = "History search has no executable match".to_owned();
                                    continue;
                                };
                                let text = found.trim_end().to_owned();
                                if text.trim().is_empty() {
                                    hint = "History search has no executable match".to_owned();
                                    continue;
                                }
                                rendered.erase(&mut out)?;
                                self.push_history(text.clone());
                                print_committed_prompt(&mut out, &text)?;
                                return Ok(Some(PromptRead {
                                    text,
                                    permission_mode: mode,
                                    clipboard_images: take_clipboard_images(&mut clipboard_images),
                                }));
                            }
                            KeyEvent {
                                code: KeyCode::Char(character),
                                modifiers,
                                ..
                            } if !modifiers.intersects(
                                KeyModifiers::CONTROL
                                    | KeyModifiers::ALT
                                    | KeyModifiers::SUPER
                                    | KeyModifiers::HYPER,
                            ) && search.query.len().saturating_add(character.len_utf8())
                                <= MAX_HISTORY_SEARCH_QUERY_BYTES =>
                            {
                                search.query.push(character);
                                search.selected = 0;
                                search.refresh(self.history_for_scope(search.scope));
                            }
                            _ => {}
                        }
                        buffer = search.current().to_owned();
                        cursor_byte = buffer.len();
                        hint = search.hint();
                        continue;
                    }
                    let is_yank_key = matches!(
                        key,
                        KeyEvent {
                            code: KeyCode::Char('y'),
                            modifiers: KeyModifiers::CONTROL | KeyModifiers::ALT,
                            ..
                        }
                    );
                    if !is_yank_key {
                        last_yank = None;
                    }
                    hint.clear();
                    match key {
                        KeyEvent {
                            code: KeyCode::Left,
                            modifiers: KeyModifiers::NONE,
                            ..
                        } if selected_attachment.is_some() && !clipboard_images.is_empty() => {
                            let selected = selected_attachment.unwrap_or_default();
                            selected_attachment = Some(if selected == 0 {
                                clipboard_images.len() - 1
                            } else {
                                selected - 1
                            });
                        }
                        KeyEvent {
                            code: KeyCode::Right,
                            modifiers: KeyModifiers::NONE,
                            ..
                        } if selected_attachment.is_some() && !clipboard_images.is_empty() => {
                            selected_attachment = Some(
                                (selected_attachment.unwrap_or_default() + 1)
                                    % clipboard_images.len(),
                            );
                        }
                        KeyEvent {
                            code: KeyCode::Backspace | KeyCode::Delete,
                            modifiers: KeyModifiers::NONE,
                            ..
                        } if selected_attachment.is_some() && !clipboard_images.is_empty() => {
                            let selected = selected_attachment
                                .unwrap_or_default()
                                .min(clipboard_images.len() - 1);
                            Arc::make_mut(&mut clipboard_images).remove(selected);
                            selected_attachment = if clipboard_images.is_empty() {
                                None
                            } else {
                                Some(selected.min(clipboard_images.len() - 1))
                            };
                            hint = "Removed image attachment".to_owned();
                        }
                        KeyEvent {
                            code: KeyCode::Down | KeyCode::Esc,
                            modifiers: KeyModifiers::NONE,
                            ..
                        } if selected_attachment.is_some() => {
                            selected_attachment = None;
                            hint = "Attachment navigation closed".to_owned();
                        }
                        KeyEvent {
                            code: KeyCode::Up,
                            modifiers: KeyModifiers::NONE,
                            ..
                        }
                        | KeyEvent {
                            code: KeyCode::Char('p'),
                            modifiers: KeyModifiers::CONTROL,
                            ..
                        } if !file_suggestions.is_empty() => {
                            selected_file_suggestion = if selected_file_suggestion == 0 {
                                file_suggestions.len() - 1
                            } else {
                                selected_file_suggestion - 1
                            };
                        }
                        KeyEvent {
                            code: KeyCode::Down,
                            modifiers: KeyModifiers::NONE,
                            ..
                        }
                        | KeyEvent {
                            code: KeyCode::Char('n'),
                            modifiers: KeyModifiers::CONTROL,
                            ..
                        } if !file_suggestions.is_empty() => {
                            selected_file_suggestion =
                                (selected_file_suggestion + 1) % file_suggestions.len();
                        }
                        KeyEvent {
                            code: KeyCode::Tab,
                            modifiers: KeyModifiers::NONE,
                            ..
                        } if !file_suggestions.is_empty() => {
                            let token = file_token.as_ref().expect("file suggestions have a token");
                            let exact_file = files
                                .iter()
                                .any(|file| !file.is_dir && file.display_path == token.query);
                            let common = common_file_prefix(&file_suggestions);
                            if exact_file {
                                accepted_file_reference = true;
                                dismissed_file_suggestions_for =
                                    Some((buffer.clone(), cursor_byte));
                                hint = "File reference inserted".to_owned();
                            } else if file_suggestions.len() > 1 && common.len() > token.query.len()
                            {
                                cursor_byte = replace_file_token(
                                    &mut buffer,
                                    cursor_byte,
                                    token,
                                    &common,
                                    false,
                                    true,
                                );
                                hint = "Completed common file prefix".to_owned();
                            } else {
                                let suggestion = file_suggestions[selected_file_suggestion];
                                cursor_byte = replace_file_token(
                                    &mut buffer,
                                    cursor_byte,
                                    token,
                                    &suggestion.display_path,
                                    suggestion.is_dir,
                                    false,
                                );
                                if !suggestion.is_dir {
                                    accepted_file_reference = true;
                                    dismissed_file_suggestions_for =
                                        Some((buffer.clone(), cursor_byte));
                                }
                                hint = "File reference inserted".to_owned();
                            }
                        }
                        KeyEvent {
                            code: KeyCode::Enter,
                            modifiers: KeyModifiers::NONE,
                            ..
                        } if !file_suggestions.is_empty() => {
                            let token = file_token.as_ref().expect("file suggestions have a token");
                            if files
                                .iter()
                                .any(|file| !file.is_dir && file.display_path == token.query)
                            {
                                accepted_file_reference = true;
                                dismissed_file_suggestions_for =
                                    Some((buffer.clone(), cursor_byte));
                            } else {
                                let suggestion = file_suggestions[selected_file_suggestion];
                                cursor_byte = replace_file_token(
                                    &mut buffer,
                                    cursor_byte,
                                    token,
                                    &suggestion.display_path,
                                    suggestion.is_dir,
                                    false,
                                );
                                if !suggestion.is_dir {
                                    accepted_file_reference = true;
                                    dismissed_file_suggestions_for =
                                        Some((buffer.clone(), cursor_byte));
                                }
                            }
                            hint = "File reference inserted".to_owned();
                        }
                        KeyEvent {
                            code: KeyCode::Esc, ..
                        } if !file_suggestions.is_empty() => {
                            dismissed_file_suggestions_for = Some((buffer.clone(), cursor_byte));
                            hint = "File suggestions dismissed".to_owned();
                        }
                        KeyEvent {
                            code: KeyCode::Up,
                            modifiers: KeyModifiers::NONE,
                            ..
                        }
                        | KeyEvent {
                            code: KeyCode::Char('p'),
                            modifiers: KeyModifiers::CONTROL,
                            ..
                        } if !argument_suggestions.is_empty() => {
                            selected_argument_suggestion = if selected_argument_suggestion == 0 {
                                argument_suggestions.len() - 1
                            } else {
                                selected_argument_suggestion - 1
                            };
                        }
                        KeyEvent {
                            code: KeyCode::Down,
                            modifiers: KeyModifiers::NONE,
                            ..
                        }
                        | KeyEvent {
                            code: KeyCode::Char('n'),
                            modifiers: KeyModifiers::CONTROL,
                            ..
                        } if !argument_suggestions.is_empty() => {
                            selected_argument_suggestion =
                                (selected_argument_suggestion + 1) % argument_suggestions.len();
                        }
                        KeyEvent {
                            code: KeyCode::Tab,
                            modifiers: KeyModifiers::NONE,
                            ..
                        } if !argument_suggestions.is_empty() => {
                            let token = argument_token
                                .as_ref()
                                .expect("argument suggestions have a token");
                            let selected = argument_suggestions[selected_argument_suggestion];
                            buffer.replace_range(token.start..token.end, selected);
                            cursor_byte = token.start.saturating_add(selected.len());
                            hint = "Command argument inserted".to_owned();
                        }
                        KeyEvent {
                            code: KeyCode::Enter,
                            modifiers: KeyModifiers::NONE,
                            ..
                        } if !argument_suggestions.is_empty()
                            && argument_token.as_ref().is_some_and(|token| {
                                token.query != *argument_suggestions[selected_argument_suggestion]
                            }) =>
                        {
                            let token = argument_token
                                .as_ref()
                                .expect("argument suggestions have a token");
                            let selected = argument_suggestions[selected_argument_suggestion];
                            buffer.replace_range(token.start..token.end, selected);
                            cursor_byte = token.start.saturating_add(selected.len());
                            hint = "Command argument inserted".to_owned();
                        }
                        KeyEvent {
                            code: KeyCode::Esc, ..
                        } if !argument_suggestions.is_empty() => {
                            dismissed_argument_suggestions_for =
                                Some((buffer.clone(), cursor_byte));
                            hint = "Argument suggestions dismissed".to_owned();
                        }
                        KeyEvent {
                            code: KeyCode::Up,
                            modifiers: KeyModifiers::NONE,
                            ..
                        }
                        | KeyEvent {
                            code: KeyCode::Char('p'),
                            modifiers: KeyModifiers::CONTROL,
                            ..
                        } if !suggestions.is_empty() => {
                            selected_suggestion = if selected_suggestion == 0 {
                                suggestions.len() - 1
                            } else {
                                selected_suggestion - 1
                            };
                        }
                        KeyEvent {
                            code: KeyCode::Down,
                            modifiers: KeyModifiers::NONE,
                            ..
                        }
                        | KeyEvent {
                            code: KeyCode::Char('n'),
                            modifiers: KeyModifiers::CONTROL,
                            ..
                        } if !suggestions.is_empty() => {
                            selected_suggestion = (selected_suggestion + 1) % suggestions.len();
                        }
                        KeyEvent {
                            code: KeyCode::Tab,
                            modifiers: KeyModifiers::NONE,
                            ..
                        } if !suggestions.is_empty() => {
                            let suggestion = suggestions[selected_suggestion];
                            buffer = format!("/{} ", suggestion.name);
                            cursor_byte = buffer.len();
                        }
                        KeyEvent {
                            code: KeyCode::Esc, ..
                        } if !suggestions.is_empty() => {
                            dismissed_suggestions_for = Some(buffer.clone());
                            hint = "Suggestions dismissed".to_owned();
                        }
                        KeyEvent {
                            code: KeyCode::Tab | KeyCode::Right,
                            modifiers: KeyModifiers::NONE,
                            ..
                        } if mid_command_completion.is_some() => {
                            let completion = mid_command_completion
                                .as_ref()
                                .expect("mid-input completion was checked");
                            buffer.replace_range(
                                completion.command_start..completion.command_end,
                                &completion.name,
                            );
                            cursor_byte = completion.command_start + completion.name.len();
                            hint = format!("Completed /{}", completion.name);
                        }
                        KeyEvent {
                            code: KeyCode::Tab,
                            modifiers: KeyModifiers::NONE,
                            ..
                        } if buffer.starts_with('!') => {
                            if let Some(completed) = self
                                .history
                                .iter()
                                .rev()
                                .find(|entry| entry.starts_with(&buffer) && *entry != &buffer)
                            {
                                buffer.clone_from(completed);
                                cursor_byte = buffer.len();
                                hint = "Completed from shell history".to_owned();
                            }
                        }
                        KeyEvent {
                            code: KeyCode::Tab | KeyCode::Right,
                            modifiers: KeyModifiers::NONE,
                            ..
                        } if buffer.is_empty()
                            && clipboard_images.is_empty()
                            && suggestions.is_empty()
                            && file_suggestions.is_empty()
                            && argument_suggestions.is_empty()
                            && live_prompt_suggestion.is_some() =>
                        {
                            buffer = live_prompt_suggestion
                                .take()
                                .expect("visible prompt suggestion was checked");
                            cursor_byte = buffer.len();
                            prompt_suggestion_activity();
                            hint = "Prompt suggestion accepted; Enter to send".to_owned();
                        }
                        KeyEvent {
                            code: KeyCode::Enter,
                            modifiers,
                            ..
                        } if modifiers.intersects(KeyModifiers::SHIFT | KeyModifiers::ALT) => {
                            if buffer.len() < MAX_INPUT_BYTES {
                                buffer.insert(cursor_byte, '\n');
                                cursor_byte += 1;
                            } else {
                                hint = "Input limit reached".to_owned();
                            }
                        }
                        KeyEvent {
                            code: KeyCode::Enter,
                            modifiers: KeyModifiers::NONE,
                            ..
                        } if buffer[..cursor_byte].ends_with('\\') => {
                            buffer.remove(cursor_byte - 1);
                            cursor_byte -= 1;
                            buffer.insert(cursor_byte, '\n');
                            cursor_byte += 1;
                        }
                        KeyEvent {
                            code: KeyCode::Enter,
                            ..
                        } => {
                            if buffer.is_empty()
                                && clipboard_images.is_empty()
                                && suggestions.is_empty()
                                && file_suggestions.is_empty()
                                && argument_suggestions.is_empty()
                            {
                                if let Some(suggestion) = live_prompt_suggestion.take() {
                                    buffer = suggestion;
                                    cursor_byte = buffer.len();
                                    prompt_suggestion_activity();
                                }
                            }
                            let execute_suggestion = if suggestions.is_empty() {
                                false
                            } else {
                                let suggestion = suggestions[selected_suggestion];
                                buffer = format!("/{} ", suggestion.name);
                                cursor_byte = buffer.len();
                                suggestion.execute_on_enter
                            };
                            if suggestions.is_empty() || execute_suggestion {
                                let collapsed_display = buffer.trim_end().to_owned();
                                let text = expand_pasted_text_refs(
                                    collapsed_display.as_str(),
                                    &pasted_texts,
                                );
                                if text.len() > MAX_INPUT_BYTES {
                                    hint = "Expanded input exceeds the input limit; shorten the prompt"
                                        .to_owned();
                                    continue;
                                }
                                if text.trim().is_empty() && clipboard_images.is_empty() {
                                    hint = "Type a message or / for commands".to_owned();
                                } else {
                                    rendered.erase(&mut out)?;
                                    if !text.trim().is_empty() {
                                        self.push_history(text.clone());
                                    }
                                    let display = if text.trim().is_empty() {
                                        format!(
                                            "[{} image attachment{}]",
                                            clipboard_images.len(),
                                            if clipboard_images.len() == 1 { "" } else { "s" }
                                        )
                                    } else {
                                        collapsed_display
                                    };
                                    print_committed_prompt(&mut out, &display)?;
                                    return Ok(Some(PromptRead {
                                        text,
                                        permission_mode: mode,
                                        clipboard_images: take_clipboard_images(
                                            &mut clipboard_images,
                                        ),
                                    }));
                                }
                            }
                        }
                        KeyEvent {
                            code: KeyCode::BackTab,
                            ..
                        }
                        | KeyEvent {
                            code: KeyCode::Tab,
                            modifiers: KeyModifiers::SHIFT,
                            ..
                        } => match cycle_permission_mode() {
                            Ok(actual) => {
                                mode = actual;
                                hint = format!("{} mode", mode_label(mode));
                            }
                            Err(error) => hint = format!("Mode unchanged: {error:#}"),
                        },
                        KeyEvent {
                            code: KeyCode::Char('j'),
                            modifiers: KeyModifiers::CONTROL,
                            ..
                        } => {
                            if buffer.len() < MAX_INPUT_BYTES {
                                buffer.insert(cursor_byte, '\n');
                                cursor_byte += 1;
                            } else {
                                hint = "Input limit reached".to_owned();
                            }
                        }
                        KeyEvent {
                            code: KeyCode::Char('c'),
                            modifiers: KeyModifiers::CONTROL,
                            ..
                        } => {
                            if !buffer.is_empty() || !clipboard_images.is_empty() {
                                last_exit_press = None;
                                buffer.clear();
                                clipboard_images = Arc::new(Vec::new());
                                pasted_texts = Arc::new(HashMap::new());
                                selected_attachment = None;
                                cursor_byte = 0;
                                hint = "Input cleared".to_owned();
                            } else {
                                if last_exit_press.is_some_and(|(key, time)| {
                                    key == KeyCode::Char('c')
                                        && time.elapsed() <= DOUBLE_PRESS_TIMEOUT
                                }) {
                                    rendered.erase(&mut out)?;
                                    return Ok(None);
                                }
                                last_exit_press = Some((KeyCode::Char('c'), Instant::now()));
                                hint = "Press Ctrl-C again to exit".to_owned();
                            }
                        }
                        KeyEvent {
                            code: KeyCode::Char('d'),
                            modifiers: KeyModifiers::CONTROL,
                            ..
                        } if buffer.is_empty() && clipboard_images.is_empty() => {
                            if last_exit_press.is_some_and(|(key, time)| {
                                key == KeyCode::Char('d') && time.elapsed() <= DOUBLE_PRESS_TIMEOUT
                            }) {
                                rendered.erase(&mut out)?;
                                return Ok(None);
                            }
                            last_exit_press = Some((KeyCode::Char('d'), Instant::now()));
                            hint = "Press Ctrl-D again to exit".to_owned();
                        }
                        KeyEvent {
                            code: KeyCode::Esc, ..
                        } if buffer == "!" => {
                            buffer.clear();
                            cursor_byte = 0;
                            hint = "Shell mode cancelled".to_owned();
                        }
                        KeyEvent {
                            code: KeyCode::Esc, ..
                        } => {
                            if !buffer.is_empty() || !clipboard_images.is_empty() {
                                if last_escape_press
                                    .is_some_and(|time| time.elapsed() <= DOUBLE_PRESS_TIMEOUT)
                                {
                                    if !buffer.trim().is_empty() {
                                        self.push_history(buffer.clone());
                                    }
                                    buffer.clear();
                                    clipboard_images = Arc::new(Vec::new());
                                    pasted_texts = Arc::new(HashMap::new());
                                    selected_attachment = None;
                                    cursor_byte = 0;
                                    last_escape_press = None;
                                    hint = "Input cleared and saved to history".to_owned();
                                } else {
                                    last_escape_press = Some(Instant::now());
                                    hint = "Press Esc again to clear input".to_owned();
                                }
                            } else {
                                if last_escape_press
                                    .is_some_and(|time| time.elapsed() <= DOUBLE_PRESS_TIMEOUT)
                                {
                                    last_escape_press = None;
                                    rendered.erase(&mut out)?;
                                    drop(raw_guard.take());
                                    let selected = rewind_picker();
                                    raw_guard = Some(RawModeGuard::enter()?);
                                    rendered = RenderedInput::default();
                                    match selected? {
                                        ModelPickerOutcome::Selected(target) => {
                                            return Ok(Some(PromptRead {
                                                text: format!("/rewind {target}"),
                                                permission_mode: mode,
                                                clipboard_images: Vec::new(),
                                            }));
                                        }
                                        ModelPickerOutcome::Cancelled => {
                                            hint =
                                                "Rewind cancelled or no prior messages".to_owned()
                                        }
                                    }
                                } else {
                                    last_escape_press = Some(Instant::now());
                                    hint = "Press Esc again to rewind".to_owned();
                                }
                            }
                        }
                        KeyEvent {
                            code: KeyCode::Char('_' | '-'),
                            modifiers,
                            ..
                        } if modifiers.contains(KeyModifiers::CONTROL) => {
                            if let Some(vim) = self.vim.as_mut() {
                                if vim.undo_current(&mut buffer, &mut cursor_byte) {
                                    restored_undo = true;
                                    hint = "Undid last Vim edit".to_owned();
                                } else {
                                    hint = "Nothing to undo".to_owned();
                                }
                            } else if let Some(snapshot) = undo_stack.pop() {
                                buffer = snapshot.text;
                                cursor_byte = snapshot.cursor_byte.min(buffer.len());
                                clipboard_images = snapshot.clipboard_images;
                                pasted_texts = snapshot.pasted_texts;
                                selected_attachment = None;
                                restored_undo = true;
                                hint = "Undid last edit".to_owned();
                            } else {
                                hint = "Nothing to undo".to_owned();
                            }
                        }
                        KeyEvent {
                            code: KeyCode::Char('s'),
                            modifiers: KeyModifiers::CONTROL,
                            ..
                        } => {
                            if buffer.is_empty() && clipboard_images.is_empty() {
                                if let Some(snapshot) = self.stashed_prompt.take() {
                                    buffer = snapshot.text;
                                    cursor_byte = snapshot.cursor_byte.min(buffer.len());
                                    clipboard_images = snapshot.clipboard_images;
                                    pasted_texts = snapshot.pasted_texts;
                                    selected_attachment = None;
                                    hint = "Restored stashed prompt".to_owned();
                                } else {
                                    hint = "No stashed prompt".to_owned();
                                }
                            } else {
                                self.stashed_prompt = Some(EditorSnapshot {
                                    text: std::mem::take(&mut buffer),
                                    cursor_byte,
                                    clipboard_images: std::mem::take(&mut clipboard_images),
                                    pasted_texts: std::mem::take(&mut pasted_texts),
                                });
                                cursor_byte = 0;
                                selected_attachment = None;
                                hint = "Prompt stashed; Ctrl-S restores it".to_owned();
                            }
                        }
                        KeyEvent {
                            code: KeyCode::Char('r'),
                            modifiers: KeyModifiers::CONTROL,
                            ..
                        } => {
                            let search = HistorySearch::new(
                                self.history_for_scope(HistoryScope::Session),
                                HistoryScope::Session,
                                buffer.clone(),
                                cursor_byte,
                                Arc::clone(&pasted_texts),
                            );
                            pasted_texts = Arc::new(HashMap::new());
                            buffer = search.current().to_owned();
                            cursor_byte = buffer.len();
                            hint = search.hint();
                            history_search = Some(search);
                        }
                        KeyEvent {
                            code: KeyCode::Char('p'),
                            modifiers: KeyModifiers::ALT,
                            ..
                        } => {
                            if let Some(ui) = self.ui.as_ref().filter(|ui| ui.fullscreen_active()) {
                                ui.render_fullscreen_prompt(&[], 1)?;
                            } else {
                                rendered.erase(&mut out)?;
                            }
                            drop(raw_guard.take());
                            let outcome = model_picker();
                            raw_guard = Some(RawModeGuard::enter()?);
                            rendered = RenderedInput::default();
                            match outcome? {
                                ModelPickerOutcome::Selected(model) => {
                                    hint = format!("Model set to {}", single_line(&model, 80));
                                }
                                ModelPickerOutcome::Cancelled => {
                                    hint = "Model selection cancelled".to_owned();
                                }
                            }
                        }
                        KeyEvent {
                            code: KeyCode::Char('t'),
                            modifiers: KeyModifiers::CONTROL,
                            ..
                        } => {
                            show_todos = !show_todos;
                            hint = if show_todos {
                                if live_tasks.is_empty() {
                                    "Todo list is empty · Ctrl-T to close".to_owned()
                                } else {
                                    "Tasks · Ctrl-T to close".to_owned()
                                }
                            } else {
                                "Todo list hidden".to_owned()
                            };
                        }
                        KeyEvent {
                            code: KeyCode::Char('o'),
                            modifiers: KeyModifiers::CONTROL,
                            ..
                        } => {
                            let fullscreen_ui = self
                                .ui
                                .as_ref()
                                .filter(|ui| ui.fullscreen_active())
                                .cloned();
                            if let Some(ui) = &fullscreen_ui {
                                ui.set_tui_mode(TuiMode::Default)?;
                            } else {
                                rendered.erase(&mut out)?;
                            }
                            drop(raw_guard.take());
                            let outcome = transcript_viewer();
                            raw_guard = Some(RawModeGuard::enter()?);
                            if let Some(ui) = &fullscreen_ui {
                                ui.set_tui_mode(TuiMode::Fullscreen)?;
                            }
                            rendered = RenderedInput::default();
                            match outcome {
                                Ok(()) => hint = "Returned from transcript".to_owned(),
                                Err(error) => hint = format!("Transcript unavailable: {error:#}"),
                            }
                        }
                        KeyEvent {
                            code: KeyCode::Char('g'),
                            modifiers: KeyModifiers::CONTROL,
                            ..
                        } => open_external_editor = true,
                        KeyEvent {
                            code: KeyCode::Char('a'),
                            modifiers: KeyModifiers::CONTROL,
                            ..
                        } => cursor_byte = line_start(&buffer, cursor_byte),
                        KeyEvent {
                            code: KeyCode::Char('e'),
                            modifiers: KeyModifiers::CONTROL,
                            ..
                        } => cursor_byte = line_end(&buffer, cursor_byte),
                        KeyEvent {
                            code: KeyCode::Char('b'),
                            modifiers: KeyModifiers::CONTROL,
                            ..
                        } => cursor_byte = previous_boundary(&buffer, cursor_byte),
                        KeyEvent {
                            code: KeyCode::Char('f'),
                            modifiers: KeyModifiers::CONTROL,
                            ..
                        } => cursor_byte = next_boundary(&buffer, cursor_byte),
                        KeyEvent {
                            code: KeyCode::Char('b') | KeyCode::Left,
                            modifiers: KeyModifiers::ALT,
                            ..
                        } => cursor_byte = previous_word_boundary(&buffer, cursor_byte),
                        KeyEvent {
                            code: KeyCode::Char('f') | KeyCode::Right,
                            modifiers: KeyModifiers::ALT,
                            ..
                        } => cursor_byte = next_word_boundary(&buffer, cursor_byte),
                        KeyEvent {
                            code: KeyCode::Left,
                            ..
                        } => cursor_byte = previous_boundary(&buffer, cursor_byte),
                        KeyEvent {
                            code: KeyCode::Right,
                            ..
                        } => cursor_byte = next_boundary(&buffer, cursor_byte),
                        KeyEvent {
                            code: KeyCode::Home,
                            ..
                        } => cursor_byte = line_start(&buffer, cursor_byte),
                        KeyEvent {
                            code: KeyCode::End, ..
                        } => cursor_byte = line_end(&buffer, cursor_byte),
                        KeyEvent {
                            code: KeyCode::Backspace,
                            modifiers,
                            ..
                        } if modifiers.intersects(KeyModifiers::ALT | KeyModifiers::CONTROL)
                            && cursor_byte > 0 =>
                        {
                            let previous = previous_word_boundary(&buffer, cursor_byte);
                            push_kill(&mut kill_ring, buffer[previous..cursor_byte].to_owned());
                            buffer.drain(previous..cursor_byte);
                            cursor_byte = previous;
                        }
                        KeyEvent {
                            code: KeyCode::Char('w'),
                            modifiers: KeyModifiers::CONTROL,
                            ..
                        } if cursor_byte > 0 => {
                            let previous = previous_word_boundary(&buffer, cursor_byte);
                            push_kill(&mut kill_ring, buffer[previous..cursor_byte].to_owned());
                            buffer.drain(previous..cursor_byte);
                            cursor_byte = previous;
                        }
                        KeyEvent {
                            code: KeyCode::Char('u'),
                            modifiers: KeyModifiers::CONTROL,
                            ..
                        } if cursor_byte > 0 => {
                            let start = line_start(&buffer, cursor_byte);
                            let start = if start == cursor_byte && start > 0 {
                                start - 1
                            } else {
                                start
                            };
                            push_kill(&mut kill_ring, buffer[start..cursor_byte].to_owned());
                            buffer.drain(start..cursor_byte);
                            cursor_byte = start;
                            hint = "Ctrl+Y to paste deleted text".to_owned();
                        }
                        KeyEvent {
                            code: KeyCode::Char('k'),
                            modifiers: KeyModifiers::CONTROL,
                            ..
                        } if cursor_byte < buffer.len() => {
                            let mut end = line_end(&buffer, cursor_byte);
                            if end == cursor_byte && buffer.as_bytes().get(end) == Some(&b'\n') {
                                end += 1;
                            }
                            push_kill(&mut kill_ring, buffer[cursor_byte..end].to_owned());
                            buffer.drain(cursor_byte..end);
                        }
                        KeyEvent {
                            code: KeyCode::Char('y'),
                            modifiers: KeyModifiers::CONTROL,
                            ..
                        } if !kill_ring.is_empty() => {
                            let killed = &kill_ring[0];
                            if buffer.len().saturating_add(killed.len()) <= MAX_INPUT_BYTES {
                                let start = cursor_byte;
                                buffer.insert_str(cursor_byte, killed);
                                cursor_byte += killed.len();
                                last_yank = Some((start, killed.len(), 0));
                            } else {
                                hint = "Input limit reached".to_owned();
                            }
                        }
                        KeyEvent {
                            code: KeyCode::Char('y'),
                            modifiers: KeyModifiers::ALT,
                            ..
                        } if kill_ring.len() > 1 && last_yank.is_some() => {
                            let (start, length, index) = last_yank.expect("guarded above");
                            let next_index = (index + 1) % kill_ring.len();
                            let killed = &kill_ring[next_index];
                            let next_len = buffer
                                .len()
                                .saturating_sub(length)
                                .saturating_add(killed.len());
                            if next_len <= MAX_INPUT_BYTES
                                && start.saturating_add(length) <= buffer.len()
                            {
                                buffer.replace_range(start..start + length, killed);
                                cursor_byte = start + killed.len();
                                last_yank = Some((start, killed.len(), next_index));
                            }
                        }
                        KeyEvent {
                            code: KeyCode::Backspace,
                            modifiers: KeyModifiers::NONE,
                            ..
                        } if buffer.is_empty() && !clipboard_images.is_empty() => {
                            Arc::make_mut(&mut clipboard_images).pop();
                            hint = "Removed the last image attachment".to_owned();
                        }
                        KeyEvent {
                            code: KeyCode::Char('h'),
                            modifiers: KeyModifiers::CONTROL,
                            ..
                        }
                        | KeyEvent {
                            code: KeyCode::Backspace,
                            ..
                        } if cursor_byte > 0 => {
                            let previous = previous_boundary(&buffer, cursor_byte);
                            buffer.drain(previous..cursor_byte);
                            cursor_byte = previous;
                        }
                        KeyEvent {
                            code: KeyCode::Char('d') | KeyCode::Delete,
                            modifiers: KeyModifiers::ALT,
                            ..
                        } if cursor_byte < buffer.len() => {
                            let next = next_word_boundary(&buffer, cursor_byte);
                            push_kill(&mut kill_ring, buffer[cursor_byte..next].to_owned());
                            buffer.drain(cursor_byte..next);
                        }
                        KeyEvent {
                            code: KeyCode::Delete,
                            ..
                        }
                        | KeyEvent {
                            code: KeyCode::Char('d'),
                            modifiers: KeyModifiers::CONTROL,
                            ..
                        } if cursor_byte < buffer.len() => {
                            let next = next_boundary(&buffer, cursor_byte);
                            buffer.drain(cursor_byte..next);
                        }
                        KeyEvent {
                            code: KeyCode::Up,
                            modifiers: KeyModifiers::NONE,
                            ..
                        }
                        | KeyEvent {
                            code: KeyCode::Char('p'),
                            modifiers: KeyModifiers::CONTROL,
                            ..
                        } => {
                            if let Some(target) = move_visual_vertical(
                                &buffer,
                                cursor_byte,
                                -1,
                                composer_text_width(),
                            ) {
                                cursor_byte = target;
                            } else if !navigation_history.is_empty() {
                                if history_index == navigation_history.len() {
                                    draft.clone_from(&buffer);
                                }
                                history_index = history_index.saturating_sub(1);
                                buffer.clone_from(&navigation_history[history_index]);
                                cursor_byte = 0;
                            }
                        }
                        KeyEvent {
                            code: KeyCode::Down,
                            modifiers: KeyModifiers::NONE,
                            ..
                        }
                        | KeyEvent {
                            code: KeyCode::Char('n'),
                            modifiers: KeyModifiers::CONTROL,
                            ..
                        } if history_index < navigation_history.len() => {
                            if let Some(target) =
                                move_visual_vertical(&buffer, cursor_byte, 1, composer_text_width())
                            {
                                cursor_byte = target;
                            } else {
                                history_index += 1;
                                if history_index == navigation_history.len() {
                                    buffer.clone_from(&draft);
                                } else {
                                    buffer.clone_from(&navigation_history[history_index]);
                                }
                                cursor_byte = buffer.len();
                            }
                        }
                        KeyEvent {
                            code: KeyCode::Down,
                            modifiers: KeyModifiers::NONE,
                            ..
                        }
                        | KeyEvent {
                            code: KeyCode::Char('n'),
                            modifiers: KeyModifiers::CONTROL,
                            ..
                        } => {
                            if let Some(target) =
                                move_visual_vertical(&buffer, cursor_byte, 1, composer_text_width())
                            {
                                cursor_byte = target;
                            }
                        }
                        KeyEvent {
                            code: KeyCode::Char('l'),
                            modifiers: KeyModifiers::CONTROL,
                            ..
                        } => {
                            if let Some(ui) = self.ui.as_ref().filter(|ui| ui.fullscreen_active()) {
                                ui.invalidate_fullscreen_frame();
                            } else {
                                execute!(out, Clear(ClearType::All), cursor::MoveTo(0, 0))?;
                                rendered = RenderedInput::default();
                            }
                        }
                        KeyEvent {
                            code: KeyCode::Char(character),
                            modifiers,
                            ..
                        } if !modifiers.intersects(
                            KeyModifiers::CONTROL
                                | KeyModifiers::ALT
                                | KeyModifiers::SUPER
                                | KeyModifiers::HYPER,
                        ) =>
                        {
                            if buffer.len().saturating_add(character.len_utf8()) <= MAX_INPUT_BYTES
                            {
                                buffer.insert(cursor_byte, character);
                                cursor_byte += character.len_utf8();
                            } else {
                                hint = "Input limit reached".to_owned();
                            }
                        }
                        _ => {}
                    }
                }
                Event::Paste(text) => {
                    let mut text = sanitize_paste(&text);
                    let original_len = text.len();
                    let used = expand_pasted_text_refs(&buffer, &pasted_texts).len();
                    let available = MAX_INPUT_BYTES.saturating_sub(used);
                    let mut end = available.min(text.len());
                    while !text.is_char_boundary(end) {
                        end = end.saturating_sub(1);
                    }
                    text.truncate(end);
                    let visible_paste_lines = terminal::size()
                        .map_or(2, |(_, rows)| usize::from(rows).saturating_sub(10).min(2));
                    let collapse = text.len() > PASTE_COLLAPSE_THRESHOLD
                        || text.matches('\n').count() > visible_paste_lines;
                    let paste_id = next_paste_id;
                    let inserted = if collapse {
                        pasted_text_placeholder(paste_id, &text)
                    } else {
                        text.clone()
                    };
                    if let Some(vim) = self.vim.as_mut() {
                        let outcome = vim.handle_event(
                            &mut buffer,
                            &mut cursor_byte,
                            VimEvent::key(VimKey::Text(inserted.clone())),
                        );
                        if outcome.action == Some(VimAction::LimitReached) {
                            hint = "Paste exceeds the Vim input limit".to_owned();
                            continue;
                        }
                        if outcome.handled {
                            if collapse {
                                Arc::make_mut(&mut pasted_texts).insert(paste_id, text);
                                next_paste_id = next_paste_id.saturating_add(1);
                                hint = "Large paste collapsed; it will expand on submit".to_owned();
                            }
                            continue;
                        }
                    }
                    buffer.insert_str(cursor_byte, &inserted);
                    cursor_byte += inserted.len();
                    if collapse {
                        Arc::make_mut(&mut pasted_texts).insert(paste_id, text);
                        next_paste_id = next_paste_id.saturating_add(1);
                        hint = if end < original_len {
                            "Large paste collapsed and truncated at the input limit".to_owned()
                        } else {
                            "Large paste collapsed; it will expand on submit".to_owned()
                        };
                    } else if end < original_len {
                        hint = "Paste truncated at the input limit".to_owned();
                    }
                }
                // Clear only the owned composer rows. Clearing the whole screen
                // makes a resize destroy the visible conversation and is
                // especially hostile when the terminal has no native scrollback.
                Event::Resize(_, _) => rendered.reset_viewport(&mut out)?,
                _ => {}
            }
            if open_external_editor {
                let fullscreen_ui = self
                    .ui
                    .as_ref()
                    .filter(|ui| ui.fullscreen_active())
                    .cloned();
                if let Some(ui) = &fullscreen_ui {
                    ui.set_tui_mode(TuiMode::Default)?;
                } else {
                    rendered.erase(&mut out)?;
                }
                drop(raw_guard.take());
                let edited =
                    edit_prompt_externally(&expand_pasted_text_refs(&buffer, &pasted_texts));
                flush_terminal_input_buffer();
                raw_guard = Some(RawModeGuard::enter()?);
                if let Some(ui) = &fullscreen_ui {
                    ui.set_tui_mode(TuiMode::Fullscreen)?;
                }
                rendered = RenderedInput::default();
                match edited {
                    Ok(text) => {
                        buffer = text;
                        pasted_texts = Arc::new(HashMap::new());
                        cursor_byte = buffer.len();
                        hint = "External editor changes loaded".to_owned();
                    }
                    Err(error) => {
                        hint = format!("External editor failed: {error:#}");
                    }
                }
            }
            prune_pasted_texts(&buffer, &mut pasted_texts);
            let attachments_changed = !Arc::ptr_eq(&clipboard_images, &previous_clipboard_images)
                || !Arc::ptr_eq(&pasted_texts, &previous_pasted_texts);
            if buffer != previous_buffer
                || cursor_byte != previous_cursor_byte
                || attachments_changed
            {
                if buffer != previous_buffer {
                    if let Some(vim) = self.vim.as_mut() {
                        vim.reset_buffer();
                    }
                }
                if (buffer != previous_buffer || attachments_changed) && !restored_undo {
                    if undo_stack.last().is_none_or(|snapshot| {
                        snapshot.text != previous_buffer
                            || snapshot.cursor_byte != previous_cursor_byte
                            || !Arc::ptr_eq(&snapshot.clipboard_images, &previous_clipboard_images)
                            || !Arc::ptr_eq(&snapshot.pasted_texts, &previous_pasted_texts)
                    }) {
                        undo_stack.push(EditorSnapshot {
                            text: previous_buffer.clone(),
                            cursor_byte: previous_cursor_byte,
                            clipboard_images: previous_clipboard_images,
                            pasted_texts: previous_pasted_texts,
                        });
                    }
                    if undo_stack.len() > 50 {
                        undo_stack.remove(0);
                    }
                }
                dismissed_suggestions_for = None;
                if !accepted_file_reference {
                    dismissed_file_suggestions_for = None;
                }
                dismissed_argument_suggestions_for = None;
                if buffer != previous_buffer {
                    // Filtering establishes a new ranked list. Focus its best
                    // match; preserve an explicit keyboard selection only
                    // while the query itself is unchanged.
                    selected_suggestion = 0;
                    selected_file_suggestion = 0;
                    selected_argument_suggestion = 0;
                } else {
                    let updated_suggestions = command_matches(&buffer, commands);
                    selected_suggestion = previous_selected_name
                        .as_deref()
                        .and_then(|name| {
                            updated_suggestions
                                .iter()
                                .position(|suggestion| suggestion.name == name)
                        })
                        .unwrap_or(0);
                    let updated_file_suggestions = file_token_at_cursor(&buffer, cursor_byte)
                        .map_or_else(Vec::new, |token| file_matches(&token, files));
                    selected_file_suggestion = previous_selected_file
                        .as_deref()
                        .and_then(|path| {
                            updated_file_suggestions
                                .iter()
                                .position(|suggestion| suggestion.display_path == path)
                        })
                        .unwrap_or(0);
                    let updated_argument_suggestions =
                        argument_matches(&buffer, cursor_byte, commands)
                            .map_or_else(Vec::new, |(_, matches)| matches);
                    selected_argument_suggestion = previous_selected_argument
                        .as_deref()
                        .and_then(|value| {
                            updated_argument_suggestions
                                .iter()
                                .position(|suggestion| suggestion.as_str() == value)
                        })
                        .unwrap_or(0);
                }
            }
        }
    }

    fn push_history(&mut self, value: String) {
        if self.history.last() == Some(&value) {
            return;
        }
        self.history.push(value);
        if self.history.len() > self.history_limit {
            let excess = self.history.len() - self.history_limit;
            self.history.drain(..excess);
        }
    }
}

fn bounded_history(entries: impl IntoIterator<Item = String>, limit: usize) -> Vec<String> {
    let mut history = entries
        .into_iter()
        .filter(|entry| !entry.trim().is_empty() && entry.len() <= MAX_INPUT_BYTES)
        .collect::<Vec<_>>();
    if history.len() > limit {
        history.drain(..history.len() - limit);
    }
    history
}

#[derive(Debug, Clone)]
struct ComposerInputRow {
    local_row: u16,
    byte_start: usize,
    byte_end: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct WrappedInputRow {
    logical_line: usize,
    byte_start: usize,
    byte_end: usize,
}

fn wrapped_input_rows(buffer: &str, width: usize) -> Vec<WrappedInputRow> {
    let width = width.max(1);
    let mut rows = Vec::new();
    let mut global_start = 0usize;
    for (logical_line, line) in buffer.split('\n').enumerate() {
        if line.is_empty() {
            rows.push(WrappedInputRow {
                logical_line,
                byte_start: global_start,
                byte_end: global_start,
            });
        } else {
            let mut local_start = 0usize;
            let mut used = 0usize;
            for (offset, grapheme) in line.grapheme_indices(true) {
                let grapheme_width = UnicodeWidthStr::width(grapheme).max(1);
                if used > 0 && used.saturating_add(grapheme_width) > width {
                    rows.push(WrappedInputRow {
                        logical_line,
                        byte_start: global_start.saturating_add(local_start),
                        byte_end: global_start.saturating_add(offset),
                    });
                    local_start = offset;
                    used = 0;
                }
                used = used.saturating_add(grapheme_width);
            }
            rows.push(WrappedInputRow {
                logical_line,
                byte_start: global_start.saturating_add(local_start),
                byte_end: global_start.saturating_add(line.len()),
            });
        }
        global_start = global_start.saturating_add(line.len()).saturating_add(1);
    }
    if rows.is_empty() {
        rows.push(WrappedInputRow {
            logical_line: 0,
            byte_start: 0,
            byte_end: 0,
        });
    }
    rows
}

fn wrapped_cursor_row(rows: &[WrappedInputRow], cursor: usize) -> usize {
    for (index, row) in rows.iter().enumerate() {
        if cursor < row.byte_end {
            return index;
        }
        if cursor == row.byte_end {
            let continues = rows.get(index + 1).is_some_and(|next| {
                next.logical_line == row.logical_line && next.byte_start == cursor
            });
            if !continues {
                return index;
            }
        }
    }
    rows.len().saturating_sub(1)
}

#[derive(Debug, Clone, Default)]
struct FullscreenComposerHitMap {
    top_row: u16,
    rows: Vec<ComposerInputRow>,
}

impl FullscreenComposerHitMap {
    fn cursor_at(&self, screen_row: u16, screen_column: u16, buffer: &str) -> Option<usize> {
        let local_row = screen_row.checked_sub(self.top_row)?;
        let row = self.rows.iter().find(|row| row.local_row == local_row)?;
        let visible = buffer.get(row.byte_start..row.byte_end)?;
        let target = usize::from(screen_column.saturating_sub(2));
        let mut width = 0usize;
        let mut bytes = 0usize;
        for grapheme in visible.graphemes(true) {
            let next_width = width.saturating_add(UnicodeWidthStr::width(grapheme));
            if target < next_width {
                let choose_after = target.saturating_sub(width).saturating_mul(2)
                    >= next_width.saturating_sub(width);
                return Some(
                    row.byte_start
                        .saturating_add(bytes)
                        .saturating_add(if choose_after { grapheme.len() } else { 0 }),
                );
            }
            width = next_width;
            bytes = bytes.saturating_add(grapheme.len());
        }
        Some(row.byte_end)
    }
}

#[derive(Default)]
struct RenderedInput {
    rows: u16,
    cursor_row: u16,
    input_rows: Vec<ComposerInputRow>,
}

struct InputRenderState<'a> {
    buffer: &'a str,
    cursor_byte: usize,
    mode: PermissionMode,
    hint: &'a str,
    suggestions: &'a [&'a SlashCommandSuggestion],
    selected_suggestion: usize,
    file_suggestions: &'a [&'a FileSuggestion],
    selected_file_suggestion: usize,
    argument_suggestions: &'a [&'a String],
    selected_argument_suggestion: usize,
    argument_hint: Option<&'a str>,
    todos: Option<&'a [String]>,
    task_count: usize,
    status_line: Option<&'a str>,
    prompt_suggestion: Option<&'a str>,
    token_usage: Option<(u64, bool)>,
    theme: ThemePreset,
    vim_mode: Option<VimMode>,
    vim_selection: Option<(usize, usize, bool)>,
    prompt_color: Option<&'a str>,
}

impl RenderedInput {
    fn redraw(&mut self, out: &mut impl Write, state: InputRenderState<'_>) -> Result<()> {
        let mut frame = Vec::new();
        let synchronized = synchronized_output_supported();
        if synchronized {
            frame.extend_from_slice(SYNC_OUTPUT_START);
        }
        self.clear(&mut frame)?;
        self.draw(&mut frame, state)?;
        if synchronized {
            frame.extend_from_slice(SYNC_OUTPUT_END);
        }
        out.write_all(&frame)?;
        out.flush()?;
        Ok(())
    }

    fn erase(&mut self, out: &mut impl Write) -> Result<()> {
        let mut frame = Vec::new();
        let synchronized = synchronized_output_supported();
        if synchronized {
            frame.extend_from_slice(SYNC_OUTPUT_START);
        }
        self.clear(&mut frame)?;
        if synchronized {
            frame.extend_from_slice(SYNC_OUTPUT_END);
        }
        out.write_all(&frame)?;
        out.flush()?;
        Ok(())
    }

    fn reset_viewport(&mut self, out: &mut impl Write) -> Result<()> {
        let mut frame = Vec::new();
        let synchronized = synchronized_output_supported();
        if synchronized {
            frame.extend_from_slice(SYNC_OUTPUT_START);
        }
        self.clear(&mut frame)?;
        queue!(
            frame,
            cursor::MoveToColumn(0),
            Clear(ClearType::FromCursorDown)
        )?;
        if synchronized {
            frame.extend_from_slice(SYNC_OUTPUT_END);
        }
        out.write_all(&frame)?;
        out.flush()?;
        Ok(())
    }

    fn clear(&mut self, out: &mut impl Write) -> Result<()> {
        if self.rows == 0 {
            return Ok(());
        }
        let below = self.rows.saturating_sub(self.cursor_row + 1);
        if below > 0 {
            queue!(out, cursor::MoveDown(below))?;
        }
        queue!(
            out,
            cursor::MoveDown(1),
            cursor::MoveUp(self.rows),
            cursor::MoveToColumn(0),
            Clear(ClearType::FromCursorDown)
        )?;
        *self = Self::default();
        Ok(())
    }

    fn draw(&mut self, out: &mut impl Write, state: InputRenderState<'_>) -> Result<()> {
        self.input_rows.clear();
        let InputRenderState {
            buffer,
            cursor_byte,
            mode,
            hint,
            suggestions,
            selected_suggestion,
            file_suggestions,
            selected_file_suggestion,
            argument_suggestions,
            selected_argument_suggestion,
            argument_hint,
            todos,
            task_count,
            status_line,
            prompt_suggestion,
            token_usage,
            theme,
            vim_mode,
            vim_selection,
            prompt_color,
        } = state;
        let (width, height) = terminal::size()
            .map(|(width, height)| (usize::from(width).max(4), usize::from(height).max(4)))
            .unwrap_or((80, 24));
        let rule = "─".repeat(width.saturating_sub(1));
        let active_line = buffer[..cursor_byte]
            .bytes()
            .filter(|byte| *byte == b'\n')
            .count();
        let logical_line_count = buffer.bytes().filter(|byte| *byte == b'\n').count() + 1;
        let available = width.saturating_sub(3).max(1);
        let wrapped_rows = wrapped_input_rows(buffer, available);
        let active_visual_row = wrapped_cursor_row(&wrapped_rows, cursor_byte);
        let active_row_start = wrapped_rows[active_visual_row].byte_start;
        let rendered_cursor_column = UnicodeWidthStr::width(&buffer[active_row_start..cursor_byte]);
        let color = std::env::var_os("NO_COLOR").is_none() && theme != ThemePreset::NoColor;
        let accent = prompt_color
            .and_then(prompt_color_value)
            .unwrap_or(match theme {
                ThemePreset::Light | ThemePreset::LightAnsi => Color::Blue,
                ThemePreset::DarkDaltonized | ThemePreset::LightDaltonized => Color::Magenta,
                ThemePreset::Auto
                | ThemePreset::Dark
                | ThemePreset::DarkAnsi
                | ThemePreset::NoColor => Color::Reset,
            });
        let muted = match theme {
            ThemePreset::Dark | ThemePreset::DarkDaltonized | ThemePreset::DarkAnsi => Color::Grey,
            _ => Color::DarkGrey,
        };
        let shell_mode = buffer.starts_with('!');
        let show_prompt_suggestion = buffer.is_empty()
            && prompt_suggestion.is_some()
            && file_suggestions.is_empty()
            && argument_suggestions.is_empty()
            && suggestions.is_empty()
            && todos.is_none();
        let suggestion_limit = if !file_suggestions.is_empty() {
            file_suggestions.len().min(6)
        } else if !argument_suggestions.is_empty() {
            argument_suggestions.len().min(6)
        } else if !suggestions.is_empty() {
            suggestions.len().min(6)
        } else if let Some(todos) = todos {
            todos.len().clamp(1, 6)
        } else {
            0
        };
        let visible_limit =
            MAX_VISIBLE_INPUT_LINES.min(height.saturating_sub(4 + suggestion_limit).max(1));
        let visible_start = if wrapped_rows.len() <= visible_limit {
            0
        } else {
            active_visual_row
                .saturating_sub(visible_limit / 2)
                .min(wrapped_rows.len().saturating_sub(visible_limit))
        };
        let visible_end = wrapped_rows
            .len()
            .min(visible_start.saturating_add(visible_limit));

        if color {
            queue!(
                out,
                SetForegroundColor(if shell_mode { Color::Yellow } else { muted })
            )?;
        }
        queue!(out, Print(&rule), Print(RAW_LINE_END))?;
        if color {
            queue!(out, ResetColor)?;
        }
        for (index, row) in wrapped_rows
            .iter()
            .enumerate()
            .skip(visible_start)
            .take(visible_end.saturating_sub(visible_start))
        {
            let prefix = if index == 0 {
                "❯ "
            } else if index == visible_start && visible_start > 0 {
                "⋮ "
            } else {
                "  "
            };
            if color && index == 0 {
                queue!(
                    out,
                    SetForegroundColor(if shell_mode { Color::Yellow } else { accent }),
                    SetAttribute(Attribute::Bold)
                )?;
            }
            queue!(out, Print(prefix))?;
            if color && index == 0 {
                queue!(out, ResetColor, SetAttribute(Attribute::Reset))?;
            }
            let visible = &buffer[row.byte_start..row.byte_end];
            self.input_rows.push(ComposerInputRow {
                local_row: u16::try_from(index.saturating_sub(visible_start).saturating_add(1))
                    .unwrap_or(u16::MAX),
                byte_start: row.byte_start,
                byte_end: row.byte_end,
            });
            if show_prompt_suggestion && index == 0 && visible.is_empty() {
                if color {
                    queue!(out, SetForegroundColor(muted), SetAttribute(Attribute::Dim))?;
                }
                queue!(
                    out,
                    Print(visible_line(
                        prompt_suggestion.expect("visible suggestion was checked"),
                        available,
                    ))
                )?;
                if color {
                    queue!(out, ResetColor, SetAttribute(Attribute::Reset))?;
                }
            } else {
                queue_text_with_selection(out, visible, row.byte_start, vim_selection)?;
            }
            queue!(out, Print(RAW_LINE_END))?;
        }
        if color {
            queue!(out, SetForegroundColor(muted))?;
        }
        queue!(out, Print(&rule), Print(RAW_LINE_END))?;
        let mut footer = if wrapped_rows.len() > visible_limit {
            if hint.is_empty() {
                format!("  line {}/{}", active_line + 1, logical_line_count)
            } else {
                format!("  {hint} · line {}/{}", active_line + 1, logical_line_count)
            }
        } else if !hint.is_empty() {
            if let Some(status_line) = status_line {
                format!("  {hint} · {}", plain_status_line(status_line))
            } else {
                format!("  {hint}")
            }
        } else if show_prompt_suggestion {
            "  Suggested next prompt · Enter send · Tab/→ edit · type dismiss".to_owned()
        } else if let Some(status_line) = status_line {
            format!("  {}", plain_status_line(status_line))
        } else if shell_mode {
            "  shell · permission checked · Enter run · Esc cancel · Tab history".to_owned()
        } else if let Some(argument_hint) = argument_hint {
            format!("  {argument_hint}")
        } else if mode == PermissionMode::Default {
            "  ? for shortcuts".to_owned()
        } else {
            format!("  {} on (shift+tab to cycle)", mode_label(mode))
        };
        if task_count > 0 && todos.is_none() {
            let task_status = format!(
                "{} task{} · Ctrl-T view",
                task_count,
                if task_count == 1 { "" } else { "s" }
            );
            footer = if width < 80 {
                format!("  {} · {task_status}", mode_label(mode))
            } else {
                format!("{footer} · {task_status}")
            };
        }
        let footer_content_width = width.saturating_sub(2).max(1);
        footer = prompt_footer_line(&footer, token_usage, footer_content_width);
        let rendered_suggestions = if !file_suggestions.is_empty() {
            let count = suggestion_limit.min(height.saturating_sub(3).max(1));
            let start = selected_file_suggestion
                .saturating_sub(count / 2)
                .min(file_suggestions.len().saturating_sub(count));
            let end = (start + count).min(file_suggestions.len());
            for (index, file) in file_suggestions.iter().enumerate().take(end).skip(start) {
                let selected = index == selected_file_suggestion;
                if color && selected {
                    queue!(out, SetForegroundColor(accent))?;
                }
                let path = if file.is_dir {
                    format!("@{}/", file.display_path.trim_end_matches('/'))
                } else {
                    format!("@{}", file.display_path)
                };
                let kind = if file.is_dir { "directory" } else { "file" };
                let line = visible_line(
                    &format!("{}{}  {kind}", if selected { "› " } else { "  " }, path),
                    width.saturating_sub(1),
                );
                queue!(out, Print(line), Print(RAW_LINE_END))?;
                if color && selected {
                    queue!(out, ResetColor)?;
                }
            }
            end.saturating_sub(start)
        } else if !argument_suggestions.is_empty() {
            let count = suggestion_limit.min(height.saturating_sub(3).max(1));
            let start = selected_argument_suggestion
                .saturating_sub(count / 2)
                .min(argument_suggestions.len().saturating_sub(count));
            let end = (start + count).min(argument_suggestions.len());
            for (index, argument) in argument_suggestions
                .iter()
                .enumerate()
                .take(end)
                .skip(start)
            {
                let selected = index == selected_argument_suggestion;
                if color && selected {
                    queue!(out, SetForegroundColor(accent))?;
                }
                queue!(
                    out,
                    Print(if selected { "› " } else { "  " }),
                    Print(visible_line(argument, width.saturating_sub(3))),
                    Print(RAW_LINE_END)
                )?;
                if color && selected {
                    queue!(out, ResetColor)?;
                }
            }
            end.saturating_sub(start)
        } else if suggestions.is_empty() {
            if let Some(todos) = todos {
                if todos.is_empty() {
                    queue!(out, Print("  No todo items"), Print(RAW_LINE_END))?;
                    1usize
                } else {
                    for todo in todos.iter().take(suggestion_limit) {
                        queue!(
                            out,
                            Print(visible_line(todo, width.saturating_sub(1))),
                            Print(RAW_LINE_END)
                        )?;
                    }
                    todos.len().min(suggestion_limit)
                }
            } else {
                queue!(
                    out,
                    Print(visible_line(&footer, footer_content_width)),
                    Print(RAW_LINE_END)
                )?;
                0usize
            }
        } else {
            let count = suggestion_limit.min(height.saturating_sub(3).max(1));
            let start = selected_suggestion
                .saturating_sub(count / 2)
                .min(suggestions.len().saturating_sub(count));
            let end = (start + count).min(suggestions.len());
            let name_width = suggestions
                .iter()
                .map(|command| command.name.len() + 1)
                .max()
                .unwrap_or_default()
                .saturating_add(5)
                .min(width.saturating_mul(2) / 5);
            for (index, command) in suggestions.iter().enumerate().take(end).skip(start) {
                let selected = index == selected_suggestion;
                if color && selected {
                    queue!(out, SetForegroundColor(accent))?;
                }
                let name =
                    visible_line(&format!("/{}", command.name), name_width.saturating_sub(2));
                let padded = format!(
                    "{name}{}",
                    " ".repeat(name_width.saturating_sub(UnicodeWidthStr::width(name.as_str())))
                );
                let description_width = width.saturating_sub(name_width + 3);
                let description = visible_line(&command.description, description_width);
                queue!(
                    out,
                    Print(if selected { "› " } else { "  " }),
                    Print(padded),
                    Print(description),
                    Print(RAW_LINE_END)
                )?;
                if color && selected {
                    queue!(out, ResetColor)?;
                }
            }
            end.saturating_sub(start)
        };
        if color {
            queue!(out, ResetColor)?;
        }

        self.rows = u16::try_from(
            visible_end
                .saturating_sub(visible_start)
                .saturating_add(2)
                .saturating_add(rendered_suggestions.max(1)),
        )
        .unwrap_or(u16::MAX);
        self.cursor_row = u16::try_from(
            active_visual_row
                .saturating_sub(visible_start)
                .saturating_add(1),
        )
        .unwrap_or(u16::MAX);
        let move_up = self.rows.saturating_sub(self.cursor_row);
        if let Some(vim_mode) = vim_mode {
            let cursor_style = if vim_mode == VimMode::Insert {
                cursor::SetCursorStyle::SteadyBar
            } else {
                cursor::SetCursorStyle::SteadyBlock
            };
            queue!(out, cursor_style)?;
        }
        queue!(
            out,
            cursor::MoveUp(move_up),
            cursor::MoveToColumn(
                u16::try_from(rendered_cursor_column.saturating_add(2)).unwrap_or(u16::MAX)
            )
        )?;
        Ok(())
    }
}

#[derive(Default)]
struct RenderedPicker {
    rows: u16,
    cursor_row: u16,
}

fn picker_label_column_width(
    options: &[ModelOption],
    current: &str,
    visible_from: usize,
    visible_to: usize,
    index_width: usize,
) -> usize {
    options
        .iter()
        .take(visible_to)
        .skip(visible_from)
        .map(|option| {
            UnicodeWidthStr::width(option.display_name.as_str())
                .saturating_add(usize::from(option.value == current) * 2)
        })
        .max()
        .unwrap_or_default()
        .saturating_add(index_width)
        .saturating_add(6)
}

fn picker_option_line(
    index: usize,
    index_width: usize,
    marker: &str,
    option: &ModelOption,
    current: &str,
    label_column_width: usize,
) -> String {
    let selected = if option.value == current { " ✓" } else { "" };
    let prefix = format!(
        "  {marker} {:>index_width$}. {}{selected}",
        index + 1,
        option.display_name
    );
    if option.description.is_empty() {
        return prefix;
    }
    format!(
        "{prefix}{}  {}",
        " ".repeat(label_column_width.saturating_sub(UnicodeWidthStr::width(prefix.as_str()))),
        option.description
    )
}

impl RenderedPicker {
    fn redraw(
        &mut self,
        out: &mut impl Write,
        options: &[ModelOption],
        current: &str,
        state: &ModelPickerState,
        exit_hint: Option<&str>,
        text: PickerText<'_>,
    ) -> Result<()> {
        let mut frame = Vec::new();
        let synchronized = synchronized_output_supported();
        if synchronized {
            frame.extend_from_slice(SYNC_OUTPUT_START);
        }
        self.clear(&mut frame)?;
        self.draw(&mut frame, options, current, state, exit_hint, text)?;
        if synchronized {
            frame.extend_from_slice(SYNC_OUTPUT_END);
        }
        out.write_all(&frame)?;
        out.flush()?;
        Ok(())
    }

    fn erase(&mut self, out: &mut impl Write) -> Result<()> {
        let mut frame = Vec::new();
        let synchronized = synchronized_output_supported();
        if synchronized {
            frame.extend_from_slice(SYNC_OUTPUT_START);
        }
        self.clear(&mut frame)?;
        if synchronized {
            frame.extend_from_slice(SYNC_OUTPUT_END);
        }
        out.write_all(&frame)?;
        out.flush()?;
        Ok(())
    }

    fn reset_viewport(&mut self, out: &mut impl Write) -> Result<()> {
        let mut frame = Vec::new();
        let synchronized = synchronized_output_supported();
        if synchronized {
            frame.extend_from_slice(SYNC_OUTPUT_START);
        }
        self.clear(&mut frame)?;
        queue!(
            frame,
            cursor::MoveToColumn(0),
            Clear(ClearType::FromCursorDown)
        )?;
        if synchronized {
            frame.extend_from_slice(SYNC_OUTPUT_END);
        }
        out.write_all(&frame)?;
        out.flush()?;
        Ok(())
    }

    fn clear(&mut self, out: &mut impl Write) -> Result<()> {
        if self.rows == 0 {
            return Ok(());
        }
        let below = self.rows.saturating_sub(self.cursor_row + 1);
        if below > 0 {
            queue!(out, cursor::MoveDown(below))?;
        }
        queue!(
            out,
            cursor::MoveDown(1),
            cursor::MoveUp(self.rows),
            cursor::MoveToColumn(0),
            Clear(ClearType::FromCursorDown)
        )?;
        *self = Self::default();
        Ok(())
    }

    fn draw(
        &mut self,
        out: &mut impl Write,
        options: &[ModelOption],
        current: &str,
        state: &ModelPickerState,
        exit_hint: Option<&str>,
        text: PickerText<'_>,
    ) -> Result<()> {
        let width = terminal::size()
            .map(|(width, _)| usize::from(width).max(4))
            .unwrap_or(80);
        let compact = width < 40;
        let color = std::env::var_os("NO_COLOR").is_none();
        let accent = if text.preview_theme && !options.is_empty() {
            picker_theme_accent(&options[state.focused].value)
        } else {
            Some(Color::Cyan)
        };
        if color {
            if let Some(accent) = accent {
                queue!(out, SetForegroundColor(accent))?;
            }
            queue!(out, SetAttribute(Attribute::Bold))?;
        }
        queue!(
            out,
            Print(visible_line(
                &format!("  {}", text.title),
                width.saturating_sub(1)
            ))
        )?;
        if color {
            queue!(out, ResetColor, SetAttribute(Attribute::Reset))?;
        }
        queue!(out, Print(RAW_LINE_END))?;
        if !compact {
            queue!(
                out,
                Print(visible_line(
                    &format!("  {}", text.help),
                    width.saturating_sub(1)
                )),
                Print(RAW_LINE_END)
            )?;
        }
        if let Some(query) = text.query {
            queue!(
                out,
                Print(visible_line(
                    &format!("  Search: {query}"),
                    width.saturating_sub(1)
                )),
                Print(RAW_LINE_END)
            )?;
        }
        queue!(out, Print(RAW_LINE_END))?;

        if options.is_empty() {
            queue!(out, Print("  No matching entries"), Print(RAW_LINE_END))?;
            self.rows = if compact { 4 } else { 5 } + u16::from(text.query.is_some());
            self.cursor_row = self.rows.saturating_sub(1);
            return Ok(());
        }

        let visible_to = (state.visible_from + state.visible_count).min(options.len());
        let index_width = options.len().to_string().len();
        // Width spans the full filtered list so the description column does not
        // shift as scrolling reveals wider labels; rows are still clipped to the
        // terminal width below.
        let label_column_width =
            picker_label_column_width(options, current, 0, options.len(), index_width);
        for (index, option) in options
            .iter()
            .enumerate()
            .take(visible_to)
            .skip(state.visible_from)
        {
            let focused = index == state.focused;
            let scroll_marker = if focused {
                "›"
            } else if index == state.visible_from && state.visible_from > 0 {
                "↑"
            } else if index + 1 == visible_to && visible_to < options.len() {
                "↓"
            } else {
                " "
            };
            if color && focused {
                if let Some(accent) = accent {
                    queue!(out, SetForegroundColor(accent))?;
                }
            }
            let line = picker_option_line(
                index,
                index_width,
                scroll_marker,
                option,
                current,
                label_column_width,
            );
            queue!(
                out,
                Print(visible_line(&line, width.saturating_sub(1))),
                Print(RAW_LINE_END)
            )?;
            if color && focused {
                queue!(out, ResetColor)?;
            }
        }

        let hidden = options.len().saturating_sub(state.visible_count);
        if hidden > 0 {
            if color {
                queue!(out, SetForegroundColor(Color::DarkGrey))?;
            }
            queue!(
                out,
                Print(visible_line(
                    &format!("    and {hidden} more…"),
                    width.saturating_sub(1)
                )),
                Print(RAW_LINE_END)
            )?;
            if color {
                queue!(out, ResetColor)?;
            }
        }
        let preview_rows = if text.preview_theme && width >= 24 {
            queue!(
                out,
                Print(RAW_LINE_END),
                Print(visible_line(
                    &format!(
                        "  Preview · demo.rs · syntax {}",
                        if text.syntax_highlighting {
                            "on"
                        } else {
                            "off"
                        }
                    ),
                    width.saturating_sub(1)
                )),
                Print(RAW_LINE_END)
            )?;
            if color && options[state.focused].value != "no-color" {
                queue!(out, SetForegroundColor(Color::Red))?;
            }
            queue!(
                out,
                Print(visible_line(
                    "  - let message = \"before\";",
                    width.saturating_sub(1)
                )),
                Print(RAW_LINE_END)
            )?;
            if color && options[state.focused].value != "no-color" {
                queue!(out, SetForegroundColor(Color::Green))?;
            }
            queue!(
                out,
                Print(visible_line(
                    "  + let message = \"after\";",
                    width.saturating_sub(1)
                )),
                Print(RAW_LINE_END)
            )?;
            if color {
                queue!(out, ResetColor)?;
            }
            4usize
        } else {
            0usize
        };
        queue!(out, Print(RAW_LINE_END))?;
        if color {
            queue!(out, SetForegroundColor(Color::DarkGrey))?;
        }
        queue!(
            out,
            Print(visible_line(
                &format!("  {}", exit_hint.unwrap_or("Enter confirm · Esc exit")),
                width.saturating_sub(1),
            )),
            Print(RAW_LINE_END)
        )?;
        if color {
            queue!(out, ResetColor)?;
        }

        let hidden_row = usize::from(hidden > 0);
        let help_rows = usize::from(!compact);
        let query_rows = usize::from(text.query.is_some());
        self.rows = u16::try_from(
            4 + help_rows + query_rows + state.visible_count + hidden_row + preview_rows,
        )
        .unwrap_or(u16::MAX);
        self.cursor_row = u16::try_from(
            2 + help_rows + query_rows + state.focused.saturating_sub(state.visible_from),
        )
        .unwrap_or(u16::MAX);
        queue!(
            out,
            cursor::MoveUp(self.rows.saturating_sub(self.cursor_row)),
            cursor::MoveToColumn(2)
        )?;
        Ok(())
    }
}

fn picker_theme_accent(theme: &str) -> Option<Color> {
    match theme {
        "light" | "light-ansi" => Some(Color::Blue),
        "daltonized" | "dark-daltonized" | "light-daltonized" => Some(Color::Magenta),
        "no-color" => None,
        _ => Some(Color::Cyan),
    }
}

fn prompt_color_value(color: &str) -> Option<Color> {
    match color {
        "red" => Some(Color::Red),
        "blue" => Some(Color::Blue),
        "green" => Some(Color::Green),
        "yellow" => Some(Color::Yellow),
        "purple" | "pink" => Some(Color::Magenta),
        "orange" => Some(Color::DarkYellow),
        "cyan" => Some(Color::Cyan),
        _ => None,
    }
}

#[derive(Default)]
struct RawModeState {
    depth: usize,
    bracketed_paste: bool,
    keyboard_enhancement: bool,
}

fn raw_mode_state() -> &'static Mutex<RawModeState> {
    static STATE: OnceLock<Mutex<RawModeState>> = OnceLock::new();
    STATE.get_or_init(|| Mutex::new(RawModeState::default()))
}

struct RawModeGuard {
    active: bool,
}

#[cfg(unix)]
struct SuspendSignalGuard {
    requested: Arc<AtomicBool>,
    registration: signal_hook::SigId,
}

#[cfg(unix)]
impl SuspendSignalGuard {
    fn register() -> Result<Self> {
        let requested = Arc::new(AtomicBool::new(false));
        let registration = signal_hook::flag::register(
            signal_hook::consts::signal::SIGTSTP,
            Arc::clone(&requested),
        )?;
        Ok(Self {
            requested,
            registration,
        })
    }

    fn take(&self) -> bool {
        self.requested.swap(false, Ordering::AcqRel)
    }
}

#[cfg(unix)]
impl Drop for SuspendSignalGuard {
    fn drop(&mut self) {
        signal_hook::low_level::unregister(self.registration);
    }
}

struct AlternateScreenGuard;

impl AlternateScreenGuard {
    fn enter() -> Result<Self> {
        let mut out = io::stdout();
        if let Err(error) = execute!(
            out,
            EnterAlternateScreen,
            EnableMouseCapture,
            cursor::Hide,
            cursor::MoveTo(0, 0),
            Clear(ClearType::All)
        ) {
            let _ = execute!(
                out,
                DisableMouseCapture,
                ResetColor,
                cursor::Show,
                cursor::SetCursorStyle::DefaultUserShape,
                LeaveAlternateScreen
            );
            return Err(error.into());
        }
        Ok(Self)
    }
}

impl Drop for AlternateScreenGuard {
    fn drop(&mut self) {
        let _ = execute!(
            io::stdout(),
            DisableMouseCapture,
            ResetColor,
            cursor::Show,
            cursor::SetCursorStyle::DefaultUserShape,
            LeaveAlternateScreen
        );
    }
}

fn install_terminal_panic_restore() {
    static INSTALL: Once = Once::new();
    INSTALL.call_once(|| {
        let prior = panic::take_hook();
        panic::set_hook(Box::new(move |info| {
            force_restore_terminal();
            prior(info);
        }));
    });
}

#[cfg(unix)]
fn install_terminal_signal_restore() -> Result<()> {
    static INSTALL: OnceLock<std::result::Result<(), String>> = OnceLock::new();
    INSTALL
        .get_or_init(|| {
            let mut signals = signal_hook::iterator::Signals::new([
                signal_hook::consts::signal::SIGHUP,
                signal_hook::consts::signal::SIGINT,
                signal_hook::consts::signal::SIGQUIT,
                signal_hook::consts::signal::SIGTERM,
            ])
            .map_err(|error| format!("cannot register terminal restore signals: {error}"))?;
            std::thread::Builder::new()
                .name("terminal-signal-restore".to_owned())
                .spawn(move || {
                    if let Some(signal) = signals.forever().next() {
                        force_restore_terminal();
                        flush_terminal_input_buffer();
                        std::process::exit(128 + signal);
                    }
                })
                .map_err(|error| format!("cannot start terminal restore signal worker: {error}"))?;
            Ok(())
        })
        .as_ref()
        .map(|_| ())
        .map_err(|error| anyhow::anyhow!(error.clone()))
}

#[cfg(not(unix))]
fn install_terminal_signal_restore() -> Result<()> {
    Ok(())
}

#[cfg(unix)]
fn install_terminal_disconnect_watchdog() -> Result<()> {
    static INSTALL: OnceLock<std::result::Result<(), String>> = OnceLock::new();
    INSTALL
        .get_or_init(|| {
            let descriptor = unsafe { libc::dup(libc::STDIN_FILENO) };
            if descriptor < 0 {
                return Err(format!(
                    "cannot duplicate terminal input for disconnect monitoring: {}",
                    io::Error::last_os_error()
                ));
            }
            let descriptor = unsafe { OwnedFd::from_raw_fd(descriptor) };
            let flags = unsafe { libc::fcntl(descriptor.as_raw_fd(), libc::F_GETFD) };
            if flags < 0
                || unsafe {
                    libc::fcntl(
                        descriptor.as_raw_fd(),
                        libc::F_SETFD,
                        flags | libc::FD_CLOEXEC,
                    )
                } < 0
            {
                return Err(format!(
                    "cannot make terminal disconnect monitor private: {}",
                    io::Error::last_os_error()
                ));
            }
            std::thread::Builder::new()
                .name("terminal-disconnect-watchdog".to_owned())
                .spawn(move || {
                    loop {
                        match terminal_fd_disconnected(
                            descriptor.as_raw_fd(),
                            Duration::from_secs(1),
                        ) {
                            Ok(true) => {
                                force_restore_terminal();
                                std::process::exit(128 + signal_hook::consts::signal::SIGHUP);
                            }
                            Ok(false) => std::thread::sleep(Duration::from_millis(10)),
                            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                            Err(_) => break,
                        }
                    }
                })
                .map_err(|error| format!("cannot start terminal disconnect watchdog: {error}"))?;
            Ok(())
        })
        .as_ref()
        .map(|_| ())
        .map_err(|error| anyhow::anyhow!(error.clone()))
}

#[cfg(unix)]
fn terminal_fd_disconnected(descriptor: RawFd, timeout: Duration) -> io::Result<bool> {
    let timeout_ms = i32::try_from(timeout.as_millis()).unwrap_or(i32::MAX);
    let mut poll_descriptor = libc::pollfd {
        fd: descriptor,
        // Darwin's poll does not reliably surface a pipe or PTY hangup when
        // events is zero. Request readability but never consume input; the
        // watchdog checks only error bits and briefly backs off when ordinary
        // input wakes it, leaving crossterm as the sole reader.
        events: libc::POLLIN,
        revents: 0,
    };
    loop {
        let result = unsafe { libc::poll(&mut poll_descriptor, 1, timeout_ms) };
        if result > 0 {
            let disconnected =
                poll_descriptor.revents & (libc::POLLHUP | libc::POLLERR | libc::POLLNVAL) != 0;
            return Ok(disconnected);
        }
        if result == 0 {
            return Ok(false);
        }
        let error = io::Error::last_os_error();
        if error.kind() != io::ErrorKind::Interrupted {
            return Err(error);
        }
    }
}

#[cfg(not(unix))]
fn install_terminal_disconnect_watchdog() -> Result<()> {
    Ok(())
}

fn force_restore_terminal() {
    let mut raw = raw_mode_state()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    raw.depth = 0;
    raw.bracketed_paste = false;
    raw.keyboard_enhancement = false;
    let mut out = io::stdout();
    let _ = execute!(out, PopKeyboardEnhancementFlags);
    let _ = out.write_all(b"\x1b[<u");
    let _ = execute!(out, DisableBracketedPaste);
    let _ = execute!(out, DisableMouseCapture);
    let _ = execute!(
        out,
        ResetColor,
        cursor::Show,
        cursor::SetCursorStyle::DefaultUserShape,
        LeaveAlternateScreen
    );
    // A stack pop is the normal inverse of PushKeyboardEnhancementFlags; the
    // explicit reset above is the failure-path backstop when stack state was
    // lost by the terminal.
    let _ = out.flush();
    let _ = terminal::disable_raw_mode();
}

#[cfg(unix)]
fn flush_terminal_input_buffer() {
    unsafe {
        libc::tcflush(libc::STDIN_FILENO, libc::TCIFLUSH);
    }
}

#[cfg(windows)]
fn flush_terminal_input_buffer() {
    use windows_sys::Win32::{
        Foundation::INVALID_HANDLE_VALUE,
        System::Console::{FlushConsoleInputBuffer, GetStdHandle, STD_INPUT_HANDLE},
    };

    let handle = unsafe { GetStdHandle(STD_INPUT_HANDLE) };
    if handle != INVALID_HANDLE_VALUE && !handle.is_null() {
        unsafe {
            FlushConsoleInputBuffer(handle);
        }
    }
}

#[cfg(not(any(unix, windows)))]
fn flush_terminal_input_buffer() {}

impl RawModeGuard {
    fn enter() -> Result<Self> {
        install_terminal_panic_restore();
        install_terminal_signal_restore()?;
        install_terminal_disconnect_watchdog()?;
        let mut state = raw_mode_state()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if state.depth == 0 {
            terminal::enable_raw_mode()?;
            let mut out = io::stdout();
            state.bracketed_paste = execute!(out, EnableBracketedPaste).is_ok();
            state.keyboard_enhancement = execute!(
                out,
                PushKeyboardEnhancementFlags(
                    KeyboardEnhancementFlags::DISAMBIGUATE_ESCAPE_CODES
                        | KeyboardEnhancementFlags::REPORT_EVENT_TYPES
                        | KeyboardEnhancementFlags::REPORT_ALTERNATE_KEYS
                )
            )
            .is_ok();
        }
        state.depth = state.depth.saturating_add(1);
        Ok(Self { active: true })
    }
}

impl Drop for RawModeGuard {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        self.active = false;
        let mut state = raw_mode_state()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if state.depth == 0 {
            return;
        }
        state.depth -= 1;
        if state.depth > 0 {
            return;
        }
        let mut out = io::stdout();
        if state.keyboard_enhancement {
            let _ = execute!(out, PopKeyboardEnhancementFlags);
        }
        if state.bracketed_paste {
            let _ = execute!(out, DisableBracketedPaste);
        }
        state.keyboard_enhancement = false;
        state.bracketed_paste = false;
        let _ = execute!(
            out,
            ResetColor,
            cursor::Show,
            cursor::SetCursorStyle::DefaultUserShape
        );
        let _ = terminal::disable_raw_mode();
    }
}

pub(crate) fn run_question_terminal_modal<T>(action: impl FnOnce() -> Result<T>) -> Result<T> {
    let _modal = TerminalModalGuard::acquire();
    let _raw = RawModeGuard::enter()?;
    let _fullscreen = ActiveFullscreenSuspendGuard::acquire()?;
    let _alternate = AlternateScreenGuard::enter()?;
    action()
}

pub(crate) fn confirm_plan_dialog(plan: &str) -> Result<bool> {
    if plan.len() > 256 * 1024 {
        anyhow::bail!("plan preview exceeds its byte limit")
    }
    run_question_terminal_modal(|| {
        let mut top = 0usize;
        let mut document = Vec::<PermissionPromptLine>::new();
        let mut document_width = 0usize;
        loop {
            let (columns, rows) = terminal::size().unwrap_or((80, 24));
            let width = usize::from(columns).clamp(4, 1000).saturating_sub(1);
            let viewport = usize::from(rows).clamp(5, 256).saturating_sub(4);
            if document_width != width {
                document.clear();
                push_permission_wrapped(
                    &mut document,
                    plan,
                    "",
                    "",
                    width,
                    PermissionPromptLineKind::Value,
                );
                document_width = width;
            }
            top = top.min(document.len().saturating_sub(viewport));
            let mut frame = Vec::new();
            if synchronized_output_supported() {
                frame.extend_from_slice(SYNC_OUTPUT_START);
            }
            queue!(
                frame,
                cursor::MoveTo(0, 0),
                Clear(ClearType::All),
                SetForegroundColor(Color::Blue),
                Print(visible_line("Review implementation plan", width)),
                ResetColor,
                Print(RAW_LINE_END)
            )?;
            for line in document.iter().skip(top).take(viewport) {
                queue!(
                    frame,
                    Print(visible_line(&line.text, width)),
                    Print(RAW_LINE_END)
                )?;
            }
            let status = format!(
                "Lines {}-{}/{} · ↑↓ / PgUp/PgDn scroll",
                top + 1,
                (top + viewport).min(document.len()),
                document.len()
            );
            queue!(
                frame,
                Print(visible_line(&status, width)),
                Print(RAW_LINE_END),
                Print(visible_line(
                    "y approve · n/Enter/Esc reject · Ctrl-C interrupt",
                    width
                ))
            )?;
            if synchronized_output_supported() {
                frame.extend_from_slice(SYNC_OUTPUT_END);
            }
            let mut out = io::stdout().lock();
            out.write_all(&frame)?;
            out.flush()?;
            drop(out);
            match event::read()? {
                Event::Key(key)
                    if matches!(key.kind, KeyEventKind::Press | KeyEventKind::Repeat) =>
                {
                    match key {
                        KeyEvent {
                            code: KeyCode::Char('c'),
                            modifiers: KeyModifiers::CONTROL,
                            ..
                        } => return Err(crate::control::ControlInterrupted.into()),
                        KeyEvent {
                            code: KeyCode::Char('y' | 'Y'),
                            modifiers: KeyModifiers::NONE | KeyModifiers::SHIFT,
                            ..
                        } => return Ok(true),
                        KeyEvent {
                            code: KeyCode::Char('n' | 'N') | KeyCode::Esc | KeyCode::Enter,
                            ..
                        } => return Ok(false),
                        KeyEvent {
                            code: KeyCode::Up, ..
                        } => top = top.saturating_sub(1),
                        KeyEvent {
                            code: KeyCode::Down,
                            ..
                        } => top = top.saturating_add(1),
                        KeyEvent {
                            code: KeyCode::PageUp,
                            ..
                        } => top = top.saturating_sub(viewport),
                        KeyEvent {
                            code: KeyCode::PageDown,
                            ..
                        } => top = top.saturating_add(viewport),
                        KeyEvent {
                            code: KeyCode::Home,
                            ..
                        } => top = 0,
                        KeyEvent {
                            code: KeyCode::End, ..
                        } => top = document.len().saturating_sub(viewport),
                        _ => {}
                    }
                }
                _ => {}
            }
        }
    })
}

fn compact_display_path(path: &Path, width: usize) -> String {
    let mut display = path.display().to_string();
    if let Some(home) = std::env::var_os("HOME").map(PathBuf::from) {
        if let Ok(relative) = path.strip_prefix(home) {
            display = if relative.as_os_str().is_empty() {
                "~".to_owned()
            } else {
                format!("~/{}", relative.display())
            };
        }
    }
    visible_line(&display, width)
}

fn assistant_bullet() -> &'static str {
    if cfg!(target_os = "macos") {
        "⏺"
    } else {
        "●"
    }
}

fn print_committed_prompt(out: &mut impl Write, text: &str) -> Result<()> {
    if std::env::var_os("NO_COLOR").is_none() {
        queue!(out, SetForegroundColor(Color::DarkGrey))?;
    }
    queue!(out, Print("❯ "))?;
    if std::env::var_os("NO_COLOR").is_none() {
        queue!(out, ResetColor)?;
    }
    let mut lines = text.lines();
    if let Some(first) = lines.next() {
        queue!(out, Print(sanitize_inline(first)), Print(RAW_LINE_END))?;
    }
    for line in lines {
        queue!(
            out,
            Print("  "),
            Print(sanitize_inline(line)),
            Print(RAW_LINE_END)
        )?;
    }
    queue!(out, Print(RAW_LINE_END))?;
    out.flush()?;
    Ok(())
}

fn new_inline_frame() -> Vec<u8> {
    let mut frame = Vec::with_capacity(1024);
    if synchronized_output_supported() {
        frame.extend_from_slice(SYNC_OUTPUT_START);
    }
    frame
}

fn flush_inline_frame(frame: Vec<u8>) -> io::Result<()> {
    let mut out = io::stdout().lock();
    write_inline_frame(&mut out, frame)
}

fn write_inline_frame(out: &mut impl Write, mut frame: Vec<u8>) -> io::Result<()> {
    if frame.starts_with(SYNC_OUTPUT_START) {
        frame.extend_from_slice(SYNC_OUTPUT_END);
    }
    out.write_all(&frame)?;
    out.flush()
}

fn tool_result_lines(content: &str, columns: usize, verbose: bool) -> Vec<String> {
    const MAX_PREVIEW_CHARS: usize = 16 * 1024;
    let source = content.chars().take(MAX_PREVIEW_CHARS).collect::<String>();
    let bounded = source.len() < content.len();
    let text = sanitize_paste(&source);
    let text = text.trim_end();
    let text = if text.is_empty() { "(No output)" } else { text };
    let columns = columns.max(1);
    let prefix = visible_line("  ⎿  ", columns.saturating_sub(1));
    let indent = " ".repeat(UnicodeWidthStr::width(prefix.as_str()));
    let width = columns
        .saturating_sub(indent.len())
        .saturating_sub(1)
        .max(1);
    let rows = wrapped_input_rows(text, width);
    let limit = if verbose {
        24
    } else if rows.len() == 4 && !bounded {
        4
    } else {
        3
    };
    let mut lines = rows
        .iter()
        .take(limit)
        .enumerate()
        .map(|(index, row)| {
            format!(
                "{}{}",
                if index == 0 { &prefix } else { &indent },
                visible_line(&text[row.byte_start..row.byte_end], width)
            )
        })
        .collect::<Vec<_>>();
    if rows.len() > limit || bounded {
        let remaining = if bounded {
            "more output".to_owned()
        } else {
            format!("{} more lines", rows.len() - limit)
        };
        lines.push(format!(
            "{indent}{}",
            visible_line(&format!("… {remaining} · Ctrl-O to expand"), width)
        ));
    }
    lines
}

fn clear_status(out: &mut impl Write, state: &mut OutputState) {
    if state.status_open {
        let _ = queue!(out, Print("\r"), Clear(ClearType::CurrentLine));
        if state.status_below_assistant {
            let _ = queue!(out, cursor::MoveUp(1), cursor::MoveToColumn(0));
        }
        state.status_open = false;
        state.status_below_assistant = false;
    }
}

fn clear_assistant_markdown_preview(
    out: &mut impl Write,
    state: &mut OutputState,
) -> io::Result<bool> {
    let rows = std::mem::take(&mut state.markdown_preview_rows);
    if rows == 0 {
        return Ok(false);
    }
    queue!(out, cursor::MoveToColumn(0), Clear(ClearType::CurrentLine))?;
    for _ in 1..rows {
        queue!(
            out,
            cursor::MoveUp(1),
            cursor::MoveToColumn(0),
            Clear(ClearType::CurrentLine)
        )?;
    }
    state.assistant_open = state.markdown_committed_lines > 0;
    Ok(true)
}

fn rendered_markdown_rows(lines: &[RenderedLine], columns: usize) -> usize {
    let columns = columns.max(1);
    lines
        .iter()
        .map(|line| {
            MESSAGE_GUTTER_WIDTH
                .saturating_add(UnicodeWidthStr::width(line.plain.as_str()))
                .max(1)
                .div_ceil(columns)
        })
        .sum()
}

fn bounded_markdown_preview(
    lines: &[RenderedLine],
    columns: usize,
    max_rows: usize,
) -> Option<Vec<RenderedLine>> {
    let columns = columns.max(1);
    let max_rows = max_rows.max(1);
    if rendered_markdown_rows(lines, columns) <= max_rows {
        return None;
    }
    let take = lines.len().min(max_rows);
    let omitted = lines.len().saturating_sub(take);
    let mut preview = lines[omitted..].to_vec();
    for (index, line) in preview.iter_mut().enumerate() {
        let limit = columns.saturating_sub(MESSAGE_GUTTER_WIDTH).max(1);
        if index == 0 && omitted > 0 {
            line.plain = format!("… {}", line.plain);
        }
        if UnicodeWidthStr::width(line.plain.as_str()) > limit || (index == 0 && omitted > 0) {
            line.plain = visible_tail_line(&line.plain, limit);
            line.styles.clear();
            line.links.clear();
        }
    }
    Some(preview)
}

fn finish_interrupted_markdown(
    out: &mut impl Write,
    color: bool,
    state: &mut OutputState,
) -> io::Result<()> {
    let preview_anchor = clear_assistant_markdown_preview(out, state)?;
    let rendered = state.markdown_stream.finish();
    let start = state.markdown_committed_lines.min(rendered.lines.len());
    if start < rendered.lines.len() {
        write_assistant_markdown_lines_at(
            out,
            color,
            &mut state.assistant_open,
            &rendered.lines[start..],
            preview_anchor,
        )?;
    }
    state.markdown_committed_lines = rendered.lines.len();
    Ok(())
}

fn conversation_content_columns(terminal_columns: usize) -> usize {
    terminal_columns
        .saturating_sub(MESSAGE_GUTTER_WIDTH)
        .saturating_sub(1)
        .max(1)
}

fn write_assistant_markdown_lines_at(
    out: &mut impl Write,
    color: bool,
    assistant_open: &mut bool,
    lines: &[RenderedLine],
    current_row_ready: bool,
) -> io::Result<()> {
    if lines.is_empty() {
        return Ok(());
    }
    if !*assistant_open {
        queue!(out, Print(message_gutter(assistant_bullet())))?;
        *assistant_open = true;
    } else {
        if !current_row_ready {
            queue!(out, Print(RAW_LINE_END))?;
        }
        queue!(out, Print("  "))?;
    }
    for (line_index, line) in lines.iter().enumerate() {
        if line_index > 0 {
            queue!(out, Print(RAW_LINE_END), Print("  "))?;
        }
        write_rendered_markdown_line(out, color, line)?;
    }
    Ok(())
}

fn write_rendered_markdown_line(
    out: &mut impl Write,
    color: bool,
    line: &RenderedLine,
) -> io::Result<()> {
    let mut boundaries = vec![0, line.plain.len()];
    for span in &line.styles {
        boundaries.extend([span.range.start, span.range.end]);
    }
    for link in &line.links {
        boundaries.extend([link.range.start, link.range.end]);
    }
    boundaries
        .retain(|boundary| *boundary <= line.plain.len() && line.plain.is_char_boundary(*boundary));
    boundaries.sort_unstable();
    boundaries.dedup();
    for range in boundaries.windows(2) {
        let start = range[0];
        let end = range[1];
        if start == end {
            continue;
        }
        if color {
            queue!(out, ResetColor, SetAttribute(Attribute::Reset))?;
            for span in line
                .styles
                .iter()
                .filter(|span| span.range.start <= start && span.range.end >= end)
            {
                match span.style {
                    TextStyle::Bold | TextStyle::Heading(_) => {
                        queue!(out, SetAttribute(Attribute::Bold))?;
                    }
                    TextStyle::Italic => queue!(out, SetAttribute(Attribute::Italic))?,
                    TextStyle::Underline => queue!(out, SetAttribute(Attribute::Underlined))?,
                    TextStyle::Quote => queue!(out, SetForegroundColor(Color::DarkGrey))?,
                    TextStyle::InlineCode | TextStyle::Code => {
                        queue!(out, SetForegroundColor(Color::Yellow))?;
                    }
                    TextStyle::Syntax(class) => {
                        let syntax = match class {
                            SyntaxClass::Keyword => Color::Blue,
                            SyntaxClass::String => Color::Green,
                            SyntaxClass::Number => Color::Magenta,
                            SyntaxClass::Comment => Color::DarkGrey,
                        };
                        queue!(out, SetForegroundColor(syntax))?;
                    }
                }
            }
        }
        let text = &line.plain[start..end];
        if let Some(link) = line
            .links
            .iter()
            .find(|link| link.range.start <= start && link.range.end >= end)
        {
            write!(out, "\x1b]8;;{}\x1b\\{}\x1b]8;;\x1b\\", link.target, text)?;
        } else {
            queue!(out, Print(text))?;
        }
    }
    if color {
        queue!(out, ResetColor, SetAttribute(Attribute::Reset))?;
    }
    Ok(())
}

fn close_assistant(out: &mut impl Write, state: &mut OutputState) {
    if state.assistant_open {
        let _ = queue!(out, Print(RAW_LINE_END));
        state.assistant_open = false;
    }
}

fn styled_status_frame(
    out: &mut impl Write,
    color: bool,
    glyph: &str,
    label: &str,
) -> io::Result<()> {
    if color {
        queue!(out, SetForegroundColor(Color::Blue))?;
    }
    let columns = terminal::size().map_or(80, |(columns, _)| usize::from(columns));
    queue!(
        out,
        Print(message_gutter(glyph)),
        Print(visible_line(label, conversation_content_columns(columns)))
    )?;
    if color {
        queue!(out, ResetColor)?;
    }
    out.flush()
}

fn muted_line(out: &mut impl Write, color: bool, line: &str) -> io::Result<()> {
    if color {
        queue!(out, SetForegroundColor(Color::DarkGrey))?;
    }
    queue!(out, Print(line), Print(RAW_LINE_END))?;
    if color {
        queue!(out, ResetColor)?;
    }
    out.flush()
}

fn format_duration(elapsed_ms: u128) -> String {
    if elapsed_ms < 1_000 {
        format!("{elapsed_ms}ms")
    } else {
        format!("{:.1}s", elapsed_ms as f64 / 1_000.0)
    }
}

fn plain_status_line(value: &str) -> String {
    let mut plain = String::with_capacity(value.len());
    let mut characters = value.chars().peekable();
    while let Some(character) = characters.next() {
        if character == '\u{1b}' && characters.peek() == Some(&'[') {
            characters.next();
            for parameter in characters.by_ref() {
                if parameter == 'm' {
                    break;
                }
            }
        } else if character.is_control() {
            plain.push(' ');
        } else {
            plain.push(character);
        }
    }
    plain.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn single_line(value: &str, limit: usize) -> String {
    let collapsed = value.split_whitespace().collect::<Vec<_>>().join(" ");
    visible_line(&sanitize_inline(&collapsed), limit)
}

fn prompt_footer_line(left: &str, token_usage: Option<(u64, bool)>, width: usize) -> String {
    let Some((tokens, estimated)) = token_usage else {
        return visible_line(left, width);
    };
    let right = format!("↓ {tokens} tokens{}", if estimated { " est." } else { "" });
    let right_width = UnicodeWidthStr::width(right.as_str());
    if right_width >= width {
        return visible_line(
            &format!("↓ {}{tokens} tokens", if estimated { "~" } else { "" }),
            width,
        );
    }
    let left = visible_line(left, width.saturating_sub(right_width + 1));
    let left_width = UnicodeWidthStr::width(left.as_str());
    format!(
        "{left}{}{right}",
        " ".repeat(width.saturating_sub(left_width + right_width))
    )
}

fn estimated_response_tokens(response_chars: usize) -> usize {
    response_chars.saturating_add(2) / 4
}

fn live_progress_status(state: &OutputState, width: usize) -> String {
    let (_, estimated) = state
        .live_output
        .unwrap_or((estimated_response_tokens(state.response_chars) as u64, true));
    progress_status(
        &state.progress_label,
        state
            .turn_started_at
            .map_or(Duration::ZERO, |at| at.elapsed()),
        state.output_counter.displayed,
        estimated,
        width,
    )
}

fn progress_status(
    label: &str,
    elapsed: Duration,
    tokens: u64,
    estimated: bool,
    width: usize,
) -> String {
    let metrics = format!(
        "({} · ↓ {tokens} tokens{})",
        format_duration(elapsed.as_millis()),
        if estimated { " est." } else { "" }
    );
    let metrics_width = UnicodeWidthStr::width(metrics.as_str());
    if metrics_width >= width {
        return visible_line(
            &format!("↓ {}{tokens} tokens", if estimated { "~" } else { "" }),
            width,
        );
    }
    let label_width = width.saturating_sub(metrics_width + 1);
    if label_width == 0 {
        return metrics;
    }
    format!(
        "{} {metrics}",
        visible_line(&format!("{label}…"), label_width)
    )
}

fn visible_line(value: &str, limit: usize) -> String {
    let value = sanitize_inline(value);
    if UnicodeWidthStr::width(value.as_str()) <= limit {
        return value;
    }
    if limit == 0 {
        return String::new();
    }
    let mut output = String::new();
    let mut width = 0usize;
    for grapheme in value.graphemes(true) {
        let grapheme_width = UnicodeWidthStr::width(grapheme);
        if width.saturating_add(grapheme_width).saturating_add(1) > limit {
            break;
        }
        output.push_str(grapheme);
        width = width.saturating_add(grapheme_width);
    }
    output.push('…');
    output
}

fn visible_tail_line(value: &str, limit: usize) -> String {
    let value = sanitize_inline(value);
    if UnicodeWidthStr::width(value.as_str()) <= limit {
        return value;
    }
    if limit == 0 {
        return String::new();
    }
    let mut graphemes = Vec::new();
    let mut width = 0usize;
    for grapheme in value.graphemes(true).rev() {
        let grapheme_width = UnicodeWidthStr::width(grapheme);
        if width.saturating_add(grapheme_width).saturating_add(1) > limit {
            break;
        }
        graphemes.push(grapheme);
        width = width.saturating_add(grapheme_width);
    }
    let mut output = String::from("…");
    for grapheme in graphemes.into_iter().rev() {
        output.push_str(grapheme);
    }
    output
}

fn queue_text_with_selection(
    out: &mut impl Write,
    visible: &str,
    global_start: usize,
    selection: Option<(usize, usize, bool)>,
) -> io::Result<()> {
    let Some((selection_start, selection_end, _)) = selection else {
        return queue!(out, Print(visible));
    };
    let global_end = global_start.saturating_add(visible.len());
    let selected_start = selection_start.max(global_start).min(global_end);
    let selected_end = selection_end.max(global_start).min(global_end);
    if selected_start >= selected_end {
        return queue!(out, Print(visible));
    }
    let mut local_start = selected_start.saturating_sub(global_start);
    let mut local_end = selected_end.saturating_sub(global_start);
    while local_start > 0 && !visible.is_char_boundary(local_start) {
        local_start -= 1;
    }
    while local_end < visible.len() && !visible.is_char_boundary(local_end) {
        local_end += 1;
    }
    queue!(
        out,
        Print(&visible[..local_start]),
        SetAttribute(Attribute::Reverse),
        Print(&visible[local_start..local_end]),
        SetAttribute(Attribute::NoReverse),
        Print(&visible[local_end..])
    )
}

fn sanitize_inline(value: &str) -> String {
    value
        .chars()
        .map(|character| {
            if character == '\t' {
                ' '
            } else if character.is_control() {
                '�'
            } else {
                character
            }
        })
        .collect()
}

fn sanitize_multiline(value: &str) -> String {
    value
        .chars()
        .map(|character| match character {
            '\n' => '\n',
            '\t' => ' ',
            _ if character.is_control() => '�',
            _ => character,
        })
        .collect()
}

fn bounded_error_lines(value: &str) -> Vec<String> {
    const MAX_ERROR_BYTES: usize = 8 * 1024;
    const MAX_ERROR_LINES: usize = 24;
    const MAX_ERROR_COLUMNS: usize = 400;
    let sanitized = sanitize_multiline(value);
    let mut end = sanitized.len().min(MAX_ERROR_BYTES);
    while !sanitized.is_char_boundary(end) {
        end = end.saturating_sub(1);
    }
    let mut lines = sanitized[..end]
        .lines()
        .take(MAX_ERROR_LINES)
        .map(|line| visible_line(line, MAX_ERROR_COLUMNS))
        .collect::<Vec<_>>();
    if lines.is_empty() {
        lines.push("Unknown request failure".to_owned());
    }
    if end < sanitized.len() || sanitized.lines().count() > MAX_ERROR_LINES {
        lines.push("… error details truncated".to_owned());
    }
    lines
}

fn sanitize_paste(value: &str) -> String {
    let normalized = value
        .replace("\r\n", "\n")
        .replace('\r', "\n")
        .replace('\t', "    ");
    sanitize_multiline(&strip_ansi_sequences(&normalized))
}

fn strip_ansi_sequences(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut stripped = Vec::with_capacity(bytes.len());
    let mut index = 0usize;
    while index < bytes.len() {
        if bytes[index] != 0x1b {
            stripped.push(bytes[index]);
            index += 1;
            continue;
        }
        index += 1;
        match bytes.get(index).copied() {
            Some(b'[') => {
                index += 1;
                while let Some(byte) = bytes.get(index).copied() {
                    index += 1;
                    if (0x40..=0x7e).contains(&byte) {
                        break;
                    }
                }
            }
            Some(b']') => {
                index += 1;
                while let Some(byte) = bytes.get(index).copied() {
                    index += 1;
                    if byte == 0x07 {
                        break;
                    }
                    if byte == 0x1b && bytes.get(index) == Some(&b'\\') {
                        index += 1;
                        break;
                    }
                }
            }
            Some(0x20..=0x2f) => {
                while bytes
                    .get(index)
                    .is_some_and(|byte| (0x20..=0x2f).contains(byte))
                {
                    index += 1;
                }
                if bytes
                    .get(index)
                    .is_some_and(|byte| (0x30..=0x7e).contains(byte))
                {
                    index += 1;
                }
            }
            Some(byte) if byte.is_ascii() => index += 1,
            // An incomplete escape before Unicode must not consume only the
            // first byte of its UTF-8 encoding. Drop ESC and preserve the text.
            Some(_) => {}
            None => {}
        }
    }
    String::from_utf8(stripped).expect("removing ASCII escape sequences preserves UTF-8")
}

fn synchronized_output_supported() -> bool {
    if std::env::var_os("TMUX").is_some() {
        return false;
    }
    let term_program = std::env::var("TERM_PROGRAM").unwrap_or_default();
    if matches!(
        term_program.as_str(),
        "iTerm.app" | "WezTerm" | "WarpTerminal" | "ghostty" | "contour" | "vscode" | "alacritty"
    ) {
        return true;
    }
    let term = std::env::var("TERM").unwrap_or_default();
    if term.contains("kitty")
        || term == "xterm-ghostty"
        || term.starts_with("foot")
        || term.contains("alacritty")
        || std::env::var_os("KITTY_WINDOW_ID").is_some()
        || std::env::var_os("ZED_TERM").is_some()
        || std::env::var_os("WT_SESSION").is_some()
    {
        return true;
    }
    std::env::var("VTE_VERSION")
        .ok()
        .and_then(|value| value.parse::<u32>().ok())
        .is_some_and(|version| version >= 6800)
}

fn previous_boundary(value: &str, index: usize) -> usize {
    value[..index]
        .grapheme_indices(true)
        .next_back()
        .map_or(0, |(boundary, _)| boundary)
}

fn next_boundary(value: &str, index: usize) -> usize {
    value[index..]
        .grapheme_indices(true)
        .nth(1)
        .map_or(value.len(), |(offset, _)| index + offset)
}

fn previous_word_boundary(value: &str, index: usize) -> usize {
    let mut cursor = index;
    while cursor > 0 {
        let previous = previous_boundary(value, cursor);
        if !value[previous..cursor].chars().all(char::is_whitespace) {
            break;
        }
        cursor = previous;
    }
    while cursor > 0 {
        let previous = previous_boundary(value, cursor);
        if value[previous..cursor].chars().all(char::is_whitespace) {
            break;
        }
        cursor = previous;
    }
    cursor
}

fn next_word_boundary(value: &str, index: usize) -> usize {
    let mut cursor = index;
    while cursor < value.len() {
        let next = next_boundary(value, cursor);
        if !value[cursor..next].chars().all(char::is_whitespace) {
            break;
        }
        cursor = next;
    }
    while cursor < value.len() {
        let next = next_boundary(value, cursor);
        if value[cursor..next].chars().all(char::is_whitespace) {
            break;
        }
        cursor = next;
    }
    cursor
}

fn composer_text_width() -> usize {
    terminal::size()
        .map(|(width, _)| usize::from(width).max(4).saturating_sub(3).max(1))
        .unwrap_or(77)
}

fn move_visual_vertical(value: &str, index: usize, direction: i8, width: usize) -> Option<usize> {
    let rows = wrapped_input_rows(value, width);
    let current = wrapped_cursor_row(&rows, index);
    let target = if direction < 0 {
        current.checked_sub(1)?
    } else {
        let next = current.saturating_add(1);
        (next < rows.len()).then_some(next)?
    };
    let current_row = &rows[current];
    let desired_width = UnicodeWidthStr::width(&value[current_row.byte_start..index]);
    let target_row = &rows[target];
    let mut target_index = target_row.byte_start;
    let mut used = 0usize;
    for (offset, grapheme) in
        value[target_row.byte_start..target_row.byte_end].grapheme_indices(true)
    {
        let grapheme_width = UnicodeWidthStr::width(grapheme).max(1);
        if used.saturating_add(grapheme_width) > desired_width {
            break;
        }
        used = used.saturating_add(grapheme_width);
        target_index = target_row.byte_start + offset + grapheme.len();
    }
    Some(target_index)
}

#[cfg(test)]
fn move_vertical(value: &str, index: usize, direction: i8) -> usize {
    let current_start = line_start(value, index);
    let target = if direction < 0 {
        if current_start == 0 {
            return index;
        }
        let target_end = current_start - 1;
        (line_start(value, target_end), target_end)
    } else {
        let current_end = line_end(value, index);
        if current_end == value.len() {
            return index;
        }
        let target_start = current_end + 1;
        (target_start, line_end(value, target_start))
    };
    let desired_width = UnicodeWidthStr::width(&value[current_start..index]);
    let mut target_index = target.0;
    let mut width = 0usize;
    for (offset, grapheme) in value[target.0..target.1].grapheme_indices(true) {
        let grapheme_width = UnicodeWidthStr::width(grapheme);
        if width.saturating_add(grapheme_width) > desired_width {
            break;
        }
        width = width.saturating_add(grapheme_width);
        target_index = target.0 + offset + grapheme.len();
    }
    target_index
}

fn line_start(value: &str, index: usize) -> usize {
    value[..index]
        .rfind('\n')
        .map_or(0, |position| position + 1)
}

fn line_end(value: &str, index: usize) -> usize {
    value[index..]
        .find('\n')
        .map_or(value.len(), |offset| index + offset)
}

fn mode_label(mode: PermissionMode) -> &'static str {
    match mode {
        PermissionMode::Default => "default",
        PermissionMode::AcceptEdits => "accept edits",
        PermissionMode::Plan => "plan",
        PermissionMode::BypassPermissions => "bypass permissions",
        PermissionMode::DontAsk => "don't ask",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn active_composer_yields_event_reader_to_permission_dialogs() {
        let _modal = terminal_modal_slot().lock().unwrap();
        let mut input = ActiveTurnInput {
            ui: ConversationUi {
                inner: Arc::new(Mutex::new(OutputState::default())),
                progress_epoch: Arc::new(AtomicU64::new(0)),
                color: false,
            },
            raw_guard: None,
            buffer: "draft".to_owned(),
            cursor_byte: 5,
            hint: String::new(),
            fullscreen_wheel_epoch: Instant::now(),
            active: false,
        };
        assert_eq!(input.poll().unwrap(), None);
        assert_eq!(input.buffer, "draft");
    }

    #[test]
    fn tool_results_preserve_multiline_output_and_bound_the_fold() {
        assert_eq!(
            tool_result_lines("one\ntwo\nthree\nfour", 80, false),
            ["  ⎿  one", "     two", "     three", "     four"]
        );
        let folded = tool_result_lines("one\ntwo\nthree\nfour\nfive", 80, false);
        assert_eq!(&folded[..3], ["  ⎿  one", "     two", "     three"]);
        assert!(folded[3].contains("2 more lines"));
        for columns in [8, 20, 80] {
            let lines =
                tool_result_lines("\u{1b}[31m中文👩‍💻\u{1b}[0m\n\tsecond line", columns, false);
            assert!(
                lines
                    .iter()
                    .all(|line| UnicodeWidthStr::width(line.as_str()) < columns)
            );
            assert!(!lines.join("\n").contains('\u{1b}'));
        }
    }

    #[cfg(unix)]
    #[test]
    fn terminal_disconnect_probe_detects_hangup_without_consuming_input() {
        let mut descriptors = [-1; 2];
        assert_eq!(unsafe { libc::pipe(descriptors.as_mut_ptr()) }, 0);
        let reader = unsafe { OwnedFd::from_raw_fd(descriptors[0]) };
        let writer = unsafe { OwnedFd::from_raw_fd(descriptors[1]) };

        assert!(!terminal_fd_disconnected(reader.as_raw_fd(), Duration::ZERO).unwrap());
        drop(writer);
        assert!(terminal_fd_disconnected(reader.as_raw_fd(), Duration::from_secs(1)).unwrap());
    }

    #[test]
    fn permission_prompt_is_structured_complete_and_width_bounded() {
        let lines = permission_prompt_lines(
            "Bash",
            &serde_json::json!({
                "command":"cargo test --all-targets && cargo clippy --all-targets",
                "description":"Run project checks",
                "timeout_ms":120000
            }),
            "Run project checks",
            true,
            0,
            48,
        );
        let rendered = lines
            .iter()
            .map(|line| line.text.as_str())
            .collect::<Vec<_>>()
            .join("\n");
        assert!(
            rendered.contains("Bash · Permission required"),
            "{rendered}"
        );
        assert!(rendered.contains("Do you want to proceed?"), "{rendered}");
        assert!(rendered.contains("❯ 1. Yes · allow once"), "{rendered}");
        assert!(rendered.contains("Esc deny"), "{rendered}");
        assert!(!rendered.contains("Proposed action"), "{rendered}");
        assert!(!rendered.contains("{\"command\""), "{rendered}");
        assert_eq!(rendered.matches("Run project checks").count(), 1);
        assert_eq!(rendered.matches("cargo test").count(), 1);
        assert!(rendered.contains("Timeout Ms"), "{rendered}");
        assert!(rendered.contains("120000"), "{rendered}");
        assert!(
            lines
                .iter()
                .all(|line| UnicodeWidthStr::width(line.text.as_str()) <= 48)
        );
    }

    struct TestScreen {
        cells: Vec<Vec<char>>,
        row: usize,
        column: usize,
        width: usize,
    }

    impl TestScreen {
        fn new(width: usize, height: usize) -> Self {
            Self {
                cells: vec![vec![' '; width]; height],
                row: 0,
                column: 0,
                width,
            }
        }

        fn feed(&mut self, bytes: &[u8]) {
            let mut index = 0usize;
            while index < bytes.len() {
                match bytes[index] {
                    b'\r' => {
                        self.column = 0;
                        index += 1;
                    }
                    b'\n' => {
                        self.row = (self.row + 1).min(self.cells.len() - 1);
                        index += 1;
                    }
                    0x1b if bytes.get(index + 1) == Some(&b'[') => {
                        let start = index + 2;
                        let mut end = start;
                        while end < bytes.len() && !(0x40..=0x7e).contains(&bytes[end]) {
                            end += 1;
                        }
                        assert!(end < bytes.len(), "unterminated CSI sequence");
                        let command = bytes[end];
                        let parameters = std::str::from_utf8(&bytes[start..end]).unwrap();
                        let first = parameters
                            .trim_start_matches('?')
                            .split(';')
                            .next()
                            .filter(|value| !value.is_empty())
                            .and_then(|value| value.parse::<usize>().ok())
                            .unwrap_or(1);
                        match command {
                            b'A' => self.row = self.row.saturating_sub(first),
                            b'B' => {
                                self.row = (self.row + first).min(self.cells.len() - 1);
                            }
                            b'G' => self.column = first.saturating_sub(1).min(self.width - 1),
                            b'J' => {
                                for column in self.column..self.width {
                                    self.cells[self.row][column] = ' ';
                                }
                                for row in self.row + 1..self.cells.len() {
                                    self.cells[row].fill(' ');
                                }
                            }
                            b'm' | b'h' | b'l' => {}
                            _ => panic!("unsupported CSI command: {command:?}"),
                        }
                        index = end + 1;
                    }
                    _ => {
                        let character = std::str::from_utf8(&bytes[index..])
                            .unwrap()
                            .chars()
                            .next()
                            .unwrap();
                        let character_width =
                            unicode_width::UnicodeWidthChar::width(character).unwrap_or_default();
                        if character_width > 0 {
                            if self.column.saturating_add(character_width) > self.width {
                                self.row = (self.row + 1).min(self.cells.len() - 1);
                                self.column = 0;
                            }
                            self.cells[self.row][self.column] = character;
                            for offset in 1..character_width {
                                self.cells[self.row][self.column + offset] = ' ';
                            }
                            self.column += character_width;
                            if self.column == self.width {
                                self.row = (self.row + 1).min(self.cells.len() - 1);
                                self.column = 0;
                            }
                        }
                        index += character.len_utf8();
                    }
                }
            }
        }

        fn lines(&self) -> Vec<String> {
            self.cells
                .iter()
                .map(|line| line.iter().collect::<String>().trim_end().to_owned())
                .filter(|line| !line.is_empty())
                .collect()
        }
    }

    #[test]
    fn navigation_uses_grapheme_boundaries() {
        let value = "a界b";
        assert_eq!(next_boundary(value, 0), 1);
        assert_eq!(next_boundary(value, 1), 4);
        assert_eq!(previous_boundary(value, 4), 1);

        let combined = "e\u{301}x";
        assert_eq!(next_boundary(combined, 0), "e\u{301}".len());
        assert_eq!(previous_boundary(combined, "e\u{301}".len()), 0);

        let family = "👨‍👩‍👧‍👦!";
        assert_eq!(next_boundary(family, 0), "👨‍👩‍👧‍👦".len());
        assert_eq!(previous_boundary(family, "👨‍👩‍👧‍👦".len()), 0);

        let words = "one  two";
        assert_eq!(previous_word_boundary(words, words.len()), 5);
        assert_eq!(previous_word_boundary(words, 5), 0);
        assert_eq!(next_word_boundary(words, 0), 3);
        assert_eq!(next_word_boundary(words, 3), words.len());

        let multiline = "ab\n你界x\nz";
        assert_eq!(move_vertical(multiline, 2, 1), "ab\n你".len());
        assert_eq!(
            move_vertical(multiline, "ab\n你界".len(), 1),
            multiline.len()
        );
        assert_eq!(move_vertical(multiline, multiline.len(), -1), "ab\n".len());
    }

    #[test]
    fn wrapped_input_rows_drive_cursor_and_visual_vertical_navigation() {
        let value = "ab你cd\nxyz";
        let rows = wrapped_input_rows(value, 4);
        assert_eq!(
            rows,
            vec![
                WrappedInputRow {
                    logical_line: 0,
                    byte_start: 0,
                    byte_end: "ab你".len(),
                },
                WrappedInputRow {
                    logical_line: 0,
                    byte_start: "ab你".len(),
                    byte_end: "ab你cd".len(),
                },
                WrappedInputRow {
                    logical_line: 1,
                    byte_start: "ab你cd\n".len(),
                    byte_end: value.len(),
                },
            ]
        );
        assert_eq!(wrapped_cursor_row(&rows, "ab你".len()), 1);
        assert_eq!(
            move_visual_vertical(value, "ab".len(), 1, 4),
            Some("ab你cd".len())
        );
        assert_eq!(
            move_visual_vertical(value, "ab你cd".len(), -1, 4),
            Some("ab".len())
        );
        assert_eq!(move_visual_vertical(value, 0, -1, 4), None);
        assert_eq!(move_visual_vertical(value, value.len(), 1, 4), None);
    }

    #[test]
    fn token_animation_counts_small_batches_one_at_a_time_and_stops() {
        let now = Instant::now();
        let mut counter = SmoothedTokenCount::default();
        counter.retarget(5, now);
        counter.retarget(5, now + Duration::from_millis(5));
        assert_eq!(counter.advance(now + Duration::from_millis(19)), 0);
        for token in 1..=5 {
            assert_eq!(
                counter.advance(now + Duration::from_millis(token * 20)),
                token
            );
        }
        assert_eq!(counter.advance(now + Duration::from_secs(30)), 5);
        counter.retarget(8, now + Duration::from_secs(31));
        assert_eq!(
            counter.advance(now + Duration::from_secs(31) + TOKEN_ANIMATION_FRAME),
            6
        );
    }

    #[test]
    fn token_animation_bounds_backlog_without_overshoot_or_deadline_extension() {
        let now = Instant::now();
        let mut counter = SmoothedTokenCount::default();
        counter.retarget(100_000, now);
        assert_eq!(counter.advance(now + TOKEN_ANIMATION_FRAME), 1);
        let mut previous = 1;
        for frame in 2..=30 {
            let at = now + Duration::from_millis(frame * 20);
            counter.retarget(100_000 + frame, at);
            let shown = counter.advance(at);
            assert!((previous..=100_000 + frame).contains(&shown));
            previous = shown;
        }
        assert_eq!(previous, 100_030);
        counter.retarget(7, now + Duration::from_secs(1));
        assert_eq!(
            counter.displayed, 7,
            "downward usage correction must apply immediately"
        );
        counter.retarget(u64::MAX, now + Duration::from_secs(2));
        assert_eq!(counter.advance(now + Duration::from_secs(3)), u64::MAX);
    }

    #[test]
    fn token_animation_completion_skips_the_remaining_animation() {
        let now = Instant::now();
        let mut counter = SmoothedTokenCount::default();
        counter.retarget(30, now);
        assert_eq!(counter.advance(now + TOKEN_ANIMATION_FRAME), 1);
        counter.snap(77);
        assert_eq!(counter.advance(now + TOKEN_CATCH_UP_LIMIT), 77);
        assert!(counter.deadline.is_none());
    }

    #[test]
    fn live_response_tokens_follow_source_rounding_and_footer_alignment() {
        assert_eq!(estimated_response_tokens(0), 0);
        assert_eq!(estimated_response_tokens(1), 0);
        assert_eq!(estimated_response_tokens(2), 1);
        assert_eq!(estimated_response_tokens(6), 2);
        assert_eq!(estimated_response_tokens(40), 10);

        let footer = prompt_footer_line("  ? for shortcuts", Some((7, false)), 40);
        assert!(footer.starts_with("  ? for shortcuts"), "{footer:?}");
        assert!(footer.ends_with("↓ 7 tokens"), "{footer:?}");
        assert_eq!(UnicodeWidthStr::width(footer.as_str()), 40);

        let narrow = prompt_footer_line("  ? for shortcuts", Some((123, false)), 20);
        assert_eq!(UnicodeWidthStr::width(narrow.as_str()), 20);
        assert!(narrow.ends_with("↓ 123 tokens"), "{narrow}");
        let estimated = prompt_footer_line("A long mode hint", Some((900, true)), 24);
        assert!(estimated.ends_with("↓ 900 tokens est."), "{estimated}");

        for width in [18, 24, 40, 80] {
            let status = progress_status(
                "Running several tools with long names",
                Duration::from_secs(7),
                175,
                false,
                width,
            );
            assert!(status.contains("↓ 175 tokens"), "{status:?}");
            assert!(UnicodeWidthStr::width(status.as_str()) <= width);
        }
    }

    #[test]
    fn spinner_frames_follow_source_platform_variants() {
        assert_eq!(
            spinner_frames_for(None, true),
            ["·", "✢", "✳", "✶", "✻", "✽", "✽", "✻", "✶", "✳", "✢", "·"]
        );
        assert_eq!(
            spinner_frames_for(Some("xterm-ghostty"), true),
            ["·", "✢", "✳", "✶", "✻", "*", "*", "✻", "✶", "✳", "✢", "·"]
        );
        assert_eq!(
            spinner_frames_for(None, false),
            ["·", "✢", "*", "✶", "✻", "✽", "✽", "✻", "✶", "*", "✢", "·"]
        );
    }

    #[test]
    fn paste_preserves_unicode_after_incomplete_escape_sequences() {
        for text in ["\u{1b}中文", "\u{1b}👩‍💻", "\u{1b}é", "\u{1b}界tail"] {
            assert_eq!(sanitize_paste(text), text.trim_start_matches('\u{1b}'));
        }
        assert_eq!(sanitize_paste("a\u{1b}[31m中\u{1b}[0mz"), "a中z");
    }

    #[test]
    fn streamed_markdown_preserves_crlf_and_code_tabs_across_deltas() {
        let mut state = OutputState::default();
        for delta in ["```text\r", "\n\t中文\r", "\n```\r\n"] {
            append_bounded_fullscreen_stream(&mut state, delta);
        }
        assert_eq!(state.markdown_stream.finish().plain_text(), "    中文");
    }

    #[test]
    fn long_status_is_bounded() {
        assert_eq!(visible_line("abcdefgh", 5), "abcd…");
        assert_eq!(visible_line("你好世界", 5), "你好…");
        assert_eq!(single_line("a\n b\t c", 20), "a b c");
        assert_eq!(sanitize_inline("safe\u{1b}[2Jtext"), "safe�[2Jtext");
        assert_eq!(sanitize_multiline("a\nb\u{7}"), "a\nb�");
        assert_eq!(
            sanitize_paste("a\r\nb\rc\t\u{1b}[31mred\u{1b}[0m\u{7}"),
            "a\nb\nc    red�"
        );
        assert_eq!(
            sanitize_paste("open\u{1b}]8;;opaque-target\u{7}link\u{1b}]8;;\u{1b}\\"),
            "openlink"
        );

        let lines = bounded_error_lines("first\nsecond\u{1b}[2J");
        assert_eq!(lines, ["first", "second�[2J"]);
        let oversized = (0..30)
            .map(|index| format!("line-{index}"))
            .collect::<Vec<_>>()
            .join("\n");
        let lines = bounded_error_lines(&oversized);
        assert_eq!(lines.len(), 25);
        assert_eq!(lines.last().unwrap(), "… error details truncated");
    }

    #[test]
    fn inline_stream_markdown_renders_styles_instead_of_literal_markers() {
        let mut stream = StreamingMarkdown::new(MarkdownRenderOptions {
            columns: 80,
            syntax_highlighting: true,
        });
        stream.append("**Bold** and `code`\n");
        let rendered = stream.finish();
        let mut output = Vec::new();
        let mut assistant_open = false;
        write_assistant_markdown_lines_at(
            &mut output,
            true,
            &mut assistant_open,
            &rendered.lines,
            false,
        )
        .unwrap();
        let output = String::from_utf8(output).unwrap();
        assert!(output.contains("Bold"), "{output:?}");
        assert!(output.contains("code"), "{output:?}");
        assert!(!output.contains("**Bold**"), "{output:?}");
        assert!(!output.contains("`code`"), "{output:?}");
        assert!(output.contains("\u{1b}[1m"), "{output:?}");
    }

    #[test]
    fn inline_stream_markdown_is_not_truncated_by_fullscreen_cache_limit() {
        let mut state = OutputState::default();
        let delta = format!("{}TAIL", "x".repeat(MAX_FULLSCREEN_STREAM_BYTES + 1));
        append_bounded_fullscreen_stream(&mut state, &delta);
        assert_eq!(state.fullscreen_stream.len(), MAX_FULLSCREEN_STREAM_BYTES);
        assert!(
            state
                .markdown_stream
                .finish()
                .plain_text()
                .ends_with("TAIL")
        );
    }

    #[test]
    fn unstable_markdown_preview_stays_inside_the_available_rows() {
        let lines = (0..20)
            .map(|index| RenderedLine {
                plain: format!("long preview line {index}"),
                ..RenderedLine::default()
            })
            .collect::<Vec<_>>();
        let preview = bounded_markdown_preview(&lines, 20, 3).unwrap();
        assert!(rendered_markdown_rows(&preview, 20) <= 3);
        assert!(preview.first().unwrap().plain.starts_with('…'));
    }

    #[test]
    fn active_turn_input_keeps_two_rules_without_saved_cursor_slots() {
        let frame = render_active_turn_input_frame("", 0, "esc to interrupt", false).unwrap();
        let rendered = String::from_utf8(frame.bytes).unwrap();

        assert_eq!(frame.rows, 4);
        assert_eq!(frame.cursor_row, 1);
        assert_eq!(rendered.matches(RAW_LINE_END).count(), 3);
        assert!(rendered.matches('─').count() >= 2, "{rendered:?}");
        assert!(
            rendered.contains("❯ Send a follow-up message"),
            "{rendered:?}"
        );
        assert!(rendered.contains("\r\n  esc to interrupt"), "{rendered:?}");
        assert!(!rendered.contains("\u{1b}7"), "{rendered:?}");
        assert!(!rendered.contains("\u{1b}8"), "{rendered:?}");
    }

    #[test]
    fn multiline_active_composer_restores_the_status_anchor() {
        let mut state = OutputState {
            status_open: true,
            ..OutputState::default()
        };
        let mut bytes = b"Working".to_vec();
        state.active_turn_input =
            Some(render_active_turn_input_frame("", 0, "esc", false).unwrap());
        resume_inline_active_turn_input(&mut bytes, &mut state).unwrap();
        for text in ["line one\nline two", ""] {
            suspend_inline_active_turn_input(&mut bytes, &mut state).unwrap();
            state.active_turn_input =
                Some(render_active_turn_input_frame(text, text.len(), "esc", false).unwrap());
            resume_inline_active_turn_input(&mut bytes, &mut state).unwrap();
        }
        suspend_inline_active_turn_input(&mut bytes, &mut state).unwrap();
        clear_status(&mut bytes, &mut state);
        bytes.extend_from_slice(b"Done");
        let mut terminal = vt100::Parser::new(24, 80, 100);
        terminal.process(&bytes);
        let rendered = terminal.screen().contents();
        assert_eq!(rendered.trim(), "Done", "{rendered}");
    }

    #[test]
    fn conversation_rows_share_a_two_column_message_gutter() {
        for glyph in [assistant_bullet(), "●", "·", "✢", "✳", "✶", "✻", "✽", "*"] {
            assert_eq!(
                UnicodeWidthStr::width(message_gutter(glyph).as_str()),
                MESSAGE_GUTTER_WIDTH,
                "unexpected gutter width for {glyph:?}"
            );
        }

        let lines = [
            RenderedLine {
                plain: "first".to_owned(),
                ..RenderedLine::default()
            },
            RenderedLine {
                plain: "second".to_owned(),
                ..RenderedLine::default()
            },
        ];
        let mut output = Vec::new();
        let mut assistant_open = false;
        write_assistant_markdown_lines_at(&mut output, false, &mut assistant_open, &lines, false)
            .unwrap();
        assert_eq!(
            String::from_utf8(output).unwrap(),
            format!(
                "{}first{RAW_LINE_END}  second",
                message_gutter(assistant_bullet())
            )
        );

        let mut status = Vec::new();
        styled_status_frame(&mut status, false, "✻", "Working…").unwrap();
        assert_eq!(
            UnicodeWidthStr::width(
                String::from_utf8(status)
                    .unwrap()
                    .strip_suffix("Working…")
                    .unwrap()
            ),
            MESSAGE_GUTTER_WIDTH
        );
    }

    #[test]
    fn picker_descriptions_start_in_one_display_column() {
        let options = [
            ModelOption {
                value: "auto".to_owned(),
                display_name: "Model default".to_owned(),
                description: "Preserve the model policy".to_owned(),
            },
            ModelOption {
                value: "low".to_owned(),
                display_name: "Low".to_owned(),
                description: "Prefer a shorter budget".to_owned(),
            },
            ModelOption {
                value: "medium".to_owned(),
                display_name: "Medium".to_owned(),
                description: "Use a balanced budget".to_owned(),
            },
            ModelOption {
                value: "max".to_owned(),
                display_name: "Maximum".to_owned(),
                description: "Request the largest budget".to_owned(),
            },
        ];
        let index_width = options.len().to_string().len();
        let label_width =
            picker_label_column_width(&options, "auto", 0, options.len(), index_width);
        let description_columns = options
            .iter()
            .enumerate()
            .map(|(index, option)| {
                let line = picker_option_line(
                    index,
                    index_width,
                    if index == 1 { "›" } else { " " },
                    option,
                    "auto",
                    label_width,
                );
                let description_start = line.find(option.description.as_str()).unwrap();
                UnicodeWidthStr::width(&line[..description_start])
            })
            .collect::<Vec<_>>();
        assert!(
            description_columns
                .windows(2)
                .all(|columns| columns[0] == columns[1]),
            "description columns differed: {description_columns:?}"
        );
    }

    #[test]
    fn workspace_search_frames_are_responsive_and_control_free() {
        let item = WorkspaceSearchItem {
            path: "src/workspace_search.rs".to_owned(),
            line: Some(42),
            text: "provider-neutral search result".to_owned(),
        };
        let mut state =
            WorkspaceSearchDialogState::new(WorkspaceSearchKind::GlobalSearch, vec![item.clone()]);
        state.query = "search".to_owned();
        state.preview = Some(WorkspacePreview {
            title: workspace_item_label(&item),
            lines: vec![">    42  provider-neutral search result".to_owned()],
            truncated: false,
        });
        state.fit_terminal(140, 30);
        let wide = render_workspace_search_frame(&state, 140, 30);
        assert!(wide.lines().iter().any(|line| line.contains(" │ Preview")));
        assert!(
            wide.lines()
                .iter()
                .all(|line| !line.chars().any(char::is_control))
        );

        state.fit_terminal(72, 22);
        let narrow = render_workspace_search_frame(&state, 72, 22);
        assert!(
            narrow
                .lines()
                .iter()
                .any(|line| line == "Preview · src/workspace_search.rs:42")
        );
        assert!(
            narrow
                .lines()
                .iter()
                .all(|line| UnicodeWidthStr::width(line.as_str()) <= 72)
        );
    }

    #[test]
    fn workspace_search_query_rejects_controls_and_stays_byte_bounded() {
        let mut query = String::new();
        assert!(append_workspace_query(&mut query, "alpha\n\tbeta"));
        assert_eq!(query, "alpha beta");
        assert!(append_workspace_query(&mut query, &"界".repeat(200)));
        assert!(query.len() <= MAX_WORKSPACE_SEARCH_QUERY_BYTES);
        assert!(query.is_char_boundary(query.len()));
    }

    #[test]
    fn transcript_search_is_case_insensitive_and_tracks_each_occurrence() {
        let lines = ["Alpha beta ALPHA".to_owned(), "unrelated".to_owned()];
        let refs = lines.iter().collect::<Vec<_>>();
        assert_eq!(
            transcript_matches(&refs, "alpha"),
            [
                TranscriptMatch {
                    line: 0,
                    start: 0,
                    end: 5,
                },
                TranscriptMatch {
                    line: 0,
                    start: 11,
                    end: 16,
                },
            ]
        );
    }

    fn test_commands() -> Vec<SlashCommandSuggestion> {
        vec![
            SlashCommandSuggestion {
                name: "clear".into(),
                aliases: Vec::new(),
                description: "Clear conversation".into(),
                argument_hint: None,
                execute_on_enter: true,
                argument_candidates: Vec::new(),
            },
            SlashCommandSuggestion {
                name: "exit".into(),
                aliases: Vec::new(),
                description: "Exit session".into(),
                argument_hint: None,
                execute_on_enter: true,
                argument_candidates: Vec::new(),
            },
            SlashCommandSuggestion {
                name: "model".into(),
                aliases: Vec::new(),
                description: "Set model".into(),
                argument_hint: Some("[model]".into()),
                execute_on_enter: true,
                argument_candidates: vec!["opus".into(), "sonnet".into()],
            },
        ]
    }

    #[test]
    fn slash_command_suggestions_filter_alias_and_arguments() {
        let commands = test_commands();
        assert_eq!(
            command_matches("/", &commands)
                .iter()
                .map(|command| command.name.as_str())
                .collect::<Vec<_>>(),
            vec!["clear", "exit", "model"]
        );
        assert_eq!(command_matches("/mo", &commands)[0].name, "model");
        assert_eq!(command_matches("/modle", &commands)[0].name, "model");
        assert_eq!(command_matches("/ex", &commands)[0].name, "exit");
        assert!(command_matches("/quit", &commands).is_empty());
        assert!(command_matches("/model ", &commands).is_empty());
        assert!(command_matches("/model custom", &commands).is_empty());
        assert_eq!(command_argument_hint("/model ", &commands), Some("[model]"));
        let (token, candidates) = argument_matches("/model so", "/model so".len(), &commands)
            .expect("model arguments complete");
        assert_eq!(token.query, "so");
        assert_eq!(
            candidates
                .iter()
                .map(|candidate| candidate.as_str())
                .collect::<Vec<_>>(),
            ["sonnet"]
        );
    }

    #[test]
    fn large_paste_placeholders_expand_losslessly_and_prune_when_removed() {
        let pasted = format!("{}\n{}", "alpha".repeat(100), "界".repeat(200));
        let placeholder = pasted_text_placeholder(7, &pasted);
        assert_eq!(placeholder, "[Pasted text #7 +1 lines]");

        let buffer = format!("before {placeholder} after");
        let mut pasted_texts = Arc::new(HashMap::from([(7, pasted.clone())]));
        assert_eq!(
            expand_pasted_text_refs(&buffer, &pasted_texts),
            format!("before {pasted} after")
        );

        prune_pasted_texts("placeholder deleted", &mut pasted_texts);
        assert!(pasted_texts.is_empty());
        assert_eq!(expand_pasted_text_refs(&buffer, &pasted_texts), buffer);
    }

    #[test]
    fn mid_input_slash_completion_requires_a_token_boundary() {
        let commands = test_commands();
        assert_eq!(
            mid_input_command_completion("please /mo", "please /mo".len(), &commands),
            Some(MidInputCommandCompletion {
                command_start: "please /".len(),
                command_end: "please /mo".len(),
                name: "model".to_owned(),
            })
        );
        assert!(mid_input_command_completion("/mo", 3, &commands).is_none());
        assert!(
            mid_input_command_completion("path/to/mo", "path/to/mo".len(), &commands).is_none()
        );
        assert!(
            mid_input_command_completion("please /model", "please /model".len(), &commands)
                .is_none()
        );
        assert!(
            mid_input_command_completion("please /mo later", "please /mo later".len(), &commands)
                .is_none()
        );
    }

    #[test]
    fn file_tokens_respect_boundaries_quotes_and_unicode() {
        assert!(file_token_at_cursor("x@src", "x@src".len()).is_none());
        assert_eq!(
            file_token_at_cursor("see (@src/模", "see (@src/模".len()),
            Some(FileToken {
                start: "see (".len(),
                end: "see (@src/模".len(),
                query: "src/模".to_owned(),
                quoted: false,
            })
        );
        assert_eq!(
            file_token_at_cursor("open @\"目录/含 空", "open @\"目录/含 空".len()),
            Some(FileToken {
                start: "open ".len(),
                end: "open @\"目录/含 空".len(),
                query: "目录/含 空".to_owned(),
                quoted: true,
            })
        );
        assert_eq!(
            file_token_at_cursor("open @\"a\\\"b", "open @\"a\\\"b".len())
                .expect("escaped quote remains open")
                .query,
            "a\"b"
        );
        assert!(file_token_at_cursor("open @\"closed\"", "open @\"closed\"".len()).is_none());
        let before_closing_quote = "open @\"closed".len();
        assert_eq!(
            file_token_at_cursor("open @\"closed\"", before_closing_quote)
                .expect("cursor before closing quote")
                .query,
            "closed"
        );
    }

    #[test]
    fn file_matching_completion_and_references_are_bounded() {
        let files = (0..4_200)
            .map(|index| FileSuggestion {
                display_path: format!("src/file-{index:04}.rs"),
                is_dir: false,
            })
            .collect::<Vec<_>>();
        let token = FileToken {
            start: 0,
            end: "@src/".len(),
            query: "src/".to_owned(),
            quoted: false,
        };
        let matches = file_matches(&token, &files);
        assert_eq!(matches.len(), MAX_FILE_SUGGESTIONS);
        assert_eq!(matches.last().unwrap().display_path, "src/file-0099.rs");

        let fuzzy_files = [
            FileSuggestion {
                display_path: "src/terminal_renderer.rs".to_owned(),
                is_dir: false,
            },
            FileSuggestion {
                display_path: "docs/other.md".to_owned(),
                is_dir: false,
            },
        ];
        let fuzzy_token = FileToken {
            start: 0,
            end: "@tmrnd".len(),
            query: "tmrnd".to_owned(),
            quoted: false,
        };
        assert_eq!(
            file_matches(&fuzzy_token, &fuzzy_files)[0].display_path,
            "src/terminal_renderer.rs"
        );

        let unicode = [
            FileSuggestion {
                display_path: "目录/模型.rs".to_owned(),
                is_dir: false,
            },
            FileSuggestion {
                display_path: "目录/模块.rs".to_owned(),
                is_dir: false,
            },
        ];
        assert_eq!(
            common_file_prefix(&unicode.iter().collect::<Vec<_>>()),
            "目录/模"
        );

        let mut plain = "inspect @src/ma later".to_owned();
        let cursor = "inspect @src/ma".len();
        let token = file_token_at_cursor(&plain, cursor).unwrap();
        let cursor = replace_file_token(&mut plain, cursor, &token, "src/main.rs", false, false);
        assert_eq!(plain, "inspect @src/main.rs later");
        assert_eq!(cursor, "inspect @src/main.rs".len());

        let mut quoted_dir = "open @\"my d".to_owned();
        let cursor = quoted_dir.len();
        let token = file_token_at_cursor(&quoted_dir, cursor).unwrap();
        let cursor = replace_file_token(&mut quoted_dir, cursor, &token, "my dir", true, false);
        assert_eq!(quoted_dir, "open @\"my dir/\"");
        assert_eq!(cursor, quoted_dir.len() - 1);

        let mut spaced_file = "open @my".to_owned();
        let cursor = spaced_file.len();
        let token = file_token_at_cursor(&spaced_file, cursor).unwrap();
        let cursor = replace_file_token(
            &mut spaced_file,
            cursor,
            &token,
            "my file.txt",
            false,
            false,
        );
        assert_eq!(spaced_file, "open @\"my file.txt\"");
        assert_eq!(cursor, spaced_file.len());

        let mut middle = "inspect @README.md later".to_owned();
        let cursor = "inspect @READ".len();
        let token = file_token_at_cursor(&middle, cursor).expect("middle-of-token reference");
        assert_eq!(token.end, "inspect @README.md".len());
        let cursor = replace_file_token(&mut middle, cursor, &token, "README.md", false, false);
        assert_eq!(middle, "inspect @README.md later");
        assert_eq!(cursor, "inspect @README.md".len());

        let mut middle_quoted = "open @\"my file.txt\" later".to_owned();
        let cursor = "open @\"my fi".len();
        let token =
            file_token_at_cursor(&middle_quoted, cursor).expect("middle-of-quoted reference");
        assert_eq!(token.end, "open @\"my file.txt\"".len());
        replace_file_token(
            &mut middle_quoted,
            cursor,
            &token,
            "my file.txt",
            false,
            false,
        );
        assert_eq!(middle_quoted, "open @\"my file.txt\" later");
    }

    #[test]
    fn history_search_is_bounded_deduplicated_and_never_matches_oversized_entries() {
        let oversized = "x".repeat(MAX_HISTORY_SEARCH_ENTRY_BYTES + 1);
        let history = vec![
            "first command".to_owned(),
            "second command".to_owned(),
            "first command".to_owned(),
            oversized,
        ];
        let mut search = HistorySearch::new(
            &history,
            HistoryScope::Project,
            "draft".to_owned(),
            5,
            Arc::new(HashMap::new()),
        );
        search.query = "command".to_owned();
        search.refresh(&history);
        assert_eq!(search.matches, ["first command", "second command"]);
        search.query = "missing".to_owned();
        search.refresh(&history);
        assert!(search.matches.is_empty());
        assert_eq!(search.current(), "draft");
    }

    #[test]
    fn fullscreen_composer_click_maps_rows_and_wide_graphemes_to_utf8_boundaries() {
        let buffer = "a你b\nsecond";
        let map = FullscreenComposerHitMap {
            top_row: 20,
            rows: vec![
                ComposerInputRow {
                    local_row: 1,
                    byte_start: 0,
                    byte_end: "a你b".len(),
                },
                ComposerInputRow {
                    local_row: 2,
                    byte_start: "a你b\n".len(),
                    byte_end: buffer.len(),
                },
            ],
        };
        assert_eq!(map.cursor_at(21, 0, buffer), Some(0));
        assert_eq!(map.cursor_at(21, 2, buffer), Some(0));
        assert_eq!(map.cursor_at(21, 3, buffer), Some(1));
        assert_eq!(map.cursor_at(21, 4, buffer), Some("a你".len()));
        assert_eq!(map.cursor_at(21, 40, buffer), Some("a你b".len()));
        assert_eq!(map.cursor_at(22, 2, buffer), Some("a你b\n".len()));
        assert_eq!(map.cursor_at(20, 2, buffer), None);
    }

    #[test]
    fn file_suggestions_render_as_a_bounded_typeahead() {
        let files = [
            FileSuggestion {
                display_path: "src".to_owned(),
                is_dir: true,
            },
            FileSuggestion {
                display_path: "src/main.rs".to_owned(),
                is_dir: false,
            },
        ];
        let suggestions = files.iter().collect::<Vec<_>>();
        let mut frame = Vec::new();
        let mut rendered = RenderedInput::default();
        rendered
            .draw(
                &mut frame,
                InputRenderState {
                    buffer: "@s",
                    cursor_byte: 2,
                    mode: PermissionMode::Default,
                    hint: "",
                    suggestions: &[],
                    selected_suggestion: 0,
                    file_suggestions: &suggestions,
                    selected_file_suggestion: 0,
                    argument_suggestions: &[],
                    selected_argument_suggestion: 0,
                    argument_hint: None,
                    todos: None,
                    task_count: 0,
                    status_line: None,
                    prompt_suggestion: None,
                    token_usage: None,
                    theme: ThemePreset::Auto,
                    vim_mode: None,
                    vim_selection: None,
                    prompt_color: None,
                },
            )
            .unwrap();
        let rendered_text = String::from_utf8_lossy(&frame);
        assert!(rendered_text.contains("› @src/  directory"));
        assert!(rendered_text.contains("@src/main.rs  file"));
        for (index, byte) in frame.iter().enumerate() {
            if *byte == b'\n' {
                assert_eq!(frame.get(index.wrapping_sub(1)), Some(&b'\r'));
            }
        }
    }

    #[test]
    fn prompt_suggestion_is_a_dim_empty_composer_placeholder() {
        let mut frame = Vec::new();
        let mut rendered = RenderedInput::default();
        rendered
            .draw(
                &mut frame,
                InputRenderState {
                    buffer: "",
                    cursor_byte: 0,
                    mode: PermissionMode::Default,
                    hint: "",
                    suggestions: &[],
                    selected_suggestion: 0,
                    file_suggestions: &[],
                    selected_file_suggestion: 0,
                    argument_suggestions: &[],
                    selected_argument_suggestion: 0,
                    argument_hint: None,
                    todos: None,
                    task_count: 0,
                    status_line: None,
                    prompt_suggestion: Some("run the tests"),
                    token_usage: None,
                    theme: ThemePreset::Dark,
                    vim_mode: None,
                    vim_selection: None,
                    prompt_color: None,
                },
            )
            .unwrap();
        let text = String::from_utf8_lossy(&frame);
        assert!(text.contains("run the tests"));
        assert!(text.contains("Enter send"));
        assert!(text.contains("Tab/→ edit"));

        let mut typed_frame = Vec::new();
        RenderedInput::default()
            .draw(
                &mut typed_frame,
                InputRenderState {
                    buffer: "r",
                    cursor_byte: 1,
                    mode: PermissionMode::Default,
                    hint: "",
                    suggestions: &[],
                    selected_suggestion: 0,
                    file_suggestions: &[],
                    selected_file_suggestion: 0,
                    argument_suggestions: &[],
                    selected_argument_suggestion: 0,
                    argument_hint: None,
                    todos: None,
                    task_count: 0,
                    status_line: None,
                    prompt_suggestion: Some("run the tests"),
                    token_usage: None,
                    theme: ThemePreset::Auto,
                    vim_mode: None,
                    vim_selection: None,
                    prompt_color: None,
                },
            )
            .unwrap();
        let typed_text = String::from_utf8_lossy(&typed_frame);
        assert!(!typed_text.contains("run the tests"));
        assert!(!typed_text.contains("Enter send"));
    }

    #[test]
    fn model_picker_focuses_current_and_wraps_like_select() {
        let options = (0..12)
            .map(|index| ModelOption {
                value: format!("model-{index}"),
                display_name: format!("Model {index}"),
                description: String::new(),
            })
            .collect::<Vec<_>>();
        let mut state = ModelPickerState::new(&options, "model-11");
        assert_eq!(state.focused, 11);
        assert_eq!(state.visible_from, 2);
        state.next();
        assert_eq!((state.focused, state.visible_from), (0, 0));
        state.previous();
        assert_eq!((state.focused, state.visible_from), (11, 2));
        state.previous_page();
        assert_eq!((state.focused, state.visible_from), (1, 1));
        state.next_page();
        assert_eq!((state.focused, state.visible_from), (11, 2));
    }

    #[test]
    fn searchable_picker_filters_ids_titles_and_descriptions() {
        let options = vec![
            ModelOption {
                value: "11111111-1111-4111-8111-111111111111".to_owned(),
                display_name: "Terminal repair".to_owned(),
                description: "main worktree".to_owned(),
            },
            ModelOption {
                value: "22222222-2222-4222-8222-222222222222".to_owned(),
                display_name: "MCP audit".to_owned(),
                description: "feature branch".to_owned(),
            },
        ];
        assert_eq!(filter_picker_options(&options, "repair"), options[..1]);
        assert_eq!(filter_picker_options(&options, "FEATURE"), options[1..]);
        assert_eq!(filter_picker_options(&options, "22222222"), options[1..]);
        assert!(filter_picker_options(&options, "missing").is_empty());
        assert_eq!(filter_picker_options(&options, ""), options);
    }

    #[test]
    fn complete_assistant_event_reconciles_a_truncated_fullscreen_stream() {
        let mut state = OutputState::default();
        let complete = format!("{}TAIL", "x".repeat(MAX_FULLSCREEN_STREAM_BYTES + 4096));
        append_bounded_fullscreen_stream(&mut state, &complete);
        assert_eq!(state.fullscreen_stream.len(), MAX_FULLSCREEN_STREAM_BYTES);
        apply_fullscreen_event(
            &mut state,
            &QueryEvent::AssistantMessage {
                content: vec![serde_json::json!({"type":"text", "text":complete.clone()})],
                display_text: complete,
            },
        );
        assert!(state.fullscreen_stream.is_empty());
        assert!(state.fullscreen.streaming_line().is_none());
        assert!(state.fullscreen.transcript_bytes() > MAX_FULLSCREEN_STREAM_BYTES);
        let frame = state.fullscreen.render_ansi(FrameSpec::new("session", &[]));
        assert!(frame.bytes.contains("TAIL"));
    }

    #[test]
    fn raw_mode_frames_use_carriage_return_line_feeds() {
        fn assert_no_bare_line_feeds(output: &[u8]) {
            for (index, byte) in output.iter().enumerate() {
                if *byte == b'\n' {
                    assert!(
                        index > 0 && output[index - 1] == b'\r',
                        "raw-mode output contained a bare line feed: {:?}",
                        String::from_utf8_lossy(output)
                    );
                }
            }
        }

        let mut frame = Vec::new();
        let mut rendered = RenderedInput::default();
        rendered
            .draw(
                &mut frame,
                InputRenderState {
                    buffer: "first line\nsecond line",
                    cursor_byte: "first line\nsecond".len(),
                    mode: PermissionMode::Default,
                    hint: "",
                    suggestions: &[],
                    selected_suggestion: 0,
                    file_suggestions: &[],
                    selected_file_suggestion: 0,
                    argument_suggestions: &[],
                    selected_argument_suggestion: 0,
                    argument_hint: None,
                    todos: None,
                    task_count: 0,
                    status_line: None,
                    prompt_suggestion: None,
                    token_usage: None,
                    theme: ThemePreset::Auto,
                    vim_mode: None,
                    vim_selection: None,
                    prompt_color: None,
                },
            )
            .unwrap();
        assert_no_bare_line_feeds(&frame);

        let commands = test_commands();
        let suggestions = command_matches("/", &commands);
        let mut suggestion_frame = Vec::new();
        let mut suggestion_rendered = RenderedInput::default();
        suggestion_rendered
            .draw(
                &mut suggestion_frame,
                InputRenderState {
                    buffer: "/",
                    cursor_byte: 1,
                    mode: PermissionMode::Default,
                    hint: "",
                    suggestions: &suggestions,
                    selected_suggestion: 0,
                    file_suggestions: &[],
                    selected_file_suggestion: 0,
                    argument_suggestions: &[],
                    selected_argument_suggestion: 0,
                    argument_hint: None,
                    todos: None,
                    task_count: 0,
                    status_line: None,
                    prompt_suggestion: None,
                    token_usage: None,
                    theme: ThemePreset::Auto,
                    vim_mode: None,
                    vim_selection: None,
                    prompt_color: None,
                },
            )
            .unwrap();
        assert_no_bare_line_feeds(&suggestion_frame);
        let suggestion_text = String::from_utf8_lossy(&suggestion_frame);
        assert!(suggestion_text.contains("/clear"));
        assert!(suggestion_text.contains("Clear conversation"));

        let mut committed = Vec::new();
        print_committed_prompt(&mut committed, "first line\nsecond line").unwrap();
        assert_no_bare_line_feeds(&committed);

        let tall_input = (1..=100)
            .map(|line| format!("line {line}"))
            .collect::<Vec<_>>()
            .join("\n");
        let mut tall_frame = Vec::new();
        let mut tall_rendered = RenderedInput::default();
        tall_rendered
            .draw(
                &mut tall_frame,
                InputRenderState {
                    buffer: &tall_input,
                    cursor_byte: tall_input.len(),
                    mode: PermissionMode::Default,
                    hint: "",
                    suggestions: &[],
                    selected_suggestion: 0,
                    file_suggestions: &[],
                    selected_file_suggestion: 0,
                    argument_suggestions: &[],
                    selected_argument_suggestion: 0,
                    argument_hint: None,
                    todos: None,
                    task_count: 0,
                    status_line: None,
                    prompt_suggestion: None,
                    token_usage: None,
                    theme: ThemePreset::Auto,
                    vim_mode: None,
                    vim_selection: None,
                    prompt_color: None,
                },
            )
            .unwrap();
        assert!(tall_rendered.rows <= u16::try_from(MAX_VISIBLE_INPUT_LINES + 3).unwrap());
        assert!(String::from_utf8_lossy(&tall_frame).contains("line 100/100"));
    }

    #[test]
    fn backspace_redraw_leaves_one_clean_composer_frame() {
        let mut rendered = RenderedInput::default();
        let mut output = Vec::new();
        rendered
            .draw(
                &mut output,
                InputRenderState {
                    buffer: "abc",
                    cursor_byte: 3,
                    mode: PermissionMode::Default,
                    hint: "",
                    suggestions: &[],
                    selected_suggestion: 0,
                    file_suggestions: &[],
                    selected_file_suggestion: 0,
                    argument_suggestions: &[],
                    selected_argument_suggestion: 0,
                    argument_hint: None,
                    todos: None,
                    task_count: 0,
                    status_line: None,
                    prompt_suggestion: None,
                    token_usage: None,
                    theme: ThemePreset::Auto,
                    vim_mode: None,
                    vim_selection: None,
                    prompt_color: None,
                },
            )
            .unwrap();
        rendered.clear(&mut output).unwrap();
        rendered
            .draw(
                &mut output,
                InputRenderState {
                    buffer: "ab",
                    cursor_byte: 2,
                    mode: PermissionMode::Default,
                    hint: "",
                    suggestions: &[],
                    selected_suggestion: 0,
                    file_suggestions: &[],
                    selected_file_suggestion: 0,
                    argument_suggestions: &[],
                    selected_argument_suggestion: 0,
                    argument_hint: None,
                    todos: None,
                    task_count: 0,
                    status_line: None,
                    prompt_suggestion: None,
                    token_usage: None,
                    theme: ThemePreset::Auto,
                    vim_mode: None,
                    vim_selection: None,
                    prompt_color: None,
                },
            )
            .unwrap();

        let screen_width = terminal::size()
            .map(|(width, _)| usize::from(width).max(4))
            .unwrap_or(80);
        let mut screen = TestScreen::new(screen_width, 24);
        screen.feed(&output);
        let lines = screen.lines();
        assert_eq!(lines.len(), 4, "final screen was {lines:#?}");
        assert_eq!(lines[1], "❯ ab");
        assert!(!lines.iter().any(|line| line.contains("abc")));
    }

    #[test]
    fn clickable_file_paths_are_canonical_and_workspace_bounded() {
        let workspace = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        std::fs::write(workspace.path().join("inside.rs"), "fn main() {}\n").unwrap();
        std::fs::write(outside.path().join("secret.txt"), "nope\n").unwrap();

        assert_eq!(
            trusted_file_path("inside.rs", &[workspace.path().to_owned()]),
            Some(workspace.path().join("inside.rs").canonicalize().unwrap())
        );
        assert_eq!(
            trusted_file_path(
                outside.path().join("secret.txt").to_str().unwrap(),
                &[workspace.path().to_owned()]
            ),
            None
        );

        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(
                outside.path().join("secret.txt"),
                workspace.path().join("escape"),
            )
            .unwrap();
            assert_eq!(
                trusted_file_path("escape", &[workspace.path().to_owned()]),
                None
            );
        }
    }

    #[test]
    fn terminal_panel_binding_is_dispatched_to_the_modal_action() {
        assert!(matches!(
            dispatch_binding("app:toggleTerminal".to_owned()),
            BindingDispatch::TerminalPanel
        ));
    }
}
