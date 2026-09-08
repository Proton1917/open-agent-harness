# Terminal frontend audit against the source-available 2026-03-31 snapshot

## Authority and scope

The only design authority for the interactive CLI frontend is
`reference/source-snapshot`, the source-available 2026-03-31 snapshot. The
separate 2.1.207 archive is not evidence for terminal layout, rendering,
editing, commands, key behavior, dialogs, or other frontend interaction.

Rust and platform-level terminal mechanics are additionally cross-checked
against `reference/codex` and `reference/grok-build`, specifically for event
invalidation, alternate-screen ownership, modal suspension, panic restoration,
job-control recovery, and keyboard/input cleanup. They are implementation
pattern references, not additional authorities for product behavior or UI
parity. All three reference trees remain read-only.

Inventory coverage and passing unit tests do not establish visual or interaction
parity. Frontend acceptance also exercises complete workflows through real PTYs
and reconstructs their visible cells and scrollback with an independent VT100
parser. Layout, frame ownership, modal input, and continuation are evaluated
together; the inventory's zero-pending count is not a screenshot comparison.

This project independently implements the generally useful, provider-neutral
behavior in Rust. It does not copy source structure, React/Ink components,
prompts, wording, assets, brand identity, account flows, telemetry, hosted
services, or vendor-only commands. Functional equivalence for the declared
open surface is the goal; pixel identity and full proprietary-product parity
are not.

## Source surfaces reviewed

The frontend comparison is grounded principally in these source files:

- `src/screens/REPL.tsx` for the conversation lifecycle, input ownership,
  loading state, dialogs, and footer composition.
- `src/components/PromptInput/PromptInput.tsx`, `inputPaste.ts`, and the input
  buffer/history hooks for editing, history, paste references, mode changes,
  attachments, suggestions, and model selection.
- `src/components/LogoV2/CondensedLogo.tsx`, `messages/AssistantTextMessage.tsx`,
  `Spinner/SpinnerAnimationRow.tsx`, and `PromptInput/PromptInputFooterLeftSide.tsx` for compact
  startup hierarchy, conversation glyphs, live response-length feedback, and
  default/active-turn footer states.
- `src/utils/suggestions/commandSuggestions.ts` and `src/commands.ts` for slash
  discovery, aliases, ordering, dynamic commands, and command availability.
- `src/commands/{clear,resume,rewind,rename,branch,tag,copy,export,model,mcp,
  config,theme,statusline,permissions,tasks,effort,output-style}` for generic
  command behavior.
- `src/components/StatusLine.tsx` and the status-line setup implementation for
  refresh behavior and the public JSON input schema.
- `src/utils/terminalPanel.ts`, `src/hooks/useGlobalKeybindings.tsx`, and
  `src/components/SessionBackgroundHint.tsx` for terminal suspension, Alt-J,
  process-local shell persistence, fallback, and source activation gates.

## Implemented provider-neutral behavior

### Composer and discovery

- Grapheme-safe multiline editing, visual-line movement, undo, kill/yank,
  private scoped history, reverse search, stash/restore, external-editor
  handoff, Vim modes, bounded viewport rendering, and resize recovery. Escape
  is contextual: it interrupts only an active turn, rejects only a pending
  permission, or dismisses local idle state. This harness deliberately narrows
  process exit to `/exit`; idle Ctrl-C/Ctrl-D and dialog cancellation return to
  the composer.
- `/` immediately opens the bounded live command catalog. Built-ins, trusted
  custom commands, user-invocable Skills, workflows, plugin commands, and
  connected MCP prompts use deterministic conflicts and aliases. Selection,
  filtering, completion, argument hints, and dynamic candidates are covered by
  unit and real-PTY tests.
- Slash names embedded later in ordinary prompt text receive non-executing
  Tab/Right completion. `@` file references support quoted paths, fuzzy
  matching, ignore rules, middle-of-token replacement, and bounded ranges.
- Text paste follows the source behavior: ANSI is removed, tabs become four
  spaces, line endings are normalized, and content over 800 characters or the
  small visible-line allowance becomes a `[Pasted text #N ...]` reference.
  The full text is restored only for submission; the terminal keeps the
  collapsed display. Clipboard images remain bounded attachments.

### Conversation and session surfaces

- `/clear` archives the old conversation and creates a new resumable session.
  `/resume` searches compatible sessions across registered worktrees and shows
  bounded title/tag/color/worktree previews before switching in process.
  Discovery remains anchored to the saved launch directory after shell cwd
  changes. The active entry stays visible with a current marker; selecting it
  again keeps the loaded history. Invalid selectors, malformed transcripts,
  missing saved directories, and invalid branch titles return to the composer.
  Restore preflight does not change the active worktree, and conversation
  replacement clears stale streaming and usage display state. Real PTY checks
  cover resume/branch/clear/rewind round trips and saved cwd restoration.
- `/rename`, `/tag`, and `/branch` use strict private metadata. `/tag` toggles
  the same tag off, matching the source command semantics.
- `/rewind` selects a real message boundary and supports code plus conversation,
  code only, conversation only, and summarize-from-here. The original session
  is preserved as the parent; a failed multi-surface fork is removed only after
  exact ownership checks.
- `/btw` runs a tool-free contextual side question without blocking or mutating
  the main transcript. During an active model turn, a bounded raw-mode composer
  keeps `/btw` immediate and queues at most eight ordinary follow-up inputs;
  its side snapshot includes the active user message. The active composer also
  preserves pasted line breaks and supports modified-Enter/Ctrl-J multiline
  input, with interruption hints below the input border. The same operation uses
  a dedicated bounded stream-JSON control lane, so it does not wait behind the
  main turn. `/copy` and `/export` expose bounded public answer text without
  private reasoning or silent overwrite.
- Ctrl-T and `/tasks` include background agents as first-class actionable rows.
  Their bounded detail is driven by exact child model/tool/retry/compaction
  events, updates on the existing 250 ms UI snapshot cadence, and uses the same
  `TaskOutput`/`TaskStop` boundary as other background work.
- Explicitly enabled prompt suggestions use one replaceable, tool-free
  background request after successful turns. A short single-line result is an
  empty-composer placeholder: Enter sends it, while Tab or Right accepts it for
  editing. Key or paste activity aborts the request and advances a generation
  guard; a delayed stale completion cannot reappear. The request is absent from
  the transcript, and the same option retains the stream-JSON push surface.

### Rendering, progress, and dialogs

- Streaming Markdown renders both the immutable prefix and the growing final
  block on every delta; the replaceable suffix is redrawn without allowing the
  progress row to erase it. Code, tables, links, tool previews, parallel-tool
  activity, elapsed/stall state, retry attempts, usage, reasoning lifecycle,
  and multiline failures remain on bounded control-safe paths.
- Inline startup uses a compact neutral name/model/mode/workspace hierarchy;
  the composer and assistant rows use distinct `❯` and platform-appropriate
  bullet glyphs. While a response streams, the spinner uses the source-shaped
  platform/Ghostty glyph sequence in a 120 ms forward-and-reverse cycle and
  uses `round(response characters / 4)` for estimated output tokens. Elapsed
  time and counts are visible in ordinary short turns as well as verbose mode;
  progress is blue and preserves the count when long labels need truncation.
  Inline animation updates only its own
  status row while the composer is unchanged. Running task rows use the
  source-shaped play marker. At
  turn completion the idle footer reconciles to provider `output_tokens` when
  available and otherwise retains the bounded estimate. A transport-successful
  Messages stream that ends with `stop_reason=refusal` but no text or tool call
  is surfaced as a visible turn failure rather than disappearing as an empty
  successful response.
- Primary assistant, spinner, tool-use, completion, and interruption rows share
  the source-shaped two-column message gutter, including every logical Markdown
  continuation line; nested tool results retain the source-shaped indented
  result prefix. Picker descriptions use one measured display column rather than
  byte-length or label-relative spacing, and the composer footer preserves two
  terminal columns of right padding around its token counter.
- Normal scrollback and the optional fullscreen transcript both preserve a
  fixed composer, resize/reflow, search, scrolling, selection, clipboard copy,
  and canonical trusted actions without leaking alternate-screen state.
- Model, theme, permission, settings, task, MCP, resume, and rewind pickers are
  terminal-sized and preserve the draft. `/effort`, `/output-style`, plugin
  reload, and the status-line public schema are provider-neutral. Trusted model
  options can declare their exact `low`/`medium`/`high`/`xhigh`/`max`
  capabilities: switching models keeps the requested preference when possible,
  otherwise selects the nearest supported level and restores the preference on
  a later compatible model. Model-default mode emits no explicit hint so the
  selected provider/model/preset retains its native depth policy.
- `terminalPanelEnabled` is an explicit user-only, default-off setting. Alt-J
  releases raw/fullscreen ownership and opens a credential-scrubbed private
  shell; a process-instance tmux server preserves it between toggles, while a
  direct login shell is the bounded fallback. The active-turn composer is
  restored without cancelling the running model request.
- The trusted status line refreshes asynchronously and receives source-shaped
  model/workspace/context fields with local absolute paths intentionally
  reduced to public relative or opaque identities.

### Terminal lifecycle correction (2026-07-16)

- Startup now seeds the bounded transcript and full session header before the
  fullscreen owner enters the alternate screen. Empty-transcript text is a
  visual-only placeholder and cannot become a stale transcript row.
- Fullscreen rows use absolute cursor addressing instead of tty-dependent
  newlines, and byte-identical frames are suppressed until explicit
  invalidation or state change.
- A single fullscreen owner is suspended around a serialized modal lease, then
  repainted after model, transcript, permission, settings, task, and related
  dialogs release their own surface. Partial setup, panic, job-control resume,
  and external-editor return paths restore terminal and input modes.
- Unix `SIGHUP`, `SIGINT`, `SIGQUIT`, and `SIGTERM` are handled by the terminal
  owner after raw mode is installed. The bounded restore path disables
  bracketed paste, shows the cursor, leaves the alternate screen, flushes stale
  input, and exits with the conventional `128 + signal` status. A real-PTY
  regression asserts the exact cleanup sequences and exit status for all four
  registered signals.
- Real-PTY fixtures mark the master descriptor close-on-exec, drain terminal
  output while awaiting a clean exit, and assert that controlling-PTY hangup
  cannot leave detached harness children behind.
- The active-turn interrupt fixture waits until the mock endpoint has received
  the complete request before sending Ctrl-C, so it exercises cancellation of
  a genuinely in-flight turn rather than a pre-write race.
- A real-PTY prompt-suggestion fixture delays one response until after typing,
  proves the stale generation stays hidden, then proves re-arming, Enter
  acceptance, tool-free registration, and delivery into the next main request.
- A real-PTY stream fixture releases two text deltas at explicit checkpoints
  and proves the blue visible count advances from two to six estimated tokens
  within the first few seconds, then reconciles to the endpoint's exact seven
  output tokens.
- Completed interactive turns arm one bounded idle-notification timer. Any
  terminal event or next scheduled/submitted prompt cancels it; a real-PTY
  regression proves cancellation and re-arming. Delivery supports sanitized
  iTerm2, Kitty, Ghostty, raw BEL, and tmux/screen passthrough, with the trusted
  `Notification` hook ordered before the terminal sequence.
- macOS active-turn work uses a self-expiring `caffeinate` child. Reference
  counting, restart, abnormal-child recovery, and cleanup are deterministic;
  permission, question, plan-approval, and elicitation wait guards suspend the
  assertion until actual work resumes. No process is started on other targets.

## Deliberate boundaries

- Account, login, billing, subscription, entitlement, cloud session, remote
  control, telemetry, feedback, upgrade, branded model routing, and other
  vendor services are excluded.
- Prompt packages such as vendor review/advisor commands are not frontend
  primitives; equivalent user Skills or custom commands can provide them.
- Custom proprietary themes, brand colors, exact modal wording/layout, and
  frequency data derived from a vendor's private installation are not copied.
- The 2.1.207 archive may inform a separate generic backend capability audit,
  but it cannot expand or redefine the frontend claim in this document.
- Main-session backgrounding is not an active snapshot behavior: both the
  mounted hint and its keybinding branch are guarded by `isEnvTruthy("false")`.
  The implementation file is inventoried as source-inactive rather than
  presented as a missing provider-neutral feature.
