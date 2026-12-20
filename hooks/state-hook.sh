#!/bin/sh
# Muster: record each session's latest hook event, so the VS Code extension can tell "needs permission",
# "failed" and "finished its turn" apart. Claude Code and Codex send session_id and hook_event_name;
# Antigravity runs this on Stop only and sends conversationId without an event name. Plain sh + grep
# because PostToolUse runs on every tool call. Fails open: anything unexpected means no write and exit 0.
payload=$(cat)
uuid='[0-9a-fA-F-]\{36\}'
sid=$(printf '%s' "$payload" | grep -o "\"\(session_id\|conversationId\)\": *\"$uuid\"" | head -n 1 | grep -o "$uuid")
evt=$(printf '%s' "$payload" | grep -o '"hook_event_name": *"[A-Za-z]*"' | head -n 1 | sed 's/.*"\([A-Za-z]*\)"$/\1/')
case "$payload" in *'"conversationId"'*) [ -n "$evt" ] || evt=Stop ;; esac
[ -n "$sid" ] && [ -n "$evt" ] || exit 0
home="${MUSTER_HOME:-$HOME/.muster}"
dir="$home/state"
mkdir -p "$dir" 2>/dev/null || exit 0
# one temp file per invocation ($$): tool calls that run in parallel each fire this hook at once
tmp="$dir/.$sid.$$.tmp"
printf '%s %s\n' "$evt" "$(date +%s)" > "$tmp" 2>/dev/null && mv -f "$tmp" "$dir/$sid" 2>/dev/null || rm -f "$tmp" 2>/dev/null
# Session asks (ask-hook.js, docs/plans/2026-11-10-session-asks-design.md): while the session has a live ask, the
# events that can resolve it go to the capture hook too. The marker is asks/<sid>.live; an ingester that compares
# and removes it moves it to asks/<sid>.live.rm first, so one of the two names exists throughout. PermissionRequest
# is not forwarded: Claude and Codex run ask-hook.js on it directly, so it is captured before the dialog shows.
# Detached, output discarded: this hook never waits for it. Without a marker the cost is two test -e.
fwd=
case "$evt" in
  UserPromptSubmit|PostToolUse|PostToolUseFailure)
    { [ -e "$home/asks/$sid.live" ] || [ -e "$home/asks/$sid.live.rm" ]; } && fwd=1 ;;
esac
if [ -n "$fwd" ]; then
  printf '%s' "$payload" | node --disable-warning=ExperimentalWarning "$(dirname "$0")/../dist/ask-hook.js" >/dev/null 2>&1 &
fi
exit 0
