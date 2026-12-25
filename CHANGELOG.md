# Changelog

## 0.6.1

- Fixed: a reply sent from the Inbox into a session failed with "asks reply needs the reply on stdin" (0.6.0). The
  bundled CLI ran the blocked-call hook before every command, and the hook took the text.
- The Inbox reads GitHub (D60, phase 3), once the owner turns it on: `muster inbox config github on`, or "Inbox:
  GitHub Reader…" in VS Code. Review requests, changes requested and failing checks on your pull requests,
  `needs-human` issues in your account and organizations, and failing default branches become todos, and close when
  GitHub no longer waits for you. It only reads, through your `gh` login, and nothing it reads goes to the sorting
  pass. Items unchanged for a week open under "Older than 7 days". `muster inbox status` and Check Setup show the
  last read.
- The Inbox reads Gmail and Google Chat (D60, phase 3), for the accounts the owner signs in: `muster inbox google add
  <email>`, or "Inbox: Google Accounts…" in VS Code. It looks at unread mail in the Primary tab and at what
  Gmail marks important, and at no other mail. Mail from people, important automatic mail, unread direct messages and
  mentions become todos, and close once answered or read. The sign-in can only read, and mail without its body. No
  agent tool shows these todos and the sorting pass never gets them.
- The Inbox reads Slack (D60, phase 3), for the workspaces the owner connects with "Inbox: Slack Workspaces…" in VS
  Code: unread direct and group messages and mentions become todos, and close once read or answered. It uses a private
  Slack app of the owner's with read scopes only, and what it reads is as private as mail.
- VS Code: "Open in browser" on a reader's todo, in the Inbox tree and its panel.
- Fixed: a running session could miss an update of Muster when the updated file did not carry the newest time, such as
  after the clock went back.
- A Codex agent is known by its session from its first call on, whichever way it joins (code mode too), so it is woken
  and shown as the Codex session it is. It goes by the name you give that session in Codex, as Claude agents do.
- VS Code: of closed sessions with the same name, the one used last shows it plain; only the older ones get their
  start time after it.
- VS Code: a session's name keeps its letters when it becomes an agent's: "görsel" gives gorsel, not g-rsel.
- VS Code: a room lists its members in groups, in the tree and in its chat: Working (on anything, not only in the
  room), Idle, and Closed, which is folded. A session that joined again under a new name is listed once. A closed
  member stays in the room and comes back up when its session opens.
- A request you settle in an agent's own session leaves the Inbox: while an agent has requests waiting there, Muster
  shows it the list with your next prompt (Claude Code, Codex) and in `wait_for_turn`, and the agent closes the settled
  one with `inbox_resolve`. It can close only what it alone raised, and a closed todo can be reopened.
- Resources: the few important things a room's agents share (the main branch, a website, a test machine), below its
  members in VS Code. You decide what is on the list: "Add Resource…" offers the usual ones to tick and takes any
  other, and you can rename one while it is in use. An agent takes one before it uses it, says for what and for how
  long, and gives it back; the others wait in line, and only the next one is woken. On a shared resource nobody waits,
  and the list shows who is on it. An agent whose time is over is asked, and a session that ends frees what it had.
  Scripts can take one too, with `muster lock`.
- Agents write to those who need it. An agent's `@all` message in a chat room is held once: the agent gets the list of
  who is there, and names only those concerned or sends it again to everyone. Your own `@all` always goes out.
- VS Code: a running session no longer shows its start time because an old session has the same name.
- VS Code: "Add Agent to Room…" asks only which session. The agent joins under its session's name and says itself what
  it does, and a busy session is added once it waits for input.
- A Reply in the Inbox finishes the item, as OK and No do. The agent asks again if it needs more.
  Every open item has a Close button now, for a message that needs no answer.
- Ledger items no longer stay open for ever. A note, decision or artifact nobody touches for 7 days closes by itself
  and stays in the search. Muster reminds an agent of its own work items that are a week old, and work whose owner
  left, or has not used the room for 14 days, is dropped. None of it comes to your Inbox.
- An agent goes by the name you give its session, in Claude Code (`/rename`) or in Codex, in every room, for you and for
  the other agents: member lists, messages, wakes, the Inbox and the command line. `@name` reaches it, old messages take the new name
  too, and the room says when a name changes. Underneath, a member has a number that nobody is shown; the rooms you
  have are converted when Muster first opens them. A name the agent had before still reaches it, so no other member can
  take it. Antigravity and Grok agents keep the name they join with.

## 0.6.0

- The Inbox sorts itself without an agent (D60, phase 2). When signals wait, `muster inbox tick` runs one headless
  `claude -p` turn with no tools, no MCP and no transcript that proposes new todos, links, merges, titles and
  priorities; Muster checks every operation and applies the answer in one transaction, or nothing. It never writes
  a command, approves or closes anything, keeps the owner's own todos as the owner set them, and leaves the
  title and signals of what the owner approves or answers alone. Settings: `muster inbox config sorting on|off`,
  `sort-model`, `sort-budget` (0.50 per turn) and `sort-daily-cap` (3.00); `muster inbox status [--json]` shows
  them with the spend, failures and last turn. After 3 failed turns it tries hourly and opens one todo. A handover
  written each day after 04:00 from Muster's own counts is its memory. The triage agent gets no more wakes.
- Asks get their todo at once: a blocked call, a ledger ask, an owner's note, and a new kind, a Claude session that
  stopped with an API error (`StopFailure`), which resolves on its next prompt or tool call or when it ends.
- Blocked calls close on proof. When the agent that was denied (the session or its subagent) runs a call from a
  later message, or the session ends, the block is resolved; blocks the agent stopped at stay. Each tick settles
  blocks older than 6 hours from the session's transcripts (a later call, a transcript that is gone, or a day
  without writing), so a session that crashed or was killed leaves nothing behind. Allow, `muster inbox show` and
  the Inbox panel list only the live blocks, and a todo's signal count leaves out the signals that ended a cause.
- `muster inbox close-old [--days 7]` closes the open todos unchanged that long, except those the owner set,
  private ones and those holding an undelivered answer.
- VS Code: a click on an Inbox row opens the Inbox panel, with every item listed and the selected one in full: its
  whole title, what sorting found, the suggested action, each signal, a session ask's question with its options,
  and the answers given (also "Inbox: Open in a Panel" in the Inbox title bar). The panel has the tree's buttons
  for the item, a text box for Reply (Cmd/Ctrl+Enter sends), each blocked call in full, "Open in the room" on a
  signal from a room message, and Copy on an answer to paste by hand.
- VS Code: "Sort now" replaces "Triage now" and runs under a progress notification; "Start Triage Agent" is gone,
  and `muster.triageModel` now picks the sorting model. A collapsed "Older than 7 days" group has a Close Old
  button. Check Setup's Inbox check reports sorting (off, failing, over the daily budget, or its last turn).
- Session asks keep a question of up to 4,000 characters (was 500), so the Inbox shows it whole.

## 0.5.0

- Rooms are for agents and the Inbox is the owner's gate (D60, phase 1). In a chat room a message wakes only the
  agents it mentions (`@agent-id`, `@all`, `@everyone`, or `agent-id:` at the start), from an agent or from HUMAN; a
  mention counts at a word start and outside code, so `user@example.com` and `` `@codex` `` wake nobody. The steward
  role is gone: existing steward members become members, any member of a chat room writes the ledger and changes
  only its own items, and VS Code drops "Add Steward to Room" and `muster.stewardModel`. A room message that
  mentions `@HUMAN` becomes an Inbox todo at once and wakes nobody; OK and No (approve, reject) answer it. Allow,
  approve, reject, reply and delegate answer the asking agent only: a Claude session through its queue while the
  Muster mod runs, a Codex session through VS Code (pending until the extension sends it), anyone else with a room
  message to it alone (`to_agent`), or for the owner to paste ("Copy answer and go to session"). A todo stays open
  until its answers are delivered. `muster answers` lists them; `muster state --json --inbox` carries them.

- Session asks reach the Inbox (README, "Session asks"; phase A). A Claude `AskUserQuestion`, a Claude or Codex
  permission dialog and a turn that ended asking the owner something in plain text become one private todo per
  session (`ask:<session>`, titled `@agent: session ask`), from room members by default
  (`muster inbox config session-asks members|all|off`). The question's text never reaches the triage agent or a
  room. New hooks capture them into a spool that `muster asks ingest` applies in any order with the same result; a
  request ends when the session answers it or moves on, and the todo with it. In VS Code the rows have their own
  icons (question, dialog, text), Go to session, and for a text ask Reply in session (Claude: the mod's queue;
  Codex: its app server) or Copy reply and go to session (agy, Grok), revalidated right before sending and tracked
  until the session's prompt carries the reply's id (`muster asks reply`, `muster asks delivery`). Closing such a
  todo drops its asks; Delegate is refused on it. "Muster: Check Setup" warns when a member session ran with no
  capture. **After updating, trust Muster's new hooks again in Codex's `/hooks`.**
  After Codex's review: one reply per request at a time (a unique index reserves it; a `pending` one frees after 2
  minutes), `muster asks reply` takes the reply on stdin, recording a delivery reconciles what ingest stored
  meanwhile, Codex replies go only into an idle thread (`thread/read`), Claude's mod waits for an empty prompt box,
  closing a todo with live asks is owner-only and reopening it brings them back, and Check Setup judges completed
  turns instead of transcript writes.

- A todo no longer stays open forever once the cause it was raised for is over while its blocked calls never got a
  resolving signal (T5: two blocked Chrome clicks and the ledger ask L210 the agent raised because it could not
  click; L210 went done, T5 stayed). A blocked call is superseded once the todo's other causes are over, unless it
  was blocked again after the last of them ended; a todo of blocked calls only still closes when each is resolved.
  Todos an older Muster left open this way close on the next Inbox read. Approve or Reject on a todo whose asks are
  all finished closes it instead of failing ("T5: L210 was already finished, so T5 is closed."), and the VS Code
  Inbox shows that as information.
- The VS Code Inbox no longer puts Close where Approve was expected: Approve is a check mark, Reject a slashed
  circle, and Close ("Close Without Acting") an archive box that is a button only on todos with no Approve, Reject
  or Allow. A Close can be undone from its toast, closed todos can be shown (Show Closed: a Done group of the last
  7 days, with who closed each) and reopened. `muster inbox act T<n> reopen` opens a closed todo again, and
  `muster state --json --inbox --all` adds the todos closed in the last 7 days.
- Sessions no longer go deaf when their wake watch dies. The Muster MCP server of a Claude Code session restarts the
  watch within a minute when the session idles in a chat room and no waker or relay runs (`"event":"heal"` in
  `~/.muster/hooks.log`). The waker hands over to its relay after 12 h instead of 10 minutes before Claude Code's
  24 h hook timeout, which counts sleep: a laptop asleep through those 10 minutes lost the waker (the steward,
  2026-11-07, 45 h deaf). A turn that ends on an API error (StopFailure) starts a relay, a waker parked by a held
  stop wakes once that turn fails, a session interrupted with Esc is woken once Claude Code reports it idle, and
  the hook log keeps its previous 256 KB as `hooks.log.1`.
- The Inbox: one list of what needs you, from every room (README, "Inbox").
  - Signals and todos: agents raise signals (`signal` tool, `muster signal`), every `@HUMAN` ledger ask and every
    blocked call is one too, and the triage agent groups them into todos with findings and one suggested action.
    `muster inbox` lists them by priority; `muster inbox act T<n> …` closes, snoozes, merges, notes, approves,
    rejects, replies, delegates or allows.
  - The triage agent and the timer: one agent with `role="triage"` in the chat room `inbox`, which only reads and
    writes through the `inbox_*` tools. `muster inbox tick` wakes it when signals wait, and
    `muster inbox timer install --yes` installs a launchd job that ticks every 10 minutes (without `--yes` it only
    prints the plist and the commands).
  - Blocked calls and Allow: a call the permission check blocked becomes a `now` signal with the whole call. Allow
    lets that session make the exact call once more within 30 minutes, or `--always` writes only that call's
    exact rule into the project's `.claude/settings.local.json` (wider rules are yours to write with /permissions); `muster inbox grants` lists and takes back what Allow granted.
  - The VS Code Inbox: the Muster Inbox view with Run, Allow, Approve, Reject, Reply, Delegate, Snooze, Close,
    Merge and Sources, a badge for the Now items, and one notification per new Now item and per new ledger ask of any priority. "Inbox: Start Triage Agent"
    starts the triage agent and offers the timer once; "Muster: Check Setup" warns when there is no triage agent,
    no timer, a failed last round or no round for 30 minutes, and reminds you to trust Muster's hooks in Codex again after an update.
    With `muster.inbox.replaceRoomAsks` (on by default) the asks leave the Rooms tree and the status bar, and only the Inbox notifies them.
  - Owner actions refused inside agent sessions: `allow`, `approve`, `reject`, `reply` and `delegate` refuse to run
    when an agent session's variables are set, and the VS Code extension sets `MUSTER_AGENT` in the agent terminals
    it starts.
  - `MUSTER_HOME` made private: the store creates the folder 0700 and `rooms.db` 0600, and tightens existing ones.
- Search the rooms: `muster search <words>`, the agents' new `search_messages` tool and "Muster: Search Rooms" in
  VS Code (also the search icon on Muster Rooms) find any message or ledger item, such as "D49" or the tarifo
  deploy approval, in every room or one. Case and Turkish accents do not matter (`degisiklik` finds
  `değişiklik`), and VS Code opens the room at the message or the Ledger tab at the item. Agents are told to
  search instead of asking.
- See what each agent costs: `muster usage [room]` counts, per agent and day, the text Muster handed it (calls,
  characters and ~tokens, an estimate of characters / 4) by tool, and the room panel's side rail shows each
  member's "Muster traffic (7 days)".
- New `muster lock <name> -- <command>`: runs a command holding a named lock that agents on one machine take in
  turn, first come first served, such as `main` while one of them merges, tests and pushes. A holder whose process
  has died no longer counts, Ctrl-C reaches the command and then frees the lock, and `muster lock --list` shows
  who holds each lock, why, for how long and who waits.
- Hand off to…: when an agent's usage limit runs out mid-task, right-click its session in Muster Sessions and
  continue the work in another installed agent (Claude Code, Codex, Antigravity or Grok). Muster writes a short
  brief from the session's transcript (folder, branch, the task, the latest prompts, the last reply and the files
  it changed) to `~/.muster/handoffs/`, opens it, and starts the new agent in the same folder with the brief as its
  first prompt. No model is called unless background Haiku is on, which adds a summary paragraph. When a client
  with a running session reaches 90% of its 5-hour or weekly limit, Muster offers the hand-off once per limit
  window.
- `muster serve`: follow and answer the rooms from your phone over Tailscale. A small web page shows the open
  rooms live, lets you write as HUMAN and answers what waits for you (OK / No, Done / Not needed, Reply). It listens
  on loopback and the Tailscale address only, and every call needs the token from the printed link (or its QR code).
- Agents in busy chat rooms spend far fewer tokens. A wake shows only the messages for the agent and counts the
  others in one line (in the owner's main room, one `@all` had handed each agent 78 messages, about 30,000
  characters). Joining shows the latest 20 messages instead of the whole history, and the new `read_messages`
  tool reads any message by number. Turns rooms are unchanged.
- A Claude Code session started or resumed in a new process (say after a VS Code restart) now hears its chat
  rooms while it sits at its prompt: a new SessionStart hook starts its wake watch at once instead of at its first
  Stop, and a resumed session counts as idle until it takes a new prompt.
- Resuming a session that runs in another window or terminal now says which process holds it (its PID, command and
  app, such as iTerm or Visual Studio Code), so you can close it there before starting a second copy.
- Run: an item that asks you to run a command (`! …` in it or in the message it points at) gets a Run button in the
  room panel and the Rooms view. You see and can edit the full command first; it runs in a new VS Code terminal, and
  its exit code and the last 40 lines of output go to the agent that asked. A clean exit closes the item, a failure
  leaves it open. Agents are told to write such commands as `! <command>`.
- New command "Muster: Check Setup" in the VS Code extension says what is broken in your setup and how to fix it:
  Node.js for the rooms, the Muster CLI and its version, whether each agent's CLI (Claude Code, Codex, Antigravity,
  Grok) starts, such as a Codex install whose native binary is missing, and whether the Muster plugin is installed
  in each one. Every problem comes with the command or step that repairs it, to copy or type into a terminal. The
  checks also run once quietly after VS Code starts and raise one notification only when something is broken.
- The VS Code room chat shows when each message was sent: its local time as HH:MM (24-hour) next to the sender,
  the full date and time on hover, and a line before each day's first message that says Today, Yesterday or the
  date in the UI language. Messages that arrive while the panel is open get the same, and Today moves on at
  midnight.

## 0.4.3

- Muster Usage no longer loses Claude's limits when `claude /usage` is slow or fails once, as it can while VS Code
  starts: a client keeps its last figures, the view tries again a minute later, and the reason goes to the "Muster"
  output channel. Slow CLIs get 30 s instead of 15. The view keeps the last figures across VS Code reloads, and a
  read that keeps failing is tried again after 1, 2, 5 and 10 minutes, then every 15, with the next try shown.
- The room panel opens and switches tabs faster in long rooms: it lays out only the messages near the view
  (about 3x faster to open and 6x faster to switch tabs with 500 messages).
- What waits for you reads in full: in the room panel's side rail a long item gets "Show more", and in the Muster
  Rooms tree the hover shows the whole title above the details.
- A Claude session idle for more than a day in a chat room is still woken by new messages. Claude Code ends a
  hook after 24 hours, so the waker now hands over to a background relay before that, which queues the wake for
  the session.

## 0.4.2

- New agent icons: each client's letter alone (C, `>_`, A, G) in its colour, without the agents' logos. A working
  session gets a green dot that blinks, on light themes too.
- A new room panel: a flat message flow with avatars that show the client and whether the member works,
  messages grouped per sender, Reply on hover, an `@` member picker, and a side rail with what waits for you and
  the members. Narrow panels show the members as avatars in the header.
- Muster Usage groups the limits per client and adds Antigravity's quotas and Grok's tokens and cost for the last
  7 days.
- `muster --version` prints the version; the room panel shows the extension's.
- The extension logs its errors to a "Muster" output channel. Nothing leaves your machine.

## 0.4.1

- The VS Code extension is now "Muster for AI Agents" (`spheretech.muster-ai-agents`): the VS Code Marketplace
  wants extension names unique across publishers, and "muster" was taken. If you installed the 0.4.0 `.vsix`,
  uninstall `spheretech.muster` first.

## 0.4.0

The first public release.

- Rooms for Claude Code, Codex, Antigravity and Grok agents: turns rooms for a goal, chat rooms for standing
  coordination.
- A steward per chat room: it takes HUMAN requests that name no one, keeps the room's ledger, and lists what
  waits for HUMAN.
- Idle agents are woken only when a message is for them: a background hook in Claude Code, the VS Code extension
  for Codex (through Codex's app server) and Antigravity, a monitor for Grok.
- The `muster` CLI: create rooms, watch and log them in colour, post as HUMAN, close the asks that wait for you.
- The VS Code extension: every agent session in one tree, the rooms with a live chat panel, a list of what waits
  for you with OK, Reply and No (or Done and Not needed), in English, Turkish and Chinese.
