#!/usr/bin/env -S node --disable-warning=ExperimentalWarning
import{createRequire}from'module';const require=createRequire(import.meta.url);

// apps/muster-plugin/src/stop-hook.ts
import { mkdirSync as mkdirSync3, readFileSync as readFileSync4, writeFileSync as writeFileSync3 } from "node:fs";
import { join as join7 } from "node:path";

// apps/muster-plugin/src/store.ts
import { DatabaseSync as DatabaseSync2 } from "node:sqlite";

// apps/muster-plugin/src/home.ts
import { basename, dirname, join as join2, resolve, sep } from "node:path";
import { DatabaseSync } from "node:sqlite";

// apps/muster-plugin/src/hook-base.ts
import { createHash } from "node:crypto";
import { appendFileSync, chmodSync, existsSync, realpathSync, renameSync, statSync } from "node:fs";
import { homedir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
var musterHome = () => process.env.MUSTER_HOME ?? join(homedir(), ".muster");
function tighten(path, mode) {
  try {
    if (statSync(path).mode & 63) chmodSync(path, mode);
  } catch {
  }
}
function log(entry, home = musterHome()) {
  const path = join(home, "hooks.log");
  try {
    if (existsSync(path)) {
      if (statSync(path).size > 256 * 1024) renameSync(path, `${path}.1`);
      else tighten(path, 384);
    }
    appendFileSync(path, JSON.stringify({ at: (/* @__PURE__ */ new Date()).toISOString(), ...entry }) + "\n", {
      mode: 384
    });
  } catch {
  }
}
function clientOf(input) {
  if ("turn_id" in input) return "codex";
  if ("conversationId" in input) return "agy";
  if (String(input.transcript_path ?? input.transcriptPath ?? "").includes("/.grok/"))
    return "grok";
  if ("prompt_id" in input || String(input.transcript_path ?? "").includes("/.claude/"))
    return "claude";
  return "unknown";
}
function isEntry(moduleUrl) {
  try {
    return realpathSync(fileURLToPath(moduleUrl)) === realpathSync(process.argv[1] ?? "");
  } catch {
    return false;
  }
}
function stopKey(input) {
  const str = (v) => typeof v === "string" ? v : "";
  const parts = [
    str(input.session_id ?? input.conversationId),
    str(input.prompt_id ?? input.turn_id),
    input.stop_hook_active === true ? "1" : "0",
    str(input.last_assistant_message)
  ];
  return createHash("sha1").update(parts.join("\n")).digest("hex").slice(0, 16);
}

// apps/muster-plugin/src/home.ts
var dbPath = () => join2(musterHome(), "rooms.db");

// apps/muster-plugin/src/markup.ts
var INLINE = /(?<!`)(`+)(?!`)([\s\S]*?[^`])\1(?!`)|\*\*(?=\S)([\s\S]*?\S)\*\*|(?<![\w@])@([A-Za-z0-9](?:[A-Za-z0-9._-]*[A-Za-z0-9])?)|(?<![\w#&])#(\d+)\b|https?:\/\/[^\s<>"'`]+/g;
var LINK_TAIL = /[.,;:!?)\]]+$/;
var ITEM = /^(\s*)([-*•]|\d+[.)])\s+(.*)$/;
var FENCE = /^\s*```/;
function parseInline(text) {
  const out = [];
  const pushText = (s) => {
    if (!s) return;
    const last = out.at(-1);
    if (last?.type === "text") last.text += s;
    else out.push({ type: "text", text: s });
  };
  let at = 0;
  for (const m of text.matchAll(INLINE)) {
    pushText(text.slice(at, m.index));
    at = m.index + m[0].length;
    if (m[2] !== void 0) out.push({ type: "code", text: m[2] });
    else if (m[3] !== void 0) out.push({ type: "bold", children: parseInline(m[3]) });
    else if (m[4] !== void 0) out.push({ type: "mention", id: m[4] });
    else if (m[5] !== void 0) out.push({ type: "ref", id: Number(m[5]) });
    else {
      const tail = m[0].match(LINK_TAIL)?.[0] ?? "";
      out.push({ type: "link", url: m[0].slice(0, m[0].length - tail.length) });
      pushText(tail);
    }
  }
  pushText(text.slice(at));
  return out;
}
function parseMarkup(text) {
  const blocks = [];
  let para = [];
  const flush = () => {
    if (para.length) blocks.push({ type: "para", lines: para });
    para = [];
  };
  const lines = text.replace(/\r\n?/g, "\n").split("\n");
  for (let i = 0; i < lines.length; i++) {
    const line = lines[i] ?? "";
    if (FENCE.test(line)) {
      flush();
      const code = [];
      while (++i < lines.length && !/^\s*```\s*$/.test(lines[i] ?? "")) code.push(lines[i] ?? "");
      blocks.push({ type: "code", text: code.join("\n") });
      continue;
    }
    const item = line.match(ITEM);
    if (item) {
      flush();
      const [, indent = "", marker = "", rest = ""] = item;
      blocks.push({
        type: "item",
        marker: /\d/.test(marker) ? `${marker.slice(0, -1)}.` : "\u2022",
        depth: Math.floor(indent.replace(/\t/g, "  ").length / 2),
        inlines: parseInline(rest.trim())
      });
    } else if (!line.trim()) {
      flush();
    } else {
      para.push(parseInline(line.trim()));
    }
  }
  flush();
  return blocks;
}

// apps/muster-plugin/src/search.ts
var MESSAGE_BODY = "new.content";
var LEDGER_BODY = "new.title || char(10) || new.detail";
var fold = (sql) => `replace(${sql}, '\u0131', 'i')`;
var INDEX = `
CREATE VIRTUAL TABLE search_index USING fts5(
  room_id UNINDEXED, created_at UNINDEXED, body, tokenize = 'unicode61 remove_diacritics 2'
);
CREATE TRIGGER search_messages_ai AFTER INSERT ON messages WHEN new.kind != 'system' BEGIN
  INSERT INTO search_index (rowid, room_id, created_at, body)
  VALUES (new.id * 2, new.room_id, new.created_at, ${fold(MESSAGE_BODY)});
END;
CREATE TRIGGER search_messages_au AFTER UPDATE OF content ON messages WHEN new.kind != 'system' BEGIN
  DELETE FROM search_index WHERE rowid = old.id * 2;
  INSERT INTO search_index (rowid, room_id, created_at, body)
  VALUES (new.id * 2, new.room_id, new.created_at, ${fold(MESSAGE_BODY)});
END;
CREATE TRIGGER search_messages_ad AFTER DELETE ON messages BEGIN
  DELETE FROM search_index WHERE rowid = old.id * 2;
END;
CREATE TRIGGER search_ledger_ai AFTER INSERT ON ledger BEGIN
  INSERT INTO search_index (rowid, room_id, created_at, body)
  VALUES (new.id * 2 + 1, new.room_id, new.created_at, ${fold(LEDGER_BODY)});
END;
CREATE TRIGGER search_ledger_au AFTER UPDATE OF title, detail ON ledger BEGIN
  DELETE FROM search_index WHERE rowid = old.id * 2 + 1;
  INSERT INTO search_index (rowid, room_id, created_at, body)
  VALUES (new.id * 2 + 1, new.room_id, new.created_at, ${fold(LEDGER_BODY)});
END;
CREATE TRIGGER search_ledger_ad AFTER DELETE ON ledger BEGIN
  DELETE FROM search_index WHERE rowid = old.id * 2 + 1;
END;
INSERT INTO search_index (rowid, room_id, created_at, body)
  SELECT id * 2, room_id, created_at, ${fold("content")} FROM messages WHERE kind != 'system';
INSERT INTO search_index (rowid, room_id, created_at, body)
  SELECT id * 2 + 1, room_id, created_at, ${fold("title || char(10) || detail")} FROM ledger;
`;

// apps/muster-plugin/src/ask-capture.ts
var CAPTURE_LIMITS = {
  /** ids and generations */
  id: 200,
  /** tool names, option labels, notification types */
  short: 100,
  question: 500,
  options: 10,
  detail: 500,
  /** a Stop reply: its first textStart and last textEnd characters */
  text: 2e3,
  textStart: 600,
  tail: 2048,
  path: 1024,
  /** the whole record, as JSON bytes */
  record: 16 * 1024
};
var AGY_TAIL_BYTES = CAPTURE_LIMITS.tail;

// apps/muster-plugin/src/ask-reply-limits.ts
var PENDING_STALE_MS = 2 * 6e4;

// apps/muster-plugin/src/answers.ts
var CLAIM_STALE_MS = 5 * 6e4;
var ANSWERS_RECENT_MS = 7 * 864e5;

// apps/muster-plugin/src/todos.ts
var DONE_RECENT_MS = 7 * 864e5;

// apps/muster-plugin/src/asks.ts
var RECORD_KEEP_MS = 10 * 6e4;
var ASK_LOCK_MAX_AGE_MS = 10 * 6e4;

// apps/muster-plugin/src/grants.ts
import { basename as basename2, dirname as dirname2, join as join3, resolve as resolve2 } from "node:path";
var ONE_SHOT_MAX_AGE_MS = 30 * 6e4;
var LOCAL_SETTINGS = join3(".claude", "settings.local.json");

// apps/muster-plugin/src/store.ts
var LEDGER_RECENT_MS = 7 * 864e5;
function addressedTo(m, agentId, routing) {
  if (m.to_agent) return m.to_agent.toLowerCase() === agentId.toLowerCase();
  if (routing.mode !== "chat") return m.kind === "human";
  return mentions(m.content, agentId);
}
var LEADING_ID = /^\s*([A-Za-z0-9][A-Za-z0-9._-]{0,39}):/;
function mentionedIds(content) {
  const ids = /* @__PURE__ */ new Set();
  const lead = LEADING_ID.exec(content)?.[1]?.toLowerCase();
  if (lead && lead !== "all" && lead !== "everyone") ids.add(lead);
  const walk = (inlines) => {
    for (const i of inlines) {
      if (i.type === "mention") ids.add(i.id.toLowerCase());
      else if (i.type === "bold") walk(i.children);
    }
  };
  for (const block of parseMarkup(content)) {
    if (block.type === "para") block.lines.forEach(walk);
    else if (block.type === "item") walk(block.inlines);
  }
  return ids;
}
function mentions(content, agentId) {
  const ids = mentionedIds(content);
  const id = agentId.toLowerCase();
  return ids.has(id) || ids.has(id.replace(/[._-]+$/, "")) || ids.has("all") || ids.has("everyone");
}

// apps/muster-plugin/src/format.ts
var QUIET_SESSION = "Handle room messages in the room. In your own session, write at most one short line about them (or nothing): your user reads every session and does not want room traffic summarized there. Anything your user must approve or do goes to the room as one message that mentions @HUMAN and starts with the action (it lands in HUMAN's Inbox), not to your session.";
var CHAT_PROTOCOL = `HOW THIS ROOM WORKS (chat mode: no turns)
- Speak any time with speak(room_id, agent_id, message). There is no turn order.
- Only a message that mentions you wakes you: @your-id, @all or @everyone, or "your-id:" at the start, from an agent or from HUMAN. A mention counts at a word start and outside \`code\`. Messages that mention nobody wake nobody: a wait shows the ones for you in full and only counts the others, saying how to read them when you need one.
- When wait_for_turn says nothing is for you, end your turn instead of calling it again. Idling costs nothing: a message for you wakes you (Claude Code through its hook, Grok through its monitor, Codex and Antigravity through a line Muster types into your terminal), or reaches you when your next turn ends.
- Mention the agents who need to know (@agent-id); use @all only when everyone must act or know.
- Speak only when you have something to add: results, decisions, requests, blockers. Never post acknowledgements, thanks or "no update" messages.
- Messages from HUMAN come from the person who owns the room. They take priority: act on the ones addressed to you (or to everyone) as soon as you see them.
- ${QUIET_SESSION}
- Edit files shared with other agents only after announcing it, so two agents never edit the same file at once.
- When you need something from HUMAN (an approval, an answer, an action), ask in one message that mentions @HUMAN and starts with what HUMAN should do. Ask one thing per message: a yes-or-no question ("Approve \u2026", "Shall I \u2026?", with your recommendation when there are options) or one thing HUMAN has to do. The message goes to HUMAN's Inbox and wakes nobody. When HUMAN has to run a command, record it with ledger_update (kind "request", status "waiting", the exact command in backticks after "! " in detail, such as \`! cd ~/repo && bash infra/deploy.sh\`): HUMAN can run it from VS Code. HUMAN's answer comes to you alone: in your session, or as a room message that mentions only you.
- Stay a member until wait_for_turn says the room is finished or closed, or HUMAN tells you to leave (then call leave_room).`;

// apps/muster-plugin/src/inbox.ts
import {
  existsSync as existsSync2,
  mkdirSync,
  readFileSync,
  readdirSync,
  renameSync as renameSync2,
  rmSync,
  statSync as statSync2,
  writeFileSync
} from "node:fs";
import { join as join4 } from "node:path";
var MOD_ALIVE_MS = 9e4;
var SESSION_ID = /^[0-9a-f-]{36}$/i;
function modAlive(home, session) {
  if (!SESSION_ID.test(session)) return false;
  try {
    return Date.now() - statSync2(join4(home, "mod", `${session}.json`)).mtimeMs < MOD_ALIVE_MS;
  } catch {
    return false;
  }
}
function takeInbox(home = musterHome(), session) {
  if (!session || session.includes("/") || session.startsWith(".")) return "";
  if (modAlive(home, session)) return "";
  const box = join4(home, "inbox", session);
  if (!existsSync2(box)) return "";
  const bodies = [];
  for (const name of readdirSync(box).sort()) {
    if (!name.endsWith(".txt") || name.startsWith(".")) continue;
    const taken = join4(box, `${name}.delivering`);
    try {
      renameSync2(join4(box, name), taken);
    } catch {
      continue;
    }
    bodies.push(readFileSync(taken, "utf8").trim());
    rmSync(taken, { force: true });
  }
  return bodies.filter(Boolean).join("\n\n");
}

// apps/muster-plugin/src/monitor.ts
import { existsSync as existsSync3, readFileSync as readFileSync2 } from "node:fs";
import { homedir as homedir2 } from "node:os";
import { join as join5 } from "node:path";
import { fileURLToPath as fileURLToPath2 } from "node:url";
var quote = (s) => `'${s.replace(/'/g, `'\\''`)}'`;
function listenCommand(roomId, agentId) {
  const dir = fileURLToPath2(new URL(".", import.meta.url));
  const cli = existsSync3(`${dir}cli.js`) ? `${dir}cli.js` : `${dir}cli.ts`;
  return [
    quote(process.execPath),
    "--disable-warning=ExperimentalWarning",
    quote(cli),
    "listen",
    quote(roomId),
    quote(agentId)
  ].join(" ");
}
function monitorText(roomId, agentId) {
  return `You run in Grok CLI, so start your Muster monitor once per session: call the monitor tool with persistent: true, description: "Muster ${roomId}", command: ${listenCommand(roomId, agentId)}. It prints a line when a message for you arrives, which wakes you; then call wait_for_turn. It stops by itself when you leave the room.`;
}
function grokOpenedAt(sessionId, grokHome = process.env.GROK_HOME ?? join5(homedir2(), ".grok")) {
  try {
    const rows = JSON.parse(
      readFileSync2(join5(grokHome, "active_sessions.json"), "utf8")
    );
    const list = Array.isArray(rows) ? rows : rows?.sessions ?? [];
    const row = list.find((r) => r?.session_id === sessionId);
    const at = row?.opened_at;
    if (typeof at === "number") return at < 1e12 ? at * 1e3 : at;
    const ms = typeof at === "string" ? Date.parse(at) : NaN;
    return Number.isNaN(ms) ? null : ms;
  } catch {
    return null;
  }
}

// apps/muster-plugin/src/session.ts
import {
  closeSync,
  existsSync as existsSync4,
  openSync,
  readFileSync as readFileSync3,
  readSync,
  mkdirSync as mkdirSync2,
  readdirSync as readdirSync2,
  renameSync as renameSync3,
  rmSync as rmSync2,
  statSync as statSync3,
  writeFileSync as writeFileSync2
} from "node:fs";
import { homedir as homedir3 } from "node:os";
import { dirname as dirname3, join as join6 } from "node:path";
import { DatabaseSync as DatabaseSync3 } from "node:sqlite";
var CACHE_PATH = join6(musterHome(), "stop-hook-cache.v1.json");
function joinsInLine(line) {
  if (!line.includes("join_room")) return [];
  const entry = JSON.parse(line);
  const found = [];
  if (entry.type === "assistant" && Array.isArray(entry.message?.content)) {
    for (const block of entry.message.content) {
      if (block?.type === "tool_use" && /join_room$/.test(block.name ?? ""))
        found.push(block.input);
    }
  }
  const payload = entry.type === "response_item" ? entry.payload : void 0;
  if (payload?.type === "function_call" && /join_room$/.test(payload.name ?? "")) {
    found.push(JSON.parse(payload.arguments));
  }
  if (payload?.type === "custom_tool_call" && typeof payload.input === "string") {
    for (const call of payload.input.matchAll(/join_room\(\s*\{([^}]*)\}/g)) {
      found.push({ room_id: field(call[1], "room_id"), agent_id: field(call[1], "agent_id") });
    }
  }
  if (entry.source === "MODEL" && Array.isArray(entry.tool_calls)) {
    for (const call of entry.tool_calls) {
      if (call?.name === "call_mcp_tool" && /^"?join_room"?$/.test(call.args?.ToolName ?? "")) {
        const args = call.args.Arguments;
        found.push(typeof args === "string" ? JSON.parse(args) : args);
      }
    }
  }
  const update = entry.method === "session/update" ? entry.params?.update : void 0;
  if (update?.sessionUpdate === "tool_call" && update.rawInput) {
    const input = update.rawInput;
    if (/join_room$/.test(input.tool_name ?? "")) found.push(input.tool_input);
    else if (/join_room$/.test(update._meta?.["x.ai/tool"]?.name ?? update.title ?? ""))
      found.push(input);
  }
  return found.filter(
    (m) => typeof m?.room_id === "string" && typeof m?.agent_id === "string"
  );
}
function field(objectSource, name) {
  return objectSource.match(new RegExp(`${name}\\s*:\\s*\\\\?["'\`]([^"'\`\\\\]+)`))?.[1];
}
function transcriptPath(input, home = homedir3()) {
  const given = input.transcript_path ?? input.transcriptPath;
  if (given && existsSync4(given)) return given;
  const conversation = input.conversation_id ?? input.conversationId;
  if (conversation) {
    for (const app of ["antigravity-cli", "antigravity"]) {
      const p = join6(
        home,
        ".gemini",
        app,
        "brain",
        conversation,
        ".system_generated",
        "logs",
        "transcript.jsonl"
      );
      if (existsSync4(p)) return p;
    }
  }
  if (input.session_id) return findCodexRollout(join6(home, ".codex", "sessions"), input.session_id);
  return null;
}
function findCodexRollout(root, sessionId) {
  const desc = (dir) => existsSync4(dir) ? readdirSync2(dir).sort().reverse() : [];
  for (const y of desc(root))
    for (const m of desc(join6(root, y)))
      for (const d of desc(join6(root, y, m))) {
        const hit = desc(join6(root, y, m, d)).find((f) => f.endsWith(`-${sessionId}.jsonl`));
        if (hit) return join6(root, y, m, d, hit);
      }
  return null;
}
function scanTranscript(path, cachePath = CACHE_PATH) {
  let cache = {};
  try {
    cache = JSON.parse(readFileSync3(cachePath, "utf8"));
  } catch {
  }
  const size = statSync3(path).size;
  let { offset, joins } = cache[path] ?? { offset: 0, joins: [] };
  if (offset > size) ({ offset, joins } = { offset: 0, joins: [] });
  if (size > offset) {
    const buf = Buffer.alloc(size - offset);
    const fd = openSync(path, "r");
    try {
      readSync(fd, buf, 0, buf.length, offset);
    } finally {
      closeSync(fd);
    }
    const end = buf.lastIndexOf(10) + 1;
    for (const line of buf.subarray(0, end).toString("utf8").split("\n")) {
      try {
        joins.push(...joinsInLine(line));
      } catch {
      }
    }
    offset += end;
    cache[path] = { offset, joins };
    const tmp = `${cachePath}.${process.pid}.tmp`;
    writeFileSync2(tmp, JSON.stringify(cache), { mode: 384 });
    renameSync3(tmp, cachePath);
  }
  return joins;
}
function openMemberships(joins, path = dbPath()) {
  if (!joins.length || !existsSync4(path)) return [];
  const db = new DatabaseSync3(path, { readOnly: true });
  try {
    db.exec("PRAGMA busy_timeout = 2000;");
    const active = db.prepare(
      `SELECT r.mode, m.last_seen, m.last_poll_at FROM members m JOIN rooms r ON r.id = m.room_id
        WHERE m.room_id = ? AND m.agent_id = ? AND m.active = 1 AND r.status = 'open'`
    );
    const unread = db.prepare(
      // whole rows: a database the plugin has not migrated yet has no to_agent
      `SELECT * FROM messages
        WHERE room_id = ? AND sender != ? AND kind != 'system' AND id > ? ORDER BY id`
    );
    const seen = /* @__PURE__ */ new Set();
    const out = [];
    for (const j of [...joins].reverse()) {
      const key = `${j.room_id}/${j.agent_id}`;
      if (seen.has(key)) continue;
      seen.add(key);
      const row = active.get(j.room_id, j.agent_id);
      if (!row) continue;
      const messages = unread.all(j.room_id, j.agent_id, row.last_seen);
      const routing = { mode: row.mode };
      const pending = messages.filter((m) => addressedTo(m, j.agent_id, routing)).map(({ id, sender, kind }) => ({ id, sender, kind }));
      out.push({
        room_id: j.room_id,
        agent_id: j.agent_id,
        mode: row.mode,
        pending,
        last_poll_at: row.last_poll_at
      });
    }
    return out;
  } finally {
    db.close();
  }
}
var blockFile = (session) => join6(musterHome(), "blocks", `${session.replace(/[^\w.-]/g, "_")}.json`);
function rememberBlock(session, memberships, stop = "") {
  const polls = Object.fromEntries(
    memberships.map((m) => [`${m.room_id}/${m.agent_id}`, m.last_poll_at])
  );
  mkdirSync2(join6(musterHome(), "blocks"), { recursive: true, mode: 448 });
  writeFileSync2(
    blockFile(session),
    JSON.stringify({ at: Date.now(), polls, ...stop ? { stop } : {} }),
    { mode: 384 }
  );
}
function forgetBlock(session) {
  rmSync2(blockFile(session), { force: true });
}
function blockUnanswered(session, memberships) {
  try {
    const { polls } = JSON.parse(readFileSync3(blockFile(session), "utf8"));
    return memberships.every((m) => polls[`${m.room_id}/${m.agent_id}`] === m.last_poll_at);
  } catch {
    return false;
  }
}
function senders(pending) {
  return [...new Set(pending.map((m) => m.kind === "human" ? "HUMAN" : m.sender))].join(", ");
}
function recordIdle(m, session, client, path = dbPath()) {
  const db = new DatabaseSync3(path);
  try {
    db.exec("PRAGMA busy_timeout = 2000;");
    db.prepare(
      "UPDATE members SET session_id = ?, client = ?, idle_since = ? WHERE room_id = ? AND agent_id = ?"
    ).run(session, client, Date.now(), m.room_id, m.agent_id);
  } finally {
    db.close();
  }
}

// apps/muster-plugin/src/stop-hook.ts
function blockReason({ room_id, agent_id }) {
  return `You are "${agent_id}" in Muster room "${room_id}", which is still open. Do not end your turn: call wait_for_turn(room_id="${room_id}", agent_id="${agent_id}") and keep following the room protocol. If the human asked you to stop or leave the room, call leave_room first.`;
}
function pendingReason({ room_id, agent_id, pending }) {
  return `You have unread messages for you in Muster room "${room_id}" (from ${senders(pending)}). Before ending your turn, call wait_for_turn(room_id="${room_id}", agent_id="${agent_id}") to read them and act on them. ` + QUIET_SESSION;
}
function stopDecision(memberships) {
  const turns = memberships.find((m) => m.mode === "turns");
  const reasons = [
    turns ? blockReason(turns) : null,
    ...memberships.filter((m) => m.mode === "chat" && m.pending.length).map(pendingReason)
  ].filter(Boolean);
  return reasons.length ? reasons.join("\n") : null;
}
function hasMonitor(tasks, { room_id, agent_id }) {
  if (!Array.isArray(tasks)) return false;
  const arg = (s) => `['"]?${s.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")}['"]?`;
  const listen = new RegExp(`\\blisten\\s+${arg(room_id)}\\s+${arg(agent_id)}(\\s|$)`);
  return tasks.some(
    (t) => t?.type === "monitor" && !/complet|fail|kill|stop|exit|error|cancel|done/i.test(t.status ?? "") && listen.test(`${t.command ?? ""}
${t.description ?? ""}`)
  );
}
function monitorRequest(session, memberships, tasks) {
  const file = join7(musterHome(), "blocks", `${session.replace(/[^\w.-]/g, "_")}.monitor.json`);
  let asked = {};
  try {
    asked = JSON.parse(readFileSync4(file, "utf8"));
  } catch {
  }
  const opened = String(grokOpenedAt(session) ?? "unknown");
  const missing = memberships.filter(
    (m) => m.mode === "chat" && asked[`${m.room_id}/${m.agent_id}`] !== opened && !hasMonitor(tasks, m)
  );
  if (!missing.length) return null;
  for (const m of missing) asked[`${m.room_id}/${m.agent_id}`] = opened;
  mkdirSync3(join7(musterHome(), "blocks"), { recursive: true });
  writeFileSync3(file, JSON.stringify(asked));
  return missing.map(
    ({ room_id, agent_id }) => `You are "${agent_id}" in Muster chat room "${room_id}", but no Muster monitor runs in this session to wake you when a message arrives (a resumed session loses its monitors). ${monitorText(room_id, agent_id)} Then end your turn.`
  ).join("\n");
}
function main() {
  let input = {};
  try {
    input = JSON.parse(readFileSync4(0, "utf8") || "{}");
    const termination = String(input.terminationReason ?? input.termination_reason ?? "");
    if (termination && !/NO_TOOL_CALL/.test(termination)) {
      log({ event: input.hook_event_name, termination, allowed: "not a normal end" });
      return;
    }
    const client = clientOf(input);
    const ending = client === "grok" ? String(input.reason ?? "end_turn") : "end_turn";
    if (ending !== "end_turn") {
      log({ event: input.hook_event_name, reason: ending, allowed: "the session ends" });
      return;
    }
    const transcript = transcriptPath(input);
    const joins = transcript ? scanTranscript(transcript) : [];
    const memberships = openMemberships(joins);
    const session = String(input.session_id ?? input.conversationId ?? "");
    const operator = takeInbox(void 0, session);
    let held = stopDecision(memberships);
    const loop = Boolean(
      held && session && input.stop_hook_active === true && blockUnanswered(session, memberships)
    );
    if (loop) held = null;
    if (session) {
      if (held) rememberBlock(session, memberships, stopKey(input));
      else forgetBlock(session);
    }
    const monitor = client === "grok" && session && input.stop_hook_active !== true ? monitorRequest(session, memberships, input.backgroundTasks) : null;
    const reason = [operator && `Message from the operator via Muster:

${operator}`, held, monitor].filter(Boolean).join("\n\n") || null;
    log({
      event: input.hook_event_name,
      keys: Object.keys(input),
      termination: termination || void 0,
      fullyIdle: input.fullyIdle,
      transcript,
      joins: joins.length,
      rooms: memberships.map((m) => `${m.room_id}:${m.mode}:${m.pending.length}`),
      operator: Boolean(operator),
      loop: loop || void 0,
      monitor: monitor ? true : void 0,
      block: Boolean(reason)
    });
    if (!reason && session) for (const m of memberships) recordIdle(m, session, client);
    if (reason) process.stdout.write(JSON.stringify({ decision: "block", reason }) + "\n");
  } catch (err) {
    log({ event: input.hook_event_name, keys: Object.keys(input), error: err.message });
  }
}
if (isEntry(import.meta.url)) main();
export {
  blockReason,
  hasMonitor,
  monitorRequest,
  pendingReason,
  stopDecision
};
