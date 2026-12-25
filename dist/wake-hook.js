#!/usr/bin/env -S node --disable-warning=ExperimentalWarning
import{createRequire}from'module';const require=createRequire(import.meta.url);

// apps/muster-plugin/src/wake-hook.ts
import { mkdirSync as mkdirSync2, readFileSync as readFileSync2, renameSync as renameSync3, statSync as statSync3, writeFileSync as writeFileSync2 } from "node:fs";
import { dirname as dirname4, join as join5 } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { fileURLToPath as fileURLToPath2 } from "node:url";

// apps/muster-plugin/src/store.ts
import { DatabaseSync as DatabaseSync3 } from "node:sqlite";

// apps/muster-plugin/src/home.ts
import { homedir as homedir2 } from "node:os";
import { basename as basename2, dirname, join as join2, resolve, sep } from "node:path";
import { DatabaseSync } from "node:sqlite";

// apps/muster-plugin/src/hook-base.ts
import { appendFileSync, chmodSync, existsSync, realpathSync, renameSync, statSync } from "node:fs";
import { homedir } from "node:os";
import { basename, extname, join } from "node:path";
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
function isEntry(moduleUrl, name) {
  try {
    const script = realpathSync(process.argv[1] ?? "");
    return basename(script, extname(script)) === name && realpathSync(fileURLToPath(moduleUrl)) === script;
  } catch {
    return false;
  }
}

// apps/muster-plugin/src/home.ts
var dbPath = () => join2(musterHome(), "rooms.db");
var claudeDir = () => process.env.CLAUDE_CONFIG_DIR ?? join2(homedir2(), ".claude");

// apps/muster-plugin/src/resources.ts
var MAX_MINUTES = 24 * 60;
var SHARED_DROP_MS = 2 * 60 * 6e4;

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
var LEADING_ID = /^\s*([A-Za-z0-9][A-Za-z0-9._-]{0,39}):/;

// apps/muster-plugin/src/names.ts
import { DatabaseSync as DatabaseSync2 } from "node:sqlite";
var ID = /\bm\d{8}\b/g;
var CUT_ID = /\bm\d{3,7}…/g;
var formerNames = (m) => m.former ? JSON.parse(m.former) : [];
var fold = (name) => name.toLowerCase().replace(/[._-]+$/, "");
var goesBy = (m, who) => fold(m.name) === who;
var wentBy = (m, who) => formerNames(m).some((n) => fold(n) === who);
function findMember(who, members) {
  const exact = members.find((m) => m.agent_id === who);
  if (exact) return exact;
  const low = fold(who);
  const here = members.filter((m) => m.active);
  const left = members.filter((m) => !m.active);
  for (const group of [here, left]) {
    const found = group.find((m) => goesBy(m, low)) ?? group.find((m) => wentBy(m, low));
    if (found) return found;
  }
  return void 0;
}
function reveal(db, text) {
  if (!/\bm\d{3}/.test(text)) return text;
  const name = db.prepare("SELECT name FROM members WHERE agent_id = ?");
  const known = /* @__PURE__ */ new Map();
  return text.replace(ID, (id) => {
    if (!known.has(id)) known.set(id, name.get(id)?.name || id);
    return known.get(id);
  }).replace(CUT_ID, "\u2026");
}

// apps/muster-plugin/src/search.ts
var MESSAGE_BODY = "new.content";
var LEDGER_BODY = "new.title || char(10) || new.detail";
var fold2 = (sql) => `replace(${sql}, '\u0131', 'i')`;
var INDEX = `
CREATE VIRTUAL TABLE search_index USING fts5(
  room_id UNINDEXED, created_at UNINDEXED, body, tokenize = 'unicode61 remove_diacritics 2'
);
CREATE TRIGGER search_messages_ai AFTER INSERT ON messages WHEN new.kind != 'system' BEGIN
  INSERT INTO search_index (rowid, room_id, created_at, body)
  VALUES (new.id * 2, new.room_id, new.created_at, ${fold2(MESSAGE_BODY)});
END;
CREATE TRIGGER search_messages_au AFTER UPDATE OF content ON messages WHEN new.kind != 'system' BEGIN
  DELETE FROM search_index WHERE rowid = old.id * 2;
  INSERT INTO search_index (rowid, room_id, created_at, body)
  VALUES (new.id * 2, new.room_id, new.created_at, ${fold2(MESSAGE_BODY)});
END;
CREATE TRIGGER search_messages_ad AFTER DELETE ON messages BEGIN
  DELETE FROM search_index WHERE rowid = old.id * 2;
END;
CREATE TRIGGER search_ledger_ai AFTER INSERT ON ledger BEGIN
  INSERT INTO search_index (rowid, room_id, created_at, body)
  VALUES (new.id * 2 + 1, new.room_id, new.created_at, ${fold2(LEDGER_BODY)});
END;
CREATE TRIGGER search_ledger_au AFTER UPDATE OF title, detail ON ledger BEGIN
  DELETE FROM search_index WHERE rowid = old.id * 2 + 1;
  INSERT INTO search_index (rowid, room_id, created_at, body)
  VALUES (new.id * 2 + 1, new.room_id, new.created_at, ${fold2(LEDGER_BODY)});
END;
CREATE TRIGGER search_ledger_ad AFTER DELETE ON ledger BEGIN
  DELETE FROM search_index WHERE rowid = old.id * 2 + 1;
END;
INSERT INTO search_index (rowid, room_id, created_at, body)
  SELECT id * 2, room_id, created_at, ${fold2("content")} FROM messages WHERE kind != 'system';
INSERT INTO search_index (rowid, room_id, created_at, body)
  SELECT id * 2 + 1, room_id, created_at, ${fold2("title || char(10) || detail")} FROM ledger;
`;

// apps/muster-plugin/src/ask-capture.ts
var CAPTURE_LIMITS = {
  /** ids and generations */
  id: 200,
  /** tool names, option labels, notification types */
  short: 100,
  question: 4e3,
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
var ASK_KEY_SQL = "(key >= 'ask:' AND key < 'ask;')";
var PRIVATE_READER_SQL = "(key >= 'reader:' AND key < 'reader;' AND NOT (key >= 'reader:github:' AND key < 'reader:github;'))";
var PRIVATE_KEY_SQL = `(${ASK_KEY_SQL} OR ${PRIVATE_READER_SQL})`;
var DONE_RECENT_MS = 7 * 864e5;

// apps/muster-plugin/src/asks.ts
var RECORD_KEEP_MS = 10 * 6e4;
var ASK_LOCK_MAX_AGE_MS = 10 * 6e4;

// apps/muster-plugin/src/grants.ts
import { basename as basename3, dirname as dirname2, join as join3, resolve as resolve2 } from "node:path";
var ONE_SHOT_MAX_AGE_MS = 30 * 6e4;
var LOCAL_SETTINGS = join3(".claude", "settings.local.json");

// apps/muster-plugin/src/store.ts
var LEDGER_STALE_MS = 7 * 864e5;
var LEDGER_OWNER_GONE_MS = 14 * 864e5;
var LEDGER_RECENT_MS = 7 * 864e5;
function addressedTo(m, agentId, routing) {
  if (m.to_agent) return m.to_agent.toLowerCase() === agentId.toLowerCase();
  if (routing.mode !== "chat") return m.kind === "human";
  return mentions(m.content, agentId);
}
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
- Mention only the agents who have to act on the message, or would do something wrong without it (@agent-id). @all wakes everyone and interrupts their work, so think first: it is for what every agent must act on or know now. Muster holds an @all message once and asks who needs it. News for the record needs no mention.
- Speak only when you have something to add: results, decisions, requests, blockers. Never post acknowledgements, thanks or "no update" messages.
- Messages from HUMAN come from the person who owns the room. They take priority: act on the ones addressed to you (or to everyone) as soon as you see them.
- ${QUIET_SESSION}
- Edit files shared with other agents only after announcing it, so two agents never edit the same file at once.
- RESOURCES are the few important things the agents share (a website, a test machine, the main branch). Before you do anything with one, take it with the resource tool: say for what and for how many minutes, and release it when you are done. If it is in use you are in line and are woken when it is yours, so nobody needs to announce "hold" or "free again" in the room. A shared one never makes you wait; its list shows who else is on it, and whom to ask before you disturb them. Only HUMAN adds a resource. Without the tool: \`muster resource list\`.
- When you need something from HUMAN (an approval, an answer, an action), ask in one message that mentions @HUMAN and starts with what HUMAN should do. Ask one thing per message: a yes-or-no question ("Approve \u2026", "Shall I \u2026?", with your recommendation when there are options) or one thing HUMAN has to do. The message goes to HUMAN's Inbox and wakes nobody. When HUMAN has to run a command, record it with ledger_update (kind "request", status "waiting", the exact command in backticks after "! " in detail, such as \`! cd ~/repo && bash infra/deploy.sh\`): HUMAN can run it from VS Code. HUMAN's answer comes to you alone: in your session, or as a room message that mentions only you.
- Stay a member until wait_for_turn says the room is finished or closed, or HUMAN tells you to leave (then call leave_room).`;

// apps/muster-plugin/src/session.ts
import { spawn } from "node:child_process";
import {
  closeSync,
  existsSync as existsSync2,
  openSync,
  readFileSync,
  readSync,
  mkdirSync,
  readdirSync,
  renameSync as renameSync2,
  rmSync,
  statSync as statSync2,
  writeFileSync
} from "node:fs";
import { homedir as homedir3 } from "node:os";
import { dirname as dirname3, join as join4 } from "node:path";
import { DatabaseSync as DatabaseSync4 } from "node:sqlite";
var SCAN_CACHE = "stop-hook-cache.v2.json";
var CACHE_PATH = join4(musterHome(), SCAN_CACHE);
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
    const script = payload.input;
    for (const call of script.matchAll(/join_room\(\s*(?:\{([^}]*)\})?/g)) {
      const arg = (name) => field(call[1] ?? "", name) ?? field(script, name);
      found.push({ room_id: arg("room_id"), agent_id: arg("agent_id") });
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
  return objectSource.match(new RegExp(`${name}\\s*[:=]\\s*\\\\?["'\`]([^"'\`\\\\]+)`))?.[1];
}
function transcriptPath(input, home = homedir3()) {
  const given = input.transcript_path ?? input.transcriptPath;
  if (given && existsSync2(given)) return given;
  const conversation = input.conversation_id ?? input.conversationId;
  if (conversation) {
    for (const app of ["antigravity-cli", "antigravity"]) {
      const p = join4(
        home,
        ".gemini",
        app,
        "brain",
        conversation,
        ".system_generated",
        "logs",
        "transcript.jsonl"
      );
      if (existsSync2(p)) return p;
    }
  }
  if (input.session_id) return findCodexRollout(join4(home, ".codex", "sessions"), input.session_id);
  return null;
}
function findCodexRollout(root, sessionId) {
  const desc = (dir) => existsSync2(dir) ? readdirSync(dir).sort().reverse() : [];
  for (const y of desc(root))
    for (const m of desc(join4(root, y)))
      for (const d of desc(join4(root, y, m))) {
        const hit = desc(join4(root, y, m, d)).find((f) => f.endsWith(`-${sessionId}.jsonl`));
        if (hit) return join4(root, y, m, d, hit);
      }
  return null;
}
function scanTranscript(path, cachePath = CACHE_PATH) {
  let cache = {};
  try {
    cache = JSON.parse(readFileSync(cachePath, "utf8"));
  } catch {
  }
  const size = statSync2(path).size;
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
    writeFileSync(tmp, JSON.stringify(cache), { mode: 384 });
    renameSync2(tmp, cachePath);
  }
  return joins;
}
function openMemberships(joins, path = dbPath()) {
  if (!joins.length || !existsSync2(path)) return [];
  const db = new DatabaseSync4(path, { readOnly: true });
  try {
    db.exec("PRAGMA busy_timeout = 2000;");
    const active = db.prepare(
      `SELECT r.mode, m.last_seen, m.last_poll_at FROM members m JOIN rooms r ON r.id = m.room_id
        WHERE m.room_id = ? AND m.agent_id = ? AND m.active = 1 AND r.status = 'open'`
    );
    const members = db.prepare("SELECT * FROM members WHERE room_id = ? ORDER BY seq DESC");
    const unread = db.prepare(
      `SELECT * FROM messages
        WHERE room_id = ? AND sender != ? AND kind != 'system' AND id > ? ORDER BY id`
    );
    const seen = /* @__PURE__ */ new Set();
    const out = [];
    for (const j of [...joins].reverse()) {
      const me = findMember(
        j.agent_id,
        members.all(j.room_id).map((m) => ({
          ...m,
          name: m.name || m.agent_id
        }))
      );
      if (!me) continue;
      const { agent_id, name } = me;
      const key = `${j.room_id}/${agent_id}`;
      if (seen.has(key)) continue;
      seen.add(key);
      const row = active.get(j.room_id, agent_id);
      if (!row) continue;
      const messages = unread.all(j.room_id, agent_id, row.last_seen);
      const routing = { mode: row.mode };
      const pending = messages.filter((m) => addressedTo(m, agent_id, routing)).map(({ id, sender, kind }) => ({ id, sender: reveal(db, sender), kind }));
      out.push({
        room_id: j.room_id,
        agent_id,
        name,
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
var blockFile = (session) => join4(musterHome(), "blocks", `${session.replace(/[^\w.-]/g, "_")}.json`);
function heldAt(session) {
  try {
    return JSON.parse(readFileSync(blockFile(session), "utf8")).at ?? null;
  } catch {
    return null;
  }
}
function sessionStopped(session) {
  try {
    const [event] = readFileSync(join4(musterHome(), "state", session), "utf8").trim().split(" ");
    return event === "Stop" || event === "StopFailure";
  } catch {
    return true;
  }
}
function stateChangedAt(session) {
  try {
    return statSync2(join4(musterHome(), "state", session)).mtimeMs;
  } catch {
    return null;
  }
}
function stopFailedSince(session, at) {
  try {
    const path = join4(musterHome(), "state", session);
    return readFileSync(path, "utf8").startsWith("StopFailure") && statSync2(path).mtimeMs > at;
  } catch {
    return false;
  }
}
function claudeProcess(pid, dir = claudeDir()) {
  try {
    const found = JSON.parse(
      readFileSync(join4(dir, "sessions", `${pid}.json`), "utf8")
    );
    return found.pid === pid && typeof found.sessionId === "string" ? found : null;
  } catch {
    return null;
  }
}
function claudeIdle(pid, session, dir = claudeDir()) {
  const found = claudeProcess(pid, dir);
  return found?.sessionId === session && found.status === "idle";
}
function senders(pending) {
  return [...new Set(pending.map((m) => m.kind === "human" ? "HUMAN" : m.sender))].join(", ");
}
function startRelay(script, w, lock, env = process.env) {
  const relay2 = spawn(
    process.execPath,
    ["--disable-warning=ExperimentalWarning", script, "--relay", JSON.stringify(w)],
    { detached: true, stdio: "ignore", env }
  );
  if (!relay2.pid) return void 0;
  mkdirSync(dirname3(lock), { recursive: true });
  writeFileSync(lock, String(relay2.pid));
  relay2.unref();
  return relay2.pid;
}

// apps/muster-plugin/src/wake-hook.ts
var POLL_MS = Number(process.env.MUSTER_WAKE_POLL_MS ?? 2e3);
var IDLE_MS = Number(process.env.MUSTER_WAKE_IDLE_MS ?? 5e3);
var SAME_STOP_MS = 2e3;
var HANDOFF_MS = Number(process.env.MUSTER_WAKE_HANDOFF_MS ?? 12 * 36e5);
function wakeText({ room_id, name, pending }) {
  return `New messages for you in Muster room "${room_id}" (from ${senders(pending)}). Call wait_for_turn(room_id="${room_id}", agent_id="${name}") to read them and act on them. ` + QUIET_SESSION;
}
function alive(pid) {
  try {
    process.kill(pid, 0);
    return true;
  } catch (err) {
    return err.code === "EPERM";
  }
}
async function watch(w, gone, deadline) {
  const joins = scanTranscript(w.transcript);
  const lock = join5(musterHome(), "wake", w.session);
  const wokenFile = `${lock}.woken.json`;
  const woken = () => {
    try {
      return JSON.parse(readFileSync2(wokenFile, "utf8"));
    } catch {
      return {};
    }
  };
  const key = (m) => `${m.room_id}/${m.agent_id}`;
  const mine = () => readFileSync2(lock, "utf8") === String(process.pid);
  for (; ; ) {
    await sleep(POLL_MS);
    if (!mine()) return null;
    if (gone()) return null;
    let rooms;
    try {
      rooms = openMemberships(joins).filter((m) => m.mode === "chat");
    } catch {
      continue;
    }
    if (!rooms.length) return null;
    const seen = woken();
    const ready = rooms.find((m) => m.pending.some((p) => p.id > (seen[key(m)] ?? 0)));
    const atPrompt = sessionStopped(w.session) || w.fresh && (stateChangedAt(w.session) ?? 0) < w.started || claudeIdle(w.claude, w.session);
    const idle = atPrompt && Date.now() - statSync3(w.transcript).mtimeMs > IDLE_MS;
    if (ready && idle) {
      const held = heldAt(w.session) ?? 0;
      if (held >= w.started - SAME_STOP_MS && !stopFailedSince(w.session, held)) continue;
      if (!mine()) return null;
      seen[key(ready)] = Math.max(...ready.pending.map((p) => p.id));
      writeFileSync2(wokenFile, JSON.stringify(seen));
      log({ hook: "wake", event: "wake", room: ready.room_id, agent: ready.agent_id });
      return ready;
    }
    if (Date.now() >= deadline) return "handoff";
  }
}
function handOff(w) {
  const lock = join5(musterHome(), "wake", w.session);
  if (readFileSync2(lock, "utf8") !== String(process.pid)) return;
  const pid = startRelay(fileURLToPath2(import.meta.url), w, lock);
  if (pid) log({ hook: "wake", event: "handoff", pid });
}
async function relay(w) {
  const ready = await watch(w, () => !alive(w.claude), Infinity);
  if (!ready || ready === "handoff") return 0;
  const box = join5(musterHome(), "inbox", w.session);
  mkdirSync2(box, { recursive: true, mode: 448 });
  const name = `${Date.now()}-wake.txt`;
  writeFileSync2(join5(box, `.${name}`), wakeText(ready) + "\n", { mode: 384 });
  renameSync3(join5(box, `.${name}`), join5(box, name));
  return 0;
}
async function main(argv) {
  if (argv[0] === "--relay") return relay(JSON.parse(argv[1] ?? ""));
  const input = JSON.parse(readFileSync2(0, "utf8") || "{}");
  if (clientOf(input) !== "claude") return 0;
  const starting = input.hook_event_name === "SessionStart";
  const failed = input.hook_event_name === "StopFailure";
  const transcript = transcriptPath(input);
  if (!transcript) return 0;
  const first = openMemberships(scanTranscript(transcript));
  if (!first.some((m) => m.mode === "chat") || first.some((m) => m.mode === "turns")) return 0;
  const w = {
    session: String(input.session_id ?? "unknown"),
    transcript,
    claude: process.ppid,
    started: Date.now(),
    ...starting && input.source !== "compact" ? { fresh: true } : {}
  };
  const lock = join5(musterHome(), "wake", w.session);
  mkdirSync2(dirname4(lock), { recursive: true });
  writeFileSync2(lock, String(process.pid));
  log({
    hook: "wake",
    event: starting ? `session-start:${String(input.source ?? "")}` : failed ? "stop-failure" : "start",
    rooms: first.filter((m) => m.mode === "chat").map((m) => m.room_id),
    pid: process.pid
  });
  if (starting || failed) {
    handOff(w);
    return 0;
  }
  const ready = await watch(w, () => process.ppid !== w.claude, w.started + HANDOFF_MS);
  if (ready === "handoff") handOff(w);
  if (!ready || ready === "handoff") return 0;
  process.stderr.write(wakeText(ready) + "\n");
  return 2;
}
if (isEntry(import.meta.url, "wake-hook")) {
  main(process.argv.slice(2)).then(
    (code) => process.exit(code),
    (err) => {
      log({ hook: "wake", error: err.message });
      process.exit(0);
    }
  );
}
export {
  HANDOFF_MS,
  wakeText
};
