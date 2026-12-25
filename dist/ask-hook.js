#!/usr/bin/env -S node --disable-warning=ExperimentalWarning
import{createRequire}from'module';const require=createRequire(import.meta.url);

// apps/muster-plugin/src/ask-hook.ts
import { spawn } from "node:child_process";
import {
  closeSync,
  existsSync as existsSync3,
  fstatSync,
  openSync,
  readFileSync as readFileSync2,
  readSync,
  statSync as statSync3
} from "node:fs";
import { homedir as homedir2 } from "node:os";
import { join as join3 } from "node:path";
import { fileURLToPath as fileURLToPath2 } from "node:url";

// apps/muster-plugin/src/ask-capture.ts
import { createHash as createHash2 } from "node:crypto";

// apps/muster-plugin/src/hook-base.ts
import { createHash } from "node:crypto";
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
function grokRuns(input, env = process.env) {
  return clientOf(input) === "grok" || Boolean(env.GROK_HOOK_EVENT);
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

// apps/muster-plugin/src/call-summary.ts
var SUMMARY_MAX = 200;
var HIDDEN_CHARS = /(?![\n\t])[\p{Cc}\p{Cf}\p{Default_Ignorable_Code_Point}\u2028\u2029]/gu;
var escapeHidden = (text) => text.replace(HIDDEN_CHARS, (c) => `\\u{${c.codePointAt(0).toString(16)}}`);
function cap(text, max) {
  return text.length > max ? text.slice(0, max - 1) + "\u2026" : text;
}
var firstString = (input) => Object.values(input).find((v) => typeof v === "string");
function summarize(toolName, toolInput) {
  return escapeHidden(rawSummary(toolName, toolInput));
}
function rawSummary(toolName, toolInput) {
  if (toolName === "Bash" && typeof toolInput.command === "string")
    return cap(toolInput.command, SUMMARY_MAX);
  const first = firstString(toolInput);
  if (toolName.startsWith("mcp__"))
    return cap(first === void 0 ? toolName : `${toolName} ${first}`, SUMMARY_MAX);
  return cap(first ?? JSON.stringify(toolInput), SUMMARY_MAX);
}

// apps/muster-plugin/src/ask-text.ts
var PREFILTER_TAIL = 600;
var PLEASANTRY = /^(let me know if (you )?(need|have|want) anything( else)?|anything else|hope (this|that) helps|happy to help)[.!?]*$/i;
var PROTOCOL = /\b(wait_for_turn|join_room|leave_room|read_messages)\b/;
var PATTERNS = [
  ["shall I", /\bshall i\b/i],
  ["should I", /\bshould i\b/i],
  ["do you want", /\bdo you want\b/i],
  ["want me to", /\bwant me to\b/i],
  ["would you like", /\bwould you like\b/i],
  ["let me know which", /\blet me know which\b/i],
  ["ok to", /\b(ok|okay) to\b/i],
  ["ready to", /\bready to (push|merge|deploy|land)\b/i],
  ["waiting for your", /\bwaiting for your\b/i],
  ["your call", /\byour call\b/i],
  ["approve", /\bapprove\b/i],
  ["ister misin", /ister misin/i],
  ["onayl\u0131yor musun", /onaylıyor musun/i],
  ["devam edeyim mi", /devam edeyim mi/i],
  ["hangisi", /hangisi/i],
  ["\u662F\u5426", /是否/],
  ["\u8981\u4E0D\u8981", /要不要/]
];
function own(text) {
  return text.replace(/```[\s\S]*?(```|$)/g, "\n").replace(/`[^`\n]*`/g, " ").replace(/\bhttps?:\/\/\S+/g, " ").replace(/^\s*>.*$/gm, "");
}
function askPrefilter(text) {
  const tail = own(text).slice(-PREFILTER_TAIL);
  const last = tail.split(/\n\s*\n/).map((p) => p.trim()).filter(Boolean).at(-1) ?? "";
  if (!last) return { hit: false, reason: "empty" };
  if (PLEASANTRY.test(last.replace(/\s+/g, " "))) return { hit: false, reason: "pleasantry" };
  if (PROTOCOL.test(last)) return { hit: false, reason: "room protocol" };
  if (/[?？]/.test(last)) return { hit: true, reason: "question mark" };
  for (const [reason, pattern] of PATTERNS) if (pattern.test(last)) return { hit: true, reason };
  return { hit: false, reason: "no ask" };
}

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
var SESSION_ID = /^[\w.-]{1,128}$/;
var REPLY_TAG = /\[muster-reply ([\w.-]{1,64})\]/;
function cap2(value, max) {
  const s = typeof value === "string" ? value : "";
  return s.length <= max ? s : `${s.slice(0, max - 1)}\u2026`;
}
var FENCE = /```/g;
var fences = (s) => (s.match(FENCE) ?? []).length;
function offFence(s, at, step) {
  let i = at;
  while (i > 0 && i < s.length && s[i - 1] === "`" && s[i] === "`") i += step;
  return i;
}
function capText(value) {
  const s = typeof value === "string" ? value : "";
  const { text, textStart } = CAPTURE_LIMITS;
  if (s.length <= text) return s;
  const headEnd = offFence(s, textStart, -1);
  const tailStart = offFence(s, s.length - (text - textStart - 9), 1);
  let head = s.slice(0, headEnd);
  let tail = s.slice(tailStart);
  if (fences(head) % 2) head += "\n```";
  if (fences(s.slice(0, tailStart)) % 2) tail = `\`\`\`
${tail}`;
  return `${head}\u2026${tail}`;
}
var sha1 = (text) => createHash2("sha1").update(text).digest("hex");
function canonical(value) {
  if (Array.isArray(value)) return `[${value.map(canonical).join(",")}]`;
  if (value && typeof value === "object")
    return `{${Object.keys(value).sort().map((k) => `${JSON.stringify(k)}:${canonical(value[k])}`).join(",")}}`;
  return JSON.stringify(value) ?? "null";
}
function askInputHash(tool, input) {
  const counted = typeof input.command === "string" ? { command: input.command } : input;
  return sha1(canonical([tool, counted]));
}
function captureClient(input, env) {
  if (grokRuns(input, env)) return "grok";
  const client = clientOf(input);
  if (client !== "unknown") return client;
  const path = String(input.transcript_path ?? "");
  if (/\/sessions\/\d{4}\/\d{2}\/\d{2}\/rollout-[^/]*\.jsonl$/.test(path)) return "codex";
  return "unknown";
}
function questionFields(input) {
  const questions = Array.isArray(input?.questions) ? input.questions : [];
  const texts = questions.map((q) => typeof q?.question === "string" ? q.question : "").filter(Boolean).slice(0, CAPTURE_LIMITS.options);
  const first = questions[0];
  const options = (Array.isArray(first?.options) ? first.options : []).slice(0, CAPTURE_LIMITS.options).map((o) => cap2(o?.label, CAPTURE_LIMITS.short));
  return {
    question: cap2(texts.join("\n"), CAPTURE_LIMITS.question),
    options
  };
}
var QUESTION_TOOLS = {
  AskUserQuestion: "claude",
  request_user_input: "codex"
};
var toolInputOf = (input) => {
  const t = input.tool_input;
  return t && typeof t === "object" && !Array.isArray(t) ? t : {};
};
function captureRecord(input, env, now, io = {}) {
  const client = captureClient(input, env);
  if (client === "grok") return null;
  const sessionId = input.session_id ?? input.conversationId ?? input.conversation_id;
  if (typeof sessionId !== "string" || !SESSION_ID.test(sessionId)) return null;
  const named = typeof input.hook_event_name === "string" ? input.hook_event_name : "";
  const event = named || (io.stop ? "Stop" : "");
  const generation = cap2(
    client === "codex" ? input.turn_id : client === "claude" ? input.prompt_id : "",
    CAPTURE_LIMITS.id
  );
  const subId = cap2(input.agent_id, CAPTURE_LIMITS.id);
  const record = (fields, rest = {}) => ({
    v: 1,
    event,
    client,
    session_id: sessionId,
    request_id: cap2(rest.request_id ?? "", CAPTURE_LIMITS.id),
    generation,
    ...rest.kind ? { kind: rest.kind } : {},
    sub_agent: subId ? { id: subId, type: cap2(input.agent_type, CAPTURE_LIMITS.short) } : null,
    capture_ms: now,
    transcript_path: cap2(input.transcript_path ?? input.transcriptPath, CAPTURE_LIMITS.path),
    fields
  });
  const tool = typeof input.tool_name === "string" ? input.tool_name : "";
  const toolUseId = typeof input.tool_use_id === "string" ? input.tool_use_id : "";
  switch (event) {
    case "PreToolUse": {
      if (QUESTION_TOOLS[tool] !== client || !toolUseId) return null;
      return fit(
        record(
          { tool, ...questionFields(input.tool_input) },
          { request_id: toolUseId, kind: "question" }
        )
      );
    }
    case "PermissionRequest": {
      if (!tool || client !== "claude" && client !== "codex") return null;
      const toolInput = toolInputOf(input);
      const hash = askInputHash(tool, toolInput);
      const fields = {
        tool: cap2(tool, CAPTURE_LIMITS.short),
        input_hash: hash,
        detail: cap2(summarize(tool, toolInput), CAPTURE_LIMITS.detail)
      };
      if (client === "claude")
        return fit(record(fields, { request_id: `perm:${generation}:${hash.slice(0, 12)}` }));
      return fit(
        record(fields, {
          // the capture time tells two dialogs for the same call in one turn apart (Codex review A5–A8, 4)
          request_id: `perm:${generation}:${subId || "main"}:${hash.slice(0, 12)}:${now}`,
          kind: "permission"
        })
      );
    }
    case "PostToolUse":
    case "PostToolUseFailure":
      return fit(
        record(
          {
            tool: cap2(tool, CAPTURE_LIMITS.short),
            input_hash: askInputHash(tool, toolInputOf(input))
          },
          { request_id: toolUseId }
        )
      );
    case "Notification": {
      const type = cap2(input.notification_type, CAPTURE_LIMITS.short);
      if (type === "elicitation_dialog" || type === "elicitation_url_dialog") {
        const message = cap2(input.message, CAPTURE_LIMITS.question);
        return fit(
          record(
            { notification: type, question: message },
            {
              request_id: `elicit:${generation}:${sha1(`${type}
${message}
${now}`).slice(0, 12)}`,
              kind: "question"
            }
          )
        );
      }
      if (type === "permission_prompt" && client === "claude") {
        const permission = io.readMod?.(sessionId)?.permission;
        return fit(
          record({
            notification: type,
            ...permission && typeof permission.tool === "string" && permission.tool ? {
              mod_permission: {
                tool: cap2(permission.tool, CAPTURE_LIMITS.short),
                detail: cap2(permission.detail, CAPTURE_LIMITS.detail)
              }
            } : {}
          })
        );
      }
      return type ? fit(record({ notification: type })) : null;
    }
    case "Stop": {
      if (client === "agy") {
        const tail = io.readTail?.(sessionId);
        return fit(record(tail ? { tail: cap2(tail, CAPTURE_LIMITS.tail) } : {}));
      }
      return fit(
        record({
          text: capText(input.last_assistant_message),
          stop_hook_active: input.stop_hook_active === true,
          stop_key: stopKey(input)
        })
      );
    }
    case "UserPromptSubmit": {
      const reply = REPLY_TAG.exec(typeof input.prompt === "string" ? input.prompt : "")?.[1];
      return fit(record(reply ? { reply_id: reply } : {}));
    }
    case "Interrupt":
      return fit(record({}));
    case "SessionEnd":
      return fit(record({ reason: cap2(input.reason, CAPTURE_LIMITS.short) }));
    default:
      return null;
  }
}
function fit(record) {
  const size = () => Buffer.byteLength(JSON.stringify(record));
  for (const field of ["tail", "text", "detail", "question", "options"]) {
    if (size() <= CAPTURE_LIMITS.record) break;
    delete record.fields[field];
  }
  if (size() > CAPTURE_LIMITS.record) record.transcript_path = "";
  return record;
}
function mayFile(record) {
  if (record.kind) return true;
  if (record.client === "claude" && record.event === "PermissionRequest") return true;
  if (record.client === "claude" && record.fields.notification === "permission_prompt") return true;
  return record.event === "Stop" && (record.client === "claude" || record.client === "codex") && askPrefilter(record.fields.text ?? "").hit;
}

// apps/muster-plugin/src/ask-files.ts
import { randomBytes } from "node:crypto";
import {
  existsSync as existsSync2,
  mkdirSync,
  readdirSync,
  readFileSync,
  renameSync as renameSync2,
  statSync as statSync2,
  writeFileSync
} from "node:fs";
import { dirname, join as join2 } from "node:path";
var INGEST_LOCK_STALE_MS = 2 * 6e4;
function asksDir(home = musterHome()) {
  return join2(home, "asks");
}
function privateDir(dir) {
  mkdirSync(dir, { recursive: true, mode: 448 });
  tighten(dir, 448);
}
function writeAtomic(path, text) {
  const temp = join2(dirname(path), `.${randomBytes(6).toString("hex")}.tmp`);
  writeFileSync(temp, text, { mode: 384 });
  renameSync2(temp, path);
}
function captureOff(home = musterHome()) {
  try {
    return readFileSync(join2(asksDir(home), "mode"), "utf8").trim() === "off";
  } catch {
    return false;
  }
}
function spoolRecord(record, home = musterHome()) {
  const spool = join2(asksDir(home), "spool");
  privateDir(asksDir(home));
  privateDir(spool);
  const dir = join2(spool, record.session_id);
  privateDir(dir);
  const name = `${String(record.capture_ms).padStart(13, "0")}-${process.pid}-${randomBytes(4).toString("hex")}.json`;
  const path = join2(dir, name);
  writeAtomic(path, JSON.stringify(record));
  return path;
}
function noteHealth(client, event, at, home = musterHome()) {
  const path = join2(asksDir(home), "health.json");
  let health = {};
  try {
    const parsed = JSON.parse(readFileSync(path, "utf8"));
    if (parsed && typeof parsed === "object" && !Array.isArray(parsed))
      health = parsed;
  } catch {
  }
  const entry = health[client];
  health[client] = { ...entry && typeof entry === "object" ? entry : {}, [event]: at };
  privateDir(asksDir(home));
  writeAtomic(path, JSON.stringify(health));
}
function ingestLockFree(home = musterHome(), now = Date.now()) {
  try {
    return now - statSync2(join2(asksDir(home), "ingest.lock")).mtimeMs > INGEST_LOCK_STALE_MS;
  } catch {
    return true;
  }
}
var markerPath = (home, sessionId) => join2(asksDir(home), `${sessionId}.live`);
function noteLive(home, sessionId) {
  const path = markerPath(home, sessionId);
  if (existsSync2(path)) return;
  privateDir(asksDir(home));
  writeAtomic(path, "0");
}

// apps/muster-plugin/src/ask-hook.ts
var MOD_MAX_BYTES = 64 * 1024;
function ingestScript() {
  return fileURLToPath2(import.meta.url).replace(/ask-hook\.(ts|js)$/, "ask-ingester.$1");
}
function startIngester() {
  const script = ingestScript();
  if (!existsSync3(script)) return;
  const child = spawn(process.execPath, ["--disable-warning=ExperimentalWarning", script], {
    detached: true,
    stdio: "ignore"
  });
  child.on("error", () => {
  });
  child.unref();
}
function readMod(home) {
  return (sessionId) => {
    try {
      const path = join3(home, "mod", `${sessionId}.json`);
      const size = statSync3(path, { throwIfNoEntry: false })?.size;
      if (size === void 0 || size > MOD_MAX_BYTES) return null;
      return JSON.parse(readFileSync2(path, "utf8"));
    } catch {
      return null;
    }
  };
}
function readAgyTail(conversationId) {
  for (const app of ["antigravity-cli", "antigravity"]) {
    const path = join3(
      homedir2(),
      ".gemini",
      app,
      "brain",
      conversationId,
      ".system_generated",
      "logs",
      "transcript.jsonl"
    );
    let fd;
    try {
      fd = openSync(path, "r");
    } catch {
      continue;
    }
    try {
      const size = fstatSync(fd).size;
      const start = Math.max(0, size - AGY_TAIL_BYTES);
      const buf = Buffer.alloc(size - start);
      readSync(fd, buf, 0, buf.length, start);
      return buf.toString("utf8");
    } finally {
      closeSync(fd);
    }
  }
  return null;
}
function kindOf(err) {
  const e = err;
  return String(e?.code ?? e?.name ?? "Error");
}
function main(argv = process.argv.slice(2)) {
  let event = "";
  try {
    let input;
    try {
      input = JSON.parse(readFileSync2(0, "utf8") || "{}");
    } catch (err) {
      log({ event: "ask-hook", error: kindOf(err) });
      return;
    }
    if (!input || typeof input !== "object" || Array.isArray(input)) {
      log({ event: "ask-hook", error: "not an object" });
      return;
    }
    const payload = input;
    event = typeof payload.hook_event_name === "string" ? payload.hook_event_name : "";
    const home = musterHome();
    if (captureOff(home)) return;
    const now = Date.now();
    const record = captureRecord(payload, process.env, now, {
      stop: argv.includes("--stop"),
      readMod: readMod(home),
      readTail: readAgyTail
    });
    if (!record) return;
    spoolRecord(record, home);
    if (mayFile(record)) noteLive(home, record.session_id);
    noteHealth(record.client, record.event, now, home);
    if (ingestLockFree(home, now)) startIngester();
  } catch (err) {
    log({ event: "ask-hook", hook: event || void 0, error: kindOf(err) });
  }
}
if (isEntry(import.meta.url, "ask-hook")) main();
export {
  ingestScript,
  main
};
