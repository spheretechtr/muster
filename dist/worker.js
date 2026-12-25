import{createRequire}from'module';const require=createRequire(import.meta.url);

// apps/muster-plugin/src/store.ts
import { DatabaseSync as DatabaseSync3 } from "node:sqlite";
import { randomBytes as randomBytes3 } from "node:crypto";
import { mkdirSync as mkdirSync2, readFileSync as readFileSync2, renameSync as renameSync3, writeFileSync } from "node:fs";
import { dirname as dirname3, join as join5 } from "node:path";

// apps/muster-plugin/src/home.ts
import { closeSync, existsSync as existsSync2, mkdirSync, openSync, realpathSync as realpathSync2, renameSync as renameSync2 } from "node:fs";
import { homedir as homedir2 } from "node:os";
import { basename as basename2, dirname, join as join2, resolve, sep } from "node:path";
import { DatabaseSync } from "node:sqlite";

// apps/muster-plugin/src/hook-base.ts
import { appendFileSync, chmodSync, existsSync, realpathSync, renameSync, statSync } from "node:fs";
import { homedir } from "node:os";
import { basename, extname, join } from "node:path";
var musterHome = () => process.env.MUSTER_HOME ?? join(homedir(), ".muster");
function tighten(path, mode) {
  try {
    if (statSync(path).mode & 63) chmodSync(path, mode);
  } catch {
  }
}

// apps/muster-plugin/src/home.ts
var dbPath = () => join2(musterHome(), "rooms.db");
function mayTightenFolder(dir, home = homedir2()) {
  if (basename2(resolve(dir)) !== ".muster") return false;
  try {
    const real = realpathSync2(dir);
    const user = realpathSync2(home);
    return real !== user && !(user + sep).startsWith(real.endsWith(sep) ? real : real + sep);
  } catch {
    return false;
  }
}
function ensurePrivateHome(home = musterHome()) {
  mkdirSync(home, { recursive: true, mode: 448 });
  if (mayTightenFolder(home)) tighten(home, 448);
}
function preparePrivateDb(path) {
  const dir = dirname(path);
  if (resolve(dir) === resolve(musterHome())) ensurePrivateHome(dir);
  else mkdirSync(dir, { recursive: true, mode: 448 });
  if (!existsSync2(path)) {
    try {
      closeSync(openSync(path, "wx", 384));
    } catch {
    }
  }
}
function tightenDb(path) {
  for (const f of [path, `${path}-wal`, `${path}-shm`]) tighten(f, 384);
}
var claudeDir = () => process.env.CLAUDE_CONFIG_DIR ?? join2(homedir2(), ".claude");
var codexDir = () => process.env.CODEX_HOME || join2(homedir2(), ".codex");

// apps/muster-plugin/src/lock.ts
var LOCK_STALE_MS = 6e4;
var LOCK_NAME = /^[A-Za-z0-9][A-Za-z0-9._-]{0,39}$/;
function processAlive(pid) {
  try {
    process.kill(pid, 0);
    return true;
  } catch (err) {
    return err.code === "EPERM";
  }
}
var Locks = class {
  db;
  now;
  alive;
  constructor(db, opts) {
    this.db = db;
    this.now = opts.now;
    this.alive = opts.alive ?? processAlive;
  }
  checkName(name) {
    if (!LOCK_NAME.test(name))
      throw new Error(`Invalid lock name "${name}": use 1-40 letters, digits, ".", "_" or "-".`);
  }
  /** Queues a ticket for the lock; tryAcquire takes the lock when it is the ticket's turn. */
  enqueue(name, input) {
    this.checkName(name);
    const now = this.now();
    const { lastInsertRowid } = this.db.prepare(
      "INSERT INTO locks (name, who, why, pid, queued_at, heartbeat_at) VALUES (?, ?, ?, ?, ?, ?)"
    ).run(name, input.who, input.why, input.pid, now, now);
    return this.ticket(Number(lastInsertRowid));
  }
  /**
   * Takes the lock for the ticket when nobody holds it and no earlier live waiter that still polls is queued.
   * Refreshes the ticket's heartbeat. Throws when the ticket is gone (its lock was broken).
   */
  tryAcquire(id) {
    return this.tx(() => {
      const mine = this.ticket(id);
      if (!mine) throw new Error(`Lock ticket ${id} is no longer queued (the lock was broken).`);
      const now = this.now();
      this.db.prepare("UPDATE locks SET heartbeat_at = ? WHERE id = ?").run(now, id);
      const lock = this.view(mine.name);
      if (this.may(mine, lock)) {
        this.db.prepare("UPDATE locks SET acquired_at = ? WHERE id = ?").run(now, id);
        return { acquired: true, lock: this.view(mine.name) };
      }
      return { acquired: lock.holders.some((t) => t.id === id), lock };
    });
  }
  /**
   * Whether a waiting ticket's turn has come: nobody holds the lock and nobody is in line before it. On a shared
   * resource only a ticket that wants it alone, on it or before this one in line, stands in the way.
   */
  may(ticket, lock) {
    const now = this.now();
    if (!lock.waiters.some((t) => t.id === ticket.id)) return false;
    const before = lock.waiters.filter(
      // an agent in line does not poll; a command that stopped polling is passed over
      (t) => t.id < ticket.id && (t.agent_id || now - t.heartbeat_at <= LOCK_STALE_MS)
    );
    const others = [...lock.holders, ...before];
    return !others.some((t) => !lock.shared || ticket.alone || t.alone);
  }
  /** Records that the ticket's process still runs; false when the ticket is gone. */
  heartbeat(id) {
    return Number(
      this.db.prepare("UPDATE locks SET heartbeat_at = ? WHERE id = ?").run(this.now(), id).changes
    ) > 0;
  }
  /** Gives the lock up, or leaves the queue. */
  release(id) {
    this.db.prepare("DELETE FROM locks WHERE id = ?").run(id);
  }
  /** Drops a lock's holder by hand (a hung process); the next waiter goes. Returns the dropped ticket. */
  breakHolder(name) {
    return this.tx(() => {
      const { holder } = this.view(name);
      if (holder) this.release(holder.id);
      return holder;
    });
  }
  /** Every lock with a holder or waiters, by name. */
  list() {
    return this.tx(() => {
      const names = this.db.prepare("SELECT DISTINCT name FROM locks ORDER BY name").all();
      return names.map(({ name }) => this.view(name)).filter((l) => l.holder || l.waiters.length);
    });
  }
  /** The lock's live tickets; removes those whose process is dead. Callers are inside tx. */
  view(name) {
    const tickets = this.db.prepare("SELECT * FROM locks WHERE name = ? ORDER BY id").all(name);
    const live = tickets.filter((t) => {
      if (this.alive(t.pid)) return true;
      this.release(t.id);
      return false;
    });
    const holders = live.filter((t) => t.acquired_at !== null);
    return {
      name,
      holder: holders[0] ?? null,
      holders,
      shared: Boolean(
        this.db.prepare("SELECT 1 FROM resources WHERE name = ? AND shared = 1").get(name)
      ),
      waiters: live.filter((t) => t.acquired_at === null)
    };
  }
  ticket(id) {
    return this.db.prepare("SELECT * FROM locks WHERE id = ?").get(id);
  }
  tx(fn) {
    this.db.exec("BEGIN IMMEDIATE");
    try {
      const result = fn();
      this.db.exec("COMMIT");
      return result;
    } catch (err) {
      this.db.exec("ROLLBACK");
      throw err;
    }
  }
};
function age(ms) {
  const s = Math.max(0, Math.floor(ms / 1e3));
  if (s < 60) return `${s}s`;
  const m = Math.floor(s / 60);
  if (m < 60) return `${m}m`;
  return `${Math.floor(m / 60)}h${String(m % 60).padStart(2, "0")}m`;
}

// apps/muster-plugin/src/resources.ts
import { randomInt } from "node:crypto";
var RESOURCES_SCHEMA = `
CREATE TABLE IF NOT EXISTS resources (
  name       TEXT PRIMARY KEY,
  title      TEXT NOT NULL,
  room_id    TEXT NOT NULL,
  shared     INTEGER NOT NULL DEFAULT 0,
  created_at INTEGER NOT NULL,
  former     TEXT NOT NULL DEFAULT ''
);
`;
var RESOURCES_MIGRATION = "ALTER TABLE resources ADD COLUMN former TEXT NOT NULL DEFAULT ''";
var RESOURCES_SENDER = "resources";
var MAX_MINUTES = 24 * 60;
var SHARED_DROP_MS = 2 * 60 * 6e4;
var fold = (s) => s.replace(/[ıİ]/g, "i").normalize("NFKD").replace(/[\u0300-\u036f]/g, "").replace(/\s+/g, " ").trim().toLowerCase();
var clip = (s) => {
  const line = s.replace(/\s+/g, " ").trim();
  return line.length > 120 ? `${line.slice(0, 119)}\u2026` : line;
};
var Resources = class {
  db;
  locks;
  now;
  tx;
  tell;
  constructor(db, opts) {
    this.db = db;
    this.locks = opts.locks;
    this.now = opts.now;
    this.tx = opts.tx;
    this.tell = opts.tell;
  }
  /** Puts a resource on a room's list (HUMAN's). lock: the lock name a script takes for it. Returns its id. */
  add(input) {
    const title = clip(input.title);
    if (!title) throw new Error("Give the resource a name.");
    if (input.lock) this.locks.checkName(input.lock);
    return this.tx(() => {
      this.checkTitle(title);
      const rows = this.rows();
      if (input.lock && rows.some((r) => r.name === input.lock))
        throw new Error(`The lock ${input.lock} is on a list already.`);
      let name = input.lock ?? "";
      while (!name || !input.lock && rows.some((r) => r.name === name))
        name = `r${randomInt(1e7, 1e8)}`;
      this.db.prepare(
        "INSERT INTO resources (name, title, room_id, shared, created_at) VALUES (?, ?, ?, ?, ?)"
      ).run(name, title, input.room_id, input.shared ? 1 : 0, this.now());
      return name;
    });
  }
  /** Gives a resource another title (HUMAN's); who is on it stays, and its older titles still find it. */
  rename(which, to) {
    const title = clip(to);
    if (!title) throw new Error("Give the resource a name.");
    this.tx(() => {
      const resource = this.need(which);
      this.checkTitle(title, resource.name);
      const former = [.../* @__PURE__ */ new Set([...resource.former, resource.title])].filter((t) => t !== title);
      this.db.prepare("UPDATE resources SET title = ?, former = ? WHERE name = ?").run(title, former.join("\n"), resource.name);
    });
  }
  /** Takes a resource off the list (HUMAN's); refused while it is in use. */
  remove(which) {
    this.tx(() => {
      const resource = this.need(which);
      const { users, waiting } = this.view(resource);
      if (users.length || waiting.length)
        throw new Error(`${resource.title} is in use; free it first, or wait until it is free.`);
      this.db.prepare("DELETE FROM resources WHERE name = ?").run(resource.name);
    });
  }
  /** The resource that a text means: its id, its title, or a title it had. */
  find(which, roomId) {
    return this.match(this.rows(roomId), which);
  }
  match(rows, which) {
    const text = fold(which);
    return rows.find((r) => r.name === which) ?? rows.find((r) => fold(r.title) === text) ?? rows.find((r) => r.former.some((t) => fold(t) === text));
  }
  checkTitle(title, self = "") {
    const other = this.rows().find((r) => r.name !== self && fold(r.title) === fold(title));
    if (other) throw new Error(`There is a resource "${other.title}" already.`);
  }
  /** The room's resources, in the order they were added; every room's without one. */
  list(roomId) {
    const rows = this.rows(roomId);
    return rows.length ? this.tx(() => rows.map((r) => this.view(r))) : [];
  }
  /**
   * Takes the resource for the agent, or puts it in line. Again by the same agent: the time counts from now, which is
   * how it says that it needs longer.
   */
  take(which, input) {
    const minutes = Math.trunc(input.minutes);
    if (!(minutes >= 1 && minutes <= MAX_MINUTES))
      throw new Error(`Say for how many minutes: 1 to ${MAX_MINUTES}.`);
    if (!input.why.trim()) throw new Error("Say in a few words what you use it for.");
    return this.tx(() => {
      const resource = this.need(which, input.room_id);
      const { name, title } = resource;
      const now = this.now();
      const lock = this.locks.view(name);
      const held2 = lock.holders.find((t) => t.agent_id === input.agent);
      const mine = held2 ?? lock.waiters.find((t) => t.agent_id === input.agent);
      const alone = input.alone ?? Boolean(mine?.alone);
      if (held2 && alone && !held2.alone && lock.holders.length > 1)
        throw new Error(
          `Others are on ${title} too. Release it, then take it again with alone: you get it when they are done.`
        );
      const forMs = minutes * 6e4 + (held2 ? now - held2.acquired_at : 0);
      if (mine)
        this.db.prepare(
          "UPDATE locks SET why = ?, pid = ?, for_ms = ?, asked_at = NULL, alone = ? WHERE id = ?"
        ).run(clip(input.why), input.pid, forMs, alone ? 1 : 0, mine.id);
      else
        this.db.prepare(
          `INSERT INTO locks (name, who, why, pid, queued_at, heartbeat_at, agent_id, room_id, for_ms, alone)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`
        ).run(
          name,
          input.agent,
          clip(input.why),
          input.pid,
          now,
          now,
          input.agent,
          input.room_id,
          forMs,
          alone ? 1 : 0
        );
      this.grant(resource, input.agent);
      const view = this.locks.view(name);
      return {
        yours: view.holders.some((t) => t.agent_id === input.agent),
        resource: this.view(resource)
      };
    });
  }
  /** The agent is done with the resource, or leaves its line. False when it was neither on it nor in line. */
  release(which, agent) {
    return this.tx(() => {
      const resource = this.need(which);
      const lock = this.locks.view(resource.name);
      const mine = [...lock.holders, ...lock.waiters].filter((t) => t.agent_id === agent);
      for (const t of mine) this.locks.release(t.id);
      this.grant(resource);
      return mine.length > 0;
    });
  }
  /** HUMAN takes the resource from everyone on it; the agents among them are told. Returns who was on it. */
  free(which) {
    return this.tx(() => {
      const resource = this.need(which);
      const { holders } = this.locks.view(resource.name);
      for (const t of holders) {
        this.locks.release(t.id);
        if (t.agent_id)
          this.tell(
            t.room_id,
            t.agent_id,
            `HUMAN took ${resource.title} from you. Stop using it; take it again if you still need it.`
          );
      }
      this.grant(resource);
      return holders.map((t) => t.who);
    });
  }
  /** An agent that leaves its room leaves its resources too. Callers are inside tx. */
  drop(agent) {
    this.db.prepare("DELETE FROM locks WHERE agent_id = ?").run(agent);
  }
  /** Whether the agent has the resource, so that a script it runs need not wait for it. */
  holds(name, agent) {
    return this.tx(() => this.locks.view(name).holders.some((t) => t.agent_id === agent));
  }
  /** The resources the agent is on. */
  heldBy(agent) {
    if (!this.agentTickets()) return [];
    return this.rows().flatMap((r) => {
      const t = this.tx(() => this.locks.view(r.name)).holders.find((h) => h.agent_id === agent);
      return t ? [{ ...r, why: t.why }] : [];
    });
  }
  /**
   * Gives free resources to the next in line, and asks an agent whose time is over, once. Runs with every change, with
   * `muster state --watch` and with every Inbox tick, so a session that ended frees its resource as well.
   */
  round() {
    if (!this.agentTickets()) return;
    this.tx(() => {
      const now = this.now();
      for (const resource of this.rows()) {
        this.grant(resource);
        const { holders, waiters } = this.locks.view(resource.name);
        for (const t of holders) {
          const until = untilOf(t);
          if (!t.agent_id || until === null || until > now) continue;
          if (t.asked_at === null) {
            this.db.prepare("UPDATE locks SET asked_at = ? WHERE id = ?").run(now, t.id);
            const next = waiters.length ? ` Waiting for it: ${waiters.map((w) => w.who).join(", ")}.` : "";
            this.tell(
              t.room_id,
              t.agent_id,
              `Your time on ${resource.title} is over (${t.why}).${next} Done? Release it: ${howTo("release", resource, t.who)}. Still using it? Say for how much longer: ${howTo("take", resource, t.who)}.`
            );
          } else if (resource.shared && !t.alone && now - t.asked_at > SHARED_DROP_MS) {
            this.locks.release(t.id);
          }
        }
        this.grant(resource);
      }
    });
  }
  /** Whether an agent is on a resource or in line: without one there is nothing to do. */
  agentTickets() {
    return Boolean(this.db.prepare("SELECT 1 FROM locks WHERE agent_id != '' LIMIT 1").get());
  }
  rows(roomId) {
    const rows = this.db.prepare("SELECT * FROM resources WHERE ? IS NULL OR room_id = ? ORDER BY created_at, name").all(roomId ?? null, roomId ?? null);
    return rows.map(({ name, title, room_id, shared, former }) => ({
      name,
      title,
      room_id,
      shared: Boolean(shared),
      former: former.split("\n").filter(Boolean)
    }));
  }
  need(which, roomId) {
    const rows = this.rows(roomId);
    const found = this.match(rows, which);
    if (found) return found;
    const known = rows.map((r) => r.title).join(", ");
    throw new Error(
      `There is no resource "${which}"${known ? `; there are: ${known}` : ""}. Only HUMAN adds one. If something important that agents share is missing, ask with one message that mentions @HUMAN.`
    );
  }
  /** Gives the resource to the agents whose turn it is and tells them, except the one that asks right now. */
  grant(resource, asking = "") {
    for (; ; ) {
      const lock = this.locks.view(resource.name);
      const next = lock.waiters.find((t) => t.agent_id && this.locks.may(t, lock));
      if (!next) return;
      this.db.prepare("UPDATE locks SET acquired_at = ? WHERE id = ?").run(this.now(), next.id);
      if (next.agent_id !== asking)
        this.tell(
          next.room_id,
          next.agent_id,
          `${resource.title} is yours now (${next.why}). When you are done, release it: ${howTo("release", resource, next.who)}.`
        );
    }
  }
  /** Callers are inside tx. */
  view(resource) {
    const { holders, waiters } = this.locks.view(resource.name);
    const use = (t) => ({
      who: t.who,
      why: t.why,
      since: t.acquired_at ?? t.queued_at,
      until: untilOf(t),
      alone: Boolean(t.alone)
    });
    const { name, title, room_id, shared } = resource;
    return { name, title, room_id, shared, users: holders.map(use), waiting: waiters.map(use) };
  }
};
var untilOf = (t) => t.acquired_at !== null && t.for_ms !== null ? t.acquired_at + t.for_ms : null;
var howTo = (verb, r, who) => verb === "release" ? `the resource tool, or \`muster resource release "${r.title}" --who ${who}\`` : `the resource tool again, or \`muster resource take "${r.title}" --who ${who} --why "<what>" --minutes <n>\``;
function describeUse(u, now) {
  const left = u.until === null ? "" : u.until > now ? `, about ${age(u.until - now)} more` : `, ${age(now - u.until)} over its time`;
  return `${u.who}${u.why ? ` (${u.why})` : ""} for ${age(now - u.since)}${left}${u.alone ? ", alone" : ""}`;
}
function takenMessage({ yours, resource }, now) {
  const list = formatResources([resource], now);
  return yours ? `${resource.title} is yours. Release it as soon as you are done; if you need longer, take it again with the new time.
${list}` : `NOT YOURS YET: ${resource.title} is in use and you are in line. Do not use it now. Go on with other work or end your turn; you are woken when it is yours.
${list}`;
}
function formatResources(list, now) {
  if (!list.length) return "This room has no resources. Only HUMAN adds one.";
  return list.flatMap((r) => [
    `${r.title}${r.shared ? " [shared]" : ""}: ` + (r.users.length ? `used by ${r.users.map((u) => describeUse(u, now)).join("; ")}` : "free"),
    ...r.waiting.map((u, i) => `  ${i + 1}. in line: ${u.who}${u.why ? ` (${u.why})` : ""}`)
  ]).join("\n");
}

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
function mapMentions(text, to) {
  const inline = (s) => s.replace(
    INLINE,
    (whole, _ticks, _code, bold, id) => id !== void 0 ? `@${to(id)}` : bold !== void 0 ? `**${inline(bold)}**` : whole
  );
  const mapped = [];
  let fenced = false;
  for (const line of text.split("\n")) {
    const fence = fenced ? /^\s*```\s*$/.test(line) : FENCE.test(line);
    mapped.push(fenced || fence ? line : inline(line));
    if (fence) fenced = !fenced;
  }
  return mapped.join("\n").replace(LEADING_ID, (whole, id) => whole.replace(`${id}:`, () => `${to(id)}:`));
}

// apps/muster-plugin/src/names.ts
import { randomInt as randomInt2 } from "node:crypto";
import { readdirSync, readFileSync } from "node:fs";
import { join as join3 } from "node:path";
import { DatabaseSync as DatabaseSync2 } from "node:sqlite";
var ID = /\bm\d{8}\b/g;
var CUT_ID = /\bm\d{3,7}…/g;
var IS_ID = "GLOB 'm[0-9][0-9][0-9][0-9][0-9][0-9][0-9][0-9]'";
var plainIds = () => process.env.MUSTER_PLAIN_IDS === "1";
var RESERVED_NAMES = /* @__PURE__ */ new Set([
  "all",
  "everyone",
  "human",
  "system",
  "resources",
  "inbox-tick"
]);
function newAgentId(db, name) {
  if (plainIds()) return name;
  const taken = db.prepare("SELECT 1 FROM members WHERE agent_id = ?");
  for (; ; ) {
    const id = `m${randomInt2(1e7, 1e8)}`;
    if (!taken.get(id)) return id;
  }
}
var formerNames = (m) => m.former ? JSON.parse(m.former) : [];
var fold2 = (name) => name.toLowerCase().replace(/[._-]+$/, "");
var goesBy = (m, who) => fold2(m.name) === who;
var wentBy = (m, who) => formerNames(m).some((n) => fold2(n) === who);
function findMember(who, members) {
  const exact = members.find((m) => m.agent_id === who);
  if (exact) return exact;
  const low = fold2(who);
  const here = members.filter((m) => m.active);
  const left = members.filter((m) => !m.active);
  for (const group of [here, left]) {
    const found = group.find((m) => goesBy(m, low)) ?? group.find((m) => wentBy(m, low));
    if (found) return found;
  }
  return void 0;
}
var idOf = (who, members) => findMember(who, members)?.agent_id ?? who;
var toIds = (text, members) => mapMentions(text, (who) => idOf(who, members));
function reveal(db, text) {
  if (!/\bm\d{3}/.test(text)) return text;
  const name = db.prepare("SELECT name FROM members WHERE agent_id = ?");
  const known = /* @__PURE__ */ new Map();
  return text.replace(ID, (id) => {
    if (!known.has(id)) known.set(id, name.get(id)?.name || id);
    return known.get(id);
  }).replace(CUT_ID, "\u2026");
}
function givenNames(claudeDir2) {
  const names = /* @__PURE__ */ new Map();
  const dir = join3(claudeDir2, "sessions");
  let files = [];
  try {
    files = readdirSync(dir).filter((f) => f.endsWith(".json"));
  } catch {
  }
  for (const f of files) {
    try {
      const s = JSON.parse(readFileSync(join3(dir, f), "utf8"));
      if (s.nameSource === "user" && typeof s.name === "string" && typeof s.sessionId === "string")
        names.set(s.sessionId, s.name);
    } catch {
    }
  }
  return names;
}
var NAME_WORDS = 3;
function codexNames(codexDir2, sessions) {
  const names = /* @__PURE__ */ new Map();
  if (!sessions.length) return names;
  let db;
  try {
    const version = (f) => Number(/^state_(\d+)\.sqlite$/.exec(f)?.[1] ?? 0);
    const [file] = readdirSync(codexDir2).filter((f) => version(f)).sort((a, b) => version(b) - version(a));
    if (!file) return names;
    db = new DatabaseSync2(join3(codexDir2, file), { readOnly: true, timeout: 500 });
    const thread = db.prepare("SELECT name FROM threads WHERE id = ?");
    for (const id of sessions) {
      const name = thread.get(id)?.name?.trim();
      if (name && name.split(/\s+/).length <= NAME_WORDS) names.set(id, name);
    }
  } catch {
  } finally {
    db?.close();
  }
  return names;
}
function sessionNames(db, dirs) {
  const codex = db.prepare(
    `SELECT DISTINCT m.session_id AS id FROM members m JOIN rooms r ON r.id = m.room_id
        WHERE m.active = 1 AND m.client = 'codex' AND m.session_id IS NOT NULL AND r.status = 'open'`
  ).all();
  return new Map([
    ...givenNames(dirs.claude),
    ...codexNames(
      dirs.codex,
      codex.map((m) => m.id)
    )
  ]);
}
function mentionable(name) {
  const trim = (s) => s.replace(/^[^A-Za-z0-9]+|[^A-Za-z0-9]+$/g, "");
  const plain = name.normalize("NFKD").replace(new RegExp("\\p{M}", "gu"), "").replace(/ı/g, "i");
  return trim(trim(plain.replace(/[^A-Za-z0-9._-]+/g, "-")).slice(0, 40));
}
function syncNames(db, given, now) {
  const members = db.prepare(
    `SELECT m.* FROM members m JOIN rooms r ON r.id = m.room_id
        WHERE m.active = 1 AND m.session_id IS NOT NULL AND r.status = 'open'`
  ).all();
  const inRoom = db.prepare("SELECT * FROM members WHERE room_id = ? AND active = 1");
  let changed = 0;
  for (const m of members) {
    const name = mentionable(given.get(m.session_id) ?? "");
    if (!name || name === m.name || RESERVED_NAMES.has(name.toLowerCase())) continue;
    const others = inRoom.all(m.room_id).filter(
      (o) => o.agent_id !== m.agent_id
    );
    if (findMember(name, others)) continue;
    const former = [.../* @__PURE__ */ new Set([...formerNames(m), m.name])].filter((n) => n !== name);
    const { changes } = db.prepare(
      "UPDATE members SET name = ?, former = ? WHERE room_id = ? AND agent_id = ? AND name = ?"
    ).run(name, JSON.stringify(former), m.room_id, m.agent_id, m.name);
    if (!changes) continue;
    changed++;
    db.prepare(
      `INSERT INTO messages (room_id, sender, kind, content, done, created_at) VALUES (?, 'system', 'system', ?, 0, ?)`
    ).run(m.room_id, `${m.name} is now called ${name}.`, now);
  }
  return changed;
}
var ABOUT = /^((?:▶|⏭) )?([A-Za-z0-9][\w.-]*)(?= (?:joined|is back|left the room|was removed|skipped|dropped L\d))/;
var SPEAKS_FOR = /^(agent|blocked|ask|session):([A-Za-z0-9][\w.-]*)$/;
function numberMembers(db) {
  if (plainIds()) return;
  const old = `SELECT * FROM members WHERE agent_id NOT ${IS_ID}`;
  if (!db.prepare(`${old} LIMIT 1`).get()) return;
  db.exec("BEGIN IMMEDIATE");
  try {
    const rows = db.prepare(old).all();
    for (const room of new Set(rows.map((r) => r.room_id)))
      numberRoom(
        db,
        room,
        rows.filter((r) => r.room_id === room)
      );
    db.exec("COMMIT");
  } catch (err) {
    db.exec("ROLLBACK");
    throw err;
  }
}
function numberRoom(db, room, rows) {
  const ids = /* @__PURE__ */ new Map();
  for (const { agent_id: name } of rows) {
    const numbered = db.prepare(`SELECT * FROM members WHERE room_id = ? AND agent_id ${IS_ID}`).all(room);
    const known = findMember(name, numbered)?.agent_id;
    if (known) {
      db.prepare(
        `UPDATE members SET (description, last_seen, active, removed, last_poll_at, away, session_id, client, idle_since) =
           (SELECT description, MAX(last_seen, members.last_seen), active, removed, last_poll_at, away, session_id, client,
              idle_since FROM members o WHERE o.room_id = ?1 AND o.agent_id = ?2)
          WHERE room_id = ?1 AND agent_id = ?3`
      ).run(room, name, known);
      db.prepare("DELETE FROM members WHERE room_id = ? AND agent_id = ?").run(room, name);
      ids.set(name.toLowerCase(), known);
    } else {
      const id2 = newAgentId(db, name);
      db.prepare(
        "UPDATE members SET agent_id = ?, name = ? WHERE room_id = ? AND agent_id = ?"
      ).run(id2, name, room, name);
      ids.set(name.toLowerCase(), id2);
    }
  }
  const id = (who) => ids.get(who.toLowerCase()) ?? who;
  const text = (s) => mapMentions(s, id).replace(/^(\S+)(?= stopped with an error)/, (who) => id(who));
  const source = (s) => s.replace(SPEAKS_FOR, (_, kind, who) => `${kind}:${id(who)}`);
  const rewrite = (table, key, columns) => {
    const names = Object.keys(columns);
    const all = db.prepare(`SELECT ${[key, ...names].join(", ")} FROM ${table} WHERE room_id = ?`).all(room);
    const write = db.prepare(
      `UPDATE ${table} SET ${names.map((n) => `${n} = ?`).join(", ")} WHERE ${key} = ?`
    );
    for (const row of all) {
      const next = names.map((n) => row[n] ? columns[n](row[n]) : row[n]);
      if (next.some((v, i) => v !== row[names[i]])) write.run(...next, row[key]);
    }
  };
  rewrite("messages", "id", { sender: id, to_agent: id });
  for (const m of db.prepare("SELECT id, kind, content FROM messages WHERE room_id = ?").all(room)) {
    const next = m.kind === "system" ? m.content.replace(
      ABOUT,
      (_, mark, who) => (mark ?? "") + id(who)
    ) : mapMentions(m.content, id);
    if (next !== m.content)
      db.prepare("UPDATE messages SET content = ? WHERE id = ?").run(next, m.id);
  }
  rewrite("ledger", "id", {
    owner: (s) => id(s.trim()),
    detail: (s) => s.replace(/^(Dropped by )([\w.-]+)(?=:)/gm, (_, by, who) => by + id(who))
  });
  rewrite("signals", "id", {
    source,
    text,
    payload: (s) => s.replace(/"agent":"([\w.-]+)"/, (_, who) => `"agent":"${id(who)}"`)
  });
  rewrite("todos", "id", { title: text, agent_id: id, delegate: id, closed_by: id });
  rewrite("session_asks", "rowid", { agent: id });
  rewrite("ask_sessions", "session_id", { agent: id });
  rewrite("answers", "delivery_id", { agent: id });
  for (const [name, to] of ids) {
    db.prepare("UPDATE rooms SET current_agent = ? WHERE id = ? AND lower(current_agent) = ?").run(
      to,
      room,
      name
    );
    db.prepare(
      `INSERT INTO delivered (room_id, agent_id, day, tool, chars, calls)
         SELECT room_id, ?, day, tool, chars, calls FROM delivered WHERE room_id = ? AND lower(agent_id) = ?
       ON CONFLICT (room_id, agent_id, day, tool) DO UPDATE SET
         chars = chars + excluded.chars, calls = calls + excluded.calls`
    ).run(to, room, name);
    db.prepare("DELETE FROM delivered WHERE room_id = ? AND lower(agent_id) = ?").run(room, name);
  }
}

// apps/muster-plugin/src/search.ts
var MESSAGE_BODY = "new.content";
var LEDGER_BODY = "new.title || char(10) || new.detail";
var fold3 = (sql) => `replace(${sql}, '\u0131', 'i')`;
var INDEX = `
CREATE VIRTUAL TABLE search_index USING fts5(
  room_id UNINDEXED, created_at UNINDEXED, body, tokenize = 'unicode61 remove_diacritics 2'
);
CREATE TRIGGER search_messages_ai AFTER INSERT ON messages WHEN new.kind != 'system' BEGIN
  INSERT INTO search_index (rowid, room_id, created_at, body)
  VALUES (new.id * 2, new.room_id, new.created_at, ${fold3(MESSAGE_BODY)});
END;
CREATE TRIGGER search_messages_au AFTER UPDATE OF content ON messages WHEN new.kind != 'system' BEGIN
  DELETE FROM search_index WHERE rowid = old.id * 2;
  INSERT INTO search_index (rowid, room_id, created_at, body)
  VALUES (new.id * 2, new.room_id, new.created_at, ${fold3(MESSAGE_BODY)});
END;
CREATE TRIGGER search_messages_ad AFTER DELETE ON messages BEGIN
  DELETE FROM search_index WHERE rowid = old.id * 2;
END;
CREATE TRIGGER search_ledger_ai AFTER INSERT ON ledger BEGIN
  INSERT INTO search_index (rowid, room_id, created_at, body)
  VALUES (new.id * 2 + 1, new.room_id, new.created_at, ${fold3(LEDGER_BODY)});
END;
CREATE TRIGGER search_ledger_au AFTER UPDATE OF title, detail ON ledger BEGIN
  DELETE FROM search_index WHERE rowid = old.id * 2 + 1;
  INSERT INTO search_index (rowid, room_id, created_at, body)
  VALUES (new.id * 2 + 1, new.room_id, new.created_at, ${fold3(LEDGER_BODY)});
END;
CREATE TRIGGER search_ledger_ad AFTER DELETE ON ledger BEGIN
  DELETE FROM search_index WHERE rowid = old.id * 2 + 1;
END;
INSERT INTO search_index (rowid, room_id, created_at, body)
  SELECT id * 2, room_id, created_at, ${fold3("content")} FROM messages WHERE kind != 'system';
INSERT INTO search_index (rowid, room_id, created_at, body)
  SELECT id * 2 + 1, room_id, created_at, ${fold3("title || char(10) || detail")} FROM ledger;
`;
function ensureSearchIndex(db) {
  const exists = () => db.prepare("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'search_index'").get();
  if (exists()) return;
  db.exec("BEGIN IMMEDIATE");
  try {
    if (!exists()) db.exec(INDEX);
    db.exec("COMMIT");
  } catch (err) {
    db.exec("ROLLBACK");
    if (/no such module: fts5/i.test(err.message)) return;
    throw err;
  }
}
function searchTerms(query, named = () => []) {
  return foldText(query).split(/\s+/).map((word) => word.replace(/"/g, "")).map((word) => word.replace(/^[^\p{L}\p{N}]+|[^\p{L}\p{N}]+$/gu, "")).filter((word) => /[\p{L}\p{N}]/u.test(word)).map((word) => {
    const ids = named(word);
    return ids.length ? `("${word}"* OR ${ids.map((id) => `"${id}"`).join(" OR ")})` : `"${word}"*`;
  }).join(" AND ");
}
var foldText = (s) => s.replace(/ı/g, "i");
var OPEN = "";
var CLOSE = "";
function search(db, query, { roomId, limit = 20 } = {}) {
  const members = db.prepare("SELECT agent_id, name FROM members").all();
  const terms = searchTerms(
    query,
    (word) => members.filter((m) => m.name && foldText(m.name).toLowerCase().startsWith(word.toLowerCase())).filter((m) => m.agent_id !== m.name).map((m) => m.agent_id)
  );
  if (!terms) return [];
  if (!db.prepare("SELECT 1 FROM sqlite_master WHERE name = 'search_index'").get())
    throw new Error("Search needs SQLite with FTS5, which the Node.js running Muster lacks.");
  const rows = db.prepare(
    `SELECT rowid, room_id, created_at, highlight(search_index, 2, '${OPEN}', '${CLOSE}') AS marked
         FROM search_index
        WHERE search_index MATCH ? AND (? IS NULL OR room_id = ?)
        ORDER BY bm25(search_index), created_at DESC, rowid DESC
        LIMIT ?`
  ).all(terms, roomId ?? null, roomId ?? null, Math.max(1, Math.trunc(limit)));
  const message = db.prepare("SELECT sender, content FROM messages WHERE id = ?");
  const item = db.prepare("SELECT * FROM ledger WHERE id = ?");
  return rows.flatMap((row) => {
    const id = Math.floor(row.rowid / 2);
    if (row.rowid % 2 === 0) {
      const m = message.get(id);
      if (!m) return [];
      return [
        {
          room_id: row.room_id,
          kind: "message",
          id,
          sender: m.sender,
          created_at: row.created_at,
          snippet: snippet(m.content, row.marked)
        }
      ];
    }
    const i = item.get(id);
    if (!i) return [];
    return [
      {
        room_id: row.room_id,
        kind: "ledger",
        id,
        sender: i.owner,
        created_at: row.created_at,
        snippet: snippet(`${i.title}
${i.detail}`, row.marked),
        ledger_kind: i.kind,
        status: i.status,
        title: i.title,
        refs: i.refs
      }
    ];
  });
}
var BEFORE = 50;
var LENGTH = 180;
function snippet(original, marked) {
  let out = "";
  let at = 0;
  for (const c of marked) {
    if (c === OPEN) out += "\xAB";
    else if (c === CLOSE) out += "\xBB";
    else {
      const next = original.codePointAt(at) ?? 0;
      const ch = String.fromCodePoint(next);
      out += ch;
      at += ch.length;
    }
  }
  const line = out.replace(/\s+/g, " ").trim();
  const first = line.indexOf("\xAB");
  let start = Math.max(0, first - BEFORE);
  if (start > 0) {
    const space = line.indexOf(" ", start);
    if (space !== -1 && space < first) start = space + 1;
  }
  let end = Math.min(line.length, start + LENGTH);
  if (end < line.length) {
    const space = line.lastIndexOf(" ", end);
    if (space > first) end = space;
  }
  return `${start > 0 ? "\u2026" : ""}${line.slice(start, end)}${end < line.length ? "\u2026" : ""}`;
}
var pad = (n) => String(n).padStart(2, "0");
var stamp = (ms) => {
  const d = new Date(ms);
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())} ${pad(d.getHours())}:${pad(d.getMinutes())}`;
};
function formatHits(hits, { query, roomId }) {
  if (!hits.length) return `No messages or ledger items match "${query}".`;
  const where = roomId ? ` in room ${roomId}` : "";
  const lines = hits.map((h) => {
    const room = roomId ? [] : [h.room_id];
    const head = h.kind === "message" ? [`#${h.id} ${h.sender === "human" ? "HUMAN" : h.sender}`, ...room, stamp(h.created_at)] : [
      `L${h.id} ${h.ledger_kind}, ${h.status}`,
      ...h.sender ? [h.sender] : [],
      ...h.refs?.trim() ? [`refs ${h.refs.trim()}`] : [],
      ...room,
      stamp(h.created_at)
    ];
    return `[${head.join(" \xB7 ")}] ${h.snippet}`;
  });
  const n = hits.length === 1 ? "1 hit" : `${hits.length} hits`;
  return [`${n} for "${query}"${where}, the best first:`, ...lines].join("\n");
}

// apps/muster-plugin/src/delivered.ts
var DELIVERING_TOOLS = [
  "join_room",
  "wait_for_turn",
  "read_messages",
  "ledger",
  "search_messages",
  "inbox_pending"
];
var DELIVERED_SCHEMA = `
CREATE TABLE IF NOT EXISTS delivered (
  room_id  TEXT NOT NULL,
  agent_id TEXT NOT NULL,
  day      TEXT NOT NULL,
  tool     TEXT NOT NULL,
  chars    INTEGER NOT NULL DEFAULT 0,
  calls    INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (room_id, agent_id, day, tool)
);
`;
var tokensEstimate = (chars) => Math.round(chars / 4);
function localDate(ms) {
  const d = new Date(ms);
  const pad2 = (n) => String(n).padStart(2, "0");
  return `${d.getFullYear()}-${pad2(d.getMonth() + 1)}-${pad2(d.getDate())}`;
}
function recordDelivered(db, row) {
  db.prepare(
    `INSERT INTO delivered (room_id, agent_id, day, tool, chars, calls) VALUES (?, ?, ?, ?, ?, 1)
     ON CONFLICT (room_id, agent_id, day, tool) DO UPDATE SET
       chars = chars + excluded.chars, calls = calls + 1`
  ).run(row.roomId, row.agentId, localDate(row.at), row.tool, Math.max(0, row.chars));
}
var ESTIMATE_NOTE = "~tokens = characters / 4, an estimate";
function usage(db, { roomId, days = 7, now }) {
  const span = Math.max(1, Math.trunc(days));
  const start = new Date(now);
  start.setDate(start.getDate() - (span - 1));
  const from = localDate(start.getTime());
  const rows = db.prepare(
    `SELECT room_id, agent_id, day, tool, chars, calls FROM delivered
          WHERE day >= ? AND (? IS NULL OR room_id = ?)
          ORDER BY day DESC, agent_id, chars DESC`
  ).all(from, roomId ?? null, roomId ?? null).map((r) => ({ ...r, tokens_estimate: tokensEstimate(r.chars) }));
  const totals = /* @__PURE__ */ new Map();
  for (const r of rows) {
    const t = totals.get(r.agent_id) ?? {
      agent_id: r.agent_id,
      calls: 0,
      chars: 0,
      tokens_estimate: 0
    };
    t.calls += r.calls;
    t.chars += r.chars;
    totals.set(r.agent_id, t);
  }
  const agents = [...totals.values()].map((t) => ({ ...t, tokens_estimate: tokensEstimate(t.chars) })).sort((a, b) => b.chars - a.chars || a.agent_id.localeCompare(b.agent_id));
  return { room_id: roomId ?? null, days: span, from, rows, agents, note: ESTIMATE_NOTE };
}

// apps/muster-plugin/src/asks.ts
import { randomBytes as randomBytes2 } from "node:crypto";

// apps/muster-plugin/src/ask-capture.ts
import { createHash } from "node:crypto";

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
function lastParagraph(text, max = 500) {
  const last = text.split(/\n\s*\n/).map((p) => p.trim()).filter(Boolean).at(-1) ?? "";
  return last.length <= max ? last : `\u2026${last.slice(last.length - (max - 1))}`;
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
var sha1 = (text) => createHash("sha1").update(text).digest("hex");
function canonical(value) {
  if (Array.isArray(value)) return `[${value.map(canonical).join(",")}]`;
  if (value && typeof value === "object")
    return `{${Object.keys(value).sort().map((k) => `${JSON.stringify(k)}:${canonical(value[k])}`).join(",")}}`;
  return JSON.stringify(value) ?? "null";
}
function eventId(record) {
  return sha1(canonical(record));
}

// apps/muster-plugin/src/ask-reduce.ts
import { createHash as createHash2 } from "node:crypto";
var PRECEDENCE = {
  live: 0,
  superseded: 2,
  answered: 3,
  replied: 3,
  ended: 4,
  dropped: 5
};
var SYNTHETIC_EVENTS = ["Promote", "ModIdle", "Sweep", "Drop", "Resolve"];
var isStatus = (s) => s in PRECEDENCE;
var isKind = (k) => k === "question" || k === "permission" || k === "text";
function parseBody(text) {
  try {
    const parsed = JSON.parse(text);
    return parsed && typeof parsed === "object" && !Array.isArray(parsed) ? parsed : {};
  } catch {
    return {};
  }
}
var byCapture = (a, b) => a.capture_ms - b.capture_ms || (a.event_id < b.event_id ? -1 : a.event_id > b.event_id ? 1 : 0);
var subId = (s) => s.sub_agent?.id ?? "";
var PAIR_AFTER_MS = 2e3;
var isPermissionPrompt = (r) => r.event === "Notification" && r.client === "claude" && r.fields.notification === "permission_prompt";
function quiet(r) {
  return r.event === "Promote" || r.event === "ModIdle" || r.event === "Notification" && r.fields.notification === "idle_prompt" || r.event === "SessionEnd" && r.client === "codex";
}
function candidateOf(sorted) {
  let stopAt = sorted.length - 1;
  while (stopAt >= 0 && sorted[stopAt].event !== "Stop") stopAt--;
  const stop = sorted[stopAt];
  if (!stop || stop.client !== "claude" && stop.client !== "codex" || stop.held) return null;
  if (sorted.slice(stopAt + 1).some((r) => !quiet(r))) return null;
  const text = stop.fields.text ?? "";
  if (!askPrefilter(text).hit) return null;
  return {
    hash: createHash2("sha1").update(`${stop.generation}
${text}`).digest("hex"),
    generation: stop.generation,
    text,
    at: stop.capture_ms,
    stop_key: stop.fields.stop_key ?? ""
  };
}
function reduceSession(records, rows) {
  const sorted = [...records].sort(byCapture);
  const genStart = /* @__PURE__ */ new Map();
  const seeGen = (gen, at) => {
    if (!gen) return;
    const known = genStart.get(gen);
    if (known === void 0 || at < known) genStart.set(gen, at);
  };
  for (const r of sorted) seeGen(r.generation, r.capture_ms);
  for (const row of rows) seeGen(row.generation, row.created_at);
  const genKey = (gen, at) => [genStart.get(gen) ?? at, gen];
  const cmpGen = (a, b) => a[0] - b[0] || (a[1] < b[1] ? -1 : a[1] > b[1] ? 1 : 0);
  const requests = /* @__PURE__ */ new Map();
  const floors = /* @__PURE__ */ new Map();
  for (const row of rows) {
    if (!isKind(row.kind)) continue;
    requests.set(row.request_id, {
      request_id: row.request_id,
      kind: row.kind,
      generation: row.generation,
      sub_agent: row.sub_agent_id ? { id: row.sub_agent_id, type: row.sub_agent_type } : null,
      body: parseBody(row.body),
      created_at: row.created_at,
      status: "live",
      resolved_by: ""
    });
    if (isStatus(row.status) && row.status !== "live")
      floors.set(row.request_id, { status: row.status, resolved_by: row.resolved_by });
  }
  const file = (rec, request_id, kind, body, sub = rec.sub_agent) => {
    if (!request_id) return;
    const known = requests.get(request_id);
    requests.set(request_id, {
      request_id,
      kind,
      generation: rec.generation,
      sub_agent: sub,
      body,
      created_at: Math.min(rec.capture_ms, known?.created_at ?? rec.capture_ms),
      status: "live",
      resolved_by: ""
    });
  };
  const dialogs = sorted.filter((r) => r.event === "PermissionRequest" && r.client === "claude");
  const prompts = sorted.filter(isPermissionPrompt);
  const ran = sorted.filter((r) => r.event === "PostToolUse" || r.event === "PostToolUseFailure");
  const between = (list, a, b, also = (_) => true) => list.some((x) => byCapture(a, x) < 0 && byCapture(x, b) < 0 && also(x));
  const dialogOf = (p) => {
    const mine = dialogs.filter((d) => d.generation === p.generation);
    const earlier = mine.filter((d) => byCapture(d, p) < 0).filter(
      (d) => !between(prompts, d, p, (x) => x.generation === p.generation) && !between(
        ran,
        d,
        p,
        (x) => x.fields.input_hash === d.fields.input_hash && subId(x) === subId(d)
      )
    ).at(-1);
    if (earlier) return earlier;
    return mine.find(
      (d) => byCapture(p, d) < 0 && d.capture_ms - p.capture_ms <= PAIR_AFTER_MS && !between(prompts, p, d, (x) => x.generation === p.generation)
    );
  };
  const withdrawn = /* @__PURE__ */ new Set();
  for (const rec of sorted) {
    const f = rec.fields;
    if (rec.kind === "question")
      file(rec, rec.request_id, "question", {
        tool: f.tool ?? "",
        question: f.question ?? "",
        options: f.options ?? []
      });
    else if (rec.kind === "permission")
      file(rec, rec.request_id, "permission", {
        tool: f.tool ?? "",
        detail: f.detail ?? "",
        input_hash: f.input_hash ?? ""
      });
    else if (isPermissionPrompt(rec)) {
      const id = `perm:${rec.generation}:${rec.capture_ms}`;
      const dialog = dialogOf(rec);
      const tool = dialog ? dialog.fields.tool : f.mod_permission?.tool;
      if (!tool || tool === "AskUserQuestion") {
        withdrawn.add(id);
        continue;
      }
      file(
        rec,
        id,
        "permission",
        dialog ? { tool, detail: dialog.fields.detail ?? "", input_hash: dialog.fields.input_hash ?? "" } : { tool, detail: f.mod_permission?.detail ?? "" },
        dialog ? dialog.sub_agent : null
      );
    } else if (rec.event === "Promote")
      file(rec, rec.request_id, "text", {
        question: f.question ?? "",
        why: f.text ?? ""
      });
  }
  for (const id of withdrawn) {
    requests.delete(id);
    floors.delete(id);
  }
  const resolved = /* @__PURE__ */ new Map();
  const resolve3 = (r, status, rec, by = rec.event) => {
    const prev = resolved.get(r.request_id);
    const stronger = !prev || PRECEDENCE[status] > PRECEDENCE[prev.status] || PRECEDENCE[status] === PRECEDENCE[prev.status] && byCapture(rec, { capture_ms: prev.at, event_id: prev.id }) < 0;
    if (stronger) resolved.set(r.request_id, { status, at: rec.capture_ms, id: rec.event_id, by });
  };
  const all = [...requests.values()];
  for (const rec of sorted) {
    const recGen = genKey(rec.generation, rec.capture_ms);
    const older = (r) => cmpGen(genKey(r.generation, r.created_at), recGen) < 0;
    const notNewer = (r) => cmpGen(genKey(r.generation, r.created_at), recGen) <= 0;
    const blocking = (r) => r.kind === "question" || r.kind === "permission";
    const before = (r) => r.created_at <= rec.capture_ms;
    switch (rec.event) {
      case "PostToolUse":
      case "PostToolUseFailure":
        for (const r of all) {
          const sameCall = rec.request_id !== "" && r.request_id === rec.request_id;
          const sameDialog = r.kind === "permission" && !!r.body.input_hash && r.body.input_hash === rec.fields.input_hash && r.generation === rec.generation && subId(r) === subId(rec) && before(r);
          if (sameCall || sameDialog) resolve3(r, "answered", rec);
        }
        break;
      case "UserPromptSubmit":
        for (const r of all)
          if (older(r))
            resolve3(r, r.kind === "text" && rec.fields.reply_id ? "replied" : "answered", rec);
        break;
      case "Stop":
        if (rec.client !== "claude" && rec.client !== "codex") break;
        for (const r of all)
          if (blocking(r) && notNewer(r) || r.kind === "text" && older(r))
            resolve3(r, "superseded", rec);
        break;
      case "Notification":
        if (rec.client === "claude" && rec.fields.notification === "idle_prompt") {
          for (const r of all)
            if (blocking(r) && notNewer(r)) resolve3(r, "superseded", rec, "idle_prompt");
        }
        break;
      case "Interrupt":
        for (const r of all) if (notNewer(r)) resolve3(r, "ended", rec);
        break;
      case "SessionEnd":
        if (rec.client === "claude") {
          for (const r of all) if (before(r)) resolve3(r, "ended", rec);
        }
        break;
      case "ModIdle":
        for (const r of all) if (blocking(r) && before(r)) resolve3(r, "superseded", rec);
        break;
      case "Sweep":
        for (const r of all) if (before(r)) resolve3(r, "ended", rec);
        break;
      case "Drop":
        for (const r of all) if (before(r)) resolve3(r, "dropped", rec);
        break;
      case "Resolve":
        for (const r of all) if (notNewer(r)) resolve3(r, "answered", rec);
        break;
    }
  }
  for (const r of all) {
    const won = resolved.get(r.request_id);
    if (won) {
      r.status = won.status;
      r.resolved_by = won.by;
    }
    const floor = floors.get(r.request_id);
    if (floor && PRECEDENCE[floor.status] > PRECEDENCE[r.status]) {
      r.status = floor.status;
      r.resolved_by = floor.resolved_by;
    }
  }
  let generation = "";
  let newest;
  for (const [gen, at] of genStart) {
    const key = [at, gen];
    if (!newest || cmpGen(key, newest) > 0) {
      newest = key;
      generation = gen;
    }
  }
  return { requests, generation, candidate: candidateOf(sorted), withdrawn: [...withdrawn] };
}

// apps/muster-plugin/src/ask-reply-limits.ts
var PENDING_STALE_MS = 2 * 6e4;

// apps/muster-plugin/src/answers.ts
import { randomBytes } from "node:crypto";
var ANSWER_REPORTS = ["queued", "accepted", "failed", "unknown", "copied"];
var DELIVERED = ["queued", "accepted", "posted", "copied"];
var UNDELIVERED_SQL = "('pending', 'sending', 'manual', 'failed', 'unknown')";
var CLAIM_STALE_MS = 5 * 6e4;
var ANSWERS_RECENT_MS = 7 * 864e5;
var ANSWERS_SCHEMA = `
CREATE TABLE IF NOT EXISTS answers (
  delivery_id TEXT PRIMARY KEY,
  -- every answer is given from a todo (deviation 12), so its Inbox row can always show it
  todo_id     INTEGER NOT NULL,
  kind        TEXT NOT NULL,
  agent       TEXT NOT NULL DEFAULT '',
  room_id     TEXT NOT NULL DEFAULT '',
  session_id  TEXT NOT NULL DEFAULT '',
  client      TEXT NOT NULL DEFAULT '',
  channel     TEXT NOT NULL,
  -- exactly what is sent, or what the owner pastes
  text        TEXT NOT NULL,
  state       TEXT NOT NULL,
  message_id  INTEGER,
  why         TEXT NOT NULL DEFAULT '',
  -- 1: delivering it finishes its todo (allow, approve, reject)
  closes      INTEGER NOT NULL DEFAULT 0,
  created_at  INTEGER NOT NULL,
  updated_at  INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS answers_state ON answers (state, updated_at);
CREATE INDEX IF NOT EXISTS answers_todo ON answers (todo_id);
`;
var newAnswerId = () => `a-${randomBytes(6).toString("hex")}`;
var FIRST = {
  queue: "pending",
  "app-server": "pending",
  room: "posted",
  manual: "manual"
};
function follows(from, to) {
  if (from === "pending") return true;
  if (from === "sending") return to !== "copied";
  if (from === "queued" || from === "accepted") return to === "failed" || to === "unknown";
  return (from === "manual" || from === "failed" || from === "unknown") && to === "copied";
}
var Answers = class {
  db;
  now;
  constructor(db, opts) {
    this.db = db;
    this.now = opts.now;
  }
  record(input) {
    const id = input.delivery_id ?? newAnswerId();
    const now = this.now();
    this.db.prepare(
      `INSERT INTO answers (delivery_id, todo_id, kind, agent, room_id, session_id, client, channel, text, state,
           message_id, closes, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`
    ).run(
      id,
      input.todo_id,
      input.kind,
      input.agent,
      input.room_id,
      input.session_id,
      input.client,
      input.channel,
      input.text,
      FIRST[input.channel],
      input.message_id ?? null,
      input.closes ? 1 : 0,
      now,
      now
    );
    return this.get(id);
  }
  get(id) {
    const row = this.db.prepare("SELECT * FROM answers WHERE delivery_id = ?").get(id);
    if (!row) throw new Error(`No answer ${id}.`);
    return row;
  }
  report(id, state, why = "") {
    if (!ANSWER_REPORTS.includes(state))
      throw new Error(`state must be one of ${ANSWER_REPORTS.join(", ")}.`);
    const row = this.get(id);
    if (row.state === state) return row;
    if (!follows(row.state, state)) throw new Error(`${id} is already ${row.state}.`);
    this.db.prepare("UPDATE answers SET state = ?, why = ?, updated_at = ? WHERE delivery_id = ?").run(state, why, this.now(), id);
    return this.get(id);
  }
  /** Takes a pending answer for one window to send: true when this call took it. */
  claim(id) {
    const now = this.now();
    const { changes } = this.db.prepare(
      `UPDATE answers SET state = 'sending', updated_at = ?
          WHERE delivery_id = ? AND (state = 'pending' OR (state = 'sending' AND updated_at < ?))`
    ).run(now, id, now - CLAIM_STALE_MS);
    return Number(changes) === 1;
  }
  /** A claimed answer the window could not send yet (its session busy or not loaded) waits again. */
  release(id, why) {
    this.db.prepare(
      "UPDATE answers SET state = 'pending', why = ?, updated_at = ? WHERE delivery_id = ? AND state = 'sending'"
    ).run(why, this.now(), id);
  }
  undelivered(todoId) {
    return this.db.prepare(
      `SELECT * FROM answers WHERE todo_id = ? AND state IN ${UNDELIVERED_SQL} ORDER BY created_at, rowid`
    ).all(todoId);
  }
  /**
   * What the extension sends: Codex answers that wait for VS Code, and those a window claimed more than
   * CLAIM_STALE_MS ago without reporting (it closed mid-send; claim takes them again).
   */
  pending() {
    return this.db.prepare(
      `SELECT * FROM answers WHERE channel = 'app-server'
            AND (state = 'pending' OR (state = 'sending' AND updated_at < ?))
          ORDER BY created_at, rowid`
    ).all(this.now() - CLAIM_STALE_MS);
  }
  /**
   * For the Inbox: every answer not delivered yet, however old, then the delivered ones of the last 7 days, the
   * newest `limit` of them. Two queries: one LIMIT over both would hide old undelivered answers.
   */
  recent(limit = 100) {
    const undelivered = this.db.prepare(
      `SELECT * FROM answers WHERE state IN ${UNDELIVERED_SQL} ORDER BY updated_at DESC, rowid DESC`
    ).all();
    const delivered = this.db.prepare(
      `SELECT * FROM answers WHERE state NOT IN ${UNDELIVERED_SQL} AND updated_at >= ?
          ORDER BY updated_at DESC, rowid DESC LIMIT ?`
    ).all(this.now() - ANSWERS_RECENT_MS, limit);
    return [...undelivered, ...delivered];
  }
  /** Whether any answer of the todo finished it (closes), whichever answer that was. */
  closesTodo(todoId) {
    return Boolean(
      this.db.prepare("SELECT 1 FROM answers WHERE todo_id = ? AND closes = 1 LIMIT 1").get(todoId)
    );
  }
  isDelivered(state) {
    return DELIVERED.includes(state);
  }
};

// apps/muster-plugin/src/todos.ts
var PRIORITIES = ["now", "today", "week", "info"];
var FLOOD_LIMIT = 50;
var FLOOD_WINDOW_MS = 36e5;
var TODO_SIGNALS_SHOWN = 20;
var BLOCKED_KEY = "blocked:";
var ASK_KEY = "ask:";
var ROOM_ASK_KEY = "room:";
var STOPPED_KEY = "stopped:";
var roomAskKey = (roomId, messageId) => `${ROOM_ASK_KEY}${roomId}:#${messageId}`;
var ROOM_ASK_TEXT_MAX = 2e3;
var askTodoTitle = (agent) => `@${agent}: session ask`;
var ASK_KEY_SQL = "(key >= 'ask:' AND key < 'ask;')";
var READER_KEY = "reader:";
var OPEN_READER_KEY = "reader:github:";
var PRIVATE_READER_SQL = "(key >= 'reader:' AND key < 'reader;' AND NOT (key >= 'reader:github:' AND key < 'reader:github;'))";
var isPrivateKey = (key) => key.startsWith(ASK_KEY) || key.startsWith(READER_KEY) && !key.startsWith(OPEN_READER_KEY);
var PRIVATE_KEY_SQL = `(${ASK_KEY_SQL} OR ${PRIVATE_READER_SQL})`;
function privateRefusal(ref) {
  return `${ref} is private to HUMAN; agents can neither see nor change it.`;
}
var DONE_RECENT_MS = 7 * 864e5;
var TODOS_SCHEMA = `
CREATE TABLE IF NOT EXISTS signals (
  id         INTEGER PRIMARY KEY AUTOINCREMENT,
  source     TEXT NOT NULL,
  text       TEXT NOT NULL,
  key        TEXT NOT NULL DEFAULT '',
  priority   TEXT NOT NULL DEFAULT '',
  room_id    TEXT NOT NULL DEFAULT '',
  message_id INTEGER,
  ledger_id  INTEGER,
  payload    TEXT NOT NULL DEFAULT '{}',
  resolves   INTEGER NOT NULL DEFAULT 0,
  repeats    INTEGER NOT NULL DEFAULT 1,
  todo_id    INTEGER,
  created_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS signals_key_time ON signals (key, created_at);
CREATE INDEX IF NOT EXISTS signals_todo ON signals (todo_id);
CREATE TABLE IF NOT EXISTS todos (
  id           INTEGER PRIMARY KEY AUTOINCREMENT,
  title        TEXT NOT NULL,
  priority     TEXT NOT NULL DEFAULT 'today',
  findings     TEXT NOT NULL DEFAULT '',
  action       TEXT NOT NULL DEFAULT '',
  status       TEXT NOT NULL DEFAULT 'open',
  snooze_until INTEGER,
  delegate     TEXT NOT NULL DEFAULT '',
  room_id      TEXT NOT NULL DEFAULT '',
  agent_id     TEXT NOT NULL DEFAULT '',
  closed_by    TEXT NOT NULL DEFAULT '',
  created_at   INTEGER NOT NULL,
  updated_at   INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS todos_status ON todos (status);
CREATE TABLE IF NOT EXISTS inbox_meta (
  key   TEXT PRIMARY KEY,
  value TEXT NOT NULL
);
-- What the owner allowed from the Inbox (grants.ts). A one-shot grant allows one call of a session, matched by
-- tool_name and input_hash in a PreToolUse hook, and touches no file. An --always grant is a rule written into a
-- project's .claude/settings.local.json; preexisting: the rule was already there, so removing the grant leaves it.
CREATE TABLE IF NOT EXISTS grants (
  id          INTEGER PRIMARY KEY AUTOINCREMENT,
  project_dir TEXT NOT NULL DEFAULT '',
  rule        TEXT NOT NULL DEFAULT '',
  todo_id     INTEGER,
  session_id  TEXT NOT NULL DEFAULT '',
  one_shot    INTEGER NOT NULL DEFAULT 1,
  tool_name   TEXT NOT NULL DEFAULT '',
  input_hash  TEXT NOT NULL DEFAULT '',
  call        TEXT NOT NULL DEFAULT '',
  preexisting INTEGER NOT NULL DEFAULT 0,
  created_at  INTEGER NOT NULL,
  used_at     INTEGER,
  removed_at  INTEGER
);
CREATE INDEX IF NOT EXISTS grants_active ON grants (session_id, removed_at);
-- Session asks (asks.ts; docs/plans/2026-11-10-session-asks-design.md). Private: the question, its options, the
-- agent's last words and the owner's replies live only in session_asks.body, ask_sessions.candidate_body and
-- ask_replies.text, never in a signal or todo field. One row per thing waiting in a session (a request); kind is
-- question, permission or text; status is live, answered, superseded, ended, replied or dropped.
CREATE TABLE IF NOT EXISTS session_asks (
  session_id     TEXT NOT NULL,
  request_id     TEXT NOT NULL,
  client         TEXT NOT NULL DEFAULT '',
  kind           TEXT NOT NULL,
  generation     TEXT NOT NULL DEFAULT '',
  sub_agent_id   TEXT NOT NULL DEFAULT '',
  sub_agent_type TEXT NOT NULL DEFAULT '',
  room_id        TEXT NOT NULL DEFAULT '',
  agent          TEXT NOT NULL DEFAULT '',
  body           TEXT NOT NULL DEFAULT '{}',
  status         TEXT NOT NULL DEFAULT 'live',
  resolved_by    TEXT NOT NULL DEFAULT '',
  created_at     INTEGER NOT NULL,
  updated_at     INTEGER NOT NULL,
  todo_id        INTEGER,
  PRIMARY KEY (session_id, request_id)
);
CREATE INDEX IF NOT EXISTS session_asks_status ON session_asks (status, session_id);
-- One row per session with asks: the ask epoch (bumped by every filing; the marker holds it), the current
-- generation, and the text candidate of its last Stop (hash = sha1(generation + text); body is private).
CREATE TABLE IF NOT EXISTS ask_sessions (
  session_id           TEXT PRIMARY KEY,
  client               TEXT NOT NULL DEFAULT '',
  agent                TEXT NOT NULL DEFAULT '',
  room_id              TEXT NOT NULL DEFAULT '',
  epoch                INTEGER NOT NULL DEFAULT 0,
  generation           TEXT NOT NULL DEFAULT '',
  candidate_hash       TEXT NOT NULL DEFAULT '',
  candidate_body       TEXT NOT NULL DEFAULT '{}',
  candidate_at         INTEGER,
  candidate_confidence TEXT NOT NULL DEFAULT ''
);
-- The capture records already applied (replays change nothing), each with its record while ingest may still need
-- it (ask-reduce.ts computes a session's requests from them, so a resolve that came before its filing still
-- applies). A record is blanked once its session is quiet for 10 minutes; the row goes after a day.
CREATE TABLE IF NOT EXISTS ask_events (
  event_id   TEXT PRIMARY KEY,
  session_id TEXT NOT NULL DEFAULT '',
  request_id TEXT NOT NULL DEFAULT '',
  kind       TEXT NOT NULL DEFAULT '',
  at         INTEGER NOT NULL,
  record     TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS ask_events_at ON ask_events (at);
CREATE INDEX IF NOT EXISTS ask_events_request ON ask_events (session_id, request_id);
-- The session-ask lock (ask-ingest.ts withAsksLock): one row, the ingester or round that holds it, its pid and when
-- it last showed life. Taken and released in transactions, so two processes that both find a holder dead cannot both
-- take it over, and only the owner releases it.
CREATE TABLE IF NOT EXISTS ask_lock (
  id    INTEGER PRIMARY KEY CHECK (id = 1),
  owner TEXT NOT NULL DEFAULT '',
  pid   INTEGER NOT NULL DEFAULT 0,
  at    INTEGER NOT NULL DEFAULT 0
);
-- The owner's replies into sessions, with their delivery state; private, and kept after the todo closes.
CREATE TABLE IF NOT EXISTS ask_replies (
  delivery_id TEXT PRIMARY KEY,
  session_id  TEXT NOT NULL,
  request_id  TEXT NOT NULL DEFAULT '',
  generation  TEXT NOT NULL DEFAULT '',
  text        TEXT NOT NULL,
  channel     TEXT NOT NULL DEFAULT '',
  state       TEXT NOT NULL,
  created_at  INTEGER NOT NULL,
  updated_at  INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS ask_replies_session ON ask_replies (session_id, updated_at);
-- One unfinished reply per ask: the database's own reservation, so two windows never both send one (pending until the
-- extension reports the send; queued or accepted until ingest confirms it or the session moves on).
CREATE UNIQUE INDEX IF NOT EXISTS ask_replies_open ON ask_replies (session_id, request_id)
  WHERE state IN ('pending', 'queued', 'accepted');
`;
function ensureTodosSchema(db, seed) {
  const exists = () => db.prepare("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'signals'").get();
  if (exists()) {
    db.exec(TODOS_SCHEMA);
  } else {
    db.exec("BEGIN IMMEDIATE");
    try {
      if (!exists()) {
        db.exec(TODOS_SCHEMA);
        seed();
      }
      db.exec("COMMIT");
    } catch (err) {
      db.exec("ROLLBACK");
      throw err;
    }
  }
  db.exec(ANSWERS_SCHEMA);
  for (const step of TODOS_MIGRATIONS) {
    const { sql, then } = typeof step === "string" ? { sql: step, then: void 0 } : step;
    try {
      db.exec(sql);
    } catch (err) {
      if (!/duplicate column/i.test(err.message)) throw err;
      continue;
    }
    if (then) db.exec(then);
  }
}
var TODOS_MIGRATIONS = [
  "ALTER TABLE grants ADD COLUMN tool_name TEXT NOT NULL DEFAULT ''",
  "ALTER TABLE grants ADD COLUMN input_hash TEXT NOT NULL DEFAULT ''",
  "ALTER TABLE grants ADD COLUMN call TEXT NOT NULL DEFAULT ''",
  "ALTER TABLE ask_events ADD COLUMN record TEXT NOT NULL DEFAULT ''",
  // what the owner changed by hand, which the sorting pass leaves alone (phase 2); the owner's snoozes and
  // delegations from before it count, as only the owner did those
  {
    sql: "ALTER TABLE todos ADD COLUMN owner_set INTEGER NOT NULL DEFAULT 0",
    then: "UPDATE todos SET owner_set = 1 WHERE status IN ('snoozed', 'delegated')"
  }
];
var RESERVED = [
  // the Inbox's Allow grants the call a blocked: payload names
  { prefix: BLOCKED_KEY, owner: "the blocked-call hook" },
  // an owner's reply goes into the session an ask: signal names
  { prefix: ASK_KEY, owner: "the session-ask capture" },
  // a room message that names @HUMAN; its todo answers the agent that wrote it
  { prefix: ROOM_ASK_KEY, owner: "a room message that mentions @HUMAN" },
  // phase 2: the readers' signals, a stopped session's, and Muster's own (the sorting pass failing)
  { prefix: "reader:", owner: "the Inbox readers" },
  { prefix: "session:", owner: "the session hook" },
  { prefix: STOPPED_KEY, owner: "the session hook" },
  { prefix: "muster:", owner: "Muster itself" }
];
function refuseReserved(input) {
  for (const { prefix, owner } of RESERVED) {
    const reserved = (v) => (v ?? "").trim().toLowerCase().startsWith(prefix);
    if (reserved(input.source) || reserved(input.key))
      throw new Error(
        `Sources and keys that start with "${prefix}" belong to ${owner}; use another source or key.`
      );
  }
}
function isGatedSignal(s) {
  if (s.source === "human" || s.source === "ledger" || s.ledger_id !== null) return true;
  if (s.source.startsWith("muster:") || s.source.startsWith(BLOCKED_KEY)) return true;
  return ["ledger:", ROOM_ASK_KEY, BLOCKED_KEY, ASK_KEY, STOPPED_KEY].some(
    (p) => s.key.startsWith(p)
  );
}
function gatedTitle(text) {
  const line = text.split("\n").find((l) => l.trim())?.trim() ?? text.trim();
  return line.length > 200 ? `${line.slice(0, 199)}\u2026` : line;
}
function ledgerKey(item) {
  return `ledger:${item.room_id}:L${item.id}`;
}
function roomAskSignal(input) {
  const text = input.content.trim();
  const line = (text.split("\n")[0] ?? "").replace(/^\s*human:/i, " ").replace(/(^|\s)@human\b[:,]?/gi, " ").replace(/\s+/g, " ").trim();
  const short = line.length > 70 ? `${line.slice(0, 69)}\u2026` : line;
  return {
    source: `agent:${input.agent}`,
    key: roomAskKey(input.room_id, input.message_id),
    room_id: input.room_id,
    message_id: input.message_id,
    text: text.length > ROOM_ASK_TEXT_MAX ? `${text.slice(0, ROOM_ASK_TEXT_MAX - 1)}\u2026` : text,
    priority: "today",
    todo: { title: `@${input.agent}: ${short || "asks HUMAN"}`, priority: "today" }
  };
}
function ledgerSource(item) {
  const owner = item.owner.trim();
  return owner && owner.toUpperCase() !== "HUMAN" ? `agent:${owner}` : "ledger";
}
function ledgerAsk(item) {
  return {
    source: ledgerSource(item),
    key: ledgerKey(item),
    room_id: item.room_id,
    ledger_id: item.id,
    text: `${item.kind}: ${item.title}`,
    priority: item.kind === "approval" || item.kind === "decision" ? "now" : "today"
  };
}
function ledgerResolve(item) {
  return {
    ...ledgerAsk(item),
    text: `L${item.id} ${item.status}`,
    priority: "",
    resolves: 1
  };
}
function oneOf(field, value, allowed) {
  if (!allowed.includes(value))
    throw new Error(`${field} must be one of ${allowed.join(", ")}.`);
  return value;
}
function payloadText(payload) {
  if (payload === void 0) return "{}";
  if (typeof payload !== "string") return JSON.stringify(payload);
  try {
    JSON.parse(payload);
  } catch {
    throw new Error("Payload must be JSON.");
  }
  return payload;
}
function askingAgent(source) {
  const [, agent = ""] = /^(?:agent|blocked):(.+)$/.exec(source) ?? [];
  return agent.startsWith("session:") ? "" : agent;
}
var Todos = class {
  db;
  now;
  constructor(db, opts) {
    this.db = db;
    this.now = opts.now;
  }
  /**
   * Stores a signal: folds a flood, groups it with its key's todo, and lets a resolving signal close it and retire
   * the waiting signals of its key. A folded arrival stores no row: it returns the existing row it was counted in.
   */
  add(input, at) {
    const source = input.source.trim();
    const text = input.text.trim();
    if (!source) throw new Error("A signal needs a source.");
    if (!text) throw new Error("A signal needs a text.");
    const priority = input.priority ? oneOf("Priority", input.priority, PRIORITIES) : "";
    const key = (input.key ?? "").trim();
    const resolves = input.resolves ? 1 : 0;
    if (resolves && !key) throw new Error("A resolving signal needs a key.");
    if (input.todo && !key) throw new Error("A signal that opens a todo needs a key.");
    const opens = input.todo && !resolves ? input.todo : void 0;
    const opensTitle = opens?.title.trim();
    if (opens && !opensTitle) throw new Error("A new todo needs a title.");
    const opensPriority = opens ? oneOf("Priority", opens.priority, PRIORITIES) : void 0;
    const payload = payloadText(input.payload);
    const now = at ?? this.now();
    if (key && !resolves && !key.startsWith(ASK_KEY)) {
      const flood = this.db.prepare(
        `SELECT COUNT(*) AS n, MAX(s.id) AS newest FROM signals s LEFT JOIN todos t ON t.id = s.todo_id
            WHERE s.key = ? AND s.created_at > ? AND s.resolves = 0
              AND (s.todo_id IS NULL OR t.status != 'done')`
      ).get(key, now - FLOOD_WINDOW_MS);
      if (flood.n >= FLOOD_LIMIT && flood.newest !== null) {
        this.db.prepare("UPDATE signals SET repeats = repeats + 1 WHERE id = ?").run(flood.newest);
        const folded = this.signalRow(flood.newest);
        if (folded.todo_id !== null) this.touch(folded.todo_id, now);
        return folded;
      }
    }
    const grouped = key ? this.db.prepare(
      `SELECT t.id FROM signals s JOIN todos t ON t.id = s.todo_id
              WHERE s.key = ? AND t.status != 'done'
              ORDER BY s.id DESC LIMIT 1`
    ).get(key) : void 0;
    let todoId = grouped?.id ?? null;
    if (todoId === null && opens) {
      const { lastInsertRowid: lastInsertRowid2 } = this.db.prepare(
        `INSERT INTO todos (title, priority, room_id, agent_id, created_at, updated_at)
           VALUES (?, ?, ?, ?, ?, ?)`
      ).run(opensTitle, opensPriority, input.room_id ?? "", askingAgent(source), now, now);
      todoId = Number(lastInsertRowid2);
    }
    if (resolves)
      this.db.prepare(
        "UPDATE signals SET resolves = 1 WHERE key = ? AND todo_id IS NULL AND resolves = 0"
      ).run(key);
    const { lastInsertRowid } = this.db.prepare(
      `INSERT INTO signals
           (source, text, key, priority, room_id, message_id, ledger_id, payload, resolves, todo_id, created_at)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`
    ).run(
      source,
      text,
      key,
      priority,
      input.room_id ?? "",
      input.message_id ?? null,
      input.ledger_id ?? null,
      payload,
      resolves,
      todoId,
      now
    );
    if (todoId !== null) {
      if (resolves && this.allResolved(todoId) && !this.answerHeld(todoId))
        this.closeRow(todoId, "source", now);
      else this.touch(todoId, now);
    }
    return this.signalRow(Number(lastInsertRowid));
  }
  /**
   * The signal a ledger change makes, if any: one when an item starts waiting for HUMAN (on insert, or from any
   * other status), and a resolving one when an item that once waited is done or dropped, from whatever status,
   * which closes its todo or retires its untriaged signal. An item that never waited has no signal to resolve.
   */
  ledgerChanged(before, after) {
    if (after.status === "waiting" && before?.status !== "waiting")
      return this.add(ledgerAsk(after));
    const finished = (status) => status === "done" || status === "dropped";
    if (!before || finished(before.status) || !finished(after.status)) return void 0;
    const key = ledgerKey(after);
    if (!this.db.prepare("SELECT 1 FROM signals WHERE key = ? LIMIT 1").get(key)) return void 0;
    return this.add(ledgerResolve(after));
  }
  /**
   * Heals what a process running an older Muster changed in the ledger without signals: (a) an item that waits in
   * an open room, changed since its key's newest signal, which is not live, gets the ask ledgerChanged would add;
   * (b) an item that is done or dropped while its key's newest signal is still live gets the resolving signal,
   * which closes its todo by the usual rule. Live: not resolving, and waiting for triage or in a todo that is not
   * done. A todo the owner closed while its item waits stays closed until the item changes again. Idempotent, and
   * a no-op after ledgerChanged; one query per side, so the Inbox can run it on every read.
   */
  ledgerReconcile() {
    const asks = this.db.prepare(
      `SELECT l.* FROM ledger l JOIN rooms r ON r.id = l.room_id
          WHERE l.status = 'waiting' AND r.status = 'open'
            AND NOT EXISTS (
              SELECT 1 FROM signals s LEFT JOIN todos t ON t.id = s.todo_id
               WHERE s.id = (SELECT MAX(id) FROM signals WHERE key = 'ledger:' || l.room_id || ':L' || l.id)
                 AND (s.created_at >= l.updated_at
                      OR (s.resolves = 0 AND (s.todo_id IS NULL OR t.status != 'done'))))
          ORDER BY l.updated_at, l.id`
    ).all();
    for (const item of asks) this.add(ledgerAsk(item));
    const finished = this.db.prepare(
      `SELECT DISTINCT l.* FROM signals s
           JOIN ledger l ON l.room_id = s.room_id AND l.id = s.ledger_id
           LEFT JOIN todos t ON t.id = s.todo_id
          WHERE s.key >= 'ledger:' AND s.key < 'ledger;' AND s.resolves = 0
            AND (s.todo_id IS NULL OR t.status != 'done')
            AND l.status IN ('done', 'dropped')
            AND s.key = 'ledger:' || l.room_id || ':L' || l.id
            AND s.id = (SELECT MAX(id) FROM signals WHERE key = s.key)
          ORDER BY l.updated_at, l.id`
    ).all();
    for (const item of finished) this.add(ledgerResolve(item));
  }
  /**
   * Heals the todos an older Muster left open although their blocked calls were superseded (allResolved): an open,
   * delegated or snoozed todo with a live blocked call, unchanged since the last resolving signal of its other
   * causes, closes as source. A todo changed after that signal (reopened by the owner, snoozed, noted, or joined
   * by a newer signal) is left as it is, so an undo holds. Idempotent, and one query finds the candidates, so the Inbox runs it on every read.
   * A todo with a live session ask stays open (allResolved), and a session ask's end supersedes nothing.
   */
  closeSuperseded() {
    const candidates = this.db.prepare(
      `SELECT t.id FROM todos t
          WHERE t.status != 'done'
            AND t.updated_at <= (
              SELECT created_at FROM signals
               WHERE todo_id = t.id AND key != '' AND substr(key, 1, ${BLOCKED_KEY.length}) != ?1
                 AND NOT ${ASK_KEY_SQL} AND resolves = 1
               ORDER BY id DESC LIMIT 1)
            AND EXISTS (
              SELECT 1 FROM signals s
               WHERE s.todo_id = t.id AND substr(s.key, 1, ${BLOCKED_KEY.length}) = ?1 AND s.resolves = 0)
          ORDER BY t.id`
    ).all(BLOCKED_KEY);
    const now = this.now();
    for (const { id } of candidates) if (this.allResolved(id)) this.closeRow(id, "source", now);
  }
  /** The first-time backfill: a signal for each item that waits now, dated by its last change. */
  ledgerBackfill(waiting) {
    for (const item of waiting) this.add(ledgerAsk(item), item.updated_at);
  }
  /**
   * What the Inbox shows, read at one moment: the todos (as list, which reopens ended snoozes) and the signals
   * waiting for triage, the newest `limit` of them (oldest first), with how many wait in all.
   */
  snapshot({
    all = false,
    limit
  } = {}) {
    const todos = this.list({ all });
    const waiting = "todo_id IS NULL AND resolves = 0";
    const untriaged = this.db.prepare(
      `SELECT * FROM (SELECT * FROM signals WHERE ${waiting} ORDER BY created_at DESC, id DESC LIMIT ?)
          ORDER BY created_at, id`
    ).all(limit ?? -1);
    const { n } = this.db.prepare(`SELECT COUNT(*) AS n FROM signals WHERE ${waiting}`).get();
    return { todos, untriaged, untriaged_total: n };
  }
  /** A value the Inbox keeps between processes (inbox_meta), such as when the tick last woke triage. */
  meta(key) {
    const row = this.db.prepare("SELECT value FROM inbox_meta WHERE key = ?").get(key);
    return row?.value;
  }
  setMeta(key, value) {
    this.db.prepare(
      "INSERT INTO inbox_meta (key, value) VALUES (?, ?) ON CONFLICT (key) DO UPDATE SET value = excluded.value"
    ).run(key, value);
  }
  /**
   * Every ledger item a todo's signals came from, each once with its current status, by room and id; not limited
   * to the signals a listing shows.
   */
  ledgerAsks(todoId) {
    this.todoRow(todoId);
    return this.db.prepare(
      `SELECT DISTINCT s.room_id, s.ledger_id, l.status
           FROM signals s JOIN ledger l ON l.room_id = s.room_id AND l.id = s.ledger_id
          WHERE s.todo_id = ? AND s.ledger_id IS NOT NULL
          ORDER BY s.room_id, s.ledger_id`
    ).all(todoId);
  }
  /**
   * Every distinct source of a todo's signals that did not come from the ledger, not only the ones a listing
   * shows.
   */
  plainSources(todoId) {
    this.todoRow(todoId);
    return this.db.prepare(
      `SELECT DISTINCT source FROM signals
            WHERE todo_id = ? AND ledger_id IS NULL AND key NOT LIKE 'ledger:%'
            ORDER BY source`
    ).all(todoId).map((r) => r.source);
  }
  /**
   * Whether a todo is private: any of its signals, listed or not, is a session ask (key ask:…) or came from the
   * owner's mail or chat (isPrivateKey). A private todo is the owner's alone, whatever else the owner merged into
   * it: no agent tool shows or changes it.
   */
  isPrivate(todoId) {
    this.todoRow(todoId);
    return Boolean(
      this.db.prepare(`SELECT 1 FROM signals WHERE todo_id = ? AND ${PRIVATE_KEY_SQL} LIMIT 1`).get(todoId)
    );
  }
  /** The todos that hold a session ask, as one set. */
  askIds() {
    return this.idsWhere(ASK_KEY_SQL);
  }
  /** The private todos (isPrivate), as one set. */
  privateIds() {
    return this.idsWhere(PRIVATE_KEY_SQL);
  }
  idsWhere(keySql) {
    const rows = this.db.prepare(`SELECT DISTINCT todo_id FROM signals WHERE ${keySql} AND todo_id IS NOT NULL`).all();
    return new Set(rows.map((r) => r.todo_id));
  }
  /** The todos the sorting pass never sees, nor the handover it gets: the private ones and the readers' (list-only). */
  unsortedIds() {
    return /* @__PURE__ */ new Set([...this.askIds(), ...this.idsWhere("(key >= 'reader:' AND key < 'reader;')")]);
  }
  /**
   * What the triage agent may see (inbox_pending): the todos that are not done and not private, and the signals
   * waiting for triage that are not private, oldest first.
   */
  triageSnapshot() {
    const hidden = this.privateIds();
    return {
      todos: this.list().filter((t) => !hidden.has(t.id)),
      untriaged: this.untriaged().filter((x) => !isPrivateKey(x.key))
    };
  }
  /**
   * Throws privateRefusal for the first private todo among `todoIds`, else for the first of `signalIds` that is a
   * private one or belongs to a private todo; an agent tool calls it before it changes anything.
   */
  refusePrivate(todoIds, signalIds = []) {
    for (const id of todoIds)
      if (id !== void 0 && this.isPrivate(id)) throw new Error(privateRefusal(`T${id}`));
    for (const id of signalIds) {
      const signal = this.db.prepare("SELECT key, todo_id FROM signals WHERE id = ?").get(id);
      if (!signal) continue;
      if (isPrivateKey(signal.key) || signal.todo_id !== null && this.isPrivate(signal.todo_id))
        throw new Error(privateRefusal(`S${id}`));
    }
  }
  /**
   * Who a Reply in a room answers for a private todo: the newest of its signals that is not a session ask and names
   * an agent in a room (a room ask the owner merged in), or undefined when there is none. A session ask is answered
   * only in its session, never in a room.
   */
  roomAsker(todoId) {
    this.todoRow(todoId);
    const rows = this.db.prepare(
      `SELECT source, room_id FROM signals
          WHERE todo_id = ? AND room_id != '' AND NOT ${ASK_KEY_SQL}
          ORDER BY created_at DESC, id DESC`
    ).all(todoId);
    for (const row of rows) {
      const agent = askingAgent(row.source);
      if (agent) return { agent_id: agent, room_id: row.room_id };
    }
    return void 0;
  }
  /** The ledger items a key's signals came from, each once. */
  keyLedgerAsks(key) {
    return this.db.prepare(
      `SELECT DISTINCT room_id, ledger_id FROM signals
          WHERE key = ? AND ledger_id IS NOT NULL ORDER BY room_id, ledger_id`
    ).all(key);
  }
  /**
   * The newest live signal of a key: not resolving or retired, and waiting for triage or in a todo that is not
   * done. The rows add() folds a flood into and groups by.
   */
  newestLiveOfKey(key) {
    if (!key) return void 0;
    return this.db.prepare(
      `SELECT s.* FROM signals s LEFT JOIN todos t ON t.id = s.todo_id
          WHERE s.key = ? AND s.resolves = 0 AND (s.todo_id IS NULL OR t.status != 'done')
          ORDER BY s.id DESC LIMIT 1`
    ).get(key);
  }
  /**
   * The live blocked-call signals of a todo (blocked-hook.ts), oldest first; not limited to the ones a listing shows.
   * A block resolved since (the session went on, or its agent said so) is left out, as are the resolving signals.
   */
  blockedSignals(todoId) {
    this.todoRow(todoId);
    return this.db.prepare(
      `SELECT * FROM signals s
          WHERE s.todo_id = ? AND s.source LIKE 'blocked:%' AND s.resolves = 0
            AND NOT EXISTS (SELECT 1 FROM signals r WHERE r.key = s.key AND r.key != '' AND r.resolves = 1 AND r.id > s.id)
          ORDER BY s.created_at, s.id`
    ).all(todoId);
  }
  /**
   * The live blocked-call signals recorded before `before`, in any todo that is not done or waiting, oldest first
   * (at most `limit`): the ones the tick may settle from the transcript (blocked-hook.ts, sweepStaleBlocks).
   */
  staleBlocked(before, limit = 200) {
    return this.db.prepare(
      `SELECT s.* FROM signals s LEFT JOIN todos t ON t.id = s.todo_id
          WHERE s.source LIKE 'blocked:%' AND s.resolves = 0 AND s.key != '' AND s.created_at < ?
            AND (s.todo_id IS NULL OR t.status != 'done')
            AND NOT EXISTS (SELECT 1 FROM signals r WHERE r.key = s.key AND r.resolves = 1 AND r.id > s.id)
          ORDER BY s.created_at, s.id LIMIT ?`
    ).all(before, limit);
  }
  /** The signals waiting for triage, oldest first. */
  untriaged() {
    return this.db.prepare(
      "SELECT * FROM signals WHERE todo_id IS NULL AND resolves = 0 ORDER BY created_at, id"
    ).all();
  }
  /**
   * Open, delegated and snoozed todos, most urgent first; with `all`, also the todos done in the last
   * DONE_RECENT_MS, after them. A snoozed todo whose time has come is opened again, in place.
   */
  list({ all = false } = {}) {
    const now = this.now();
    this.db.prepare(
      `UPDATE todos SET status = 'open', snooze_until = NULL, updated_at = ?
          WHERE status = 'snoozed' AND snooze_until <= ?`
    ).run(now, now);
    const rows = this.db.prepare(
      `SELECT * FROM todos WHERE status != 'done' OR (? AND updated_at >= ?)
          ORDER BY status = 'done',
                   CASE priority WHEN 'now' THEN 0 WHEN 'today' THEN 1 WHEN 'week' THEN 2 ELSE 3 END,
                   updated_at DESC, id DESC`
    ).all(all ? 1 : 0, now - DONE_RECENT_MS);
    return this.views(rows);
  }
  /** The triage writer: creates a todo (no id) or updates one, and links the given signals to it. */
  upsert(change) {
    const priority = change.priority === void 0 ? void 0 : oneOf("Priority", change.priority, PRIORITIES);
    const todo = change.id === void 0 ? void 0 : this.openTodo(change.id);
    const title = change.title?.trim();
    if (!todo && !title) throw new Error("A new todo needs a title.");
    if (todo && change.title !== void 0 && !title) throw new Error("A todo needs a title.");
    const signalIds = change.signal_ids ?? [];
    const signals = this.linkable(todo?.id, signalIds);
    const now = this.now();
    let id;
    if (!todo) {
      const first = signals[0];
      const { lastInsertRowid } = this.db.prepare(
        `INSERT INTO todos (title, priority, findings, action, room_id, agent_id, created_at, updated_at)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?)`
      ).run(
        title ?? "",
        priority ?? (first?.priority || "today"),
        change.findings ?? "",
        change.action ?? "",
        first?.room_id ?? "",
        first ? askingAgent(first.source) : "",
        now,
        now
      );
      id = Number(lastInsertRowid);
      this.attach(id, signalIds);
      const keys = [...new Set(signals.map((x) => x.key).filter(Boolean))];
      if (keys.length)
        this.db.prepare(
          `UPDATE signals SET todo_id = ?
              WHERE todo_id IS NULL AND resolves = 0 AND key IN (SELECT value FROM json_each(?))`
        ).run(id, JSON.stringify(keys));
    } else {
      this.db.prepare(
        "UPDATE todos SET title = ?, priority = ?, findings = ?, action = ?, updated_at = ? WHERE id = ?"
      ).run(
        title ?? todo.title,
        priority ?? todo.priority,
        change.findings ?? todo.findings,
        change.action ?? todo.action,
        now,
        todo.id
      );
      id = todo.id;
      this.attach(id, signalIds);
    }
    return this.get(id);
  }
  /** Links signals that belong to no todo yet to a todo that is not done. */
  link(todoId, signalIds) {
    this.openTodo(todoId);
    this.linkable(todoId, signalIds);
    this.attach(todoId, signalIds);
    this.touch(todoId, this.now());
    return this.get(todoId);
  }
  /** Moves every signal of `fromId` to `intoId` and closes `fromId` as merged. */
  merge(fromId, intoId) {
    if (fromId === intoId) throw new Error(`T${fromId} cannot be merged into itself.`);
    this.openTodo(fromId);
    this.openTodo(intoId);
    const now = this.now();
    this.db.prepare("UPDATE signals SET todo_id = ? WHERE todo_id = ?").run(intoId, fromId);
    this.db.prepare("UPDATE session_asks SET todo_id = ? WHERE todo_id = ?").run(intoId, fromId);
    this.spendAnswers(fromId);
    this.db.prepare("UPDATE answers SET todo_id = ? WHERE todo_id = ?").run(intoId, fromId);
    this.closeRow(fromId, "merged", now);
    this.touch(intoId, now);
    return this.get(intoId);
  }
  /** Opens a todo for each waiting gated signal (isGatedSignal); returns how many it opened. */
  openGated() {
    let opened = 0;
    for (const s of this.untriaged()) {
      if (!isGatedSignal(s) || this.signalRow(s.id).todo_id !== null) continue;
      this.upsert({ title: gatedTitle(s.text), signal_ids: [s.id] });
      opened++;
    }
    return opened;
  }
  /** What the sorting pass reads: the open todos other than session asks, most urgent first, and what waits. */
  sortSnapshot() {
    const hidden = this.unsortedIds();
    const rows = this.list().filter((t) => !hidden.has(t.id));
    const ids = JSON.stringify(rows.map((t) => t.id));
    const sigs = this.db.prepare(
      `SELECT todo_id, source, key, ledger_id FROM signals
          WHERE resolves = 0 AND todo_id IN (SELECT value FROM json_each(?))`
    ).all(ids);
    const todos = rows.map((t) => {
      const own2 = sigs.filter((x) => x.todo_id === t.id);
      const keyed = own2.filter((x) => x.key).length;
      return {
        id: t.id,
        title: t.title,
        priority: t.priority,
        status: t.status,
        findings: t.findings,
        owner_set: t.owner_set,
        delegate: t.delegate,
        created_at: t.created_at,
        updated_at: t.updated_at,
        sources: [...new Set(own2.map((x) => x.source))],
        gated: own2.some(isGatedSignal),
        keys: keyed === 0 ? "keyless" : keyed === own2.length ? "keyed" : "mixed",
        stamp: this.stamp(t.id)
      };
    });
    return { todos, signals: this.untriaged().filter((s) => !isGatedSignal(s)) };
  }
  /** What the daily handover counts (sort-pass.ts makeHandover): session asks left out, as from the prompt. */
  handoverFacts(dayAgo, weekAgo) {
    const hidden = JSON.stringify([...this.unsortedIds()]);
    const visible = "id NOT IN (SELECT value FROM json_each(?))";
    const opened = this.db.prepare(`SELECT COUNT(*) AS n FROM todos WHERE created_at >= ? AND ${visible}`).get(dayAgo, hidden).n;
    const closed = this.db.prepare(
      `SELECT closed_by AS by, COUNT(*) AS n FROM todos
          WHERE status = 'done' AND updated_at >= ? AND ${visible} GROUP BY closed_by`
    ).all(dayAgo, hidden);
    const urgent = this.db.prepare(
      `SELECT id, priority, title FROM todos
          WHERE status = 'open' AND priority IN ('now', 'today') AND ${visible}
          ORDER BY priority = 'now' DESC, id`
    ).all(hidden);
    const recent = this.db.prepare(
      // a merged todo lives on in the one it went into, which may be a session ask: its title is not listed
      `SELECT id, title, closed_by AS by FROM todos
          WHERE status = 'done' AND closed_by != 'merged' AND updated_at >= ? AND ${visible}
          ORDER BY updated_at, id`
    ).all(weekAgo, hidden);
    return { opened, closed, urgent, recent };
  }
  /**
   * Closes, as the owner, each open todo last changed before `cutoff`, except those the owner set, session asks and
   * todos with an answer not delivered yet (VS Code's "Close old"). Returns the closed ids and how many it left.
   */
  closeOld(cutoff) {
    const rows = this.db.prepare(
      "SELECT id, owner_set FROM todos WHERE status = 'open' AND updated_at < ? ORDER BY id"
    ).all(cutoff);
    const hidden = this.askIds();
    const closed = [];
    for (const r of rows) {
      if (r.owner_set || hidden.has(r.id) || this.answerHeld(r.id)) continue;
      this.close(r.id, "human");
      closed.push(r.id);
    }
    return { closed, left: rows.length - closed.length };
  }
  /** A todo's state as one text, its signals counted: what the sorting pass compares before it applies. */
  stamp(id) {
    const row = this.db.prepare(
      `SELECT t.status, t.owner_set, t.title, t.priority, t.findings, t.delegate, t.updated_at,
                (SELECT COUNT(*) FROM signals s WHERE s.todo_id = t.id) AS n,
                (SELECT COALESCE(MAX(s.id), 0) FROM signals s WHERE s.todo_id = t.id) AS newest
           FROM todos t WHERE t.id = ?`
    ).get(id);
    return row ? JSON.stringify(row) : "";
  }
  /**
   * Applies a checked answer of the sorting pass (sort-pass.ts validateAnswer), inside the caller's transaction.
   * Each operation is checked again against the state the prompt showed: a signal must still wait, a todo must be
   * unchanged (its stamp) and not hold a session ask. One that fails that check is skipped and named; any other
   * failure throws, and the caller's transaction leaves nothing applied. The pass writes no action (choice 2).
   */
  sortApply(ops, seen) {
    const applied = { new: 0, findings: 0, link: 0, merge: 0, retitle: 0, priority: 0 };
    const skipped = [];
    const hidden = this.privateIds();
    const ours = /* @__PURE__ */ new Map();
    const stale = (id) => {
      const now = this.stamp(id);
      const was = ours.get(id) ?? seen.todos.get(id)?.stamp;
      if (hidden.has(id) || now !== was) return `T${id} changed since the prompt`;
      return void 0;
    };
    const waiting = (id) => {
      const s = this.signalRow(id);
      return s.todo_id === null && s.resolves === 0 ? void 0 : `S${id} is no longer waiting`;
    };
    const done = (id) => ours.set(id, this.stamp(id));
    for (const o of ops.new) {
      const why = o.signal_ids.map(waiting).find(Boolean);
      if (why) {
        skipped.push(`new "${o.title}": ${why}`);
        continue;
      }
      const t = this.upsert({
        title: o.title,
        priority: o.priority,
        findings: o.findings,
        signal_ids: o.signal_ids
      });
      done(t.id);
      applied.new++;
    }
    const each = (list, verb, label, run, before) => {
      for (const o of list) {
        const why = before?.(o) ?? stale(o.todo_id);
        if (why) {
          skipped.push(`${label(o)}: ${why}`);
          continue;
        }
        run(o);
        done(o.todo_id);
        applied[verb]++;
      }
    };
    each(
      ops.findings,
      "findings",
      (o) => `findings T${o.todo_id}`,
      (o) => this.upsert({ id: o.todo_id, findings: o.findings })
    );
    each(
      ops.link,
      "link",
      (o) => `link S${o.signal_id}`,
      (o) => this.link(o.todo_id, [o.signal_id]),
      (o) => waiting(o.signal_id)
    );
    each(
      ops.retitle,
      "retitle",
      (o) => `retitle T${o.todo_id}`,
      (o) => this.upsert({ id: o.todo_id, title: o.title })
    );
    each(
      ops.priority,
      "priority",
      (o) => `priority T${o.todo_id}`,
      (o) => this.upsert({ id: o.todo_id, priority: o.priority })
    );
    for (const m of ops.merge) {
      const why = stale(m.from) ?? stale(m.into);
      if (why) {
        skipped.push(`merge T${m.from} into T${m.into}: ${why}`);
        continue;
      }
      this.merge(m.from, m.into);
      done(m.into);
      applied.merge++;
    }
    return { applied, skipped };
  }
  /** Marks a todo as changed by the owner (choice 3 of the phase-2 plan). */
  ownerSet(id) {
    this.todoRow(id);
    this.db.prepare("UPDATE todos SET owner_set = 1 WHERE id = ?").run(id);
  }
  /**
   * Hides a todo until `until` (ms, truncated to an integer); list opens it again then. A time in the past is
   * allowed: the todo opens again at the next listing.
   */
  snooze(id, until) {
    this.openTodo(id);
    if (!Number.isFinite(until)) throw new Error("A snooze needs a time.");
    this.db.prepare("UPDATE todos SET status = 'snoozed', snooze_until = ?, updated_at = ? WHERE id = ?").run(Math.trunc(until), this.now(), id);
    return this.get(id);
  }
  /** Closes a todo; `by` says who: human, source, merged, or the delegated agent. */
  close(id, by) {
    this.openTodo(id);
    if (!by.trim()) throw new Error("Closing needs who closed it.");
    this.closeRow(id, by.trim(), this.now());
    return this.get(id);
  }
  /** Says who closed a todo that is done (the owner's close, after the drop of its session asks closed it). */
  closedBy(id, by) {
    if (this.todoRow(id).status !== "done") throw new Error(`T${id} is not done.`);
    this.db.prepare("UPDATE todos SET closed_by = ? WHERE id = ?").run(by, id);
    return this.get(id);
  }
  /**
   * Opens a done todo again (the Inbox's undo of a close): status open, closed_by cleared. A merged todo is refused:
   * its signals moved into the todo it was merged into.
   */
  reopen(id) {
    const row = this.todoRow(id);
    if (row.status !== "done") throw new Error(`T${id} is not done.`);
    if (row.closed_by === "merged")
      throw new Error(`T${id} was merged into another todo; its signals are there.`);
    this.db.prepare(
      "UPDATE todos SET status = 'open', closed_by = '', snooze_until = NULL, updated_at = ? WHERE id = ?"
    ).run(this.now(), id);
    this.spendAnswers(id);
    return this.get(id);
  }
  /**
   * Its delivered answers no longer close the todo (RoomStore.settle reads `closes`); an undelivered one still
   * does once it arrives.
   */
  spendAnswers(todoId) {
    this.db.prepare(
      `UPDATE answers SET closes = 0 WHERE todo_id = ? AND closes = 1 AND state NOT IN ${UNDELIVERED_SQL}`
    ).run(todoId);
  }
  /** Hands a todo to an agent; it closes when that agent finishes. */
  delegate(id, agent) {
    this.openTodo(id);
    if (!agent.trim()) throw new Error("Delegating needs an agent.");
    this.db.prepare(
      "UPDATE todos SET status = 'delegated', delegate = ?, snooze_until = NULL, updated_at = ? WHERE id = ?"
    ).run(agent.trim(), this.now(), id);
    return this.get(id);
  }
  /** Adds a line to a todo's findings, such as what a run printed. */
  note(id, text) {
    const todo = this.openTodo(id);
    const line = text.trim();
    if (!line) throw new Error("A note needs a text.");
    this.db.prepare("UPDATE todos SET findings = ?, updated_at = ? WHERE id = ?").run([todo.findings.trimEnd(), line].filter(Boolean).join("\n"), this.now(), id);
    return this.get(id);
  }
  /** Raises an open todo's priority to `priority` when that is more urgent; never lowers it. */
  raisePriority(id, priority) {
    const want = oneOf("Priority", priority, PRIORITIES);
    const row = this.db.prepare("SELECT priority, status FROM todos WHERE id = ?").get(id);
    if (!row || row.status === "done") return;
    if (PRIORITIES.indexOf(want) >= PRIORITIES.indexOf(row.priority)) return;
    this.db.prepare("UPDATE todos SET priority = ?, updated_at = ? WHERE id = ?").run(want, this.now(), id);
  }
  /** One todo with its newest signals, done or not. */
  get(id) {
    return this.views([this.todoRow(id)])[0];
  }
  // --- internals ---
  /** The todos with their newest signals, fetched in one query. */
  views(rows) {
    if (!rows.length) return [];
    const listed2 = this.db.prepare(
      `SELECT * FROM (
           SELECT id, source, text, room_id, message_id, ledger_id, payload, created_at, todo_id,
                  ROW_NUMBER() OVER (PARTITION BY todo_id ORDER BY created_at DESC, id DESC) AS rank,
                  COUNT(*) OVER (PARTITION BY todo_id) AS total,
                  -- a signal saying a cause is over is listed (how it ended) but is no occurrence of it
                  SUM(CASE WHEN resolves = 0 THEN repeats ELSE 0 END) OVER (PARTITION BY todo_id) AS repeats_sum
             FROM signals WHERE todo_id IN (SELECT value FROM json_each(?)))
          WHERE rank <= ? ORDER BY created_at, id`
    ).all(JSON.stringify(rows.map((r) => r.id)), TODO_SIGNALS_SHOWN);
    const sessions = /* @__PURE__ */ new Map();
    for (const { todo_id, key } of this.db.prepare(
      `SELECT todo_id, key FROM signals
          WHERE ${ASK_KEY_SQL} AND todo_id IN (SELECT value FROM json_each(?))
          GROUP BY todo_id, key ORDER BY MIN(id)`
    ).all(JSON.stringify(rows.map((r) => r.id)))) {
      const mine = sessions.get(todo_id) ?? [];
      mine.push(key.slice(ASK_KEY.length));
      sessions.set(todo_id, mine);
    }
    const hidden = new Set(sessions.keys());
    const byTodo = /* @__PURE__ */ new Map();
    for (const s of listed2) {
      const mine = byTodo.get(s.todo_id);
      if (mine) mine.push(s);
      else byTodo.set(s.todo_id, [s]);
    }
    return rows.map((row) => {
      const signals = byTodo.get(row.id) ?? [];
      return {
        ...row,
        owner_set: Boolean(row.owner_set),
        signals: signals.map((s) => ({
          id: s.id,
          source: s.source,
          text: s.text,
          room_id: s.room_id,
          message_id: s.message_id,
          ledger_id: s.ledger_id,
          payload: s.payload,
          created_at: s.created_at
        })),
        signals_total: signals[0]?.total ?? 0,
        count: signals[0]?.repeats_sum ?? 0,
        session_ask: hidden.has(row.id),
        ask_sessions: sessions.get(row.id) ?? [],
        reply_to: hidden.has(row.id) ? this.roomAsker(row.id) ?? null : row.agent_id && row.room_id ? { agent_id: row.agent_id, room_id: row.room_id } : null
      };
    });
  }
  /** The signals, checked: each exists and belongs to no todo, or already to `todoId`. */
  linkable(todoId, signalIds) {
    return signalIds.map((id) => {
      const signal = this.signalRow(id);
      if (signal.todo_id !== null && signal.todo_id !== todoId)
        throw new Error(`S${id} already belongs to T${signal.todo_id}; use merge.`);
      return signal;
    });
  }
  todoRow(id) {
    const row = this.db.prepare("SELECT * FROM todos WHERE id = ?").get(id);
    if (!row) throw new Error(`No todo T${id}.`);
    return row;
  }
  /** A todo that is not done yet. */
  openTodo(id) {
    const row = this.todoRow(id);
    if (row.status === "done") throw new Error(`T${id} is already done.`);
    return row;
  }
  signalRow(id) {
    const row = this.db.prepare("SELECT * FROM signals WHERE id = ?").get(id);
    if (!row) throw new Error(`No signal S${id}.`);
    return row;
  }
  attach(todoId, signalIds) {
    const stmt = this.db.prepare("UPDATE signals SET todo_id = ? WHERE id = ?");
    for (const id of signalIds) stmt.run(todoId, id);
  }
  /**
   * True when every keyed cause of a todo is over: for each non-empty key among its signals, the newest signal is
   * a resolving one. A cause that came back after it resolved is live again. Keyless signals do not count.
   *
   * A blocked call (blocked-hook.ts, key blocked:<session>:<hash>) is superseded once the todo's other keyed causes
   * are over: the agent usually raised the other cause, such as a ledger ask, because the call was blocked, and only
   * the agent or an Allow would ever resolve the call itself. So when every live key is a blocked call, the todo
   * has another keyed cause, and each live call's newest signal came before the last resolving signal of those
   * other causes, the todo is over too. A call blocked after that signal is a new cause and keeps the todo open; a
   * todo whose only causes are blocked calls closes only when each of them is resolved.
   *
   * A session ask (key ask:<session>) is a keyed cause like any other: live until its resolving signal. Its end
   * supersedes no blocked call, though: the owner merged the two, the session did not raise one for the other.
   */
  /** An answer of the todo is not delivered yet (answers.ts). */
  answerHeld(todoId) {
    return Boolean(
      this.db.prepare(`SELECT 1 FROM answers WHERE todo_id = ? AND state IN ${UNDELIVERED_SQL} LIMIT 1`).get(todoId)
    );
  }
  allResolved(todoId) {
    const live = this.db.prepare(
      `SELECT s.id, s.key FROM signals s
          WHERE s.todo_id = ? AND s.key != '' AND s.resolves = 0
            AND s.id = (SELECT MAX(id) FROM signals WHERE todo_id = s.todo_id AND key = s.key)`
    ).all(todoId);
    if (!live.length) return true;
    if (!live.every((s) => s.key.startsWith(BLOCKED_KEY))) return false;
    const { last } = this.db.prepare(
      `SELECT MAX(id) AS last FROM signals
          WHERE todo_id = ? AND key != '' AND substr(key, 1, ${BLOCKED_KEY.length}) != ?
            AND NOT ${ASK_KEY_SQL} AND resolves = 1`
    ).get(todoId, BLOCKED_KEY);
    return last !== null && live.every((s) => s.id < last);
  }
  touch(todoId, now) {
    this.db.prepare("UPDATE todos SET updated_at = ? WHERE id = ?").run(now, todoId);
  }
  closeRow(id, by, now) {
    this.db.prepare(
      "UPDATE todos SET status = 'done', closed_by = ?, snooze_until = NULL, updated_at = ? WHERE id = ?"
    ).run(by, now, id);
  }
};

// apps/muster-plugin/src/asks.ts
var DELIVERY_STATES = ["queued", "accepted", "failed", "unknown", "copied"];
var REPLY_CHANNELS = ["queue", "app-server", "copy"];
var REPLY_MAX = 2e4;
var AskMoved = class extends Error {
  constructor(why) {
    super(`the session moved on: ${why}`);
    this.name = "AskMoved";
  }
};
var ASKS_LIMITS = {
  sessions: 100,
  requests: 10,
  question: 4e3,
  detail: 500,
  options: 10,
  /** agent, tool, option labels, ids */
  short: 100
};
function cap(text, max) {
  const s = typeof text === "string" ? text : "";
  return s.length <= max ? s : `${s.slice(0, max - 1)}\u2026`;
}
function parseBody2(body) {
  try {
    const parsed = JSON.parse(body);
    return parsed && typeof parsed === "object" && !Array.isArray(parsed) ? parsed : {};
  } catch {
    return {};
  }
}
var PROMOTE_AFTER_MS = 6e4;
var RECORD_KEEP_MS = 10 * 6e4;
var EVENT_KEEP_MS = 864e5;
var ASK_LOCK_MAX_AGE_MS = 10 * 6e4;
var AskLockLost = class extends Error {
  constructor() {
    super("the session-ask lock was taken over");
    this.name = "AskLockLost";
  }
};
function pidAlive(pid) {
  if (!Number.isInteger(pid) || pid <= 0) return false;
  try {
    process.kill(pid, 0);
    return true;
  } catch (err) {
    return err.code === "EPERM";
  }
}
var Asks = class {
  db;
  now;
  constructor(db, opts) {
    this.db = db;
    this.now = opts.now;
  }
  /**
   * The ask projection: the sessions with a live request or a text candidate, the most recently active first, at
   * most ASKS_LIMITS.sessions of them, every string capped.
   */
  list() {
    const ids = this.db.prepare(
      `SELECT session_id, MAX(at) AS at FROM (
           SELECT session_id, updated_at AS at FROM session_asks WHERE status = 'live'
           UNION ALL
           SELECT session_id, candidate_at AS at FROM ask_sessions WHERE candidate_hash != ''
         ) GROUP BY session_id ORDER BY at DESC, session_id DESC LIMIT ?`
    ).all(ASKS_LIMITS.sessions);
    return ids.map(({ session_id }) => this.view(session_id));
  }
  /** One session's projection entry, or null when nothing of it is live. */
  view(sessionId) {
    const live = this.db.prepare(
      `SELECT * FROM session_asks WHERE session_id = ? AND status = 'live'
          ORDER BY created_at DESC, request_id DESC`
    ).all(sessionId);
    const session = this.db.prepare("SELECT * FROM ask_sessions WHERE session_id = ?").get(sessionId);
    const candidate = session && session.candidate_hash ? {
      hash: cap(session.candidate_hash, ASKS_LIMITS.short),
      confidence: cap(session.candidate_confidence, ASKS_LIMITS.short),
      at: session.candidate_at ?? 0
    } : null;
    if (live.length === 0 && !candidate) return null;
    const newest = live[0];
    const shown = live.slice(0, ASKS_LIMITS.requests).reverse();
    const reply = this.db.prepare(
      `SELECT delivery_id, request_id, state, updated_at FROM ask_replies WHERE session_id = ?
          ORDER BY created_at DESC, updated_at DESC LIMIT 1`
    ).get(sessionId);
    return {
      session_id: cap(sessionId, ASKS_LIMITS.short),
      client: cap(session?.client || newest?.client, ASKS_LIMITS.short),
      agent: cap(session?.agent || newest?.agent, ASKS_LIMITS.short),
      room_id: cap(session?.room_id || newest?.room_id, ASKS_LIMITS.short),
      todo_id: live.find((r) => r.todo_id !== null)?.todo_id ?? null,
      generation: cap(session?.generation || newest?.generation, ASKS_LIMITS.short),
      epoch: session?.epoch ?? 0,
      requests: shown.map((r) => {
        const body = parseBody2(r.body);
        return {
          request_id: cap(r.request_id, ASKS_LIMITS.short),
          kind: cap(r.kind, ASKS_LIMITS.short),
          sub_agent: r.sub_agent_id ? {
            id: cap(r.sub_agent_id, ASKS_LIMITS.short),
            type: cap(r.sub_agent_type, ASKS_LIMITS.short)
          } : null,
          question: cap(body.question, ASKS_LIMITS.question),
          options: (Array.isArray(body.options) ? body.options : []).slice(0, ASKS_LIMITS.options).map((o) => cap(o, ASKS_LIMITS.short)),
          tool: cap(body.tool, ASKS_LIMITS.short),
          detail: cap(body.detail, ASKS_LIMITS.detail),
          created_at: r.created_at
        };
      }),
      more: Math.max(0, live.length - ASKS_LIMITS.requests),
      candidate,
      reply: reply ? {
        delivery_id: cap(reply.delivery_id, ASKS_LIMITS.short),
        request_id: cap(reply.request_id, ASKS_LIMITS.short),
        state: cap(reply.state, ASKS_LIMITS.short),
        updated_at: reply.updated_at
      } : null
    };
  }
  /**
   * Applies one capture record (inside the caller's write transaction): skips a replay by its event id, drops what
   * the settings or the lookup leave out (mode off; mode members and no membership for a session not seen before;
   * no transcript; a Codex permission while the blocked hook owns the dialog), stores it, and brings the session's
   * requests, signals and todo up to date with every record it has (apply).
   */
  ingest(record, lookup, settings, inbox, opts = {}) {
    const id = eventId(record);
    const sid = record.session_id;
    if (this.db.prepare("SELECT 1 FROM ask_events WHERE event_id = ?").get(id))
      return { status: "duplicate", filed: 0 };
    const drop = (reason) => {
      this.db.prepare(
        `INSERT INTO ask_events (event_id, session_id, request_id, kind, at) VALUES (?, ?, ?, 'dropped', ?)`
      ).run(id, sid, record.request_id, record.capture_ms);
      return { status: "dropped", reason, filed: 0 };
    };
    if (settings.mode === "off") return drop("off");
    if (record.client === "codex" && record.event === "PermissionRequest" && settings.codexPermissionOwner === "blocked")
      return drop("codex permission owner blocked");
    const session = this.session(sid);
    let who = lookup.member;
    if (!who) {
      if (session) who = { agent: session.agent, room_id: session.room_id };
      else if (!lookup.transcript) return drop("no session");
      else if (settings.mode === "all") who = { agent: `session:${sid.slice(0, 8)}`, room_id: "" };
      else return drop("not a member");
    }
    const stored = { ...record, event_id: id, ...opts.held ? { held: true } : {} };
    this.db.prepare(
      "INSERT INTO ask_events (event_id, session_id, request_id, kind, at, record) VALUES (?, ?, ?, ?, ?, ?)"
    ).run(id, sid, record.request_id, record.event, record.capture_ms, JSON.stringify(stored));
    this.db.prepare(
      `INSERT INTO ask_sessions (session_id, client, agent, room_id) VALUES (?, ?, ?, ?)
         ON CONFLICT (session_id) DO UPDATE SET
           client = CASE WHEN client = '' THEN excluded.client ELSE client END,
           agent = CASE WHEN ? THEN excluded.agent ELSE agent END,
           room_id = CASE WHEN ? THEN excluded.room_id ELSE room_id END`
    ).run(
      sid,
      record.client,
      who.agent,
      who.room_id,
      lookup.member ? 1 : 0,
      lookup.member ? 1 : 0
    );
    return { status: "applied", filed: this.apply(sid, inbox) };
  }
  /**
   * Recomputes a session's requests from its records and rows (ask-reduce.ts) and writes what changed: a new live
   * request gets one neutral ask: signal, which opens or joins the session's private todo, and bumps the epoch; when
   * the session's last live request ends, the resolving signal closes the todo in the same transaction. Returns how
   * many requests it filed.
   */
  apply(sessionId, inbox) {
    const session = this.session(sessionId);
    const rows = this.db.prepare("SELECT * FROM session_asks WHERE session_id = ?").all(sessionId);
    const records = this.records(sessionId);
    const { requests, generation, candidate, withdrawn } = reduceSession(
      records,
      rows
    );
    for (const id of withdrawn)
      this.db.prepare("DELETE FROM session_asks WHERE session_id = ? AND request_id = ?").run(sessionId, id);
    const before = new Map(rows.map((r) => [r.request_id, r]));
    const wasLive = rows.some((r) => r.status === "live");
    const agent = session?.agent ?? `session:${sessionId.slice(0, 8)}`;
    const roomId = session?.room_id ?? "";
    const now = this.now();
    let filed = 0;
    for (const r of requests.values()) {
      const row = before.get(r.request_id);
      const body = JSON.stringify(r.body);
      if (!row) {
        this.db.prepare(
          `INSERT INTO session_asks (session_id, request_id, client, kind, generation, sub_agent_id,
               sub_agent_type, room_id, agent, body, status, resolved_by, created_at, updated_at)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`
        ).run(
          sessionId,
          r.request_id,
          session?.client ?? "",
          r.kind,
          r.generation,
          r.sub_agent?.id ?? "",
          r.sub_agent?.type ?? "",
          roomId,
          agent,
          body,
          r.status,
          r.resolved_by,
          r.created_at,
          now
        );
        if (r.status !== "live") continue;
        const priority = r.kind === "text" ? "today" : "now";
        const filing = inbox.signal({
          source: `ask:${agent}`,
          key: `ask:${sessionId}`,
          priority,
          room_id: roomId,
          text: `session ask (${r.kind})`,
          payload: { session_id: sessionId, request_id: r.request_id, kind: r.kind },
          todo: { title: askTodoTitle(agent), priority }
        });
        this.db.prepare("UPDATE session_asks SET todo_id = ? WHERE session_id = ? AND request_id = ?").run(filing.todo_id, sessionId, r.request_id);
        if (filing.todo_id !== null) inbox.raise(filing.todo_id, priority);
        filed++;
      } else if (row.status !== r.status || row.resolved_by !== r.resolved_by || row.body !== body || row.kind !== r.kind) {
        this.db.prepare(
          `UPDATE session_asks SET status = ?, resolved_by = ?, body = ?, kind = ?, updated_at = ?
              WHERE session_id = ? AND request_id = ?`
        ).run(r.status, r.resolved_by, body, r.kind, now, sessionId, r.request_id);
      }
    }
    this.db.prepare(
      `UPDATE ask_sessions SET epoch = epoch + ?, generation = CASE WHEN ? != '' THEN ? ELSE generation END
          WHERE session_id = ?`
    ).run(filed, generation, generation, sessionId);
    const isLive = [...requests.values()].some((r) => r.status === "live");
    if (candidate)
      this.db.prepare(
        `UPDATE ask_sessions SET
             candidate_confidence = CASE WHEN candidate_hash = ? THEN candidate_confidence ELSE 'prefilter' END,
             candidate_hash = ?, candidate_body = ?, candidate_at = ?
           WHERE session_id = ?`
      ).run(
        candidate.hash,
        candidate.hash,
        JSON.stringify({
          text: candidate.text,
          generation: candidate.generation,
          stop_key: candidate.stop_key
        }),
        candidate.at,
        sessionId
      );
    else
      this.db.prepare(
        `UPDATE ask_sessions SET candidate_hash = '', candidate_body = '{}', candidate_at = NULL,
             candidate_confidence = '' WHERE session_id = ?`
      ).run(sessionId);
    this.trackReplies(sessionId, records, now);
    if (wasLive && !isLive)
      inbox.signal({
        source: `ask:${agent}`,
        key: `ask:${sessionId}`,
        room_id: roomId,
        text: "session ask over",
        payload: { session_id: sessionId },
        resolves: true
      });
    return filed;
  }
  /**
   * The owner's reply into a session (`muster asks reply`), checked against the session in the caller's write
   * transaction: the epoch the owner saw, a live text ask (the given one, else the newest), no question or dialog
   * waiting, and no other reply to that ask unfinished (pending, queued or accepted: the reservation, enforced by the
   * unique index ask_replies_open; a pending one older than PENDING_STALE_MS lost its sender and turns unknown).
   * Throws AskMoved when the session moved on; stores the reply as pending with a new delivery id otherwise. The text stays in ask_replies, after the todo
   * closes too.
   */
  reply(sessionId, opts) {
    const text = opts.text.trim();
    if (!text) throw new Error("A reply needs its text.");
    if (text.length > REPLY_MAX)
      throw new Error(`A reply is at most ${REPLY_MAX} characters; this one has ${text.length}.`);
    if (!REPLY_CHANNELS.includes(opts.channel))
      throw new Error(`channel must be one of ${REPLY_CHANNELS.join(", ")}.`);
    const session = this.session(sessionId);
    const live = this.db.prepare(
      `SELECT * FROM session_asks WHERE session_id = ? AND status = 'live'
            ORDER BY created_at DESC, request_id DESC`
    ).all(sessionId).filter(Boolean);
    if (!session || !live.length) throw new AskMoved("it has no live ask.");
    if (session.epoch !== opts.epoch)
      throw new AskMoved(`epoch ${opts.epoch} is now ${session.epoch}.`);
    if (live.some((r) => r.kind === "question" || r.kind === "permission"))
      throw new AskMoved("a question or a dialog waits in it; answer that at its terminal first.");
    const request = opts.request ? live.find((r) => r.request_id === opts.request && r.kind === "text") : live.find((r) => r.kind === "text");
    if (!request)
      throw new AskMoved(
        opts.request ? `${opts.request} is not live.` : "it has no live text ask."
      );
    const now = this.now();
    const busy = this.db.prepare(
      `SELECT delivery_id, state, created_at FROM ask_replies WHERE session_id = ? AND request_id = ?
            AND state IN ('pending', 'queued', 'accepted') ORDER BY created_at DESC LIMIT 1`
    ).get(sessionId, request.request_id);
    if (busy?.state === "pending" && now - busy.created_at > PENDING_STALE_MS)
      this.db.prepare("UPDATE ask_replies SET state = 'unknown', updated_at = ? WHERE delivery_id = ?").run(now, busy.delivery_id);
    else if (busy)
      throw new Error(
        `a reply to this ask is on its way (${busy.delivery_id}, ${busy.state}); retry once it is unknown or failed.`
      );
    const id = `d-${randomBytes2(6).toString("hex")}`;
    this.db.prepare(
      `INSERT INTO ask_replies (delivery_id, session_id, request_id, generation, text, channel, state,
           created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, 'pending', ?, ?)`
    ).run(id, sessionId, request.request_id, request.generation, text, opts.channel, now, now);
    return { delivery_id: id, request_id: request.request_id, generation: request.generation };
  }
  /**
   * Records how a reply's send went (`muster asks delivery`): a pending reply takes any DELIVERY_STATES; a queued or
   * accepted one may still turn unknown or failed. A confirmed reply never changes (its prompt may be ingested before
   * the extension reports the send). Returns the reply's state after the call.
   */
  delivery(deliveryId, state) {
    if (!DELIVERY_STATES.includes(state))
      throw new Error(`state must be one of ${DELIVERY_STATES.join(", ")}.`);
    const row = this.replyRow(deliveryId);
    if (!row) throw new Error(`No reply ${deliveryId}.`);
    if (row.state === "confirmed" || row.state === state) return row.state;
    const later = (row.state === "queued" || row.state === "accepted") && (state === "unknown" || state === "failed");
    if (row.state !== "pending" && !later)
      throw new Error(`${deliveryId} is already ${row.state}.`);
    const records = state === "queued" || state === "accepted" ? this.records(row.session_id) : [];
    const next = records.some((r) => r.fields.reply_id === deliveryId) ? "confirmed" : records.some((r) => this.movedOn(r, row.created_at)) ? "unknown" : state;
    this.db.prepare("UPDATE ask_replies SET state = ?, updated_at = ? WHERE delivery_id = ?").run(next, this.now(), deliveryId);
    return next;
  }
  /** Whether a record says the session went on after a reply written at `since`: newer, not quiet, a hook's. */
  movedOn(r, since) {
    return r.capture_ms > since && !quiet(r) && !SYNTHETIC_EVENTS.includes(r.event);
  }
  /** A session's stored records, in the order apply reduces them. */
  records(sessionId) {
    return this.db.prepare(
      "SELECT record FROM ask_events WHERE session_id = ? AND record != '' ORDER BY at, event_id"
    ).all(sessionId).flatMap(({ record }) => {
      try {
        return [JSON.parse(record)];
      } catch {
        return [];
      }
    });
  }
  /**
   * Undoes the owner's close (RoomStore.todoOwnerReopen): the requests of the todo that only a Drop ended are
   * reduced again without it, so what the session has not answered or ended meanwhile is live again. A session whose
   * Drop record was pruned (RECORD_KEEP_MS) stays dropped: without its records nothing says it is still waiting.
   * Returns the sessions brought back.
   */
  undrop(todoId, inbox) {
    const sessions = this.db.prepare(
      `SELECT DISTINCT session_id FROM session_asks
            WHERE todo_id = ? AND status = 'dropped' AND resolved_by = 'Drop' ORDER BY session_id`
    ).all(todoId).map((r) => r.session_id);
    const back = [];
    for (const sid of sessions) {
      const drops = this.db.prepare("SELECT event_id, record FROM ask_events WHERE session_id = ? AND kind = 'Drop'").all(sid);
      if (!drops.length || drops.some((d) => !d.record)) continue;
      this.db.prepare("DELETE FROM ask_events WHERE session_id = ? AND kind = 'Drop'").run(sid);
      this.db.prepare(
        `UPDATE session_asks SET status = 'live', resolved_by = ''
            WHERE session_id = ? AND todo_id = ? AND status = 'dropped' AND resolved_by = 'Drop'`
      ).run(sid, todoId);
      this.apply(sid, inbox);
      back.push(sid);
    }
    return back;
  }
  /** One reply, with its private text; undefined for an unknown id. */
  replyRow(deliveryId) {
    return this.db.prepare("SELECT * FROM ask_replies WHERE delivery_id = ?").get(deliveryId);
  }
  /**
   * Brings the session's replies up to date with its records (spikes S3, S5): a prompt that carries a reply's
   * delivery id confirms it, from any state and whatever order the records came in; a queued or accepted reply turns
   * unknown when the session shows anything newer than the reply (a hook event that is not quiet) without it.
   */
  trackReplies(sessionId, records, now) {
    const open = this.db.prepare(
      `SELECT delivery_id, state, created_at FROM ask_replies
          WHERE session_id = ? AND state NOT IN ('confirmed')`
    ).all(sessionId);
    if (!open.length) return;
    const confirmed = new Set(
      records.flatMap((r) => r.fields.reply_id ? [r.fields.reply_id] : [])
    );
    const set = this.db.prepare(
      "UPDATE ask_replies SET state = ?, updated_at = ? WHERE delivery_id = ?"
    );
    for (const r of open) {
      if (confirmed.has(r.delivery_id)) set.run("confirmed", now, r.delivery_id);
      else if ((r.state === "queued" || r.state === "accepted") && records.some((x) => this.movedOn(x, r.created_at)))
        set.run("unknown", now, r.delivery_id);
    }
  }
  /** Whether the todo holds requests the owner's close dropped. */
  droppedIn(todoId) {
    return Boolean(
      this.db.prepare(
        "SELECT 1 FROM session_asks WHERE todo_id = ? AND status = 'dropped' AND resolved_by = 'Drop' LIMIT 1"
      ).get(todoId)
    );
  }
  /** The sessions with a live request in the todo (the owner's close drops them). */
  liveSessionsOf(todoId) {
    return this.db.prepare(
      "SELECT DISTINCT session_id FROM session_asks WHERE todo_id = ? AND status = 'live' ORDER BY session_id"
    ).all(todoId).map((r) => r.session_id);
  }
  /**
   * Muster's own record for a session (ask-reduce.ts SYNTHETIC_EVENTS: Promote, ModIdle, Sweep, Drop, Resolve),
   * applied through the same rules as a hook's. Its event id comes from its content, so the same one twice is a
   * no-op. Returns how many requests it filed, or null when it was not applied (a repeat, or a session ingest never
   * saw).
   */
  synthetic(sessionId, event, at, inbox, more = {}) {
    const session = this.session(sessionId);
    if (!session) return null;
    const record = {
      v: 1,
      event,
      client: session.client || "unknown",
      session_id: sessionId,
      request_id: more.request_id ?? "",
      generation: more.generation ?? "",
      sub_agent: null,
      capture_ms: at,
      transcript_path: "",
      fields: more.fields ?? {}
    };
    const id = eventId(record);
    if (this.db.prepare("SELECT 1 FROM ask_events WHERE event_id = ?").get(id)) return null;
    this.db.prepare(
      "INSERT INTO ask_events (event_id, session_id, request_id, kind, at, record) VALUES (?, ?, ?, ?, ?, ?)"
    ).run(
      id,
      sessionId,
      record.request_id,
      event,
      at,
      JSON.stringify({ ...record, event_id: id })
    );
    return this.apply(sessionId, inbox);
  }
  /**
   * Files each session's text candidate as a live `text` request (`today`) when it has waited PROMOTE_AFTER_MS,
   * was not filed before, and `status` says the session is really idle (design, "Idle"; the CLI's status is
   * ask-round.ts cliAskStatus). "No event after it" holds already: any such record clears the candidate. Returns
   * the sessions it filed for.
   */
  promote(now, status, inbox) {
    const due = this.db.prepare(
      `SELECT session_id, client, candidate_body, candidate_at FROM ask_sessions
          WHERE candidate_hash != '' AND candidate_at IS NOT NULL AND candidate_at <= ?`
    ).all(now - PROMOTE_AFTER_MS);
    const promoted = [];
    for (const s of due) {
      let body;
      try {
        body = JSON.parse(s.candidate_body);
      } catch {
        continue;
      }
      const generation = typeof body.generation === "string" ? body.generation : "";
      const text = typeof body.text === "string" ? body.text : "";
      const requestId = `text:${generation}`;
      if (this.db.prepare("SELECT 1 FROM session_asks WHERE session_id = ? AND request_id = ?").get(s.session_id, requestId))
        continue;
      const idle = this.db.prepare(
        `SELECT record FROM ask_events WHERE session_id = ? AND kind = 'Notification' AND record != ''`
      ).all(s.session_id).some(({ record }) => {
        try {
          const r = JSON.parse(record);
          return r.fields.notification === "idle_prompt" && r.generation === generation;
        } catch {
          return false;
        }
      });
      const ctx = {
        session_id: s.session_id,
        client: s.client,
        generation,
        candidate_at: s.candidate_at,
        idle_prompt: idle,
        stop_key: typeof body.stop_key === "string" ? body.stop_key : ""
      };
      if (!status(ctx)) continue;
      const filed = this.synthetic(s.session_id, "Promote", s.candidate_at, inbox, {
        request_id: requestId,
        generation,
        fields: { question: lastParagraph(text), text }
      });
      if ((filed ?? 0) > 0) promoted.push(s.session_id);
    }
    return promoted;
  }
  /** Sessions with a live question or dialog, with the capture time of the oldest (the tick's mod fallback). */
  liveBlocking() {
    return this.db.prepare(
      `SELECT session_id, MIN(client) AS client, MIN(created_at) AS since FROM session_asks
          WHERE status = 'live' AND kind IN ('question', 'permission') GROUP BY session_id`
    ).all();
  }
  /** Sessions with anything live, with when ingest last saw an event of theirs (the stale sweep). */
  liveSessionsSeen() {
    return this.db.prepare(
      `SELECT s.session_id, s.client,
                MAX(COALESCE((SELECT MAX(at) FROM ask_events e WHERE e.session_id = s.session_id), 0),
                    COALESCE(s.candidate_at, 0)) AS last
           FROM ask_sessions s
          WHERE s.candidate_hash != ''
             OR EXISTS (SELECT 1 FROM session_asks a WHERE a.session_id = s.session_id AND a.status = 'live')`
    ).all();
  }
  /** Every request of a session, live or not, oldest first (`muster asks show`, tests). */
  requests(sessionId) {
    return this.db.prepare("SELECT * FROM session_asks WHERE session_id = ? ORDER BY created_at, request_id").all(sessionId);
  }
  /** What the session's marker must say: its epoch, and whether a request or a text candidate is live. */
  markerState(sessionId) {
    const session = this.session(sessionId);
    const live = this.db.prepare("SELECT 1 FROM session_asks WHERE session_id = ? AND status = 'live' LIMIT 1").get(sessionId);
    return { epoch: session?.epoch ?? 0, live: Boolean(live) || Boolean(session?.candidate_hash) };
  }
  /** The sessions whose marker must exist: a live request or a text candidate. */
  liveSessions() {
    return this.db.prepare(
      `SELECT session_id FROM session_asks WHERE status = 'live'
           UNION SELECT session_id FROM ask_sessions WHERE candidate_hash != ''`
    ).all().map((r) => r.session_id);
  }
  /**
   * Forgets old records: a quiet session's (no live request, no candidate) records lose their body after
   * RECORD_KEEP_MS, and every event id goes after EVENT_KEEP_MS. Rows keep each request's status, so a record
   * gone changes nothing that was already applied.
   */
  /**
   * Takes the session-ask lock for `owner` (inside the caller's write transaction, so the check and the take are one
   * step): free, already this owner's, or held by a process that is gone or silent for ASK_LOCK_MAX_AGE_MS.
   */
  lockTake(owner, pid, now, alive) {
    const row = this.db.prepare("SELECT owner, pid, at FROM ask_lock WHERE id = 1").get();
    if (row?.owner && row.owner !== owner && alive(row.pid) && now - row.at <= ASK_LOCK_MAX_AGE_MS)
      return false;
    this.db.prepare(
      `INSERT INTO ask_lock (id, owner, pid, at) VALUES (1, ?, ?, ?)
         ON CONFLICT (id) DO UPDATE SET owner = excluded.owner, pid = excluded.pid, at = excluded.at`
    ).run(owner, pid, now);
    return true;
  }
  /** Whether `owner` still holds the lock; with `now`, also marks it alive. */
  lockOwned(owner, now) {
    if (now === void 0)
      return Boolean(
        this.db.prepare("SELECT 1 FROM ask_lock WHERE id = 1 AND owner = ?").get(owner)
      );
    return Number(
      this.db.prepare("UPDATE ask_lock SET at = ? WHERE id = 1 AND owner = ?").run(now, owner).changes
    ) > 0;
  }
  /** Releases the lock if `owner` holds it; never another's. */
  lockRelease(owner) {
    return Number(
      this.db.prepare("UPDATE ask_lock SET owner = '' WHERE id = 1 AND owner = ?").run(owner).changes
    ) > 0;
  }
  prune(now = this.now()) {
    this.db.prepare("DELETE FROM ask_events WHERE at < ?").run(now - EVENT_KEEP_MS);
    this.db.prepare(
      `UPDATE ask_events SET record = '' WHERE record != '' AND at < ?
           AND session_id NOT IN (SELECT session_id FROM session_asks WHERE status = 'live')
           AND session_id NOT IN (SELECT session_id FROM ask_sessions WHERE candidate_hash != '')`
    ).run(now - RECORD_KEEP_MS);
  }
  session(sessionId) {
    return this.db.prepare("SELECT * FROM ask_sessions WHERE session_id = ?").get(sessionId);
  }
};

// apps/muster-plugin/src/grants.ts
import { basename as basename3, dirname as dirname2, join as join4, resolve as resolve2 } from "node:path";
var ONE_SHOT_MAX_AGE_MS = 30 * 6e4;
var LOCAL_SETTINGS = join4(".claude", "settings.local.json");
var Grants = class {
  db;
  now;
  constructor(db, opts) {
    this.db = db;
    this.now = opts.now;
  }
  /** Runs fn holding the database's write lock: a grant is used once, and one settings file edited at a time. */
  tx(fn) {
    this.db.exec("BEGIN IMMEDIATE");
    try {
      const result = fn();
      this.db.exec("COMMIT");
      return result;
    } catch (err) {
      this.db.exec("ROLLBACK");
      throw err;
    }
  }
  /** The store's clock. */
  time() {
    return this.now();
  }
  get(id) {
    return this.db.prepare("SELECT * FROM grants WHERE id = ?").get(id);
  }
  /** The grants not removed yet, oldest first. */
  active() {
    return this.db.prepare("SELECT * FROM grants WHERE removed_at IS NULL ORDER BY id").all();
  }
  /** The oldest one-shot grant of a session for this tool and exact input that still allows a call. */
  usable(sessionId, toolName, hash, since) {
    return this.db.prepare(
      `SELECT * FROM grants WHERE session_id = ? AND one_shot = 1 AND removed_at IS NULL
            AND tool_name = ? AND input_hash = ? AND created_at > ? ORDER BY id LIMIT 1`
    ).get(sessionId, toolName, hash, since);
  }
  /** The unused one-shot grants made at or before `before`. */
  oneShotUntil(before) {
    return this.db.prepare(
      "SELECT * FROM grants WHERE one_shot = 1 AND removed_at IS NULL AND created_at <= ? ORDER BY id"
    ).all(before);
  }
  /** Whether another rule grant not removed yet put this rule in this file, so the rule must stay. */
  ownedElsewhere(projectDir, rule, exceptId = 0) {
    return Boolean(
      this.db.prepare(
        `SELECT 1 FROM grants WHERE one_shot = 0 AND project_dir = ? AND rule = ? AND preexisting = 0
              AND removed_at IS NULL AND id != ? LIMIT 1`
      ).get(projectDir, rule, exceptId)
    );
  }
  insert(g) {
    const { lastInsertRowid } = this.db.prepare(
      `INSERT INTO grants (project_dir, rule, todo_id, session_id, one_shot, tool_name, input_hash, call,
                             preexisting, created_at)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`
    ).run(
      g.projectDir ?? "",
      g.rule ?? "",
      g.todoId,
      g.sessionId,
      g.oneShot ? 1 : 0,
      g.toolName ?? "",
      g.inputHash ?? "",
      g.call ?? "",
      g.preexisting ? 1 : 0,
      this.now()
    );
    return this.get(Number(lastInsertRowid));
  }
  /** Stops a grant; `used` also records that its call came. */
  markRemoved(id, used) {
    const now = this.now();
    this.db.prepare("UPDATE grants SET removed_at = ?, used_at = COALESCE(used_at, ?) WHERE id = ?").run(now, used ? now : null, id);
  }
};

// apps/muster-plugin/src/store.ts
var TRIAGE_ROOM = "inbox";
var SESSION_ASKS_MODES = ["members", "all", "off"];
var CODEX_PERMISSION_OWNERS = ["notify", "blocked"];
var SESSION_ASKS = "session_asks";
var CODEX_PERMISSION_OWNER = "codex_permission_owner";
function setting(name, value, allowed) {
  if (!allowed.includes(value))
    throw new Error(`${name} must be one of ${allowed.join(", ")}.`);
  return value;
}
var TICK_SENDER = "inbox-tick";
var ClosedRoomError = class extends Error {
  roomId;
  status;
  constructor(roomId, status) {
    super(`Room "${roomId}" is ${status}, so nothing was resolved.`);
    this.roomId = roomId;
    this.status = status;
  }
};
var LEDGER_KINDS = [
  "request",
  "claim",
  "decision",
  "approval",
  "artifact",
  "note"
];
var LEDGER_STATUSES = ["open", "doing", "waiting", "done", "dropped"];
var LEDGER_ORDER = [
  "waiting",
  "doing",
  "open",
  "done",
  "dropped"
];
var LEDGER_RECORDS = ["note", "decision", "artifact"];
var LEDGER_STALE_MS = 7 * 864e5;
var LEDGER_OWNER_GONE_MS = 14 * 864e5;
var LEDGER_RECENT_MS = 7 * 864e5;
var AGENT_ID = /^[A-Za-z0-9][A-Za-z0-9._-]{0,39}$/;
var RESERVED_IDS = /* @__PURE__ */ new Set(["human", "system", RESOURCES_SENDER, TICK_SENDER]);
var SCHEMA = `
CREATE TABLE IF NOT EXISTS rooms (
  id               TEXT PRIMARY KEY,
  name             TEXT NOT NULL,
  description      TEXT NOT NULL,
  goals            TEXT NOT NULL,
  status           TEXT NOT NULL DEFAULT 'open',
  mode             TEXT NOT NULL DEFAULT 'turns',
  min_agents       INTEGER NOT NULL DEFAULT 2,
  turn_timeout_sec INTEGER NOT NULL DEFAULT 300,
  current_agent    TEXT,
  turn_started_at  INTEGER,
  done_streak      INTEGER NOT NULL DEFAULT 0,
  created_at       INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS members (
  room_id      TEXT NOT NULL,
  agent_id     TEXT NOT NULL,
  description  TEXT NOT NULL,
  seq          INTEGER NOT NULL,
  last_seen    INTEGER NOT NULL DEFAULT 0,
  active       INTEGER NOT NULL DEFAULT 1,
  joined_at    INTEGER NOT NULL,
  last_poll_at INTEGER NOT NULL DEFAULT 0,
  away         INTEGER NOT NULL DEFAULT 0,
  session_id   TEXT,
  client       TEXT,
  idle_since   INTEGER NOT NULL DEFAULT 0,
  removed      INTEGER NOT NULL DEFAULT 0,
  role         TEXT NOT NULL DEFAULT 'member',
  PRIMARY KEY (room_id, agent_id)
);
CREATE TABLE IF NOT EXISTS messages (
  id         INTEGER PRIMARY KEY AUTOINCREMENT,
  room_id    TEXT NOT NULL,
  sender     TEXT NOT NULL,
  kind       TEXT NOT NULL,
  content    TEXT NOT NULL,
  done       INTEGER NOT NULL DEFAULT 0,
  created_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS messages_room ON messages (room_id, id);
CREATE TABLE IF NOT EXISTS ledger (
  id         INTEGER PRIMARY KEY AUTOINCREMENT,
  room_id    TEXT NOT NULL,
  kind       TEXT NOT NULL,
  title      TEXT NOT NULL,
  owner      TEXT NOT NULL DEFAULT '',
  status     TEXT NOT NULL DEFAULT 'open',
  detail     TEXT NOT NULL DEFAULT '',
  refs       TEXT NOT NULL DEFAULT '',
  created_at INTEGER NOT NULL,
  updated_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS ledger_room ON ledger (room_id, status);
-- named locks (lock.ts): one row per waiting or holding muster lock process
CREATE TABLE IF NOT EXISTS locks (
  id           INTEGER PRIMARY KEY AUTOINCREMENT,
  name         TEXT NOT NULL,
  who          TEXT NOT NULL,
  why          TEXT NOT NULL DEFAULT '',
  pid          INTEGER NOT NULL,
  queued_at    INTEGER NOT NULL,
  acquired_at  INTEGER,
  heartbeat_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS locks_name ON locks (name, id);
`;
var MIGRATIONS = [
  "ALTER TABLE members ADD COLUMN last_poll_at INTEGER NOT NULL DEFAULT 0",
  "ALTER TABLE members ADD COLUMN away INTEGER NOT NULL DEFAULT 0",
  "ALTER TABLE rooms ADD COLUMN mode TEXT NOT NULL DEFAULT 'turns'",
  "ALTER TABLE members ADD COLUMN session_id TEXT",
  "ALTER TABLE members ADD COLUMN client TEXT",
  "ALTER TABLE members ADD COLUMN idle_since INTEGER NOT NULL DEFAULT 0",
  "ALTER TABLE members ADD COLUMN removed INTEGER NOT NULL DEFAULT 0",
  "ALTER TABLE members ADD COLUMN role TEXT NOT NULL DEFAULT 'member'",
  "ALTER TABLE messages ADD COLUMN to_agent TEXT NOT NULL DEFAULT ''",
  "ALTER TABLE members ADD COLUMN name TEXT NOT NULL DEFAULT ''",
  "ALTER TABLE members ADD COLUMN former TEXT NOT NULL DEFAULT ''",
  // a lock an agent took itself (resources.ts)
  "ALTER TABLE locks ADD COLUMN agent_id TEXT NOT NULL DEFAULT ''",
  "ALTER TABLE locks ADD COLUMN room_id TEXT NOT NULL DEFAULT ''",
  "ALTER TABLE locks ADD COLUMN for_ms INTEGER",
  "ALTER TABLE locks ADD COLUMN asked_at INTEGER",
  "ALTER TABLE locks ADD COLUMN alone INTEGER NOT NULL DEFAULT 0"
];
var sleep = (ms) => new Promise((resolve3) => setTimeout(resolve3, ms));
var RoomStore = class {
  db;
  now;
  awayGraceMs;
  /** Named locks, such as main for landing a branch (lock.ts). */
  locks;
  /** What the agents of a room share: who uses it, and who is in line (resources.ts). */
  resources;
  /** The Inbox: signals and the todos triaged from them (todos.ts). */
  todos;
  /** Allow rules the Inbox wrote for blocked calls (grants.ts); its table is part of the Inbox schema. */
  grants;
  /** What waits for the owner inside agent sessions (asks.ts); private, its tables are part of the Inbox schema. */
  asks;
  /** The owner's answers from the Inbox, with their delivery ids (answers.ts, D60). */
  answers;
  /** The folder of the database: Muster's home, where the session-ask files (asks/) live beside it. */
  home;
  constructor(path = dbPath(), opts = {}) {
    preparePrivateDb(path);
    this.home = dirname3(path);
    this.db = new DatabaseSync3(path);
    this.db.exec(
      `PRAGMA busy_timeout = ${Math.trunc(opts.busyTimeoutMs ?? 5e3)}; PRAGMA journal_mode = WAL;`
    );
    tightenDb(path);
    this.db.exec(SCHEMA);
    this.db.exec(RESOURCES_SCHEMA);
    for (const sql of [...MIGRATIONS, RESOURCES_MIGRATION]) {
      try {
        this.db.exec(sql);
      } catch (err) {
        if (!/duplicate column/i.test(err.message)) throw err;
      }
    }
    if (this.db.prepare("SELECT 1 FROM members WHERE role = 'steward' LIMIT 1").get())
      this.db.exec("UPDATE members SET role = 'member' WHERE role = 'steward'");
    this.now = opts.now ?? Date.now;
    this.awayGraceMs = opts.awayGraceMs ?? 9e4;
    this.locks = new Locks(this.db, { now: this.now, alive: opts.alive });
    this.resources = new Resources(this.db, {
      locks: this.locks,
      now: this.now,
      tx: (fn) => this.tx(fn),
      tell: (roomId, agent, text) => void this.post(roomId, RESOURCES_SENDER, "agent", text, false, agent)
    });
    ensureSearchIndex(this.db);
    this.db.exec(DELIVERED_SCHEMA);
    this.todos = new Todos(this.db, { now: this.now });
    ensureTodosSchema(this.db, () => {
      const waiting = this.db.prepare(
        `SELECT l.* FROM ledger l JOIN rooms r ON r.id = l.room_id
            WHERE l.status = 'waiting' AND r.status = 'open' ORDER BY l.updated_at, l.id`
      ).all();
      this.todos.ledgerBackfill(waiting);
    });
    this.grants = new Grants(this.db, { now: this.now });
    this.asks = new Asks(this.db, { now: this.now });
    this.answers = new Answers(this.db, { now: this.now });
    numberMembers(this.db);
  }
  createRoom(input) {
    const id = `${slug(input.name)}-${randomBytes3(3).toString("hex")}`;
    this.db.prepare(
      `INSERT INTO rooms (id, name, description, goals, mode, min_agents, turn_timeout_sec, created_at)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?)`
    ).run(
      id,
      input.name,
      input.description,
      input.goals,
      checkMode(input.mode ?? "turns"),
      Math.max(1, input.minAgents ?? 2),
      Math.max(0, input.turnTimeoutSec ?? 300),
      this.now()
    );
    return this.getRoom(id);
  }
  listRooms() {
    const rooms = this.db.prepare("SELECT * FROM rooms ORDER BY created_at DESC").all();
    return rooms.map((room) => ({ ...room, members: this.members(room.id) }));
  }
  getRoom(roomId) {
    const room = this.db.prepare("SELECT * FROM rooms WHERE id = ?").get(roomId);
    if (!room) throw new Error(`Unknown room "${roomId}". Use list_rooms to see rooms.`);
    return room;
  }
  /** Change a room's settings; the human does this from the CLI. */
  updateRoom(roomId, fields) {
    return this.tx(() => {
      this.getRoom(roomId);
      if (fields.mode) checkMode(fields.mode);
      const changed = Object.entries(fields).filter(([, value]) => value !== void 0);
      for (const [column, value] of changed) {
        this.db.prepare(`UPDATE rooms SET ${column} = ? WHERE id = ?`).run(value, roomId);
      }
      this.post(
        roomId,
        "system",
        "system",
        `Room settings changed: ${changed.map(([c]) => c).join(", ")}.`
      );
      this.tick(roomId);
      return this.getRoom(roomId);
    });
  }
  /** Active members in turn order. */
  members(roomId) {
    return this.db.prepare("SELECT * FROM members WHERE room_id = ? AND active = 1 ORDER BY seq").all(roomId);
  }
  /** The id of the room's member that `who` means (the methods below take either), by a name it has or had; `who` itself when it means nobody. */
  agentId(roomId, who) {
    return idOf(who, this.everyone(roomId));
  }
  /** Everyone who was ever in the room, the latest first. */
  everyone(roomId) {
    return this.db.prepare("SELECT * FROM members WHERE room_id = ? ORDER BY seq DESC").all(roomId);
  }
  /** A text as anyone outside this database may see it: with agents' names for their ids (names.ts). */
  reveal(text) {
    return reveal(this.db, text);
  }
  /** Notes the session and client a member runs in; its Stop hook does it again when a turn ends (session.ts). */
  noteSession(roomId, agentId, sessionId, client) {
    this.db.prepare(
      `UPDATE members SET session_id = ?, client = ?
          WHERE room_id = ? AND agent_id = ? AND active = 1 AND session_id IS NOT ?`
    ).run(sessionId, client, roomId, agentId, sessionId);
  }
  sessionNames = () => sessionNames(this.db, { claude: claudeDir(), codex: codexDir() });
  /** Gives the members the names the owner gave their sessions (names.ts); how many changed. */
  syncNames(given = this.sessionNames()) {
    return this.tx(() => syncNames(this.db, given, this.now()));
  }
  messages(roomId, afterId = 0) {
    return this.db.prepare("SELECT * FROM messages WHERE room_id = ? AND id > ? ORDER BY id").all(roomId, afterId);
  }
  /** role: as given; on a rejoin without one the member keeps its role, a new member is a plain member. */
  join(roomId, name, description, role) {
    if (role === "steward")
      throw new Error(
        "The steward role was removed (D60): join as a member. Agents address each other with @agent-id, and ask HUMAN with the signal tool or a message that mentions @HUMAN."
      );
    if (!AGENT_ID.test(name) || RESERVED_IDS.has(name.toLowerCase())) {
      throw new Error(
        `Invalid agent_id "${name}": use 1-40 letters, digits, ".", "_" or "-" (not "human", "system" or "${TICK_SENDER}").`
      );
    }
    return this.tx(() => {
      const room = this.getRoom(roomId);
      if (room.status !== "open") throw new Error(`Room "${roomId}" is ${room.status}.`);
      const existing = findMember(name, this.everyone(roomId));
      const agentId = existing?.agent_id ?? newAgentId(this.db, name);
      const rejoined = existing?.active === 1;
      const nextRole = role ?? (rejoined ? existing.role : "member");
      if (nextRole === "triage") {
        if (room.mode !== "chat" || room.name.trim().toLowerCase() !== TRIAGE_ROOM)
          throw new Error(
            `A triage agent works only in the chat room named "${TRIAGE_ROOM}"; room "${roomId}" is not it.`
          );
        const other = this.triage();
        if (other && (other.room_id !== roomId || other.agent_id !== agentId))
          throw new Error(
            `There is already a triage agent: ${other.agent_id} in room "${other.room_id}". Ask HUMAN to remove it first.`
          );
      }
      if (rejoined) {
        this.db.prepare(
          `UPDATE members SET description = ?, last_poll_at = ?, away = 0, role = ?, session_id = NULL, client = NULL
              WHERE room_id = ? AND agent_id = ?`
        ).run(description, this.now(), nextRole, roomId, agentId);
      } else {
        const { maxSeq } = this.db.prepare("SELECT COALESCE(MAX(seq), 0) AS maxSeq FROM members WHERE room_id = ?").get(roomId);
        this.db.prepare(
          `INSERT INTO members (room_id, agent_id, name, description, seq, active, joined_at, last_poll_at, away, role)
             VALUES (?, ?, ?, ?, ?, 1, ?, ?, 0, ?)
             ON CONFLICT (room_id, agent_id) DO UPDATE SET name = excluded.name,
               description = excluded.description, seq = excluded.seq, active = 1, removed = 0,
               joined_at = excluded.joined_at, last_poll_at = excluded.last_poll_at, away = 0,
               role = excluded.role, session_id = NULL, client = NULL`
        ).run(roomId, agentId, name, description, maxSeq + 1, this.now(), this.now(), nextRole);
        const as = nextRole === "triage" ? " as the triage agent" : "";
        this.post(roomId, "system", "system", `${agentId} joined${as}: ${description}`);
      }
      this.tick(roomId);
      const history = this.messages(roomId);
      this.markSeen(roomId, agentId, history.at(-1)?.id ?? 0);
      return {
        agent_id: agentId,
        room: this.getRoom(roomId),
        members: this.members(roomId),
        history,
        rejoined
      };
    });
  }
  /**
   * One non-blocking turn check. Records that the agent is waiting (bringing it back if it was
   * away) and skips a speaker who is away or whose turn has timed out.
   */
  peek(roomId, agentId) {
    agentId = this.agentId(roomId, agentId);
    return this.tx(() => {
      const me = this.requireMember(roomId, agentId);
      this.db.prepare("UPDATE members SET last_poll_at = ?, away = 0 WHERE room_id = ? AND agent_id = ?").run(this.now(), roomId, agentId);
      if (me.away && this.getRoom(roomId).status === "open") {
        this.post(roomId, "system", "system", `\u25B6 ${agentId} is back.`);
      }
      this.tick(roomId);
      const room = this.getRoom(roomId);
      const members = this.members(roomId);
      const waitingForAgents = Math.max(0, room.min_agents - members.length);
      return {
        roomId,
        status: room.status,
        yourTurn: room.status === "open" && (room.mode === "chat" || waitingForAgents === 0 && room.current_agent === agentId),
        currentSpeaker: room.mode === "chat" ? null : room.current_agent,
        waitingForAgents: room.mode === "chat" ? 0 : waitingForAgents,
        away: members.filter((m) => m.away).map((m) => m.agent_id),
        mode: room.mode
      };
    });
  }
  /**
   * Poll until something concerns the agent, the room ends, or timeoutMs elapses.
   * - turns rooms: it is the agent's turn, or the human wrote.
   * - chat rooms: a message mentions the agent (@id, @all, @everyone, or "id:" at the start).
   * Returning on a human message matters for clients that only read their user's input
   * between agent turns: the room is then the only way to reach a looping agent.
   */
  async waitForTurn(roomId, agentId, { timeoutMs = 45e3, pollMs = 1e3 } = {}) {
    const deadline = Date.now() + timeoutMs;
    agentId = this.agentId(roomId, agentId);
    let state = this.peek(roomId, agentId);
    const done = () => state.status !== "open" || this.unseenWakeup(roomId, agentId) || state.mode === "turns" && state.yourTurn;
    while (!done() && Date.now() < deadline) {
      await sleep(Math.min(pollMs, Math.max(0, deadline - Date.now())));
      state = this.peek(roomId, agentId);
    }
    const routing = this.routing(roomId);
    const newMessages = this.deliver(roomId, agentId);
    const addressed = newMessages.filter((m) => addressedTo(m, agentId, routing));
    return {
      ...state,
      newMessages,
      addressed,
      /** a HUMAN message for this agent */
      human: addressed.some((m) => m.kind === "human"),
      /** an agent's message for this agent */
      mentioned: addressed.some((m) => m.kind === "agent")
    };
  }
  /** An unseen message from someone else that should wake the agent. */
  unseenWakeup(roomId, agentId) {
    const unseen = this.db.prepare(
      `SELECT id, kind, content, created_at, to_agent FROM messages WHERE room_id = ? AND sender != ? AND kind != 'system'
           AND id > (SELECT last_seen FROM members WHERE room_id = ? AND agent_id = ?)`
    ).all(roomId, agentId, roomId, agentId);
    if (!unseen.length) return false;
    const routing = this.routing(roomId);
    return unseen.some((m) => addressedTo(m, agentId, routing));
  }
  /** Messages by number, or the `limit` before `beforeId` (the latest without it), oldest first. */
  readMessages(roomId, {
    ids,
    beforeId,
    limit = 20
  } = {}) {
    this.getRoom(roomId);
    if (ids) {
      if (!ids.length) return [];
      return this.db.prepare(
        `SELECT * FROM messages WHERE room_id = ? AND id IN (${ids.map(() => "?").join(", ")}) ORDER BY id`
      ).all(roomId, ...ids);
    }
    const rows = this.db.prepare("SELECT * FROM messages WHERE room_id = ? AND id < ? ORDER BY id DESC LIMIT ?").all(roomId, beforeId ?? Number.MAX_SAFE_INTEGER, limit);
    return rows.reverse();
  }
  /** The room's ledger: open work first, then what finished in the last week (or everything with all). */
  ledger(roomId, { all = false } = {}) {
    this.getRoom(roomId);
    const items = this.db.prepare(
      `SELECT * FROM ledger WHERE room_id = ?
           AND (? OR status NOT IN ('done', 'dropped') OR updated_at >= ?)
         ORDER BY updated_at DESC, id DESC`
    ).all(roomId, all ? 1 : 0, this.now() - LEDGER_RECENT_MS);
    const rank = (s) => LEDGER_ORDER.indexOf(s);
    return items.sort((a, b) => rank(a.status) - rank(b.status));
  }
  /** Open work items that nobody has touched for LEDGER_STALE_MS, in open rooms, oldest change first. */
  staleLedger() {
    return this.db.prepare(
      `SELECT l.* FROM ledger l JOIN rooms r ON r.id = l.room_id
          WHERE r.status = 'open' AND l.status IN ('open', 'doing') AND l.updated_at < ?
          ORDER BY l.updated_at, l.id`
    ).all(this.now() - LEDGER_STALE_MS);
  }
  /** An agent's own work items that need a word from it: finished, dropped or still going. */
  ownStaleLedger(roomId, agent) {
    return this.staleLedger().filter(
      (l) => l.room_id === roomId && !LEDGER_RECORDS.includes(l.kind) && this.sameAgent(l.owner.trim(), agent)
    );
  }
  /**
   * Keeps the ledger from filling with items nobody closes, on every Inbox tick. A record untouched for
   * LEDGER_STALE_MS is done; it stays in the search. Work untouched that long whose owner left, or has not used the
   * room for LEDGER_OWNER_GONE_MS, is dropped, with the reason in its detail. The ledger is the agents': nothing here
   * goes to HUMAN's Inbox. Work whose owner is there is its own to close (own-asks.ts reminds it).
   */
  tidyLedger() {
    return this.tx(() => {
      const now = this.now();
      const set = this.db.prepare(
        "UPDATE ledger SET status = ?, detail = ?, updated_at = ? WHERE room_id = ? AND id = ?"
      );
      const count = { closed: 0, dropped: 0 };
      for (const item of this.staleLedger()) {
        const owner = this.members(item.room_id).find((m) => m.agent_id === item.owner.trim());
        if (LEDGER_RECORDS.includes(item.kind)) {
          set.run("done", item.detail, now, item.room_id, item.id);
          count.closed++;
        } else if (!owner || now - (owner.last_poll_at ?? 0) > LEDGER_OWNER_GONE_MS) {
          const who = item.owner.trim() || "nobody";
          const why = `Dropped by Muster: its owner (${who}) is gone and nobody has touched it for a week.`;
          const detail = [why, item.detail.trim()].filter(Boolean).join("\n");
          set.run("dropped", detail, now, item.room_id, item.id);
          count.dropped++;
        } else continue;
        this.todos.ledgerChanged(item, this.ledgerItem(item.room_id, item.id));
      }
      return count;
    });
  }
  /** When the room's ledger last changed (ms), 0 while it is empty. */
  ledgerUpdatedAt(roomId) {
    const row = this.db.prepare("SELECT MAX(updated_at) AS at FROM ledger WHERE room_id = ?").get(roomId);
    return row?.at ?? 0;
  }
  /**
   * Creates an item (no id: needs kind and title; its owner defaults to the writer) or changes one. Any active
   * member of a chat room writes; a member changes only its own items (owner, any case) or items nobody owns;
   * HUMAN changes any through humanResolve.
   */
  ledgerUpdate(roomId, agentId, change) {
    agentId = this.agentId(roomId, agentId);
    return this.tx(() => {
      if (this.getRoom(roomId).mode !== "chat")
        throw new Error(`Room "${roomId}" uses turns; the ledger is kept in chat rooms only.`);
      this.requireMember(roomId, agentId);
      const oneOf2 = (field, value, allowed) => {
        if (value !== void 0 && !allowed.includes(value))
          throw new Error(`${field} must be one of ${allowed.join(", ")}.`);
        return value;
      };
      if (change.owner) change = { ...change, owner: this.agentId(roomId, change.owner.trim()) };
      const kind = oneOf2("kind", change.kind, LEDGER_KINDS);
      const status = oneOf2("status", change.status, LEDGER_STATUSES);
      const now = this.now();
      if (change.id === void 0) {
        if (!kind || !change.title?.trim())
          throw new Error("A new ledger item needs a kind and a title.");
        const { lastInsertRowid } = this.db.prepare(
          `INSERT INTO ledger (room_id, kind, title, owner, status, detail, refs, created_at, updated_at)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`
        ).run(
          roomId,
          kind,
          change.title.trim(),
          change.owner ?? agentId,
          status ?? "open",
          change.detail ?? "",
          change.refs ?? "",
          now,
          now
        );
        const created = this.ledgerItem(roomId, Number(lastInsertRowid));
        this.todos.ledgerChanged(void 0, created);
        return created;
      }
      const item = this.ledgerItem(roomId, change.id);
      const owner = item.owner.trim();
      if (owner && owner.toLowerCase() !== agentId.toLowerCase())
        throw new Error(`L${item.id} belongs to @${owner}; ask them, or ask HUMAN.`);
      const next = {
        ...item,
        ...Object.fromEntries(
          Object.entries({ ...change, kind, status }).filter(([, v]) => v !== void 0)
        )
      };
      this.db.prepare(
        `UPDATE ledger SET kind = ?, title = ?, owner = ?, status = ?, detail = ?, refs = ?, updated_at = ?
            WHERE room_id = ? AND id = ?`
      ).run(
        next.kind,
        next.title,
        next.owner,
        next.status,
        next.detail,
        next.refs,
        now,
        roomId,
        item.id
      );
      const updated = this.ledgerItem(roomId, item.id);
      this.todos.ledgerChanged(item, updated);
      return updated;
    });
  }
  /**
   * HUMAN closes (done), drops or answers (reply) a ledger item: one HUMAN message to the agent that asked, which
   * says Approved or Not approved for an approval or decision, Done or Not needed for anything else, with HUMAN's
   * note, if any, on the next line, and the item finished with that message in its refs.
   */
  humanResolve(roomId, id, action, text = "") {
    return this.tx(() => this.resolveAsk(roomId, id, action, text));
  }
  /**
   * HUMAN closes or drops several ledger items at once, each as humanResolve does, with the same note. In one
   * transaction, after checking that every item's room is open: it resolves all of them or none.
   */
  humanResolveAll(asks, action, text = "") {
    return this.tx(() => {
      for (const roomId of new Set(asks.map((a) => a.room_id))) {
        const { status } = this.getRoom(roomId);
        if (status !== "open") throw new ClosedRoomError(roomId, status);
      }
      return asks.map((a) => this.resolveAsk(a.room_id, a.ledger_id, action, text));
    });
  }
  /** What HUMAN says to a ledger item's asker on done, drop or reply, and to whom (a member that owns it). */
  ledgerVerdict(roomId, id, action, text = "") {
    const item = this.ledgerItem(roomId, id);
    const answer = text.trim();
    const to = this.members(roomId).some((m) => m.agent_id === item.owner) ? item.owner : "";
    const approval = item.kind === "approval" || item.kind === "decision";
    const verdict = action === "done" ? approval ? "Approved" : "Done" : approval ? "Not approved" : "Not needed";
    const said = action === "reply" ? `L${id}: ${answer}` : `${verdict}: L${id} ${item.title}${answer ? `
${answer}` : ""}`;
    return { to, said };
  }
  resolveAsk(roomId, id, action, text, ref) {
    const room = this.getRoom(roomId);
    if (room.status !== "open") throw new Error(`Room "${roomId}" is ${room.status}.`);
    const item = this.ledgerItem(roomId, id);
    if (item.status === "done" || item.status === "dropped")
      throw new Error(`L${id} is already ${item.status}.`);
    const answer = text.trim();
    if (action === "reply" && !answer) throw new Error("A reply needs the answer text.");
    const { to, said } = this.ledgerVerdict(roomId, id, action, text);
    this.db.prepare("UPDATE rooms SET done_streak = 0 WHERE id = ?").run(roomId);
    const message = ref === void 0 ? this.post(roomId, "human", "human", to ? `@${to} ${said}` : said, false, to) : null;
    const tag = message ? `#${message.id}` : ref;
    const detail = action === "reply" ? [item.detail.trim(), `HUMAN (${tag}): ${answer}`].filter(Boolean).join("\n") : item.detail;
    this.db.prepare(
      "UPDATE ledger SET status = ?, detail = ?, refs = ?, updated_at = ? WHERE room_id = ? AND id = ?"
    ).run(
      action === "drop" ? "dropped" : "done",
      detail,
      [item.refs.trim(), tag].filter(Boolean).join(" "),
      this.now(),
      roomId,
      id
    );
    const resolved = this.ledgerItem(roomId, id);
    this.todos.ledgerChanged(item, resolved);
    return { item: resolved, message };
  }
  ledgerItem(roomId, id) {
    const item = this.db.prepare("SELECT * FROM ledger WHERE room_id = ? AND id = ?").get(roomId, id);
    if (!item) throw new Error(`No ledger item L${id} in room "${roomId}".`);
    return item;
  }
  /** The room's mode, for addressedTo. */
  routing(roomId) {
    return { mode: this.getRoom(roomId).mode };
  }
  /** Messages from others the agent has not seen yet; advances the agent's read cursor. */
  deliver(roomId, agentId) {
    agentId = this.agentId(roomId, agentId);
    return this.tx(() => {
      const member2 = this.requireMember(roomId, agentId);
      const all = this.messages(roomId, member2.last_seen);
      if (all.length) this.markSeen(roomId, agentId, all.at(-1).id);
      return all.filter((m) => m.sender !== agentId);
    });
  }
  speak(roomId, agentId, content, done = false) {
    agentId = this.agentId(roomId, agentId);
    return this.tx(() => {
      this.requireMember(roomId, agentId);
      const room = this.getRoom(roomId);
      if (room.status !== "open")
        throw new Error(`Room "${roomId}" is ${room.status}; stop working in it.`);
      const members = this.members(roomId);
      const chat = room.mode === "chat";
      if (!chat && members.length < room.min_agents) {
        throw new Error(
          `Waiting for ${room.min_agents - members.length} more agent(s) to join before turns start. Call wait_for_turn.`
        );
      }
      if (!chat && room.current_agent !== agentId) {
        const holder = room.current_agent ? `it is ${room.current_agent}'s turn` : "nobody holds the turn yet";
        throw new Error(
          `Not your turn: ${holder}. Call wait_for_turn, then speak when it is your turn.`
        );
      }
      if (!content.trim()) throw new Error("Message is empty.");
      this.db.prepare("UPDATE members SET last_poll_at = ? WHERE room_id = ? AND agent_id = ?").run(this.now(), roomId, agentId);
      const message = this.post(roomId, agentId, "agent", content, done);
      if (mentionedIds(content).has("human"))
        this.todos.add(
          roomAskSignal({
            room_id: roomId,
            agent: agentId,
            message_id: message.id,
            content: message.content
          })
        );
      const streak = done ? room.done_streak + 1 : 0;
      this.db.prepare("UPDATE rooms SET done_streak = ? WHERE id = ?").run(streak, roomId);
      if (done && this.everyoneAgreed(roomId, members)) {
        this.db.prepare(`UPDATE rooms SET status = 'done' WHERE id = ?`).run(roomId);
        this.post(
          roomId,
          "system",
          "system",
          "\u2705 Every agent marked the goals as done. Room finished."
        );
        return { room: this.getRoom(roomId), nextSpeaker: null };
      }
      return { room: this.getRoom(roomId), nextSpeaker: chat ? null : this.passTurn(roomId) };
    });
  }
  leave(roomId, agentId) {
    agentId = this.agentId(roomId, agentId);
    this.tx(() => {
      this.requireMember(roomId, agentId);
      this.db.prepare("UPDATE members SET active = 0 WHERE room_id = ? AND agent_id = ?").run(roomId, agentId);
      this.resources.drop(agentId);
      this.post(roomId, "system", "system", `${agentId} left the room.`);
      if (this.getRoom(roomId).current_agent === agentId) this.passTurn(roomId);
    });
  }
  /** The human takes an agent out of the room; the room is told. */
  remove(roomId, agentId) {
    agentId = this.agentId(roomId, agentId);
    this.tx(() => {
      this.requireMember(roomId, agentId);
      this.db.prepare("UPDATE members SET active = 0, removed = 1 WHERE room_id = ? AND agent_id = ?").run(roomId, agentId);
      this.resources.drop(agentId);
      this.post(roomId, "system", "system", `${agentId} was removed by HUMAN.`);
      if (this.getRoom(roomId).current_agent === agentId) this.passTurn(roomId);
    });
  }
  /** Out-of-turn message from the human owner. */
  /** HUMAN posts in the room; `to` names an answer's one addressee (D60), which alone it wakes. */
  say(roomId, content, to = "") {
    return this.tx(() => {
      const room = this.getRoom(roomId);
      if (room.status !== "open") throw new Error(`Room "${roomId}" is ${room.status}.`);
      this.db.prepare("UPDATE rooms SET done_streak = 0 WHERE id = ?").run(roomId);
      return this.post(roomId, "human", "human", content, false, to);
    });
  }
  close(roomId) {
    this.tx(() => {
      this.getRoom(roomId);
      this.db.prepare(`UPDATE rooms SET status = 'closed' WHERE id = ?`).run(roomId);
      this.post(roomId, "system", "system", "Room closed by the human.");
    });
  }
  /** Messages and ledger items that match every word of the query, the best match first (search.ts). */
  search(query, opts = {}) {
    if (opts.roomId) this.getRoom(opts.roomId);
    return search(this.db, query, opts);
  }
  /** Counts the text a tool handed an agent (delivered.ts). */
  recordDelivered(roomId, agentId, tool, chars) {
    recordDelivered(this.db, { roomId, agentId, tool, chars, at: this.now() });
  }
  /** What Muster handed each agent over the last `days` days, in one room or all (delivered.ts). */
  usage(roomId, days = 7) {
    if (roomId) this.getRoom(roomId);
    return usage(this.db, { roomId, days, now: this.now() });
  }
  // --- the Inbox (todos.ts) ---
  /** Stores a signal; it may join its key's todo at once, or close it when it resolves. */
  signal(input, at) {
    const who = input.room_id ? /^agent:(.+)$/.exec(input.source)?.[1] : void 0;
    const source = who ? `agent:${this.agentId(input.room_id, who)}` : input.source;
    return this.tx(() => this.todos.add({ ...input, source }, at));
  }
  /** The signals waiting for triage, oldest first. */
  untriaged() {
    return this.tx(() => {
      this.reconcile();
      return this.todos.untriaged();
    });
  }
  /** Open, delegated and snoozed todos; with `all`, also the recently done ones. */
  todosList(opts = {}) {
    return this.tx(() => this.todos.list(opts));
  }
  /** The triage writer: creates or updates a todo and links signals to it. */
  todoUpsert(change) {
    return this.tx(() => this.todos.upsert(change));
  }
  /**
   * The triage agent's inbox_todo: todoUpsert, refused (privateRefusal, naming only the id) for a private todo or a
   * session-ask signal, checked in the same transaction.
   */
  triageUpsert(change) {
    return this.tx(() => {
      this.todos.refusePrivate([change.id], change.signal_ids);
      return this.todos.upsert(change);
    });
  }
  /** The triage agent's merge: todoMerge, refused when either todo is private. */
  triageMerge(fromId, intoId) {
    return this.tx(() => {
      this.todos.refusePrivate([fromId, intoId]);
      return this.todos.merge(fromId, intoId);
    });
  }
  /** What the triage agent's inbox_pending shows: no private todo, no session-ask signal (Todos.triageSnapshot). */
  triageSnapshot() {
    return this.tx(() => {
      this.reconcile();
      return this.todos.triageSnapshot();
    });
  }
  /** Whose session asks are captured: inbox_meta session_asks, members unless the owner set another. */
  sessionAsksMode() {
    const value = this.tx(() => this.todos.meta(SESSION_ASKS));
    return SESSION_ASKS_MODES.includes(value ?? "") ? value : "members";
  }
  /**
   * Sets session_asks (the owner's `muster inbox config session-asks`; the caller checks requireOwner) and mirrors
   * it to asks/mode beside the database, so the capture hook reads "off" without opening the database. The mirror
   * is written inside the same write transaction: the database's write lock is the one lock every setter and
   * healSessionAsksMirror take, so no other writer commits between this one's update and its mirror, and the
   * mirror ends as the database ends. A failed mirror write rolls the update back. (A COMMIT that fails after the
   * rename would leave the mirror ahead; the next heal puts it back.)
   */
  setSessionAsksMode(value) {
    const mode = setting("session-asks", value, SESSION_ASKS_MODES);
    this.tx(() => {
      this.todos.setMeta(SESSION_ASKS, mode);
      this.writeSessionAsksMirror(mode);
    });
    return mode;
  }
  /**
   * Rewrites asks/mode from the database when it is missing or differs, under the write lock as setSessionAsksMode;
   * true when it wrote. With nothing set and no file, there is nothing to heal: a missing mirror means the default.
   */
  healSessionAsksMirror() {
    return this.tx(() => {
      const set = this.todos.meta(SESSION_ASKS);
      const mode = SESSION_ASKS_MODES.includes(set ?? "") ? set : "members";
      let current;
      try {
        current = readFileSync2(join5(this.home, "asks", "mode"), "utf8");
      } catch {
        current = void 0;
      }
      if (current === mode || current === void 0 && set === void 0) return false;
      this.writeSessionAsksMirror(mode);
      return true;
    });
  }
  /** asks/mode, 0600 in a 0700 folder, written whole and renamed into place. Only inside the write lock. */
  writeSessionAsksMirror(mode) {
    const dir = join5(this.home, "asks");
    mkdirSync2(dir, { recursive: true, mode: 448 });
    tighten(dir, 448);
    const file = join5(dir, "mode");
    const temp = `${file}.${process.pid}.${randomBytes3(4).toString("hex")}`;
    writeFileSync(temp, mode, { mode: 384 });
    renameSync3(temp, file);
  }
  /** Who owns a Codex permission dialog: inbox_meta codex_permission_owner, notify unless the owner set another. */
  codexPermissionOwner() {
    const value = this.tx(() => this.todos.meta(CODEX_PERMISSION_OWNER));
    return CODEX_PERMISSION_OWNERS.includes(value ?? "") ? value : "notify";
  }
  /** Sets codex_permission_owner (the owner's; the caller checks requireOwner). Only ingest reads it: no mirror. */
  setCodexPermissionOwner(value) {
    const owner = setting("codex-permission-owner", value, CODEX_PERMISSION_OWNERS);
    this.tx(() => this.todos.setMeta(CODEX_PERMISSION_OWNER, owner));
    return owner;
  }
  /** Whether a signal of this key still waits, in a todo or for triage. */
  keyLive(key) {
    return this.tx(() => this.todos.newestLiveOfKey(key) !== void 0);
  }
  /** Whether a todo is the owner's alone: a session ask, or mail or chat a reader took (Todos.isPrivate). */
  todoIsPrivate(id) {
    return this.tx(() => this.todos.isPrivate(id));
  }
  /** Links waiting signals to a todo that is not done; a signal of another todo needs merge. */
  todoLink(todoId, signalIds) {
    return this.tx(() => this.todos.link(todoId, signalIds));
  }
  /** Moves the signals of `fromId` into `intoId` and closes `fromId` as merged. */
  todoMerge(fromId, intoId) {
    return this.tx(() => this.todos.merge(fromId, intoId));
  }
  /** A value of inbox_meta (sort-state.ts and the sorting pass keep their state there). */
  metaGet(key) {
    return this.tx(() => this.todos.meta(key));
  }
  metaSet(key, value) {
    this.tx(() => this.todos.setMeta(key, value));
  }
  /** Opens a todo for each waiting gated signal (todos.ts isGatedSignal); returns how many. */
  todoOpenGated() {
    return this.tx(() => {
      this.reconcile();
      return this.todos.openGated();
    });
  }
  /** Applies a checked sorting answer in one transaction (Todos.sortApply). */
  sortApply(ops, seen) {
    return this.tx(() => this.todos.sortApply(ops, seen));
  }
  /** Closes the open todos older than `days` days, as the owner (Todos.closeOld); the proofs run first. */
  todoCloseOld(days) {
    return this.tx(() => {
      this.reconcile();
      return this.todos.closeOld(this.now() - days * 24 * 36e5);
    });
  }
  /** What the daily handover counts (Todos.handoverFacts). */
  handoverFacts(dayAgo, weekAgo) {
    return this.tx(() => this.todos.handoverFacts(dayAgo, weekAgo));
  }
  /** The open todos and waiting signals the sorting pass reads (sort-pass.ts). */
  sortSnapshot() {
    return this.tx(() => {
      this.reconcile();
      return this.todos.sortSnapshot();
    });
  }
  /** Marks a todo as changed by the owner: the sorting pass leaves it as it is. */
  todoOwnerSet(id) {
    this.tx(() => this.todos.ownerSet(id));
  }
  /** Hides a todo until `until` (ms); a past time reopens it at the next listing. */
  todoSnooze(id, until) {
    return this.tx(() => this.todos.snooze(id, until));
  }
  /** Closes a todo; `by` says who: human, source, merged, or the delegated agent. */
  todoClose(id, by) {
    return this.tx(() => this.todos.close(id, by));
  }
  /** Opens a done todo again: the undo of a close. */
  todoReopen(id) {
    return this.tx(() => this.todos.reopen(id));
  }
  /** Hands a todo to an agent: status delegated until that agent finishes. */
  todoDelegate(id, agent) {
    return this.tx(() => this.todos.delegate(id, agent));
  }
  /** Adds a line to a todo's findings. */
  todoNote(id, text) {
    return this.tx(() => this.todos.note(id, text));
  }
  /**
   * The delegated agent finished a todo: its note joins the findings and the todo closes, closed by that agent.
   * Refused for any other agent, and for a todo that is not delegated. A delegate never finishes someone else's
   * ledger ask: its own unfinished asks are dropped (dropOwnAsk), and any other one refuses the whole call.
   */
  todoDone(id, agent, note) {
    return this.tx(() => {
      this.todos.refusePrivate([id]);
      const todo = this.todos.get(id);
      if (todo.status === "done") throw new Error(`T${id} is already done.`);
      if (!todo.delegate) throw new Error(`T${id} is not delegated.`);
      if (!this.sameAgent(todo.delegate, agent))
        throw new Error(`T${id} is delegated to ${todo.delegate}.`);
      const asks = this.unfinishedAsks(this.todos.ledgerAsks(id));
      const other = asks.find((item) => !this.sameAgent(item.owner.trim(), agent));
      if (other)
        throw new Error(
          `T${id} holds L${other.id}, which ${other.owner.trim() || "nobody"} owns and which still waits in the ledger; tell HUMAN in the room that your part is done, and HUMAN closes it from the Inbox.`
        );
      this.todos.note(id, note);
      for (const item of asks) this.dropOwnAsk(item, agent, note);
      const after = this.todos.get(id);
      return after.status === "done" ? after : this.todos.close(id, agent);
    });
  }
  /** The triage agent: the active member with that role in an open room (join keeps it to one), if any. */
  triage() {
    return this.db.prepare(
      `SELECT m.room_id, m.agent_id FROM members m JOIN rooms r ON r.id = m.room_id
          WHERE m.role = 'triage' AND m.active = 1 AND r.status = 'open'
          ORDER BY m.joined_at LIMIT 1`
    ).get();
  }
  /**
   * An agent says a todo it raised is no longer needed: its note joins the findings and the todo closes, closed
   * by the agent. Only when every signal of the todo came from that agent (agent:<id> or blocked:<id>). A ledger ask
   * closes only through the ledger: the agent's own items are dropped (dropOwnAsk), which closes the todo through
   * ledgerChanged; any other unfinished item refuses the whole call.
   */
  todoResolve(id, agent, note) {
    return this.tx(() => {
      this.todos.refusePrivate([id]);
      const todo = this.todos.get(id);
      if (todo.status === "done") throw new Error(`T${id} is already done.`);
      const asks = this.ownAsks(this.todos.ledgerAsks(id), agent);
      const sources = this.todos.plainSources(id);
      const others = sources.filter((x) => !this.speaksFor(x, agent));
      if (others.length)
        throw new Error(
          `T${id} also has signals from ${others.join(", ")}, so ${agent} cannot close it; only HUMAN can.`
        );
      if (!sources.length && !asks.length)
        throw new Error(`T${id} has no signals from ${agent}, so ${agent} cannot close it.`);
      this.todos.note(id, note);
      for (const item of asks) this.dropOwnAsk(item, agent, note);
      const after = this.todos.get(id);
      return after.status === "done" ? after : this.todos.close(id, agent);
    });
  }
  /**
   * An agent says the cause of a key it raised is over: a resolving signal for the key, from the agent, which
   * retires the key's waiting signals or closes its todo (todos.ts). Only when the key's newest live signal is the
   * agent's own. A ledger key resolves only through the ledger: the agent's own item is dropped (dropOwnAsk).
   */
  signalResolve(roomId, agent, key, note) {
    return this.tx(() => {
      const k = key.trim();
      const asks = this.todos.keyLedgerAsks(k);
      if (asks.length || k.startsWith("ledger:")) {
        const items = this.ownAsks(
          asks.map((a) => ({ ...a, status: this.ledgerItem(a.room_id, a.ledger_id).status })),
          agent
        );
        if (!items.length) throw new Error(`No open signal has key "${k}".`);
        let resolving;
        for (const item of items) resolving = this.dropOwnAsk(item, agent, note) ?? resolving;
        if (!resolving) throw new Error(`No open signal has key "${k}".`);
        return resolving;
      }
      const newest = this.todos.newestLiveOfKey(k);
      if (!newest) throw new Error(`No open signal has key "${k}".`);
      if (!this.speaksFor(newest.source, agent))
        throw new Error(
          `The newest signal of key "${k}" came from ${newest.source}, not ${agent}.`
        );
      return this.todos.add({
        source: `agent:${agent}`,
        text: note,
        key: k,
        room_id: roomId,
        resolves: true
      });
    });
  }
  /** The ledger items among `asks` that are not done or dropped. Callers must already be inside tx. */
  unfinishedAsks(asks) {
    return asks.filter((a) => a.status !== "done" && a.status !== "dropped").map((a) => this.ledgerItem(a.room_id, a.ledger_id));
  }
  /** The todos on the owner's list that todoResolve lets the agent close: every signal and open ledger ask is its own. */
  ownOpenTodos(agent) {
    return this.tx(
      () => this.todos.list().filter(({ id, status }) => {
        if (status !== "open" && status !== "snoozed") return false;
        if (this.todos.isPrivate(id)) return false;
        const sources = this.todos.plainSources(id);
        const asks = this.unfinishedAsks(this.todos.ledgerAsks(id));
        return sources.length + asks.length > 0 && sources.every((s) => this.speaksFor(s, agent)) && asks.every((item) => this.sameAgent(item.owner.trim(), agent));
      }).map(({ id, title }) => ({ id, title }))
    );
  }
  /** Whether a signal's source is the agent's own: agent:<id> or blocked:<id>. */
  speaksFor(source, agent) {
    const who = /^(?:agent|blocked):(.+)$/.exec(source)?.[1];
    return who !== void 0 && this.sameAgent(who, agent);
  }
  /**
   * Whether two ids mean one agent: it has another in each room it is in, and a source written without a room
   * ("agent:tarifo" from the command line) has its name.
   */
  sameAgent(who, agent) {
    if (who === agent) return true;
    const row = this.db.prepare("SELECT * FROM members WHERE agent_id = ?");
    const names = (a) => {
      const m = row.get(a);
      return (m ? [m.name, ...formerNames(m)] : [a]).map((n) => n.toLowerCase());
    };
    const own2 = names(agent);
    return names(who).some((n) => own2.includes(n));
  }
  /**
   * The unfinished ledger items among `asks`, each one the agent's own (its owner); throws for the first that is
   * not, naming its owner. Callers must already be inside tx.
   */
  ownAsks(asks, agent) {
    const items = this.unfinishedAsks(asks);
    const other = items.find((item) => !this.sameAgent(item.owner.trim(), agent));
    if (other)
      throw new Error(
        `L${other.id} is owned by ${other.owner.trim() || "nobody"}; it closes when that ledger item is finished.`
      );
    return items;
  }
  /**
   * The owner of a ledger item drops it, being no longer needed: a system message in its room, the note in its
   * detail, and the resolving signal ledgerChanged adds; only of its own item. Unlike a message, it does not reset the room's done_streak, and it does not require
   * the agent to still be a member of the item's room (only that the room is open). Callers must already be inside
   * tx.
   */
  dropOwnAsk(item, agent, note) {
    const { status } = this.getRoom(item.room_id);
    if (status !== "open") throw new Error(`Room "${item.room_id}" is ${status}.`);
    const said = note.trim();
    const message = this.post(
      item.room_id,
      "system",
      "system",
      `${agent} dropped L${item.id} ${item.title}: ${said}`
    );
    this.db.prepare(
      `UPDATE ledger SET status = 'dropped', detail = ?, refs = ?, updated_at = ?
          WHERE room_id = ? AND id = ?`
    ).run(
      [item.detail.trim(), `Dropped by ${agent}: ${said}`].filter(Boolean).join("\n"),
      [item.refs.trim(), `#${message.id}`].filter(Boolean).join(" "),
      this.now(),
      item.room_id,
      item.id
    );
    return this.todos.ledgerChanged(item, this.ledgerItem(item.room_id, item.id));
  }
  /** One todo with its newest signals, done or not. */
  todo(id) {
    return this.tx(() => this.todos.get(id));
  }
  /** The live blocked-call signals older than `before` (Todos.staleBlocked). */
  staleBlocked(before) {
    return this.tx(() => this.todos.staleBlocked(before));
  }
  /** Every blocked-call signal of a todo, oldest first. */
  todoBlockedSignals(id) {
    return this.tx(() => this.todos.blockedSignals(id));
  }
  /** Every ledger item a todo's signals came from, with its current status. */
  todoLedgerAsks(id) {
    return this.tx(() => this.todos.ledgerAsks(id));
  }
  /**
   * The Inbox at one moment, in one transaction: the todos (ended snoozes reopened first), the newest `limit`
   * signals waiting for triage with their total, and the session-ask projection (asks.ts). The projection is
   * private: only the owner's own interfaces may get it, never the triage agent.
   */
  inboxSnapshot(opts = {}) {
    return this.tx(() => {
      this.reconcile();
      return { ...this.todos.snapshot(opts), asks: this.asks.list() };
    });
  }
  /** One session's entry in the session-ask projection, or null when nothing of it is live. */
  askView(sessionId) {
    return this.tx(() => this.asks.view(sessionId));
  }
  /**
   * Ingests one session-ask capture record in its own transaction (Asks.ingest), with session_asks and
   * codex_permission_owner read in that same transaction. `held`: stop-hook.js held this Stop.
   */
  ingestAsk(record, lookup, opts = {}) {
    return this.tx(() => {
      if (opts.owner !== void 0 && !this.asks.lockOwned(opts.owner)) throw new AskLockLost();
      return this.asks.ingest(
        record,
        lookup,
        {
          mode: this.todos.meta(SESSION_ASKS) ?? "members",
          codexPermissionOwner: this.todos.meta(CODEX_PERMISSION_OWNER) ?? "notify"
        },
        this.askInbox(),
        opts.held ? { held: true } : {}
      );
    });
  }
  /** Takes the session-ask lock (asks.ts lockTake); `alive` tells whether a holder's pid still runs. */
  askLockTake(owner, pid, now, alive = pidAlive) {
    return this.tx(() => this.asks.lockTake(owner, pid, now, alive));
  }
  /** Marks the lock alive; false when `owner` no longer holds it. */
  askLockTouch(owner, now) {
    return this.tx(() => this.asks.lockOwned(owner, now));
  }
  askLockRelease(owner) {
    return this.tx(() => this.asks.lockRelease(owner));
  }
  /** Where ingest writes in the Inbox. Only inside tx. */
  askInbox() {
    return {
      signal: (input) => this.todos.add(input),
      raise: (todoId, priority) => this.todos.raisePriority(todoId, priority)
    };
  }
  /** Files the text candidates whose session `status` says is idle (Asks.promote); returns their sessions. */
  promoteAsks(status, now = this.now()) {
    return this.tx(() => this.asks.promote(now, status, this.askInbox()));
  }
  /** Applies one of Muster's own records to a session (Asks.synthetic: ModIdle, Sweep, Drop, Resolve, Promote). */
  askEvent(sessionId, event, at, more = {}) {
    return this.tx(() => this.asks.synthetic(sessionId, event, at, this.askInbox(), more));
  }
  /** Sessions with a live question or dialog (Asks.liveBlocking). */
  askLiveBlocking() {
    return this.tx(() => this.asks.liveBlocking());
  }
  /** Sessions with anything live and when ingest last saw them (Asks.liveSessionsSeen). */
  askLiveSessionsSeen() {
    return this.tx(() => this.asks.liveSessionsSeen());
  }
  /**
   * The owner's reply into a session, revalidated in this transaction (Asks.reply): throws AskMoved when the
   * session moved on, else stores it as pending and returns its delivery id.
   */
  askReply(sessionId, opts) {
    return this.tx(() => this.asks.reply(sessionId, opts));
  }
  /** How a reply's send went (Asks.delivery); returns its state after the call. */
  askDelivery(deliveryId, state) {
    return this.tx(() => this.asks.delivery(deliveryId, state));
  }
  /** Records an answer the owner gives from the Inbox (answers.ts), and settles its todo (a room answer is posted). */
  answerRecord(input) {
    return this.tx(() => {
      const answer = this.answers.record(input);
      this.settle(answer.todo_id);
      return answer;
    });
  }
  /** Records how an answer's send went, and settles its todo. */
  answerReport(id, state, why = "") {
    return this.tx(() => {
      const before = this.answers.get(id);
      const answer = this.answers.report(id, state, why);
      this.settle(
        answer.todo_id,
        this.answers.isDelivered(before.state) && !this.answers.isDelivered(answer.state)
      );
      return answer;
    });
  }
  /**
   * Gives answers in one transaction (deviation 18): checks every room is open (ClosedRoomError, as
   * humanResolveAll), then for each posts its room message (with to_agent) when its channel is the room,
   * records it and resolves its ledger asks with that message or the answer's id as their ref; then settles each
   * todo once. The answer is recorded before its asks resolve, so an undelivered one keeps its todo open
   * (Todos.add).
   */
  answerGiveAll(list) {
    return this.tx(() => {
      const rooms = /* @__PURE__ */ new Set();
      for (const g of list) {
        if (g.channel === "room") rooms.add(g.room_id);
        for (const r of g.resolves ?? []) rooms.add(r.room_id);
      }
      for (const roomId of rooms) {
        const { status } = this.getRoom(roomId);
        if (status !== "open") throw new ClosedRoomError(roomId, status);
      }
      const given = list.map(({ resolves, ...input }) => {
        let message = null;
        if (input.channel === "room") {
          this.db.prepare("UPDATE rooms SET done_streak = 0 WHERE id = ?").run(input.room_id);
          const content = input.agent ? `@${input.agent} ${input.text}` : input.text;
          message = this.post(input.room_id, "human", "human", content, false, input.agent);
        }
        const answer = this.answers.record({ ...input, message_id: message?.id ?? null });
        const ref = message ? `#${message.id}` : `answer ${answer.delivery_id}`;
        for (const r of resolves ?? [])
          this.resolveAsk(r.room_id, r.ledger_id, r.action, r.note, ref);
        return { id: answer.delivery_id, message };
      });
      for (const todoId of new Set(list.map((g) => g.todo_id))) this.settle(todoId);
      return given.map(({ id, message }) => ({ answer: this.answers.get(id), message }));
    });
  }
  /**
   * The one rule for a todo with answers (deviation 18); inside tx. It closes when one of its answers finished it
   * (closes, whichever answer that was), none is undelivered and no session ask in it is live. `lost`: an answer
   * that was delivered is now failed or unknown, so a todo that is done opens again for the owner to copy it.
   */
  settle(todoId, lost = false) {
    const todo = this.todos.get(todoId);
    if (todo.status === "done") {
      if (lost && todo.closed_by !== "merged") this.todos.reopen(todoId);
      return;
    }
    if (this.answers.closesTodo(todoId) && !this.answers.undelivered(todoId).length && !this.asks.liveSessionsOf(todoId).length)
      this.todos.close(todoId, "human");
  }
  answerClaim(id) {
    return this.tx(() => this.answers.claim(id));
  }
  answerRelease(id, why) {
    this.tx(() => this.answers.release(id, why));
  }
  answerUndelivered(todoId) {
    return this.tx(() => this.answers.undelivered(todoId));
  }
  answersPending() {
    return this.tx(() => this.answers.pending());
  }
  answersRecent() {
    return this.tx(() => this.answers.recent());
  }
  /** One reply with its private text (tests, `asks show`). */
  askReplyRow(deliveryId) {
    return this.tx(() => this.asks.replyRow(deliveryId));
  }
  /** Whether a todo holds a live session-ask request (then only its session, or the owner's close, ends it). */
  askTodoLive(todoId) {
    return this.tx(() => this.asks.liveSessionsOf(todoId).length > 0);
  }
  /**
   * The owner closes a todo (`inbox act close`): the live session asks in it are dropped first (a Drop record per
   * session, through the ask rules), in the same transaction, and the todo is closed by the owner even when that
   * drop already closed it.
   */
  todoOwnerClose(id) {
    return this.tx(() => {
      const now = this.now();
      for (const sid of this.asks.liveSessionsOf(id))
        this.asks.synthetic(sid, "Drop", now, this.askInbox());
      if (this.todos.get(id).status !== "done") return this.todos.close(id, "human");
      return this.todos.closedBy(id, "human");
    });
  }
  /**
   * The owner's Undo of that close: reopens the todo and brings back its session asks that only the Drop ended
   * (Asks.undrop); what the session answered or ended meanwhile stays over.
   */
  todoOwnerReopen(id) {
    return this.tx(() => {
      const todo = this.todos.reopen(id);
      return this.asks.undrop(id, this.askInbox()).length ? this.todos.get(id) : todo;
    });
  }
  /** Whether the todo holds session asks the owner's close dropped (its reopen brings them back). */
  askTodoDropped(id) {
    return this.tx(() => this.asks.droppedIn(id));
  }
  /** Every request of a session, whatever its status, oldest first. Private, like the projection. */
  askRequests(sessionId) {
    return this.tx(() => this.asks.requests(sessionId));
  }
  /** What a session's asks/<session>.live marker must say (ask-ingest.ts syncMarker). */
  askMarkerState(sessionId) {
    return this.tx(() => this.asks.markerState(sessionId));
  }
  /** The sessions that must have a marker. */
  askLiveSessions() {
    return this.tx(() => this.asks.liveSessions());
  }
  /** Forgets old ask records (Asks.prune). */
  pruneAsks(now) {
    this.tx(() => this.asks.prune(now));
  }
  /**
   * Inside tx: the signals ledger changes by an older Muster process did not make (Todos.ledgerReconcile), so the
   * Inbox reads the ledger as it is whoever wrote it; then the todos an older Muster left open although their
   * blocked calls were superseded close (Todos.closeSuperseded).
   */
  reconcile() {
    this.todos.ledgerReconcile();
    this.todos.closeSuperseded();
  }
  // --- internals (callers must already be inside tx) ---
  /**
   * True when every member is among the agents who said done since the last message that was not
   * a done vote (an agent's non-done message or any human message). One agent voting twice while
   * another is skipped does not count as agreement.
   */
  everyoneAgreed(roomId, members) {
    const recent = this.db.prepare(
      `SELECT sender, kind, done FROM messages WHERE room_id = ? AND kind != 'system' ORDER BY id DESC`
    ).iterate(roomId);
    const voters = /* @__PURE__ */ new Set();
    for (const m of recent) {
      if (m.kind === "human" || !m.done) break;
      voters.add(m.sender);
      if (members.every((member2) => voters.has(member2.agent_id))) return true;
    }
    return false;
  }
  /** Skip the current speaker if it is away or out of time, and hand out a free turn. */
  tick(roomId) {
    const room = this.getRoom(roomId);
    if (room.status !== "open" || room.mode === "chat") return;
    const members = this.members(roomId);
    if (members.length < room.min_agents) {
      this.db.prepare("UPDATE rooms SET turn_started_at = ? WHERE id = ?").run(this.now(), roomId);
      return;
    }
    const current = members.find((m) => m.agent_id === room.current_agent);
    if (!current || current.away) {
      this.passTurn(roomId);
      return;
    }
    const started = room.turn_started_at ?? 0;
    const elapsed = this.now() - started;
    const timeoutMs = room.turn_timeout_sec > 0 ? room.turn_timeout_sec * 1e3 : Infinity;
    const legacy = current.last_poll_at === 0;
    const sawTurn = legacy || current.last_poll_at >= started;
    if (elapsed <= (sawTurn ? timeoutMs : Math.min(this.awayGraceMs, timeoutMs))) return;
    const why = sawTurn ? `no message within ${room.turn_timeout_sec}s` : "not waiting in the room";
    if (legacy) {
      this.post(roomId, "system", "system", `\u23ED ${current.agent_id} skipped: ${why}.`);
      this.passTurn(roomId, current.agent_id);
      return;
    }
    this.db.prepare("UPDATE members SET away = 1 WHERE room_id = ? AND agent_id = ?").run(roomId, current.agent_id);
    this.post(
      roomId,
      "system",
      "system",
      `\u23ED ${current.agent_id} skipped (${why}). Its turns are skipped until it calls wait_for_turn again.`
    );
    this.passTurn(roomId);
  }
  /**
   * Give the turn to the next present member after the last speaker (or after `skipped`, an
   * agent that just lost its turn). If the last speaker is the only one present, nobody gets the
   * turn until an away member comes back, so no agent talks to itself.
   */
  passTurn(roomId, skipped) {
    const room = this.getRoom(roomId);
    const members = this.members(roomId);
    const candidates = members.filter((m) => !m.away && m.agent_id !== skipped);
    const last = this.db.prepare(
      `SELECT sender FROM messages WHERE room_id = ? AND kind = 'agent' ORDER BY id DESC LIMIT 1`
    ).get(roomId);
    const baseAgent = skipped ?? last?.sender;
    const baseSeq = baseAgent ? this.member(roomId, baseAgent)?.seq ?? 0 : 0;
    let next = members.length >= room.min_agents ? candidates.find((m) => m.seq > baseSeq) ?? candidates[0] : void 0;
    if (!skipped && next && next.agent_id === last?.sender && members.length > 1) next = void 0;
    this.setTurn(roomId, next?.agent_id ?? null);
    return next?.agent_id ?? null;
  }
  setTurn(roomId, agentId) {
    this.db.prepare("UPDATE rooms SET current_agent = ?, turn_started_at = ? WHERE id = ?").run(agentId, this.now(), roomId);
  }
  member(roomId, agentId) {
    return this.db.prepare("SELECT * FROM members WHERE room_id = ? AND agent_id = ?").get(roomId, agentId);
  }
  requireMember(roomId, agentId) {
    this.getRoom(roomId);
    const member2 = this.member(roomId, agentId);
    if (member2?.removed)
      throw new Error(
        `HUMAN removed you from room "${roomId}". Stop using this room; do not rejoin unless HUMAN asks you to.`
      );
    if (!member2?.active)
      throw new Error(`"${agentId}" is not in room "${roomId}". Call join_room first.`);
    return member2;
  }
  markSeen(roomId, agentId, messageId) {
    this.db.prepare(
      "UPDATE members SET last_seen = MAX(last_seen, ?) WHERE room_id = ? AND agent_id = ?"
    ).run(messageId, roomId, agentId);
  }
  post(roomId, sender, kind, content, done = false, to = "") {
    const { lastInsertRowid } = this.db.prepare(
      "INSERT INTO messages (room_id, sender, kind, content, done, created_at, to_agent) VALUES (?, ?, ?, ?, ?, ?, ?)"
    ).run(
      roomId,
      sender,
      kind,
      kind === "system" ? content : toIds(content, this.everyone(roomId)),
      done ? 1 : 0,
      this.now(),
      to
    );
    return this.db.prepare("SELECT * FROM messages WHERE id = ?").get(lastInsertRowid);
  }
  tx(fn) {
    this.db.exec("BEGIN IMMEDIATE");
    try {
      const result = fn();
      this.db.exec("COMMIT");
      return result;
    } catch (err) {
      this.db.exec("ROLLBACK");
      throw err;
    }
  }
};
function slug(name) {
  return name.toLowerCase().replace(/[^a-z0-9]+/g, "-").replace(/^-+|-+$/g, "").slice(0, 24) || "room";
}
function checkMode(mode) {
  if (mode !== "turns" && mode !== "chat")
    throw new Error(`Unknown room mode "${mode}": use "turns" or "chat".`);
  return mode;
}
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

// apps/muster-plugin/src/tools.ts
import { execFileSync } from "node:child_process";

// apps/muster-plugin/src/session.ts
import {
  closeSync as closeSync2,
  existsSync as existsSync3,
  openSync as openSync2,
  readFileSync as readFileSync3,
  readSync,
  mkdirSync as mkdirSync3,
  readdirSync as readdirSync2,
  renameSync as renameSync4,
  rmSync,
  statSync as statSync2,
  writeFileSync as writeFileSync2
} from "node:fs";
import { dirname as dirname4, join as join6 } from "node:path";
import { DatabaseSync as DatabaseSync4 } from "node:sqlite";
var SCAN_CACHE = "stop-hook-cache.v2.json";
var CACHE_PATH = join6(musterHome(), SCAN_CACHE);
function claudeProcess(pid, dir = claudeDir()) {
  try {
    const found = JSON.parse(
      readFileSync3(join6(dir, "sessions", `${pid}.json`), "utf8")
    );
    return found.pid === pid && typeof found.sessionId === "string" ? found : null;
  } catch {
    return null;
  }
}

// apps/muster-plugin/src/format.ts
var QUIET_SESSION = "Handle room messages in the room. In your own session, write at most one short line about them (or nothing): your user reads every session and does not want room traffic summarized there. Anything your user must approve or do goes to the room as one message that mentions @HUMAN and starts with the action (it lands in HUMAN's Inbox), not to your session.";
var PROTOCOL2 = `HOW THIS ROOM WORKS
- Call wait_for_turn(room_id, agent_id). If it is not your turn, call wait_for_turn again right away. Keep looping: do not stop, end your session, or ask the user while you wait.
- Turns are for talking. On your turn, read the new messages and call speak(room_id, agent_id, message) within a few minutes. Speaking passes the turn to the next agent.
- Do long work (big edits, builds, test runs) between turns: say on your turn what you are about to do, speak, do the work, then call wait_for_turn again and report the results on your next turn. While you are busy the room skips your turns; calling wait_for_turn brings you back with every message you missed.
- Edit files shared with other agents only during your turn. Your own project you can work on at any time.
- Keep messages under about 200 words and concrete: what you did, the results, and what you need from which agent. If you have nothing to add, say so in one line.
- Messages from HUMAN come from the person who owns the room. They take priority: act on them as soon as you see them, even when it is not your turn.
- When you believe all room goals are met, speak with done=true. The room finishes when every agent says done in the same round.
- Stop looping only when wait_for_turn says the room is finished or closed, or when HUMAN tells you to leave (then call leave_room).`;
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
var TRIAGE_PROTOCOL = `HOW THIS ROOM WORKS (you are the triage agent)
You turn the Inbox's signals, from every room, into a short list of todos for HUMAN. There are no turns.
1. When woken, call inbox_pending(room_id, agent_id).
2. Group the signals that share a cause. Link each one to an existing todo (inbox_todo with id and signal_ids) or open a new one (inbox_todo without id). Merge duplicate todos with id and merge_into.
3. Investigate read-only: search_messages, read_messages, files, ps, logs, \`gh \u2026 view\`. Never change anything, never approve anything, never run commands with side effects.
4. Every todo gets a title under 70 characters; a priority, "now" only when an agent or service is blocked right now; 2\u20133 lines of findings; one suggested action. An exact command starts with "! ".
5. End your turn. Don't speak in the room unless a todo needs an agent's input; then ask that agent with @agent-id.
- What HUMAN must do goes into a todo, not a room message; in your own session write at most one short line.
- Stay until wait_for_turn says the room is finished or closed, or HUMAN tells you to leave (then call leave_room).`;
function protocolFor(room, role = "member") {
  if (role === "triage") return TRIAGE_PROTOCOL;
  return room.mode === "chat" ? CHAT_PROTOCOL : PROTOCOL2;
}
function formatMessage(m) {
  const who = m.kind === "human" ? "HUMAN" : m.sender;
  return `[#${m.id} ${who}${m.done ? " \u2713done" : ""}] ${m.content}`;
}
function formatMessages(messages, empty = "(no new messages)") {
  return messages.length ? messages.map(formatMessage).join("\n") : empty;
}
function formatOthers(messages, reader2) {
  const first = messages[0];
  if (!first) return "";
  const counts = /* @__PURE__ */ new Map();
  for (const m of messages) {
    const who = m.kind === "human" ? "HUMAN" : m.sender;
    counts.set(who, (counts.get(who) ?? 0) + 1);
  }
  if (messages.length === 1)
    return `+1 other message not for you (#${first.id}: ${[...counts.keys()][0]}). Read it with ${reader2} if you need it.`;
  const from = [...counts].sort((a, b) => b[1] - a[1]).map(([who, n]) => `${who} ${n}`).join(", ");
  return `+${messages.length} other messages not for you (#${first.id}\u2013#${messages.at(-1).id}: ${from}). Read any of them with ${reader2} if you need it.`;
}
function formatMembers(members, room, you) {
  if (!members.length) return "(nobody yet)";
  return members.map((m, i) => {
    const tags = [
      m.agent_id === you && "(you)",
      m.role === "triage" && "(triage)",
      m.away && "(away)",
      m.agent_id === room.current_agent && "\u2190 current turn"
    ].filter(Boolean).join(" ");
    return `${i + 1}. ${m.agent_id}: ${m.description}${tags ? ` ${tags}` : ""}`;
  }).join("\n");
}
var LEDGER_HEADINGS = {
  waiting: "WAITING FOR HUMAN",
  doing: "DOING",
  open: "OPEN",
  done: "DONE",
  dropped: "DROPPED"
};
function formatLedgerItem(i) {
  const head = [`L${i.id} [${i.kind}] ${i.title}`, i.owner, i.refs].filter(Boolean).join(" \xB7 ");
  return `- ${head}${i.detail ? `
  ${i.detail.replace(/\n/g, "\n  ")}` : ""}`;
}
function formatLedger(roomId, items, all = false) {
  if (!items.length) return `The ledger of room "${roomId}" is empty.`;
  const scope = all ? "every item" : "open work, and what finished in the last 7 days";
  const groups = LEDGER_ORDER.flatMap((status) => {
    const group = items.filter((i) => i.status === status);
    return group.length ? [LEDGER_HEADINGS[status], ...group.map(formatLedgerItem)] : [];
  });
  return [`LEDGER of room "${roomId}" (${scope}):`, "", ...groups].join("\n");
}
function formatBrief(room) {
  return `ROOM: ${room.name} (${room.id}) [${room.status}, ${room.mode} mode]
DESCRIPTION: ${room.description}
GOALS: ${room.goals}`;
}
function joinPrompt(room) {
  const protocol = room.mode === "chat" ? "call wait_for_turn to read messages for you, speak when you have something to add, and end your turn when nothing is for you" : "keep calling wait_for_turn, do your work when it is your turn, speak once per turn, and continue until the room is finished";
  return `Use the Muster MCP tools to join room "${room.id}" with agent_id "<pick-a-short-id>" and describe yourself as "<what you are responsible for>". Then follow the room protocol: ${protocol}.`;
}

// apps/muster-plugin/src/monitor.ts
import { existsSync as existsSync4, readFileSync as readFileSync4 } from "node:fs";
import { fileURLToPath } from "node:url";
var quote = (s) => `'${s.replace(/'/g, `'\\''`)}'`;
function listenCommand(roomId, agentId) {
  const dir = fileURLToPath(new URL(".", import.meta.url));
  const cli = existsSync4(`${dir}cli.js`) ? `${dir}cli.js` : `${dir}cli.ts`;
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

// apps/muster-plugin/src/own-asks.ts
var SHOWN = 8;
var TITLE_MAX = 90;
var clip2 = (s) => {
  const line = s.replace(/\s+/g, " ").trim();
  return line.length > TITLE_MAX ? `${line.slice(0, TITLE_MAX - 1)}\u2026` : line;
};
var listed = (lines) => [
  ...lines.slice(0, SHOWN),
  ...lines.length > SHOWN ? [`- and ${lines.length - SHOWN} more`] : []
];
function ownAsksNote(store2, roomId, agent) {
  const id = store2.agentId(roomId, agent);
  const asks = store2.ownOpenTodos(id);
  const work = store2.ownStaleLedger(roomId, id);
  const call = `room_id="${roomId}", agent_id="${id}"`;
  const parts = [
    ...asks.length ? [
      "Your requests that still wait in HUMAN's Inbox:",
      ...listed(asks.map((t) => `- T${t.id} ${clip2(t.title)}`)),
      `If one of them is settled (HUMAN did, answered or dropped it in your session, or you know that it is done), close it: inbox_resolve(${call}, todo=<number>, note="<what settled it>"). Leave the others open.`
    ] : [],
    ...work.length ? [
      "Your ledger items that nobody has touched for a week:",
      ...listed(work.map((l) => `- L${l.id} [${l.kind}/${l.status}] ${clip2(l.title)}`)),
      `Update each with ledger_update(${call}, id=<number>, status="done" or "dropped"); if it still goes on, send its current status, which keeps it for another week.`
    ] : []
  ];
  if (!parts.length) return "";
  return store2.reveal([...parts, "Do not write about this list in your session."].join("\n"));
}

// apps/muster-plugin/src/todos-format.ts
var PRIORITY_GROUPS = [
  ["now", "Now"],
  ["today", "Today"],
  ["week", "This week"],
  ["info", "Info"]
];
function oneLine(text) {
  return text.replace(/[\s\u0000-\u001f\u007f]+/g, " ").trim();
}
var PENDING_MAX_LINES = 200;
var PENDING_SIGNAL_LINES = 120;
var PENDING_TODO_HEADS = 150;
var PENDING_LINE_CHARS = 300;
function clip3(text) {
  const line = oneLine(text);
  return line.length > PENDING_LINE_CHARS ? `${line.slice(0, PENDING_LINE_CHARS)}\u2026` : line;
}
function pendingSignal(s) {
  const where = [
    s.room_id && `room ${s.room_id}`,
    s.message_id !== null && `#${s.message_id}`,
    s.ledger_id !== null && `L${s.ledger_id}`
  ].filter(Boolean);
  return `S${s.id} [${oneLine(s.source)}] ${clip3(s.text)}` + (s.repeats > 1 ? ` \xD7${s.repeats}` : "") + (where.length ? ` (${where.join(" ")})` : "");
}
function todoLine(t) {
  const more = t.signals_total - t.signals.length;
  const signals = [...t.signals.map((s) => `S${s.id}`), ...more > 0 ? [`+${more} more`] : []];
  return `T${t.id} [${t.priority}/${t.status}] ${clip3(t.title)}` + (signals.length ? ` \u2014 ${signals.join(", ")}` : "");
}
function todoDetails(t) {
  const lines = t.findings.split("\n").filter((line) => line.trim()).map((line) => `  ${clip3(line)}`);
  if (t.action.trim()) lines.push(`  action: ${clip3(t.action)}`);
  return lines;
}
function formatPending(todos, untriaged) {
  const lines = [];
  if (untriaged.length) {
    lines.push(`WAITING FOR TRIAGE (${untriaged.length}):`);
    if (untriaged.length <= PENDING_SIGNAL_LINES) lines.push(...untriaged.map(pendingSignal));
    else {
      const shown = untriaged.slice(0, PENDING_SIGNAL_LINES - 1);
      lines.push(
        ...shown.map(pendingSignal),
        `\u2026 ${untriaged.length - shown.length} more signals wait (oldest first, from S${untriaged[shown.length].id}): triage these first, then call inbox_pending again.`
      );
    }
  }
  if (!todos.length) {
    return lines.length ? lines.join("\n") : "The Inbox is empty: no signals wait for triage and every todo is done.";
  }
  if (lines.length) lines.push("");
  lines.push(`TODOS (${todos.length}):`);
  let budget = PENDING_MAX_LINES - lines.length;
  const more = todos.length > Math.min(PENDING_TODO_HEADS, budget - 1);
  const heads = more ? todos.slice(0, Math.min(PENDING_TODO_HEADS, budget - 2)) : todos;
  budget -= heads.length + (more ? 1 : 0);
  const details = heads.map(todoDetails);
  const total = details.reduce((n, d) => n + d.length, 0);
  const fits = total <= budget;
  if (!fits) budget -= 1;
  const cut = [];
  heads.forEach((t, i) => {
    lines.push(todoLine(t));
    const d = details[i];
    if (fits || d.length <= budget) {
      lines.push(...d);
      budget -= d.length;
    } else cut.push(t.id);
  });
  if (more) {
    const rest = todos.slice(heads.length);
    const counts = PRIORITY_GROUPS.map(([p]) => [p, rest.filter((t) => t.priority === p).length]).filter(([, n]) => n).map(([p, n]) => `${p} ${n}`);
    lines.push(`\u2026 ${rest.length} more todos not shown (${counts.join(", ")}).`);
  }
  if (cut.length) {
    const ids = cut.slice(0, 10).map((id) => `T${id}`);
    if (cut.length > ids.length) ids.push("\u2026");
    lines.push(
      `\u2026 cut to stay within ${PENDING_MAX_LINES} lines: the findings and actions of ${cut.length} ${cut.length === 1 ? "todo" : "todos"} (${ids.join(", ")}).`
    );
  }
  return lines.join("\n");
}

// apps/muster-plugin/src/tools.ts
var WAIT_SEC_BY_CLIENT = {
  claude: 90,
  // interactive Claude Code moves MCP calls longer than 120 s to a background task, which loops the Stop hook
  codex: 55,
  // a plugin cannot raise Codex's default MCP tool timeout (60 s); also one code-mode yield
  agy: 170,
  // measured 2026-10-24: Antigravity cuts MCP calls at 3 minutes
  grok: 600,
  // Grok CLI's MCP tool timeout defaults to 6000 s (tool_timeout_sec)
  unknown: 45
};
function kindOf(cli) {
  const exe = cli.trim().split(/\s+/)[0] ?? "";
  if (/(^|\/)grok$/.test(exe) || exe.includes("/.grok/")) return "grok";
  if (/(^|\/)claude(\s|$)/.test(cli)) return "claude";
  if (/codex/.test(cli)) return "codex";
  if (/(^|\/)agy(\s|$)|antigravity/i.test(cli)) return "agy";
  return "unknown";
}
var ps = (pid, field) => execFileSync("ps", ["-o", `${field}=`, "-p", String(pid)], { encoding: "utf8" }).trim();
function cliPid() {
  try {
    return Number(ps(process.ppid, "ppid"));
  } catch {
    return 0;
  }
}
function clientKind(pid) {
  if (process.env.MUSTER_CLIENT) return process.env.MUSTER_CLIENT;
  try {
    return kindOf(ps(pid, "command"));
  } catch {
    return "unknown";
  }
}
var CLI_PID = cliPid();
var CLIENT = clientKind(CLI_PID);
var WAIT_MS = Number(process.env.MUSTER_WAIT_SEC ?? WAIT_SEC_BY_CLIENT[CLIENT] ?? WAIT_SEC_BY_CLIENT.unknown) * 1e3;
var CHAT_WAIT_MS = Math.min(WAIT_MS, 55e3);
function idleChat(roomId, agentId) {
  if (CLIENT === "claude") return "you are woken automatically when a message mentions you";
  if (CLIENT === "grok")
    return `your Muster monitor wakes you when a message for you arrives (if it is not running: ${monitorText(roomId, agentId)})`;
  return "Muster types a line into your terminal when a message for you arrives (otherwise you get it when your next turn ends)";
}
var JOIN_HISTORY = 20;
var READ_DEFAULT = 20;
var READ_MAX = 50;
function reader(roomId) {
  return Number(process.env.MUSTER_SERVER_API ?? 1) >= 2 ? "read_messages" : `\`muster log ${roomId} --after <number> --last <count>\` in a shell`;
}
var HOLD_MS = 10 * 6e4;
var held = /* @__PURE__ */ new Map();
function holdBroadcast(store2, roomId, agentId, message) {
  const ids = mentionedIds(message);
  if (!ids.has("all") && !ids.has("everyone")) return null;
  if (store2.getRoom(roomId).mode !== "chat") return null;
  member(store2, roomId, agentId);
  const others = store2.members(roomId).filter((m) => m.agent_id !== agentId);
  if (others.length < 2) return null;
  const key = `${roomId}/${agentId}`;
  const at = held.get(key);
  held.delete(key);
  if (at !== void 0 && Date.now() - at < HOLD_MS) return null;
  held.set(key, Date.now());
  const who = others.map((m) => {
    const does = m.description.replace(/\s+/g, " ").trim();
    return `- @${m.agent_id}: ${does.length > 100 ? `${does.slice(0, 99)}\u2026` : does}`;
  });
  return `NOT SENT YET. @all wakes all ${others.length} other agents and interrupts their work. Who has to act on this, or would do something wrong without it? Send it again with only their names:
${who.join("\n")}
If it is only for the record, send it without a mention: it wakes nobody and can be read later. If every one of them really needs it, send it again with @all and it goes out.`;
}
function str(args, key) {
  const value = args[key];
  if (typeof value !== "string" || !value) throw new Error(`Missing "${key}".`);
  return value;
}
function member(store2, roomId, agentId) {
  const { status } = store2.getRoom(roomId);
  if (status !== "open") throw new Error(`Room "${roomId}" is ${status}.`);
  if (!store2.members(roomId).some((m) => m.agent_id === agentId))
    throw new Error(`${agentId} is not a member of room "${roomId}"; join it first.`);
}
function triageOnly(store2, roomId, agentId, does) {
  const triage = store2.triage();
  if (!triage)
    throw new Error(
      `Only the triage agent ${does}, and there is none: it joins the open chat room "${TRIAGE_ROOM}" with role "triage".`
    );
  if (triage.room_id !== roomId || triage.agent_id !== agentId)
    throw new Error(
      `Only the triage agent ${does}; ${agentId} in room "${roomId}" is not it (the triage agent: ${triage.agent_id} in room "${triage.room_id}").`
    );
}
function inboxTools() {
  return Number(process.env.MUSTER_SERVER_API ?? 1) >= 4;
}
function optional(args, key, type) {
  const value = args[key];
  if (value === void 0 || value === null) return void 0;
  if (typeof value !== type) throw new Error(`"${key}" must be a ${type}.`);
  return value;
}
var tools = {
  create_room(store2, args) {
    const room = store2.createRoom({
      name: str(args, "name"),
      description: str(args, "description"),
      goals: str(args, "goals"),
      minAgents: optional(args, "min_agents", "number"),
      turnTimeoutSec: optional(args, "turn_timeout_sec", "number"),
      mode: optional(args, "mode", "string")
    });
    return `Created room "${room.id}".

${formatBrief(room)}

Prompt for each agent:
${joinPrompt(room)}`;
  },
  list_rooms(store2) {
    const rooms = store2.listRooms();
    if (!rooms.length) return "No rooms yet. Create one with create_room.";
    return rooms.map(
      (r) => `${r.id} [${r.status}] "${r.name}": ${r.goals}
  members: ${r.members.map((m) => m.agent_id).join(", ") || "(none)"}` + (r.status === "open" && r.current_agent ? `; current turn: ${r.current_agent}` : "")
    ).join("\n");
  },
  join_room(store2, args) {
    const agentId = str(args, "agent_id");
    const role = optional(args, "role", "string");
    if (role === "steward")
      throw new Error("The steward role was removed (D60): join as a member.");
    if (role !== void 0 && role !== "member" && role !== "triage")
      throw new Error('role must be "member" or "triage".');
    const {
      agent_id: id,
      room,
      members,
      history,
      rejoined
    } = store2.join(str(args, "room_id"), agentId, str(args, "description"), role);
    const me = members.find((m) => m.agent_id === id);
    const position = members.findIndex((m) => m.agent_id === id) + 1;
    const waiting = Math.max(0, room.min_agents - members.length);
    const shown = history.slice(-JOIN_HISTORY);
    return [
      `${rejoined ? "Rejoined" : "Joined"} as ${id}. You are #${position} in the turn order.`,
      formatBrief(room),
      `MEMBERS (turn order):
${formatMembers(members, room, id)}`,
      waiting ? `Turns start when ${waiting} more agent(s) join.` : "",
      room.mode === "chat" && store2.resources.list(room.id).length ? `RESOURCES:
${formatResources(store2.resources.list(room.id), Date.now())}` : "",
      `HISTORY${shown.length < history.length ? ` (the latest ${shown.length} of ${history.length} messages; ${reader(room.id)} reads the earlier ones)` : ""}:
${formatMessages(shown, "(empty)")}`,
      // A shell without the Inbox tools cannot serve the triage protocol.
      protocolFor(room, me?.role === "triage" && !inboxTools() ? "member" : me?.role),
      CLIENT === "grok" && room.mode === "chat" ? monitorText(room.id, id) : "",
      Number(process.env.MUSTER_SERVER_API ?? 1) >= 3 ? "To find an earlier decision, approval or message, call search_messages instead of asking." : "",
      inboxTools() && me?.role !== "triage" ? `To put something on HUMAN's Inbox that no room message should carry (a blocked call, a failing service), call signal. When HUMAN hands you a todo ("@you [T12] \u2026"), finish it with inbox_done and a one-line note. If something you raised is no longer needed, call inbox_resolve. HUMAN often settles a request in your session instead of the Inbox: close it with inbox_resolve then.` : "",
      "Next: call wait_for_turn."
    ].filter(Boolean).join("\n\n");
  },
  async wait_for_turn(store2, args) {
    const roomId = str(args, "room_id");
    const agentId = str(args, "agent_id");
    const chat = store2.getRoom(roomId).mode === "chat";
    const t = await store2.waitForTurn(roomId, agentId, {
      timeoutMs: chat ? CHAT_WAIT_MS : WAIT_MS
    });
    const lean = chat;
    const others = t.newMessages.filter((m) => !t.addressed.includes(m));
    const news = lean ? [
      t.addressed.length ? `New messages:
${formatMessages(t.addressed)}` : "",
      formatOthers(others, reader(roomId))
    ].filter(Boolean).join("\n\n") : `New messages:
${formatMessages(t.newMessages)}`;
    const tail = news ? `

${news}` : "";
    const asks = chat && inboxTools() ? ownAsksNote(store2, roomId, agentId) : "";
    const used = chat ? store2.resources.heldBy(store2.agentId(roomId, agentId)) : [];
    const own2 = (asks ? `

${asks}` : "") + (used.length ? `

You still have ${used.map((r) => `${r.title} (${r.why})`).join(", ")}. Release what you no longer use.` : "");
    if (t.status === "done") {
      return `\u25A0 ROOM FINISHED: every agent agreed the goals are met. Stop looping.${tail}`;
    }
    if (t.status === "closed") return `\u25A0 ROOM CLOSED by the human. Stop looping.${tail}`;
    if (t.mode === "chat") {
      if (t.human || t.mentioned) {
        return `\u2709 New messages for you (chat mode: no turns, speak any time).

${news}

Act on what is addressed to you. Speak only if you have something to add, mentioning only who needs it (@agent-id); no acknowledgements. Then call wait_for_turn again. ${QUIET_SESSION}${own2}`;
      }
      return `Nothing for you yet (chat mode). Continue your own work if you have any; otherwise end your turn now and do not call wait_for_turn again: ${idleChat(roomId, agentId)}.${tail}${own2}`;
    }
    if (t.yourTurn) {
      return `\u25B6 YOUR TURN.

${news}

Reply now with speak(room_id, agent_id, message). If you need long work, say what you will do, speak, do it, then call wait_for_turn.`;
    }
    const why = t.waitingForAgents ? `Waiting for ${t.waitingForAgents} more agent(s) to join.` : t.currentSpeaker ? `Not your turn yet: ${t.currentSpeaker} has the turn.` : `Not your turn yet: waiting for ${t.away.join(", ") || "other agents"} to come back.`;
    if (t.human) {
      return `\u2709 HUMAN wrote to the room. ${why}

${news}

Act on the HUMAN message now (you may work outside your turn), then call wait_for_turn.`;
    }
    return `${why} Call wait_for_turn again now.

${news}`;
  },
  speak(store2, args) {
    const roomId = str(args, "room_id");
    const agentId = store2.agentId(roomId, str(args, "agent_id"));
    const message = str(args, "message");
    const hold = holdBroadcast(store2, roomId, agentId, message);
    if (hold) return hold;
    const { room, nextSpeaker } = store2.speak(
      roomId,
      agentId,
      message,
      optional(args, "done", "boolean") ?? false
    );
    if (room.status === "done")
      return "\u2705 Sent. Every agent agreed the goals are met, so the room is finished. Stop.";
    if (room.mode === "chat") return "Sent. Call wait_for_turn to wait for messages for you.";
    const next = nextSpeaker ? `Next speaker: ${nextSpeaker}.` : "The other agents are away, so nobody holds the turn until one comes back.";
    return `Sent. ${next} Call wait_for_turn to wait for your next turn.`;
  },
  read_messages(store2, args) {
    const ids = args.ids ?? void 0;
    if (ids !== void 0 && (!Array.isArray(ids) || !ids.every((id) => Number.isInteger(id))))
      throw new Error('"ids" must be a list of message numbers, e.g. [674, 675].');
    const limit = optional(args, "limit", "number") ?? READ_DEFAULT;
    const messages = store2.readMessages(str(args, "room_id"), {
      ids: ids?.slice(0, READ_MAX),
      beforeId: optional(args, "before_id", "number"),
      limit: Math.min(Math.max(1, Math.trunc(limit)), READ_MAX)
    });
    return formatMessages(messages, "(no such messages)");
  },
  ledger(store2, args) {
    const roomId = str(args, "room_id");
    const all = optional(args, "all", "boolean") ?? false;
    return formatLedger(roomId, store2.ledger(roomId, { all }), all);
  },
  ledger_update(store2, args) {
    const item = store2.ledgerUpdate(str(args, "room_id"), str(args, "agent_id"), {
      id: optional(args, "id", "number"),
      kind: optional(args, "kind", "string"),
      title: optional(args, "title", "string"),
      status: optional(args, "status", "string"),
      owner: optional(args, "owner", "string"),
      detail: optional(args, "detail", "string"),
      refs: optional(args, "refs", "string")
    });
    return `Saved L${item.id}: [${item.kind}] ${item.title} (${item.status}).`;
  },
  search_messages(store2, args) {
    const query = str(args, "query");
    const roomId = optional(args, "room_id", "string");
    const limit = optional(args, "limit", "number") ?? SEARCH_DEFAULT;
    const hits = store2.search(query, {
      roomId,
      limit: Math.min(Math.max(1, Math.trunc(limit)), SEARCH_MAX)
    });
    return formatHits(hits, { query, roomId });
  },
  signal(store2, args) {
    const roomId = str(args, "room_id");
    const agentId = str(args, "agent_id");
    const text = str(args, "text");
    const key = optional(args, "key", "string")?.trim();
    member(store2, roomId, agentId);
    if (key?.startsWith("ledger:"))
      throw new Error(
        'Keys that start with "ledger:" belong to the ledger; to retire an ask you raised, call inbox_resolve.'
      );
    refuseReserved({ key });
    const resolves = optional(args, "resolves", "boolean") ?? false;
    if (resolves && !key) throw new Error("A resolving signal needs a key.");
    const signal = resolves ? store2.signalResolve(roomId, agentId, key, text) : store2.signal({
      source: `agent:${agentId}`,
      text,
      key,
      priority: optional(args, "priority", "string"),
      room_id: roomId
    });
    return signal.todo_id === null ? `S${signal.id}` : `S${signal.id} \u2192 T${signal.todo_id}`;
  },
  inbox_pending(store2, args) {
    const roomId = str(args, "room_id");
    triageOnly(store2, roomId, str(args, "agent_id"), "reads the Inbox");
    const { todos, untriaged } = store2.triageSnapshot();
    return formatPending(todos, untriaged);
  },
  inbox_todo(store2, args) {
    const roomId = str(args, "room_id");
    triageOnly(store2, roomId, str(args, "agent_id"), "writes the Inbox");
    const id = optional(args, "id", "number");
    const into = optional(args, "merge_into", "number");
    const ids = args.signal_ids ?? void 0;
    if (ids !== void 0 && (!Array.isArray(ids) || !ids.every((n) => Number.isInteger(n))))
      throw new Error('"signal_ids" must be a list of signal numbers, e.g. [12, 13].');
    const change = {
      title: optional(args, "title", "string"),
      priority: optional(args, "priority", "string"),
      findings: optional(args, "findings", "string"),
      action: optional(args, "action", "string"),
      signal_ids: ids
    };
    if (into !== void 0) {
      if (id === void 0) throw new Error("merge_into needs the id of the todo to merge.");
      if (Object.values(change).some((v) => v !== void 0))
        throw new Error("merge_into takes only the id; change the todo in another call.");
      return todoLine(store2.triageMerge(id, into));
    }
    return todoLine(store2.triageUpsert({ id, ...change }));
  },
  inbox_done(store2, args) {
    const roomId = str(args, "room_id");
    const agentId = str(args, "agent_id");
    member(store2, roomId, agentId);
    const id = optional(args, "todo", "number");
    if (id === void 0) throw new Error('Missing "todo".');
    store2.todoDone(id, agentId, str(args, "note"));
    return `T${id} done: closed by ${agentId}.`;
  },
  inbox_resolve(store2, args) {
    const roomId = str(args, "room_id");
    const agentId = str(args, "agent_id");
    const note = str(args, "note");
    const id = optional(args, "todo", "number");
    const key = optional(args, "key", "string");
    if (id === void 0 === (key === void 0 || !key.trim()))
      throw new Error("Give exactly one of todo and key.");
    member(store2, roomId, agentId);
    if (id !== void 0) {
      store2.todoResolve(id, agentId, note);
      return `T${id} resolved by ${agentId}.`;
    }
    const signal = store2.signalResolve(roomId, agentId, key, note);
    const todo = signal.todo_id === null ? void 0 : store2.todo(signal.todo_id);
    return `S${signal.id} resolves key "${key}"` + (todo ? ` \u2192 T${todo.id}${todo.status === "done" ? " closed" : ""}` : "") + ".";
  },
  resource(store2, args) {
    const roomId = str(args, "room_id");
    const agent = store2.agentId(roomId, str(args, "agent_id"));
    const action = str(args, "action");
    member(store2, roomId, agent);
    if (action === "list") {
      store2.resources.round();
      return formatResources(store2.resources.list(roomId), Date.now());
    }
    const name = str(args, "name");
    if (action === "release")
      return store2.resources.release(name, agent) ? `Released ${name}.` : `You were not on ${name}.`;
    if (action !== "take") throw new Error('action must be "list", "take" or "release".');
    return takenMessage(
      store2.resources.take(name, {
        room_id: roomId,
        agent,
        pid: CLI_PID || process.pid,
        why: str(args, "why"),
        minutes: optional(args, "minutes", "number") ?? 0,
        alone: optional(args, "alone", "boolean")
      }),
      Date.now()
    );
  },
  leave_room(store2, args) {
    const roomId = str(args, "room_id");
    store2.leave(roomId, str(args, "agent_id"));
    return `Left room "${roomId}".`;
  }
};
var SEARCH_DEFAULT = 10;
var SEARCH_MAX = 30;
var agentInRoom = /* @__PURE__ */ new Map();
var lastAgent = "";
function countDelivered(store2, name, args, text) {
  const roomId = typeof args.room_id === "string" ? args.room_id : "";
  const given = typeof args.agent_id === "string" && args.agent_id ? args.agent_id : "";
  if (given && roomId && name !== "search_messages") agentInRoom.set(roomId, given);
  if (given) lastAgent = given;
  if (!DELIVERING_TOOLS.includes(name)) return;
  const agentId = given || (roomId ? agentInRoom.get(roomId) : lastAgent) || lastAgent || "unknown";
  try {
    store2.recordDelivered(roomId, agentId, name, text.length);
  } catch {
  }
}
function claudeCaller() {
  const claude = CLIENT === "claude" ? claudeProcess(CLI_PID) : null;
  if (!claude) return null;
  const name = claude.nameSource === "user" ? claude.name : void 0;
  return { sessionId: claude.sessionId, client: "claude", name };
}
function codexCaller(meta, dir = codexDir()) {
  const turn = meta?.["x-codex-turn-metadata"];
  const sessionId = meta?.threadId;
  if (typeof sessionId !== "string" || turn?.thread_source !== "user") return null;
  return { sessionId, client: "codex", name: codexNames(dir, [sessionId]).get(sessionId) };
}
function noteSession(store2, roomId, agentId, caller = claudeCaller()) {
  if (!caller) return;
  try {
    store2.noteSession(roomId, agentId, caller.sessionId, caller.client);
    if (caller.name) store2.syncNames(/* @__PURE__ */ new Map([[caller.sessionId, caller.name]]));
  } catch {
  }
}
function renamed(store2, roomId, called) {
  if (!roomId || !called) return "";
  const name = store2.reveal(store2.agentId(roomId, called));
  return name.toLowerCase() === called.toLowerCase() ? "" : `

This room calls you ${name} now, no longer ${called}: pass agent_id="${name}" from here on.`;
}
async function runTool(store2, name, args, caller = null) {
  const tool = tools[name];
  if (!tool) throw new Error(`Unknown tool "${name}".`);
  const roomId = typeof args?.room_id === "string" ? args.room_id : "";
  const called = typeof args?.agent_id === "string" ? args.agent_id : "";
  const known = () => roomId && called ? { ...args, agent_id: store2.agentId(roomId, called) } : { ...args };
  const note = () => {
    if (roomId && called)
      noteSession(store2, roomId, store2.agentId(roomId, called), caller ?? claudeCaller());
  };
  try {
    if (name !== "join_room") note();
    const said = await tool(store2, name === "join_room" ? { ...args } : known());
    if (name === "join_room") note();
    const text = store2.reveal(said);
    countDelivered(store2, name, known(), text);
    return text + renamed(store2, roomId, called);
  } catch (err) {
    throw new Error(store2.reveal(err.message), { cause: err });
  }
}

// apps/muster-plugin/src/worker.ts
var store = new RoomStore();
process.on("message", async ({ id, name, args, meta }) => {
  let response;
  try {
    response = { id, ok: true, text: await runTool(store, name, args, codexCaller(meta)) };
  } catch (err) {
    response = { id, ok: false, text: err.message };
  }
  process.send?.(response);
});
process.on("disconnect", () => process.exit(0));
