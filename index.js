import { DurableObject } from "cloudflare:workers";

// Game relay: matchmaking + private rooms + state relay (max 8 per room).
const MAX = 8;
const MIN = 2;          // public match starts when >= MIN players joined...
const WAIT_MS = 8000;   // ...and this many ms passed (or room is full)
const LETTERS = "ABCDEFGHJKLMNPQRSTUVWXYZ";

export default {
  async fetch(request, env) {
    if (request.headers.get("Upgrade") !== "websocket") {
      return new Response("game relay ok");
    }
    return env.HUB.get(env.HUB.idFromName("main")).fetch(request);
  },
};

const clean = (s) =>
  String(s ?? "").replace(/[^\p{L}\p{N} _-]/gu, "").trim().slice(0, 16) || "Player";
const num = (x) => typeof x === "number" && Number.isFinite(x);

export class Hub extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.rooms = new Map();
    this.nextId = 1;
  }

  async fetch(request) {
    const [client, server] = Object.values(new WebSocketPair());
    server.accept();
    const p = { id: this.nextId++, name: "Player", ws: server, room: null, closed: false };
    this.send(p, { t: "hello", id: p.id });
    server.addEventListener("message", (e) => this.onMessage(p, e.data));
    server.addEventListener("close", () => this.onClose(p));
    server.addEventListener("error", () => this.onClose(p));
    return new Response(null, { status: 101, webSocket: client });
  }

  send(p, obj) { this.sendRaw(p, JSON.stringify(obj)); }
  sendRaw(p, str) { try { p.ws.send(str); } catch (_) {} }

  onMessage(p, data) {
    if (typeof data !== "string" || data.length > 1024) return;
    let m;
    try { m = JSON.parse(data); } catch (_) { return; }
    if (!m || typeof m !== "object") return;

    switch (m.t) {
      case "find": {
        if (p.room) return;
        p.name = clean(m.name);
        let room = [...this.rooms.values()].find(
          (r) => r.pub && !r.started && r.players.size < MAX
        );
        if (!room) room = this.newRoom(true);
        this.enter(room, p);
        break;
      }
      case "create": {
        if (p.room) return;
        p.name = clean(m.name);
        this.enter(this.newRoom(false), p);
        break;
      }
      case "join": {
        if (p.room) return;
        p.name = clean(m.name);
        const room = this.rooms.get(String(m.code ?? "").toUpperCase().trim());
        if (!room) return this.send(p, { t: "err", m: "Room not found" });
        if (room.started) return this.send(p, { t: "err", m: "Match already started" });
        if (room.players.size >= MAX) return this.send(p, { t: "err", m: "Room is full" });
        this.enter(room, p);
        break;
      }
      case "start": {
        const r = p.room;
        if (r && !r.pub && r.host === p.id) this.start(r);
        break;
      }
      case "s": this.relayState(p, m); break;
      case "ev": {
        const r = p.room;
        if (!r || !r.started) return;
        const msg = JSON.stringify({ t: "ev", id: p.id, d: m.d ?? null });
        if (msg.length > 500) return;
        for (const q of r.players.values()) if (q !== p) this.sendRaw(q, msg);
        break;
      }
      default: break; // "ping" etc.
    }
  }

  newRoom(pub) {
    let code;
    do {
      code = Array.from({ length: 4 }, () => LETTERS[Math.floor(Math.random() * LETTERS.length)]).join("");
    } while (this.rooms.has(code));
    const room = { code, pub, started: false, host: null, players: new Map(), timer: null, startAt: 0 };
    this.rooms.set(code, room);
    return room;
  }

  enter(room, p) {
    room.players.set(p.id, p);
    p.room = room;
    if (room.host === null) room.host = p.id;
    this.schedule(room);
    if (!room.started) this.broadcastRoom(room);
  }

  schedule(room) {
    if (!room.pub || room.started) return;
    const n = room.players.size;
    if (n >= MAX) { this.start(room); return; }
    if (n >= MIN) {
      if (!room.timer) {
        room.startAt = Date.now() + WAIT_MS;
        room.timer = setTimeout(() => this.start(room), WAIT_MS);
      }
    } else if (room.timer) {
      clearTimeout(room.timer);
      room.timer = null;
      room.startAt = 0;
    }
  }

  start(room) {
    if (room.started) return;
    if (room.timer) { clearTimeout(room.timer); room.timer = null; }
    room.started = true;
    const players = [...room.players.values()].map((q, i) => ({ id: q.id, name: q.name, idx: i }));
    const msg = JSON.stringify({ t: "start", players });
    for (const q of room.players.values()) this.sendRaw(q, msg);
  }

  broadcastRoom(room) {
    const eta = room.startAt ? Math.max(0, room.startAt - Date.now()) : 0;
    const msg = JSON.stringify({
      t: "room", code: room.code, pub: room.pub, host: room.host,
      started: room.started, eta,
      players: [...room.players.values()].map((q) => ({ id: q.id, name: q.name })),
    });
    for (const q of room.players.values()) this.sendRaw(q, msg);
  }

  relayState(p, m) {
    const room = p.room;
    if (!room || !room.started) return;
    if (!Array.isArray(m.p) || m.p.length !== 3 || !m.p.every(num) || !num(m.r) || !num(m.a)) return;
    const msg = JSON.stringify({ t: "s", id: p.id, p: m.p, r: m.r, a: m.a });
    for (const q of room.players.values()) if (q !== p) this.sendRaw(q, msg);
  }

  onClose(p) {
    if (p.closed) return;
    p.closed = true;
    const room = p.room;
    if (!room) return;
    room.players.delete(p.id);
    p.room = null;
    if (room.players.size === 0) {
      if (room.timer) clearTimeout(room.timer);
      this.rooms.delete(room.code);
      return;
    }
    if (room.host === p.id) room.host = room.players.keys().next().value;
    const left = JSON.stringify({ t: "left", id: p.id });
    for (const q of room.players.values()) this.sendRaw(q, left);
    if (!room.started) {
      this.schedule(room);
      if (!room.started) this.broadcastRoom(room);
    }
  }
}
