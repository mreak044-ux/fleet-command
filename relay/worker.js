// Fallen Admiralty relay: passes messages between players in a room. Runs on Cloudflare's free plan.
// wss://<this worker>/room/ABCDE?role=host   opens the room; role=join joins it.
// Binary messages are [to][from][...]: to = 0 goes to everyone else, 1 is the host. The relay fills in [from].
import { DurableObject } from "cloudflare:workers";

const MAX = 8;          // players in a room
const BIG = 1024 * 1024; // largest message

export default {
  async fetch(req, env) {
    const m = new URL(req.url).pathname.match(/^\/room\/([A-HJ-NP-Z2-9]{5})$/);
    if (!m) return new Response("Fallen Admiralty relay is running.\n");
    if (req.headers.get("Upgrade") !== "websocket") return new Response("WebSocket only", { status: 426 });
    return env.ROOM.get(env.ROOM.idFromName(m[1])).fetch(req);
  },
};

export class Room extends DurableObject {
  // sockets sleep with the room (hibernation), so an idle room costs nothing
  list() {
    return this.ctx.getWebSockets().map((ws) => [ws.deserializeAttachment()?.id ?? 0, ws]).filter((e) => e[0] > 0);
  }

  refuse(why) {
    const [a, b] = Object.values(new WebSocketPair());
    b.accept();
    b.send(JSON.stringify({ t: "err", m: why }));
    b.close(1000, why);
    return new Response(null, { status: 101, webSocket: a });
  }

  async fetch(req) {
    const host = new URL(req.url).searchParams.get("role") === "host";
    const here = this.list();
    const ids = new Set(here.map((e) => e[0]));
    if (host && ids.has(1)) return this.refuse("That room is taken, try again");
    if (!host && !ids.has(1)) return this.refuse("No game with that code");
    let id = host ? 1 : 2;
    while (ids.has(id)) id++;
    if (id > MAX) return this.refuse("That game is full");
    const [client, server] = Object.values(new WebSocketPair());
    this.ctx.acceptWebSocket(server);
    server.serializeAttachment({ id });
    server.send(JSON.stringify({ t: "hi", id }));
    for (const [, ws] of here) this.put(ws, JSON.stringify({ t: "join", id }));
    return new Response(null, { status: 101, webSocket: client });
  }

  put(ws, msg) {
    try { ws.send(msg); } catch { /* it is closing */ }
  }

  webSocketMessage(ws, msg) {
    if (typeof msg === "string" || msg.byteLength < 3 || msg.byteLength > BIG) return;
    const from = ws.deserializeAttachment()?.id ?? 0;
    if (!from) return;
    const b = new Uint8Array(msg);
    const to = b[0];
    b[1] = from;
    for (const [id, o] of this.list()) if (id !== from && (to === 0 || to === id)) this.put(o, b);
  }

  gone(ws) {
    const id = ws.deserializeAttachment()?.id ?? 0;
    if (!id) return;
    ws.serializeAttachment({ id: 0 });
    for (const [, o] of this.list()) {
      if (o === ws) continue;
      this.put(o, JSON.stringify({ t: "leave", id }));
      if (id === 1) try { o.close(1000, "The host closed the game"); } catch { /* already closed */ }
    }
  }

  webSocketClose(ws, code) {
    this.gone(ws);
    try { ws.close(code === 1005 || code === 1006 ? 1000 : code, "bye"); } catch { /* already closed */ }
  }

  webSocketError(ws) { this.gone(ws); }
}
