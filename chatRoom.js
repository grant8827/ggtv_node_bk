import { createHash, randomUUID } from "node:crypto";
import { WebSocketServer } from "ws";

// The live chat. Viewers open /chat (from the QR code on screen), type a name and join; staff read
// and moderate it in the studio's Chat window. Messages live in this server's memory only: they are
// cleared when the next chat opens, a day after the chat closes, or when the server restarts.

const MAX_MESSAGES = 200;
const MAX_NAME = 30;
const MAX_TEXT = 300;
const MAX_CONNECTIONS = Number(process.env.MAX_CHAT_VIEWERS) || 1000;
// Generous, because a church or a mobile network can put many viewers behind one address.
const MAX_PER_ADDRESS = 100;
const ADDRESS_MESSAGES = 30; // per ADDRESS_WINDOW_MS, from one address
const ADDRESS_WINDOW_MS = 10_000;
const MESSAGE_GAP_MS = 2000;
const KEEP_AFTER_CLOSE_MS = 24 * 60 * 60 * 1000;
const PING_MS = 30_000;
// Close codes the pages know about.
const BLOCKED = 4001;
const FULL = 4004;

const LINK = /https?:|www\.|\b[a-z0-9-]+\.(com|net|org|info|biz|io|ly|tv|xyz|ru|cn)\b/i;
// Only the studio speaks as GGTV.
const RESERVED_NAME = /g\W*g\W*t\W*v|\badmin|\bstudio\b|\bmoderator\b/i;

// One line of plain text: no control, invisible or direction-changing characters (except the joiner
// that emoji such as families are made with).
function clean(value, max) {
  if (typeof value !== "string") return "";
  const line = value.replace(/[[\p{Cc}\p{Cf}\p{Zl}\p{Zp}]--\p{Join_Control}]/gv, " ").replace(/\s+/g, " ").trim();
  return [...line].slice(0, max).join("");
}

function send(ws, message) {
  if (ws.readyState === ws.OPEN) ws.send(JSON.stringify(message));
}

function parse(data, isBinary) {
  if (isBinary) return null;
  try {
    const message = JSON.parse(String(data));
    return message && typeof message === "object" && typeof message.type === "string" ? message : null;
  } catch {
    return null;
  }
}

const refuse = (socket, status) => socket.end(`HTTP/1.1 ${status}\r\nConnection: close\r\n\r\n`);

// isOpen / saveOpen keep whether the chat is open with the rest of the studio's data, so a restart
// in the middle of a show doesn't close it.
export function attachChatRoom(server, { viewerPath, studioPath, authorizeStudio, sameOrigin, addressOf, isOpen, saveOpen }) {
  const wss = new WebSocketServer({ noServer: true, maxPayload: 4 * 1024 });
  const viewers = new Set(); // { ws, address, person: { id, name } | null, lastAt, lastText }
  const studios = new Set(); // { ws, request }
  const blocked = new Set(); // person ids
  const addressTimes = new Map(); // address -> recent message times
  let messages = [];
  let clearTimer = null;

  const joined = () => [...viewers].filter((viewer) => viewer.person);
  // The same person in two tabs counts once.
  const status = () => ({ open: isOpen(), viewers: new Set(joined().map((viewer) => viewer.person.id)).size });
  const toStudios = (message) => studios.forEach((studio) => send(studio.ws, message));
  const toEveryone = (message) => {
    for (const viewer of joined()) send(viewer.ws, message);
    toStudios(message);
  };
  const countChanged = () => toStudios({ type: "status", ...status() });

  function post(message) {
    const entry = { id: randomUUID(), at: new Date().toISOString(), ...message };
    messages = [...messages, entry].slice(-MAX_MESSAGES);
    toEveryone({ type: "message", message: entry });
  }

  function tooManyFrom(address) {
    const now = Date.now();
    const times = (addressTimes.get(address) ?? []).filter((time) => now - time < ADDRESS_WINDOW_MS);
    if (times.length >= ADDRESS_MESSAGES) return true;
    addressTimes.set(address, [...times, now]);
    return false;
  }

  server.on("upgrade", (request, socket, head) => {
    const { pathname } = new URL(request.url, "http://localhost");
    if (pathname === studioPath) {
      const denied = authorizeStudio(request);
      if (denied) refuse(socket, denied);
      else wss.handleUpgrade(request, socket, head, (ws) => onStudio(ws, request));
    } else if (pathname === viewerPath) {
      if (!sameOrigin(request)) {
        refuse(socket, "403 Forbidden");
        return;
      }
      const address = addressOf(request);
      const full = viewers.size >= MAX_CONNECTIONS || [...viewers].filter((viewer) => viewer.address === address).length >= MAX_PER_ADDRESS;
      wss.handleUpgrade(request, socket, head, (ws) => {
        ws.on("error", () => undefined);
        if (full) ws.close(FULL, "The chat is full");
        else onViewer(ws, address);
      });
    }
  });

  function keepAlive(ws) {
    ws.isAlive = true;
    ws.on("pong", () => { ws.isAlive = true; });
  }

  function onViewer(ws, address) {
    const viewer = { ws, address, person: null, lastAt: 0, lastText: "" };
    viewers.add(viewer);
    keepAlive(ws);
    send(ws, { type: "status", open: isOpen() });
    const notice = (text) => send(ws, { type: "notice", text });

    ws.on("message", (data, isBinary) => {
      const message = parse(data, isBinary);
      if (message?.type === "join") {
        if (viewer.person || !isOpen()) return;
        const name = clean(message.name, MAX_NAME);
        // The page keeps a private key; others only ever see the id made from it.
        if (typeof message.key !== "string" || !/^[\w-]{16,64}$/.test(message.key)) return;
        const id = createHash("sha256").update(message.key).digest("base64url").slice(0, 16);
        if (blocked.has(id)) {
          ws.close(BLOCKED, "Removed by the studio");
          return;
        }
        if (!/[\p{L}\p{N}]/u.test(name)) notice("Type your name to join.");
        else if (RESERVED_NAME.test(name) || LINK.test(name)) notice("Please choose a different name.");
        else {
          viewer.person = { id, name };
          send(ws, { type: "joined", person: viewer.person, messages });
          countChanged();
        }
      } else if (message?.type === "send") {
        if (!viewer.person || !isOpen()) return;
        const text = clean(message.text, MAX_TEXT);
        if (!text) return;
        const now = Date.now();
        if (LINK.test(text)) notice("Links can't be sent in this chat.");
        else if (now - viewer.lastAt < MESSAGE_GAP_MS) notice("You're sending messages too fast. Wait a moment.");
        else if (text === viewer.lastText && now - viewer.lastAt < 30_000) notice("You just sent that message.");
        else if (tooManyFrom(viewer.address)) notice("The chat is very busy. Try again in a few seconds.");
        else {
          viewer.lastAt = now;
          viewer.lastText = text;
          post({ personId: viewer.person.id, name: viewer.person.name, text, studio: false });
          // Tells the page to empty its message box; after a notice the text stays to be fixed.
          send(ws, { type: "sent" });
        }
      }
    });
    ws.on("close", () => {
      viewers.delete(viewer);
      if (viewer.person) countChanged();
    });
  }

  function onStudio(ws, request) {
    const studio = { ws, request };
    studios.add(studio);
    keepAlive(ws);
    ws.on("error", () => undefined);
    send(ws, { type: "welcome", ...status(), messages });

    ws.on("message", (data, isBinary) => {
      const message = parse(data, isBinary);
      if (!message) return;
      // Signed out, or their access was changed, since the window opened.
      if (authorizeStudio(request)) {
        ws.close(BLOCKED, "Sign in again");
        return;
      }
      if (message.type === "send") {
        const text = clean(message.text, MAX_TEXT);
        if (!text || !isOpen()) return;
        post({ personId: null, name: "GGTV", text, studio: true });
        send(ws, { type: "sent" });
      } else if (message.type === "delete") {
        messages = messages.filter((entry) => entry.id !== message.id);
        toEveryone({ type: "deleted", ids: [message.id] });
      } else if (message.type === "block" && typeof message.personId === "string") {
        blocked.add(message.personId);
        const ids = messages.filter((entry) => entry.personId === message.personId).map((entry) => entry.id);
        messages = messages.filter((entry) => entry.personId !== message.personId);
        toEveryone({ type: "deleted", ids });
        for (const viewer of joined()) if (viewer.person.id === message.personId) viewer.ws.close(BLOCKED, "Removed by the studio");
      }
    });
    ws.on("close", () => studios.delete(studio));
  }

  // Phones that lose signal never say goodbye, so connections that stop answering are dropped.
  const pingTimer = setInterval(() => {
    for (const { ws } of [...viewers, ...studios]) {
      if (!ws.isAlive) ws.terminate();
      else {
        ws.isAlive = false;
        ws.ping();
      }
    }
    const now = Date.now();
    for (const [address, times] of addressTimes) if (now - times.at(-1) > ADDRESS_WINDOW_MS) addressTimes.delete(address);
  }, PING_MS);

  return {
    status,
    async setOpen(open) {
      if (open === isOpen()) return;
      clearTimeout(clearTimer);
      if (open) {
        // A new chat starts empty, and gives people blocked last time another chance.
        messages = [];
        blocked.clear();
        toStudios({ type: "cleared" });
      } else {
        clearTimer = setTimeout(() => {
          messages = [];
          toStudios({ type: "cleared" });
        }, KEEP_AFTER_CLOSE_MS);
        clearTimer.unref();
      }
      await saveOpen(open);
      if (!open) for (const viewer of viewers) viewer.person = null;
      for (const viewer of viewers) send(viewer.ws, { type: "status", open });
      countChanged();
    },
    shutdown() {
      clearInterval(pingTimer);
      for (const { ws } of [...viewers, ...studios]) ws.close(1001, "Server restarting");
    },
  };
}
