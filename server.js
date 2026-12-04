import { createServer } from "node:http";
import { createHash, randomBytes, randomUUID, scrypt, timingSafeEqual } from "node:crypto";
import { createReadStream } from "node:fs";
import { mkdir, readFile, rename, stat, writeFile } from "node:fs/promises";
import path from "node:path";
import { promisify } from "node:util";
import { fileURLToPath } from "node:url";
import pg from "pg";
import { startPlayout } from "./playout.js";
import { attachSwitcherOutput } from "./switcherOutput.js";
import { createMediaStore } from "./media.js";
import { PLATFORMS, startRestreams } from "./restream.js";
import { attachGuestRoom } from "./guestRoom.js";
import { DEFAULT_LOGO, startChannelOutput } from "./channelOutput.js";
import { FREQUENCIES, firstOverlap, occurrences, seriesFinished, validTimeZone } from "./breakRepeat.js";

const port = Number(process.env.PORT) || 3001;
const appDir = path.dirname(fileURLToPath(import.meta.url));
const dataDir = process.env.DATA_DIR || path.join(appDir, "data");
// The built frontend (frontend/dist) is served from this same origin so the studio session cookie works.
const staticDir = path.resolve(process.env.STATIC_DIR || path.join(appDir, "../frontend/dist"));
const dbFile = path.join(dataDir, "studio.json");
// Uploaded videos. On Railway this is the backend's volume (MEDIA_DIR=/data/media).
const mediaDir = process.env.MEDIA_DIR || path.join(dataDir, "media");
const maxUploadBytes = (Number(process.env.MAX_UPLOAD_GB) || 5) * 1e9;
// With DATABASE_URL set (Railway), studio state lives in Postgres; otherwise in a local JSON file.
const pool = process.env.DATABASE_URL ? new pg.Pool({ connectionString: process.env.DATABASE_URL }) : null;
// Defaults for the streaming URLs; the studio's Settings page can override the public ones.
const defaultRtmpUrl = process.env.RTMP_INGEST_URL || "rtmp://localhost:1935/live";
const defaultHlsBaseUrl = (process.env.HLS_BASE_URL || "http://localhost:8080/live").replace(/\/$/, "");
// Scheduled playlists are pushed to SRS as their own stream; on Railway use SRS's private address.
// This is the server's own connection to SRS, so it stays an environment setting.
const playoutRtmpUrl = (process.env.PLAYOUT_RTMP_URL || defaultRtmpUrl).replace(/\/$/, "");
const playoutStream = "playout";
// The always-on channel feed (live show, else playlist, else a slate) for cable and partners.
const channelStream = "ggtv";
const onRailway = Boolean(process.env.RAILWAY_ENVIRONMENT_NAME);
const secureCookie = process.env.NODE_ENV === "production" || onRailway;

const studioUser = process.env.STUDIO_USERNAME || "admin";
const configuredStudioPassword = process.env.STUDIO_PASSWORD;
const studioPassword = configuredStudioPassword || randomBytes(9).toString("base64url");
const scryptAsync = promisify(scrypt);

const sessionCookie = "ggtv_session";
const sessionTtlMs = 12 * 60 * 60 * 1000;
const sessions = new Map();
const loginFailures = new Map();
const maxLoginFailures = 5;
const loginLockMs = 15 * 60 * 1000;

// ---------- storage ----------

async function hashPassword(password) {
  const salt = randomBytes(16);
  const derivedKey = await scryptAsync(password, salt, 64);
  return `scrypt$${salt.toString("base64url")}$${derivedKey.toString("base64url")}`;
}

async function initializeUsers() {
  if (!pool) {
    if (!configuredStudioPassword) {
      console.warn(`STUDIO_PASSWORD is not set. Temporary studio login for this run: ${studioUser} / ${studioPassword}`);
    }
    return;
  }

  await pool.query(`
    CREATE TABLE IF NOT EXISTS users (
      id uuid PRIMARY KEY,
      username varchar(100) NOT NULL UNIQUE,
      password_hash text NOT NULL,
      role varchar(20) NOT NULL DEFAULT 'user' CHECK (role IN ('admin', 'user')),
      is_active boolean NOT NULL DEFAULT true,
      created_at timestamptz NOT NULL DEFAULT now(),
      updated_at timestamptz NOT NULL DEFAULT now()
    )
  `);

  const passwordHash = await hashPassword(studioPassword);
  const result = await pool.query(
    `INSERT INTO users (id, username, password_hash, role)
     VALUES ($1, $2, $3, 'admin')
     ON CONFLICT (username) DO NOTHING`,
    [randomUUID(), studioUser, passwordHash],
  );
  if (result.rowCount && !configuredStudioPassword) {
    console.warn(`STUDIO_PASSWORD is not set. Initial admin login: ${studioUser} / ${studioPassword}`);
  }
}

await initializeUsers();

function defaultDb() {
  return {
    live: {
      isLive: false,
      title: "GGTV Live",
      description: "",
      startedAt: null,
      streamName: "demo",
      streamKey: randomBytes(12).toString("hex"),
      encoderConnected: false,
    },
    schedule: [],
    playlists: [],
    media: [],
    // What the server plays on its own when nobody is live from the studio.
    channel: { fillPlaylistId: "" },
    // Streaming URL overrides from the Settings page. Blank uses the server's environment default.
    settings: { hlsBaseUrl: "", rtmpIngestUrl: "", logo: { ...DEFAULT_LOGO } },
    // YouTube / Facebook stream settings, from each platform's live dashboard.
    restream: Object.fromEntries(Object.entries(PLATFORMS).map(([id, platform]) => [id, { serverUrl: platform.defaultServerUrl, streamKey: "" }])),
    // Guest invite links: { id, name, token, createdAt }. Anyone with the link can join as that guest.
    guests: [],
    // Virtual studio: uploaded backgrounds and desks ({ id, kind, name, type, size, file, uploadedAt })
    // stored with the media files, and named presets ({ id, name, config, updatedAt }).
    studioAssets: [],
    studioPresets: [],
  };
}

async function readStored() {
  if (pool) {
    await pool.query(
      "CREATE TABLE IF NOT EXISTS studio_state (id smallint PRIMARY KEY, data jsonb NOT NULL, updated_at timestamptz NOT NULL DEFAULT now())",
    );
    const { rows } = await pool.query("SELECT data FROM studio_state WHERE id = 1");
    return rows[0]?.data ?? null;
  }
  try {
    return JSON.parse(await readFile(dbFile, "utf8"));
  } catch (error) {
    if (error.code !== "ENOENT") throw error;
    return null;
  }
}

async function loadDb() {
  const fallback = defaultDb();
  const stored = await readStored();
  if (!stored) return fallback;
  return {
    ...fallback,
    ...stored,
    live: { ...fallback.live, ...stored.live },
    channel: { ...fallback.channel, ...stored.channel },
    settings: { ...fallback.settings, ...stored.settings, logo: { ...fallback.settings.logo, ...stored.settings?.logo } },
    restream: Object.fromEntries(Object.keys(PLATFORMS).map((id) => [id, { ...fallback.restream[id], ...stored.restream?.[id] }])),
  };
}

async function writeStored() {
  if (pool) {
    await pool.query(
      "INSERT INTO studio_state (id, data) VALUES (1, $1) ON CONFLICT (id) DO UPDATE SET data = EXCLUDED.data, updated_at = now()",
      [JSON.stringify(db)],
    );
    return;
  }
  await mkdir(dataDir, { recursive: true });
  const tmp = `${dbFile}.tmp`;
  await writeFile(tmp, JSON.stringify(db, null, 2));
  await rename(tmp, dbFile);
}

const db = await loadDb();
let saving = Promise.resolve();

function saveDb() {
  // Keep the queue alive after a failed write so later saves still run.
  saving = saving.catch(() => undefined).then(writeStored);
  return saving;
}

await saveDb();

// ---------- http helpers ----------

class HttpError extends Error {
  constructor(status, message) {
    super(message);
    this.status = status;
  }
}

function sendJson(response, status, body, headers = {}) {
  response.writeHead(status, { "Content-Type": "application/json", "Cache-Control": "no-store", ...headers });
  response.end(JSON.stringify(body));
}

async function readJson(request) {
  if (!String(request.headers["content-type"] || "").startsWith("application/json")) {
    throw new HttpError(415, "Expected a JSON body");
  }
  let size = 0;
  const chunks = [];
  for await (const chunk of request) {
    size += chunk.length;
    if (size > 256 * 1024) throw new HttpError(413, "Request body is too large");
    chunks.push(chunk);
  }
  try {
    const body = JSON.parse(Buffer.concat(chunks).toString("utf8") || "{}");
    if (!body || typeof body !== "object" || Array.isArray(body)) throw new Error();
    return body;
  } catch {
    throw new HttpError(400, "Malformed JSON body");
  }
}

function parseCookies(header = "") {
  return Object.fromEntries(
    header.split(";").map((part) => part.trim().split("=")).filter(([key, value]) => key && value).map(([key, value]) => [key, decodeURIComponent(value)]),
  );
}

function cookieHeader(value, maxAgeSeconds) {
  return [
    `${sessionCookie}=${value}`,
    "Path=/",
    "HttpOnly",
    "SameSite=Strict",
    `Max-Age=${maxAgeSeconds}`,
    secureCookie ? "Secure" : "",
  ].filter(Boolean).join("; ");
}

function clientIp(request) {
  // Behind Railway's edge proxy the socket address is the proxy, so use the client IP it forwards.
  if (onRailway && request.headers["x-real-ip"]) return String(request.headers["x-real-ip"]);
  return request.socket.remoteAddress || "unknown";
}

// ---------- validation ----------

function text(value, field, { min = 0, max }) {
  const result = typeof value === "string" ? value.trim() : "";
  if (result.length < min) throw new HttpError(400, `${field} is required`);
  if (result.length > max) throw new HttpError(400, `${field} must be ${max} characters or fewer`);
  return result;
}

function isoDate(value, field) {
  const date = new Date(typeof value === "string" ? value : "");
  if (Number.isNaN(date.getTime())) throw new HttpError(400, `${field} must be a valid date`);
  return date.toISOString();
}

function mediaUrl(value, field) {
  const result = text(value, field, { min: 1, max: 2048 });
  let url;
  try {
    url = new URL(result);
  } catch {
    throw new HttpError(400, `${field} must be a valid URL`);
  }
  if (url.protocol !== "http:" && url.protocol !== "https:") throw new HttpError(400, `${field} must use http or https`);
  return url.toString();
}

function minutes(value, field) {
  const result = Number(value ?? 0);
  if (!Number.isFinite(result) || result < 0 || result > 1440) throw new HttpError(400, `${field} must be between 0 and 1440 minutes`);
  return Math.round(result * 100) / 100;
}

// ---------- auth ----------

function digest(value) {
  return createHash("sha256").update(String(value)).digest();
}

function configuredCredentialsMatch(username, password) {
  const userOk = timingSafeEqual(digest(username), digest(studioUser));
  const passwordOk = timingSafeEqual(digest(password), digest(studioPassword));
  return userOk && passwordOk;
}

async function passwordMatches(password, encodedHash) {
  const [algorithm, saltText, hashText] = String(encodedHash).split("$");
  if (algorithm !== "scrypt" || !saltText || !hashText) return false;
  try {
    const expected = Buffer.from(hashText, "base64url");
    const actual = await scryptAsync(String(password), Buffer.from(saltText, "base64url"), expected.length);
    return expected.length === actual.length && timingSafeEqual(expected, actual);
  } catch {
    return false;
  }
}

async function authenticatedUser(username, password) {
  if (!pool) return configuredCredentialsMatch(username, password) ? studioUser : null;
  const { rows } = await pool.query(
    "SELECT username, password_hash FROM users WHERE username = $1 AND is_active = true LIMIT 1",
    [String(username)],
  );
  const user = rows[0];
  return user && await passwordMatches(password, user.password_hash) ? user.username : null;
}

function currentSession(request) {
  const token = parseCookies(request.headers.cookie)[sessionCookie];
  if (!token) return null;
  const session = sessions.get(token);
  if (!session) return null;
  if (session.expiresAt < Date.now()) {
    sessions.delete(token);
    return null;
  }
  return { token, ...session };
}

async function login(request, response) {
  const ip = clientIp(request);
  const failures = loginFailures.get(ip);
  if (failures && failures.count >= maxLoginFailures && failures.until > Date.now()) {
    throw new HttpError(429, "Too many failed attempts. Try again in a few minutes.");
  }

  const body = await readJson(request);
  const user = await authenticatedUser(body.username ?? "", body.password ?? "");
  if (!user) {
    const next = failures && failures.until > Date.now() ? failures.count + 1 : 1;
    loginFailures.set(ip, { count: next, until: Date.now() + loginLockMs });
    throw new HttpError(401, "Incorrect username or password");
  }

  loginFailures.delete(ip);
  const token = randomBytes(32).toString("base64url");
  sessions.set(token, { user, expiresAt: Date.now() + sessionTtlMs });
  sendJson(response, 200, { user }, { "Set-Cookie": cookieHeader(token, sessionTtlMs / 1000) });
}

// ---------- views ----------

const mediaStore = createMediaStore({ dir: mediaDir, maxUploadBytes, HttpError });

// Links and uploaded videos can play from the server; files kept in a studio browser can't.
function playableItems(items) {
  return (items ?? []).flatMap((item) => {
    if (item.url) return [{ ...item, input: item.url }];
    const media = item.mediaId && db.media.find((entry) => entry.id === item.mediaId);
    return media ? [{ ...item, input: mediaStore.pathOf(media), isLocal: true }] : [];
  });
}

// Breaks that have played all their videos, and the one playing now (it runs to the end).
const finishedBreaks = new Set();
let activeBreakId = null;
// A short break must not be missed between checks, so it may start up to a minute late.
const breakGraceMs = 60000;
const breakIsDue = (entry, now) => entry.start <= now && Date.now() < Math.max(Date.parse(entry.end), Date.parse(entry.start) + breakGraceMs);

// Each repeat of a break is its own occurrence, with an id made from the break and its start time,
// so every repeat plays once.
function breakOccurrences(fromMs, toMs) {
  return db.schedule
    .filter((entry) => entry.kind === "break")
    .flatMap((entry) => occurrences(entry, fromMs, toMs).map((time) => ({ ...entry, ...time, id: `${entry.id}@${time.start}`, seriesId: entry.id })))
    .sort((a, b) => a.start.localeCompare(b.start));
}

// What the server channel plays when nobody is live from the studio, in priority order:
// a due break (played once), a scheduled playlist slot, then the channel fill playlist.
// Live-show slots need the studio, so the fill keeps playing through them.
function playoutPlan() {
  if (db.live.isLive) return null;
  const now = new Date().toISOString();

  const breaks = breakOccurrences(Date.now() - 86400000, Date.now() + breakGraceMs);
  const running = activeBreakId && !finishedBreaks.has(activeBreakId) && breaks.find((entry) => entry.id === activeBreakId);
  const due = running || breaks.find((entry) => !finishedBreaks.has(entry.id) && breakIsDue(entry, now));
  const breakItems = due ? playableItems(due.items) : [];
  if (due && breakItems.length) {
    activeBreakId = due.id;
    return {
      key: `break:${due.id}`, kind: "break", id: due.id, title: due.title, playlistName: "Break", items: breakItems, loop: false,
      onFinished: () => {
        finishedBreaks.add(due.id);
        activeBreakId = null;
      },
    };
  }

  const slot = db.schedule.find((entry) => entry.kind === "playlist" && entry.start <= now && entry.end > now);
  const slotPlaylist = slot && (slot.items
    ? { name: slot.title, items: slot.items, updatedAt: slot.updatedAt ?? "" }
    : db.playlists.find((item) => item.id === slot.playlistId));
  const slotItems = playableItems(slotPlaylist?.items);
  if (slotItems.length) {
    return {
      key: `slot:${slot.id}:${slotPlaylist.updatedAt}`, kind: "slot", id: slot.id, title: slot.title, playlistName: slotPlaylist.name,
      items: slotItems, loop: true, alignTo: slot.start,
    };
  }

  const fill = db.channel.fillPlaylistId && db.playlists.find((item) => item.id === db.channel.fillPlaylistId);
  const fillItems = playableItems(fill?.items);
  if (fillItems.length) {
    return {
      key: `fill:${fill.id}:${fill.updatedAt}`, kind: "fill", id: fill.id, title: fill.name, playlistName: fill.name,
      items: fillItems, loop: true, resumeKey: `fill:${fill.id}`,
    };
  }
  return null;
}

// When the next break the server will play starts (ms), for the countdown shown before it.
function nextBreakAt() {
  const now = Date.now();
  const next = breakOccurrences(now, now + 86400000)
    .find((entry) => !finishedBreaks.has(entry.id) && Date.parse(entry.start) > now && playableItems(entry.items).length);
  return next ? Date.parse(next.start) : null;
}

const playout = startPlayout({
  getPlan: playoutPlan,
  nextBreakAt,
  publishUrl: () => `${playoutRtmpUrl}/${playoutStream}?key=${db.live.streamKey}`,
  ffmpegPath: process.env.FFMPEG_PATH || "ffmpeg",
});

// Where viewers and the TV apps play the channel from (…/<stream>.m3u8).
const hlsBaseUrl = () => db.settings.hlsBaseUrl || defaultHlsBaseUrl;
// The server address shown to encoders (OBS, vMix).
const rtmpUrl = () => db.settings.rtmpIngestUrl || defaultRtmpUrl;

function publicLive() {
  const { isLive, title, description, startedAt, encoderConnected } = db.live;
  const run = playout.status();
  // "starting" is the few seconds while the next programme loads: still the playlist for viewers, so
  // the apps don't flash OFF AIR between programmes.
  const source = isLive ? "live" : run.state === "playing" || run.state === "starting" ? "playlist" : "off";
  // A scheduled show takes over from the playlist, so its videos after that start aren't coming up.
  const now = new Date().toISOString();
  const nextShow = db.schedule.filter((entry) => entry.kind !== "break" && entry.start > now).map((entry) => entry.start).sort()[0];
  const upcoming = (run.upcoming ?? []).filter((item) => !nextShow || (item.start && item.start < nextShow));
  return {
    isLive,
    source,
    title,
    description,
    startedAt,
    encoderConnected,
    nowPlaying: source === "playlist" ? { slotTitle: run.slotTitle, itemTitle: run.itemTitle, nextItemTitle: run.nextItemTitle, upcoming } : null,
    // Every screen plays the channel feed, which carries the logo where the studio placed it.
    hlsUrl: `${hlsBaseUrl()}/${channelStream}.m3u8`,
  };
}

// What the channel feed relays right now: the live show once its encoder is sending, else the
// playlist playout while it plays, else nothing (the feed shows its slate).
const channelOutput = startChannelOutput({
  currentSource: () => {
    if (db.live.isLive && db.live.encoderConnected) return `${playoutRtmpUrl}/${db.live.streamName}`;
    if (!db.live.isLive && playout.status().state === "playing") return `${playoutRtmpUrl}/${playoutStream}`;
    return null;
  },
  logo: () => db.settings.logo,
  publishUrl: () => `${playoutRtmpUrl}/${channelStream}?key=${db.live.streamKey}`,
  ffmpegPath: process.env.FFMPEG_PATH || "ffmpeg",
});

// Pulls the studio's program output back out of SRS and sends it on to YouTube / Facebook.
const restreams = startRestreams({
  sourceUrl: () => `${playoutRtmpUrl}/${db.live.streamName}`,
  ffmpegPath: process.env.FFMPEG_PATH || "ffmpeg",
});

function restreamView() {
  return Object.fromEntries(Object.entries(PLATFORMS).map(([id, platform]) => {
    const { serverUrl, streamKey } = db.restream[id];
    // The stream key is write-only; the studio only sees its last few characters.
    return [id, { name: platform.name, serverUrl, streamKeySet: Boolean(streamKey), streamKeyHint: streamKey.slice(-4), ...restreams.status(id) }];
  }));
}

function findInvite(token) {
  return token ? db.guests.find((invite) => invite.token === token) ?? null : null;
}

function guestInvites() {
  const connected = guestRoom.connectedInvites();
  return db.guests.map((invite) => ({ ...invite, connected: connected.has(invite.id) }));
}

// Browsers find a direct path to each other with STUN. Some networks (strict company or hotel
// Wi-Fi, some mobile carriers) need a TURN relay as well, configured with these settings.
function iceServers() {
  const servers = [{ urls: ["stun:stun.l.google.com:19302", "stun:stun1.l.google.com:19302"] }];
  const turnUrls = (process.env.TURN_URLS || "").split(",").map((url) => url.trim()).filter(Boolean);
  if (turnUrls.length) servers.push({ urls: turnUrls, username: process.env.TURN_USERNAME || "", credential: process.env.TURN_CREDENTIAL || "" });
  return servers;
}

function restreamPlatform(id) {
  if (!Object.hasOwn(PLATFORMS, id)) throw new HttpError(404, "Unknown platform");
  return id;
}

function settingsView() {
  return {
    hlsBaseUrl: db.settings.hlsBaseUrl,
    rtmpIngestUrl: db.settings.rtmpIngestUrl,
    defaults: { hlsBaseUrl: defaultHlsBaseUrl, rtmpIngestUrl: defaultRtmpUrl },
    liveHlsUrl: `${hlsBaseUrl()}/${db.live.streamName}.m3u8`,
    playoutHlsUrl: `${hlsBaseUrl()}/${playoutStream}.m3u8`,
    channelHlsUrl: `${hlsBaseUrl()}/${channelStream}.m3u8`,
    channelFeed: channelOutput.status(),
    logo: db.settings.logo,
    streamName: db.live.streamName,
    live: studioLive(),
  };
}

// A blank URL means "use the default"; anything else must be a full URL of the given kind.
function urlSetting(value, field, pattern, hint) {
  const url = text(value, field, { max: 300 }).replace(/\/+$/, "");
  if (url && !pattern.test(url)) throw new HttpError(400, `${field} must start with ${hint}`);
  return url;
}

function studioLive() {
  return {
    ...publicLive(),
    // The studio's Preview monitor watches the encoder itself, before the channel feed.
    hlsUrl: `${hlsBaseUrl()}/${db.live.streamName}.m3u8`,
    streamName: db.live.streamName,
    streamKey: db.live.streamKey,
    rtmpUrl: rtmpUrl(),
    playout: playout.status(),
    switcherOutput: switcherOutput.status(),
    restream: restreamView(),
  };
}

// The studio sees each repeating break once, with its repeats from a day ago to two days ahead
// (the studio's switcher plays them from that list).
function scheduleView(entries, { withOccurrences = false } = {}) {
  const nowMs = Date.now();
  return [...entries]
    .sort((a, b) => a.start.localeCompare(b.start))
    .map((entry) => ({
      ...entry,
      playlistName: db.playlists.find((playlist) => playlist.id === entry.playlistId)?.name ?? null,
      ...(withOccurrences && entry.repeat && entry.repeat.frequency !== "once"
        ? { occurrences: occurrences(entry, nowMs - 86400000, nowMs + 2 * 86400000, 500), finished: seriesFinished(entry, nowMs) }
        : {}),
    }));
}

// How often a break plays. Days and times are in the studio's time zone.
function repeatInput(raw) {
  const frequency = FREQUENCIES.includes(raw?.frequency) ? raw.frequency : "once";
  if (frequency === "once") return null;
  const timeZone = typeof raw.timeZone === "string" && validTimeZone(raw.timeZone) ? raw.timeZone : "UTC";
  const weekdays = frequency === "weekly"
    ? [...new Set((Array.isArray(raw.weekdays) ? raw.weekdays : []).map(Number).filter((day) => Number.isInteger(day) && day >= 0 && day <= 6))].sort()
    : [];
  if (frequency === "weekly" && !weekdays.length) throw new HttpError(400, "Choose at least one day of the week");
  const everyMinutes = Number(raw.everyMinutes ?? 0);
  if (!Number.isInteger(everyMinutes) || everyMinutes < 0 || everyMinutes > 720 || (everyMinutes > 0 && everyMinutes < 5)) {
    throw new HttpError(400, "Repeat during the day must be every 5 to 720 minutes");
  }
  const untilTime = typeof raw.untilTime === "string" && /^([01]\d|2[0-3]):[0-5]\d$/.test(raw.untilTime) ? raw.untilTime : null;
  if (everyMinutes && !untilTime) throw new HttpError(400, "Choose the time the repeats stop each day");
  const endDate = typeof raw.endDate === "string" && raw.endDate ? raw.endDate : null;
  if (endDate && (!/^\d{4}-\d{2}-\d{2}$/.test(endDate) || Number.isNaN(Date.parse(endDate)))) throw new HttpError(400, "The end date must be a valid date");
  return { frequency, weekdays, everyMinutes, untilTime: everyMinutes ? untilTime : null, endDate, timeZone };
}

// ---------- schedule & playlists ----------

// Video items shared by playlists and scheduled breaks: a link, an uploaded video, or a file
// kept in a studio browser.
function itemsInput(rawItems, max) {
  if (!Array.isArray(rawItems)) throw new HttpError(400, "Items must be a list");
  if (rawItems.length > max) throw new HttpError(400, `Up to ${max} videos are allowed`);
  return rawItems.map((item, index) => {
    const label = `Item ${index + 1}`;
    const base = {
      id: typeof item?.id === "string" && item.id ? item.id : randomUUID(),
      title: text(item?.title, `${label} title`, { min: 1, max: 120 }),
      durationMinutes: minutes(item?.durationMinutes, `${label} duration`),
    };
    // A video uploaded to the server's media storage.
    if (item?.mediaId) {
      const media = db.media.find((entry) => entry.id === item.mediaId);
      if (!media) throw new HttpError(400, `${label}: the uploaded video no longer exists`);
      return { ...base, url: null, mediaId: media.id, fileName: media.name };
    }
    // A video file kept in the studio browser's IndexedDB: only that browser's switcher can play it.
    if (item?.fileId) {
      return {
        ...base,
        url: null,
        fileId: text(item.fileId, `${label} file`, { min: 1, max: 64 }),
        fileName: text(item.fileName, `${label} file name`, { max: 200 }),
      };
    }
    return { ...base, url: mediaUrl(item?.url, `${label} URL`) };
  });
}

function scheduleInput(body, ignoreId) {
  const title = text(body.title, "Title", { min: 1, max: 120 });
  const description = text(body.description, "Description", { max: 500 });
  const start = isoDate(body.start, "Start time");
  const kind = ["playlist", "break"].includes(body.kind) ? body.kind : "live";

  let end;
  let playlistId = null;
  let items;
  let repeat = null;
  if (kind === "break") {
    // A break plays its videos once; its end is when they're expected to finish.
    items = itemsInput(body.items, 50);
    if (!items.length) throw new HttpError(400, "Add at least one video to the break");
    // Unknown lengths (0) still reserve a minute so the break has a window to start in.
    const totalMinutes = items.reduce((sum, item) => sum + item.durationMinutes, 0) || 1;
    end = new Date(Date.parse(start) + totalMinutes * 60000).toISOString();
    repeat = repeatInput(body.repeat);
    if (repeat?.everyMinutes && repeat.everyMinutes < totalMinutes) {
      throw new HttpError(400, `The break is ${Math.ceil(totalMinutes)} minutes long, so it can't repeat every ${repeat.everyMinutes} minutes`);
    }
    if (repeat?.endDate && repeat.endDate < start.slice(0, 10)) throw new HttpError(400, "The end date is before the first break");
  } else {
    end = isoDate(body.end, "End time");
    if (end <= start) throw new HttpError(400, "End time must be after the start time");
    if (kind === "playlist" && body.source === "videos") {
      // Videos picked for this slot alone (links or uploads), looping until the slot ends.
      items = itemsInput(body.items, 200);
      if (!items.length) throw new HttpError(400, "Add at least one video to this slot");
    } else if (kind === "playlist") {
      playlistId = typeof body.playlistId === "string" ? body.playlistId : "";
      if (!db.playlists.some((playlist) => playlist.id === playlistId)) throw new HttpError(400, "Choose a playlist for this slot");
    }
  }

  // Breaks interrupt shows, so they may sit inside a show; they just can't overlap each other.
  const isBreak = (entry) => entry.kind === "break";
  if (kind === "break") {
    // Repeating breaks are compared over the next two months.
    const candidate = { start, end, repeat };
    const fromMs = Math.max(Date.now(), Date.parse(start)) - 86400000;
    for (const entry of db.schedule) {
      if (entry.id === ignoreId || !isBreak(entry)) continue;
      const overlap = firstOverlap(candidate, entry, fromMs, fromMs + 62 * 86400000);
      if (overlap) {
        const when = new Date(overlap.start).toLocaleString("en-US", { timeZone: repeat?.timeZone ?? entry.repeat?.timeZone ?? "UTC", dateStyle: "medium", timeStyle: "short" });
        throw new HttpError(409, `Overlaps with the break "${entry.title}" (${when})`);
      }
    }
  } else {
    const clash = db.schedule.find((entry) => entry.id !== ignoreId && !isBreak(entry) && entry.start < end && start < entry.end);
    if (clash) throw new HttpError(409, `Overlaps with "${clash.title}"`);
  }

  return {
    title, description, start, end, kind, playlistId, updatedAt: new Date().toISOString(),
    ...(items ? { items } : {}), ...(kind === "break" ? { repeat } : {}),
  };
}

// Virtual studio images: backgrounds can be any common picture; desks need transparency.
const ASSET_TYPES = {
  background: { types: ["image/jpeg", "image/png", "image/webp"], maxBytes: 15e6, typeError: "Backgrounds must be JPG, PNG or WebP images" },
  desk: { types: ["image/png", "image/webp"], maxBytes: 15e6, typeError: "Desks must be PNG (or WebP) images with a transparent background" },
};

function assetView({ id, kind, name, type, size, uploadedAt }) {
  return { id, kind, name, type, size, uploadedAt, url: `/api/studio/assets/${id}/file` };
}

// A preset is a name plus the studio's own settings object, which only the studio reads.
function presetInput(body) {
  const name = text(body.name, "Preset name", { min: 1, max: 60 });
  const config = body.config;
  if (!config || typeof config !== "object" || Array.isArray(config)) throw new HttpError(400, "The preset has no settings");
  if (JSON.stringify(config).length > 20000) throw new HttpError(400, "The preset's settings are too large");
  return { name, config };
}

function playlistInput(body) {
  const name = text(body.name, "Playlist name", { min: 1, max: 80 });
  return { name, items: itemsInput(body.items, 500) };
}

// Names of the playlists and breaks that use an uploaded video.
function mediaUsers(mediaId) {
  const uses = (items) => (items ?? []).some((item) => item.mediaId === mediaId);
  return [
    ...db.playlists.filter((playlist) => uses(playlist.items)).map((playlist) => playlist.name),
    ...db.schedule.filter((entry) => uses(entry.items)).map((entry) => `${entry.kind === "break" ? "break" : "slot"} "${entry.title}"`),
  ];
}

function findIndex(list, id, label) {
  const index = list.findIndex((item) => item.id === id);
  if (index === -1) throw new HttpError(404, `${label} not found`);
  return index;
}

async function mediaList() {
  const used = db.media.reduce((sum, media) => sum + media.size, 0);
  const { free } = await mediaStore.usage();
  return { items: db.media.map((media) => ({ ...media, usedBy: mediaUsers(media.id) })), used, free };
}

// ---------- SRS hooks ----------

// Configure SRS http_hooks on_publish / on_unpublish to point here (see infra/srs/srs.conf).
// SRS treats an HTTP 200 with code 0 as "allow"; anything else rejects the publisher.
async function srsHook(request, response, action) {
  const body = await readJson(request);
  // SRS sends the publisher's query string as `param` on both publish and unpublish.
  const key = new URLSearchParams(String(body.param || "").replace(/^\?/, "")).get("key") || "";
  const isEncoder = body.stream === db.live.streamName;
  if ((!isEncoder && body.stream !== playoutStream && body.stream !== channelStream) || !timingSafeEqual(digest(key), digest(db.live.streamKey))) {
    sendJson(response, 403, { code: 1 });
    return;
  }
  if (isEncoder) {
    db.live.encoderConnected = action === "publish";
    await saveDb();
    // Switch the channel feed to (or off) the live show right away.
    setImmediate(() => channelOutput.refresh());
  }
  sendJson(response, 200, { code: 0 });
}

// ---------- frontend ----------

const contentTypes = {
  ".html": "text/html; charset=utf-8",
  ".js": "text/javascript; charset=utf-8",
  ".css": "text/css; charset=utf-8",
  ".json": "application/json",
  ".svg": "image/svg+xml",
  ".png": "image/png",
  ".jpg": "image/jpeg",
  ".ico": "image/x-icon",
  ".webmanifest": "application/manifest+json",
  ".woff2": "font/woff2",
  // The virtual studio's background removal (MediaPipe runtime and model).
  ".wasm": "application/wasm",
  ".tflite": "application/octet-stream",
};

async function staticFile(pathname) {
  let decoded;
  try {
    decoded = decodeURIComponent(pathname);
  } catch {
    return null;
  }
  const file = path.resolve(staticDir, `.${decoded}`);
  if (!file.startsWith(staticDir + path.sep)) return null;
  const info = await stat(file).catch(() => null);
  return info?.isFile() ? file : null;
}

// Serves files from the frontend build, falling back to index.html so client-side routes like /studio load.
async function serveFrontend(request, response, pathname) {
  const isAsset = pathname.startsWith("/assets/");
  const file = (await staticFile(pathname)) ?? (isAsset ? null : await staticFile("/index.html"));
  if (!file) return false;
  response.writeHead(200, {
    "Content-Type": contentTypes[path.extname(file)] ?? "application/octet-stream",
    "Cache-Control": isAsset ? "public, max-age=31536000, immutable" : "no-cache",
    "X-Content-Type-Options": "nosniff",
  });
  if (request.method === "HEAD") response.end();
  else createReadStream(file).pipe(response);
  return true;
}

// ---------- routes ----------

// The public channel endpoints are read by the TV apps (Samsung, LG), which run from their own origin.
// They carry no cookies or private data, so any origin may read them.
const PUBLIC_READ = { "Access-Control-Allow-Origin": "*" };

const routes = [
  ["GET", "/health", false, (request, response) => sendJson(response, 200, { status: "ok" })],

  ["POST", "/api/auth/login", false, login],
  ["POST", "/api/auth/logout", false, (request, response) => {
    const session = currentSession(request);
    if (session) sessions.delete(session.token);
    sendJson(response, 200, { ok: true }, { "Set-Cookie": cookieHeader("", 0) });
  }],
  ["GET", "/api/auth/session", true, (request, response, { session }) => sendJson(response, 200, { user: session.user })],

  ["GET", "/api/live", false, (request, response) => sendJson(response, 200, publicLive(), PUBLIC_READ)],
  ["GET", "/api/schedule", false, (request, response) => {
    const now = new Date().toISOString();
    // Breaks are for the studio's automation, not the public programme guide.
    const listings = db.schedule.filter((entry) => entry.end > now && entry.kind !== "break").map(({ items, ...entry }) => entry);
    sendJson(response, 200, scheduleView(listings).slice(0, 50), PUBLIC_READ);
  }],

  ["POST", "/api/hooks/srs/on_publish", false, (request, response) => srsHook(request, response, "publish")],
  ["POST", "/api/hooks/srs/on_unpublish", false, (request, response) => srsHook(request, response, "unpublish")],

  ["GET", "/api/studio/live", true, (request, response) => sendJson(response, 200, studioLive())],
  ["POST", "/api/studio/live/start", true, async (request, response) => {
    const body = await readJson(request);
    db.live.title = text(body.title, "Broadcast title", { min: 1, max: 120 });
    db.live.description = text(body.description, "Description", { max: 500 });
    if (!db.live.isLive) db.live.startedAt = new Date().toISOString();
    db.live.isLive = true;
    await saveDb();
    playout.refresh();
    channelOutput.refresh();
    sendJson(response, 200, studioLive());
  }],
  ["POST", "/api/studio/live/stop", true, async (request, response) => {
    db.live.isLive = false;
    db.live.startedAt = null;
    await saveDb();
    playout.refresh();
    channelOutput.refresh();
    sendJson(response, 200, studioLive());
  }],
  ["GET", "/api/studio/settings", true, (request, response) => sendJson(response, 200, settingsView())],
  ["PUT", "/api/studio/settings", true, async (request, response) => {
    const body = await readJson(request);
    const hlsBaseUrl = urlSetting(body.hlsBaseUrl, "Playback URL", /^https?:\/\/[^\s/]+\S*$/i, "http:// or https://");
    const rtmpIngestUrl = urlSetting(body.rtmpIngestUrl, "Encoder server URL", /^rtmps?:\/\/[^\s/]+\S*$/i, "rtmp:// or rtmps://");
    const streamName = text(body.streamName, "Stream name", { min: 1, max: 64 });
    if (!/^[\w-]+$/.test(streamName)) throw new HttpError(400, "Stream name can only use letters, numbers, - and _");
    if (streamName === playoutStream || streamName === channelStream) throw new HttpError(400, `"${streamName}" is used by the server's own streams. Choose another stream name.`);
    if (streamName !== db.live.streamName) {
      // Encoders on the old name are no longer the channel's encoder.
      db.live.streamName = streamName;
      db.live.encoderConnected = false;
    }
    db.settings = { ...db.settings, hlsBaseUrl, rtmpIngestUrl };
    await saveDb();
    sendJson(response, 200, settingsView());
  }],
  ["PUT", "/api/studio/settings/logo", true, async (request, response) => {
    const body = await readJson(request);
    const positions = ["top-left", "top-right", "bottom-left", "bottom-right"];
    if (!positions.includes(body.position)) throw new HttpError(400, "Choose a corner for the logo");
    const number = (value, field, min, max) => {
      const result = Number(value);
      if (!Number.isFinite(result) || result < min || result > max) throw new HttpError(400, `${field} must be between ${min} and ${max}`);
      return Math.round(result * 10) / 10;
    };
    db.settings.logo = {
      enabled: body.enabled !== false,
      position: body.position,
      size: number(body.size, "Logo size", 5, 30),
      opacity: number(body.opacity, "Logo opacity", 20, 100),
      margin: number(body.margin, "Logo margin", 0, 10),
    };
    await saveDb();
    channelOutput.refresh();
    sendJson(response, 200, settingsView());
  }],
  ["POST", "/api/studio/live/key", true, async (request, response) => {
    db.live.streamKey = randomBytes(12).toString("hex");
    await saveDb();
    sendJson(response, 200, studioLive());
  }],

  ["PUT", /^\/api\/studio\/restream\/(\w+)$/, true, async (request, response, { params }) => {
    const id = restreamPlatform(params[0]);
    const body = await readJson(request);
    const serverUrl = text(body.serverUrl, "Server URL", { min: 1, max: 300 });
    if (!/^rtmps?:\/\/[^\s/]+/i.test(serverUrl)) throw new HttpError(400, "Server URL must start with rtmp:// or rtmps://");
    // Leaving the key blank keeps the saved one.
    const streamKey = text(body.streamKey, "Stream key", { max: 300 }) || db.restream[id].streamKey;
    if (/\s/.test(streamKey)) throw new HttpError(400, "Stream key can't contain spaces");
    db.restream[id] = { serverUrl, streamKey };
    await saveDb();
    sendJson(response, 200, studioLive());
  }],
  ["POST", /^\/api\/studio\/restream\/(\w+)\/start$/, true, (request, response, { params }) => {
    const id = restreamPlatform(params[0]);
    const settings = db.restream[id];
    if (!settings.streamKey) throw new HttpError(400, `Add your ${PLATFORMS[id].name} stream key in settings first`);
    restreams.start(id, settings);
    sendJson(response, 200, studioLive());
  }],
  ["POST", /^\/api\/studio\/restream\/(\w+)\/stop$/, true, (request, response, { params }) => {
    restreams.stop(restreamPlatform(params[0]));
    sendJson(response, 200, studioLive());
  }],

  ["GET", "/api/studio/assets", true, (request, response) => sendJson(response, 200, db.studioAssets.map(assetView))],
  ["POST", "/api/studio/assets", true, async (request, response) => {
    const kind = new URL(request.url, "http://localhost").searchParams.get("kind");
    if (!ASSET_TYPES[kind]) throw new HttpError(400, "Choose whether this is a background or a desk");
    if (db.studioAssets.filter((asset) => asset.kind === kind).length >= 60) throw new HttpError(400, `Delete some ${kind}s first (60 at most)`);
    const asset = { ...(await mediaStore.upload(request, ASSET_TYPES[kind])), kind };
    delete asset.durationSeconds;
    db.studioAssets.push(asset);
    await saveDb();
    sendJson(response, 201, assetView(asset));
  }],
  ["GET", /^\/api\/studio\/assets\/([\w-]+)\/file$/, true, async (request, response, { params }) => {
    await mediaStore.serve(request, response, db.studioAssets[findIndex(db.studioAssets, params[0], "Image")]);
  }],
  ["DELETE", /^\/api\/studio\/assets\/([\w-]+)$/, true, async (request, response, { params }) => {
    const index = findIndex(db.studioAssets, params[0], "Image");
    const users = db.studioPresets.filter((preset) => JSON.stringify(preset.config).includes(params[0])).map((preset) => preset.name);
    if (users.length) throw new HttpError(409, `This image is used by the preset${users.length > 1 ? "s" : ""}: ${users.join(", ")}`);
    const [asset] = db.studioAssets.splice(index, 1);
    await saveDb();
    await mediaStore.remove(asset);
    sendJson(response, 200, { ok: true });
  }],

  ["GET", "/api/studio/presets", true, (request, response) => sendJson(response, 200, db.studioPresets)],
  ["POST", "/api/studio/presets", true, async (request, response) => {
    if (db.studioPresets.length >= 50) throw new HttpError(400, "Delete some presets first (50 at most)");
    const preset = { id: randomUUID(), ...presetInput(await readJson(request)), updatedAt: new Date().toISOString() };
    db.studioPresets.push(preset);
    await saveDb();
    sendJson(response, 201, preset);
  }],
  ["PUT", /^\/api\/studio\/presets\/([\w-]+)$/, true, async (request, response, { params }) => {
    const index = findIndex(db.studioPresets, params[0], "Preset");
    db.studioPresets[index] = { id: params[0], ...presetInput(await readJson(request)), updatedAt: new Date().toISOString() };
    await saveDb();
    sendJson(response, 200, db.studioPresets[index]);
  }],
  ["DELETE", /^\/api\/studio\/presets\/([\w-]+)$/, true, async (request, response, { params }) => {
    db.studioPresets.splice(findIndex(db.studioPresets, params[0], "Preset"), 1);
    await saveDb();
    sendJson(response, 200, { ok: true });
  }],

  ["GET", "/api/studio/guests", true, (request, response) => sendJson(response, 200, guestInvites())],
  ["POST", "/api/studio/guests", true, async (request, response) => {
    const body = await readJson(request);
    if (db.guests.length >= 50) throw new HttpError(400, "Delete some old invites first (50 at most)");
    db.guests.push({ id: randomUUID(), name: text(body.name, "Guest name", { min: 1, max: 60 }), token: randomBytes(18).toString("base64url"), createdAt: new Date().toISOString() });
    await saveDb();
    sendJson(response, 201, guestInvites());
  }],
  ["DELETE", /^\/api\/studio\/guests\/([\w-]+)$/, true, async (request, response, { params }) => {
    db.guests.splice(findIndex(db.guests, params[0], "Invite"), 1);
    await saveDb();
    guestRoom.revoke(params[0]);
    sendJson(response, 200, guestInvites());
  }],
  // The guest page reads its own invite to greet the guest by name.
  ["GET", /^\/api\/guest\/([\w-]{16,64})$/, false, (request, response, { params }) => {
    const invite = findInvite(params[0]);
    if (!invite) throw new HttpError(404, "This invite link isn't valid any more. Ask the studio for a new one.");
    sendJson(response, 200, { name: invite.name });
  }],

  ["GET", "/api/studio/schedule", true, (request, response) => sendJson(response, 200, scheduleView(db.schedule, { withOccurrences: true }))],
  ["POST", "/api/studio/schedule", true, async (request, response) => {
    const entry = { id: randomUUID(), ...scheduleInput(await readJson(request)) };
    db.schedule.push(entry);
    await saveDb();
    sendJson(response, 201, entry);
  }],
  ["PUT", /^\/api\/studio\/schedule\/([\w-]+)$/, true, async (request, response, { params }) => {
    const index = findIndex(db.schedule, params[0], "Schedule entry");
    db.schedule[index] = { id: params[0], ...scheduleInput(await readJson(request), params[0]) };
    await saveDb();
    sendJson(response, 200, db.schedule[index]);
  }],
  ["DELETE", /^\/api\/studio\/schedule\/([\w-]+)$/, true, async (request, response, { params }) => {
    db.schedule.splice(findIndex(db.schedule, params[0], "Schedule entry"), 1);
    await saveDb();
    sendJson(response, 200, { ok: true });
  }],

  ["GET", "/api/studio/media", true, async (request, response) => sendJson(response, 200, await mediaList())],
  ["POST", "/api/studio/media", true, async (request, response) => {
    const media = await mediaStore.upload(request);
    db.media.push(media);
    await saveDb();
    sendJson(response, 201, media);
  }],
  ["GET", /^\/api\/studio\/media\/([\w-]+)\/file$/, true, async (request, response, { params }) => {
    await mediaStore.serve(request, response, db.media[findIndex(db.media, params[0], "Video")]);
  }],
  ["DELETE", /^\/api\/studio\/media\/([\w-]+)$/, true, async (request, response, { params }) => {
    const index = findIndex(db.media, params[0], "Video");
    const users = mediaUsers(params[0]);
    if (users.length) throw new HttpError(409, `This video is used in: ${users.join(", ")}`);
    const [media] = db.media.splice(index, 1);
    await saveDb();
    await mediaStore.remove(media);
    sendJson(response, 200, { ok: true });
  }],

  ["GET", "/api/studio/channel", true, (request, response) => sendJson(response, 200, db.channel)],
  ["PUT", "/api/studio/channel", true, async (request, response) => {
    const body = await readJson(request);
    const fillPlaylistId = typeof body.fillPlaylistId === "string" ? body.fillPlaylistId : "";
    if (fillPlaylistId && !db.playlists.some((playlist) => playlist.id === fillPlaylistId)) throw new HttpError(400, "That playlist doesn't exist");
    db.channel = { ...db.channel, fillPlaylistId };
    await saveDb();
    playout.refresh();
    sendJson(response, 200, db.channel);
  }],

  ["GET", "/api/studio/playlists", true, (request, response) => sendJson(response, 200, db.playlists)],
  ["POST", "/api/studio/playlists", true, async (request, response) => {
    const playlist = { id: randomUUID(), ...playlistInput(await readJson(request)), updatedAt: new Date().toISOString() };
    db.playlists.push(playlist);
    await saveDb();
    sendJson(response, 201, playlist);
  }],
  ["PUT", /^\/api\/studio\/playlists\/([\w-]+)$/, true, async (request, response, { params }) => {
    const index = findIndex(db.playlists, params[0], "Playlist");
    db.playlists[index] = { id: params[0], ...playlistInput(await readJson(request)), updatedAt: new Date().toISOString() };
    await saveDb();
    sendJson(response, 200, db.playlists[index]);
  }],
  ["DELETE", /^\/api\/studio\/playlists\/([\w-]+)$/, true, async (request, response, { params }) => {
    const index = findIndex(db.playlists, params[0], "Playlist");
    if (db.schedule.some((entry) => entry.playlistId === params[0])) {
      throw new HttpError(409, "This playlist is used in the schedule. Remove those slots first.");
    }
    if (db.channel.fillPlaylistId === params[0]) {
      throw new HttpError(409, "This playlist is the channel's off-air fill. Choose another fill on the Schedule tab first.");
    }
    db.playlists.splice(index, 1);
    await saveDb();
    sendJson(response, 200, { ok: true });
  }],
];

function matchRoute(method, pathname) {
  let pathExists = false;
  for (const [routeMethod, pattern, requiresAuth, handler] of routes) {
    const match = typeof pattern === "string" ? (pattern === pathname ? [] : null) : pathname.match(pattern)?.slice(1);
    if (!match) continue;
    pathExists = true;
    if (routeMethod === method) return { requiresAuth, handler, params: match };
  }
  return pathExists ? "method" : null;
}

const server = createServer(async (request, response) => {
  try {
    const { pathname } = new URL(request.url, "http://localhost");
    const route = matchRoute(request.method, pathname);
    if (route === "method") throw new HttpError(405, "Method not allowed");
    if (!route) {
      const canServePage = (request.method === "GET" || request.method === "HEAD") && !pathname.startsWith("/api/");
      if (canServePage && (await serveFrontend(request, response, pathname))) return;
      throw new HttpError(404, "Not found");
    }

    // Browsers can't send custom headers cross-site without a CORS preflight, which this server never grants.
    if (request.method !== "GET" && !pathname.startsWith("/api/hooks/") && request.headers["x-ggtv-studio"] !== "1") {
      throw new HttpError(403, "Missing studio request header");
    }

    const session = currentSession(request);
    if (route.requiresAuth && !session) throw new HttpError(401, "Sign in to the studio to continue");
    await route.handler(request, response, { params: route.params, session });
  } catch (error) {
    if (error instanceof HttpError) {
      sendJson(response, error.status, { error: error.message });
      return;
    }
    console.error(error);
    sendJson(response, 500, { error: "Internal server error" });
  }
});

// The browser switcher streams its program output here; it publishes as the live encoder.
// Studio WebSockets carry the session cookie, which browsers also send on cross-site handshakes,
// so they must come from our own origin.
function authorizeStudioSocket(request) {
  const session = currentSession(request);
  if (!session) return "401 Unauthorized";
  let originHost = null;
  try {
    originHost = new URL(request.headers.origin).host;
  } catch {
    return "403 Forbidden";
  }
  if (originHost !== request.headers.host) return "403 Forbidden";
  request.studioUser = session.user;
  return null;
}

const switcherOutput = attachSwitcherOutput(server, {
  path: "/api/studio/switcher/output",
  authorize: authorizeStudioSocket,
  publishUrl: () => `${playoutRtmpUrl}/${db.live.streamName}?key=${db.live.streamKey}`,
  ffmpegPath: process.env.FFMPEG_PATH || "ffmpeg",
});

const guestRoom = attachGuestRoom(server, {
  studioPath: "/api/studio/guests/signal",
  guestPath: "/api/guest/signal",
  authorizeStudio: authorizeStudioSocket,
  findInvite,
  iceServers,
});

const socketPaths = new Set(["/api/studio/switcher/output", "/api/studio/guests/signal", "/api/guest/signal"]);
server.on("upgrade", (request, socket) => {
  if (!socketPaths.has(new URL(request.url, "http://localhost").pathname)) socket.destroy();
});

server.listen(port, () => {
  console.log(`Node backend listening on http://localhost:${port} (storage: ${pool ? "postgres" : dbFile})`);
});

for (const signal of ["SIGTERM", "SIGINT"]) {
  process.on(signal, () => {
    playout.shutdown();
    switcherOutput.shutdown();
    restreams.shutdown();
    channelOutput.shutdown();
    guestRoom.shutdown();
    server.close(() => process.exit(0));
    setTimeout(() => process.exit(0), 3000).unref();
  });
}
