import { createServer } from "node:http";
import { createHash, createHmac, randomBytes, randomInt, randomUUID, scrypt, timingSafeEqual } from "node:crypto";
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
import { attachChatRoom } from "./chatRoom.js";
import { DEFAULT_LOGO, probeStream, startChannelOutput } from "./channelOutput.js";
import { FREQUENCIES, occurrences, seriesFinished, validTimeZone } from "./breakRepeat.js";
import { pickUpNext } from "./upNext.js";
import { codeEmail, createMailer, inviteEmail } from "./mailer.js";
import { startViewers, VIEWER_KEEP_DAYS } from "./viewers.js";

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
// However much it is used, a sign-in ends after this long.
const sessionMaxMs = 7 * 24 * 60 * 60 * 1000;
// Studio sign-ins, by a hash of their cookie. Saved with the studio data so a restart or deploy
// doesn't sign everyone out in the middle of a show.
const sessions = new Map();
const loginFailures = new Map();
const maxLoginFailures = 5;
const loginLockMs = 15 * 60 * 1000;
// Studio tabs an admin can give a staff member. Overview is open to everyone signed in;
// Settings and Staff are admin-only.
const STAFF_PAGES = ["live", "preview", "schedule", "playlists", "guests", "virtual", "chat"];

// Program hosts sign in from their emailed link with a 6-digit code sent to the same address.
const DAY_MS = 86400000;
const hostCookie = "ggtv_host";
const hostSessionTtlMs = 2 * 60 * 60 * 1000;
const hostSessions = new Map();
const hostCodes = new Map();
const hostCodeTtlMs = 10 * 60 * 1000;
const hostCodeMinGapMs = 60 * 1000;
const hostCodesPerHour = 5;
const hostCodeTries = 5;
// Hosts can't upload or remove a program from this long before it airs until it has ended.
const programLockMs = (Number(process.env.PROGRAM_LOCK_MINUTES) || 60) * 60000;
// A host's file is cleared this long after the airing it was for, freeing the host to upload the next one.
const programClearAfterMs = 5 * 60000;
const mailer = createMailer();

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
    // Staff studio logins: { id, name, username, passwordHash, permissions, active, createdAt, lastLoginAt }.
    staff: [],
    // Studio sign-ins: { id, user, role, staffId, createdAt, expiresAt }. The id is a hash, never the cookie itself.
    sessions: [],
    // Virtual studio: uploaded backgrounds and desks ({ id, kind, name, type, size, file, uploadedAt })
    // stored with the media files, and named presets ({ id, name, config, updatedAt }).
    studioAssets: [],
    studioPresets: [],
    // Whether viewers can use the live chat. The messages themselves are never saved here.
    chat: { open: false },
    // Scrambles viewers' IP addresses for the analytics, so the addresses themselves are never stored.
    viewerSecret: randomBytes(32).toString("hex"),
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

for (const { id, ...session } of db.sessions) if (session.expiresAt > Date.now()) sessions.set(id, session);

function saveSessions() {
  const nowMs = Date.now();
  for (const [id, session] of sessions) if (session.expiresAt < nowMs) sessions.delete(id);
  db.sessions = [...sessions].map(([id, session]) => ({ id, ...session }));
  return saveDb();
}

const viewers = await startViewers({ pool, dataDir, secret: db.viewerSecret });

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

// The host sign-in cookie is only sent to the host's own API.
function hostCookieHeader(value, maxAgeSeconds) {
  return [
    `${hostCookie}=${value}`,
    "Path=/api/host",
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

async function adminUser(username, password) {
  if (!pool) return configuredCredentialsMatch(username, password) ? studioUser : null;
  const { rows } = await pool.query(
    "SELECT username, password_hash FROM users WHERE username = $1 AND is_active = true LIMIT 1",
    [String(username)],
  );
  const user = rows[0];
  return user && await passwordMatches(password, user.password_hash) ? user.username : null;
}

// Admins sign in from the users table (or STUDIO_USERNAME/PASSWORD); staff from the studio's staff list.
async function authenticatedUser(username, password) {
  const admin = await adminUser(username, password);
  if (admin) return { user: admin, role: "admin", staffId: null };
  const staff = db.staff.find((member) => member.username === String(username).trim().toLowerCase());
  if (!staff?.active || !(await passwordMatches(password, staff.passwordHash))) return null;
  return { user: staff.username, role: "staff", staffId: staff.id };
}

// Keyed with the configured studio password, so changing that signs everyone out.
function sessionId(cookie) {
  return createHmac("sha256", configuredStudioPassword || "ggtv").update(cookie).digest("hex");
}

// A sign-in that is being used keeps going, up to sessionMaxMs, so it doesn't run out during a show.
async function renewSession(request, response, session) {
  const nowMs = Date.now();
  const stored = sessions.get(session.token);
  const expiresAt = Math.min(nowMs + sessionTtlMs, stored.createdAt + sessionMaxMs);
  if (expiresAt - stored.expiresAt < sessionTtlMs / 12) return;
  stored.expiresAt = expiresAt;
  response.setHeader("Set-Cookie", cookieHeader(parseCookies(request.headers.cookie)[sessionCookie], Math.floor((expiresAt - nowMs) / 1000)));
  await saveSessions();
}

// A staff member's access is read on every request, so changes and removals apply at once.
function currentSession(request) {
  const cookie = parseCookies(request.headers.cookie)[sessionCookie];
  if (!cookie) return null;
  const token = sessionId(cookie);
  const session = sessions.get(token);
  if (!session) return null;
  if (session.expiresAt < Date.now()) {
    sessions.delete(token);
    return null;
  }
  if (session.role !== "staff") return { token, ...session, name: session.user, permissions: [...STAFF_PAGES] };
  const staff = db.staff.find((member) => member.id === session.staffId);
  if (!staff?.active) {
    sessions.delete(token);
    return null;
  }
  return { token, ...session, user: staff.username, name: staff.name, permissions: staff.permissions };
}

// access: true = anyone signed in, "admin" = admins only, a tab name or list = staff with one of those tabs.
function allowed(session, access) {
  if (!session) return false;
  if (session.role === "admin" || access === true) return true;
  if (access === "admin") return false;
  return [access].flat().some((page) => session.permissions.includes(page));
}

function sessionView(session) {
  return { user: session.user, name: session.name, role: session.role, permissions: session.permissions };
}

function endStaffSessions(staffId) {
  for (const [token, session] of sessions) {
    if (session.staffId !== staffId) continue;
    sessions.delete(token);
    // Their studio may still be sending video.
    switcherOutput.disconnect(token);
  }
  db.sessions = db.sessions.filter((session) => session.staffId !== staffId);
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
  sessions.set(sessionId(token), { ...user, createdAt: Date.now(), expiresAt: Date.now() + sessionTtlMs });
  const staff = user.staffId && db.staff.find((member) => member.id === user.staffId);
  if (staff) {
    staff.lastLoginAt = new Date().toISOString();
  }
  await saveSessions();
  const session = currentSession({ headers: { cookie: `${sessionCookie}=${token}` } });
  sendJson(response, 200, sessionView(session), { "Set-Cookie": cookieHeader(token, sessionTtlMs / 1000) });
}

// ---------- staff ----------

function staffView({ passwordHash, ...member }) {
  return member;
}

async function usernameTaken(username, exceptId) {
  if (username === studioUser.toLowerCase()) return true;
  if (db.staff.some((member) => member.username === username && member.id !== exceptId)) return true;
  if (!pool) return false;
  const { rows } = await pool.query("SELECT 1 FROM users WHERE lower(username) = $1 LIMIT 1", [username]);
  return rows.length > 0;
}

// Validates a staff form. The password is optional when editing (blank keeps the current one).
async function staffInput(body, existing) {
  const name = text(body.name, "Name", { min: 1, max: 80 });
  const username = text(body.username, "Username", { min: 3, max: 40 }).toLowerCase();
  if (!/^[a-z0-9._-]+$/.test(username)) throw new HttpError(400, "Username can use letters, numbers, dots, dashes and underscores only");
  if (await usernameTaken(username, existing?.id)) throw new HttpError(409, "That username is already in use");
  if (!Array.isArray(body.permissions)) throw new HttpError(400, "Choose the tabs this person can use");
  const permissions = STAFF_PAGES.filter((page) => body.permissions.includes(page));
  const password = typeof body.password === "string" ? body.password : "";
  if (password && (password.length < 8 || password.length > 200)) throw new HttpError(400, "Password must be 8 to 200 characters");
  return {
    name,
    username,
    permissions,
    active: body.active !== false,
    ...(password ? { passwordHash: await hashPassword(password) } : {}),
  };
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

const repeats = (entry) => Boolean(entry.repeat && entry.repeat.frequency !== "once");

// The airing a host's file is for: the first one that starts after it was uploaded.
function programTarget(entry) {
  const file = entry.items?.[0];
  if (entry.kind !== "program" || !file?.uploadedAt) return null;
  const fromMs = Date.parse(file.uploadedAt);
  const time = occurrences(entry, fromMs, fromMs + 400 * DAY_MS, 3).find((item) => Date.parse(item.start) > fromMs);
  return time ? { start: time.start, end: showEnd(time.start, runningMinutes(entry.items)) } : null;
}

// The program's airing on now, or else its next one.
function nextAiring(entry, nowMs = Date.now()) {
  return airTimes(entry, nowMs, nowMs + 400 * DAY_MS, 1)[0] ?? null;
}

// The next airing that hasn't started yet: the one a newly added video is for.
function upcomingAiring(entry, nowMs = Date.now()) {
  return occurrences(entry, nowMs, nowMs + 400 * DAY_MS, 3).find((time) => Date.parse(time.start) > nowMs) ?? null;
}

// How long a program's video can be at an airing: until the next event scheduled after it starts
// (breaks inside don't count). Null when nothing follows within two days.
function programRoom(entry, startIso) {
  const startMs = Date.parse(startIso);
  let next = null;
  for (const other of db.schedule) {
    if (other.id === entry.id || other.kind === "break") continue;
    const time = airTimes(other, startMs, startMs + 2 * DAY_MS, 3).find((item) => Date.parse(item.start) >= startMs);
    if (time && (!next || time.start < next.start)) next = { start: time.start, title: other.title };
  }
  if (!next) return null;
  const nextMs = Date.parse(next.start);
  return { ...next, minutes: Math.max(0, (nextMs - startMs - breakTimeBetween(startMs, nextMs)) / 60000) };
}

// Why a video of this length doesn't fit the program's next airing, if it doesn't.
function programTooLong(entry, seconds, ending) {
  const air = upcomingAiring(entry);
  const room = air && programRoom(entry, air.start);
  if (!room || seconds <= room.minutes * 60 + 60) return null;
  const clock = new Date(room.start).toLocaleTimeString("en-US", { timeZone: entry.timeZone || "UTC", hour: "numeric", minute: "2-digit" });
  return `That video is ${Math.ceil(seconds / 60)} minutes long, but "${room.title}" starts at ${clock}, ${Math.floor(room.minutes)} minutes after the program. ${ending}`;
}

// ---------- movies and programs ----------

// A movie or program has a start time only and plays once to its end. Breaks inside it pause it,
// so it ends that much later. A program's length is its video's, at the airing the video is for.
const finishedShows = new Set();
let activeShowId = null;

const runningMinutes = (items) => (items ?? []).reduce((sum, item) => sum + item.durationMinutes, 0);

// A program airing without a video holds a minute in the schedule; the fill playlist plays then.
function programMinutes(entry, start) {
  return programTarget(entry)?.start === start ? runningMinutes(entry.items) || 1 : 1;
}

// How long breaks take up between two times (ms).
function breakTimeBetween(fromMs, toMs) {
  return toMs <= fromMs ? 0 : breakOccurrences(fromMs, toMs)
    .reduce((sum, time) => sum + Math.max(0, Math.min(toMs, Date.parse(time.end)) - Math.max(fromMs, Date.parse(time.start))), 0);
}

// When a movie or program of this many minutes starting at this time is over, with the breaks inside it.
function showEnd(start, minutes) {
  const startMs = Date.parse(start);
  const lengthMs = minutes * 60000;
  let endMs = startMs + lengthMs;
  for (let round = 0; round < 30; round += 1) {
    const next = startMs + lengthMs + breakTimeBetween(startMs, endMs);
    if (next === endMs) break;
    endMs = next;
  }
  return new Date(endMs).toISOString();
}

const showMinutes = (entry, start) => entry.kind === "program" ? programMinutes(entry, start) : runningMinutes(entry.items);
const airingEnd = (entry, start) => showEnd(start, showMinutes(entry, start));

// The times an entry is on air that overlap [fromMs, toMs), counting the breaks inside movies and programs.
function airTimes(entry, fromMs, toMs, limit) {
  if (entry.kind !== "movie" && entry.kind !== "program") return occurrences(entry, fromMs, toMs, limit);
  // Breaks can stretch a movie into the window, so look back further for its start.
  return occurrences(entry, fromMs - DAY_MS / 2, toMs, limit && limit + 200)
    .map((time) => ({ start: time.start, end: airingEnd(entry, time.start) }))
    .filter((time) => Date.parse(time.end) > fromMs)
    .slice(0, limit);
}

// A movie airing, or a program airing that has its video.
const playsAt = (entry, start) => entry.kind === "movie" || programTarget(entry)?.start === start;

// The movie or program that should be on now: the one under way until it has played to its end
// (even if that runs past its time), else one whose time it is.
function currentShow(nowMs) {
  const airings = db.schedule
    .filter((entry) => entry.kind === "movie" || (entry.kind === "program" && entry.items?.length))
    .flatMap((entry) => occurrences(entry, nowMs - DAY_MS, nowMs + 1).map(({ start }) => ({ entry, start, id: `${entry.id}@${start}` })))
    .filter((airing) => !finishedShows.has(airing.id) && playsAt(airing.entry, airing.start));
  return airings.find((airing) => airing.id === activeShowId)
    ?? airings.find((airing) => Date.parse(airingEnd(airing.entry, airing.start)) > nowMs)
    ?? null;
}

// A live show takes the channel over. The movie or program it interrupted carries on afterwards
// only if its time isn't over by then.
function releaseShowDuringLive() {
  if (!activeShowId) return;
  const show = currentShow(Date.now());
  if (show?.id === activeShowId && Date.parse(airingEnd(show.entry, show.start)) > Date.now()) return;
  finishedShows.add(activeShowId);
  activeShowId = null;
}

// What the server channel plays when nobody is live from the studio, in priority order:
// a due break (played once), a movie or program video (played once, to its end), a scheduled
// playlist slot, then the channel fill playlist.
// Live-show slots need the studio, so the fill keeps playing through them.
function playoutPlan() {
  if (db.live.isLive) {
    releaseShowDuringLive();
    return null;
  }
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

  // Without a video a program's airing plays the fill playlist.
  const show = currentShow(Date.now());
  const showItems = show ? playableItems(show.entry.items) : [];
  if (showItems.length) {
    const { kind, title } = show.entry;
    const startMs = Date.parse(show.start);
    activeShowId = show.id;
    return {
      key: `${kind}:${show.id}:${showItems.map((item) => item.mediaId ?? item.url).join("|")}`, kind, id: show.id,
      title, playlistName: kind === "movie" ? "Movie" : title, items: showItems.map((item) => ({ ...item, playToEnd: true })), loop: false,
      resumeKey: `${kind}:${show.id}`, elapsedSec: (Date.now() - startMs - breakTimeBetween(startMs, Date.now())) / 1000,
      onFinished: () => {
        finishedShows.add(show.id);
        activeShowId = null;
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
  logo: () => db.settings.logo,
  publishUrl: () => `${playoutRtmpUrl}/${playoutStream}?key=${db.live.streamKey}`,
  ffmpegPath: process.env.FFMPEG_PATH || "ffmpeg",
});

// Where viewers and the TV apps play the channel from (…/<stream>.m3u8).
const hlsBaseUrl = () => db.settings.hlsBaseUrl || defaultHlsBaseUrl;
// The server address shown to encoders (OBS, vMix).
const rtmpUrl = () => db.settings.rtmpIngestUrl || defaultRtmpUrl;

// Shows in the programme guide: one-off slots, and each airing of a repeating program in the
// next two weeks. Breaks are for the automation, not the guide. A movie's end includes the breaks in
// it, unless only the start times are needed.
function guideEntries(nowMs, { ends = true } = {}) {
  const times = ends ? airTimes : occurrences;
  return db.schedule
    .filter((entry) => entry.kind !== "break")
    .flatMap((entry) => repeats(entry)
      ? times(entry, nowMs, nowMs + 14 * DAY_MS, 100).map((time) => ({ ...entry, ...time, id: `${entry.id}@${time.start}`, seriesId: entry.id }))
      : times(entry, nowMs, Infinity, 1).map((time) => ({ ...entry, ...time })))
    .sort((a, b) => a.start.localeCompare(b.start));
}

// What the website and apps say is on. The TV apps bring up their info bar whenever this changes, so
// it stays the same all through a break (however many videos it has): viewers see only the countdown
// and the ads. It is also held just before and after a break, because the apps check every 10 to 15
// seconds and the picture reaches them a little late, so a change then would show over the ads.
const holdBeforeBreakMs = 30000;
const holdAfterBreakMs = 20000;
let shownNow = null;
let shownNext = null; // what is on after shownNow: they change together
let lastBreakMs = 0;

function updateShownNow() {
  const run = playout.status();
  if (db.live.isLive || !["playing", "starting"].includes(run.state)) {
    shownNow = null;
    shownNext = null;
    return;
  }
  const nowMs = Date.now();
  if (run.kind === "break") {
    lastBreakMs = nowMs;
    if (!shownNow) {
      shownNow = { slotTitle: "GGTV", itemTitle: null };
      shownNext = upNext();
    }
    return;
  }
  // Between two programmes nothing has a title yet: keep the last one until the next is on.
  if (shownNow && run.state === "starting") return;
  // At a show's start and end the schedule is a moment ahead of the player: wait for it to switch.
  const show = currentShow(nowMs);
  const showIsDue = Boolean(show && playableItems(show.entry.items).length);
  if (shownNow && showIsDue !== (run.kind === "movie" || run.kind === "program")) return;
  const next = { slotTitle: run.slotTitle, itemTitle: run.itemTitle };
  const sameProgramme = shownNow && shownNow.slotTitle === next.slotTitle && shownNow.itemTitle === next.itemTitle;
  if (shownNow && !sameProgramme) {
    const breakAt = nextBreakAt();
    if (nowMs - lastBreakMs < holdAfterBreakMs || (shownNow.itemTitle && breakAt !== null && breakAt - nowMs < holdBeforeBreakMs)) return;
  }
  shownNow = next;
  shownNext = upNext();
}

setInterval(updateShownNow, 1000);

// The day "up next" covers is the channel's own, wherever the viewer is.
const channelTimeZone = process.env.CHANNEL_TIME_ZONE || "America/New_York";

// When the show on now ends (ms), Infinity for a live show with no slot in the schedule, or null while
// the playlist is on. A program without its video never takes over from the playlist.
function currentShowEnd(nowMs) {
  const slotEnd = (isSlot) => {
    const slot = db.schedule.filter(isSlot).flatMap((entry) => occurrences(entry, nowMs, nowMs + 1, 1))[0];
    return slot ? Date.parse(slot.end) : null;
  };
  if (db.live.isLive) return slotEnd((entry) => !["break", "playlist", "movie", "program"].includes(entry.kind)) ?? Infinity;
  const show = currentShow(nowMs);
  return show ? Date.parse(airingEnd(show.entry, show.start)) : slotEnd((entry) => entry.kind === "playlist");
}

let upNextCache = { atMs: 0, item: null };

// Asked for by every viewer's app, so worked out at most once a second.
function upNext() {
  const nowMs = Date.now();
  if (nowMs - upNextCache.atMs < 1000) return upNextCache.item;
  const shows = db.schedule
    .filter((entry) => entry.kind !== "break")
    .flatMap((entry) => occurrences(entry, nowMs, nowMs + DAY_MS, 300).map(({ start }) => ({ title: entry.title, start })));
  const fill = db.channel.fillPlaylistId && db.playlists.find((item) => item.id === db.channel.fillPlaylistId);
  const playlistTitle = playableItems(fill?.items).length ? fill.name : null;
  const item = pickUpNext({ nowMs, timeZone: channelTimeZone, shows, currentEnd: currentShowEnd(nowMs), playlistTitle });
  upNextCache = { atMs: nowMs, item };
  return item;
}

function publicLive() {
  const { isLive, title, description, startedAt, encoderConnected } = db.live;
  const run = playout.status();
  // "starting" is the few seconds while the next programme loads: still the playlist for viewers, so
  // the apps don't flash OFF AIR between programmes.
  const source = isLive ? "live" : run.state === "playing" || run.state === "starting" ? "playlist" : "off";
  if (source === "playlist" && !shownNow) updateShownNow();
  const next = source === "playlist" ? shownNext : upNext();
  return {
    isLive,
    source,
    title,
    description,
    startedAt,
    encoderConnected,
    // Apps from before `upNext` read the next item from nowPlaying.
    nowPlaying: source === "playlist" && shownNow
      ? { ...shownNow, nextItemTitle: next?.title ?? null, upcoming: next ? [next] : [] }
      : null,
    upNext: next,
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
  // The playout draws the logo itself, so playlists are only encoded once.
  isFinished: (source) => source === `${playoutRtmpUrl}/${playoutStream}`,
  logo: () => db.settings.logo,
  publishUrl: () => `${playoutRtmpUrl}/${channelStream}?key=${db.live.streamKey}`,
  ffmpegPath: process.env.FFMPEG_PATH || "ffmpeg",
  // The live show's stream broke off without SRS saying the encoder left: check it is still there.
  onDrop: (source) => {
    if (source && db.live.isLive && db.live.encoderConnected) verifyEncoder().catch((error) => console.error("Encoder check failed:", error));
  },
});

// SRS tells us when the encoder starts and stops, but a stop is missed if it happens while this
// server restarts. So after a restart, or when the live relay breaks off, look at the stream itself.
// `encoderEvents` counts what SRS has told us: its word always wins over a check under way.
let encoderEvents = 0;
let verifyingEncoder = false;
const encoderCheckGapMs = 5000;
const encoderChecks = 8;

async function verifyEncoder() {
  if (verifyingEncoder) return;
  verifyingEncoder = true;
  const events = encoderEvents;
  try {
    for (let misses = 0; misses < encoderChecks;) {
      const sending = await probeStream(`${playoutRtmpUrl}/${db.live.streamName}`, process.env.FFMPEG_PATH || "ffmpeg");
      if (events !== encoderEvents || sending === null) return;
      if (!sending) misses += 1;
      // One miss can be a hiccup; two in a row means nobody is sending. Keep looking for a while after.
      const connected = sending || (misses < 2 && db.live.encoderConnected);
      if (connected !== db.live.encoderConnected) {
        db.live.encoderConnected = connected;
        console.warn(connected ? "The live encoder is sending." : "The live encoder is no longer sending.");
        await saveDb();
        channelOutput.refresh();
      }
      if (sending) return;
      await new Promise((resolve) => setTimeout(resolve, encoderCheckGapMs));
      if (events !== encoderEvents) return;
    }
  } finally {
    verifyingEncoder = false;
  }
}

if (db.live.encoderConnected) verifyEncoder().catch((error) => console.error("Encoder check failed:", error));

// Sends the channel feed on to YouTube / Facebook, so they carry the same logo as the website and apps.
const restreams = startRestreams({
  sourceUrl: () => `${playoutRtmpUrl}/${channelStream}`,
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

// Checks and stores the channel logo (Settings → Logo, or TAKE LOGO in Go Live), then redraws the feed.
async function saveLogo(body) {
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
    .map((entry) => {
      // A program's file plays at one airing only; the others have nothing to play.
      const target = withOccurrences && entry.kind === "program" ? programTarget(entry) : null;
      const withFile = (time) => entry.kind === "program" ? { ...time, items: target?.start === time.start ? entry.items : [] } : time;
      return {
        ...entry,
        // The studio sees when a movie or program really ends, with the breaks inside it.
        ...(withOccurrences && (entry.kind === "movie" || entry.kind === "program") ? { end: airingEnd(entry, entry.start) } : {}),
        playlistName: db.playlists.find((playlist) => playlist.id === entry.playlistId)?.name ?? null,
        ...(withOccurrences && entry.kind === "program" ? { fileAirsAt: target?.start ?? null, nextAiring: nextAiring(entry, nowMs), ...(repeats(entry) ? {} : { items: withFile({ start: entry.start }).items }) } : {}),
        ...(withOccurrences && repeats(entry)
          ? { occurrences: airTimes(entry, nowMs - 86400000, nowMs + 2 * 86400000, 500).map(withFile), finished: seriesFinished(entry, nowMs) }
          : {}),
      };
    });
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

function hostEmailInput(value) {
  const email = text(value, "Host email", { min: 1, max: 254 });
  if (!/^[^\s@<>()",;:]+@[^\s@<>()",;:]+\.[^\s@<>()",;:]+$/.test(email)) throw new HttpError(400, "Enter the host's email address, like name@example.com");
  return email;
}

// Where a new entry first clashes with one already scheduled, if it does: the time on air of the
// existing one. A one-off is checked against every airing of the other; two repeating ones over the
// next two months.
function timeTaken(candidate, entry) {
  if (!repeats(candidate)) {
    const own = airTimes(candidate, Date.parse(candidate.start) - 1, Infinity, 1)[0];
    return own ? airTimes(entry, Date.parse(own.start), Date.parse(own.end), 1)[0] ?? null : null;
  }
  if (!repeats(entry)) {
    const other = airTimes(entry, Date.parse(entry.start) - 1, Infinity, 1)[0];
    return other && airTimes(candidate, Date.parse(other.start), Date.parse(other.end), 1).length ? other : null;
  }
  const fromMs = Math.max(Date.now(), Date.parse(candidate.start)) - DAY_MS;
  const left = airTimes(candidate, fromMs, fromMs + 62 * DAY_MS);
  const right = airTimes(entry, fromMs, fromMs + 62 * DAY_MS);
  for (let i = 0, j = 0; i < left.length && j < right.length;) {
    if (left[i].start < right[j].end && right[j].start < left[i].end) return right[j];
    if (left[i].end <= right[j].end) i += 1;
    else j += 1;
  }
  return null;
}

// e.g. "That time is taken by "Sunday Worship" (Sun, Dec 20, 9:00 AM to 10:30 AM). Choose another time."
function timeTakenMessage(entry, time, timeZone) {
  const day = (iso) => new Date(iso).toLocaleDateString("en-US", { timeZone, weekday: "short", month: "short", day: "numeric" });
  const clock = (iso) => new Date(iso).toLocaleTimeString("en-US", { timeZone, hour: "numeric", minute: "2-digit" });
  const until = `${day(time.end) === day(time.start) ? "" : `${day(time.end)}, `}${clock(time.end)}`;
  return `That time is taken by ${entry.kind === "break" ? "the break " : ""}"${entry.title}" (${day(time.start)}, ${clock(time.start)} to ${until}). Choose another time.`;
}

function scheduleInput(body, ignoreId) {
  const title = text(body.title, "Title", { min: 1, max: 120 });
  const description = text(body.description, "Description", { max: 500 });
  const start = isoDate(body.start, "Start time");
  const kind = ["playlist", "break", "program", "movie"].includes(body.kind) ? body.kind : "live";
  const existing = ignoreId ? db.schedule.find((entry) => entry.id === ignoreId) : null;

  let end;
  let playlistId = null;
  let items;
  let repeat = null;
  let program = {};
  if (kind === "break" || kind === "movie") {
    // A break or movie plays its videos once; its end is when they're expected to finish.
    items = itemsInput(body.items, 50);
    if (!items.length) throw new HttpError(400, `Add at least one video to the ${kind}`);
    const unknown = kind === "movie" && items.find((item) => !item.durationMinutes);
    if (unknown) throw new HttpError(400, `Enter how many minutes "${unknown.title}" is, so the schedule knows when the movie ends`);
    // Unknown lengths (0) still reserve a minute so the break has a window to start in.
    const totalMinutes = runningMinutes(items) || 1;
    end = new Date(Date.parse(start) + totalMinutes * 60000).toISOString();
    repeat = repeatInput(body.repeat);
    if (repeat?.everyMinutes && repeat.everyMinutes < totalMinutes) {
      throw new HttpError(400, `The ${kind} is ${Math.ceil(totalMinutes)} minutes long, so it can't repeat every ${repeat.everyMinutes} minutes`);
    }
    if (repeat?.endDate && repeat.endDate < start.slice(0, 10)) throw new HttpError(400, `The end date is before the first ${kind}`);
  } else if (kind === "program") {
    // A program has a start time only: it runs as long as the video added for each airing.
    // Its stored end holds one minute (an airing without a video); airTimes gives the real end.
    end = new Date(Date.parse(start) + 60000).toISOString();
    // A program airs once or on a repeat (once on each of those days), with one file for each
    // airing: uploaded by its host from an emailed link, or added in the studio.
    repeat = repeatInput({ ...body.repeat, everyMinutes: 0 });
    if (repeat?.endDate && repeat.endDate < start.slice(0, 10)) throw new HttpError(400, "The end date is before the first airing");
    const programSource = body.programSource === "studio" ? "studio" : "host";
    const previous = existing?.kind === "program" ? existing : null;
    let host = null;
    if (programSource === "host") {
      const email = hostEmailInput(body.hostEmail);
      // A new email address gets a new link, so the previous host can't upload any more.
      host = previous?.host && previous.host.email.toLowerCase() === email.toLowerCase()
        ? { ...previous.host, email }
        : { email, token: randomBytes(24).toString("base64url"), invitedAt: null };
    }
    const timeZone = typeof body.timeZone === "string" && validTimeZone(body.timeZone) ? body.timeZone : repeat?.timeZone ?? "UTC";
    items = previous?.items ?? [];
    program = { programSource, host, timeZone };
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

  // Breaks interrupt shows, so they may sit inside a show; otherwise one time holds one event.
  const candidate = { kind, start, end, repeat, items };
  const timeZone = typeof body.timeZone === "string" && validTimeZone(body.timeZone) ? body.timeZone : repeat?.timeZone ?? "UTC";
  // Changing only the name or videos of an event that keeps its times can't take anyone's place.
  const sameTimes = existing && (existing.kind === "break") === (kind === "break") && existing.start === start && existing.end === end
    && JSON.stringify(existing.repeat ?? null) === JSON.stringify(repeat);
  for (const entry of sameTimes ? [] : db.schedule) {
    if (entry.id === ignoreId || (entry.kind === "break") !== (kind === "break")) continue;
    const time = timeTaken(candidate, entry);
    if (time) throw new HttpError(409, timeTakenMessage(entry, time, timeZone));
  }

  return {
    title, description, start, end, kind, playlistId, updatedAt: new Date().toISOString(),
    ...(items ? { items } : {}), ...(kind === "break" || kind === "program" || kind === "movie" ? { repeat } : {}), ...program,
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
    ...db.schedule.filter((entry) => uses(entry.items)).map((entry) => `${["break", "program", "movie"].includes(entry.kind) ? entry.kind : "slot"} "${entry.title}"`),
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

// ---------- program hosts ----------

// A program's host gets a private link by email. On it they ask for a 6-digit code (sent to the
// same address), then upload one video for the program's next airing. To send another, they
// remove the one there first. Uploads and removals close shortly before each airing, and a file
// is cleared once its airing is over, so each airing gets exactly one file from the host.

const WEEKDAY_NAMES = ["Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday"];
const programUploads = new Set();

function programEntry(id, { needsHost = false } = {}) {
  const entry = db.schedule[findIndex(db.schedule, id, "Schedule entry")];
  if (entry.kind !== "program") throw new HttpError(400, "Only programs have a host");
  if (needsHost && !entry.host) throw new HttpError(400, "This program's video is added in the studio, so it has no host. Switch it to host uploads first.");
  return entry;
}

function hostEntry(token) {
  const entry = db.schedule.find((item) => item.kind === "program" && item.host?.token === token);
  if (!entry) throw new HttpError(404, "This link isn't valid any more. Ask GGTV for a new one.");
  return entry;
}

function hostSession(request, token) {
  const id = parseCookies(request.headers.cookie)[hostCookie];
  const session = id && hostSessions.get(id);
  if (!session || session.expiresAt < Date.now() || session.token !== token) return null;
  return db.schedule.find((item) => item.kind === "program" && item.host?.token === token) ?? null;
}

function requireHost(request, token) {
  const entry = hostSession(request, token);
  if (!entry) throw new HttpError(401, "You're signed out. Ask for a new code to continue.");
  return entry;
}

// Signs the host out everywhere and voids their codes (a new link, a new host, a deleted program).
function endHostAccess(token) {
  hostCodes.delete(token);
  for (const [id, session] of hostSessions) if (session.token === token) hostSessions.delete(id);
}

function maskEmail(email) {
  const [name, domain] = email.split("@");
  return `${name.slice(0, 1)}${"*".repeat(Math.max(2, Math.min(name.length - 1, 6)))}@${domain}`;
}

const lockLabel = () => programLockMs % 3600000 === 0 ? `${programLockMs / 3600000} hour${programLockMs === 3600000 ? "" : "s"}` : `${programLockMs / 60000} minute${programLockMs === 60000 ? "" : "s"}`;
const lockMessage = () => `Changes close ${lockLabel()} before the program airs and open again when it ends.`;

// e.g. "every Monday and Friday at 9:00 PM EST"
function airingSummary(entry) {
  const timeZone = entry.timeZone ?? entry.repeat?.timeZone ?? "UTC";
  const start = new Date(entry.start);
  const time = start.toLocaleTimeString("en-US", { timeZone, hour: "numeric", minute: "2-digit", timeZoneName: "short" });
  if (!repeats(entry)) return start.toLocaleDateString("en-US", { timeZone, weekday: "long", month: "long", day: "numeric" }) + ` at ${time}`;
  const { frequency, weekdays } = entry.repeat;
  const names = weekdays.map((day) => WEEKDAY_NAMES[day]);
  const days = frequency === "daily" ? "every day"
    : frequency === "weekly" ? `every ${names.length > 1 ? `${names.slice(0, -1).join(", ")} and ${names.at(-1)}` : names[0]}`
      : `every month on day ${Number(start.toLocaleDateString("en-US", { timeZone, day: "numeric" }))}`;
  return `${days} at ${time}`;
}

// The host's page: their program, its next airing, and the file they've sent, if any.
function hostView(entry) {
  const nowMs = Date.now();
  const air = nextAiring(entry, nowMs);
  const upcoming = upcomingAiring(entry, nowMs);
  const room = upcoming && programRoom(entry, upcoming.start);
  const file = entry.items?.[0] ?? null;
  const media = file && db.media.find((item) => item.id === file.mediaId);
  const target = programTarget(entry);
  const aired = Boolean(target && Date.parse(target.end) <= nowMs);
  const locked = Boolean(air && nowMs >= Date.parse(air.start) - programLockMs && !(file && aired));
  return {
    title: entry.title,
    description: entry.description,
    schedule: airingSummary(entry),
    // The longest video that fits before the next event, or null for no limit.
    maxMinutes: room ? Math.floor(room.minutes) : null,
    nextAiring: air,
    locked,
    lockMessage: lockMessage(),
    maxUploadBytes,
    file: file ? { name: file.fileName, size: media?.size ?? 0, durationMinutes: file.durationMinutes, uploadedAt: file.uploadedAt, airsAt: target?.start ?? null, aired } : null,
  };
}

// The address hosts open: PUBLIC_URL if set, else the studio's own address.
function hostLink(request, token) {
  let base = process.env.PUBLIC_URL || "";
  if (!base) {
    try {
      base = new URL(String(request.headers.origin)).origin;
    } catch {
      base = `${secureCookie ? "https" : "http"}://${request.headers.host}`;
    }
  }
  return `${base.replace(/\/+$/, "")}/host/${token}`;
}

async function sendHostCode(entry) {
  const { token, email } = entry.host;
  const nowMs = Date.now();
  const sent = (hostCodes.get(token)?.sent ?? []).filter((time) => time > nowMs - 3600000);
  if (sent.length && nowMs - sent.at(-1) < hostCodeMinGapMs) throw new HttpError(429, "A code was just sent. Wait a minute before asking for another.");
  if (sent.length >= hostCodesPerHour) throw new HttpError(429, "Too many codes asked for. Try again in an hour.");
  if (!mailer.configured) throw new HttpError(503, "Email isn't set up yet, so codes can't be sent. Contact GGTV.");
  const code = String(randomInt(0, 1_000_000)).padStart(6, "0");
  try {
    await mailer.send({ to: email, ...codeEmail({ title: entry.title, code, minutes: hostCodeTtlMs / 60000 }) });
  } catch (error) {
    console.error("Host code email failed:", error);
    throw new HttpError(502, "We couldn't send the code. Try again in a minute, or contact GGTV.");
  }
  hostCodes.set(token, { hash: digest(`${token}:${code}`), expiresAt: nowMs + hostCodeTtlMs, tries: 0, sent: [...sent, nowMs] });
}

function verifyHostCode(token, raw) {
  const state = hostCodes.get(token);
  if (!state?.hash || state.expiresAt < Date.now()) throw new HttpError(400, "That code has expired or was already used. Ask for a new one.");
  const code = String(raw ?? "").replace(/\D/g, "");
  if (code.length === 6 && timingSafeEqual(digest(`${token}:${code}`), state.hash)) {
    state.hash = null;
    return;
  }
  state.tries += 1;
  const left = hostCodeTries - state.tries;
  if (left <= 0) {
    state.hash = null;
    throw new HttpError(429, "Too many wrong codes. Ask for a new one.");
  }
  throw new HttpError(400, `That code isn't right. ${left} ${left === 1 ? "try" : "tries"} left.`);
}

// Uploaded program files no program (or playlist) uses any more are deleted.
async function pruneProgramMedia() {
  const used = new Set([...db.schedule, ...db.playlists].flatMap((entry) => (entry.items ?? []).map((item) => item.mediaId)).filter(Boolean));
  const orphans = db.media.filter((media) => media.programId && !used.has(media.id));
  if (!orphans.length) return;
  db.media = db.media.filter((media) => !orphans.includes(media));
  await saveDb();
  await Promise.all(orphans.map((media) => mediaStore.remove(media)));
}

async function clearProgramFile(entry) {
  entry.items = [];
  entry.updatedAt = new Date().toISOString();
  await saveDb();
  await pruneProgramMedia();
}

// Once a file's airing is over it is cleared, so the host can send the next one.
async function clearAiredPrograms() {
  const nowMs = Date.now();
  let changed = false;
  for (const entry of db.schedule) {
    if (entry.kind !== "program" || !entry.items?.length) continue;
    const target = programTarget(entry);
    const show = target && `${entry.id}@${target.start}`;
    // A video still playing (a late start or a break inside it) is kept until it has ended.
    if (show && show === activeShowId) continue;
    if (target ? Date.parse(target.end) + programClearAfterMs <= nowMs : seriesFinished(entry, nowMs)) {
      entry.items = [];
      changed = true;
    }
  }
  for (const [id, session] of hostSessions) if (session.expiresAt < nowMs) hostSessions.delete(id);
  for (const [token, state] of hostCodes) if (state.expiresAt < nowMs - 3600000) hostCodes.delete(token);
  if (changed) await saveDb();
  await pruneProgramMedia();
}

setInterval(() => clearAiredPrograms().catch((error) => console.error("Program cleanup failed:", error)), 60000);

// ---------- SRS hooks ----------

// Configure SRS http_hooks on_publish / on_unpublish to point here (see infra/srs/srs.conf).
// SRS treats an HTTP 200 with code 0 as "allow"; anything else rejects the publisher.
async function srsHook(request, response, action) {
  const body = await readJson(request);
  // SRS sends the publisher's query string as `param` on both publish and unpublish.
  const key = new URLSearchParams(String(body.param || "").replace(/^\?/, "")).get("key") || "";
  const isEncoder = body.stream === db.live.streamName;
  const known = isEncoder || body.stream === playoutStream || body.stream === channelStream;
  // An encoder that connected before the stream key was reset still leaves with the old key.
  const keyOk = timingSafeEqual(digest(key), digest(db.live.streamKey))
    || (isEncoder && action === "unpublish" && Boolean(db.live.encoderKey) && timingSafeEqual(digest(key), digest(db.live.encoderKey)));
  if (!known || !keyOk) {
    sendJson(response, 403, { code: 1 });
    return;
  }
  if (isEncoder) {
    encoderEvents += 1;
    db.live.encoderConnected = action === "publish";
    db.live.encoderKey = action === "publish" ? key : null;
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
  ["POST", "/api/auth/logout", false, async (request, response) => {
    const session = currentSession(request);
    if (session) {
      sessions.delete(session.token);
      await saveSessions();
    }
    sendJson(response, 200, { ok: true }, { "Set-Cookie": cookieHeader("", 0) });
  }],
  ["GET", "/api/auth/session", true, (request, response, { session }) => sendJson(response, 200, sessionView(session))],

  ["GET", "/api/live", false, (request, response, { session }) => {
    const live = publicLive();
    // Staff checking the channel aren't viewers, and neither is anyone looking at OFF AIR.
    if (live.source !== "off" && !session) viewers.seen(clientIp(request), request.headers["user-agent"]);
    sendJson(response, 200, live, PUBLIC_READ);
  }],
  ["GET", "/api/schedule", false, (request, response) => {
    // Videos and program hosts' details stay in the studio.
    const listings = guideEntries(Date.now()).map(({ items, host, ...entry }) => entry);
    sendJson(response, 200, scheduleView(listings).slice(0, 50), PUBLIC_READ);
  }],

  ["POST", "/api/hooks/srs/on_publish", false, (request, response) => srsHook(request, response, "publish")],
  ["POST", "/api/hooks/srs/on_unpublish", false, (request, response) => srsHook(request, response, "unpublish")],

  ["GET", "/api/studio/live", true, (request, response, { session }) => {
    // The encoder's stream key is only for people who can go live.
    const live = studioLive();
    if (!allowed(session, "live")) delete live.streamKey;
    sendJson(response, 200, live);
  }],
  ["POST", "/api/studio/live/start", "live", async (request, response) => {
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
  ["POST", "/api/studio/live/stop", "live", async (request, response) => {
    db.live.isLive = false;
    db.live.startedAt = null;
    await saveDb();
    // Nobody is watching over the chat once the show ends.
    await chatRoom.setOpen(false);
    playout.refresh();
    channelOutput.refresh();
    sendJson(response, 200, studioLive());
  }],
  ["GET", "/api/studio/settings", "admin", (request, response) => sendJson(response, 200, settingsView())],
  ["PUT", "/api/studio/settings", "admin", async (request, response) => {
    const body = await readJson(request);
    const hlsBaseUrl = urlSetting(body.hlsBaseUrl, "Playback URL", /^https?:\/\/[^\s/]+\S*$/i, "http:// or https://");
    const rtmpIngestUrl = urlSetting(body.rtmpIngestUrl, "Encoder server URL", /^rtmps?:\/\/[^\s/]+\S*$/i, "rtmp:// or rtmps://");
    const streamName = text(body.streamName, "Stream name", { min: 1, max: 64 });
    if (!/^[\w-]+$/.test(streamName)) throw new HttpError(400, "Stream name can only use letters, numbers, - and _");
    if (streamName === playoutStream || streamName === channelStream) throw new HttpError(400, `"${streamName}" is used by the server's own streams. Choose another stream name.`);
    if (streamName !== db.live.streamName) {
      // Encoders on the old name are no longer the channel's encoder.
      encoderEvents += 1;
      db.live.streamName = streamName;
      db.live.encoderConnected = false;
      db.live.encoderKey = null;
    }
    db.settings = { ...db.settings, hlsBaseUrl, rtmpIngestUrl };
    await saveDb();
    sendJson(response, 200, settingsView());
  }],
  // Viewer analytics (Settings → Viewers). For admins only.
  ["GET", "/api/studio/viewers/now", "admin", (request, response) => sendJson(response, 200, viewers.now())],
  ["GET", "/api/studio/viewers", "admin", async (request, response) => {
    const { searchParams } = new URL(request.url, "http://localhost");
    const days = Number(searchParams.get("days") ?? 7);
    if (!Number.isInteger(days) || days < 1 || days > VIEWER_KEEP_DAYS) throw new HttpError(400, `Choose between 1 and ${VIEWER_KEEP_DAYS} days`);
    const timeZone = searchParams.get("timeZone") || "UTC";
    if (!validTimeZone(timeZone)) throw new HttpError(400, "Unknown time zone");
    sendJson(response, 200, await viewers.report(days, timeZone));
  }],
  ["PUT", "/api/studio/settings/logo", "admin", async (request, response) => {
    await saveLogo(await readJson(request));
    sendJson(response, 200, settingsView());
  }],
  // The same logo, for Go Live: TAKE LOGO and its corner menu change the Settings → Logo setup.
  ["GET", "/api/studio/logo", true, (request, response) => sendJson(response, 200, db.settings.logo)],
  ["PUT", "/api/studio/logo", "live", async (request, response) => {
    await saveLogo({ ...db.settings.logo, ...(await readJson(request)) });
    sendJson(response, 200, db.settings.logo);
  }],
  // The live chat: TAKE CHAT in Go Live opens it, and the Chat window opens and closes it.
  ["GET", "/api/studio/chat", true, (request, response) => sendJson(response, 200, chatRoom.status())],
  ["PUT", "/api/studio/chat", ["live", "chat"], async (request, response) => {
    const { open } = await readJson(request);
    if (typeof open !== "boolean") throw new HttpError(400, "Say whether the chat is open");
    await chatRoom.setOpen(open);
    sendJson(response, 200, chatRoom.status());
  }],
  ["POST", "/api/studio/live/key", "admin", async (request, response) => {
    db.live.streamKey = randomBytes(12).toString("hex");
    await saveDb();
    sendJson(response, 200, studioLive());
  }],

  ["PUT", /^\/api\/studio\/restream\/(\w+)$/, "admin", async (request, response, { params }) => {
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
  ["POST", /^\/api\/studio\/restream\/(\w+)\/start$/, "live", (request, response, { params }) => {
    const id = restreamPlatform(params[0]);
    const settings = db.restream[id];
    if (!settings.streamKey) throw new HttpError(400, `Add your ${PLATFORMS[id].name} stream key in settings first`);
    restreams.start(id, settings);
    sendJson(response, 200, studioLive());
  }],
  ["POST", /^\/api\/studio\/restream\/(\w+)\/stop$/, "live", (request, response, { params }) => {
    restreams.stop(restreamPlatform(params[0]));
    sendJson(response, 200, studioLive());
  }],

  ["GET", "/api/studio/assets", true, (request, response) => sendJson(response, 200, db.studioAssets.map(assetView))],
  ["POST", "/api/studio/assets", "virtual", async (request, response) => {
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
  ["DELETE", /^\/api\/studio\/assets\/([\w-]+)$/, "virtual", async (request, response, { params }) => {
    const index = findIndex(db.studioAssets, params[0], "Image");
    const users = db.studioPresets.filter((preset) => JSON.stringify(preset.config).includes(params[0])).map((preset) => preset.name);
    if (users.length) throw new HttpError(409, `This image is used by the preset${users.length > 1 ? "s" : ""}: ${users.join(", ")}`);
    const [asset] = db.studioAssets.splice(index, 1);
    await saveDb();
    await mediaStore.remove(asset);
    sendJson(response, 200, { ok: true });
  }],

  ["GET", "/api/studio/presets", true, (request, response) => sendJson(response, 200, db.studioPresets)],
  ["POST", "/api/studio/presets", "virtual", async (request, response) => {
    if (db.studioPresets.length >= 50) throw new HttpError(400, "Delete some presets first (50 at most)");
    const preset = { id: randomUUID(), ...presetInput(await readJson(request)), updatedAt: new Date().toISOString() };
    db.studioPresets.push(preset);
    await saveDb();
    sendJson(response, 201, preset);
  }],
  ["PUT", /^\/api\/studio\/presets\/([\w-]+)$/, "virtual", async (request, response, { params }) => {
    const index = findIndex(db.studioPresets, params[0], "Preset");
    db.studioPresets[index] = { id: params[0], ...presetInput(await readJson(request)), updatedAt: new Date().toISOString() };
    await saveDb();
    sendJson(response, 200, db.studioPresets[index]);
  }],
  ["DELETE", /^\/api\/studio\/presets\/([\w-]+)$/, "virtual", async (request, response, { params }) => {
    db.studioPresets.splice(findIndex(db.studioPresets, params[0], "Preset"), 1);
    await saveDb();
    sendJson(response, 200, { ok: true });
  }],

  ["GET", "/api/studio/guests", ["guests", "live"], (request, response) => sendJson(response, 200, guestInvites())],
  ["POST", "/api/studio/guests", "guests", async (request, response) => {
    const body = await readJson(request);
    if (db.guests.length >= 50) throw new HttpError(400, "Delete some old invites first (50 at most)");
    db.guests.push({ id: randomUUID(), name: text(body.name, "Guest name", { min: 1, max: 60 }), token: randomBytes(18).toString("base64url"), createdAt: new Date().toISOString() });
    await saveDb();
    sendJson(response, 201, guestInvites());
  }],
  ["DELETE", /^\/api\/studio\/guests\/([\w-]+)$/, "guests", async (request, response, { params }) => {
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
  ["POST", "/api/studio/schedule", "schedule", async (request, response) => {
    const entry = { id: randomUUID(), ...scheduleInput(await readJson(request)) };
    db.schedule.push(entry);
    await saveDb();
    sendJson(response, 201, entry);
  }],
  ["PUT", /^\/api\/studio\/schedule\/([\w-]+)$/, "schedule", async (request, response, { params }) => {
    const index = findIndex(db.schedule, params[0], "Schedule entry");
    const previousToken = db.schedule[index].host?.token;
    db.schedule[index] = { id: params[0], ...scheduleInput(await readJson(request), params[0]) };
    // A new host email (or no longer a program) shuts the previous host out.
    if (previousToken && db.schedule[index].host?.token !== previousToken) endHostAccess(previousToken);
    await saveDb();
    await pruneProgramMedia();
    sendJson(response, 200, db.schedule[index]);
  }],
  ["DELETE", /^\/api\/studio\/schedule\/([\w-]+)$/, "schedule", async (request, response, { params }) => {
    const [entry] = db.schedule.splice(findIndex(db.schedule, params[0], "Schedule entry"), 1);
    if (entry.host) endHostAccess(entry.host.token);
    await saveDb();
    await pruneProgramMedia();
    sendJson(response, 200, { ok: true });
  }],
  // Emails the program's host their upload link.
  ["POST", /^\/api\/studio\/schedule\/([\w-]+)\/invite$/, "schedule", async (request, response, { params }) => {
    const entry = programEntry(params[0], { needsHost: true });
    if (!mailer.configured) throw new HttpError(503, "Email isn't set up on the server yet (the SMTP settings), so the invite can't be sent. Copy the link and send it yourself.");
    try {
      await mailer.send({ to: entry.host.email, ...inviteEmail({ title: entry.title, link: hostLink(request, entry.host.token), schedule: airingSummary(entry) }) });
    } catch (error) {
      console.error("Invite email failed:", error);
      throw new HttpError(502, `The invite email couldn't be sent: ${error.message}`);
    }
    entry.host.invitedAt = new Date().toISOString();
    await saveDb();
    sendJson(response, 200, scheduleView([entry], { withOccurrences: true })[0]);
  }],
  // A new link for the host; the old one stops working and they are signed out.
  ["POST", /^\/api\/studio\/schedule\/([\w-]+)\/new-link$/, "schedule", async (request, response, { params }) => {
    const entry = programEntry(params[0], { needsHost: true });
    endHostAccess(entry.host.token);
    entry.host = { ...entry.host, token: randomBytes(24).toString("base64url"), invitedAt: null };
    await saveDb();
    sendJson(response, 200, scheduleView([entry], { withOccurrences: true })[0]);
  }],
  // The studio adds a program's video from Server media (uploaded there first). Like a host's file,
  // it is for the next airing and is cleared after it airs; the video stays in Server media.
  ["POST", /^\/api\/studio\/schedule\/([\w-]+)\/file$/, "schedule", async (request, response, { params }) => {
    const entry = programEntry(params[0]);
    const body = await readJson(request);
    const media = db.media.find((item) => item.id === body.mediaId && !item.programId);
    if (!media) throw new HttpError(400, "Choose a video from Server media");
    if (entry.items?.length) throw new HttpError(409, "Remove the program's current video before adding another.");
    if (!upcomingAiring(entry)) throw new HttpError(409, "There are no more airings of this program scheduled.");
    const tooLong = programTooLong(entry, media.durationSeconds, "Choose a shorter one, or move that event.");
    if (tooLong) throw new HttpError(400, tooLong);
    entry.items = [{
      id: randomUUID(), title: entry.title, url: null, mediaId: media.id, fileName: media.name,
      durationMinutes: Math.round((media.durationSeconds / 60) * 100) / 100, uploadedAt: new Date().toISOString(), addedBy: "studio",
    }];
    entry.updatedAt = new Date().toISOString();
    await saveDb();
    playout.refresh();
    sendJson(response, 200, scheduleView([entry], { withOccurrences: true })[0]);
  }],
  // The studio can take a program's file off at any time, even close to air.
  ["DELETE", /^\/api\/studio\/schedule\/([\w-]+)\/file$/, "schedule", async (request, response, { params }) => {
    const entry = programEntry(params[0]);
    await clearProgramFile(entry);
    playout.refresh();
    sendJson(response, 200, scheduleView([entry], { withOccurrences: true })[0]);
  }],

  // ----- the program host's page (signed in with an emailed code, not a studio login) -----
  ["GET", /^\/api\/host\/([\w-]{16,64})$/, false, (request, response, { params }) => {
    const entry = hostEntry(params[0]);
    const signedIn = Boolean(hostSession(request, params[0]));
    sendJson(response, 200, { title: entry.title, email: maskEmail(entry.host.email), signedIn, program: signedIn ? hostView(entry) : null });
  }],
  ["POST", /^\/api\/host\/([\w-]{16,64})\/code$/, false, async (request, response, { params }) => {
    const entry = hostEntry(params[0]);
    await sendHostCode(entry);
    sendJson(response, 200, { sentTo: maskEmail(entry.host.email), minutes: hostCodeTtlMs / 60000 });
  }],
  ["POST", /^\/api\/host\/([\w-]{16,64})\/verify$/, false, async (request, response, { params }) => {
    const entry = hostEntry(params[0]);
    verifyHostCode(params[0], (await readJson(request)).code);
    const id = randomBytes(32).toString("base64url");
    hostSessions.set(id, { token: params[0], expiresAt: Date.now() + hostSessionTtlMs });
    sendJson(response, 200, { title: entry.title, email: maskEmail(entry.host.email), signedIn: true, program: hostView(entry) }, { "Set-Cookie": hostCookieHeader(id, hostSessionTtlMs / 1000) });
  }],
  ["POST", /^\/api\/host\/([\w-]{16,64})\/logout$/, false, (request, response) => {
    hostSessions.delete(parseCookies(request.headers.cookie)[hostCookie]);
    sendJson(response, 200, { ok: true }, { "Set-Cookie": hostCookieHeader("", 0) });
  }],
  ["GET", /^\/api\/host\/([\w-]{16,64})\/file$/, false, async (request, response, { params }) => {
    const file = requireHost(request, params[0]).items?.[0];
    const media = file && db.media.find((item) => item.id === file.mediaId);
    if (!media) throw new HttpError(404, "There's no program uploaded");
    await mediaStore.serve(request, response, media);
  }],
  ["POST", /^\/api\/host\/([\w-]{16,64})\/file$/, false, async (request, response, { params }) => {
    const entry = requireHost(request, params[0]);
    if (entry.items?.length) throw new HttpError(409, "Remove your current program before uploading a new one.");
    const air = nextAiring(entry);
    if (!air) throw new HttpError(409, "There are no more airings of this program scheduled.");
    if (Date.now() >= Date.parse(air.start) - programLockMs) throw new HttpError(409, lockMessage());
    const tooLong = (seconds) => programTooLong(entry, seconds, "Upload a shorter version.")?.replace(/^That video/, "Your video") ?? null;
    // The browser reads the video's length first, so a long one is turned away before it uploads.
    const announced = tooLong(Number(request.headers["x-duration-seconds"]) || 0);
    if (announced) throw new HttpError(400, announced);
    if (programUploads.has(entry.id)) throw new HttpError(409, "An upload for this program is already in progress.");
    programUploads.add(entry.id);
    let media;
    try {
      media = await mediaStore.upload(request);
    } finally {
      programUploads.delete(entry.id);
    }
    const current = db.schedule.find((item) => item.id === entry.id);
    const problem = current?.kind !== "program" || current.host?.token !== params[0] ? "This program was changed while you were uploading. Reload the page."
      : current.items?.length ? "Remove your current program before uploading a new one."
        : tooLong(media.durationSeconds);
    if (problem) {
      await mediaStore.remove(media);
      throw new HttpError(409, problem);
    }
    db.media.push({ ...media, programId: current.id });
    current.items = [{
      id: randomUUID(), title: current.title, url: null, mediaId: media.id, fileName: media.name,
      durationMinutes: Math.round((media.durationSeconds / 60) * 100) / 100, uploadedAt: media.uploadedAt,
    }];
    current.updatedAt = new Date().toISOString();
    await saveDb();
    sendJson(response, 201, hostView(current));
  }],
  ["DELETE", /^\/api\/host\/([\w-]{16,64})\/file$/, false, async (request, response, { params }) => {
    const entry = requireHost(request, params[0]);
    if (!entry.items?.length) throw new HttpError(404, "There's no program to remove.");
    if (hostView(entry).locked) throw new HttpError(409, lockMessage());
    await clearProgramFile(entry);
    sendJson(response, 200, hostView(entry));
  }],

  ["GET", "/api/studio/media", true, async (request, response) => sendJson(response, 200, await mediaList())],
  ["POST", "/api/studio/media", ["playlists", "schedule"], async (request, response) => {
    const media = await mediaStore.upload(request);
    db.media.push(media);
    await saveDb();
    sendJson(response, 201, media);
  }],
  ["GET", /^\/api\/studio\/media\/([\w-]+)\/file$/, true, async (request, response, { params }) => {
    await mediaStore.serve(request, response, db.media[findIndex(db.media, params[0], "Video")]);
  }],
  ["DELETE", /^\/api\/studio\/media\/([\w-]+)$/, "playlists", async (request, response, { params }) => {
    const index = findIndex(db.media, params[0], "Video");
    const users = mediaUsers(params[0]);
    if (users.length) throw new HttpError(409, `This video is used in: ${users.join(", ")}`);
    const [media] = db.media.splice(index, 1);
    await saveDb();
    await mediaStore.remove(media);
    sendJson(response, 200, { ok: true });
  }],

  ["GET", "/api/studio/channel", true, (request, response) => sendJson(response, 200, db.channel)],
  ["PUT", "/api/studio/channel", "schedule", async (request, response) => {
    const body = await readJson(request);
    const fillPlaylistId = typeof body.fillPlaylistId === "string" ? body.fillPlaylistId : "";
    if (fillPlaylistId && !db.playlists.some((playlist) => playlist.id === fillPlaylistId)) throw new HttpError(400, "That playlist doesn't exist");
    db.channel = { ...db.channel, fillPlaylistId };
    await saveDb();
    playout.refresh();
    sendJson(response, 200, db.channel);
  }],

  ["GET", "/api/studio/playlists", true, (request, response) => sendJson(response, 200, db.playlists)],
  ["POST", "/api/studio/playlists", "playlists", async (request, response) => {
    const playlist = { id: randomUUID(), ...playlistInput(await readJson(request)), updatedAt: new Date().toISOString() };
    db.playlists.push(playlist);
    await saveDb();
    sendJson(response, 201, playlist);
  }],
  ["PUT", /^\/api\/studio\/playlists\/([\w-]+)$/, "playlists", async (request, response, { params }) => {
    const index = findIndex(db.playlists, params[0], "Playlist");
    db.playlists[index] = { id: params[0], ...playlistInput(await readJson(request)), updatedAt: new Date().toISOString() };
    await saveDb();
    sendJson(response, 200, db.playlists[index]);
  }],
  ["DELETE", /^\/api\/studio\/playlists\/([\w-]+)$/, "playlists", async (request, response, { params }) => {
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

  ["GET", "/api/studio/staff", "admin", (request, response) => sendJson(response, 200, db.staff.map(staffView))],
  ["POST", "/api/studio/staff", "admin", async (request, response) => {
    const body = await readJson(request);
    const member = { id: randomUUID(), createdAt: new Date().toISOString(), lastLoginAt: null };
    Object.assign(member, await staffInput(body, null));
    if (!member.passwordHash) throw new HttpError(400, "Set a password for the new staff member");
    db.staff.push(member);
    await saveDb();
    sendJson(response, 201, staffView(member));
  }],
  ["PUT", /^\/api\/studio\/staff\/([\w-]+)$/, "admin", async (request, response, { params }) => {
    const member = db.staff.find((entry) => entry.id === params[0]);
    if (!member) throw new HttpError(404, "Staff member not found");
    const changes = await staffInput(await readJson(request), member);
    Object.assign(member, changes);
    // A new password or a disabled account signs them out everywhere.
    if (changes.passwordHash || !member.active) endStaffSessions(member.id);
    await saveDb();
    sendJson(response, 200, staffView(member));
  }],
  ["DELETE", /^\/api\/studio\/staff\/([\w-]+)$/, "admin", async (request, response, { params }) => {
    const index = db.staff.findIndex((entry) => entry.id === params[0]);
    if (index < 0) throw new HttpError(404, "Staff member not found");
    const [member] = db.staff.splice(index, 1);
    endStaffSessions(member.id);
    await saveDb();
    sendJson(response, 200, { ok: true });
  }],
];

function matchRoute(method, pathname) {
  let pathExists = false;
  for (const [routeMethod, pattern, access, handler] of routes) {
    const match = typeof pattern === "string" ? (pattern === pathname ? [] : null) : pathname.match(pattern)?.slice(1);
    if (!match) continue;
    pathExists = true;
    if (routeMethod === method) return { access, handler, params: match };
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
    if (route.access && !session) throw new HttpError(401, "Sign in to the studio to continue");
    if (route.access && !allowed(session, route.access)) throw new HttpError(403, "Your staff account doesn't have access to this. Ask an admin.");
    if (session) await renewSession(request, response, session);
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
function sameOrigin(request) {
  try {
    return new URL(request.headers.origin).host === request.headers.host;
  } catch {
    return false;
  }
}

function authorizeStudioSocket(request, access) {
  const session = currentSession(request);
  if (!session) return "401 Unauthorized";
  if (!allowed(session, access)) return "403 Forbidden";
  if (!sameOrigin(request)) return "403 Forbidden";
  request.studioUser = session.user;
  request.studioSession = session.token;
  return null;
}

const switcherOutput = attachSwitcherOutput(server, {
  path: "/api/studio/switcher/output",
  authorize: (request) => authorizeStudioSocket(request, "live"),
  publishUrl: () => `${playoutRtmpUrl}/${db.live.streamName}?key=${db.live.streamKey}`,
  ffmpegPath: process.env.FFMPEG_PATH || "ffmpeg",
});

const guestRoom = attachGuestRoom(server, {
  studioPath: "/api/studio/guests/signal",
  guestPath: "/api/guest/signal",
  authorizeStudio: (request) => authorizeStudioSocket(request, ["live", "guests"]),
  findInvite,
  iceServers,
});

const chatRoom = attachChatRoom(server, {
  viewerPath: "/api/chat",
  studioPath: "/api/studio/chat/socket",
  authorizeStudio: (request) => authorizeStudioSocket(request, "chat"),
  sameOrigin,
  addressOf: clientIp,
  isOpen: () => db.chat.open,
  saveOpen: async (open) => {
    db.chat.open = open;
    await saveDb();
  },
});

const socketPaths = new Set(["/api/chat", "/api/studio/chat/socket", "/api/studio/switcher/output", "/api/studio/guests/signal", "/api/guest/signal"]);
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
    chatRoom.shutdown();
    // Save the last minute of viewing before leaving.
    const saved = viewers.shutdown();
    server.close(() => void saved.then(() => process.exit(0)));
    setTimeout(() => process.exit(0), 3000).unref();
  });
}
