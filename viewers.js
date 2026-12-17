// Viewer analytics for Settings → Viewers. The website and every app ask GET /api/live every
// 10-15 seconds while they are open, so those requests show who is watching, with no app update.
import { createHmac, randomUUID } from "node:crypto";
import { mkdir, readFile, rename, writeFile } from "node:fs/promises";
import { isIP, isIPv4, isIPv6 } from "node:net";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { open } from "maxmind";

const DAY_MS = 86400000;
// A viewer has left once they stop asking for this long. Browsers slow a background tab to one request a minute.
const GAP_MS = 90 * 1000;
const SAVE_EVERY_MS = 30 * 1000;
const CLEANUP_EVERY_MS = 6 * 60 * 60 * 1000;
// Keep this in step with the privacy policy (frontend/src/PrivacyPage.tsx).
export const VIEWER_KEEP_DAYS = 90;
// Stops made-up requests from filling the server's memory.
const MAX_ACTIVE = 20000;
const RECENT_LIMIT = 200;

const BOTS = /bot|crawl|spider|slurp|curl|wget|python|monitor|uptime|headless|facebookexternalhit/i;

// The iPhone and Apple TV apps identify themselves the same way, as do the Android phone,
// Android TV and Fire TV apps, so each group shares a label.
export function describeDevice(userAgent) {
  if (/roku/i.test(userAgent)) return "Roku";
  if (/tizen/i.test(userAgent)) return "Samsung TV";
  if (/web0s|webos/i.test(userAgent)) return "LG TV";
  if (/okhttp/i.test(userAgent)) return "Android or Fire TV app";
  if (/cfnetwork/i.test(userAgent)) return "iPhone, iPad or Apple TV app";
  if (!/^mozilla/i.test(userAgent)) return "Other app";
  if (/iphone|ipad/i.test(userAgent)) return "Website on iPhone or iPad";
  if (/android/i.test(userAgent)) return "Website on Android";
  return "Website on a computer";
}

// "::ffff:1.2.3.4" is an IPv4 address seen through an IPv6 socket.
const cleanIp = (ip) => String(ip).trim().replace(/^::ffff:(?=\d+\.)/i, "");

// Locations come from a database on this server, so viewers' addresses are never sent to anyone.
async function openLocations() {
  try {
    const file = (version) => fileURLToPath(import.meta.resolve(`@ip-location-db/dbip-city-mmdb/dbip-city-ipv${version}.mmdb`));
    const [v4, v6] = await Promise.all([open(file(4)), open(file(6))]);
    return (ip) => {
      const found = isIPv4(ip) ? v4.get(ip) : isIPv6(ip) ? v6.get(ip) : null;
      return { city: found?.city || "", region: found?.state1 || "", country: found?.country_code || "" };
    };
  } catch (error) {
    console.error("Viewer locations are unavailable:", error.message);
    return () => ({ city: "", region: "", country: "" });
  }
}

// IP addresses are never stored. `viewer` is a scrambled code made from the address with the
// server's secret key, which is enough to tell viewers apart.
// Both stores keep sessions as { id, viewer, userAgent, city, region, country, startedAt, lastSeenAt } (times in ms).
function postgresStore(pool, scramble) {
  const columns = `id, viewer, user_agent AS "userAgent", city, region, country,
    (extract(epoch FROM started_at) * 1000)::float8 AS "startedAt", (extract(epoch FROM last_seen_at) * 1000)::float8 AS "lastSeenAt"`;

  // The first version of this table stored addresses in an "ip" column. Replace them for good.
  async function scrambleOldAddresses() {
    const { rowCount } = await pool.query(
      "SELECT 1 FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = 'viewer_sessions' AND column_name = 'ip'",
    );
    if (!rowCount) return;
    const client = await pool.connect();
    try {
      await client.query("BEGIN");
      await client.query("ALTER TABLE viewer_sessions RENAME COLUMN ip TO viewer");
      const { rows } = await client.query("SELECT DISTINCT viewer FROM viewer_sessions");
      const changes = rows.filter((row) => isIP(row.viewer)).map((row) => ({ ip: row.viewer, code: scramble(row.viewer) }));
      await client.query(
        `UPDATE viewer_sessions SET viewer = c.code
         FROM jsonb_to_recordset($1::jsonb) AS c(ip text, code text) WHERE viewer_sessions.viewer = c.ip`,
        [JSON.stringify(changes)],
      );
      await client.query("COMMIT");
    } catch (error) {
      await client.query("ROLLBACK").catch(() => undefined);
      throw error;
    } finally {
      client.release();
    }
  }

  return {
    async init() {
      await pool.query(`
        CREATE TABLE IF NOT EXISTS viewer_sessions (
          id uuid PRIMARY KEY,
          viewer text NOT NULL,
          user_agent text NOT NULL,
          city text NOT NULL,
          region text NOT NULL,
          country text NOT NULL,
          started_at timestamptz NOT NULL,
          last_seen_at timestamptz NOT NULL
        )
      `);
      await scrambleOldAddresses();
      await pool.query("CREATE INDEX IF NOT EXISTS viewer_sessions_last_seen ON viewer_sessions (last_seen_at)");
    },
    async save(sessions) {
      await pool.query(
        `INSERT INTO viewer_sessions (id, viewer, user_agent, city, region, country, started_at, last_seen_at)
         SELECT id, viewer, "userAgent", city, region, country, to_timestamp("startedAt" / 1000), to_timestamp("lastSeenAt" / 1000)
         FROM jsonb_to_recordset($1::jsonb) AS s(id uuid, viewer text, "userAgent" text, city text, region text, country text, "startedAt" float8, "lastSeenAt" float8)
         ON CONFLICT (id) DO UPDATE SET last_seen_at = GREATEST(viewer_sessions.last_seen_at, EXCLUDED.last_seen_at)`,
        [JSON.stringify(sessions)],
      );
    },
    async since(ms) {
      return (await pool.query(`SELECT ${columns} FROM viewer_sessions WHERE last_seen_at >= to_timestamp($1::float8 / 1000)`, [ms])).rows;
    },
    async removeBefore(ms) {
      await pool.query("DELETE FROM viewer_sessions WHERE last_seen_at < to_timestamp($1::float8 / 1000)", [ms]);
    },
  };
}

function fileStore(file) {
  let sessions = new Map();
  async function write() {
    await mkdir(path.dirname(file), { recursive: true });
    await writeFile(`${file}.tmp`, JSON.stringify([...sessions.values()]));
    await rename(`${file}.tmp`, file);
  }
  return {
    async init() {
      try {
        sessions = new Map(JSON.parse(await readFile(file, "utf8")).map((session) => [session.id, session]));
      } catch (error) {
        if (error.code !== "ENOENT") throw error;
      }
    },
    async save(changed) {
      for (const session of changed) sessions.set(session.id, session);
      await write();
    },
    since: async (ms) => [...sessions.values()].filter((session) => session.lastSeenAt >= ms),
    async removeBefore(ms) {
      for (const [id, session] of sessions) if (session.lastSeenAt < ms) sessions.delete(id);
      await write();
    },
  };
}

const viewerKey = (session) => `${session.viewer}\n${session.userAgent}`;
const minutesBetween = (start, end) => Math.max(0, end - start) / 60000;

// Adds sessions up into rows ({ ...labels, viewers, minutes }), most viewers first.
function tally(sessions, since, labels) {
  const rows = new Map();
  for (const session of sessions) {
    const label = labels(session);
    const key = JSON.stringify(label);
    if (!rows.has(key)) rows.set(key, { label, viewers: new Set(), minutes: 0 });
    const row = rows.get(key);
    row.viewers.add(viewerKey(session));
    row.minutes += minutesBetween(Math.max(session.startedAt, since), session.lastSeenAt);
  }
  return [...rows.values()]
    .map(({ label, viewers, minutes }) => ({ ...label, viewers: viewers.size, minutes: Math.round(minutes) }))
    .sort((a, b) => b.viewers - a.viewers || b.minutes - a.minutes);
}

function mostAtOnce(sessions, since) {
  const changes = sessions
    .flatMap((session) => [[Math.max(session.startedAt, since), 1], [session.lastSeenAt, -1]])
    .sort((a, b) => a[0] - b[0] || b[1] - a[1]);
  let now = 0;
  let most = 0;
  for (const [, change] of changes) most = Math.max(most, (now += change));
  return most;
}

// Viewers on each of the last `days` calendar days in the studio's time zone. Someone watching
// past midnight counts on both days.
function byDay(sessions, days, timeZone, now) {
  const format = new Intl.DateTimeFormat("en-CA", { timeZone, year: "numeric", month: "2-digit", day: "2-digit" });
  const dates = [];
  const today = Date.parse(`${format.format(now)}T12:00:00Z`);
  for (let back = days - 1; back >= 0; back -= 1) dates.push(new Date(today - back * DAY_MS).toISOString().slice(0, 10));
  const viewers = new Map(dates.map((date) => [date, new Set()]));
  for (const session of sessions) {
    const first = format.format(session.startedAt);
    const last = format.format(session.lastSeenAt);
    for (const date of dates) if (date >= first && date <= last) viewers.get(date).add(viewerKey(session));
  }
  return dates.map((date) => ({ date, viewers: viewers.get(date).size }));
}

// When the first of the last `days` calendar days began in that time zone.
function periodStart(days, timeZone, now) {
  const parts = Object.fromEntries(
    new Intl.DateTimeFormat("en-GB", { timeZone, hour: "2-digit", minute: "2-digit", second: "2-digit" })
      .formatToParts(now).map(({ type, value }) => [type, Number(value)]),
  );
  const sinceMidnight = ((parts.hour * 60 + parts.minute) * 60 + parts.second) * 1000;
  return now - sinceMidnight - (days - 1) * DAY_MS;
}

function sessionView(session) {
  const { id, city, region, country, startedAt, lastSeenAt } = session;
  return {
    id, city, region, country,
    device: describeDevice(session.userAgent),
    startedAt: new Date(startedAt).toISOString(),
    lastSeenAt: new Date(lastSeenAt).toISOString(),
  };
}

export async function startViewers({ pool, dataDir, secret }) {
  const scramble = (ip) => createHmac("sha256", secret).update(ip).digest("base64url");
  const store = pool ? postgresStore(pool, scramble) : fileStore(path.join(dataDir, "viewers.json"));
  const locate = await openLocations();
  await store.init();

  // Sessions still going, by address and device. `polls` and `dirty` stay in memory.
  const active = new Map();
  // Viewers carry on with the same session when the server restarts for an update.
  for (const session of await store.since(Date.now() - GAP_MS)) active.set(viewerKey(session), { ...session, polls: 2, dirty: false });

  // Called for each viewer request while the channel has something on.
  function seen(requestIp, userAgentHeader) {
    const userAgent = String(userAgentHeader || "").slice(0, 300);
    if (!userAgent || BOTS.test(userAgent)) return;
    const ip = cleanIp(requestIp);
    const now = Date.now();
    const viewer = scramble(ip);
    const key = viewerKey({ viewer, userAgent });
    const session = active.get(key);
    if (session && now - session.lastSeenAt <= GAP_MS) {
      session.lastSeenAt = now;
      session.polls += 1;
      session.dirty = true;
      return;
    }
    // The viewer came back before the last session was saved: save it under its own id first.
    if (session?.dirty && session.polls > 1) ended.push(session);
    if (!session && active.size >= MAX_ACTIVE) return;
    active.set(key, { id: randomUUID(), viewer, userAgent, ...locate(ip), startedAt: now, lastSeenAt: now, polls: 1, dirty: true });
  }

  let ended = [];
  let saving = Promise.resolve();

  async function write() {
    const now = Date.now();
    // One request alone is a page check or a glance, not a viewer, so it is never stored.
    const changed = [...ended, ...[...active.values()].filter((session) => session.dirty && session.polls > 1)];
    const finished = ended;
    ended = [];
    for (const session of changed) session.dirty = false;
    try {
      if (changed.length) await store.save(changed.map(({ polls, dirty, ...session }) => session));
    } catch (error) {
      // Keep them for the next try.
      for (const session of changed) session.dirty = true;
      ended = [...finished, ...ended];
      throw error;
    }
    for (const [key, session] of active) {
      if (now - session.lastSeenAt > GAP_MS && (!session.dirty || session.polls < 2)) active.delete(key);
    }
  }

  function save() {
    saving = saving.catch(() => undefined).then(write);
    return saving;
  }

  const cleanUp = () => store.removeBefore(Date.now() - VIEWER_KEEP_DAYS * DAY_MS);
  const logFailure = (error) => console.error("Viewer analytics:", error.message);
  await cleanUp();
  const saveTimer = setInterval(() => save().catch(logFailure), SAVE_EVERY_MS);
  const cleanTimer = setInterval(() => cleanUp().catch(logFailure), CLEANUP_EVERY_MS);

  return {
    seen,
    now() {
      const now = Date.now();
      return [...active.values()]
        .filter((session) => session.polls > 1 && now - session.lastSeenAt <= GAP_MS)
        .sort((a, b) => b.startedAt - a.startedAt)
        .map(sessionView);
    },
    async report(days, timeZone) {
      await save();
      const now = Date.now();
      const since = periodStart(days, timeZone, now);
      const sessions = await store.since(since);
      return {
        viewers: new Set(sessions.map(viewerKey)).size,
        visits: sessions.length,
        minutes: Math.round(sessions.reduce((total, session) => total + minutesBetween(Math.max(session.startedAt, since), session.lastSeenAt), 0)),
        mostAtOnce: mostAtOnce(sessions, since),
        daily: byDay(sessions, days, timeZone, now),
        countries: tally(sessions, since, ({ country }) => ({ country })),
        places: tally(sessions, since, ({ city, region, country }) => ({ city, region, country })),
        devices: tally(sessions, since, ({ userAgent }) => ({ device: describeDevice(userAgent) })),
        recent: sessions.sort((a, b) => b.lastSeenAt - a.lastSeenAt).slice(0, RECENT_LIMIT).map(sessionView),
      };
    },
    async shutdown() {
      clearInterval(saveTimer);
      clearInterval(cleanTimer);
      await save().catch(logFailure);
    },
  };
}
