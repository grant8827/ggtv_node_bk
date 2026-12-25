// The one item on after what is playing now, for the website and apps: the next show today, or the
// playlist that comes back when the show on now ends first. Null when nothing more is on today.

const sameShowGapMs = 60000;

export function sameDay(aMs, bMs, timeZone) {
  const day = (ms) => new Date(ms).toLocaleDateString("en-CA", { timeZone });
  return day(aMs) === day(bMs);
}

// `shows` are { title, start } (ISO). `currentEnd` is when the show on now ends (ms), Infinity for a live
// show with no planned end, or null while the playlist is on. `playlistTitle` is what plays between shows, or null when there is none.
export function pickUpNext({ nowMs, timeZone, shows, currentEnd = null, playlistTitle = null }) {
  const next = shows
    .filter((show) => Date.parse(show.start) > nowMs)
    .sort((a, b) => a.start.localeCompare(b.start))[0];
  const nextMs = next ? Date.parse(next.start) : Infinity;

  const laterToday = next && sameDay(nextMs, nowMs, timeZone) ? { title: next.title, start: next.start } : null;
  if (currentEnd === Infinity) return laterToday ?? (playlistTitle ? { title: playlistTitle, start: null } : null);

  // The playlist only counts when there is really time for it before the next show.
  if (currentEnd !== null && playlistTitle && nextMs - Math.max(currentEnd, nowMs) > sameShowGapMs) {
    if (!sameDay(Math.max(currentEnd, nowMs), nowMs, timeZone)) return null;
    // A show running past its planned end: the playlist follows, but when can't be promised.
    return { title: playlistTitle, start: currentEnd > nowMs ? new Date(currentEnd).toISOString() : null };
  }
  return laterToday;
}
