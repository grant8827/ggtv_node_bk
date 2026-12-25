import test from "node:test";
import assert from "node:assert/strict";
import { pickUpNext } from "./upNext.js";

const timeZone = "America/New_York";
const at = (day, time) => new Date(`2026-12-${day}T${time}:00-05:00`);
const show = (title, day, time) => ({ title, start: at(day, time).toISOString() });
const pick = (options) => pickUpNext({ timeZone, playlistTitle: "Worship", ...options });

test("while the playlist is on, the next show today is up next", () => {
  const shows = [show("Late show", 25, "20:00"), show("The Movie", 25, "17:00"), show("Tomorrow", 26, "16:00")];
  assert.deepEqual(pick({ nowMs: +at(25, "16:20"), shows }), show("The Movie", 25, "17:00"));
});

test("when a show starts, the item after it is up next", () => {
  const shows = [show("The Movie", 25, "17:00"), show("Late show", 25, "20:00")];
  const nowMs = +at(25, "17:00");
  assert.deepEqual(pick({ nowMs, shows, currentEnd: +at(25, "18:16") }), { title: "Worship", start: at(25, "18:16").toISOString() });
  assert.equal(pick({ nowMs, shows, currentEnd: +at(25, "20:00") }).title, "Late show");
  assert.equal(pick({ nowMs: +at(25, "18:17"), shows }).title, "Late show");
});

test("only today counts, by the channel's own clock", () => {
  assert.equal(pick({ nowMs: +at(25, "18:30"), shows: [show("Tomorrow", 26, "00:00")] }), null);
  // 11 PM in New York is already the next day in UTC.
  assert.equal(pick({ nowMs: +at(25, "18:30"), shows: [show("Tonight", 25, "23:00")] }).title, "Tonight");
  assert.equal(pick({ nowMs: +at(25, "23:30"), shows: [], currentEnd: +at(26, "00:30") }), null);
});

test("a show running over is followed by the playlist, with no promised time", () => {
  assert.deepEqual(pick({ nowMs: +at(25, "18:20"), shows: [], currentEnd: +at(25, "18:16") }), { title: "Worship", start: null });
});

test("a live show with no planned end", () => {
  const nowMs = +at(25, "16:20");
  assert.equal(pick({ nowMs, shows: [show("The Movie", 25, "17:00")], currentEnd: Infinity }).title, "The Movie");
  assert.deepEqual(pick({ nowMs, shows: [show("Tomorrow", 26, "16:00")], currentEnd: Infinity }), { title: "Worship", start: null });
});

test("no playlist set", () => {
  assert.equal(pick({ nowMs: +at(25, "17:30"), shows: [], currentEnd: +at(25, "18:16"), playlistTitle: null }), null);
});
