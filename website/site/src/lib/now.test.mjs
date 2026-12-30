import { test } from "node:test";
import assert from "node:assert/strict";
import { notNow } from "./now.mjs";

test("notNow finds a date, an issue, a plan and an old version, and passes today's text", () => {
  assert.deepEqual(notNow("a cell heals itself after a lost disk").length, 0);
  assert.deepEqual(notNow("a later generation of matchmakers").length, 0);
  assert.equal(notNow("run on 2026-11-21")[0][0], "a date");
  assert.equal(notNow("a wait (#2331 (large writes))")[0][0], "an issue in parentheses");
  assert.equal(notNow("the frontend is planned")[0][0], "a plan");
  assert.equal(notNow("green means stage 1 is done")[0][0], "a plan");
  assert.equal(notNow("the design is parked at a commit")[0][0], "an old version");
});
