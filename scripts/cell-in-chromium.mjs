#!/usr/bin/env node
// Plays the tour of the live cell in Chromium, and holds each reply to the one
// that the native build gave (#2045 (the demo of a cell in the browser)).
//
//   cargo test --profile campaigns -p paros-wasm --test cell   writes the tour
//   scripts/build-wasm.sh --wasm-only                          builds the bundle
//   (cd website/site && npm ci)
//   nix develop .#site --command node scripts/cell-in-chromium.mjs
//
// A tour is a file of JSON lines: a request, then its reply. The test `cell` of
// paros-wasm asked them of the same code with the same seed.
import { readFileSync } from "node:fs";
import { createServer } from "node:http";
import { createRequire } from "node:module";
import { fileURLToPath } from "node:url";
import { gzipSync } from "node:zlib";

const root = new URL("..", import.meta.url);
const read = (path) => readFileSync(fileURLToPath(new URL(path, root)));
const require = createRequire(new URL("website/site/package.json", root));
const { chromium } = require("@playwright/test");

const SEED = 2;
const BUNDLE = "target/wasm-tools/cell/";
const tour = read(`target/tmp/cell-tour-${SEED}.jsonl`).toString().trimEnd().split("\n");

const server = createServer((request, response) => {
  if (request.url === "/") {
    response.setHeader("content-type", "text/html");
    response.end("<!doctype html><title>cell</title>");
    return;
  }
  const js = request.url.endsWith(".js");
  response.setHeader("content-type", js ? "text/javascript" : "application/wasm");
  response.end(read(BUNDLE + request.url.slice(1)));
});
await new Promise((listening) => server.listen(0, "127.0.0.1", listening));

const browser = await chromium.launch();
const page = await browser.newPage();
const errors = [];
page.on("pageerror", (error) => errors.push(error.message));
page.on("console", (message) => {
  if (message.type() === "error") errors.push(message.text());
});
await page.goto(`http://127.0.0.1:${server.address().port}/`);
const seen = await page.evaluate(
  async ([tour, seed]) => {
    const bundle = await import("/paros_cell.js");
    const wasm = await bundle.default();
    const live = new bundle.Live(BigInt(seed), 5);
    const started = performance.now();
    for (let at = 0; at < tour.length; at += 2) {
      const reply = live.ask(tour[at]);
      if (reply !== tour[at + 1]) return { differs: { at, reply } };
    }
    return { ms: performance.now() - started, bytes: wasm.memory.buffer.byteLength };
  },
  [tour, SEED],
).catch((error) => ({ error: error.message }));
await browser.close();
server.close();

const { differs, error, ms, bytes } = seen;
if (differs) {
  console.error(`the browser and the native build differ at request ${differs.at / 2}: ${tour[differs.at]}`);
  console.error(`native:  ${tour[differs.at + 1]}\nbrowser: ${differs.reply}`);
}
if (error) console.error(error);
for (const one of errors) console.error(one);
if (differs || error || errors.length > 0) process.exit(1);

const wasm = read(`${BUNDLE}paros_cell_bg.wasm`);
const mb = (count) => (count / 1e6).toFixed(1);
const last = JSON.parse(tour.at(-1));
console.log(`the browser gives the ${tour.length / 2} replies of the native build`);
console.log(`${(last.now_ms / 1000).toFixed(0)} s of the cell in ${(ms / 1000).toFixed(1)} s, ${mb(bytes)} MB of memory`);
console.log(`the bundle: ${mb(wasm.length)} MB, ${mb(gzipSync(wasm, { level: 9 }).length)} MB to download`);
