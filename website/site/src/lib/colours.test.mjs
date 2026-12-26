// One colour, one meaning (website/shared/tokens.css, idea 8 of the site
// proposal): tokens.css is the only file with a colour, and each text colour
// is readable on the page and on a panel. `npm run test-unit`.
import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync, readdirSync, statSync } from "node:fs";
import { join } from "node:path";

const SHARED = new URL("../../../shared/", import.meta.url).pathname;
const SITE = new URL("../../", import.meta.url).pathname;
const css = readFileSync(SHARED + "tokens.css", "utf8");

/** The text of each theme of tokens.css: light, the dark media query, the dark choice. */
function blocks() {
  return [
    css.slice(css.indexOf(":root {"), css.indexOf("@media (prefers-color-scheme: dark)")),
    css.slice(css.indexOf("@media (prefers-color-scheme: dark)"), css.lastIndexOf(':root[data-theme="goyo-dark"]')),
    css.slice(css.lastIndexOf(':root[data-theme="goyo-dark"]')),
  ];
}
/** The hex colours of each theme. */
function themes() {
  return blocks().map((b) => Object.fromEntries([...b.matchAll(/--([a-z-]+):\s*(#[0-9a-f]{6});/g)].map((m) => [m[1], m[2]])));
}
const lum = (hex) => {
  const [r, g, b] = [1, 3, 5].map((i) => parseInt(hex.slice(i, i + 2), 16) / 255)
    .map((c) => (c <= 0.03928 ? c / 12.92 : ((c + 0.055) / 1.055) ** 2.4));
  return 0.2126 * r + 0.7152 * g + 0.0722 * b;
};
const ratio = (a, b) => { const [x, y] = [lum(a), lum(b)].sort((m, n) => n - m); return (x + 0.05) / (y + 0.05); };

test("tokens.css: each text colour has 4.5:1 or more on the page and on a panel, in each theme", () => {
  const [light, darkQuery, darkChoice] = themes();
  assert.deepEqual(darkQuery, darkChoice, "the two dark blocks hold the same colours");
  for (const tok of [light, darkChoice]) {
    for (const fg of ["fg", "muted", "accent", "pass", "fault", "fail", "time", "syn-keyword", "syn-string", "syn-comment", "syn-constant", "syn-name"]) {
      for (const bg of ["bg", "panel"]) {
        assert.ok(tok[fg] && tok[bg], `--${fg} and --${bg} are hex colours`);
        const r = ratio(tok[fg], tok[bg]);
        assert.ok(r >= 4.5, `--${fg} on --${bg}: ${r.toFixed(2)}:1`);
      }
    }
    assert.ok(ratio(tok["accent-fg"], tok.accent) >= 4.5, "--accent-fg on --accent");
  }
});

test("tokens.css: each meaning is readable on its own tint, over the page and over a panel", () => {
  const [light, , dark] = blocks();
  for (const [block, tok] of [[light, themes()[0]], [dark, themes()[2]]]) {
    const tints = Object.fromEntries([...block.matchAll(/--([a-z]+)-tint:\s*rgba\((\d+), (\d+), (\d+), ([\d.]+)\);/g)]
      .map((m) => [m[1], [Number(m[2]), Number(m[3]), Number(m[4]), Number(m[5])]]));
    for (const k of ["accent", "pass", "fault", "fail", "time"]) {
      assert.ok(tints[k], `--${k}-tint is an rgba() colour`);
      for (const bg of ["bg", "panel"]) {
        const [r, g, b, a] = tints[k];
        const base = [1, 3, 5].map((i) => parseInt(tok[bg].slice(i, i + 2), 16));
        const mix = "#" + [r, g, b].map((c, i) => Math.round(c * a + base[i] * (1 - a)).toString(16).padStart(2, "0")).join("");
        const ratioOf = ratio(tok[k], mix);
        assert.ok(ratioOf >= 4.5, `--${k} on --${k}-tint over --${bg}: ${ratioOf.toFixed(2)}:1`);
      }
    }
  }
});

test("tokens.css: the five meanings are five different colours", () => {
  for (const tok of themes()) {
    const hues = ["accent", "pass", "fault", "fail", "time"].map((k) => tok[k]);
    assert.equal(new Set(hues).size, 5, hues.join(" "));
  }
});

// The mark of paros as an image is the one exception: public/favicon.svg,
// public/paros-logo.svg and website/shared/logo/ keep the colours of the mark.
const LOGOS = new Set(["public/favicon.svg", "public/paros-logo.svg"]);

test("no file of the site but tokens.css and the logo files holds a colour", () => {
  const files = [];
  const walk = (d) => {
    for (const f of readdirSync(d)) {
      const p = join(d, f);
      // public/shared/ is the copy of website/shared/, public/paxos/wasm/ and public/playground/wasm/ the built wasm.
      if (statSync(p).isDirectory()) {
        if (!["public/shared", "public/paxos/wasm", "public/playground/wasm", "node_modules"].includes(p.replace(SITE, ""))) walk(p);
      } else if (/\.(css|js|mjs|ts|astro|md|svg|html)$/.test(f) && !f.endsWith(".test.mjs") && !LOGOS.has(p.replace(SITE, ""))) files.push(p);
    }
  };
  walk(SITE + "src");
  walk(SITE + "public");
  walk(SITE + "scripts");
  files.push(SHARED + "base.css", SHARED + "theme.js");
  // A hex colour of 6 or 8 digits anywhere; of 3 or 4 digits after ":" or in a
  // quoted value (a "#810" in a comment is an issue); a colour function; a
  // named colour as a CSS value or an SVG attribute.
  const NAMES = "red|green|blue|orange|purple|violet|yellow|black|white|gr[ae]y|navy|teal";
  const colour = new RegExp(String.raw`#[0-9a-fA-F]{6}(?:[0-9a-fA-F]{2})?\b|(?::\s*|["'])#[0-9a-fA-F]{3,4}\b|\b(?:rgba?|hsla?|oklch|oklab|lab|lch|hwb|color-mix|color)\(|(?::\s*|(?:fill|stroke|color)=["'])(?:${NAMES})\b`);
  const found = [];
  for (const f of files) {
    readFileSync(f, "utf8").split("\n").forEach((line, i) => { if (colour.test(line)) found.push(`${f.replace(SITE, "")}:${i + 1}: ${line.trim()}`); });
  }
  assert.deepEqual(found, []);
});
