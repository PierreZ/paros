// Unit tests of the word budget (npm run test-unit).
import { test } from "node:test";
import assert from "node:assert/strict";
import { measure, prose, sources } from "./words.mjs";

const page = (body) => `<html><body><h1>T</h1><article class="prose">${body}</article><nav>a b c</nav></body></html>`;

test("prose is the article of a reading page, and null elsewhere", () => {
  assert.equal(prose("<html><body><p>one two</p></body></html>"), null);
  assert.equal(measure(prose(page("<p>One two three.</p>"))).words, 3);
});

test("tables, code, drawings, widgets, definition lists and data lists do not count", () => {
  const body = page(`<p>Four words of prose.</p>
    <table><tr><td>a b c d e</td></tr></table>
    <pre><code>let x = 1;</code></pre>
    <div class="arch" role="img"><div class="box">one <div>nested two</div></div></div>
    <div data-widget="ready"><p>live words</p></div>
    <dl><dt>term</dt><dd>a definition here</dd></dl>
    <ol data-from="src/course.ts"><li>a lesson goal</li></ol>
    <div class="callout status" data-tag="x"><p>status words</p></div>`);
  assert.equal(measure(prose(body)).words, 4);
  assert.deepEqual(sources(body), ["src/course.ts"]);
});

test("a limits box and a list of links count as prose", () => {
  const body = page(`<aside class="callout" data-tag="What it does not do"><ul><li>No disk.</li></ul></aside><ul><li><a href="x">Link</a> text.</li></ul>`);
  assert.equal(measure(prose(body)).words, 4);
});

test("the longest paragraph is counted in sentences", () => {
  const { longest } = measure(prose(page("<p>One. Two! Three? Four.</p><p>Short.</p>")));
  assert.equal(longest.n, 4);
  assert.equal(measure(prose(page("<p>A `x.y` call, at version 1.5, and more.</p>"))).longest.n, 1);
  assert.equal(measure(prose(page("<p>A <code>probe!</code> at its line. Two.</p>"))).longest.n, 2);
});
