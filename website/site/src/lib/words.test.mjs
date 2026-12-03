// Unit tests of the word budget (npm run test-unit).
import { test } from "node:test";
import assert from "node:assert/strict";
import { marked, measure, plain, prose, text } from "./words.mjs";

const page = (body) => `<html><body><nav>a b c</nav><main><h1>T</h1>${body}</main><footer>x y z</footer></body></html>`;

test("prose is the main of a page, and null for a page with no main", () => {
  assert.equal(prose("<html><body><p>one two</p></body></html>"), null);
  assert.equal(measure(prose(page("<p>One two three.</p>"))).words, 4);
});

test("tables, code, drawings, widgets, definition lists, links and data do not count", () => {
  const body = page(`<p>Four words of prose.</p>
    <script>const s = "<p>not prose</p>";</script><style>p { color: red }</style>
    <!-- a comment <p>with words</p> -->
    <table><tr><td>a b c d e</td></tr></table>
    <pre><code>let x = 1;</code></pre>
    <div class="arch" role="img"><div class="box">one <div>nested two</div></div></div>
    <div data-widget="ready"><p>live words</p></div>
    <dl><dt>term</dt><dd>a definition here</dd></dl>
    <nav class="links"><a href="x">See it here</a></nav>
    <ol data-from="src/course.ts"><li>a lesson goal</li></ol>
    <div class="callout status" data-tag="x"><p>status words</p></div>`);
  assert.equal(measure(prose(body)).words, 5);
});

test("a limits box, a list and a quote count as prose", () => {
  const body = page(`<aside class="callout" data-tag="What it does not do"><ul><li>No disk.</li></ul></aside><ul><li><a href="x">Link</a> text.</li></ul><blockquote>One more.</blockquote>`);
  assert.equal(measure(prose(body)).words, 7);
});

test("the longest block is counted in sentences: a paragraph, a list item or a quote", () => {
  assert.equal(measure(prose(page("<p>One. Two! Three? Four.</p><p>Short.</p>"))).longest.n, 4);
  assert.equal(measure(prose(page("<ul><li>One. Two. Three. Four.</li></ul>"))).longest.n, 4);
  assert.equal(measure(prose(page("<blockquote>One. Two. Three. Four.</blockquote>"))).longest.n, 4);
  assert.equal(measure(prose(page("<p>A `x.y` call, at version 1.5, and more.</p>"))).longest.n, 1);
  assert.equal(measure(prose(page("<p>A <code>probe!</code> at its line. Two.</p>"))).longest.n, 2);
});

test("a sentence ends before a closing quote or bracket", () => {
  assert.equal(measure(prose(page(`<p>He said "stop." Then (one more.) And "two?" End.</p>`))).longest.n, 4);
});

test("entities are text, and a self-closing tag ends no element", () => {
  assert.equal(text("a&amp;b &lt;c&gt; d&nbsp;e"), "a&b <c> d e");
  const body = page(`<div class="arch"><div/><p>hidden words</p></div><p>Seen.</p>`);
  assert.equal(measure(prose(body)).words, 2);
});

test("marked gives each data-from element its path and its runs of three words or more", () => {
  const html = page(`<ol data-from="docs/a.md"><li>The first <code>x.y</code> long item here</li><li>Two words</li></ol>`);
  assert.deepEqual(marked(html), [{ path: "docs/a.md", runs: ["long item here"] }]);
});

test("plain drops the Markdown marks, so a rendered run is found in its source", () => {
  const src = "The **first** `x` [long item](x.md) here,\nand more.";
  assert.ok(plain(src).includes("long item here, and more."));
  assert.ok(!plain(src).includes("not in the card"));
});
