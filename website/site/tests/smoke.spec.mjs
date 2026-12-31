// The browser smoke test of the site (#1362 (browser smoke test and link
// check)). It drives the live parts that run paros-consensus in wasm
// (public/steps.js, story.js, lab.js, widgets.js, course.js) on the
// built site, as a reader does, and fails on:
//   - a console error or warning, an uncaught exception, a failed request
//     or an answer of 400 or more, on any page;
//   - a page wider than the screen at 390 px;
//   - a step-through that shows the recorded JSON in place of the live
//     wasm run (a renamed wasm export, a bundle that does not load);
//   - a story that does not reach its last screen, a step-through that
//     does not reach its last step, a story player that does not play or
//     does not stop;
//   - a tour (public/tour.js) whose title, chapter menu, bridge or chapter
//     bar is missing, or a flavor page whose "Watch this flavor" does not
//     play its chapter;
//   - a paper walkthrough (public/paper.js) whose scene does not reach its
//     last step, or does not fit a phone, and an op or a kind of scene that
//     does not draw (tests/paper-scenes.mjs);
//   - an exercise that the scripted clicks on Deliver and Drop do not
//     solve, and the Ready and quorum widgets that do not answer;
//   - the playground (public/playground/): a tour that does not reach its
//     end, and a block, a terminal line, Stop, Pause or a new cell that does
//     not do what it says.
// No test is skipped, and a red run is not run again (AGENTS.md).
import { expect, test } from "@playwright/test";
import { readFileSync, readdirSync, statSync } from "node:fs";
import { join, relative } from "node:path";
import { fileURLToPath } from "node:url";
import { frames } from "../src/lib/papers.mjs";
import { measure, prose } from "../src/lib/words.mjs";
import { CHART, CHART2, STAGE, STAGE2, TIMELINE, TIMELINE2 } from "./paper-scenes.mjs";

const DIST = fileURLToPath(new URL("../dist/", import.meta.url));

// Every page of the built site: each index.html that is not a redirect.
function pages() {
  const out = [];
  (function walk(dir) {
    for (const name of readdirSync(dir)) {
      const path = join(dir, name);
      if (statSync(path).isDirectory()) walk(path);
      else if (name === "index.html" && !/http-equiv="refresh"/.test(readFileSync(path, "utf8"))) {
        out.push(relative(DIST, dir).split("\\").join("/").replace(/(.)$/, "$1/"));
      }
    }
  })(DIST);
  return out.sort();
}
const PAGES = pages();
// The pages with a step-through: the trace is inlined as <script id="trace">.
// The tour page inlines the runs of its chapters, with no step-through.
const html = (p) => readFileSync(join(DIST, p, "index.html"), "utf8");
const TRACED = PAGES.filter((p) => html(p).includes('id="trace"') && !html(p).includes('data-tour="on"'));

// Collect every problem the page reports. `check()` fails the test on any.
function watch(page) {
  const problems = [];
  page.on("console", (m) => {
    if (m.type() === "error" || m.type() === "warning") problems.push(`console ${m.type()}: ${m.text()}`);
  });
  page.on("pageerror", (e) => problems.push(`uncaught: ${e.message}`));
  page.on("requestfailed", (r) => problems.push(`request failed: ${r.url()} (${r.failure()?.errorText})`));
  page.on("response", (r) => {
    if (r.status() >= 400) problems.push(`HTTP ${r.status()}: ${r.url()}`);
  });
  return { check: () => expect(problems, "the page reports no problem").toEqual([]) };
}

test("the site has pages, and some of them have a step-through", () => {
  expect(PAGES.length).toBeGreaterThan(15);
  expect(TRACED.length).toBeGreaterThan(3);
});

for (const path of PAGES) {
  test(`/${path} loads with no error, and does not scroll sideways at 390 px`, async ({ page }) => {
    const w = watch(page);
    for (const width of [1280, 390]) {
      await page.setViewportSize({ width, height: 900 });
      await page.goto(path, { waitUntil: "networkidle" });
      if (width === 390) {
        const wide = await page.evaluate(() => {
          const doc = document.documentElement;
          return { scroll: doc.scrollWidth, client: doc.clientWidth };
        });
        expect(wide.scroll, "no sideways scroll at 390 px").toBeLessThanOrEqual(wide.client);
      }
    }
    w.check();
  });
}

for (const path of TRACED) {
  test(`/${path}: the step-through runs live, every story and every run reach their end`, async ({ page }) => {
    const w = watch(page);
    await page.goto(path);
    const steps = page.locator(".panel.steps");
    // steps.js draws the recorded trace, then the live run once the wasm
    // answers `paxos_trace`: the chip says "live" only then.
    await expect(steps.locator(".panel-head .chip-status").first()).toHaveText("live");

    // Every story, to its last screen. With reduced motion a screen is
    // drawn at once; Continue on a question answers "Show me".
    const story = page.locator(".panel.story");
    if (await story.count()) {
      const ran = await page.evaluate(() => {
        const panel = document.querySelector(".panel.story");
        const next = [...panel.querySelectorAll(".story-controls button")].find((b) => b.textContent === "Continue" || b.textContent === "Skip");
        const counter = panel.querySelector(".panel-head .meta");
        const runs = [...panel.querySelectorAll(".story-others button[data-run]")];
        const out = [];
        const all = runs.length ? runs : [null];
        for (const pick of all) {
          if (pick) pick.click();
          let guard = 0;
          for (;;) {
            const m = /screen (\d+) \/ (\d+)/.exec(counter.textContent);
            const waiting = !panel.querySelector(".story-quiz").hidden && panel.querySelector(".story-answers:not(.done)");
            if (m && m[1] === m[2] && !waiting) { out.push({ run: pick ? pick.dataset.run : "first", screens: Number(m[2]) }); break; }
            if (++guard > 500) { out.push({ run: pick ? pick.dataset.run : "first", stuck: counter.textContent }); break; }
            next.click();
          }
        }
        return out;
      });
      for (const r of ran) expect(r.stuck, `story ${r.run} reaches its last screen`).toBeUndefined();
      expect(ran.length).toBeGreaterThan(0);
      // Open the step-through from the story, as a reader does.
      await story.getByText("Show each message").click();
    }

    // Every run of the step-through ("What if"), stepped to its last step.
    await expect(steps).toBeVisible();
    const runs = await page.evaluate(() => {
      const panel = document.querySelector(".panel.steps");
      const step = [...panel.querySelectorAll(".steps-controls button")].find((b) => b.textContent === "Step");
      const restart = [...panel.querySelectorAll(".steps-controls button")].find((b) => b.textContent === "Restart");
      const count = panel.querySelector(".panel-head .meta");
      const out = [];
      for (const pick of panel.querySelectorAll(".steps-whatif button")) {
        pick.click();
        if (!restart.disabled) restart.click();
        let guard = 0;
        while (!step.disabled && ++guard < 5000) step.click();
        const m = /step (\d+) \/ (\d+)/.exec(count.textContent);
        out.push({ run: pick.textContent, at: m && Number(m[1]), of: m && Number(m[2]) });
      }
      return out;
    });
    expect(runs.length).toBeGreaterThan(0);
    for (const r of runs) {
      expect(r.of, `run "${r.run}" has steps`).toBeGreaterThan(0);
      expect(r.at, `run "${r.run}" reaches its last step`).toBe(r.of);
    }
    w.check();
  });
}

// The player of the story (public/story.js): Play moves on by itself, Pause
// stops it, any other control stops it, and with reduced motion there is no
// Play (the other tests run with reduced motion).
test("/paxos/single-decree/: the story player plays, pauses and stops on a control", async ({ browser }) => {
  const context = await browser.newContext({ reducedMotion: "no-preference", baseURL: test.info().project.use.baseURL });
  const page = await context.newPage();
  const w = watch(page);
  await page.goto("paxos/single-decree/");
  const story = page.locator(".panel.story");
  const counter = story.locator(".panel-head .meta");
  const play = story.locator(".story-play");
  await expect(counter).toHaveText(/^screen 1 \//);
  await expect(play).toBeVisible();
  await expect(story.locator(".story-mark")).toHaveCount(await page.evaluate(() => {
    const t = JSON.parse(document.getElementById("trace").textContent);
    return t.scenarios.find((s) => s.beats && s.beats.length).beats.length;
  }));
  const playing = () => page.evaluate(() => window.paxosStory.playing());
  // Fast, so that the test does not wait long for the time to read. Screen 2
  // rests for 2.2 s / 4 at least, a wide window for the Pause below.
  await page.evaluate(() => window.paxosStory.speed(4));
  await play.click();
  await expect(play).toHaveText("Pause");
  await expect(counter).toHaveText(/^screen 2 \//, { timeout: 20_000 });
  await expect.poll(playing).toBe(true);
  await play.click();
  await expect(play).toHaveText("Play");
  expect(await playing()).toBe(false);
  const stopped = await counter.textContent();
  await page.waitForTimeout(1500);
  await expect(counter).toHaveText(stopped);
  // Played on, the run stops by itself at its first question.
  const ask = await page.evaluate(() => {
    const t = JSON.parse(document.getElementById("trace").textContent);
    return t.scenarios.find((s) => s.beats && s.beats.length).beats.findIndex((b) => b.question);
  });
  expect(ask).toBeGreaterThan(1);
  await page.evaluate(() => window.paxosStory.speed(20));
  await play.click();
  await expect(counter).toHaveText(new RegExp(`^screen ${ask + 1} \\/`), { timeout: 20_000 });
  await expect(play).toHaveText("Play");
  await story.locator("button.story-answer").first().click();
  // Play again, then a press on Back stops it.
  await play.click();
  await expect.poll(playing).toBe(true);
  await story.getByRole("button", { name: "Back" }).click();
  await expect(play).toHaveText("Play");
  // "Show each message" stops it too: the address stays the step-through's.
  await play.click();
  await expect.poll(playing).toBe(true);
  await story.locator(".story-foot a").click();
  expect(await playing()).toBe(false);
  await page.waitForTimeout(1500);
  expect(page.url()).toMatch(/&step=\d+$/);
  await page.locator(".panel.steps").getByText("Back to the story").click();
  await expect(story).toBeVisible();
  expect(await playing()).toBe(false);
  // A mark of the progress line opens its screen and keeps the focus, so
  // the arrow keys go on.
  await story.locator(".story-mark").nth(1).click();
  await expect(counter).toHaveText(/^screen 2 \//);
  await page.keyboard.press("ArrowRight");
  await expect(counter).toHaveText(/^screen 3 \//);
  w.check();
  await context.close();
});

test("/paxos/single-decree/: with reduced motion the story has no Play", async ({ page }) => {
  await page.goto("paxos/single-decree/");
  const story = page.locator(".panel.story");
  await expect(story).toBeVisible();
  await expect(story.getByRole("button", { name: "Back" })).toBeVisible();
  await expect(story.locator(".story-play")).toHaveCount(1);
  await expect(story.locator(".story-play")).toBeHidden();
  await expect(story.locator(".story-speed")).toBeHidden();
});

// The tour (public/tour.js, src/tour.ts): the title screen with Play and the
// chapter menu, a chapter started from the menu opens on its bridge, then its
// first run plays in watch mode (no question), and the address names the
// chapter only. Chapter 1 has no bridge.
test("/paxos/tour/: the title, the chapter menu, a bridge and a chapter", async ({ page }) => {
  const w = watch(page);
  await page.setViewportSize({ width: 390, height: 660 });
  await page.goto("paxos/tour/");
  const screen = page.locator(".tour-screen");
  await expect(screen).toBeVisible();
  await expect(screen.locator(".tour-play")).toBeVisible();
  const chapters = screen.locator(".tour-chapter");
  await expect(chapters).toHaveCount(7);
  await expect(page.locator(".panel.story")).toBeHidden();
  // The title screen fits a phone: Play is above the fold.
  const box = await screen.locator(".tour-play").boundingBox();
  expect(box.y + box.height).toBeLessThanOrEqual(660);
  await chapters.nth(2).click();
  await expect(screen.locator(".tour-bridge")).toBeVisible();
  expect(page.url()).toMatch(/#chapter=the-log$/);
  await screen.locator(".tour-next").click();
  const story = page.locator(".panel.story");
  await expect(story).toBeVisible();
  await expect(story.locator(".tour-bar")).toBeVisible();
  await expect(story.locator(".tour-bar")).toContainText("Chapter 3/7");
  await expect(story.locator(".story-mark.ask")).toHaveCount(0);
  // Every chapter fits a 390 x 660 phone under the site's header.
  const fits = await page.evaluate(() => {
    const header = document.querySelector("header");
    const out = [];
    for (let k = 0; k < 7; k++) {
      document.querySelector(".tour-menu-btn").click();
      document.querySelectorAll(".tour-chapter")[k].click();
      const next = document.querySelector(".tour-screen:not([hidden]) .tour-next");
      if (next) next.click();
      // Each screen of the chapter's runs, from its first to its end.
      const panel = document.querySelector(".panel.story");
      const cont = [...panel.querySelectorAll(".story-controls button")].find((b) => b.textContent === "Continue");
      let height = 0;
      let screens = 0;
      for (let guard = 0; !panel.hidden && guard < 200; guard++) {
        height = Math.max(height, panel.getBoundingClientRect().height + header.getBoundingClientRect().height);
        screens += 1;
        cont.click();
      }
      out.push({ chapter: k + 1, height, screens });
    }
    return out;
  });
  // The screens of each chapter: the beats of its runs (the tour data).
  const beats = await page.evaluate(() => {
    const trace = JSON.parse(document.getElementById("trace").textContent);
    const tour = JSON.parse(document.getElementById("tour").textContent);
    return tour.chapters.map((ch) => ch.runs.reduce((n, id) => n + trace.scenarios.find((s) => s.id === id).beats.length, 0));
  });
  expect(fits.length).toBe(7);
  for (const f of fits) {
    expect(f.screens, `chapter ${f.chapter} shows each screen`).toBe(beats[f.chapter - 1]);
    expect(f.height, `chapter ${f.chapter} is drawn`).toBeGreaterThan(200);
    expect(f.height, `chapter ${f.chapter} fits 660 px`).toBeLessThanOrEqual(660);
  }
  // The end of the last chapter: the tour is done, and the menu is there.
  await expect(screen.locator(".tour-done")).toHaveText("The tour is done.");
  // The end of the tour has no main button: the focus is still on a button
  // of the screen, so the keys go on.
  expect(await page.evaluate(() => !!document.activeElement && !!document.activeElement.closest(".tour-screen"))).toBe(true);
  // Chapter 2 opens on its own bridge, then its first run.
  await chapters.nth(1).click();
  await expect(screen.locator(".tour-bridge")).toHaveText("A phase cannot wait for every acceptor, because some of them are down.");
  await screen.locator(".tour-next").click();
  await expect(screen).toBeHidden();
  await expect(story.locator(".tour-bar")).toContainText("Chapter 2/7");
  await expect(story.locator(".story-quiz")).toBeHidden();
  await expect(story.locator(".story-foot")).toBeHidden();
  // Back to the menu; chapter 1 opens on its first run, with no bridge.
  await story.locator(".tour-menu-btn").click();
  await chapters.nth(0).click();
  await expect(story).toBeVisible();
  await expect(story.locator(".tour-bar")).toContainText("Chapter 1/7");
  w.check();
});

// The tour with motion: Play goes from a chapter to its
// end, the countdown shows and Stop stops it, the keys work, a hidden page
// stops the countdown, and a chapter opened from the address does not move.
test("/paxos/tour/: Play goes on to the end of a chapter, the countdown stops, and Space pauses", async ({ browser }) => {
  const context = await browser.newContext({ reducedMotion: "no-preference" });
  const page = await context.newPage();
  const w = watch(page);
  await page.goto("paxos/tour/#chapter=the-log");
  const screen = page.locator(".tour-screen");
  const story = page.locator(".panel.story");
  const playing = () => page.evaluate(() => window.paxosStory.playing());
  // The chapter opens on its bridge, the problem line of Multi-Paxos.
  await expect(screen.locator(".tour-bridge")).toHaveText("A journal needs many values in order, and two round trips per record is slow.");
  await page.evaluate(() => window.paxosStory.speed(20));
  await page.keyboard.press(" ");
  await expect(story).toBeVisible();
  await expect.poll(playing).toBe(true);
  // Space on the story pauses it, and Play goes on.
  await page.keyboard.press(" ");
  await expect.poll(playing).toBe(false);
  await story.locator(".story-play").click();
  // The chapter ends: the countdown shows, and Stop stops it.
  await expect(screen.locator(".tour-count")).toContainText("Next chapter in", { timeout: 30_000 });
  await screen.locator(".tour-stop").click();
  await expect(screen.locator(".tour-count")).toHaveText("");
  // Longer than the countdown: Stop stopped the timer, not only its text.
  await page.waitForTimeout(6000);
  await expect(screen.locator(".tour-done")).toBeVisible();
  // Next chapter: "Reads" opens on its own bridge, and the bridge goes on
  // to the run by itself after the time to read it.
  await screen.locator(".tour-next").click();
  await expect(screen.locator(".tour-bridge")).toHaveText("If every read goes through the leader, the leader does all the work.");
  await expect(story.locator(".tour-bar")).toContainText("Chapter 4/7", { timeout: 15_000 });
  await expect.poll(playing).toBe(true);
  // To its end, then a hidden page stops the countdown and its text.
  await expect(screen.locator(".tour-count")).toContainText("Next chapter in", { timeout: 30_000 });
  await page.evaluate(() => {
    Object.defineProperty(document, "hidden", { configurable: true, get: () => true });
    document.dispatchEvent(new Event("visibilitychange"));
  });
  await expect(screen.locator(".tour-count")).toHaveText("");
  await page.waitForTimeout(6000);
  await expect(screen.locator(".tour-done")).toBeVisible();
  w.check();
  await context.close();
});

test("/paxos/tour/: a chapter opened from the address does not move before Play", async ({ browser }) => {
  const context = await browser.newContext({ reducedMotion: "no-preference" });
  const page = await context.newPage();
  const w = watch(page);
  await page.goto("paxos/tour/#chapter=one-value");
  const story = page.locator(".panel.story");
  await expect(story).toBeVisible();
  await expect(story.locator(".story-controls .btn.primary")).toHaveText("Continue");
  expect(await page.evaluate(() => window.paxosStory.playing())).toBe(false);
  w.check();
  await context.close();
});

test("/paxos/single-decree/: Watch this flavor plays the chapter in place, and Stop watching leaves it", async ({ page }) => {
  const w = watch(page);
  await page.goto("paxos/single-decree/");
  const story = page.locator(".panel.story");
  const watchBtn = story.locator(".tour-watch");
  await expect(watchBtn).toHaveText(/^▶ Watch this flavor \(\d+ min\)$/);
  // The address as the reader opened it: no exercise named.
  const before = "";
  await watchBtn.click();
  await expect(watchBtn).toBeHidden();
  await expect(story.locator(".tour-bar")).toBeVisible();
  await expect(story.locator(".tour-bar")).toContainText("Chapter 1/7");
  await expect(story.locator(".story-foot")).toBeHidden();
  expect(await page.evaluate(() => window.paxosStory.watching())).toBe(true);
  await story.locator(".tour-menu-btn").click();
  expect(await page.evaluate(() => window.paxosStory.watching())).toBe(false);
  await expect(story.locator(".story-foot")).toBeVisible();
  await expect(watchBtn).toBeVisible();
  // The lesson comes back: its questions, and the address of the reader's
  // own place (the first screen, untouched: the address as it was).
  await expect(story.locator(".story-mark.ask")).not.toHaveCount(0);
  // The exercises mount once the engine loads, after the page: their first
  // mount keeps the address too.
  await expect(page.locator("#your-turn-lab .lab-tab").first()).toBeVisible();
  expect(new URL(page.url()).hash).toBe(before);
  // Go deeper on a flavor page opens the lesson in place.
  await watchBtn.click();
  await page.evaluate(() => {
    const p = document.querySelector(".panel.story");
    const cont = [...p.querySelectorAll(".story-controls button")].find((b) => b.textContent === "Continue");
    for (let i = 0; i < 100 && !p.hidden; i++) cont.click();
  });
  const end = page.locator(".tour-screen");
  await expect(end.locator(".tour-done")).toHaveText("This chapter is done.");
  // The place in the whole tour moves to the next chapter of the course,
  // which is on another page.
  expect(await page.evaluate(() => JSON.parse(localStorage.getItem("paros-course-v1")).tour.at.chapter)).toBe("majority");
  await end.locator(".tour-deeper").click();
  await expect(story).toBeVisible();
  expect(await page.evaluate(() => window.paxosStory.watching())).toBe(false);
  await expect(story.locator(".panel-head .meta")).toHaveText(/^screen 1 \//);
  w.check();
});

// One exercise of each lesson that has exercises (src/course.ts), solved by
// clicks on the page's own buttons. Each move names the messages it acts on
// by the data-kind, data-from and data-to of their row (public/lab.js); the
// moves follow the `solution` of each exercise in
// crates/support/paros-wasm/src/paxos/lab.rs.
//   ["settle", f]   Deliver the first message that f matches, until none is left
//   ["deliver", f]  Deliver the first message that f matches
//   ["drop", f]     Drop every message that f matches
//   ["extra", text] press the extra move with that text
// A filter f: { kind: [..], from, to, notTo, or: [f, ..] }, with lanes named
// as the engine names them ("n3" is node or acceptor 3); {} matches all.
const EXERCISES = [
  {
    page: "paxos/single-decree/",
    id: "vote-not-chosen",
    intro: true,
    moves: [
      ["settle", { kind: ["Prepare", "Promise"] }],
      ["deliver", { kind: ["Accept"], to: "n1" }],
      ["drop", { kind: ["Accept"] }],
      ["settle", {}],
    ],
  },
  { page: "paxos/quorums/", id: "majority", intro: true, moves: [["settle", { notTo: "n3" }], ["drop", { to: "n3" }]] },
  {
    page: "paxos/multi-paxos/",
    id: "gap",
    intro: true,
    moves: [
      ["extra", "The client writes bravo"],
      ["drop", { kind: ["Accept"] }],
      ["extra", "The client writes charlie"],
      ["settle", { or: [{ notTo: "n0" }, { kind: ["Accepted"] }] }],
      ["extra", "Node 0 crashes"],
      ["extra", "Node 1 starts an election"],
      ["settle", {}],
    ],
  },
  {
    page: "paxos/multi-paxos/",
    id: "read",
    intro: true,
    moves: [
      ["extra", "A client reads from node 2"],
      ["deliver", { kind: ["PreRead"], from: "n2", to: "n2" }],
      ["deliver", { kind: ["PreReadAck"], from: "n2", to: "n2" }],
      ["deliver", { kind: ["PreRead"], from: "n2", to: "n1" }],
      ["deliver", { kind: ["PreReadAck"], from: "n1", to: "n2" }],
      ["deliver", { kind: ["Read"], from: "n2", to: "n2" }],
      ["deliver", { kind: ["Accepted"], from: "n1", to: "n0" }],
      ["deliver", { kind: ["Commit"], to: "n2" }],
    ],
  },
  {
    page: "paxos/quorums/",
    id: "grid-column",
    intro: true,
    moves: [["extra", "The client writes alpha"], ["settle", {}], ["extra", "The client writes bravo"], ["settle", {}]],
  },
  {
    page: "paxos/compartmentalized/",
    id: "proxy-down",
    intro: true,
    moves: [
      ["extra", "The client writes bravo"],
      ["settle", {}],
      ["extra", "Replica 0 asks for a new round"],
      ["settle", {}],
    ],
  },
  { page: "paxos/matchmaker/", id: "old-set", moves: [["extra", "Node 3 starts an election"], ["settle", {}]] },
];

for (const ex of EXERCISES) {
  test(`/${ex.page}: the exercise "${ex.id}" is solved by clicks on Deliver and Drop`, async ({ page }) => {
    const w = watch(page);
    await page.goto(`${ex.page}#lab=${ex.id}`);
    const lab = page.locator("#your-turn-lab");
    await expect(lab.locator(".lab-tab.now")).toBeVisible();
    const done = lab.locator(".lab-done");
    await expect(done).toBeHidden();
    // The stage of the story (public/stage.js) draws the parties from the
    // engine's typed state: a log world names its leader.
    await expect(lab.locator(".stage-node").first()).toBeVisible();
    // A guided exercise with an intro opens on it; Skip leaves it set up.
    if (ex.intro) {
      await expect(lab.locator(".lab-narrator")).toBeVisible();
      await lab.locator(".lab-narrator-skip").click();
      await expect(lab.locator(".lab-narrator")).toBeHidden();
    }
    if (ex.id === "gap") await expect(lab.locator(".stage-node.leader")).toHaveCount(1);
    const problem = await page.evaluate((moves) => {
      const panel = document.getElementById("your-turn-lab");
      const matches = (li, f) => {
        if (f.or) return f.or.some((g) => matches(li, g));
        if (f.kind && !f.kind.includes(li.dataset.kind)) return false;
        if (f.from != null && li.dataset.from !== f.from) return false;
        if (f.to != null && li.dataset.to !== f.to) return false;
        if (f.notTo != null && li.dataset.to === f.notTo) return false;
        return true;
      };
      const wire = () => [...panel.querySelectorAll(".lab-wire li.lab-msg")];
      const press = (li, text) => [...li.querySelectorAll("button")].find((b) => b.textContent === text).click();
      const refused = () => {
        const said = panel.querySelector(".lab-said");
        return said.querySelector(".chip-status.refused") ? said.textContent : null;
      };
      for (const [kind, arg] of moves) {
        if (kind === "extra") {
          const b = [...panel.querySelectorAll(".lab-extras button")].find((x) => x.textContent === arg);
          if (!b) return `no extra move "${arg}"`;
          b.click();
        } else if (kind === "deliver") {
          const li = wire().find((x) => matches(x, arg));
          if (!li) return `no message to deliver for ${JSON.stringify(arg)}`;
          press(li, "Deliver");
        } else if (kind === "settle") {
          let guard = 0;
          for (let li; (li = wire().find((x) => matches(x, arg))); ) {
            if (++guard > 500) return `settle ${JSON.stringify(arg)} does not end`;
            press(li, "Deliver");
            if (refused()) return `refused: ${refused()}`;
          }
        } else if (kind === "drop") {
          // Each Drop draws the wire again: find the next match each time.
          let guard = 0;
          for (let li; (li = wire().find((x) => matches(x, arg))); ) {
            if (++guard > 500) return `drop ${JSON.stringify(arg)} does not end`;
            press(li, "Drop");
          }
        }
        if (refused()) return `refused: ${refused()}`;
      }
      return null;
    }, ex.moves);
    expect(problem).toBeNull();
    await expect(done, "the page says the goal holds").toBeVisible();
    await expect(done).not.toBeEmpty();
    await expect(lab.locator(".lab-tab.now .lab-tab-n")).toHaveText("✓");
    w.check();
  });
}

// A press with the keyboard draws the widget again, and the focus stays on the
// same button.
async function keepsFocus(button) {
  await button.focus();
  await button.press("Enter");
  await expect(button).toBeFocused();
}

// The lines of moves that once stopped the module: every exercise of the page
// stays alive after them.
test("/paxos/single-decree/: a late Commit does not stop the exercises", async ({ page }) => {
  const w = watch(page);
  await page.goto("paxos/single-decree/#lab=duel");
  const lab = page.locator(".panel", { has: page.locator(".lab-tabs") });
  const deliverNoCommit = async () => {
    const next = lab.locator(`.lab-wire .lab-msg:not([data-kind="Commit"])`).first();
    while (await next.count()) await next.getByRole("button", { name: "Deliver" }).click();
  };
  await lab.getByRole("button", { name: "Proposer 5 opens a ballot for alpha" }).click();
  await deliverNoCommit();
  await lab.getByRole("button", { name: "Proposer 8 opens a ballot for bravo" }).click();
  await deliverNoCommit();
  await lab.getByRole("button", { name: "Deliver all" }).click();
  await expect(lab.locator(".lab-wire")).toContainText("Nothing is on the wire");
  await expect(lab.locator(".lab-chosen")).not.toContainText("two values");
  // "Deliver all" is disabled after its press: the focus goes to no other
  // button, so a second press changes nothing.
  await lab.getByRole("button", { name: "Start again" }).click();
  await lab.getByRole("button", { name: "Proposer 5 opens a ballot for alpha" }).click();
  await lab.getByRole("button", { name: "Deliver all" }).press("Enter");
  await expect(lab.getByRole("button", { name: "Deliver all" })).toBeDisabled();
  await expect(lab).toBeFocused();
  const drawn = await lab.textContent();
  await page.keyboard.press("Enter");
  expect(await lab.textContent()).toBe(drawn);
  await keepsFocus(lab.locator(".lab-tab").nth(1));
  await expect(lab.locator(".lab-tab.now")).toHaveCount(1);
  w.check();
});

test("/paxos/quorums/: the quorum picker answers from the wasm", async ({ page }) => {
  const w = watch(page);
  await page.goto("paxos/quorums/");
  const picker = page.locator(".panel.picker");
  await expect(picker.locator(".picker-line").first()).toBeVisible();
  const before = await picker.locator(".picker-result").textContent();
  await picker.locator(".picker-acceptor").first().click();
  await picker.locator(".picker-acceptor").nth(1).click();
  await expect(picker.locator(".picker-acceptor.down")).toHaveCount(2);
  await expect(picker.locator(".picker-result")).not.toHaveText(before);
  // One acceptor of each column is up and no row is whole: no election.
  await picker.getByRole("button", { name: "Majority" }).click();
  await picker.getByRole("button", { name: "Grid" }).click();
  await picker.locator(".picker-acceptor").nth(0).click();
  await picker.locator(".picker-acceptor").nth(4).click();
  await expect(picker.locator(".picker-line").first()).toContainText("no");
  await expect(picker.locator(".picker-line").first()).toContainText("one full row");
  await keepsFocus(picker.locator(".picker-acceptor").nth(2));
  w.check();
});

test("/code/driver/: the Ready widget elects a leader and commits a write", async ({ page }) => {
  const w = watch(page);
  await page.goto("code/driver/");
  const widget = page.locator('[data-widget="ready"]');
  const node0 = widget.locator(".lab-node").first();
  await expect(node0).toBeVisible();
  await node0.getByRole("button", { name: "timeout" }).click();
  await expect(widget).toContainText("ready() #1");
  await widget.getByRole("button", { name: "deliver all" }).click();
  await node0.getByRole("button", { name: "write" }).click();
  await widget.getByRole("button", { name: "deliver all" }).click();
  await expect(node0.locator(".lab-state")).toContainText("1 chosen");
  // The leader that a timeout elected keeps its place on the next ticks.
  const tick = node0.getByRole("button", { name: "tick" });
  for (let i = 0; i < 3; i++) await keepsFocus(tick);
  await expect(node0).toContainText("leader");
  w.check();
});

// A guided exercise (lab.js, `parts` in paros-wasm's lab.rs), on "gap":
// the intro plays step by step with Next (reduced motion: no Play), the goal
// is a checklist, the Hint has three levels and the third outlines the
// button to press, a dead end says so and Undo leaves it, and "Show me how"
// plays the guide to its end with every line of the checklist marked, but
// never counts as solved; "Now you" starts again.
test("/paxos/multi-paxos/: the guided exercise: intro, checklist, hints, dead end, Show me how", async ({ page }) => {
  const w = watch(page);
  await page.goto("paxos/multi-paxos/#lab=gap");
  const lab = page.locator("#your-turn-lab");
  const narr = lab.locator(".lab-narrator");
  await expect(narr).toBeVisible();
  await expect(lab.locator(".lab-narrator-play")).toBeHidden();
  await expect(lab.locator(".lab-narrator-at")).toHaveText("Intro 1/2");
  // The reader's moves wait while the intro plays.
  await expect(lab.locator(".lab-extras .btn").first()).toBeDisabled();
  await lab.locator(".lab-narrator-bar .btn", { hasText: /^Next$/ }).click();
  await expect(lab.locator(".lab-narrator-at")).toHaveText("Intro 2/2");
  await lab.locator(".lab-narrator-bar .btn", { hasText: /^Next$/ }).click();
  await expect(narr).toBeHidden();
  await expect(lab.locator(".lab-chosen")).toContainText("slot 0 = alpha");
  // The checklist: four lines, none holds yet.
  const parts = lab.locator(".lab-parts li");
  await expect(parts).toHaveCount(4);
  await expect(lab.locator(".lab-parts li.holds")).toHaveCount(0);
  // Three levels of hint; the third outlines the move to press.
  const hint = lab.locator(".lab-hint-btn");
  await hint.click();
  await expect(lab.locator(".lab-hint p")).toHaveCount(1);
  await hint.click();
  await expect(lab.locator(".lab-hint p")).toHaveCount(2);
  await hint.click();
  await expect(lab.locator(".btn.lab-next")).toHaveText("The client writes bravo");
  await lab.locator(".btn.lab-next").click();
  // The hint of the same line goes on outlining the next move: an Accept to drop.
  await expect(lab.locator(".btn.lab-next")).toHaveText("Drop");
  // A dead end: an Accept of slot 1 reaches node 1.
  await lab.locator('.lab-msg[data-kind="Accept"][data-to="n1"] .lab-deliver').click();
  const stuck = lab.locator(".lab-stuck");
  await expect(stuck).toBeVisible();
  await expect(lab.locator(".lab-hint-btn")).toBeHidden();
  await stuck.locator(".btn", { hasText: "Undo" }).click();
  await expect(stuck).toBeHidden();
  // Show me how: the guide from the start, step by step, to its end.
  await lab.locator(".lab-show-btn").click();
  await expect(narr).toBeVisible();
  await expect(lab.locator(".lab-narrator-at")).toHaveText(/^Step 1\/\d+$/);
  // While the reader reads why, the button of the first move (an extra
  // move) has the outline; then the next step's first move (a Drop).
  await expect(lab.locator(".lab-extras .btn.lab-next")).toHaveText("The client writes bravo");
  await lab.locator(".lab-narrator-bar .btn", { hasText: /^Next$/ }).click();
  await expect(lab.locator(".lab-narrator-at")).toHaveText(/^Step 2\/\d+$/);
  await expect(lab.locator(".lab-wire .btn.lab-next")).toHaveText("Drop");
  for (let i = 0; i < 20 && (await lab.locator(".lab-narrator-skip").textContent()) !== "Now you"; i++) {
    await lab.locator(".lab-narrator-bar .btn", { hasText: /^Next$/ }).click();
  }
  await expect(lab.locator(".lab-narrator-skip")).toHaveText("Now you");
  await expect(lab.locator(".lab-parts li.holds")).toHaveCount(4);
  await expect(lab.locator(".lab-done")).toBeHidden();
  expect(await page.evaluate(() => {
    const st = JSON.parse(localStorage.getItem("paros-course-v1") || "{}");
    return !!(st.solved && st.solved.gap);
  })).toBe(false);
  // Now you: the exercise starts again, with no intro.
  await lab.locator(".lab-narrator-skip").click();
  await expect(narr).toBeHidden();
  await expect(lab.locator(".lab-parts li.holds")).toHaveCount(0);
  await expect(lab.locator(".lab-extras .btn").first()).toBeEnabled();
  w.check();
});

// "Show me how" with motion: the press plays the guide by itself, each
// move's button is outlined before it plays, Pause stops it, and Play goes
// on to the end; Skip during a moving intro leaves the lab set up.
test("/paxos/multi-paxos/: Show me how plays by itself with motion, and Skip stops a moving intro", async ({ browser }) => {
  const context = await browser.newContext({ reducedMotion: "no-preference" });
  const page = await context.newPage();
  const w = watch(page);
  await page.goto("paxos/multi-paxos/#lab=gap");
  const lab = page.locator("#your-turn-lab");
  await expect(lab.locator(".lab-narrator")).toBeVisible();
  // Play the intro, then Skip while its messages move.
  await lab.locator(".lab-narrator-play").click();
  await expect(lab.locator(".lab-narrator-at")).toHaveText("Intro 1/2");
  await page.waitForTimeout(600);
  await lab.locator(".lab-narrator-skip").click();
  await expect(lab.locator(".lab-narrator")).toBeHidden();
  await expect(lab.locator(".lab-chosen")).toContainText("slot 0 = alpha");
  await expect(lab.locator(".lab-extras .btn").first()).toBeEnabled();
  await expect(lab.locator(".lab-msg")).toHaveCount(0);
  // Show me how plays by itself, at the fastest speed.
  await lab.locator(".lab-show-btn").click();
  await lab.locator(".lab-narrator-speed").press("Enter");
  await expect(lab.locator(".lab-narrator-play")).toHaveText("Pause");
  await expect(lab.locator(".lab-narrator-at")).toHaveText(/^Step 2\//, { timeout: 20000 });
  // The pressed button is still there with another text: it keeps the focus
  // while the messages of the steps are drawn.
  await expect(lab.locator(".lab-narrator-speed")).toBeFocused();
  // Pause: a step that plays ends, and then nothing moves on.
  await lab.locator(".lab-narrator-play").click();
  await expect(lab.locator(".lab-narrator-play")).toHaveText("Play");
  await page.waitForTimeout(8000);
  const at = await lab.locator(".lab-narrator-at").textContent();
  await page.waitForTimeout(3000);
  await expect(lab.locator(".lab-narrator-at")).toHaveText(at);
  await lab.locator(".lab-narrator-play").click();
  await expect(lab.locator(".lab-narrator-skip")).toHaveText("Now you", { timeout: 90000 });
  await expect(lab.locator(".lab-parts li.holds")).toHaveCount(4);
  await expect(lab.locator(".lab-done")).toBeHidden();
  await lab.locator(".lab-narrator-skip").click();
  await expect(lab.locator(".lab-parts li.holds")).toHaveCount(0);
  w.check();
  await context.close();
});

// The data walks (tour plan, step F5): every chapter of the tour plays to
// its end with motion at speed 8, and every exercise that has a guide
// plays "Show me how" to its end and is not solved. Both read the chapters
// from the tour page's own data, so a new chapter, or a new guide on a
// chapter's page, is in the walk with no change here.
async function tourChapters(page) {
  await page.goto("paxos/tour/");
  return page.evaluate(() => JSON.parse(document.getElementById("tour").textContent).chapters);
}

test("/paxos/tour/: every chapter plays to its end at speed 8", async ({ browser }) => {
  test.setTimeout(600_000);
  const context = await browser.newContext({ reducedMotion: "no-preference" });
  const page = await context.newPage();
  const w = watch(page);
  const chapters = await tourChapters(page);
  expect(chapters.length).toBeGreaterThan(0);
  for (const [k, chapter] of chapters.entries()) {
    await page.goto("paxos/tour/");
    const screen = page.locator(".tour-screen");
    await screen.locator(".tour-chapter").nth(k).click();
    // A bridge first, when the chapter has one.
    if (chapter.bridge) await screen.locator(".tour-next").click();
    const story = page.locator(".panel.story");
    await expect(story.locator(".tour-bar")).toContainText(`Chapter ${chapter.n}/`);
    // A press on a chapter (or on Start after its bridge) is a press to
    // watch: the chapter plays already.
    await page.evaluate(() => window.paxosStory.speed(8));
    expect(await page.evaluate(() => window.paxosStory.playing())).toBe(true);
    // Each run of the chapter plays in its order.
    if (chapter.runs.length > 1) {
      for (let r = 1; r <= chapter.runs.length; r++) {
        await expect(story.locator(".tour-bar"), `chapter ${chapter.id} plays run ${r}`)
          .toContainText(`run ${r}/${chapter.runs.length}`, { timeout: 240_000 });
      }
    }
    await expect(screen.locator(".tour-done"), `chapter ${chapter.id} ends`).toBeVisible({ timeout: 240_000 });
    expect(await page.evaluate(() => window.paxosTour.chapter())).toBe(k);
  }
  w.check();
  await context.close();
});

test("every exercise with a guide plays Show me how to its end and is not solved", async ({ browser }) => {
  test.setTimeout(300_000);
  // With reduced motion each step of the narrator ends before the next
  // command, so the Next loop below has no race; the walk depends on it.
  const context = await browser.newContext({ reducedMotion: "reduce" });
  const page = await context.newPage();
  const w = watch(page);
  const chapters = await tourChapters(page);
  const pages = [...new Set(chapters.map((c) => new URL(c.deeper, "http://x").pathname.replace(/^\/paros\//, "")))];
  let demos = 0;
  for (const path of pages) {
    await page.goto(path);
    const lab = page.locator("#your-turn-lab");
    await expect(page.locator("[data-lab]"), `${path} has its exercises`).not.toHaveCount(0);
    const tabs = lab.locator(".lab-tab");
    await expect(tabs.first()).toBeVisible();
    const n = await tabs.count();
    for (let t = 0; t < n; t++) {
      await tabs.nth(t).click();
      const narr = lab.locator(".lab-narrator");
      if (await narr.isVisible()) await lab.locator(".lab-narrator-skip").click();
      await expect(narr).toBeHidden();
      const show = lab.locator(".lab-show-btn");
      // A guided exercise shows its checklist; it must also show its guide.
      if (!(await lab.locator(".lab-parts").isVisible())) continue;
      await expect(show, `${path} tab ${t}: a guided exercise has Show me how`).toBeVisible();
      const id = (await page.evaluate(() => /#lab=([\w-]+)/.exec(location.hash)?.[1])) || "";
      expect(id, `${path} tab ${t}: the address names the exercise`).not.toBe("");
      await show.click();
      const next = lab.locator(".lab-narrator-bar .btn", { hasText: /^Next$/ });
      for (let i = 0; i < 100 && (await lab.locator(".lab-narrator-skip").textContent()) !== "Now you"; i++) await next.click();
      await expect(lab.locator(".lab-narrator-skip"), `${path} ${id}: the demo ends`).toHaveText("Now you");
      // Every line of the goal holds, and the demo does not count: the
      // goal callout stays hidden (the main check), and the course keeps
      // no "solved" mark.
      const parts = await lab.locator(".lab-parts li").count();
      expect(parts, `${path} ${id}: a guided exercise has a checklist`).toBeGreaterThan(0);
      await expect(lab.locator(".lab-parts li.holds")).toHaveCount(parts);
      await expect(lab.locator(".lab-done")).toBeHidden();
      expect(await page.evaluate((k) => {
        const st = JSON.parse(localStorage.getItem("paros-course-v1") || "{}");
        return !!(st.solved && st.solved[k]);
      }, id)).toBe(false);
      await lab.locator(".lab-narrator-skip").click();
      demos += 1;
    }
  }
  expect(demos, "the walk meets the guided exercises").toBeGreaterThan(0);
  w.check();
  await context.close();
});

// The paper walkthroughs (src/papers.ts, public/paper.js). The index gives the
// pages, so a new topic is in these tests with no change here.
const PAPERS = "paxos/papers/";
const TOPICS = [...html(PAPERS).matchAll(/<li[^>]*><a href="\/paros\/(paxos\/papers\/[\w-]+\/[\w-]+\/)"/g)].map((m) => m[1]);

test("papers: the index links each topic page, once", () => {
  expect(TOPICS.length).toBeGreaterThan(0);
  expect([...TOPICS].sort()).toEqual(PAGES.filter((p) => p.startsWith(PAPERS) && p !== PAPERS));
});

// Plays a scene to its last step, then looks at each step on the way back.
async function playScene(scene) {
  await expect(scene).toContainText("A drawing of the paper, not a run of paros");
  const counter = scene.locator(".panel-head .meta");
  // Nothing plays before the reader presses Play.
  await expect(counter).toHaveText(/^0 \/ \d+$/);
  const last = Number((await counter.textContent()).split("/")[1]);
  const play = scene.locator(".paper-play");
  await play.click();
  await expect(counter).toHaveText(`${last} / ${last}`, { timeout: 60_000 });
  await expect(play).toHaveText("Play");
  // Each step, complete: the text is 11 px or more, and nothing leaves
  // the drawing or its box.
  const back = scene.getByRole("button", { name: "Back" });
  for (let k = last; ; k--) {
    await expect(counter).toHaveText(`${k} / ${last}`);
    const bad = await scene.evaluate((panel) => {
      const stage = panel.querySelector(".paper-stage"), box = stage.getBoundingClientRect(), out = [];
      if (box.height > 660) out.push(`the stage is ${box.height} px high`);
      for (const e of stage.querySelectorAll(".paper-actor, .paper-actor *, .paper-group-title, .paper-msg-label, .paper-text")) {
        const r = e.getBoundingClientRect(), what = `${e.className} "${e.textContent}"`;
        if (r.left < box.left || r.right > box.right || r.top < box.top || r.bottom > box.bottom) out.push(`${what} leaves the stage`);
        if (parseFloat(getComputedStyle(e).fontSize) < 11) out.push(`${what} is too small`);
        if (e.scrollWidth > e.clientWidth + 1 && e.clientWidth) out.push(`${what} does not fit its box`);
      }
      // No label of a message hides the title of a group.
      const seen = (sel) => [...stage.querySelectorAll(sel)].filter((e) => getComputedStyle(e).visibility !== "hidden").map((e) => [e.textContent, e.getBoundingClientRect()]);
      for (const [label, a] of seen(".paper-msg-label")) for (const [title, b] of seen(".paper-group-title")) {
        if (a.left < b.right - 1 && b.left < a.right - 1 && a.top < b.bottom - 1 && b.top < a.bottom - 1) out.push(`the label "${label}" is on the title "${title}"`);
      }
      // A code span of the caption is on one line.
      for (const c of panel.querySelectorAll(".paper-says code")) if (c.getBoundingClientRect().height > 30) out.push(`the code "${c.textContent}" breaks`);
      return out;
    });
    expect(bad, `step ${k}`).toEqual([]);
    if (k === 1) break;
    await back.click();
  }
  await expect(back).toBeDisabled();
}

for (const path of TOPICS) {
  test(`papers: /${path} plays every scene to its last step, and fits a phone`, async ({ browser }) => {
    const context = await browser.newContext({ reducedMotion: "no-preference", baseURL: test.info().project.use.baseURL, viewport: { width: 390, height: 844 } });
    const page = await context.newPage();
    const w = watch(page);
    await page.goto(`${path}?speed=40`);
    await page.evaluate(() => document.fonts.ready);
    const scenes = page.locator(".paper-scene");
    await expect(scenes).toHaveCount(await page.locator("[data-scene]").count());
    expect(await scenes.count()).toBeGreaterThan(0);
    for (const scene of await scenes.all()) await playScene(scene);
    w.check();
    await context.close();
  });
}

test("papers: Pause, Back, Next, the arrow keys and Restart", async ({ browser }) => {
  const context = await browser.newContext({ reducedMotion: "no-preference", baseURL: test.info().project.use.baseURL });
  const page = await context.newPage();
  const w = watch(page);
  await page.goto(`${TOPICS[0]}?speed=4`);
  const scene = page.locator(".paper-scene").first();
  const counter = scene.locator(".panel-head .meta");
  const button = (name) => scene.getByRole("button", { name });
  await expect(button("Restart")).toBeDisabled();
  await button("Play").click();
  await expect(counter).toHaveText(/^2 \//, { timeout: 20_000 });
  await button("Pause").click();
  const stopped = await counter.textContent();
  await page.waitForTimeout(1500);
  await expect(counter).toHaveText(stopped);
  const caption = await scene.locator(".paper-says").textContent();
  await button("Next").click();
  await expect(counter).toHaveText(/^3 \//);
  await button("Back").click();
  await expect(counter).toHaveText(/^2 \//);
  await expect(scene.locator(".paper-says")).toHaveText(caption);
  // Back shows the same drawing as the way forward did.
  const drawing = () => scene.locator(".paper-stage").evaluate((s) => s.innerHTML);
  const second = await drawing();
  await button("Next").click();
  await page.keyboard.press("ArrowLeft");
  await expect(counter).toHaveText(/^2 \//);
  expect(await drawing()).toBe(second);
  await page.keyboard.press("ArrowRight");
  await expect(counter).toHaveText(/^3 \//);
  await button("Restart").click();
  await expect(counter).toHaveText(/^0 \//);
  await expect(button("Play")).toBeVisible();
  w.check();
  await context.close();
});

test("papers: with reduced motion there is no Play, and each step appears complete", async ({ page }) => {
  const w = watch(page);
  await page.goto(TOPICS[0]);
  const scene = page.locator(".paper-scene").first();
  const counter = scene.locator(".panel-head .meta");
  await expect(counter).toHaveText(/^1 \//);
  await expect(scene.locator(".paper-play")).toBeHidden();
  const steps = await page.evaluate(() => Object.values(JSON.parse(document.getElementById("paper-scenes").textContent).scenes)[0].steps);
  const next = scene.getByRole("button", { name: "Next" });
  for (let k = 0; k < steps.length; k++) {
    // At once: no wait between the click and the reading.
    const seen = await scene.evaluate((panel, click) => {
      if (click) [...panel.querySelectorAll("button")].find((b) => b.textContent === "Next").click();
      return { at: panel.querySelector(".meta").textContent, says: panel.querySelector(".paper-says").textContent,
        heads: panel.querySelectorAll(".paper-msg").length, lost: panel.querySelectorAll(".paper-msg.stopped").length };
    }, k > 0);
    expect(seen).toEqual({ at: `${k + 1} / ${steps.length}`, says: steps[k].say.replaceAll("`", ""),
      heads: steps[k].msgs.length, lost: steps[k].msgs.filter((m) => m.lost).length });
  }
  await expect(next).toBeDisabled();
  w.check();
});

// The scenes of tests/paper-scenes.mjs in the page of the first topic, in the
// place of its own: they use each op and each kind of scene.
async function withScenes(page, scenes) {
  const path = TOPICS[0];
  const data = JSON.parse(/id="paper-scenes">([\s\S]*?)<\/script>/.exec(html(path))[1]);
  data.scenes = Object.fromEntries(Object.entries(scenes).map(([id, s]) => [id, frames(s)]));
  const mounts = Object.keys(scenes).map((id) => `<div data-scene="${id}"></div>`).join("\n");
  const body = html(path).replace(/<div data-scene="[^"]*">[\s\S]*?<\/div>/g, "").replace(/(<script[^>]*id="paper-scenes">)[\s\S]*?<\/script>/,
    (_, open) => `${mounts}${open}${JSON.stringify(data).replace(/</g, "\\u003c")}</script>`);
  await page.route((url) => url.pathname.endsWith(path), (route) => route.fulfill({ contentType: "text/html", body }));
  return path;
}
// The texts of a chart or of a timeline that are on each other.
const textsMeet = (scene) => scene.evaluate((panel) => {
  const all = [...panel.querySelectorAll(".paper-text")].filter((e) => e.textContent && getComputedStyle(e).visibility !== "hidden"), out = [];
  all.forEach((e, i) => all.slice(i + 1).forEach((o) => {
    const a = e.getBoundingClientRect(), b = o.getBoundingClientRect();
    if (a.left < b.right - 1 && b.left < a.right - 1 && a.top < b.bottom - 1 && b.top < a.bottom - 1) out.push(`${e.textContent} / ${o.textContent}`);
  }));
  return out;
});
const inMotion = (test, width) => ({ reducedMotion: "no-preference", baseURL: test.info().project.use.baseURL, viewport: { width, height: 844 } });

for (const width of [390, 1280]) {
  test(`papers: each op and each kind of scene, at ${width} px`, async ({ browser }) => {
    const context = await browser.newContext(inMotion(test, width));
    const page = await context.newPage();
    const w = watch(page);
    const path = await withScenes(page, { stage: STAGE, chart: CHART, timeline: TIMELINE });
    await page.goto(`${path}?speed=40`);
    await page.evaluate(() => document.fonts.ready);
    const [stage, chart, timeline] = await page.locator(".paper-scene").all();
    for (const scene of [stage, chart, timeline]) await playScene(scene);
    const step = (scene, k) => scene.getByRole("button", { name: `Step ${k}`, exact: true }).click();

    // No wire crosses a box, and no arrow head at rest is on a title.
    for (const k of [1, 2, 5]) {
      await step(stage, k);
      expect(await stage.evaluate((panel) => {
        const at = (e) => e.getBoundingClientRect(), box = at(panel.querySelector(".paper-stage")), out = [];
        for (const wire of panel.querySelectorAll(".paper-wire")) for (let t = 0; t <= wire.getTotalLength(); t += 3) {
          const p = wire.getPointAtLength(t), x = p.x + box.left, y = p.y + box.top;
          for (const a of panel.querySelectorAll(".paper-actor")) { const r = at(a); if (x > r.left && x < r.right && y > r.top && y < r.bottom) out.push(a.dataset.actor); }
        }
        for (const m of panel.querySelectorAll(".paper-msg")) for (const t of panel.querySelectorAll(".paper-group-title")) {
          const a = at(m), b = at(t);
          if (a.left < b.right - 1 && b.left < a.right - 1 && a.top < b.bottom - 1 && b.top < a.bottom - 1) out.push(t.textContent);
        }
        // No label hides an arrow head.
        for (const m of panel.querySelectorAll(".paper-msg path")) for (const t of panel.querySelectorAll(".paper-msg-label")) {
          const a = at(m), b = at(t);
          if (a.left < b.right - 2 && b.left < a.right - 2 && a.top < b.bottom - 2 && b.top < a.bottom - 2) out.push(`label ${t.textContent}`);
        }
        return out;
      }), `step ${k}`).toEqual([]);
    }
    // One label for the messages with one text.
    await step(stage, 2);
    await expect(stage.locator(".paper-msg-label")).toHaveText(["Phase1B(1)", "C1"]);
    await step(stage, 5);
    await expect(stage.locator(".paper-msg-label")).toHaveText(["Phase2B(1)"]);
    // The two red marks and the executed slot have their glyphs, and the mark of
    // a long label is on the corner of its box.
    await expect(stage.locator('[data-actor="s"]')).toHaveClass(/\bwrong\b/);
    await expect(stage.locator('[data-actor="s"] .paper-mark')).toHaveText("✗");
    await expect(stage.locator('[data-group="C0"]')).toContainText("configuration C0 ✗");
    await expect(stage.locator('[data-actor="l"] .paper-slot.executed')).toHaveText("w»");
    await expect(stage.locator(".paper-key").last()).toContainText("» executed");
    await expect(stage.locator('[data-actor="l"] .paper-slot.faulty')).toHaveText("v≠");
    await expect(stage.locator(".paper-key").last()).toContainText("≠ faulty");
    if (width === 390) await expect(stage.locator('[data-actor="s"] .paper-name')).toHaveClass(/\bcorner\b/);
    // Two lit sets: the legend names both, and the actor in both has both glyphs.
    await step(stage, 4);
    await expect(stage.locator(".paper-lit")).toContainText("◆ Phase 1 quorum of C0▲ Phase 2 quorum of C0∩ in more than one: a2");
    await expect(stage.locator('[data-actor="a2"]')).toHaveClass(/\blit both\b/);
    await expect(stage.locator('[data-actor="a2"]')).toContainText("!∩◆▲130% asked");
    await expect(stage.locator('[data-actor="a1"]')).toContainText("◆40% busy");
    expect(await stage.locator(".paper-meter span").evaluateAll((all) => all.map((e) => e.style.width))).toEqual(["40%", "100%", "40%"]);

    // The bars and the lines come one by one, each with its number.
    await step(chart, 1);
    await expect(chart.locator('[data-bar="two"]')).toBeHidden();
    await expect(chart.locator('[data-bar="one"]')).toContainText("25,000 commands/s");
    await step(chart, 4);
    await expect(chart.locator(".paper-point")).toHaveText(["81,000 the knee", "90,000", "55,000"]);
    await chart.locator("summary").click();
    await expect(chart.locator(".paper-data tr")).toHaveCount(3 + 5);

    await step(timeline, 2);
    await expect(timeline.locator('[data-span="r"]')).toBeVisible();
    await expect(timeline.locator(".paper-pin-label:visible")).toHaveText(["log index 3"]);
    await step(timeline, 4);
    await expect(timeline.locator('[data-span="w2"]')).toBeHidden();
    await expect(timeline.locator(".paper-span-label").first()).toHaveText("write x = 1 ✓");
    // No text of a chart or of a timeline is on another.
    for (const [scene, last] of [[chart, 5], [timeline, 4]]) for (let k = 1; k <= last; k++) {
      await step(scene, k);
      expect(await textsMeet(scene), `step ${k}`).toEqual([]);
    }
    w.check();
    await context.close();
  });
}

for (const width of [390, 1280]) {
  test(`papers: named marks and paths, a limit, links and open spans, at ${width} px`, async ({ browser }) => {
    const context = await browser.newContext(inMotion(test, width));
    const page = await context.newPage();
    const w = watch(page);
    await page.goto(`${await withScenes(page, { stage: STAGE2, chart: CHART2, timeline: TIMELINE2 })}?speed=40`);
    await page.evaluate(() => document.fonts.ready);
    const [stage, chart, timeline] = await page.locator(".paper-scene").all();
    for (const scene of [stage, chart, timeline]) await playScene(scene);
    const step = (scene, k) => scene.getByRole("button", { name: `Step ${k}`, exact: true }).click();

    await step(stage, 1);
    await expect(stage.locator(".paper-wire.dashed").first()).toHaveCount(1);
    const key = stage.locator(".paper-key").last();
    await expect(key).toContainText("DI disseminator");
    await expect(key).toContainText("✓ fits");
    await expect(key).toContainText("✕ does not fit");
    await expect(key).toContainText("the command");
    await expect(key).toContainText("the id only");
    await expect(stage.locator('[data-actor="d"] .paper-meter')).toHaveCount(1);
    // A word of a slot stays whole, and twelve slots stand in columns.
    expect(await stage.locator('[data-actor="r"] .paper-word').evaluateAll((all) => all.map((e) => [e.textContent, e.offsetHeight < 20]))).toEqual(
      [["4-1002:", true], ["no-op", true], ["1003:", true], ["x", true]]);
    if (width === 390) expect(await stage.locator('[data-actor="q"] .paper-slot').evaluateAll((all) => new Set(all.map((e) => e.offsetWidth)).size)).toBeLessThanOrEqual(2);
    await step(stage, 2);
    await expect(stage.locator('[data-actor="d"] .paper-meter')).toHaveCount(0);

    await expect(chart.locator('[data-bar="bar"]')).toContainText("≈ 4 ms");
    await step(chart, 2);
    await expect(chart.locator(".paper-limit")).toHaveCount(0);
    await step(chart, 3);
    await expect(chart.locator(".paper-limit")).toHaveCount(1);
    await expect(chart.locator(".paper-limit-label")).toHaveText("the limit 8");
    // The free line goes back: its last point is on the left of the one before.
    const curve = await chart.locator(".paper-plot .paper-curve.c0").getAttribute("d");
    const xs = curve.slice(1).split(" L").map((p) => Number(p.split(" ")[0]));
    expect(xs.length).toBe(4);
    expect(xs[3]).toBeLessThan(xs[2]);
    await step(chart, 4);
    await expect(chart.locator(".paper-plot .paper-curve")).toHaveCount(5);
    await expect(chart.locator(".paper-limit")).toHaveCount(0);

    // Spans that touch share a row.
    const top = (id) => timeline.locator(`[data-span="${id}"]`).evaluate((e) => e.offsetTop);
    expect(await top("w2")).toBe(await top("w1"));
    expect(await top("w3")).toBe(await top("w1"));
    expect(await top("n")).toBe(await top("o"));
    await step(timeline, 1);
    const o = timeline.locator('[data-span="o"]');
    await expect(o).toHaveClass(/\bopen\b/);
    await expect(o.locator(".paper-ragged")).toBeVisible();
    await expect(timeline.locator(".paper-pin-label:visible")).toHaveText(["index 3"]);
    await expect(timeline.getByText("client", { exact: true })).toBeHidden();
    await expect(timeline.locator('[data-span="r"]')).toBeHidden();
    const wide = await o.evaluate((e) => e.offsetWidth);
    await step(timeline, 2);
    await expect(o).not.toHaveClass(/\bopen\b/);
    expect(await o.evaluate((e) => e.offsetWidth)).toBeLessThan(wide);
    await expect(timeline.locator(".paper-pin-label:visible")).toHaveCount(0);
    await expect(timeline.locator('[data-link="o n"]')).toBeVisible();
    await expect(timeline.locator(".paper-key").last()).toContainText("✓ in the order");
    await step(timeline, 3);
    await expect(timeline.locator('[data-span="r"]')).toBeVisible();
    await expect(timeline.locator('[data-link="w3 r"]')).toBeVisible();
    await step(timeline, 4);
    await expect(timeline.locator('[data-link="w3 r"]')).toBeHidden();
    // No text of the chart or of the timeline is on another.
    for (const scene of [chart, timeline]) for (let k = 1; k <= 4; k++) {
      await step(scene, k);
      expect(await textsMeet(scene), `step ${k}`).toEqual([]);
    }
    w.check();
    await context.close();
  });
}

test("papers: one of two scenes plays at a time, a hidden page stops it, and the step marks jump", async ({ browser }) => {
  const context = await browser.newContext(inMotion(test, 390));
  const page = await context.newPage();
  const w = watch(page);
  await page.goto(`${await withScenes(page, { one: STAGE, two: TIMELINE })}?speed=4`);
  const [one, two] = await page.locator(".paper-scene").all();
  const count = (scene) => scene.locator(".panel-head .meta");
  const play = (scene) => scene.locator(".paper-play");
  await play(one).click();
  await expect(play(one)).toHaveText("Pause");
  await play(two).click();
  await expect(play(two)).toHaveText("Pause");
  await expect(play(one)).toHaveText("Play");
  await expect(count(two)).toHaveText(/^2 \//, { timeout: 20_000 });
  await page.evaluate(() => {
    Object.defineProperty(document, "hidden", { configurable: true, get: () => true });
    document.dispatchEvent(new Event("visibilitychange"));
  });
  await expect(play(two)).toHaveText("Play");
  const stopped = [await count(one).textContent(), await count(two).textContent()];
  await page.waitForTimeout(2000);
  expect([await count(one).textContent(), await count(two).textContent()]).toEqual(stopped);

  // The marks: a click, then the keys. They are one stop of the Tab key.
  const mark = (k) => one.getByRole("button", { name: `Step ${k}`, exact: true });
  await mark(4).click();
  await expect(count(one)).toHaveText("4 / 5");
  await expect(mark(4)).toHaveAttribute("aria-current", "step");
  await page.keyboard.press("ArrowLeft");
  await expect(count(one)).toHaveText("3 / 5");
  await expect(mark(3)).toBeFocused();
  await page.keyboard.press("End");
  await expect(count(one)).toHaveText("5 / 5");
  await page.keyboard.press("Home");
  await expect(count(one)).toHaveText("1 / 5");
  await expect(mark(1)).toBeFocused();
  await expect(one.locator('.paper-step[tabindex="0"]')).toHaveCount(1);
  w.check();
  await context.close();
});

test("papers: the index continues at the page that the reader opened last", async ({ page }) => {
  const w = watch(page);
  await page.goto(PAPERS);
  const resume = page.locator("[data-paper-continue]");
  await expect(resume).toBeHidden();
  const path = TOPICS.at(-1);
  await page.goto(path);
  const title = await page.locator("h1").textContent();
  await page.goto(PAPERS);
  await expect(resume).toHaveText(`Continue: ${title}`);
  await expect(resume.locator("a")).toHaveAttribute("href", new RegExp(`${path}$`));
  // Its chapter is open.
  await expect(page.locator(`.paper-topics a[href$="${path}"]`)).toBeVisible();
  w.check();
});

// The short path. Few parts can have one, so the index of this test gets a part
// of its own; the test after it walks the real core pages.
test("papers: the index folds its chapters, and shows the short path only", async ({ page }) => {
  const w = watch(page);
  const chapter = (id, topics) => `<details class="paper-chapter" data-chapter="${id}"><summary><b>${id}</b></summary><ol>${topics.map(([t, core]) =>
    `<li${core ? " data-core" : ""}><a href="#${t}">${t}</a></li>`).join("")}</ol></details>`;
  const part = (core, ...all) => `<section class="paper-entry"${core ? " data-core" : ""}><nav class="paper-topics">${all.join("")}</nav></section>`;
  const body = html(PAPERS).replace(/<p data-paper-short[\s\S]*?<\/p>/, "").replace(/<section class="paper-entry"[\s\S]*<\/section>/, "")
    .replace(/(<p data-paper-continue[\s\S]*?<\/p>)/, `$1<p data-paper-short hidden><button class="btn" type="button" aria-pressed="false">★ Short path only</button></p>`)
    .replace(/(<\/nav>)(?=\s*<p class="aside">)/, `$1${part(true, chapter("one", [["a", true], ["b", false]]), chapter("two", [["c", false]]))}${part(false, chapter("three", [["d", false]]))}`);
  expect(body).toContain('data-chapter="three"');
  await page.route((url) => url.pathname.endsWith(PAPERS), (route) => route.fulfill({ contentType: "text/html", body }));
  await page.goto(PAPERS);
  const seen = () => page.locator(".paper-topics a:visible").allTextContents();
  const button = page.getByRole("button", { name: "Short path only" });
  expect(await seen()).toEqual([]);
  await page.locator('[data-chapter="two"] summary').click();
  expect(await seen()).toEqual(["c"]);
  await button.click();
  await expect(button).toHaveAttribute("aria-pressed", "true");
  // A part with no core page keeps all its pages.
  expect(await seen()).toEqual(["a"]);
  await expect(page.locator('[data-chapter="two"]')).toBeHidden();
  await expect(page.locator('[data-chapter="three"] summary')).toBeVisible();
  // Both choices stay on the next visit.
  await page.reload();
  expect(await seen()).toEqual(["a"]);
  await button.click();
  expect(await seen()).toEqual(["c"]);
  w.check();
});

test("papers: \"Forget my progress\" forgets the papers too", async ({ page }) => {
  const w = watch(page);
  await page.goto(TOPICS[0]);
  await page.goto(PAPERS);
  await page.locator(".paper-chapter summary").first().click();
  const kept = () => page.evaluate(() => Object.keys(localStorage).filter((k) => k.startsWith("paros-paper")).sort());
  expect(await kept()).toEqual(["paros-paper", "paros-paper-open"]);
  await page.goto("paxos/");
  const forget = page.locator("[data-course-forget]");
  await expect(forget).toBeVisible();
  await Promise.all([page.waitForEvent("load"), forget.click()]);
  expect(await kept()).toEqual([]);
  await expect(forget).toBeHidden();
  w.check();
});

test("papers: the index works without storage", async ({ page }) => {
  const w = watch(page);
  await page.addInitScript(() => Object.defineProperty(window, "localStorage", { get() { throw new Error("blocked"); } }));
  await page.goto(PAPERS);
  const chapter = page.locator(".paper-chapter").first(), open = await chapter.evaluate((e) => e.open);
  await chapter.locator("summary").click();
  expect(await chapter.evaluate((e) => e.open)).toBe(!open);
  w.check();
});

test("papers: each core page links the next one of the course, and the other pages of its part are optional", () => {
  const list = html(PAPERS), core = [...list.matchAll(/<li[^>]*data-core[^>]*><a href="\/paros\/([^"]+)"/g)].map((m) => m[1]);
  const link = (p) => /<nav class="paper-core"[\s\S]*?<a href="\/paros\/([^"]+)"/.exec(html(p))?.[1];
  core.forEach((p, k) => expect(link(p), p).toBe(core[k + 1] ?? PAPERS));
  const parts = new Set(core.map((p) => p.split("/")[2]));
  for (const p of TOPICS) {
    if (!core.includes(p)) expect(link(p), p).toBeUndefined();
    expect(html(p).includes("<span>optional reading</span>"), p).toBe(!core.includes(p) && parts.has(p.split("/")[2]));
  }
});

// The place, the short path and the bars of a page are data of the descriptor.
test("papers: the word count of a page is the one of its title, its description and its text", () => {
  for (const p of TOPICS) {
    const h = html(p), own = [/<h1>[\s\S]*?<\/h1>/, /<p class="lede">[\s\S]*?<\/p>/, /<article class="prose">[\s\S]*<\/article>/].map((re) => re.exec(h)[0]).join("");
    const text = own.replace(/<nav class="paper-(?:core|foot)[\s\S]*?<\/nav>/g, "");
    expect(measure(prose(h)).words, p).toBe(measure(prose(`<main>${text}</main>`)).words);
  }
});

// The reader is on the page `path`, and it is complete: what follows a change of
// page starts after the load, so it cuts no request off.
async function arrive(page, path) {
  await page.waitForURL(new RegExp(`${path}$`), { waitUntil: "load" });
  await page.evaluate(() => document.fonts.ready.then(() => {}));
}

test("papers: the arrow keys change the page outside a player, and the step inside it", async ({ page }) => {
  const w = watch(page);
  const at = (p) => expect(page).toHaveURL(new RegExp(`/paros/${p}$`));
  await page.goto(TOPICS[0]);
  const scene = page.locator(".paper-scene").last(), counter = scene.locator(".panel-head .meta");
  const next = await page.locator('.pager a[rel="next"]').getAttribute("href");
  await scene.getByRole("button", { name: "Step 2", exact: true }).click();
  await page.keyboard.press("ArrowRight");
  await expect(counter).toHaveText(/^3 \//);
  // At the last step the key does nothing, and a link offers the next page.
  await page.keyboard.press("End");
  const onward = scene.getByRole("link", { name: "Next page" });
  await expect(onward).toHaveAttribute("href", next);
  await expect(onward).toBeVisible();
  await page.keyboard.press("ArrowRight");
  await page.waitForTimeout(300);
  await at(TOPICS[0]);
  await page.keyboard.press("ArrowLeft");
  await expect(onward).toBeHidden();
  // Outside the player.
  await page.evaluate(() => document.activeElement.blur());
  for (const key of ["Control", "Shift", "Meta"]) await page.keyboard.press(`${key}+ArrowRight`);
  await page.waitForTimeout(300);
  await at(TOPICS[0]);
  await page.keyboard.press("ArrowRight");
  await arrive(page, next);
  await page.goto(TOPICS[0]);
  await page.keyboard.press("ArrowLeft");
  await arrive(page, PAPERS);
  w.check();
});

// The keys belong to the box that the reader is in.
test("papers: the arrow keys do not change the page from a link that goes, a box that scrolls or a summary", async ({ page }) => {
  const w = watch(page), path = TOPICS[0];
  await page.setViewportSize({ width: 390, height: 844 });
  const chart = { ...CHART, lines: CHART.lines.map((l) => ({ ...l, name: `${l.name}, a long name of a line of the chart` })) };
  await withScenes(page, { stage: STAGE, chart });
  await page.goto(path);
  await page.evaluate(() => document.fonts.ready.then(() => {}));
  const stays = async () => { await page.waitForTimeout(300); await expect(page).toHaveURL(new RegExp(`/paros/${path}$`)); };
  const press = async (key, times = 1) => { for (let k = 0; k < times; k++) await page.keyboard.press(key); };
  const scene = page.locator(".paper-scene").last(), counter = scene.locator(".panel-head .meta");

  // "Next page" goes at the step before the last one, and the player keeps the keys.
  await scene.getByRole("button", { name: "Step 5", exact: true }).click();
  await scene.getByRole("link", { name: "Next page" }).focus();
  await press("ArrowLeft", 2);
  await expect(counter).toHaveText("3 / 5");
  await expect(scene).toBeFocused();
  await stays();

  // The wide table of a chart scrolls, and the step stays.
  const table = scene.locator(".paper-data table"), left = (e) => e.evaluate((x) => x.scrollLeft);
  await scene.locator("summary").click();
  await press("ArrowRight");
  await expect(counter).toHaveText("4 / 5");
  await table.locator("td").first().click();
  await expect(table).toBeFocused();
  await press("ArrowRight", 2);
  await expect.poll(() => left(table)).toBeGreaterThan(0);
  await expect(counter).toHaveText("4 / 5");
  await stays();

  // A wide table and a wide code block of the prose, after a click that moves no focus.
  await page.locator(".prose > p").first().evaluate((p) => {
    p.insertAdjacentHTML("beforebegin", `<table id="wide"><tbody><tr>${"<td>a cell</td>".repeat(30)}</tr></tbody></table><pre id="code">${"a long line ".repeat(30)}</pre><details id="more"><summary>More</summary>Text.</details>`);
  });
  for (const id of ["wide", "code"]) {
    const box = page.locator(`#${id}`);
    await page.evaluate(() => document.activeElement.blur());
    await box.click({ position: { x: 40, y: 12 } });
    await press("ArrowRight", 2);
    await expect.poll(() => left(box), id).toBeGreaterThan(0);
    await stays();
  }
  await page.locator("#more summary").focus();
  await press("ArrowRight");
  await stays();
  // A click elsewhere ends it.
  await page.locator("h1").click();
  await press("ArrowLeft");
  await arrive(page, PAPERS);
  w.check();
});

test("papers: on a phone, the bar at the bottom and a swipe change the page", async ({ browser }) => {
  const context = await browser.newContext({ ...inMotion(test, 390), hasTouch: true, isMobile: true });
  const page = await context.newPage();
  const w = watch(page);
  const path = TOPICS[0];
  await page.goto(path);
  await page.evaluate(() => document.fonts.ready);
  const next = await page.locator('.pager a[rel="next"]').getAttribute("href");
  const bar = page.locator(".paper-foot"), box = await bar.boundingBox();
  expect(Math.round(box.y + box.height)).toBe(844);
  expect(box.height).toBeLessThan(60);
  for (const a of await bar.locator("a").all()) expect((await a.boundingBox()).height).toBeGreaterThanOrEqual(40);
  // The end of the page is over the bar.
  await page.evaluate(() => window.scrollTo(0, document.body.scrollHeight));
  const foot = await page.locator(".footer").boundingBox();
  expect(foot.y + foot.height).toBeLessThanOrEqual(box.y + 1);
  await page.evaluate(() => window.scrollTo(0, 0));

  const cdp = await context.newCDPSession(page);
  async function swipe(on, dx, dy = 0) {
    await on.scrollIntoViewIfNeeded();
    const r = await on.boundingBox(), x = dx < 0 ? 300 : 90, y = r.y + Math.min(r.height / 2, 60);
    const send = (type, ...points) => cdp.send("Input.dispatchTouchEvent", { type, touchPoints: points });
    await send("touchStart", { x, y });
    for (let k = 1; k <= 4; k++) await send("touchMove", { x: x + dx * k / 4, y: y + dy * k / 4 });
    await send("touchEnd");
    await page.waitForTimeout(300);
  }
  const here = new RegExp(`/paros/${path}$`);
  await swipe(page.locator(".paper-stage").first(), -180);
  await expect(page).toHaveURL(here);
  await swipe(page.locator("h1"), -60, 150);
  await expect(page).toHaveURL(here);
  await page.evaluate(() => window.scrollTo(0, 0));
  await swipe(page.locator("h1"), -180);
  await arrive(page, next);
  // The swipe back goes to the page before in the course, and not in the history:
  // a browser has its own "back" on the same swipe.
  // The headless shell has no such "back", so the test reads the rule too.
  await page.goto("code/");
  await page.goto(path);
  expect(await page.evaluate(() => getComputedStyle(document.documentElement).overscrollBehaviorX)).toBe("none");
  const asked = [];
  page.on("request", (r) => { if (r.isNavigationRequest()) asked.push(new URL(r.url()).pathname); });
  await swipe(page.locator("h1"), 180);
  await arrive(page, `/paros/${PAPERS}`);
  expect(asked).toEqual([`/paros/${PAPERS}`]);
  await page.goto(path);
  await bar.getByRole("link", { name: /^Next page/ }).tap();
  await arrive(page, next);
  w.check();
  await context.close();
});

test("papers: the pager goes through every part, with the index at both ends", async ({ page }) => {
  const w = watch(page);
  await page.goto(TOPICS[0]);
  const link = (k) => page.locator(".pager a").nth(k);
  await expect(link(0)).toHaveAttribute("href", `/paros/${PAPERS}`);
  for (const next of [...TOPICS.slice(1), PAPERS]) {
    await expect(link(1)).toHaveAttribute("href", `/paros/${next}`);
    if (next !== PAPERS) await page.goto(next);
  }
  w.check();
});

// ---- the playground: a live cell of parosd (#2045) ----

// A step of the tour can wait for the cell to heal. This is far above that.
const NEVER = 100_000;
const waits = { timeout: NEVER };

// A setting of the run bar, behind its fold.
async function setting(page, id, value) {
  const fold = page.locator("#settings");
  if (!(await fold.evaluate((d) => d.open))) await fold.locator("summary").click();
  if (id === "#seed") await page.fill(id, value);
  else await page.selectOption(id, value);
}
// The prompt shows one command at a time: the list picks it.
const choose = (page, id) => page.selectOption("#command", id);
// A fault of a node, from the strip that a click on the head of the node opens.
async function fault(page, index, kind, press = false) {
  const head = page.locator(".board th.node").nth(index);
  const number = await head.getAttribute("data-node");
  const [open] = await page.locator("#node-panel h3").allTextContents();
  if (!open?.startsWith(`Node ${number} `)) await head.locator(".pick").click();
  await expect(page.locator("#node-panel h3")).toHaveText(new RegExp(`^Node ${number} `));
  const button = page.locator(`#node-panel [data-act="${kind}"]`);
  if (press) await button.press("Enter");
  else await button.click();
}

async function startCell(page, speed = "10") {
  await page.goto("playground/");
  await setting(page, "#speed", speed);
  await page.click("#start");
  await expect(page.locator("#tour")).toBeVisible(waits);
}

for (const width of [1280, 390]) {
  test(`/playground/: the tour goes to its end at ${width} px`, async ({ page }) => {
    test.setTimeout(600_000);
    await page.setViewportSize({ width, height: 800 });
    const w = watch(page);
    await startCell(page);
    const next = page.locator("#tour-next");
    const log = page.locator("#log");
    const steps = Number((await page.textContent("#tour-count")).split("/")[1]);
    expect(steps).toBeGreaterThan(10);
    for (let at = 1; at <= steps; at += 1) {
      await expect(page.locator("#tour-count")).toHaveText(`Tour ${at}/${steps}`, waits);
      await expect(next).toBeEnabled(waits);
      const what = await next.textContent();
      await next.click();
      // Each click prints its line, or what it does to the simulated world.
      const fault = / node (\d)$/.exec(what);
      await expect(log).toContainText(fault ? `# sim: node ${fault[1]} ` : `$ ${what}`, waits);
    }
    await expect(next).toBeHidden(waits);
    await expect(page.locator("#tour-why")).toBeEmpty();
    // The records outlive a crash, a new controller and a lost disk.
    await expect(log.locator(".line.answer").last()).toHaveText(/0\s+hello\n1\s+one node is down/);
    await expect(page.locator("#health")).toHaveText("healthy", waits);
    await page.locator('.board th.node[data-node="4"] .pick').click();
    await expect(page.locator("#node-panel h3")).toContainText("disk 2");
    // The first journal has every row of its grid on nodes that run.
    const orders = page.locator('.board tr[data-journal="acme/default/orders"][data-role="acceptor"]');
    await expect(orders.locator("td.place.up:not(.spare)", { hasText: /^r[12]$/ })).toHaveCount(4, waits);
    const wide = await page.evaluate(() => document.documentElement.scrollWidth - document.documentElement.clientWidth);
    expect(wide, "no sideways scroll").toBeLessThanOrEqual(0);
    w.check();
  });
}

test("/playground/: the terminal, the blocks, Stop, Pause and a new cell", async ({ page }) => {
  test.setTimeout(300_000);
  const w = watch(page);
  await startCell(page);
  const log = page.locator("#log");
  const type = async (line) => { await choose(page, "line"); await page.fill("#line", line); await page.press("#line", "Enter"); };
  const block = (id) => page.locator(`.block[data-act="${id}"]`);

  // A line that parosctl refuses, and one that is for a shell.
  await type("journal erase");
  await expect(log).toContainText("unrecognized subcommand 'erase'", waits);
  await type("tenant list | cat");
  await expect(log).toContainText("is for a shell", waits);
  await page.press("#line", "ArrowUp");
  await expect(page.locator("#line")).toHaveValue("tenant list | cat");
  await page.fill("#line", "");

  // A block is possible only when its values are.
  await expect(block("tenant").locator(".go")).toBeDisabled();
  await expect(block("write")).toHaveAttribute("title", "Form the cell first.");
  await choose(page, "init");
  await block("init").locator(".go").click();
  await expect(block("tenant").locator(".go")).toBeEnabled(waits);
  await expect(block("write")).not.toHaveAttribute("title", "Form the cell first.");
  await choose(page, "tenant");
  await block("tenant").locator("input").fill("it's me");
  await choose(page, "tenant");
  await block("tenant").locator(".go").click();
  await expect(log).toContainText(`$ parosctl tenant create 'it'\\''s me'`, waits);
  await type("tenant create acme");
  await expect(block("create").locator(".go")).toBeEnabled(waits);
  await choose(page, "create");
  await block("create").locator(".go").click();
  await expect(block("write").locator(".go")).toBeEnabled(waits);

  // A command that follows runs beside another one, and stops.
  await choose(page, "follow");
  await block("follow").locator(".go").click();
  await choose(page, "write");
  await block("write").locator("input").fill("two words");
  await choose(page, "write");
  await block("write").locator(".go").click();
  await expect(log).toContainText("$ parosctl journal write acme/default/orders 'two words'", waits);
  await expect(log.locator(".line.answer", { hasText: /0\s+two words$/ })).toBeVisible(waits);
  const stop = page.locator("#running .stop", { hasText: "--follow" });
  await stop.click();
  await expect(log).toContainText("^C", waits);
  await expect(stop).toHaveCount(0, waits);

  await choose(page, "claim");
  await block("claim").locator(".go").click();
  await expect(block("claim")).toHaveAttribute("title", "It is claimed.", waits);
  await choose(page, "release");
  await block("release").locator(".go").click();
  await expect(block("release")).toHaveAttribute("title", "It is not claimed.", waits);

  // A cut leaves the node up, and the engine offers the end of the cut.
  const third = page.locator(".node").nth(2);
  await fault(page, 2, "cut");
  await expect(third).toHaveClass(/up cut/, waits);
  await expect(page.locator("#health")).toContainText("10.0.1.3:4500 is DOWN", waits);
  await fault(page, 2, "heal");
  await expect(page.locator("#health")).toHaveText("healthy", waits);

  // A list keeps the choice of the visitor when it grows, and the picture stays.
  await type("journal create acme/default/zeta");
  await choose(page, "write");
  await block("write").locator("select").selectOption("acme/default/zeta", waits);
  await type("journal create acme/default/aaa");
  await expect(page.locator('.board tr.jhead[data-journal="acme/default/aaa"]')).toBeVisible(waits);
  await expect(block("write").locator("select")).toHaveValue("acme/default/zeta");
  // A claim of one journal says nothing of another one.
  await type("journal claim acme/default/aaa");
  await choose(page, "claim");
  await block("claim").locator("select").selectOption("acme/default/aaa");
  await expect(block("claim")).toHaveAttribute("title", "It is claimed.", waits);
  await choose(page, "claim");
  await block("claim").locator("select").selectOption("acme/default/orders");
  await expect(block("claim").locator(".go")).toBeEnabled();

  // The terminal shows its last lines; a click shows them all.
  await expect(page.locator("#all-lines")).toHaveText(/^All \d+ lines$/);
  expect(await page.locator("#log .line:visible").count()).toBeLessThanOrEqual(3);
  await page.click("#all-lines");
  expect(await page.locator("#log .line:visible").count()).toBeGreaterThan(3);
  await page.click("#all-lines");

  // Pause stops the clock of the cell, and so does a hidden tab.
  await page.click("#pause");
  await expect(page.locator("#rate")).toHaveText("paused");
  await page.waitForTimeout(300);
  const stopped = await page.textContent("#time");
  await page.waitForTimeout(700);
  expect(await page.textContent("#time")).toBe(stopped);
  await page.click("#pause");
  await expect(page.locator("#time")).not.toHaveText(stopped, waits);
  const hide = (hidden) => page.evaluate((yes) => {
    Object.defineProperty(document, "hidden", { configurable: true, get: () => yes });
    document.dispatchEvent(new Event("visibilitychange"));
  }, hidden);
  await hide(true);
  await page.waitForTimeout(300);
  const unseen = await page.textContent("#time");
  await page.waitForTimeout(700);
  expect(await page.textContent("#time")).toBe(unseen);
  await hide(false);
  await expect(page.locator("#time")).not.toHaveText(unseen, waits);

  // A new cell knows nothing of the old one.
  await setting(page, "#seed", "7");
  await page.click("#start");
  await expect(block("init").locator(".go")).toBeEnabled(waits);
  await expect(log).not.toContainText("two words");
  await expect(page.locator("#tour-count")).toHaveText(/^Tour 1\//);
  w.check();
});

test("/playground/: a cell of seven nodes moves the tasks of a dead node", async ({ page }) => {
  test.setTimeout(300_000);
  const w = watch(page);
  await page.goto("playground/");
  await setting(page, "#count", "7");
  await expect(page.locator(".board th.node")).toHaveCount(7);
  await setting(page, "#speed", "10");
  await page.click("#start");
  const next = page.locator("#tour-next");
  // Form the cell, create a tenant and a journal.
  for (const step of [2, 3, 4]) {
    await next.click();
    await expect(page.locator("#tour-count")).toHaveText(new RegExp(`^Tour ${step}/`), waits);
  }
  const health = page.locator("#health");
  await expect(health).toHaveText("healthy", waits);
  const nodes = page.locator(".board th.node");
  await expect(nodes).toHaveCount(7);
  // The board has a block for each journal, by part: the cell first, then the tenant.
  await expect(page.locator(".board tr.jhead .part").first()).toHaveText("Cell", waits);
  await expect(page.locator(".board tr.jhead", { hasText: "Tenant acme" })).toBeVisible(waits);
  // A journal of the cell is one closed row, with a mark for each node, until it is opened.
  const control = page.locator('.board tr.jhead[data-journal$="/control"]');
  await expect(control).toHaveClass(/closed/);
  await expect(page.locator('.board tr[data-role][data-journal$="/control"]')).toHaveCount(0);
  await control.locator(".jname").click();
  await expect(page.locator('.board tr[data-role="acceptor"][data-journal$="/control"]')).toHaveCount(1);
  await control.locator(".jname").click();
  await expect(control).toHaveClass(/closed/);
  // A click on a node opens all that it holds, in words.
  await nodes.nth(0).locator(".pick").click();
  await expect(page.locator("#node-panel h3")).toContainText("Node 1");
  await expect(page.locator("#node-panel")).toContainText(/It holds \d+ roles? in \d+ journals?/);
  await expect(page.locator("#node-panel .part h4").first()).toHaveText(/^(Cell|Tenant acme)$/, waits);
  // The board draws again as the cell runs, and the focus stays on the node.
  const before = await page.textContent("#time");
  await expect(page.locator("#time")).not.toHaveText(before, waits);
  await expect(nodes.nth(0).locator(".pick")).toBeFocused();
  // A node that is not the controller, and has a task that a move can take.
  const leads = await nodes.evaluateAll((all) => all.findIndex((one) => one.querySelector(".leads")));
  const dead = leads === 2 ? 3 : 2;
  await fault(page, dead, "kill");
  await expect(health).not.toHaveText("healthy", waits);
  // Writes go on while the node is down and the cell heals.
  const loop = page.locator('.block[data-act="loop"]');
  await choose(page, "loop");
  await loop.locator("input").fill("20");
  await loop.locator(".go").click();
  // The cell heals with the node down, and the page says what moved where.
  const moved = page.locator("#moves li", { hasText: `node ${dead + 1} →` });
  await page.locator(".moves-fold summary").click();
  await expect(moved.first()).toBeVisible(waits);
  // The line gives the reason of the cell, from `cell history`.
  await expect(moved.filter({ hasText: `because node ${dead + 1} was lost` }).first()).toBeVisible(waits);
  // The place that a role took is lit, and the place that it left says where it went.
  await expect(page.locator(".board td.place.lit").first()).toBeAttached(waits);
  await expect(page.locator(".board td.gone", { hasText: /^→/ }).first()).toBeAttached(waits);
  // The panel of a node that took a role says where the role came from.
  await page.click("#pause");
  const took = await page.locator(".board td.place.lit").first().getAttribute("data-node");
  await nodes.nth(Number(took) - 1).locator(".pick").click();
  await expect(page.locator("#node-panel")).toContainText(/came from (node \d+|nowhere: it is new), at \d/);
  await page.click("#pause");
  await expect(page.locator('.board tr.jhead[data-journal="acme/default/orders"]')).toContainText("healthy", waits);
  const log = page.locator("#log");
  await expect(log).toContainText("20 s went by", waits);
  await expect(log).toContainText("$ parosctl journal write acme/default/orders 'record 2'");
  await expect(log.locator(".line.note", { hasText: "records written to acme/default/orders" })).toHaveText(/^[1-9]\d* records written/);
  w.check();
});

// The head of a node is only its number and its state; its faults are in the
// strip that a click on the head opens.
test("/playground/: at 390 px a node is broken from its panel", async ({ browser }) => {
  const page = await browser.newPage({ viewport: { width: 390, height: 844 } });
  const w = watch(page);
  await page.goto("playground/");
  await setting(page, "#speed", "10");
  await page.click("#start");
  await page.click("#tour-next");
  await expect(page.locator("#tour-count")).toHaveText(/^Tour 2\//, waits);
  const second = page.locator(".board th.node").nth(1);
  await expect(second.locator("[data-fault]")).toHaveCount(0);
  await second.locator(".pick").click();
  await page.locator('#node-panel [data-act="kill"]').click();
  await expect(second).toHaveClass(/\bdown\b/, waits);
  await expect(page.locator('#node-panel [data-act="start"]')).toBeVisible();
  w.check();
  await page.close();
});

// A node added while the cell runs joins it, and "Next change" runs the
// cell up to the next move or change of health, then gives the speed back.
test("/playground/: an added node joins the cell, and the cell runs to the next change", async ({ page }) => {
  test.setTimeout(300_000);
  const w = watch(page);
  await page.goto("playground/");
  await setting(page, "#speed", "10");
  await page.click("#start");
  const next = page.locator("#tour-next");
  for (const step of [2, 3, 4]) {
    await next.click();
    await expect(page.locator("#tour-count")).toHaveText(new RegExp(`^Tour ${step}/`), waits);
  }
  const health = page.locator("#health");
  await expect(health).toHaveText("healthy", waits);
  const cards = page.locator(".board th.node");
  await expect(cards).toHaveCount(5);
  // Add a node: a sixth card comes, up, and the tile offers the seventh.
  await page.click(".board .add-node");
  await expect(cards).toHaveCount(6);
  await expect(cards.nth(5)).toHaveClass(/\bup\b/, waits);
  await expect(page.locator(".board .add-node")).toHaveText("+7");
  await expect(health).toHaveText("healthy", waits);
  // The cell gives the new node its part of the roles, and says why.
  await page.click(".moves-fold summary");
  await expect(page.locator("#moves li", { hasText: /→ node 6, to even out the nodes$/ }).first()).toBeVisible(waits);
  // Kill a node that is not the controller, and go to the next change.
  const leads = await cards.evaluateAll((all) => all.findIndex((one) => one.querySelector(".leads")));
  const dead = leads === 1 ? 2 : 1;
  await fault(page, dead, "kill");
  const rush = page.locator("#rush");
  await rush.click();
  await expect(rush).toHaveText("■ Stop");
  const log = page.locator("#log");
  // A kill is a change: the run stops at a move or at a change of health, not at its far limit.
  await expect(rush).toHaveText("⏭ Next change", waits);
  await expect(log.locator(".line.note").last()).toHaveText(/^(A role moved|The health changed) at /);
  // The speed comes back: the bar says no more "to the next change".
  await expect(page.locator("#rate")).not.toHaveText("to the next change");
  // The cell heals with the node down. The chip of the health comes first, then the issues.
  await expect(health).toHaveText(/^healthy/, waits);
  await expect(cards.nth(dead)).toHaveClass(/\bdown\b/);
  w.check();
});

// Three nodes to stop, the controller of the cell first, so that the two others still
// list the journals. A read of the control journal needs one row of its acceptors, and a
// new leader, when the old one is dead, needs most of its matchmakers. A read also waits
// for each write that did not end, and a controller that stays writes that a node is
// gone. So while the controller is one of the two, another node has to lead.
// Nobody may lead one journal of the visitor, `silent`, because a leader says its roles. A
// leader needs the same two things in its journal, so the two others may not have both there.
// The cell can place each journal as it placed its own, so a new journal comes until one fits.
async function threeToStop(page) {
  const nodes = page.locator(".board th.node");
  // The board shows the roles of a journal of the cell once it is opened.
  const control = page.locator('.board tr.jhead[data-journal$="/control"] .jname');
  if ((await control.getAttribute("aria-expanded", waits)) === "false") await control.click();
  const look = () => page.evaluate(() => {
    // The roles of a journal, and no spare, by the index of the node.
    const on = (journal, role, mark) => [...document.querySelectorAll(`.board tr[data-role="${role}"][data-journal="${journal}"] td.place:not(.spare)`)]
      .filter((td) => mark.test(td.textContent)).map((td) => Number(td.dataset.node) - 1);
    const journals = [...document.querySelectorAll(".board tr.jhead")].map((row) => {
      const name = row.dataset.journal;
      const rows = [/^r1$/, /^r2$/].map((mark) => on(name, "acceptor", mark));
      const matchmakers = on(name, "matchmaker", /●/);
      const leading = rows.filter((row) => row.length === 2 && row.every((n) => matchmakers.includes(n))).map(String);
      return { name, whole: rows.every((row) => row.length === 2), leading };
    });
    const heads = [...document.querySelectorAll(".board th.node")];
    const leads = heads.findIndex((one) => one.querySelector(".leads"));
    return { control: journals.find((one) => one.name.endsWith("/control")), mine: journals.filter((one) => !one.name.startsWith("paros/")), leads: leads < 0 ? undefined : leads };
  });
  const end = Date.now() + NEVER;
  let more = 0;
  while (Date.now() < end) {
    await expect(page.locator("#health")).toHaveText("healthy", waits);
    let now;
    await expect.poll(async () => { now = await look(); return now.leads !== undefined && [now.control, ...now.mine].every((one) => one?.whole); }, waits).toBe(true);
    const { control: { leading }, mine, leads } = now;
    const stays = leading.filter((pair) => !pair.split(",").includes(String(leads)));
    for (const stay of stays) {
      const silent = mine.find((one) => !one.leading.includes(stay))?.name;
      if (silent) return { silent, dead: [leads, ...[0, 1, 2, 3, 4].filter((n) => n !== leads && !stay.split(",").includes(String(n)))] };
    }
    if (stays.length) {
      const name = `acme/default/more-${more += 1}`;
      await choose(page, "line");
      await page.fill("#line", `journal create ${name}`);
      await page.press("#line", "Enter");
      await expect(page.locator(`.board tr.jhead[data-journal="${name}"]`)).toBeVisible(waits);
      continue;
    }
    await fault(page, leads, "kill");
    await expect.poll(async () => { const next = (await look()).leads; return next !== undefined && next !== leads; }, waits).toBe(true);
    await fault(page, leads, "start");
  }
  throw new Error("no two nodes can list the journals without the controller, with a journal that they cannot lead");
}

test("/playground/: three dead nodes, the keyboard, Skip, and too many commands", async ({ page }) => {
  test.setTimeout(300_000);
  const w = watch(page);
  await startCell(page);
  const next = page.locator("#tour-next");
  const count = page.locator("#tour-count");
  const health = page.locator("#health");

  // The keyboard goes through the steps with Enter only.
  await next.focus();
  for (const step of [2, 3, 4]) {
    await page.keyboard.press("Enter");
    await expect(count).toHaveText(new RegExp(`^Tour ${step}/`), waits);
    await expect(next).toBeFocused();
  }
  // Skip while a step runs moves one step, also when that step ends.
  const log = page.locator("#log");
  await next.click();
  await page.click("#tour-skip");
  await expect(log).toContainText("1 record written", waits);
  await expect(count).toHaveText(/^Tour 5\//);

  // From a fault to the next answer, the page says that it does not know.
  // The picture asks each second, so the new journal comes in one of its next
  // answers. A paused cell answers nothing more.
  const nodes = page.locator(".board th.node");
  await expect(page.locator(".board tr.jhead")).toHaveCount(3, waits);
  await expect(health).toHaveText("healthy", waits);
  await expect(page.locator(".leads")).toHaveCount(1, waits);
  await page.click("#pause");
  await fault(page, 4, "cut");
  await expect(health).toContainText("asking again");
  await expect(page.locator(".board tr.jhead", { hasText: "not known now" })).toHaveCount(3);
  await expect(page.locator(".leads")).toHaveCount(0);
  await page.click("#pause");
  await fault(page, 4, "heal");
  await expect(health).toHaveText("healthy", waits);

  // Nobody can say the roles of a journal, and the page goes on.
  const { dead, silent } = await threeToStop(page);
  // Slow, so that no other controller comes between two of the stops.
  await setting(page, "#speed", "1");
  for (const at of dead) {
    await fault(page, at, "kill", true);
    await expect(nodes.nth(at)).toHaveClass(/down/, waits);
    await expect(page.locator('#node-panel [data-act="start"]')).toBeFocused();
  }
  await setting(page, "#speed", "10");
  await expect(health).not.toContainText("healthy", waits);
  const time = () => page.evaluate(() => parseFloat(document.getElementById("time").textContent));
  await expect.poll(async () => (await page.textContent("#time")).includes("min") || (await time()) > 40, waits).toBe(true);
  await expect(page.locator(`.board tr.jhead[data-journal="${silent}"]`)).toContainText("no answer", waits);
  for (const at of dead) await fault(page, at, "start");
  await expect(health).toHaveText("healthy", waits);
  await expect(page.locator(".board td.place.up").first()).toBeVisible(waits);

  // The commands of the visitor can take the last place. The page says it.
  await choose(page, "follow");
  const follow = page.locator('.block[data-act="follow"] .go');
  await expect.poll(async () => {
    await follow.click();
    return page.locator("#running .stop").count();
  }, waits).toBe(8);
  await expect(health).toContainText("Stop one", waits);
  await page.locator("#running .stop").first().click();
  await expect(health).toHaveText("healthy", waits);
  w.check();
});

test("/playground/: a cell that stops leaves nothing of itself, and says why", async ({ page }) => {
  // The worker of this test stops its cell when the speed becomes 5×.
  await page.route("**/playground/worker.js", async (route) => {
    const response = await route.fetch();
    const stop = `
      const receive = self.onmessage;
      self.onmessage = (event) => (event.data.type === "speed" && event.data.value === 5 ? fail("the test stops it") : receive(event));`;
    await route.fulfill({ response, body: (await response.text()) + stop });
  });
  const w = watch(page);
  await startCell(page);
  await page.click("#tour-next");
  await expect(page.locator('.board tr.jhead[data-journal$="/control"]')).toBeVisible(waits);
  // The cell can list its journals before `cell init` ends: wait for its end.
  await expect(page.locator("#running .stop")).toHaveCount(0, waits);
  // A command that runs has a Stop, which goes with the cell.
  await page.click("#pause");
  await choose(page, "line");
  await page.fill("#line", "tenant list");
  await page.press("#line", "Enter");
  await expect(page.locator("#running .stop")).toHaveCount(1);
  await setting(page, "#speed", "5");
  await expect(page.locator("#why")).toHaveText("the test stops it", waits);
  await expect(page.locator("#failed-say")).toContainText("a bug of the page or of paros");
  await expect(page.locator(".board tr.jhead")).toHaveCount(0);
  await expect(page.locator("#running .stop")).toHaveCount(0);
  await expect(page.locator(".node.off")).toHaveCount(5);
  w.check();
});

test("/playground/: a bundle that does not load says so, and a new start works", async ({ page }) => {
  await page.route("**/paros_cell_bg.wasm", (route) => route.abort());
  await page.goto("playground/");
  await page.click("#start");
  await expect(page.locator("#failed")).toBeVisible(waits);
  await expect(page.locator("#why")).not.toBeEmpty();
  await page.unroute("**/paros_cell_bg.wasm");
  await page.click("#start");
  await expect(page.locator("#tour")).toBeVisible(waits);
  await expect(page.locator("#failed")).toBeHidden();
  // Nothing of the old cell stays while a new one loads, or when it does not.
  await expect(page.locator(".node.up")).toHaveCount(5, waits);
  await page.route("**/paros_cell_bg.wasm", (route) => route.abort());
  await page.click("#start");
  await expect(page.locator("#failed")).toBeVisible(waits);
  await expect(page.locator(".node.off")).toHaveCount(5);
  await expect(page.locator("[data-fault]")).toHaveCount(0);
});

// The card of one role of the flow playground: a click on its circle opens it.
async function cardOf(page, id) {
  await page.locator(`#net [data-lane="${id}"]`).dispatchEvent("click");
  const card = page.locator("#card .lane");
  await expect(card).toHaveAttribute("data-lane", id);
  return card;
}
// Settle, behind "More" under the picture.
async function settle(page) {
  const more = page.locator("details.more");
  if (!(await more.evaluate((d) => d.open))) await more.locator("summary").click();
  await page.click("#settle");
}
// A fold of the flow playground, opened.
async function openFold(page, name) {
  const fold = page.locator("details.fold", { has: page.locator("summary", { hasText: name }) });
  if (!(await fold.evaluate((d) => d.open))) await fold.locator("summary").click();
}

// The flow playground (public/playground/flow.js, the class Flow of the
// `paxos` bundle): a write goes through every role and the client hears it;
// a dead proxy leader costs a new round; the address plays the moves again.
test("/playground/flow/: a write reaches the client, a dead proxy leader heals, and the address keeps the moves", async ({ page }) => {
  const w = watch(page);
  await page.goto("playground/flow/");
  await expect(page.locator("#app")).toBeVisible();
  await expect(page.locator("#safe")).toHaveText("✓ One value for each slot");

  // One write: the batcher holds it until its beat, then every message lands.
  await cardOf(page, "client");
  await page.fill("#value", "first");
  await page.click("#card button[type=submit]");
  await page.click("#next");
  await expect(page.locator("#said")).toContainText("Batcher 0 holds the write");
  await page.click("#tick");
  await openFold(page, "In flight");
  await expect(page.locator(".wire-list li").first()).toBeVisible();
  await expect(page.locator("#net .msg")).toHaveCount(await page.locator(".wire-list li").count());
  await settle(page);
  await expect(await cardOf(page, "client")).toContainText("The client hears: written at position 0");
  await expect(page.locator("#log .slot")).toHaveCount(1);
  await expect(page.locator("#log")).toContainText("first");
  await expect(page.locator("#wire-count")).toHaveText("nothing in flight");

  // A crashed acceptor keeps its disk.
  await (await cardOf(page, "n1")).getByRole("button", { name: "Crash" }).click();
  await (await cardOf(page, "n1")).getByRole("button", { name: "Restart" }).click();
  await expect(page.locator("#said")).toContainText("Acceptor 1 starts again, from its disk.");
  // Acceptor 1 starts as a follower: the clocks elect a leader again.
  for (let i = 0; i < 40 && (await page.locator("#net .role.leads").count()) === 0; i++) {
    await page.click("#tick");
    if (await page.locator("#settle").isEnabled()) await settle(page);
  }
  await expect(page.locator("#net .role.leads")).toHaveCount(1);

  // The proxy leader that gets the next slot dies before it sends the
  // Accepts; the leader's open round starts again at its next ballot.
  await cardOf(page, "client");
  await page.fill("#value", "second");
  await page.click("#card button[type=submit]");
  await page.click("#next");
  await page.click("#tick");
  let proxy = null;
  for (let i = 0; i < 40 && proxy === null && (await page.locator("#next").isEnabled()); i++) {
    await page.click("#next");
    proxy = /hands the slot to proxy leader (\d)/.exec(await page.locator("#said").textContent())?.[1] ?? null;
  }
  expect(proxy, "the leader hands the slot to a proxy leader").not.toBeNull();
  await (await cardOf(page, `p${proxy}`)).getByRole("button", { name: "Crash" }).click();
  await settle(page);
  await expect(await cardOf(page, "client")).not.toContainText("position 1");
  for (let i = 0; i < 40 && !(await (await cardOf(page, "client")).textContent()).includes("position 1"); i++) {
    await page.click("#tick");
    if (await page.locator("#settle").isEnabled()) await settle(page);
  }
  await expect(await cardOf(page, "client")).toContainText("The client hears: written at position 1");
  await expect(page.locator("#safe")).toHaveText("✓ One value for each slot");

  // A reload plays the same moves again.
  const shown = async () => Promise.all(["#count", "#log", "#net-roles", "#wire-count"].map((id) => page.locator(id).textContent()));
  const before = await shown();
  expect(page.url()).toContain("#moves=");
  await page.reload();
  await expect(page.locator("#app")).toBeVisible();
  expect(await shown()).toEqual(before);

  // A role name opens its course page.
  await expect((await cardOf(page, "p2")).locator("a.course")).toHaveAttribute("href", /compartmentalized\/proxy-leaders\/$/);
  w.check();
});

// The other moves of the flow playground: a refused move, a drop, a click on a
// mark, Undo, a campaign, the spare that comes into the grid, an address with
// odd values, and the width at 390 px with a long value.
test("/playground/flow/: refuse, drop, a mark, undo, campaign, replace, and a long value at 390 px", async ({ page }) => {
  const w = watch(page);
  await page.setViewportSize({ width: 390, height: 900 });
  await page.goto("playground/flow/");
  await expect(page.locator("#app")).toBeVisible();
  const count = page.locator("#count");

  // A refused move: the leader has no Campaign button, and a replica that
  // is down cannot be picked for a read.
  await expect((await cardOf(page, "n1")).getByRole("button", { name: /^Campaign/ })).toHaveCount(0);
  await (await cardOf(page, "r1")).getByRole("button", { name: /^Crash/ }).click();
  await cardOf(page, "client");
  await expect(page.locator('#replica option[value="1"]')).toHaveAttribute("disabled", "");

  // A long value with no space does not make the page scroll sideways.
  const long = "x".repeat(32);
  await cardOf(page, "client");
  await page.fill("#value", long);
  await page.click("#card button[type=submit]");
  await page.click("#next");
  await page.click("#tick");
  await settle(page);
  await expect(page.locator("#log")).toContainText(long);
  const wide = await page.evaluate(() => document.documentElement.scrollWidth - document.documentElement.clientWidth);
  expect(wide, "no sideways scroll").toBeLessThanOrEqual(0);

  // A drop takes the message off the wire; a click on its mark delivers the next.
  await openFold(page, "In flight");
  await page.click("#tick");
  const before = await page.locator(".wire-list li").count();
  expect(before).toBeGreaterThan(1);
  await page.locator(".wire-list li").first().getByRole("button", { name: /^Drop/ }).click();
  await expect(page.locator(".wire-list li")).toHaveCount(before - 1);
  await expect(page.locator(".wire-list li").first().getByRole("button", { name: /^Deliver/ })).toBeFocused();
  const id = await page.locator("#net .msg").first().getAttribute("data-id");
  await page.locator("#net .msg").first().dispatchEvent("click");
  await expect(page.locator(`.wire-list li[data-id="${id}"]`)).toHaveCount(0);
  await settle(page);

  // Undo takes back the last move.
  const moves = await count.textContent();
  await page.click("#tick");
  await page.click("#undo");
  await expect(count).toHaveText(moves);

  // Acceptor 2 campaigns, then wins at a higher ballot.
  await (await cardOf(page, "n2")).getByRole("button", { name: /^Campaign/ }).click();
  await expect(page.locator("#said")).toContainText("Acceptor 2 campaigns");
  await expect((await cardOf(page, "n2")).getByRole("button", { name: /^Campaign/ })).toHaveCount(0);
  await settle(page);
  await expect(page.locator('#net .role.leads')).toHaveAttribute("data-lane", "n2");

  // The leader replaces acceptor 3 with the spare.
  await (await cardOf(page, "n3")).getByRole("button", { name: /^Replace/ }).click();
  await expect(page.locator("#said")).toContainText("acceptor 5 comes in and acceptor 3 goes out");
  for (let i = 0; i < 10 && (await page.locator("#settle").isEnabled()); i++) await settle(page);
  await expect((await cardOf(page, "n3"))).toHaveClass(/spare/);
  await expect((await cardOf(page, "n5"))).not.toHaveClass(/spare/);
  await expect(page.locator("#safe")).toHaveText("✓ One value for each slot");

  // Odd values come back the same from the address.
  await cardOf(page, "client");
  await page.fill("#value", "a.b%41");
  await page.click("#card button[type=submit]");
  await page.reload();
  await expect(page.locator("#app")).toBeVisible();
  await expect(page.locator(".wire-list")).toContainText("a.b%41");
  w.check();
});

// The picture of the flow playground: the clocks of the page move a write
// to the client with no click, a circle opens the card of its role, a cut
// role learns nothing, and a replacement moves the spare into the grid and
// registers its grid with the matchmakers.
test("/playground/flow/: the clocks run by themselves, a card, a cut, and the spare moves into the grid", async ({ page }) => {
  const w = watch(page);
  await page.goto("playground/flow/");
  await expect(page.locator("#app")).toBeVisible();
  // A circle for each role: the client, 3 batchers, 5 acceptors, 3 matchmakers, 3 proxy leaders, 3 replicas, 3 unbatchers.
  await expect(page.locator("#net .role")).toHaveCount(21);

  // A click on a circle opens its card; the card cuts the role.
  // Replica 1 does not answer slot 0 (the replier of a slot is its number
  // modulo the replicas), so the client still hears.
  // The keyboard opens it too: a circle is a button.
  await page.locator('#net [data-lane="r1"]').focus();
  await page.keyboard.press("Enter");
  await expect(page.locator("#card .lane")).toHaveAttribute("data-lane", "r1");
  await expect(page.locator('#net [data-lane="r1"]')).toHaveAttribute("aria-pressed", "true");
  await page.locator("#card").getByRole("button", { name: /^Cut/ }).click();
  await expect(page.locator('#net [data-lane="r1"]')).toHaveClass(/cut/);

  // With both clocks on, a write reaches the client with no other click.
  await page.fill("#scale", "4");
  await page.dispatchEvent("#scale", "input");
  await page.check("#auto-deliver");
  await page.check("#auto-timers");
  await cardOf(page, "client");
  await page.fill("#value", "alone");
  await page.click("#card button[type=submit]");
  await expect(await cardOf(page, "client")).toContainText("The client hears: written at position 0", { timeout: 30_000 });
  await expect(page.locator("#log")).toContainText("alone");
  // The cut replica learned nothing; the others did.
  const learned = page.locator("#log .slot").first().locator(".by");
  await expect(learned).toContainText("replica 0");
  await expect(learned).not.toContainText("replica 1");
  await page.uncheck("#auto-deliver");
  await page.uncheck("#auto-timers");

  // The leader replaces acceptor 3: the spare moves into the frame of the
  // grid, and the matchmakers hold the new grid.
  const spare = page.locator('#net [data-lane="n5"]');
  // Where the spare stands in the picture, in the picture's own units.
  const standsAt = () => spare.evaluate((g) => Number(/translate\([^,]+, ([\d.]+)px\)/.exec(g.style.transform)[1]));
  const before = await standsAt();
  await (await cardOf(page, "n3")).getByRole("button", { name: /^Crash/ }).click();
  await (await cardOf(page, "n3")).getByRole("button", { name: /^Replace/ }).click();
  for (let i = 0; i < 10 && (await page.locator("#settle").isEnabled()); i++) await settle(page);
  await expect(page.locator("#grids-body")).toContainText("the leader moves to a new grid");
  await expect(page.locator("#grids-body tr").first()).toContainText("acceptor 5");
  await expect(page.locator("#grids-body tr").first()).not.toContainText("acceptor 3");
  expect(await standsAt(), "the spare moves up into the grid").toBeLessThan(before);
  const [top, tall] = await page.locator("#net-grid").evaluate((r) => [Number(r.getAttribute("y")), Number(r.getAttribute("height"))]);
  const now = await standsAt();
  expect(now, "the spare stands inside the frame of the grid").toBeGreaterThan(top);
  expect(now).toBeLessThan(top + tall);
  await expect(page.locator("#safe")).toHaveText("✓ One value for each slot");
  w.check();
});

// Each scene of the flow playground (public/playground/flow-scenes.js) plays
// to its end, and the page's own check of what the scene shows holds.
test("/playground/flow/: every scene plays by itself to its end, and plays again", async ({ page }) => {
  test.setTimeout(240_000);
  const w = watch(page);
  await page.goto("playground/flow/");
  await expect(page.locator("#app")).toBeVisible();
  await page.locator("#scale").fill("4");
  const ids = await page.locator("#scene option").evaluateAll((all) => all.map((one) => one.value).filter(Boolean));
  expect(ids.length).toBeGreaterThanOrEqual(8);
  for (const id of ids) {
    await page.selectOption("#scene", id);
    // It plays with no click: the step count moves on by itself.
    await expect(page.locator("#scene-count")).toHaveText(/^Step 1 of \d+$/);
    await expect(page.locator("#scene-next")).toHaveText("■ Stop");
    await expect(page.locator("#scene-count"), id).toHaveText(/^Step [2-9]/, { timeout: 15_000 });
    await expect(page.locator("#scene-count"), id).toHaveText("The end", { timeout: 60_000 });
    await expect(page.locator("#scene-check"), id).toHaveText(/^✓/);
    await expect(page.locator("#scene-next")).toHaveText("↻ Replay");
  }
  // Replay plays the same scene again from its start.
  await page.selectOption("#scene", "read");
  await expect(page.locator("#scene-count")).toHaveText("The end", { timeout: 60_000 });
  await page.click("#scene-next");
  await expect(page.locator("#scene-count")).toHaveText(/^Step 1 of \d+$/);
  await expect(page.locator("#scene-count")).toHaveText("The end", { timeout: 60_000 });
  await expect(page.locator("#scene-check")).toHaveText(/^✓/);
  // The address keeps the scene, and a reload plays it again.
  expect(page.url()).toMatch(/#scene=read$/);
  await page.reload();
  await expect(page.locator("#scene-count")).toHaveText(/^Step 1 of \d+$/);
  // Stop keeps the scene and offers Replay, with the focus on it.
  await page.click("#scene-next");
  await expect(page.locator("#scene-count")).toHaveText(/^Stopped at step 1 of \d+$/);
  await expect(page.locator("#scene-next")).toHaveText("↻ Replay");
  await expect(page.locator("#scene-next")).toBeFocused();
  expect(page.url()).toMatch(/#scene=read$/);
  // A move of the visitor ends the scene.
  await page.selectOption("#scene", "write");
  await page.click("#tick");
  await expect(page.locator("#scene-next")).toBeHidden();
  await expect(page.locator("#scene-line")).not.toHaveClass(/playing/);
  expect(page.url()).toContain("#moves=");
  // With motion, each message flies as a dot before it lands, and the scene still ends.
  await page.emulateMedia({ reducedMotion: "no-preference" });
  // Only the hash changes: a reload loads the page again, with motion.
  await page.goto("playground/flow/#scene=write");
  await page.reload();
  await page.locator("#scale").fill("4");
  await expect(page.locator("#scene-count")).toHaveText(/^Step 1 of \d+$/);
  await expect(page.locator("#net-dots circle").first()).toBeAttached({ timeout: 15_000 });
  await expect(page.locator("#scene-count")).toHaveText("The end", { timeout: 60_000 });
  await expect(page.locator("#scene-check")).toHaveText(/^✓/);
  w.check();
});

// Each playground is one click from the other one (tests/home.spec.mjs: from the home page).
test("each playground links the other one", async ({ page }) => {
  const w = watch(page);
  await page.setViewportSize({ width: 390, height: 844 });
  for (const [here, there] of [["playground/", "playground/flow/"], ["playground/flow/", "playground/"]]) {
    await page.goto(here);
    const tab = page.locator(`.play-tabs a[href$="/${there}"]`);
    await expect(tab).toBeInViewport();
    await expect(page.locator(`.play-tabs a[href$="/${here}"]`)).toHaveAttribute("aria-current", "page");
    // The top bar names both playgrounds, and marks the one of this page.
    await expect(page.locator(`.topnav a[href$="/${here}"]`)).toHaveAttribute("aria-current", "true");
    await expect(page.locator(`.topnav a[href$="/${there}"]`)).not.toHaveAttribute("aria-current", "true");
    // The tabs stand in the head of the page, beside the title.
    await expect(page.locator(".play-head h1 + .play-tabs")).toHaveCount(1);
  }
  w.check();
});
