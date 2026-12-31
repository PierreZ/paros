// The live cell of the home page (public/home-cell.js), as a reader uses it, on the
// built site. It fails on a console error or warning, an uncaught exception, a
// failed request, a wasm that loads before a click, a killed node that does not show
// down, a cell that never heals, a page wider than a phone, and a playground that is
// not one click away.
import { expect, test } from "@playwright/test";

// The cell heals in about a minute of its own clock. This is far above that.
const waits = { timeout: 100_000 };

function watch(page) {
  const problems = [];
  page.on("console", (m) => {
    if (m.type() === "error" || m.type() === "warning") problems.push(`console ${m.type()}: ${m.text()}`);
  });
  page.on("pageerror", (e) => problems.push(`uncaught: ${e.message}`));
  page.on("requestfailed", (r) => problems.push(`request failed: ${r.url()}`));
  return () => expect(problems, "the page reports no problem").toEqual([]);
}

for (const width of [1280, 390]) {
  test(`the home page: a node is killed, the cell heals, and the node comes back, at ${width} px`, async ({ page }) => {
    test.setTimeout(300_000);
    await page.setViewportSize({ width, height: 844 });
    const check = watch(page);
    const loads = [];
    page.on("request", (r) => { if (/\.wasm$|worker\.js$/.test(r.url())) loads.push(r.url()); });
    await page.goto("./", { waitUntil: "networkidle" });
    expect(loads, "nothing of the cell loads before a click").toEqual([]);

    const card = page.locator('.cell-node[data-node="2"]');
    const button = card.locator("button");
    const health = page.locator("#cell-health");
    await expect(button).toHaveAttribute("aria-disabled", "true");
    await page.click("[data-start-cell]");
    await expect(button).toHaveAttribute("aria-disabled", "false", waits);
    await expect(health).toHaveText("● healthy");
    await expect(page.locator(".cell-node .roles li", { hasText: "★" })).toHaveCount(1);
    await expect(page.locator(".cell-node .roles li", { hasText: /^acceptor, row [12]$/ })).toHaveCount(4);

    await button.click();
    await expect(card.locator(".state")).toHaveText("✕ down", waits);
    await expect(health).not.toHaveText("● healthy");
    // The cell itself says that the node does not answer.
    await expect(page.locator("#cell-say")).toContainText("Node 2 ", waits);
    await expect(page.locator("#cell-log")).toContainText("node 2 is killed");
    // One fault at a time.
    await expect(page.locator('.cell-node button[aria-disabled="false"]')).toHaveCount(1, waits);
    await expect(health).toHaveText("● healthy", waits);
    await expect(page.locator("#cell-moves li").filter({ hasText: /node 2 to|node 2 →/ }).first()).toBeVisible();

    await expect(button).toHaveText("▶ Start node 2");
    await button.click();
    await expect(card.locator(".state")).toHaveText("● up", waits);
    await expect(page.locator('.cell-node button[aria-disabled="false"]')).toHaveCount(5, waits);

    const wide = await page.evaluate(() => document.documentElement.scrollWidth - document.documentElement.clientWidth);
    expect(wide, "no sideways scroll").toBeLessThanOrEqual(0);
    check();
  });
}

test("the home page: a cell that does not load says so, and a new start works", async ({ page }) => {
  test.setTimeout(200_000);
  // The aborted request is a problem that this test makes, so nothing watches the page.
  let broken = true;
  await page.route("**/paros_cell_bg.wasm", (route) => (broken ? route.abort() : route.continue()));
  await page.goto("./");
  await page.click("#cell-start");
  await expect(page.locator("#cell-health")).toHaveText("✕ stopped", waits);
  broken = false;
  await page.click("#cell-start");
  await expect(page.locator("#cell-health")).toHaveText("● healthy", waits);
});

test("the home page links both playgrounds", async ({ page }) => {
  const check = watch(page);
  await page.goto("./");
  for (const path of ["playground/", "playground/flow/"]) {
    await expect(page.locator(`#content a[href$="/paros/${path}"]`).first()).toBeVisible();
  }
  check();
});
